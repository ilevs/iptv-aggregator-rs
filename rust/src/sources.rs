//! Загрузка всех типов источников (HTTP raw, GitHub API `highest_version`, Gist,
//! `iptv-org` JSON API, локальный `glob`, `XTREAM_SOURCES` и публичный `t.me/s` без логина).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use regex::Regex;
use reqwest::Client;
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::{info, warn};

use crate::m3u::{clean_display_name, format_entry, has_cyrillic, name_key, parse_m3u};
use crate::models::{
    atomic_write, now_f64, read_json_or, short_hash, write_json, Entry, EnvConfig, IptvOrgChannel,
    SourceSpec, SourcesConfig, BROWSER_UA,
};

pub fn build_http_client(timeout_s: u64, proxy_url: Option<&str>) -> Client {
    let mut b = Client::builder()
        .user_agent(BROWSER_UA)
        .connect_timeout(Duration::from_secs(15))
        .timeout(Duration::from_secs(timeout_s))
        .danger_accept_invalid_certs(true)
        .gzip(true);
    if let Some(p) = proxy_url.filter(|s| !s.is_empty()) {
        if let Ok(px) = reqwest::Proxy::all(p) {
            b = b.proxy(px);
        }
    }
    b.build().expect("failed to build reqwest client")
}

#[derive(Deserialize)]
struct GhContentItem {
    #[serde(default)]
    name: String,
    #[serde(rename = "type", default)]
    item_type: String,
    #[serde(default)]
    download_url: Option<String>,
}

fn version_tuple(s: &str) -> Vec<u64> {
    let re = Regex::new(r"\d+").unwrap();
    let v: Vec<u64> = re
        .find_iter(s)
        .filter_map(|m| m.as_str().parse::<u64>().ok())
        .collect();
    if v.is_empty() {
        vec![0]
    } else {
        v
    }
}

async fn gh_get_json(client: &Client, url: &str, token: &str) -> Result<Value, String> {
    let mut req = client
        .get(url)
        .header("Accept", "application/vnd.github+json");
    if !token.is_empty() {
        req = req.header("Authorization", format!("Bearer {token}"));
    }
    let resp = req.send().await.map_err(|e| e.to_string())?;
    if !resp.status().is_success() {
        return Err(format!("HTTP {}", resp.status()));
    }
    resp.json::<Value>().await.map_err(|e| e.to_string())
}

async fn resolve_github(
    client: &Client,
    spec: &SourceSpec,
    cache: &mut HashMap<String, Vec<String>>,
    token: &str,
) -> Result<Vec<String>, String> {
    let branches: Vec<Option<&str>> = if spec.branches.is_empty() {
        vec![None]
    } else {
        spec.branches.iter().map(|s| Some(s.as_str())).collect()
    };
    let dirs: Vec<&str> = if spec.dirs.is_empty() {
        vec![""]
    } else {
        spec.dirs.iter().map(|s| s.as_str()).collect()
    };
    let raw_pats: Vec<&str> = if !spec.patterns.is_empty() {
        spec.patterns.iter().map(|s| s.as_str()).collect()
    } else if !spec.pattern.is_empty() {
        vec![spec.pattern.as_str()]
    } else {
        vec![r"\.m3u8?$"]
    };
    let patterns: Vec<Regex> = raw_pats
        .into_iter()
        .filter_map(|p| Regex::new(p).ok())
        .collect();
    let exclude_re = if spec.exclude.is_empty() {
        None
    } else {
        Regex::new(&spec.exclude).ok()
    };

    let mut files: Vec<GhContentItem> = Vec::new();
    let mut errors = Vec::new();

    for br in branches {
        for d in &dirs {
            let mut url = format!("https://api.github.com/repos/{}/contents/{}", spec.repo, d)
                .trim_end_matches('/')
                .to_string();
            if let Some(b) = br {
                url.push_str(&format!("?ref={b}"));
            }
            match gh_get_json(client, &url, token).await {
                Ok(val) => {
                    if let Ok(items) = serde_json::from_value::<Vec<GhContentItem>>(val) {
                        files.extend(items.into_iter().filter(|f| f.item_type == "file"));
                    }
                }
                Err(e) => errors.push(format!("{}:{} {}", br.unwrap_or("default"), d, e)),
            }
        }
    }

    let mut found = Vec::new();
    for pat in &patterns {
        let matched: Vec<&GhContentItem> = files
            .iter()
            .filter(|f| {
                pat.is_match(&f.name)
                    && f.download_url.is_some()
                    && !exclude_re.as_ref().map(|ex| ex.is_match(&f.name)).unwrap_or(false)
            })
            .collect();
        if matched.is_empty() {
            continue;
        }
        if spec.pick == "highest_version" {
            if let Some(best) = matched.into_iter().max_by_key(|f| {
                let ver_src = pat
                    .captures(&f.name)
                    .and_then(|c| c.get(1))
                    .map(|m| m.as_str())
                    .unwrap_or(&f.name);
                version_tuple(ver_src)
            }) {
                if let Some(u) = &best.download_url {
                    found.push(u.clone());
                }
            }
        } else if spec.pick == "all" {
            for f in matched {
                if let Some(u) = &f.download_url {
                    found.push(u.clone());
                }
            }
        } else if let Some(u) = &matched[0].download_url {
            found.push(u.clone());
        }
        if !found.is_empty() {
            break;
        }
    }

    if !found.is_empty() {
        cache.insert(spec.name.clone(), found.clone());
        return Ok(found);
    }
    if let Some(cached) = cache.get(&spec.name).cloned() {
        warn!(
            "github {}: не нашёл через API ({}) — беру кэшированный URL",
            spec.repo,
            errors.join("; ")
        );
        return Ok(cached);
    }
    Err(format!(
        "github {}: файл не найден ({})",
        spec.repo,
        errors.join("; ")
    ))
}

async fn resolve_gist(
    client: &Client,
    gist: &str,
    cache: &mut HashMap<String, Vec<String>>,
    cache_key: &str,
    token: &str,
) -> Vec<String> {
    let gist_id = gist.rsplit('/').next().unwrap_or(gist);
    let m3u_re = Regex::new(r"(?i)\.m3u8?$").unwrap();
    if let Ok(val) = gh_get_json(client, &format!("https://api.github.com/gists/{gist_id}"), token).await {
        if let Some(files) = val.get("files").and_then(|f| f.as_object()) {
            let mut urls = Vec::new();
            for f in files.values() {
                let fname = f.get("filename").and_then(|x| x.as_str()).unwrap_or("");
                if m3u_re.is_match(fname) {
                    if let Some(raw) = f.get("raw_url").and_then(|x| x.as_str()) {
                        urls.push(raw.to_string());
                    }
                }
            }
            if !urls.is_empty() {
                cache.insert(cache_key.to_string(), urls.clone());
                return urls;
            }
        }
    }
    if let Some(cached) = cache.get(cache_key).cloned() {
        return cached;
    }
    vec![format!("https://gist.githubusercontent.com/{gist}/raw")]
}

async fn cached_download(
    client: &Client,
    cache_dir: &Path,
    url: &str,
    name: &str,
    max_age_h: f64,
) -> Result<std::path::PathBuf, String> {
    let p = cache_dir.join(name);
    if let Ok(meta) = fs::metadata(&p) {
        if let Ok(mtime) = meta.modified() {
            if let Ok(age) = SystemTime::now().duration_since(mtime) {
                if age.as_secs_f64() < max_age_h * 3600.0 {
                    return Ok(p);
                }
            }
        }
    }
    match client.get(url).send().await {
        Ok(resp) if resp.status().is_success() => {
            let bytes = resp.bytes().await.map_err(|e| e.to_string())?;
            atomic_write(&p, &bytes).map_err(|e| e.to_string())?;
            Ok(p)
        }
        Ok(resp) => {
            if p.exists() {
                Ok(p)
            } else {
                Err(format!("HTTP {}", resp.status()))
            }
        }
        Err(e) => {
            if p.exists() {
                Ok(p)
            } else {
                Err(e.to_string())
            }
        }
    }
}

pub async fn load_iptvorg_channels(
    client: &Client,
    cache_dir: &Path,
) -> HashMap<String, IptvOrgChannel> {
    match cached_download(
        client,
        cache_dir,
        "https://iptv-org.github.io/api/channels.json",
        "iptvorg_channels.json",
        12.0,
    )
    .await
    {
        Ok(p) => {
            let list: Vec<IptvOrgChannel> = read_json_or(&p, Vec::new());
            list.into_iter().map(|c| (c.id.clone(), c)).collect()
        }
        Err(e) => {
            warn!("iptv-org channels.json недоступен: {e}");
            HashMap::new()
        }
    }
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct IptvOrgStream {
    channel: Option<String>,
    feed: Option<String>,
    title: Option<String>,
    url: String,
    referrer: Option<String>,
    user_agent: Option<String>,
}

pub async fn load_iptvorg_api_entries(
    client: &Client,
    cache_dir: &Path,
    countries: &[String],
    channels_db: &HashMap<String, IptvOrgChannel>,
    source: &str,
    priority: i32,
) -> Result<Vec<Entry>, String> {
    let p = cached_download(
        client,
        cache_dir,
        "https://iptv-org.github.io/api/streams.json",
        "iptvorg_streams.json",
        6.0,
    )
    .await?;
    let streams: Vec<IptvOrgStream> = read_json_or(&p, Vec::new());
    let wanted_countries: HashSet<String> = countries.iter().map(|c| c.to_uppercase()).collect();
    let mut out = Vec::new();

    for s in streams {
        let Some(cid) = s.channel.as_deref() else {
            continue;
        };
        let Some(ch) = channels_db.get(cid) else {
            continue;
        };
        if !wanted_countries.contains(&ch.country.to_uppercase())
            || ch.is_nsfw
            || ch.closed.as_deref().map(|x| !x.is_empty()).unwrap_or(false)
        {
            continue;
        }
        let mut headers = BTreeMap::new();
        if let Some(ua) = s.user_agent.filter(|x| !x.is_empty()) {
            headers.insert("User-Agent".to_string(), ua);
        }
        if let Some(rf) = s.referrer.filter(|x| !x.is_empty()) {
            headers.insert("Referer".to_string(), rf);
        }
        let ru_name = ch.alt_names.iter().find(|a| has_cyrillic(a)).cloned();
        let name = ru_name.or(s.title).unwrap_or_else(|| ch.name.clone());
        let tvg_id = match s.feed.as_deref().filter(|f| !f.is_empty()) {
            Some(feed) => format!("{cid}@{feed}"),
            None => cid.to_string(),
        };
        let grp = ch
            .categories
            .first()
            .cloned()
            .unwrap_or_else(|| "general".to_string());
        let mut attrs = BTreeMap::new();
        attrs.insert("tvg-id".to_string(), tvg_id);
        attrs.insert("group-title".to_string(), grp);
        out.push(Entry {
            name,
            url: s.url,
            attrs,
            headers,
            source: source.to_string(),
            priority,
            sources: vec![source.to_string()],
        });
    }
    Ok(out)
}

fn filter_source(entries: Vec<Entry>, spec: &SourceSpec) -> Vec<Entry> {
    let inc = if spec.include_groups.is_empty() {
        None
    } else {
        Regex::new(&spec.include_groups).ok()
    };
    let exc = if spec.exclude_groups.is_empty() {
        None
    } else {
        Regex::new(&spec.exclude_groups).ok()
    };
    entries
        .into_iter()
        .filter(|e| {
            let g = e.group();
            let inc_ok = inc.as_ref().map(|r| r.is_match(g)).unwrap_or(true);
            let exc_hit = exc.as_ref().map(|r| r.is_match(g)).unwrap_or(false);
            inc_ok && !exc_hit
        })
        .collect()
}

pub fn global_filter(entries: Vec<Entry>, cfg: &SourcesConfig) -> Vec<Entry> {
    let g_re = if cfg.exclude.groups.is_empty() {
        None
    } else {
        Regex::new(&cfg.exclude.groups).ok()
    };
    let n_re = if cfg.exclude.names.is_empty() {
        None
    } else {
        Regex::new(&cfg.exclude.names).ok()
    };
    let u_re = if cfg.exclude.urls.is_empty() {
        None
    } else {
        Regex::new(&cfg.exclude.urls).ok()
    };

    entries
        .into_iter()
        .filter(|e| {
            let ul = e.url.to_ascii_lowercase();
            if !(ul.starts_with("http://") || ul.starts_with("https://")) {
                return false;
            }
            if g_re.as_ref().map(|r| r.is_match(e.group())).unwrap_or(false)
                || n_re.as_ref().map(|r| r.is_match(&e.name)).unwrap_or(false)
                || u_re.as_ref().map(|r| r.is_match(&e.url)).unwrap_or(false)
            {
                return false;
            }
            if matches!(
                e.attrs.get("is_adult").map(|s| s.as_str()),
                Some("1") | Some("true")
            ) {
                return false;
            }
            true
        })
        .collect()
}

pub fn dedupe_urls(mut entries: Vec<Entry>) -> Vec<Entry> {
    entries.sort_by_key(|e| e.priority);
    let mut index_by_url: HashMap<String, usize> = HashMap::with_capacity(entries.len());
    let mut out: Vec<Entry> = Vec::with_capacity(entries.len());

    for e in entries {
        if let Some(&idx) = index_by_url.get(&e.url) {
            let cur = &mut out[idx];
            if !cur.sources.contains(&e.source) {
                cur.sources.push(e.source);
            }
            for (k, v) in e.attrs {
                if !v.is_empty() {
                    cur.attrs.entry(k).or_insert(v);
                }
            }
            for (k, v) in e.headers {
                if !v.is_empty() {
                    cur.headers.entry(k).or_insert(v);
                }
            }
        } else {
            index_by_url.insert(e.url.clone(), out.len());
            out.push(e);
        }
    }
    out
}

pub async fn fetch_all_sources(
    cfg: &SourcesConfig,
    env: &EnvConfig,
    client: &Client,
    channels_db: &HashMap<String, IptvOrgChannel>,
) -> (Vec<Entry>, BTreeMap<String, Value>) {
    let mut specs = cfg.sources.clone();
    for (idx, u) in env.xtream_sources.iter().enumerate() {
        specs.push(SourceSpec {
            name: format!("xtream{}", idx + 1),
            kind: "url".to_string(),
            url: u.clone(),
            priority: 1,
            secret: true,
            ..Default::default()
        });
    }

    let cache_path = env.state_dir.join("resolved_paths.json");
    let mut path_cache: HashMap<String, Vec<String>> = read_json_or(&cache_path, HashMap::new());
    let mut status: BTreeMap<String, Value> = BTreeMap::new();
    let mut entries: Vec<Entry> = Vec::new();
    let mut download_jobs: Vec<(SourceSpec, String, std::path::PathBuf)> = Vec::new();

    for spec in specs {
        let mut st = json!({
            "priority": spec.priority,
            "type": spec.kind,
        });
        match spec.kind.as_str() {
            "url" => {
                let urls = vec![spec.url.clone()];
                st["urls"] = if spec.secret {
                    json!(["<скрыто>"])
                } else {
                    json!(urls)
                };
                download_jobs.push((
                    spec.clone(),
                    spec.url.clone(),
                    env.sources_dir.join(format!("{}.m3u", spec.name)),
                ));
            }
            "github" => match resolve_github(client, &spec, &mut path_cache, &env.github_token).await {
                Ok(urls) => {
                    st["urls"] = json!(urls);
                    for (i, u) in urls.iter().enumerate() {
                        let fname = if urls.len() == 1 {
                            format!("{}.m3u", spec.name)
                        } else {
                            format!("{}_{}.m3u", spec.name, i)
                        };
                        download_jobs.push((spec.clone(), u.clone(), env.sources_dir.join(fname)));
                    }
                }
                Err(e) => {
                    if spec.optional {
                        info!("источник {} (optional): {}", spec.name, e);
                    } else {
                        warn!("источник {}: {}", spec.name, e);
                    }
                    st["ok"] = json!(false);
                    st["error"] = json!(e);
                    st["entries"] = json!(0);
                }
            },
            "gist" => {
                let urls = resolve_gist(
                    client,
                    &spec.gist,
                    &mut path_cache,
                    &spec.name,
                    &env.github_token,
                )
                .await;
                st["urls"] = json!(urls);
                for (i, u) in urls.iter().enumerate() {
                    let fname = if urls.len() == 1 {
                        format!("{}.m3u", spec.name)
                    } else {
                        format!("{}_{}.m3u", spec.name, i)
                    };
                    download_jobs.push((spec.clone(), u.clone(), env.sources_dir.join(fname)));
                }
            }
            "iptvorg_api" => {
                match load_iptvorg_api_entries(
                    client,
                    &env.cache_dir,
                    &spec.countries,
                    channels_db,
                    &spec.name,
                    spec.priority,
                )
                .await
                {
                    Ok(es) => {
                        let mut buf = String::from("#EXTM3U\n");
                        for e in &es {
                            buf.push_str(&format_entry(&e.name, &e.url, &e.attrs, Some(&e.headers), true));
                            buf.push('\n');
                        }
                        let _ = atomic_write(&env.sources_dir.join(format!("{}.m3u", spec.name)), buf.as_bytes());
                        let filtered = filter_source(es, &spec);
                        st["ok"] = json!(true);
                        st["entries"] = json!(filtered.len());
                        entries.extend(filtered);
                    }
                    Err(e) => {
                        warn!("источник {}: {}", spec.name, e);
                        st["ok"] = json!(false);
                        st["error"] = json!(e);
                        st["entries"] = json!(0);
                    }
                }
            }
            "iptvregion" => {
                let dest = env.sources_dir.join(format!("{}.m3u", spec.name));
                match load_iptvregion_entries(client, &spec, &dest).await {
                    Ok((es, panels_ok, cached)) => {
                        let filtered = filter_source(es, &spec);
                        st["ok"] = json!(true);
                        st["entries"] = json!(filtered.len());
                        st["panels"] = json!(panels_ok);
                        st["cached"] = json!(cached);
                        entries.extend(filtered);
                    }
                    Err(e) => {
                        if dest.exists() {
                            if let Ok(bytes) = fs::read(&dest) {
                                let text = String::from_utf8_lossy(&bytes);
                                let (_, es) = parse_m3u(&text, &spec.name, spec.priority);
                                let filtered = filter_source(es, &spec);
                                warn!("источник {}: {} — беру кэшированную копию ({} строк)", spec.name, e, filtered.len());
                                st["ok"] = json!(true);
                                st["stale"] = json!(true);
                                st["error"] = json!(e);
                                st["entries"] = json!(filtered.len());
                                entries.extend(filtered);
                            }
                        } else {
                            warn!("источник {}: {}", spec.name, e);
                            st["ok"] = json!(false);
                            st["error"] = json!(e);
                            st["entries"] = json!(0);
                        }
                    }
                }
            }
            "glob" => {
                let mut files = Vec::new();
                if let Ok(paths) = glob::glob(&spec.glob) {
                    for p in paths.flatten() {
                        files.push(p);
                    }
                }
                files.sort();
                let mut count = 0usize;
                for f in &files {
                    if let Ok(bytes) = fs::read(f) {
                        let text = String::from_utf8_lossy(&bytes);
                        let (_, es) = parse_m3u(&text, &spec.name, spec.priority);
                        let filtered = filter_source(es, &spec);
                        count += filtered.len();
                        entries.extend(filtered);
                    }
                }
                st["ok"] = json!(true);
                st["entries"] = json!(count);
                st["files"] = json!(files.len());
            }
            other => {
                st["ok"] = json!(false);
                st["error"] = json!(format!("unknown type={other}"));
            }
        }
        status.insert(spec.name.clone(), st);
    }

    let _ = write_json(&cache_path, &path_cache);

    // Параллельное скачивание всех raw-плейлистов (до 8 потоков одновременно)
    let sem = std::sync::Arc::new(tokio::sync::Semaphore::new(8));
    let mut handles = Vec::with_capacity(download_jobs.len());
    for (spec, url, dest) in download_jobs {
        let sem_c = sem.clone();
        let client_c = client.clone();
        handles.push(tokio::spawn(async move {
            let _permit = sem_c.acquire().await;
            let res: Result<(), String> = async {
                let resp = client_c.get(&url).send().await.map_err(|e| e.to_string())?;
                if !resp.status().is_success() {
                    return Err(format!("HTTP {}", resp.status()));
                }
                let bytes = resp.bytes().await.map_err(|e| e.to_string())?;
                let text = String::from_utf8_lossy(&bytes);
                if !text.contains("#EXTINF") {
                    return Err("в ответе нет #EXTINF".to_string());
                }
                atomic_write(&dest, text.as_bytes()).map_err(|e| e.to_string())?;
                Ok(())
            }
            .await;
            (spec, dest, res)
        }));
    }

    let mut counts: HashMap<String, usize> = HashMap::new();
    for h in handles {
        let Ok((spec, dest, res)) = h.await else {
            continue;
        };
        let st = status.entry(spec.name.clone()).or_insert_with(|| json!({}));
        if let Err(err) = res {
            if dest.exists() {
                let age_h = fs::metadata(&dest)
                    .and_then(|m| m.modified())
                    .ok()
                    .and_then(|t| SystemTime::now().duration_since(t).ok())
                    .map(|d| (d.as_secs_f64() / 360.0).round() / 10.0)
                    .unwrap_or(0.0);
                warn!(
                    "источник {}: {} — использую локальную копию ({:.1} ч назад)",
                    spec.name, err, age_h
                );
                st["stale"] = json!(true);
                st["error"] = json!(err);
                st["stale_age_h"] = json!(age_h);
            } else {
                warn!("источник {}: {}", spec.name, err);
                st["ok"] = json!(false);
                st["error"] = json!(err);
                continue;
            }
        }
        if let Ok(bytes) = fs::read(&dest) {
            let text = String::from_utf8_lossy(&bytes);
            let (_, es) = parse_m3u(&text, &spec.name, spec.priority);
            let filtered = filter_source(es, &spec);
            *counts.entry(spec.name.clone()).or_insert(0) += filtered.len();
            st["ok"] = json!(true);
            st["entries"] = json!(counts[&spec.name]);
            entries.extend(filtered);
        }
    }

    (entries, status)
}

// ---------------------------------------------------------------------------
// Сборщик бесплатных Xtream-панелей с iptvregion.eu.org (Blogger JSON API -> player_api.php -> canary)
// ---------------------------------------------------------------------------

fn pct_encode_component(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn normalize_panel_base(raw: &str) -> Option<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return None;
    }
    let with_scheme = if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_string()
    } else {
        format!("http://{trimmed}")
    };
    let parsed = url::Url::parse(&with_scheme).ok()?;
    let host = parsed.host_str()?;
    let scheme = parsed.scheme();
    let default_port = if scheme == "https" { 443 } else { 80 };
    let port = parsed.port().unwrap_or(default_port);
    if port == default_port {
        Some(format!("{scheme}://{host}"))
    } else {
        Some(format!("{scheme}://{host}:{port}"))
    }
}

fn json_items_vec(v: Value) -> Vec<Value> {
    match v {
        Value::Array(arr) => arr,
        Value::Object(map) => map.into_values().collect(),
        _ => Vec::new(),
    }
}

fn xtream_quality_tier(raw_name: &str) -> u8 {
    let low = raw_name.to_ascii_lowercase();
    if low.contains("fhd")
        || low.contains("1080")
        || low.contains("4k")
        || low.contains("uhd")
        || low.contains("50fps")
    {
        3
    } else if low.contains("hd") || low.contains("720") {
        2
    } else {
        1
    }
}

fn is_xtream_divider_row(raw_name: &str) -> bool {
    let t = raw_name.trim();
    t.is_empty()
        || t.starts_with("###")
        || t.starts_with("***")
        || t.starts_with("===")
        || t.starts_with("---")
        || t.contains("•●|")
        || t.contains("★")
}

struct PlayableXtreamPanel {
    base: String,
    host: String,
    user: String,
    pass: String,
    ext: &'static str,
    idle_slots: u32,
    ru_cats: Vec<(String, String)>,
    first_cat_len: usize,
}

async fn probe_xtream_canary(
    client: &Client,
    url: &str,
) -> bool {
    let Ok(Ok(mut resp)) = tokio::time::timeout(
        Duration::from_secs(4),
        client.get(url).send(),
    )
    .await
    else {
        return false;
    };
    if !resp.status().is_success() {
        return false;
    }
    let mut buf = Vec::with_capacity(768);
    while buf.len() < 512 {
        match tokio::time::timeout(Duration::from_secs(3), resp.chunk()).await {
            Ok(Ok(Some(c))) => {
                let take = (768 - buf.len()).min(c.len());
                buf.extend_from_slice(&c[..take]);
                if buf.len() >= 380 {
                    break;
                }
            }
            _ => break,
        }
    }
    if buf.windows(7).any(|w| w == b"#EXTM3U") {
        return true;
    }
    if buf.len() >= 376 {
        let lim = (buf.len() - 188).min(188);
        if (0..lim).any(|i| buf[i] == 0x47 && buf[i + 188] == 0x47) {
            return true;
        }
    }
    false
}

async fn load_iptvregion_entries(
    feed_client: &Client,
    spec: &SourceSpec,
    dest: &Path,
) -> Result<(Vec<Entry>, usize, bool), String> {
    // Кэшируем собранный пул панелей на 3 часа (новые посты на iptvregion выходят раз в 2–4 дня,
    // а сами потоки проверяются HLS-чекером каждый час).
    if let Ok(meta) = fs::metadata(dest) {
        if let Ok(mtime) = meta.modified() {
            if let Ok(age) = SystemTime::now().duration_since(mtime) {
                if age.as_secs_f64() < 3.0 * 3600.0 {
                    if let Ok(bytes) = fs::read(dest) {
                        let text = String::from_utf8_lossy(&bytes);
                        let (_, es) = parse_m3u(&text, &spec.name, spec.priority);
                        if es.len() >= 20 {
                            return Ok((es, 0, true));
                        }
                    }
                }
            }
        }
    }

    let site = if spec.url.is_empty() {
        "https://www.iptvregion.eu.org"
    } else {
        spec.url.trim_end_matches('/')
    };
    let tags: Vec<&str> = if spec.branches.is_empty() {
        vec!["XTREAM", "M3U", "OTT"]
    } else {
        spec.branches.iter().map(|s| s.as_str()).collect()
    };

    let get_php_re =
        Regex::new(r#"(?i)(https?://[A-Za-z0-9._\-]+(?::\d+)?)/get\.php\?([^\s"'<>]+)"#).unwrap();
    let tr_re = Regex::new(r"(?is)<tr[^>]*>(.*?)</tr>").unwrap();
    let td_re = Regex::new(r"(?is)<td[^>]*>(.*?)</td>").unwrap();
    let strip_tags_re = Regex::new(r"<[^>]+>").unwrap();

    let mut accounts: Vec<(String, String, String)> = Vec::new();
    let mut seen_acc: HashSet<(String, String, String)> = HashSet::new();

    for tag in tags {
        let feed_url = format!("{site}/feeds/posts/default/-/{tag}?alt=json&max-results=3");
        let Ok(resp) = feed_client.get(&feed_url).send().await else {
            continue;
        };
        if !resp.status().is_success() {
            continue;
        }
        let Ok(val) = resp.json::<Value>().await else {
            continue;
        };
        let Some(arr) = val
            .get("feed")
            .and_then(|f| f.get("entry"))
            .and_then(|e| e.as_array())
        else {
            continue;
        };

        for item in arr {
            let raw_html = item
                .get("content")
                .and_then(|c| c.get("$t"))
                .and_then(|t| t.as_str())
                .unwrap_or("");
            let unesc = unescape_basic_html(raw_html);

            for cap in get_php_re.captures_iter(&unesc) {
                let Some(base) = normalize_panel_base(&cap[1]) else {
                    continue;
                };
                let mut user = String::new();
                let mut pass = String::new();
                for kv in cap[2].split('&') {
                    if let Some((k, v)) = kv.split_once('=') {
                        if k.eq_ignore_ascii_case("username") {
                            user = v.trim().to_string();
                        } else if k.eq_ignore_ascii_case("password") {
                            pass = v.trim().to_string();
                        }
                    }
                }
                if !user.is_empty() && !pass.is_empty() {
                    let key = (base, user, pass);
                    if seen_acc.insert(key.clone()) {
                        accounts.push(key);
                    }
                }
            }

            for tr_cap in tr_re.captures_iter(&unesc) {
                let mut cols = Vec::with_capacity(4);
                for td_cap in td_re.captures_iter(&tr_cap[1]) {
                    let txt = strip_tags_re.replace_all(&td_cap[1], "").trim().to_string();
                    cols.push(txt);
                }
                if cols.len() >= 3 {
                    let srv_low = cols[0].to_ascii_lowercase();
                    if matches!(srv_low.as_str(), "server" | "host" | "url" | "")
                        || cols[1].is_empty()
                        || cols[2].is_empty()
                    {
                        continue;
                    }
                    if let Some(base) = normalize_panel_base(&cols[0]) {
                        let key = (base, cols[1].clone(), cols[2].clone());
                        if seen_acc.insert(key.clone()) {
                            accounts.push(key);
                        }
                    }
                }
            }
        }
    }

    if accounts.is_empty() {
        return Err("iptvregion: не найдено ни одного Xtream-аккаунта в лентах".to_string());
    }

    let country_pat = if spec.countries.is_empty() {
        "RU|RUS|RUSSIA|RUSSIAN|ROSSIYA|РОССИЯ|РУС|РФ|CIS|СНГ|BELARUS|БЕЛАРУСЬ|KAZAKH|KAZAKHSTAN|КАЗАХСТАН".to_string()
    } else {
        spec.countries.join("|")
    };
    let ru_cat_re = Arc::new(
        Regex::new(&format!(
            r"(?i)(?:^|[^A-Za-zА-Яа-яЁё])(?:{country_pat})(?:$|[^A-Za-zА-Яа-яЁё])"
        ))
        .unwrap(),
    );
    let nsfw_re = Arc::new(
        Regex::new(r"(?i)(?:xxx|ххх|18\+|adult|porn|порн|erot|эрот|взросл)").unwrap(),
    );

    let xt_client = Client::builder()
        .user_agent("okhttp/4.12.0")
        .connect_timeout(Duration::from_secs(4))
        .timeout(Duration::from_secs(6))
        .danger_accept_invalid_certs(true)
        .gzip(true)
        .build()
        .map_err(|e| e.to_string())?;

    // Этап 1: параллельный отбор активных панелей с RU-категориями и реальной отдачей видеопотока (без гео-блока)
    let sem = Arc::new(tokio::sync::Semaphore::new(20));
    let mut handles = Vec::with_capacity(accounts.len());
    for (base, user, pass) in accounts {
        let sem_c = sem.clone();
        let cli = xt_client.clone();
        let ru_re = ru_cat_re.clone();
        let nsfw_c = nsfw_re.clone();
        handles.push(tokio::spawn(async move {
            let _permit = sem_c.acquire().await;
            let uq = pct_encode_component(&user);
            let pq = pct_encode_component(&pass);
            let api = format!("{base}/player_api.php?username={uq}&password={pq}");

            let info: Value = cli.get(&api).send().await.ok()?.json().await.ok()?;
            let ui = info.get("user_info")?;
            let status_ok = ui.get("status").and_then(|v| v.as_str()) == Some("Active");
            let auth_ok = ui
                .get("auth")
                .map(|v| v.as_i64() == Some(1) || v.as_str() == Some("1"))
                .unwrap_or(false);
            if !status_ok || !auth_ok {
                return None;
            }

            let active_cons: u32 = ui
                .get("active_cons")
                .and_then(|v| v.as_str().and_then(|s| s.parse().ok()).or_else(|| v.as_u64().map(|n| n as u32)))
                .unwrap_or(0);
            let max_cons: u32 = ui
                .get("max_connections")
                .and_then(|v| v.as_str().and_then(|s| s.parse().ok()).or_else(|| v.as_u64().map(|n| n as u32)))
                .unwrap_or(1);
            let allow_m3u8 = ui
                .get("allowed_output_formats")
                .and_then(|v| v.as_array())
                .map(|arr| arr.iter().any(|x| x.as_str() == Some("m3u8")))
                .unwrap_or(false);

            let cats_val: Value = cli
                .get(&format!("{api}&action=get_live_categories"))
                .send()
                .await
                .ok()?
                .json()
                .await
                .ok()?;
            let mut ru_cats = Vec::new();
            for c in json_items_vec(cats_val) {
                let cid = c
                    .get("category_id")
                    .and_then(|v| v.as_str().map(|s| s.to_string()).or_else(|| v.as_i64().map(|n| n.to_string())))
                    .unwrap_or_default();
                let cname = c
                    .get("category_name")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .trim()
                    .to_string();
                if !cid.is_empty() && ru_re.is_match(&cname) && !nsfw_c.is_match(&cname) {
                    ru_cats.push((cid, cname));
                }
            }
            if ru_cats.is_empty() {
                return None;
            }

            let first_streams_val: Value = cli
                .get(&format!(
                    "{api}&action=get_live_streams&category_id={}",
                    pct_encode_component(&ru_cats[0].0)
                ))
                .send()
                .await
                .ok()?
                .json()
                .await
                .ok()?;
            let first_streams = json_items_vec(first_streams_val);
            if first_streams.is_empty() {
                return None;
            }

            // Canary-проверка 1–2 потоков: отсекаем гео-привязанные аккаунты (401/403 на /live/...)
            let exts: &[&'static str] = if allow_m3u8 { &["m3u8", "ts"] } else { &["ts"] };
            let mut playable_ext: Option<&'static str> = None;
            'outer: for s in first_streams.iter().take(2) {
                let sid = s
                    .get("stream_id")
                    .and_then(|v| v.as_i64().map(|n| n.to_string()).or_else(|| v.as_str().map(|x| x.to_string())))
                    .unwrap_or_default();
                if sid.is_empty() {
                    continue;
                }
                for &ext in exts {
                    let surl = format!("{base}/live/{uq}/{pq}/{sid}.{ext}");
                    if probe_xtream_canary(&cli, &surl).await {
                        playable_ext = Some(ext);
                        break 'outer;
                    }
                }
            }
            let ext = playable_ext?;
            let host = url::Url::parse(&base)
                .ok()
                .and_then(|u| u.host_str().map(|h| h.to_ascii_lowercase()))
                .unwrap_or_else(|| base.clone());

            Some(PlayableXtreamPanel {
                base,
                host,
                user,
                pass,
                ext,
                idle_slots: max_cons.saturating_sub(active_cons),
                first_cat_len: first_streams.len(),
                ru_cats,
            })
        }));
    }

    let mut playable = Vec::new();
    for h in handles {
        if let Ok(Some(p)) = h.await {
            playable.push(p);
        }
    }
    if playable.is_empty() {
        return Err("iptvregion: нет доступных без гео-блока RU Xtream-панелей".to_string());
    }

    // Сортируем: свободные слоты -> HLS .m3u8 -> богатые многокатегорийные букеты
    playable.sort_by(|a, b| {
        (b.idle_slots > 0)
            .cmp(&(a.idle_slots > 0))
            .then_with(|| (b.ext == "m3u8").cmp(&(a.ext == "m3u8")))
            .then_with(|| b.ru_cats.len().cmp(&a.ru_cats.len()))
            .then_with(|| b.first_cat_len.cmp(&a.first_cat_len))
    });

    let mut selected = Vec::new();
    let mut used_hosts = HashSet::new();
    let mut sig_counts: HashMap<(usize, usize), usize> = HashMap::new();
    for p in playable {
        if selected.len() >= 6 {
            break;
        }
        if !used_hosts.insert(p.host.clone()) {
            continue;
        }
        let sig = (p.ru_cats.len(), p.first_cat_len);
        let cnt = sig_counts.entry(sig).or_insert(0);
        if *cnt >= 2 {
            continue;
        }
        *cnt += 1;
        selected.push(p);
    }

    // Этап 2: выгружаем RU-каналы выбранных панелей, оставляя лучший FHD/HD-вариант каждого канала на панели
    let mut out_entries = Vec::new();
    for p in &selected {
        let uq = pct_encode_component(&p.user);
        let pq = pct_encode_component(&p.pass);
        let api = format!("{}/player_api.php?username={uq}&password={pq}", p.base);
        let mut best_by_key: HashMap<String, (u8, bool, Entry)> = HashMap::new();

        for (cid, cname) in p.ru_cats.iter().take(10) {
            let Ok(resp) = xt_client
                .get(&format!(
                    "{api}&action=get_live_streams&category_id={}",
                    pct_encode_component(cid)
                ))
                .send()
                .await
            else {
                continue;
            };
            let Ok(val) = resp.json::<Value>().await else {
                continue;
            };
            for s in json_items_vec(val) {
                let raw_name = s
                    .get("name")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .trim();
                if is_xtream_divider_row(raw_name) || nsfw_re.is_match(raw_name) {
                    continue;
                }
                let sid = s
                    .get("stream_id")
                    .and_then(|v| {
                        v.as_i64()
                            .map(|n| n.to_string())
                            .or_else(|| v.as_str().map(|x| x.to_string()))
                    })
                    .unwrap_or_default();
                if sid.is_empty() {
                    continue;
                }
                let nk = name_key(raw_name);
                if nk.is_empty() {
                    continue;
                }
                let q_tier = xtream_quality_tier(raw_name);
                let is_timeshift = nk.contains('+');

                if let Some((prev_q, _, _)) = best_by_key.get(&nk) {
                    if *prev_q >= q_tier {
                        continue;
                    }
                }

                let mut attrs = BTreeMap::new();
                attrs.insert("group-title".to_string(), cname.clone());
                if let Some(eid) = s
                    .get("epg_channel_id")
                    .and_then(|v| v.as_str())
                    .map(|x| x.trim())
                    .filter(|x| !x.is_empty() && !x.chars().all(|c| c.is_ascii_digit()))
                {
                    attrs.insert("tvg-id".to_string(), eid.to_string());
                }
                if let Some(icon) = s
                    .get("stream_icon")
                    .and_then(|v| v.as_str())
                    .map(|x| x.trim())
                    .filter(|x| x.starts_with("http://") || x.starts_with("https://"))
                {
                    attrs.insert("tvg-logo".to_string(), icon.to_string());
                }

                let mut headers = BTreeMap::new();
                headers.insert("User-Agent".to_string(), "okhttp/4.12.0".to_string());

                let entry = Entry {
                    name: clean_display_name(raw_name),
                    url: format!("{}/live/{uq}/{pq}/{sid}.{}", p.base, p.ext),
                    attrs,
                    headers,
                    source: spec.name.clone(),
                    priority: spec.priority,
                    sources: vec![spec.name.clone()],
                };
                best_by_key.insert(nk, (q_tier, is_timeshift, entry));
            }
        }

        let mut panel_items: Vec<(u8, bool, Entry)> = best_by_key.into_values().collect();
        panel_items.sort_by(|a, b| {
            a.1.cmp(&b.1)
                .then_with(|| b.0.cmp(&a.0))
                .then_with(|| a.2.name.cmp(&b.2.name))
        });
        for (_, _, e) in panel_items.into_iter().take(135) {
            out_entries.push(e);
        }
    }

    if out_entries.is_empty() {
        return Err("iptvregion: выбранные панели не вернули RU-потоков".to_string());
    }

    let mut m3u_buf = String::from("#EXTM3U\n");
    for e in &out_entries {
        m3u_buf.push_str(&format_entry(&e.name, &e.url, &e.attrs, Some(&e.headers), true));
        m3u_buf.push('\n');
    }
    let _ = atomic_write(dest, m3u_buf.as_bytes());
    info!(
        "iptvregion: отобрано {} рабочих RU Xtream-панелей ({} уникальных FHD/HD потоков)",
        selected.len(),
        out_entries.len()
    );
    Ok((out_entries, selected.len(), false))
}

// ---------------------------------------------------------------------------
// Публичный Telegram-сборщик без логина (t.me/s/<канал>)
// ---------------------------------------------------------------------------

fn unescape_basic_html(s: &str) -> String {
    s.replace("&amp;", "&")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
}

fn to_raw_playlist_url(u: &str) -> String {
    let gh_re = Regex::new(r"^https?://github\.com/([^/]+)/([^/]+)/(?:blob|raw)/(.+)$").unwrap();
    if let Some(c) = gh_re.captures(u) {
        return format!("https://raw.githubusercontent.com/{}/{}/{}", &c[1], &c[2], &c[3]);
    }
    let pb_re = Regex::new(r"^https?://pastebin\.com/([A-Za-z0-9_]+)$").unwrap();
    if let Some(c) = pb_re.captures(u) {
        if &c[1] != "raw" {
            return format!("https://pastebin.com/raw/{}", &c[1]);
        }
    }
    u.to_string()
}

pub async fn run_telegram_grab(env: &EnvConfig) {
    if env.telegram_channels.is_empty() {
        return;
    }
    let out_dir = env.sources_dir.join("telegram");
    let _ = fs::create_dir_all(&out_dir);
    let client = build_http_client(25, Some(&env.telegram_proxy));

    let post_re = Regex::new(r#"data-post="[^/]+/(\d+)""#).unwrap();
    let link_re = Regex::new(r#"href="(https?://[^"]+)""#).unwrap();
    let hint_re = Regex::new(
        r"(?i)(\.m3u8?($|\?))|raw\.githubusercontent\.com|gist\.githubusercontent\.com|pastebin\.com/raw|github\.com/[^/]+/[^/]+/(blob|raw)/|(?:new\.)?m3u\.su/[A-Za-z0-9_-]+|(?:git|gist)\.axenov\.dev/[^/]+/[^/]+/(?:raw|src)/|dl\.dropbox(?:usercontent)?\.com/.+\.m3u8?|/playlist|get\.php\?.*type=m3u",
    )
    .unwrap();
    let skip_re = Regex::new(
        r"(?i)(t\.me|telegram\.org|youtu\.?be|vk\.cc|u\.to|dzen\.ru|tbank\.ru|instagram|facebook)",
    )
    .unwrap();

    let state_path = env.state_dir.join("telegram.json");
    let mut state: BTreeMap<String, Value> = read_json_or(&state_path, BTreeMap::new());
    let mut kept = 0usize;

    for ch in &env.telegram_channels {
        let mut links: HashSet<(u64, String)> = HashSet::new();
        let mut before: Option<u64> = None;
        let mut scrape_err: Option<String> = None;

        for _ in 0..env.telegram_pages {
            let url = match before {
                Some(b) => format!("https://t.me/s/{ch}?before={b}"),
                None => format!("https://t.me/s/{ch}"),
            };
            let html = match client.get(&url).send().await {
                Ok(r) if r.status().is_success() => match r.text().await {
                    Ok(t) => t,
                    Err(e) => {
                        scrape_err = Some(e.to_string());
                        break;
                    }
                },
                Ok(r) => {
                    scrape_err = Some(format!("HTTP {}", r.status()));
                    break;
                }
                Err(e) => {
                    scrape_err = Some(e.to_string());
                    break;
                }
            };

            let mut min_id: Option<u64> = None;
            for block in html.split("<div class=\"tgme_widget_message_wrap") {
                let Some(pm) = post_re.captures(block) else {
                    continue;
                };
                let Ok(pid) = pm[1].parse::<u64>() else {
                    continue;
                };
                min_id = Some(min_id.map_or(pid, |m| m.min(pid)));
                for cap in link_re.captures_iter(block) {
                    let href = unescape_basic_html(&cap[1]);
                    let host = href.split('/').nth(2).unwrap_or("");
                    if skip_re.is_match(host) || !hint_re.is_match(&href) {
                        continue;
                    }
                    links.insert((pid, to_raw_playlist_url(&href)));
                }
            }
            match min_id {
                Some(m) => before = Some(m),
                None => break,
            }
        }

        if let Some(err) = scrape_err {
            if links.is_empty() {
                warn!(
                    "telegram @{ch}: превью недоступно ({err}){}",
                    if env.telegram_proxy.is_empty() {
                        " — t.me блокируется в РФ, при необходимости задайте TELEGRAM_PROXY"
                    } else {
                        ""
                    }
                );
                continue;
            }
        }

        let mut sorted: Vec<(u64, String)> = links.into_iter().collect();
        sorted.sort_by(|a, b| b.cmp(a));
        for (pid, url) in sorted {
            let Ok(resp) = client.get(&url).send().await else {
                continue;
            };
            if !resp.status().is_success() {
                continue;
            }
            let Ok(bytes) = resp.bytes().await else {
                continue;
            };
            let text = String::from_utf8_lossy(&bytes);
            let trimmed = text.trim_start_matches(['\u{feff}', ' ', '\r', '\n']);
            let cnt = trimmed.matches("#EXTINF").count();
            if !trimmed.starts_with("#EXTM3U") || cnt < 5 {
                continue;
            }
            let fname = format!("{ch}_{pid}_{}.m3u", short_hash(&url, 8));
            if atomic_write(&out_dir.join(&fname), text.as_bytes()).is_ok() {
                state.insert(
                    fname.clone(),
                    json!({
                        "url": url,
                        "post": pid,
                        "fetched": now_f64(),
                        "entries": cnt,
                    }),
                );
                kept += 1;
                info!("telegram +{fname} ({cnt} записей) <- {url}");
            }
        }
    }

    // Удаляем устаревшие файлы старше keep_days
    if let Ok(rd) = fs::read_dir(&out_dir) {
        for entry in rd.flatten() {
            let p = entry.path();
            if p.extension().and_then(|s| s.to_str()) != Some("m3u") {
                continue;
            }
            let expired = entry
                .metadata()
                .and_then(|m| m.modified())
                .ok()
                .and_then(|t| SystemTime::now().duration_since(t).ok())
                .map(|d| d.as_secs() > env.telegram_keep_days * 86400)
                .unwrap_or(false);
            if expired {
                let _ = fs::remove_file(&p);
                if let Some(name) = p.file_name().and_then(|s| s.to_str()) {
                    state.remove(name);
                }
            }
        }
    }
    let _ = write_json(&state_path, &state);
    if kept > 0 {
        info!("telegram: обновлено плейлистов {kept}");
    }
}

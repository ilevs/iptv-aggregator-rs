//! Загрузка всех типов источников (HTTP raw, GitHub API `highest_version`, Gist,
//! `iptv-org` JSON API, локальный `glob`, `XTREAM_SOURCES` и публичный `t.me/s` без логина).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::Path;
use std::time::{Duration, SystemTime};

use regex::Regex;
use reqwest::Client;
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::{info, warn};

use crate::m3u::{format_entry, has_cyrillic, parse_m3u};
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

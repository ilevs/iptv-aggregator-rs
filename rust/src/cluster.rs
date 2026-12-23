//! Кластеризация дублей (ТОЛЬКО по живым проверенным потокам + `virtual_channels`),
//! назначение кнопок `1..22` и `100..`, пайплайны `merge` и `extractor`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::sync::Arc;
use std::time::Instant;

use regex::Regex;
use serde_json::{json, Value};
use tracing::{info, warn};
use url::Url;

use crate::categories::{assign_category_numbers, classify_channel_group, is_nsfw_channel};
use crate::hls_checker::HlsChecker;
use crate::m3u::{
    clean_display_name, digits_sig, format_entry, has_cyrillic, m3u_header, name_key, norm_tvg_id,
    parse_m3u, CATCHUP_KEYS,
};
use crate::models::{
    atomic_write, iso_now, load_aliases_cfg, load_sources_cfg, now_f64, read_json_or, short_hash,
    trim_heap, write_json, AliasesConfig, CVResult, Channel, ChannelBackend, Entry, EnvConfig,
    EpgChannelInfo, EpgChannelsFile, HealthEntry, IptvOrgChannel, SourcesConfig, Verdict,
    VirtualChannelSpec,
};
use crate::sources::{
    build_http_client, dedupe_urls, fetch_all_sources, global_filter, load_iptvorg_api_entries,
    load_iptvorg_channels,
};
use crate::validator::{cv_cache_key, validate_pool, validate_stream, OcrPool};

struct Dsu {
    p: HashMap<String, String>,
}

impl Dsu {
    fn new() -> Self {
        Self { p: HashMap::new() }
    }

    fn add(&mut self, x: &str) {
        if !self.p.contains_key(x) {
            self.p.insert(x.to_string(), x.to_string());
        }
    }

    fn find(&mut self, x: &str) -> String {
        self.add(x);
        let mut root = x.to_string();
        while self.p[&root] != root {
            root = self.p[&root].clone();
        }
        let mut cur = x.to_string();
        while self.p[&cur] != root {
            let nxt = self.p[&cur].clone();
            self.p.insert(cur, root.clone());
            cur = nxt;
        }
        root
    }

    fn union(&mut self, a: &str, b: &str) {
        let mut ra = self.find(a);
        let mut rb = self.find(b);
        if ra == rb {
            return;
        }
        if ra.starts_with("v:") && rb.starts_with("v:") {
            info!("не склеиваю два виртуальных канала {ra} и {rb} (через {a} <-> {b})");
            return;
        }
        if rb.starts_with("v:") || (!ra.starts_with("v:") && rb < ra) {
            std::mem::swap(&mut ra, &mut rb);
        }
        self.p.insert(rb, ra);
    }
}

fn entry_nodes(e: &Entry) -> (Option<String>, Option<String>) {
    let mut nk = name_key(&e.name);
    if nk.is_empty() {
        if let Some(tn) = e.attrs.get("tvg-name") {
            nk = name_key(tn);
        }
    }
    let tid = e
        .attrs
        .get("tvg-id")
        .map(|s| norm_tvg_id(s))
        .unwrap_or_default();
    (
        if nk.is_empty() { None } else { Some(format!("n:{nk}")) },
        if tid.is_empty() { None } else { Some(format!("i:{tid}")) },
    )
}

fn alias_node(a: &str) -> Option<String> {
    if let Some(rest) = a.strip_prefix("id:") {
        let t = norm_tvg_id(rest);
        if t.is_empty() {
            None
        } else {
            Some(format!("i:{t}"))
        }
    } else {
        let k = name_key(a);
        if k.is_empty() {
            None
        } else {
            Some(format!("n:{k}"))
        }
    }
}

fn slug(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut prev_dash = false;
    for ch in s.to_lowercase().chars() {
        if ch.is_ascii_alphanumeric()
            || matches!(ch, 'а'..='я' | '.' | '+' | '_' | '-')
        {
            out.push(ch);
            prev_dash = ch == '-';
        } else if !prev_dash {
            out.push('-');
            prev_dash = true;
        }
    }
    let trimmed = out.trim_matches('-');
    let res: String = trimmed.chars().take(80).collect();
    if res.is_empty() {
        short_hash(s, 8)
    } else {
        res
    }
}

fn cluster_alive(
    alive_entries: &[&Entry],
    aliases: &AliasesConfig,
    channels_db: &HashMap<String, IptvOrgChannel>,
    epg_index: &HashMap<String, EpgChannelInfo>,
) -> (Dsu, HashMap<String, VirtualChannelSpec>) {
    let mut dsu = Dsu::new();
    let mut vmap: HashMap<String, VirtualChannelSpec> = HashMap::new();

    // 0. Закреплённые виртуальные каналы (1..22) — корни, не склеиваются между собой
    for vc in &aliases.virtual_channels {
        let v = format!("v:{}", vc.key);
        dsu.add(&v);
        vmap.insert(v.clone(), vc.clone());
        let mut all_aliases = vec![vc.name.clone(), format!("id:{}", vc.tvg_id)];
        all_aliases.extend(vc.aliases.iter().cloned());
        for a in all_aliases {
            if !a.is_empty() {
                if let Some(node) = alias_node(&a) {
                    dsu.union(&v, &node);
                }
            }
        }
    }

    // 1. Мажоритарная связь tvg-id <-> имя ТОЛЬКО по живым потокам (мёртвые строки не отравляют граф)
    let mut id_names: HashMap<String, HashMap<String, usize>> = HashMap::new();
    for e in alive_entries {
        let (n, i) = entry_nodes(e);
        if let Some(ref nn) = n {
            dsu.add(nn);
        }
        match (n, i) {
            (Some(nn), Some(ii)) => {
                *id_names.entry(ii).or_default().entry(nn).or_insert(0) += 1;
            }
            (None, Some(ii)) => dsu.add(&ii),
            _ => {}
        }
    }

    let bad_ids: HashSet<String> = id_names
        .iter()
        .filter(|(_, counts)| counts.len() > 4)
        .map(|(i, _)| i.clone())
        .collect();

    for (i, counts) in &id_names {
        if bad_ids.contains(i) {
            dsu.add(i);
            continue;
        }
        let Some((top_n, &top_cnt)) = counts.iter().max_by_key(|(_, &cnt)| cnt) else {
            continue;
        };
        let top_sig = digits_sig(&top_n[2..]);
        for (n, &cnt) in counts {
            if n != top_n
                && ((cnt as f64) < (top_cnt as f64) * 0.34 || digits_sig(&n[2..]) != top_sig)
            {
                continue;
            }
            dsu.union(n, i);
        }
    }

    // 2. iptv-org channels.json alt_names (при совпадении цифр/таймшифта)
    let db_lower: HashMap<String, &IptvOrgChannel> = channels_db
        .iter()
        .map(|(k, v)| (k.to_lowercase(), v))
        .collect();
    let i_nodes: Vec<String> = dsu
        .p
        .keys()
        .filter(|x| x.starts_with("i:"))
        .cloned()
        .collect();
    for node in i_nodes {
        if bad_ids.contains(&node) {
            continue;
        }
        if let Some(ch) = db_lower.get(&node[2..]) {
            let sig = digits_sig(&name_key(&ch.name));
            let mut names = vec![ch.name.as_str()];
            for an in &ch.alt_names {
                names.push(an.as_str());
            }
            for nm in names {
                let k = name_key(nm);
                let nk_node = format!("n:{k}");
                if !k.is_empty() && dsu.p.contains_key(&nk_node) && digits_sig(&k) == sig {
                    dsu.union(&node, &nk_node);
                }
            }
        }
    }

    // 3. EPG: прикрепляется только к одному существующему кластеру и никогда не склеивает два канала
    for (eid, info) in epg_index {
        let mut keys = Vec::new();
        for x in &info.names {
            let k = name_key(x);
            if !k.is_empty() && !keys.contains(&k) {
                keys.push(k);
            }
        }
        if keys.is_empty() || keys.len() > 6 {
            continue;
        }
        let sig = digits_sig(&keys[0]);
        let mut cands: Vec<String> = Vec::new();
        let nid = norm_tvg_id(eid);
        if !nid.is_empty() {
            let inode = format!("i:{nid}");
            if dsu.p.contains_key(&inode) && !bad_ids.contains(&inode) {
                cands.push(inode);
            }
        }
        for k in &keys {
            let nnode = format!("n:{k}");
            if dsu.p.contains_key(&nnode) && digits_sig(k) == sig && !cands.contains(&nnode) {
                cands.push(nnode);
            }
        }
        let roots: HashSet<String> = cands.iter().map(|c| dsu.find(c)).collect();
        if roots.len() > 1 {
            let primary_n = format!("n:{}", keys[0]);
            if dsu.p.contains_key(&primary_n) {
                cands = vec![primary_n];
            } else if cands.first().map(|c| c.starts_with("i:")).unwrap_or(false) {
                cands.truncate(1);
            } else {
                cands.clear();
            }
        }
        if let Some(target) = cands.first() {
            dsu.union(&format!("e:{eid}"), target);
        }
    }

    (dsu, vmap)
}

pub fn build_channels(
    entries: &[Entry],
    verdicts: &HashMap<String, Verdict>,
    aliases: &AliasesConfig,
    channels_db: &HashMap<String, IptvOrgChannel>,
    epg_file: &EpgChannelsFile,
    cfg: &SourcesConfig,
    env: &EnvConfig,
) -> Vec<Channel> {
    let alive_entries: Vec<&Entry> = entries
        .iter()
        .filter(|e| verdicts.get(&e.url).map(|v| v.alive).unwrap_or(false))
        .collect();

    let epg_index = &epg_file.channels;
    let (mut dsu, vmap) = cluster_alive(&alive_entries, aliases, channels_db, epg_index);

    let all_nodes: Vec<String> = dsu.p.keys().cloned().collect();
    let mut members: HashMap<String, Vec<String>> = HashMap::new();
    for node in all_nodes {
        let root = dsu.find(&node);
        members.entry(root).or_default().push(node);
    }

    let mut by_root: HashMap<String, Vec<&Entry>> = HashMap::new();
    for &e in &alive_entries {
        let (n, i) = entry_nodes(e);
        if let Some(node) = n.or(i) {
            let root = dsu.find(&node);
            by_root.entry(root).or_default().push(e);
        }
    }
    for v in vmap.keys() {
        let root = dsu.find(v);
        by_root.entry(root).or_default();
    }

    let group_rules: Vec<(String, Regex)> = aliases
        .groups
        .iter()
        .filter_map(|(g, rx)| Regex::new(rx).ok().map(|r| (g.clone(), r)))
        .collect();
    let db_lower: HashMap<String, IptvOrgChannel> = channels_db
        .iter()
        .map(|(k, v)| (k.to_lowercase(), v.clone()))
        .collect();

    let epg_src_rank: HashMap<&str, usize> = epg_file
        .sources
        .iter()
        .enumerate()
        .map(|(idx, s)| (s.as_str(), idx))
        .collect();

    let max_b = cfg.check.max_backends.max(1);
    let mut channels: Vec<Channel> = Vec::new();

    for (root, es) in by_root {
        let vc = vmap.get(&root);
        if es.is_empty() && vc.is_none() {
            continue;
        }
        let empty_nodes = Vec::new();
        let nodes = members.get(&root).unwrap_or(&empty_nodes);

        // 1. Выбор точного tvg_id (без fuzzy-галлюцинаций)
        let mut tid_counts: HashMap<String, usize> = HashMap::new();
        let mut norm_counts: HashMap<String, usize> = HashMap::new();
        for e in &es {
            if let Some(raw_tid) = e.attrs.get("tvg-id") {
                let ntid = norm_tvg_id(raw_tid);
                if !ntid.is_empty() {
                    *tid_counts.entry(raw_tid.clone()).or_insert(0) += 1;
                    *norm_counts.entry(ntid).or_insert(0) += 1;
                }
            }
        }

        let mut epg_ids: Vec<&str> = nodes
            .iter()
            .filter_map(|n| n.strip_prefix("e:"))
            .collect();
        epg_ids.sort_by_key(|&eid| {
            let cnt = norm_counts.get(&norm_tvg_id(eid)).copied().unwrap_or(0) as isize;
            let src_rank = epg_index
                .get(eid)
                .and_then(|info| epg_src_rank.get(info.src.as_str()).copied())
                .unwrap_or(9);
            (-cnt, src_rank, eid.len())
        });

        let tvg_id = if let Some(v) = vc.filter(|v| !v.tvg_id.is_empty()) {
            if epg_index.is_empty() || epg_index.contains_key(&v.tvg_id) {
                v.tvg_id.clone()
            } else if let Some(&best_eid) = epg_ids.first() {
                best_eid.to_string()
            } else {
                v.tvg_id.clone()
            }
        } else if let Some(&best_eid) = epg_ids.first() {
            best_eid.to_string()
        } else {
            tid_counts
                .into_iter()
                .max_by_key(|(_, c)| *c)
                .map(|(t, _)| t)
                .unwrap_or_default()
        };

        // 2. Имя канала (кириллица -> частота среди живых -> приоритет -> краткость)
        let mut name_counts: HashMap<String, usize> = HashMap::new();
        let mut best_prio: HashMap<String, i32> = HashMap::new();
        for e in &es {
            if !e.name.is_empty() {
                let cn = clean_display_name(&e.name);
                if !cn.is_empty() {
                    *name_counts.entry(cn.clone()).or_insert(0) += 1;
                    let bp = best_prio.entry(cn).or_insert(99);
                    *bp = (*bp).min(e.priority);
                }
            }
        }

        let name = if let Some(v) = vc {
            v.name.clone()
        } else if !name_counts.is_empty() {
            let mut cands: Vec<(String, usize)> = name_counts.into_iter().collect();
            cands.sort_by_key(|(nm, cnt)| {
                (
                    !has_cyrillic(nm),
                    -(*cnt as isize),
                    best_prio.get(nm).copied().unwrap_or(9),
                    nm.chars().count(),
                )
            });
            cands[0].0.clone()
        } else {
            epg_index
                .get(&tvg_id)
                .and_then(|info| info.names.first().cloned())
                .unwrap_or_else(|| tvg_id.clone())
        };

        // 3. Ключ, фильтрация 18+, многофакторная категория и логотип
        let key = if let Some(v) = vc {
            v.key.clone()
        } else {
            let nk = name_key(&name);
            let base = if !tvg_id.is_empty() {
                &tvg_id
            } else if !nk.is_empty() {
                &nk
            } else {
                &name
            };
            slug(base)
        };

        let raw_groups: Vec<&str> = es
            .iter()
            .map(|e| e.group())
            .filter(|g| !g.is_empty())
            .collect();
        if vc.is_none() && is_nsfw_channel(&name, &tvg_id, &key, &raw_groups, &db_lower) {
            continue;
        }

        let group = classify_channel_group(
            &name,
            &tvg_id,
            &key,
            vc.map(|v| v.group.as_str()),
            &raw_groups,
            &group_rules,
            &db_lower,
        );

        let mut es_by_prio = es.clone();
        es_by_prio.sort_by_key(|e| e.priority);
        let logo = es_by_prio
            .iter()
            .filter_map(|e| e.attrs.get("tvg-logo").filter(|s| !s.is_empty()))
            .next()
            .cloned()
            .or_else(|| {
                epg_index
                    .get(&tvg_id)
                    .map(|info| info.icon.clone())
                    .filter(|s| !s.is_empty())
            })
            .unwrap_or_default();

        let mut catchup = BTreeMap::new();
        for e in &es_by_prio {
            if e.attrs.contains_key("catchup-source") || e.attrs.contains_key("catchup") {
                for &ck in CATCHUP_KEYS {
                    if let Some(val) = e.attrs.get(ck).filter(|s| !s.is_empty()) {
                        catchup.insert(ck.to_string(), val.clone());
                    }
                }
                if !catchup.is_empty() {
                    break;
                }
            }
        }

        // 4. Сортировка бэкендов по стабильности и реальному качеству:
        //    прямые безлимитные CDN HD (>=720p) ставятся выше бесплатных 1-поточных Xtream-аккаунтов (iptvregion),
        //    чтобы в прайм-тайм и в статическом playlist.m3u первый поток не упирался в занятый слот 1/1.
        let mut sorted_alive = es;
        sorted_alive.sort_by_key(|e| {
            let v = &verdicts[&e.url];
            let q_rank = v.cv.as_ref().map(|c| c.quality_rank()).unwrap_or(8);
            let is_free_xtream = e.source == "iptvregion"
                && crate::hls_checker::xtream_account_key(&e.url).is_some();
            let hd_tier = if q_rank <= 3 {
                // Оба >= 720p: прямой CDN выше 1-слотового публичного Xtream
                if is_free_xtream { 1 } else { 0 }
            } else {
                2
            };
            (
                if v.flaky { 2 } else { 0 },
                if e.priority == 0 { 0 } else { 1 },
                hd_tier,
                q_rank,
                e.priority,
                if v.method == "head" { 1 } else { 0 },
                v.lat.unwrap_or(9999),
            )
        });

        let mut backends = Vec::new();
        for e in sorted_alive.into_iter().take(max_b) {
            let v = &verdicts[&e.url];
            let mut hdr = if !v.headers.is_empty() {
                v.headers.clone()
            } else {
                e.headers.clone()
            };
            hdr.retain(|_, val| !val.is_empty());
            if hdr.len() == 1 && hdr.get("User-Agent").map(|s| s.as_str()) == Some(&env.default_ua) {
                hdr.clear();
            }
            let (res, fps, codec, has_audio) = match &v.cv {
                Some(cv) if cv.width > 0 && cv.height > 0 => (
                    format!("{}x{}", cv.width, cv.height),
                    cv.fps,
                    cv.codec.clone(),
                    cv.has_audio,
                ),
                _ => (String::new(), 0.0, String::new(), false),
            };
            let mut b_catchup = BTreeMap::new();
            for &ck in CATCHUP_KEYS {
                if let Some(val) = e.attrs.get(ck).filter(|s| !s.is_empty()) {
                    b_catchup.insert(ck.to_string(), val.clone());
                }
            }
            let mut srcs = e.sources.clone();
            srcs.sort();
            srcs.dedup();
            backends.push(ChannelBackend {
                url: e.url.clone(),
                src: e.source.clone(),
                srcs,
                priority: e.priority,
                latency_ms: v.lat,
                method: if v.method.is_empty() {
                    None
                } else {
                    Some(v.method.clone())
                },
                flaky: v.flaky,
                headers: hdr,
                res,
                fps,
                codec,
                has_audio,
                catchup: b_catchup,
            });
        }

        channels.push(Channel {
            key,
            name,
            tvg_id,
            group,
            logo,
            number: vc.and_then(|v| v.number),
            catchup,
            backends,
            is_virtual: vc.is_some(),
        });
    }

    // Уникальность ключей
    let mut seen_keys: HashMap<String, usize> = HashMap::new();
    for ch in &mut channels {
        let cnt = seen_keys.entry(ch.key.clone()).or_insert(0);
        *cnt += 1;
        if *cnt > 1 {
            ch.key = format!("{}~{}", ch.key, *cnt);
        }
    }

    // Назначаем стабильные номера внутри выделенных диапазонов категорий (1..22 и 100..1999)
    assign_category_numbers(&mut channels, env);
    channels
}

pub fn write_outputs(
    channels: &[Channel],
    sources_status: &BTreeMap<String, Value>,
    stats: Value,
    env: &EnvConfig,
) {
    let mut epg_urls = vec![format!("{}/epg.xml.gz", env.public_base_url)];
    for u in &env.extra_epg {
        if !epg_urls.contains(u) {
            epg_urls.push(u.clone());
        }
    }
    let head = m3u_header(&epg_urls);

    let mut full_lines = Vec::with_capacity(channels.len() * 2);
    for ch in channels {
        for (idx, b) in ch.backends.iter().enumerate() {
            let mut attrs = BTreeMap::new();
            if !ch.tvg_id.is_empty() {
                attrs.insert("tvg-id".to_string(), ch.tvg_id.clone());
            }
            attrs.insert("tvg-name".to_string(), ch.name.clone());
            if !ch.logo.is_empty() {
                attrs.insert("tvg-logo".to_string(), ch.logo.clone());
            }
            if let Some(num) = ch.number {
                attrs.insert("tvg-chno".to_string(), num.to_string());
            }
            attrs.insert("group-title".to_string(), ch.group.clone());
            for (k, v) in &b.catchup {
                attrs.insert(k.clone(), v.clone());
            }
            attrs.insert("x-key".to_string(), ch.key.clone());
            attrs.insert("x-prio".to_string(), (idx + 1).to_string());
            attrs.insert("x-src".to_string(), b.src.clone());
            if !b.res.is_empty() {
                attrs.insert("x-res".to_string(), b.res.clone());
            }
            full_lines.push(format_entry(&ch.name, &b.url, &attrs, Some(&b.headers), true));
        }
    }

    let merged_body = format!("{head}\n{}\n", full_lines.join("\n"));
    let _ = atomic_write(&env.out_dir.join("merged.m3u"), merged_body.as_bytes());

    // Индивидуальные плейлисты виртуальных каналов (/channel/<key>.m3u)
    let cdir = env.out_dir.join("channel");
    let _ = fs::create_dir_all(&cdir);
    for ch in channels.iter().filter(|c| c.is_virtual) {
        let mut lines = Vec::with_capacity(ch.backends.len());
        for (i, b) in ch.backends.iter().enumerate() {
            let mut attrs = BTreeMap::new();
            attrs.insert("tvg-id".to_string(), ch.tvg_id.clone());
            attrs.insert("group-title".to_string(), ch.name.clone());
            if !ch.logo.is_empty() {
                attrs.insert("tvg-logo".to_string(), ch.logo.clone());
            }
            let title = if b.res.is_empty() {
                format!("{} #{} [{}]", ch.name, i + 1, b.src)
            } else {
                format!("{} #{} [{}, {}]", ch.name, i + 1, b.src, b.res)
            };
            lines.push(format_entry(&title, &b.url, &attrs, Some(&b.headers), true));
        }
        let content = format!("{head}\n{}\n", lines.join("\n"));
        let _ = atomic_write(&cdir.join(format!("{}.m3u", ch.key)), content.as_bytes());
    }

    let _ = write_json(&env.out_dir.join("channels.json"), &channels);

    let mut epg_ids: Vec<String> = channels
        .iter()
        .filter(|c| !c.tvg_id.is_empty() && !c.backends.is_empty())
        .map(|c| c.tvg_id.clone())
        .collect();
    epg_ids.sort();
    epg_ids.dedup();
    let _ = write_json(&env.out_dir.join("epg_ids.json"), &epg_ids);

    let mut hist: BTreeMap<String, usize> = BTreeMap::new();
    let mut active_channels = 0usize;
    let mut total_backends = 0usize;
    let mut virtual_map = serde_json::Map::new();

    for ch in channels {
        if !ch.backends.is_empty() {
            active_channels += 1;
        }
        total_backends += ch.backends.len();
        let bucket = ch.backends.len().min(15).to_string();
        *hist.entry(bucket).or_insert(0) += 1;
        if ch.is_virtual {
            let arr: Vec<Value> = ch
                .backends
                .iter()
                .map(|b| {
                    json!({
                        "src": b.src,
                        "latency_ms": b.latency_ms,
                        "res": b.res,
                        "fps": b.fps,
                    })
                })
                .collect();
            virtual_map.insert(ch.key.clone(), Value::Array(arr));
        }
    }

    let mut status_obj = stats.as_object().cloned().unwrap_or_default();
    status_obj.insert("channels".to_string(), json!(active_channels));
    status_obj.insert("channels_total".to_string(), json!(channels.len()));
    status_obj.insert("backends".to_string(), json!(total_backends));
    status_obj.insert("backends_per_channel".to_string(), json!(hist));
    status_obj.insert("virtual".to_string(), Value::Object(virtual_map));
    status_obj.insert("sources".to_string(), json!(sources_status));

    let _ = write_json(&env.out_dir.join("status.json"), &Value::Object(status_obj));
}

fn base_brand_key(raw_name: &str) -> String {
    let head = raw_name.split('|').next().unwrap_or(raw_name);
    let nk = name_key(head);
    let filtered: Vec<&str> = nk
        .split_whitespace()
        .filter(|w| {
            !w.starts_with('+')
                && !matches!(
                    *w,
                    "orbita" | "int" | "international" | "plus" | "plius" | "msk"
                )
        })
        .collect();
    filtered.join(" ")
}

/// Отбраковывает промо-ролики и технические заставки, которые транслируют один и тот же
/// малоподвижный видеокадр (`dHash` с расстоянием Хэмминга <= 3 и `motion_mad < 6.5`) сразу
/// на несколько РАЗНЫХ телеканалов (например, рекламная петля `cinerama.uz` и её рестримеры).
fn reject_cross_channel_duplicate_slates(
    entries: &[Entry],
    verdicts: &mut HashMap<String, Verdict>,
    new_health: &mut HashMap<String, HealthEntry>,
    env: &EnvConfig,
) -> usize {
    struct Cand {
        url: String,
        ck: String,
        host: String,
        brand: String,
        dhash: u64,
        motion_mad: f32,
        top2_bg: f32,
    }

    let mut cands: Vec<Cand> = Vec::new();
    for e in entries {
        let Some(v) = verdicts.get(&e.url) else {
            continue;
        };
        if !v.alive {
            continue;
        }
        let Some(ref cv) = v.cv else {
            continue;
        };
        if !cv.ok || cv.dhash.is_empty() {
            continue;
        }
        let Ok(dh) = u64::from_str_radix(&cv.dhash, 16) else {
            continue;
        };
        if dh == 0 || dh == u64::MAX {
            continue;
        }
        let brand = base_brand_key(&e.name);
        if brand.is_empty() {
            continue;
        }
        let host = Url::parse(&e.url)
            .ok()
            .and_then(|u| u.host_str().map(|h| h.to_ascii_lowercase()))
            .unwrap_or_default();
        let hdr = if !v.headers.is_empty() {
            &v.headers
        } else {
            &e.headers
        };
        let ck = cv_cache_key(&e.url, hdr);
        cands.push(Cand {
            url: e.url.clone(),
            ck,
            host,
            brand,
            dhash: dh,
            motion_mad: cv.motion_mad,
            top2_bg: cv.top2_bg,
        });
    }

    if cands.len() < 2 {
        return 0;
    }

    // DSU по индексам кандидатов с расстоянием Хэмминга dHash <= 3
    let n = cands.len();
    let mut parent: Vec<usize> = (0..n).collect();
    fn find_idx(p: &mut [usize], mut x: usize) -> usize {
        while p[x] != x {
            p[x] = p[p[x]];
            x = p[x];
        }
        x
    }
    for i in 0..n {
        for j in (i + 1)..n {
            if (cands[i].dhash ^ cands[j].dhash).count_ones() <= 3 {
                let ri = find_idx(&mut parent, i);
                let rj = find_idx(&mut parent, j);
                if ri != rj {
                    parent[rj] = ri;
                }
            }
        }
    }

    let mut groups: HashMap<usize, Vec<usize>> = HashMap::new();
    for i in 0..n {
        let r = find_idx(&mut parent, i);
        groups.entry(r).or_default().push(i);
    }

    let cache_path = env.state_dir.join("cv_health.json");
    let mut cv_cache: HashMap<String, CVResult> = read_json_or(&cache_path, HashMap::new());
    let mut cache_dirty = false;
    let mut rejected = 0usize;

    for idxs in groups.values() {
        if idxs.len() < 2 {
            continue;
        }
        let global_brands: HashSet<&str> = idxs.iter().map(|&i| cands[i].brand.as_str()).collect();
        let mut by_host: HashMap<&str, HashSet<&str>> = HashMap::new();
        for &i in idxs {
            if !cands[i].host.is_empty() {
                by_host
                    .entry(cands[i].host.as_str())
                    .or_default()
                    .insert(cands[i].brand.as_str());
            }
        }
        let low_motion = idxs.iter().all(|&i| cands[i].motion_mad < 6.5);
        let same_host_low_motion = low_motion
            && by_host.values().any(|bs| bs.len() >= 2)
            && idxs.iter().any(|&i| cands[i].top2_bg > 0.55);
        // Для анимированных заглушек (motion >= 6.5, напр. космос «Сити Эдем» или промо LimeHD):
        // либо >= 4 разных брендов на одном хосте, либо >= 2 разных брендов на одном хосте с идентичным кадром (Хэмминг <= 1)
        let exact_pair_on_same_host = idxs.iter().enumerate().any(|(pos, &a)| {
            !cands[a].host.is_empty()
                && idxs[pos + 1..].iter().any(|&b| {
                    cands[a].host == cands[b].host
                        && cands[a].brand != cands[b].brand
                        && (cands[a].dhash ^ cands[b].dhash).count_ones() <= 1
                })
        });
        let same_host_animated_loop =
            by_host.values().any(|bs| bs.len() >= 4) || exact_pair_on_same_host;

        if !(low_motion && global_brands.len() >= 3)
            && !same_host_low_motion
            && !same_host_animated_loop
        {
            continue;
        }

        let reason_short = format!(
            "одинаковая видео-заглушка сразу на {} разных каналах",
            global_brands.len()
        );
        let sample_brands: Vec<&str> = global_brands.iter().copied().take(5).collect();
        info!(
            "CV dHash-детектор отсеял общую видео-заглушку ({} URL, {} каналов: {:?})",
            idxs.len(),
            global_brands.len(),
            sample_brands
        );

        for &i in idxs {
            let c = &cands[i];
            if let Some(v) = verdicts.get_mut(&c.url) {
                if v.alive {
                    v.alive = false;
                    v.reason = format!("cv:duplicate_slate: {reason_short}");
                    rejected += 1;
                }
                if let Some(ref mut cv) = v.cv {
                    cv.ok = false;
                    cv.kind = "duplicate_slate".to_string();
                    cv.reason = reason_short.clone();
                }
            }
            if let Some(h) = new_health.get_mut(&c.url) {
                h.last_ok = None;
                h.reason = format!("cv:duplicate_slate: {reason_short}");
            }
            if let Some(ce) = cv_cache.get_mut(&c.ck) {
                ce.ok = false;
                ce.kind = "duplicate_slate".to_string();
                ce.reason = reason_short.clone();
                cache_dirty = true;
            }
        }
    }

    if cache_dirty {
        let _ = write_json(&cache_path, &cv_cache);
    }
    rejected
}

pub async fn run_merge(env: &EnvConfig, force_cv: bool) -> Vec<Channel> {
    let t0 = Instant::now();
    let cfg = load_sources_cfg(&env.config_dir);
    let aliases = load_aliases_cfg(&env.config_dir);
    let client = build_http_client(45, None);
    let channels_db = load_iptvorg_channels(&client, &env.cache_dir).await;

    let (raw_entries, mut sources_status) =
        fetch_all_sources(&cfg, env, &client, &channels_db).await;
    let raw_count = raw_entries.len();
    info!("merge: скачано сырых записей: {raw_count}");

    let entries = dedupe_urls(global_filter(raw_entries, &cfg));
    info!(
        "merge: после фильтров и URL-дедупа: {} уникальных ссылок",
        entries.len()
    );

    // Этап 1: быстрый асинхронный HLS-чекер с per-host circuit-breaker
    let checker = Arc::new(HlsChecker::new(
        cfg.check.timeout,
        cfg.check.concurrency.max(64),
        cfg.check.segment_check,
        false,
        env.default_ua.clone(),
    ));
    let check_items: Vec<(String, BTreeMap<String, String>)> = entries
        .iter()
        .map(|e| (e.url.clone(), e.headers.clone()))
        .collect();
    let t_hls = Instant::now();
    let check_results = checker.check_many(check_items).await;
    info!(
        "merge: HTTP/HLS этап проверил {} ссылок за {:.1} с",
        check_results.len(),
        t_hls.elapsed().as_secs_f64()
    );

    let health_path = env.state_dir.join("health.json");
    let prev_health: HashMap<String, HealthEntry> = read_json_or(&health_path, HashMap::new());
    let mut new_health: HashMap<String, HealthEntry> = HashMap::with_capacity(check_results.len());
    let mut verdicts: HashMap<String, Verdict> = HashMap::with_capacity(check_results.len());
    let now = now_f64();
    let dead_after = cfg.check.dead_after_fails.max(1);

    for (url, res) in check_results {
        let prev = prev_health.get(&url);
        if res.ok {
            let h = HealthEntry {
                fails: 0,
                last_ok: Some(now),
                lat: Some(res.latency_ms),
                method: res.method.clone(),
                headers: res.headers.clone(),
                reason: res.reason.clone(),
            };
            verdicts.insert(
                url.clone(),
                Verdict {
                    alive: true,
                    flaky: false,
                    lat: Some(res.latency_ms),
                    method: res.method,
                    headers: res.headers,
                    reason: res.reason,
                    cv: None,
                },
            );
            new_health.insert(url, h);
        } else {
            let fails = prev.map(|p| p.fails).unwrap_or(0) + 1;
            let hard_stub = res.reason.starts_with("stub:") || res.reason.starts_with("drm:");
            let last_ok = if hard_stub {
                None
            } else {
                prev.and_then(|p| p.last_ok)
            };
            let alive = !hard_stub
                && last_ok.map(|ts| (now - ts) < 86400.0).unwrap_or(false)
                && fails < dead_after;
            let prev_headers = prev.map(|p| p.headers.clone()).unwrap_or_default();
            let prev_lat = prev.and_then(|p| p.lat);
            let prev_method = prev.map(|p| p.method.clone()).unwrap_or_default();

            new_health.insert(
                url.clone(),
                HealthEntry {
                    fails,
                    last_ok,
                    lat: prev_lat,
                    method: prev_method.clone(),
                    headers: prev_headers.clone(),
                    reason: res.reason.clone(),
                },
            );
            verdicts.insert(
                url,
                Verdict {
                    alive,
                    flaky: true,
                    lat: prev_lat,
                    method: prev_method,
                    headers: prev_headers,
                    reason: res.reason,
                    cv: None,
                },
            );
        }
    }

    let http_alive_n = verdicts.values().filter(|v| v.alive).count();
    info!(
        "merge: после HTTP/HLS живых {}, отсеяно {}",
        http_alive_n,
        verdicts.len().saturating_sub(http_alive_n)
    );

    // Этапы 2–4: FFmpeg NVDEC + нативный CV + libtesseract OCR
    let mut prio_names = HashSet::new();
    let mut prio_ids = HashSet::new();
    for vc in &aliases.virtual_channels {
        let mut all_a = vec![vc.name.clone(), format!("id:{}", vc.tvg_id)];
        all_a.extend(vc.aliases.iter().cloned());
        for a in all_a {
            if let Some(rest) = a.strip_prefix("id:") {
                let t = norm_tvg_id(rest);
                if !t.is_empty() {
                    prio_ids.insert(t);
                }
            } else {
                let nk = name_key(&a);
                if !nk.is_empty() {
                    prio_names.insert(nk);
                }
            }
        }
    }

    let mut cv_items = Vec::with_capacity(http_alive_n);
    for e in &entries {
        let Some(v) = verdicts.get(&e.url) else {
            continue;
        };
        if !v.alive {
            continue;
        }
        let hdr = if !v.headers.is_empty() {
            v.headers.clone()
        } else {
            e.headers.clone()
        };
        let is_prio = e.priority == 0
            || prio_names.contains(&name_key(&e.name))
            || e.attrs
                .get("tvg-id")
                .map(|t| prio_ids.contains(&norm_tvg_id(t)))
                .unwrap_or(false);
        cv_items.push((e.url.clone(), hdr, is_prio));
    }

    let cv_map = validate_pool(cv_items, &cfg, env, force_cv).await;
    let mut cv_rejected_n = 0usize;
    for (url, cv) in cv_map {
        if let Some(v) = verdicts.get_mut(&url) {
            if cv.ok {
                v.cv = Some(cv);
            } else {
                if v.alive {
                    cv_rejected_n += 1;
                }
                v.alive = false;
                v.reason = format!("cv:{}: {}", cv.kind, cv.reason);
                if let Some(h) = new_health.get_mut(&url) {
                    h.last_ok = None;
                    h.reason = v.reason.clone();
                }
            }
        }
    }

    // Этап 4.5: кросс-канальный детектор одинаковых видео-заглушек / промо-петель по dHash.
    // Два и более РАЗНЫХ телеканала не могут одновременно транслировать один и тот же малоподвижный
    // кадр (расстояние Хэмминга dHash <= 3): это всегда промо-ролик оператора (cinerama.uz и рестримеры),
    // баннер «канал недоступен» или матрас/заставка ГЦП.
    let dup_rejected = reject_cross_channel_duplicate_slates(&entries, &mut verdicts, &mut new_health, env);
    cv_rejected_n += dup_rejected;

    let _ = write_json(&health_path, &new_health);

    let alive_n = verdicts.values().filter(|v| v.alive).count();
    info!(
        "merge: после CV+OCR осталось живых {} (отбраковано видео-заглушек/битых: {})",
        alive_n, cv_rejected_n
    );

    // Считаем число живых потоков по источникам
    for st in sources_status.values_mut() {
        st["alive"] = json!(0);
    }
    for e in &entries {
        if verdicts.get(&e.url).map(|v| v.alive).unwrap_or(false) {
            let mut uniq_srcs = e.sources.clone();
            uniq_srcs.sort();
            uniq_srcs.dedup();
            for s in uniq_srcs {
                if let Some(st) = sources_status.get_mut(&s) {
                    let cur = st.get("alive").and_then(|x| x.as_u64()).unwrap_or(0);
                    st["alive"] = json!(cur + 1);
                }
            }
        }
    }

    let epg_file: EpgChannelsFile = read_json_or(
        &env.epg_dir.join("channels.json"),
        EpgChannelsFile::default(),
    );
    let channels = build_channels(
        &entries,
        &verdicts,
        &aliases,
        &channels_db,
        &epg_file,
        &cfg,
        env,
    );

    let stats = json!({
        "generated_at": iso_now(),
        "duration_s": t0.elapsed().as_secs(),
        "raw_entries": raw_count,
        "unique_urls": entries.len(),
        "http_alive_urls": http_alive_n,
        "cv_rejected_urls": cv_rejected_n,
        "alive_urls": alive_n,
    });
    write_outputs(&channels, &sources_status, stats, env);

    let active_ch = channels.iter().filter(|c| !c.backends.is_empty()).count();
    let total_b: usize = channels.iter().map(|c| c.backends.len()).sum();
    info!(
        "merge готов: {} живых каналов ({} бэкендов) за {:.1} с",
        active_ch,
        total_b,
        t0.elapsed().as_secs_f64()
    );
    trim_heap();
    channels
}

// ---------------------------------------------------------------------------
// Глубокий добытчик дублей ключевых каналов (extractor, раз в 6 часов)
// ---------------------------------------------------------------------------

pub async fn run_extractor(env: &EnvConfig) {
    let cfg = load_sources_cfg(&env.config_dir);
    let aliases = load_aliases_cfg(&env.config_dir);
    let targets = if cfg.extractor.targets.is_empty() {
        vec!["match-premier".to_string(), "match-tv".to_string()]
    } else {
        cfg.extractor.targets.clone()
    };

    let vcs: HashMap<String, VirtualChannelSpec> = aliases
        .virtual_channels
        .into_iter()
        .map(|v| (v.key.clone(), v))
        .collect();
    let prio_by_src: HashMap<String, i32> = cfg
        .sources
        .iter()
        .map(|s| (s.name.clone(), s.priority))
        .collect();
    let url_excl = if cfg.exclude.urls.is_empty() {
        None
    } else {
        Regex::new(&cfg.exclude.urls).ok()
    };
    let strip_idx_re = Regex::new(r"_\d+$").unwrap();

    let mut corpus: Vec<Entry> = Vec::new();
    // Читаем все .m3u из /data/sources и /data/sources/telegram
    for dir in [&env.sources_dir, &env.sources_dir.join("telegram")] {
        let Ok(rd) = fs::read_dir(dir) else {
            continue;
        };
        for entry in rd.flatten() {
            let p = entry.path();
            if p.extension().and_then(|s| s.to_str()) != Some("m3u") {
                continue;
            }
            let stem = p.file_stem().and_then(|s| s.to_str()).unwrap_or("src");
            let base = strip_idx_re.replace(stem, "");
            let prio = prio_by_src.get(base.as_ref()).copied().unwrap_or(5);
            let src_label = if dir == &env.sources_dir {
                stem.to_string()
            } else {
                format!("telegram:{stem}")
            };
            if let Ok(bytes) = fs::read(&p) {
                let (_, es) = parse_m3u(&String::from_utf8_lossy(&bytes), &src_label, prio);
                corpus.extend(es);
            }
        }
    }

    let client = build_http_client(40, None);
    let ch_db = load_iptvorg_channels(&client, &env.cache_dir).await;
    if let Ok(es) =
        load_iptvorg_api_entries(&client, &env.cache_dir, &["RU".to_string()], &ch_db, "iptvorg_api", 2).await
    {
        corpus.extend(es);
    }
    for (idx, u) in env.extractor_extra_urls.iter().enumerate() {
        if let Ok(resp) = client.get(u).send().await {
            if let Ok(bytes) = resp.bytes().await {
                let (_, es) = parse_m3u(
                    &String::from_utf8_lossy(&bytes),
                    &format!("extra{}", idx + 1),
                    4,
                );
                corpus.extend(es);
            }
        }
    }

    let out_dir = env.sources_dir.join("extract");
    let _ = fs::create_dir_all(&out_dir);
    let ocr_pool = OcrPool::new(2);
    let mut report = serde_json::Map::new();

    for key in targets {
        let Some(vc) = vcs.get(&key) else {
            warn!("extractor: цель {key} отсутствует в aliases.yml");
            continue;
        };
        let mut names = HashSet::new();
        let mut ids = HashSet::new();
        let mut all_a = vec![vc.name.clone(), format!("id:{}", vc.tvg_id)];
        all_a.extend(vc.aliases.iter().cloned());
        for a in all_a {
            if let Some(rest) = a.strip_prefix("id:") {
                let t = norm_tvg_id(rest);
                if !t.is_empty() {
                    ids.insert(t);
                }
            } else {
                let nk = name_key(&a);
                if !nk.is_empty() {
                    names.insert(nk);
                }
            }
        }

        let mut cands: HashMap<String, Entry> = HashMap::new();
        let mut sorted_corpus = corpus.clone();
        sorted_corpus.sort_by_key(|e| e.priority);
        for e in sorted_corpus {
            let ul = e.url.to_ascii_lowercase();
            if !(ul.starts_with("http://") || ul.starts_with("https://")) {
                continue;
            }
            if url_excl.as_ref().map(|r| r.is_match(&e.url)).unwrap_or(false) {
                continue;
            }
            let hit = names.contains(&name_key(&e.name))
                || e.attrs
                    .get("tvg-id")
                    .map(|t| ids.contains(&norm_tvg_id(t)))
                    .unwrap_or(false)
                || e.attrs
                    .get("tvg-name")
                    .map(|t| names.contains(&name_key(t)))
                    .unwrap_or(false);
            if hit {
                cands.entry(e.url.clone()).or_insert(e);
            }
        }

        info!("extractor [{key}]: кандидатов {}", cands.len());
        let checker = Arc::new(HlsChecker::new(
            10.0,
            16,
            true,
            true,
            env.default_ua.clone(),
        ));
        let items: Vec<(String, BTreeMap<String, String>)> = cands
            .iter()
            .map(|(u, e)| (u.clone(), e.headers.clone()))
            .collect();
        let hls_res = checker.check_many(items).await;

        let mut dead = BTreeMap::new();
        let mut alive = Vec::new();
        for (u, r) in hls_res {
            if !r.ok {
                dead.insert(u, r.reason);
                continue;
            }
            let e = &cands[&u];
            let hdr = if !r.headers.is_empty() {
                r.headers.clone()
            } else {
                e.headers.clone()
            };
            let cv = validate_stream(
                &u,
                &hdr,
                &env.default_ua,
                None,
                3.2,
                13.0,
                true,
                ocr_pool.clone(),
            )
            .await;
            if !cv.ok {
                dead.insert(u, format!("cv:{}: {}", cv.kind, cv.reason));
                continue;
            }
            alive.push((e.clone(), r, cv, hdr));
        }

        alive.sort_by_key(|(e, r, cv, _)| (cv.quality_rank(), e.priority, r.latency_ms));
        alive.truncate(cfg.extractor.max_backends.max(1));

        let mut lines = vec![m3u_header(&[])];
        let mut rep_backends = Vec::new();
        for (e, r, cv, hdr) in &alive {
            let mut attrs = BTreeMap::new();
            attrs.insert("tvg-id".to_string(), vc.tvg_id.clone());
            attrs.insert("tvg-name".to_string(), vc.name.clone());
            attrs.insert("group-title".to_string(), vc.group.clone());
            if let Some(logo) = e.attrs.get("tvg-logo").filter(|s| !s.is_empty()) {
                attrs.insert("tvg-logo".to_string(), logo.clone());
            }
            attrs.insert("x-origin".to_string(), e.source.clone());
            for (k, v) in &e.attrs {
                if k.starts_with("catchup") && !v.is_empty() {
                    attrs.insert(k.clone(), v.clone());
                }
            }
            lines.push(format_entry(&vc.name, &e.url, &attrs, Some(hdr), true));
            rep_backends.push(json!({
                "url": e.url,
                "src": e.source,
                "latency_ms": r.latency_ms,
                "res": if cv.width > 0 { format!("{}x{}", cv.width, cv.height) } else { String::new() },
                "fps": cv.fps,
                "codec": cv.codec,
            }));
        }

        let _ = atomic_write(
            &out_dir.join(format!("{key}.m3u")),
            format!("{}\n", lines.join("\n")).as_bytes(),
        );
        info!(
            "extractor [{key}]: живых проверенных бэкендов {} из {}",
            alive.len(),
            cands.len()
        );
        report.insert(
            key,
            json!({
                "checked_at": iso_now(),
                "candidates": cands.len(),
                "alive": alive.len(),
                "backends": rep_backends,
                "dead": dead,
            }),
        );
    }

    drop(ocr_pool);
    let _ = write_json(&env.state_dir.join("extractor.json"), &Value::Object(report));
    trim_heap();
}

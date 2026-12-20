//! Потоковый загрузчик и фильтр XMLTV EPG (`quick-xml` + `flate2`, расход RAM < 15 МБ).
//! Скачивает источники с `ETag`/`Last-Modified`, индексирует `/data/epg/channels.json` и собирает
//! `/data/out/epg.xml.gz` в окне `[-12ч .. +8д]`, обогащая `<channel>` номерами и логотипами для
//! одновременной совместимости TiviMate/Televizo (`tvg-id`) и Jellyfin HDHomeRun (`GuideNumber`/`GuideName`).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

use chrono::{DateTime, Duration as ChronoDuration, NaiveDateTime, TimeZone, Utc};
use flate2::read::MultiGzDecoder;
use flate2::write::GzEncoder;
use flate2::Compression;
use quick_xml::events::Event;
use quick_xml::reader::Reader;
use quick_xml::writer::Writer;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::io::AsyncWriteExt;
use tracing::{error, info, warn};

use crate::categories::classify_programme_genre;
use crate::models::{
    iso_now, now_f64, read_json_or, trim_heap, write_json, Channel, EnvConfig, EpgChannelInfo,
    EpgChannelsFile,
};
use crate::sources::build_http_client;

#[derive(Clone, Copy, PartialEq, Eq)]
enum ProgSubTag {
    None,
    Title,
    Desc,
    Other,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
struct EpgSourceMeta {
    etag: String,
    last_modified: String,
    fetched: f64,
    size: u64,
}

fn xml_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 8);
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            _ => out.push(ch),
        }
    }
    out
}

fn xml_unescape(s: &str) -> String {
    s.replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&#39;", "'")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&amp;", "&")
}

fn parse_xmltv_time(raw: &str) -> Option<DateTime<Utc>> {
    let s = raw.trim();
    if s.len() < 14 {
        return None;
    }
    if let Ok(dt) = DateTime::parse_from_str(s, "%Y%m%d%H%M%S %z") {
        return Some(dt.with_timezone(&Utc));
    }
    if let Ok(ndt) = NaiveDateTime::parse_from_str(&s[..14], "%Y%m%d%H%M%S") {
        return Some(Utc.from_utc_datetime(&ndt));
    }
    None
}

async fn download_epg_source(
    env: &EnvConfig,
    name: &str,
    url: &str,
    meta_map: &mut BTreeMap<String, EpgSourceMeta>,
) -> Option<PathBuf> {
    let raw_dir = env.epg_dir.join("raw");
    let _ = fs::create_dir_all(&raw_dir);
    let dest = raw_dir.join(format!("{name}.xml.gz"));
    let client = build_http_client(180, None);

    let mut req = client.get(url);
    if dest.exists() {
        if let Some(m) = meta_map.get(name) {
            if !m.etag.is_empty() {
                req = req.header("If-None-Match", &m.etag);
            }
            if !m.last_modified.is_empty() {
                req = req.header("If-Modified-Since", &m.last_modified);
            }
        }
    }

    match req.send().await {
        Ok(mut resp) => {
            if resp.status().as_u16() == 304 && dest.exists() {
                info!("EPG {name}: не изменился (304)");
                return Some(dest);
            }
            if !resp.status().is_success() {
                warn!("EPG {name}: HTTP {}", resp.status());
                return dest.exists().then_some(dest);
            }
            let etag = resp
                .headers()
                .get("ETag")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_string();
            let last_mod = resp
                .headers()
                .get("Last-Modified")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_string();

            let tmp = raw_dir.join(format!(".{name}.download.tmp"));
            let Ok(mut f) = tokio::fs::File::create(&tmp).await else {
                return dest.exists().then_some(dest);
            };
            while let Ok(Some(chunk)) = resp.chunk().await {
                if f.write_all(&chunk).await.is_err() {
                    let _ = fs::remove_file(&tmp);
                    return dest.exists().then_some(dest);
                }
            }
            let _ = f.flush().await;
            drop(f);

            // Нормализуем: всегда храним сжатый gzip
            let is_gz = File::open(&tmp)
                .ok()
                .and_then(|mut r| {
                    let mut magic = [0u8; 2];
                    r.read_exact(&mut magic).ok().map(|_| magic == [0x1f, 0x8b])
                })
                .unwrap_or(false);

            if !is_gz {
                let tmp_gz = raw_dir.join(format!(".{name}.repack.tmp"));
                let repack_res = (|| -> std::io::Result<()> {
                    let mut fin = BufReader::new(File::open(&tmp)?);
                    let mut enc = GzEncoder::new(
                        BufWriter::new(File::create(&tmp_gz)?),
                        Compression::default(),
                    );
                    std::io::copy(&mut fin, &mut enc)?;
                    enc.finish()?.flush()?;
                    Ok(())
                })();
                let _ = fs::remove_file(&tmp);
                if repack_res.is_err() {
                    let _ = fs::remove_file(&tmp_gz);
                    return dest.exists().then_some(dest);
                }
                let _ = fs::rename(&tmp_gz, &dest);
            } else {
                let _ = fs::rename(&tmp, &dest);
            }

            let size = fs::metadata(&dest).map(|m| m.len()).unwrap_or(0);
            meta_map.insert(
                name.to_string(),
                EpgSourceMeta {
                    etag,
                    last_modified: last_mod,
                    fetched: now_f64(),
                    size,
                },
            );
            info!("EPG {name}: скачан ({:.1} МБ gz)", (size as f64) / 1e6);
            Some(dest)
        }
        Err(e) => {
            warn!(
                "EPG {name}: {e}{}",
                if dest.exists() {
                    " — использую локальную копию"
                } else {
                    ""
                }
            );
            dest.exists().then_some(dest)
        }
    }
}

fn filter_epg_blocking(
    files: Vec<(String, PathBuf)>,
    env: EnvConfig,
) -> Result<(usize, usize, usize), String> {
    let t0 = Instant::now();
    let channels: Vec<Channel> = read_json_or(&env.out_dir.join("channels.json"), Vec::new());
    let mut wanted: HashSet<String> = read_json_or::<Vec<String>>(&env.out_dir.join("epg_ids.json"), Vec::new())
        .into_iter()
        .collect();
    for ch in &channels {
        if !ch.tvg_id.is_empty() && !ch.backends.is_empty() {
            wanted.insert(ch.tvg_id.clone());
        }
    }
    let all_mode = wanted.is_empty();

    // Карта tvg_id -> список наших каналов для добавления номеров (GuideNumber), иконок и жанра канала
    let mut curated_by_tid: HashMap<String, Vec<&Channel>> = HashMap::new();
    let mut ch_group_by_tid: HashMap<String, String> = HashMap::new();
    for ch in channels.iter().filter(|c| !c.backends.is_empty()) {
        if !ch.tvg_id.is_empty() {
            curated_by_tid.entry(ch.tvg_id.clone()).or_default().push(ch);
            ch_group_by_tid
                .entry(ch.tvg_id.clone())
                .or_insert_with(|| ch.group.clone());
        }
    }

    let now = Utc::now();
    let lo = now - ChronoDuration::hours(env.epg_past_hours);
    let hi = now + ChronoDuration::days(env.epg_future_days);

    let mut index: HashMap<String, EpgChannelInfo> = HashMap::new();
    let mut assigned: HashMap<String, String> = HashMap::new();
    let mut channel_blocks: Vec<String> = Vec::new();
    let mut genre_counts: BTreeMap<String, usize> = BTreeMap::new();
    let prog_tmp = env.epg_dir.join(".programmes.tmp.gz");
    let mut n_prog = 0usize;

    {
        let prog_file = File::create(&prog_tmp).map_err(|e| e.to_string())?;
        let mut prog_gz = GzEncoder::new(BufWriter::new(prog_file), Compression::default());

        for (si, (src_name, path)) in files.iter().enumerate() {
            let Ok(raw_f) = File::open(path) else {
                continue;
            };
            let dec = MultiGzDecoder::new(BufReader::with_capacity(256 * 1024, raw_f));
            let mut reader = Reader::from_reader(BufReader::with_capacity(256 * 1024, dec));
            reader.config_mut().trim_text(false);

            let mut buf = Vec::with_capacity(8192);
            let mut in_channel: Option<(String, Vec<String>, String)> = None;
            let mut in_display_name = false;
            let mut cur_dn = String::new();

            let mut in_prog_keep = false;
            let mut prog_depth = 0usize;
            let mut prog_buf: Vec<u8> = Vec::with_capacity(4096);
            let mut cur_prog_cid = String::new();
            let mut cur_prog_title = String::new();
            let mut cur_prog_desc = String::new();
            let mut cur_prog_has_year = false;
            let mut cur_prog_has_cat = false;
            let mut cur_prog_tag = ProgSubTag::None;

            loop {
                buf.clear();
                let ev = match reader.read_event_into(&mut buf) {
                    Ok(Event::Eof) => break,
                    Ok(e) => e,
                    Err(err) => {
                        warn!("EPG {src_name}: ошибка XML: {err}");
                        break;
                    }
                };

                if in_prog_keep {
                    match &ev {
                        Event::Start(ref se) => {
                            prog_depth += 1;
                            match se.name().as_ref() {
                                b"title" => cur_prog_tag = ProgSubTag::Title,
                                b"desc" => cur_prog_tag = ProgSubTag::Desc,
                                b"year" | b"date" => {
                                    cur_prog_has_year = true;
                                    cur_prog_tag = ProgSubTag::Other;
                                }
                                b"category" => {
                                    cur_prog_has_cat = true;
                                    cur_prog_tag = ProgSubTag::Other;
                                }
                                _ => cur_prog_tag = ProgSubTag::Other,
                            }
                        }
                        Event::Text(ref t) => {
                            match cur_prog_tag {
                                ProgSubTag::Title if cur_prog_title.len() < 512 => {
                                    cur_prog_title
                                        .push_str(&xml_unescape(&String::from_utf8_lossy(t.as_ref())));
                                }
                                ProgSubTag::Desc if cur_prog_desc.len() < 1536 => {
                                    cur_prog_desc
                                        .push_str(&xml_unescape(&String::from_utf8_lossy(t.as_ref())));
                                }
                                _ => {}
                            }
                        }
                        Event::CData(ref c) => {
                            match cur_prog_tag {
                                ProgSubTag::Title if cur_prog_title.len() < 512 => {
                                    cur_prog_title
                                        .push_str(&String::from_utf8_lossy(c.as_ref()));
                                }
                                ProgSubTag::Desc if cur_prog_desc.len() < 1536 => {
                                    cur_prog_desc
                                        .push_str(&String::from_utf8_lossy(c.as_ref()));
                                }
                                _ => {}
                            }
                        }
                        Event::End(_) => {
                            prog_depth = prog_depth.saturating_sub(1);
                            cur_prog_tag = ProgSubTag::None;
                        }
                        _ => {}
                    }
                    if prog_depth == 0 {
                        if !cur_prog_has_cat {
                            let ch_grp = ch_group_by_tid
                                .get(&cur_prog_cid)
                                .map(|s| s.as_str())
                                .unwrap_or("");
                            let (ru_cat, en_cat) = classify_programme_genre(
                                &cur_prog_title,
                                &cur_prog_desc,
                                cur_prog_has_year,
                                ch_grp,
                            );
                            *genre_counts.entry(ru_cat.to_string()).or_insert(0) += 1;
                            let _ = write!(
                                prog_buf,
                                "<category lang=\"ru\">{}</category>",
                                xml_escape(ru_cat)
                            );
                            if en_cat != "General" {
                                let _ = write!(
                                    prog_buf,
                                    "<category lang=\"en\">{}</category>",
                                    xml_escape(en_cat)
                                );
                            }
                        }
                        let _ = Writer::new(&mut prog_buf).write_event(ev);
                        in_prog_keep = false;
                        prog_buf.push(b'\n');
                        let _ = prog_gz.write_all(&prog_buf);
                        prog_buf.clear();
                        n_prog += 1;
                    } else {
                        let _ = Writer::new(&mut prog_buf).write_event(ev);
                    }
                    continue;
                }

                match ev {
                    Event::Start(ref e) => {
                        let tag = e.name();
                        if tag.as_ref() == b"channel" {
                            let mut cid = String::new();
                            for a in e.attributes().flatten() {
                                if a.key.as_ref() == b"id" {
                                    cid = xml_unescape(&String::from_utf8_lossy(&a.value));
                                }
                            }
                            if !cid.is_empty() {
                                in_channel = Some((cid, Vec::new(), String::new()));
                            }
                        } else if in_channel.is_some() && tag.as_ref() == b"display-name" {
                            in_display_name = true;
                            cur_dn.clear();
                        } else if let Some((_, _, ref mut icon)) = in_channel {
                            if tag.as_ref() == b"icon" && icon.is_empty() {
                                for a in e.attributes().flatten() {
                                    if a.key.as_ref() == b"src" {
                                        *icon = xml_unescape(&String::from_utf8_lossy(&a.value));
                                    }
                                }
                            }
                        } else if tag.as_ref() == b"programme" {
                            let mut cid = String::new();
                            let mut start_s = String::new();
                            let mut stop_s = String::new();
                            for a in e.attributes().flatten() {
                                match a.key.as_ref() {
                                    b"channel" => {
                                        cid = xml_unescape(&String::from_utf8_lossy(&a.value))
                                    }
                                    b"start" => {
                                        start_s = String::from_utf8_lossy(&a.value).into_owned()
                                    }
                                    b"stop" => {
                                        stop_s = String::from_utf8_lossy(&a.value).into_owned()
                                    }
                                    _ => {}
                                }
                            }
                            if assigned.get(&cid).map(|s| s == src_name).unwrap_or(false) {
                                let st = parse_xmltv_time(&start_s);
                                let sp = parse_xmltv_time(&stop_s);
                                let in_window = sp.map(|t| t >= lo).unwrap_or(true)
                                    && st.map(|t| t <= hi).unwrap_or(true);
                                if in_window {
                                    in_prog_keep = true;
                                    prog_depth = 1;
                                    cur_prog_cid = cid;
                                    cur_prog_title.clear();
                                    cur_prog_desc.clear();
                                    cur_prog_has_year = false;
                                    cur_prog_has_cat = false;
                                    cur_prog_tag = ProgSubTag::None;
                                    prog_buf.clear();
                                    let _ = Writer::new(&mut prog_buf).write_event(Event::Start(e.clone()));
                                }
                            }
                        }
                    }
                    Event::Empty(ref e) => {
                        if let Some((_, _, ref mut icon)) = in_channel {
                            if e.name().as_ref() == b"icon" && icon.is_empty() {
                                for a in e.attributes().flatten() {
                                    if a.key.as_ref() == b"src" {
                                        *icon = xml_unescape(&String::from_utf8_lossy(&a.value));
                                    }
                                }
                            }
                        }
                    }
                    Event::Text(ref t) => {
                        if in_display_name {
                            cur_dn.push_str(&xml_unescape(&String::from_utf8_lossy(t.as_ref())));
                        }
                    }
                    Event::CData(ref c) => {
                        if in_display_name {
                            cur_dn.push_str(&String::from_utf8_lossy(c.as_ref()));
                        }
                    }
                    Event::End(ref e) => {
                        let tag = e.name();
                        if tag.as_ref() == b"display-name" && in_display_name {
                            in_display_name = false;
                            let trimmed = cur_dn.trim().to_string();
                            if !trimmed.is_empty() {
                                if let Some((_, ref mut names, _)) = in_channel {
                                    if !names.contains(&trimmed) {
                                        names.push(trimmed);
                                    }
                                }
                            }
                        } else if tag.as_ref() == b"channel" {
                            if let Some((cid, mut names, mut icon)) = in_channel.take() {
                                if !index.contains_key(&cid) {
                                    index.insert(
                                        cid.clone(),
                                        EpgChannelInfo {
                                            names: names.clone(),
                                            icon: icon.clone(),
                                            src: src_name.clone(),
                                        },
                                    );
                                }
                                if !assigned.contains_key(&cid)
                                    && (wanted.contains(&cid) || (all_mode && si == 0))
                                {
                                    assigned.insert(cid.clone(), src_name.clone());
                                    if let Some(cur_list) = curated_by_tid.get(&cid) {
                                        for ch in cur_list {
                                            if !names.contains(&ch.name) {
                                                names.insert(0, ch.name.clone());
                                            }
                                            if let Some(num) = ch.number {
                                                let ns = num.to_string();
                                                if !names.contains(&ns) {
                                                    names.push(ns);
                                                }
                                            }
                                            if icon.is_empty() && !ch.logo.is_empty() {
                                                icon = ch.logo.clone();
                                            }
                                        }
                                    }
                                    channel_blocks.push(render_channel_xml(&cid, &names, &icon));
                                }
                            }
                        }
                    }
                    _ => {}
                }
            }
        }

        prog_gz
            .finish()
            .and_then(|mut w| w.flush())
            .map_err(|e| e.to_string())?;
    }

    // Добавляем карточки каналов без внешней программы, чтобы Jellyfin HDHR видел все логотипы и названия
    for ch in channels.iter().filter(|c| !c.backends.is_empty()) {
        let cid = if ch.tvg_id.is_empty() {
            ch.number
                .map(|n| format!("chno-{n}"))
                .unwrap_or_else(|| ch.key.clone())
        } else {
            ch.tvg_id.clone()
        };
        if !assigned.contains_key(&cid) {
            let mut names = vec![ch.name.clone()];
            if let Some(num) = ch.number {
                names.push(num.to_string());
            }
            channel_blocks.push(render_channel_xml(&cid, &names, &ch.logo));
        }
    }

    let _ = write_json(
        &env.epg_dir.join("channels.json"),
        &EpgChannelsFile {
            sources: files.iter().map(|(n, _)| n.clone()).collect(),
            channels: index.clone(),
        },
    );

    // Сшиваем валидный multi-member gzip: header+channels + programmes + footer
    let out_tmp = env.out_dir.join(".epg.xml.gz.tmp");
    {
        let mut out_f = BufWriter::new(File::create(&out_tmp).map_err(|e| e.to_string())?);
        {
            let mut head_gz = GzEncoder::new(Vec::new(), Compression::default());
            head_gz
                .write_all(
                    b"<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<!DOCTYPE tv SYSTEM \"xmltv.dtd\">\n<tv generator-info-name=\"iptv-rs\">\n",
                )
                .map_err(|e| e.to_string())?;
            for blk in &channel_blocks {
                head_gz.write_all(blk.as_bytes()).map_err(|e| e.to_string())?;
            }
            let bytes = head_gz.finish().map_err(|e| e.to_string())?;
            out_f.write_all(&bytes).map_err(|e| e.to_string())?;
        }
        {
            let mut pf = BufReader::new(File::open(&prog_tmp).map_err(|e| e.to_string())?);
            std::io::copy(&mut pf, &mut out_f).map_err(|e| e.to_string())?;
        }
        {
            let mut tail_gz = GzEncoder::new(Vec::new(), Compression::default());
            tail_gz.write_all(b"</tv>\n").map_err(|e| e.to_string())?;
            let bytes = tail_gz.finish().map_err(|e| e.to_string())?;
            out_f.write_all(&bytes).map_err(|e| e.to_string())?;
        }
        out_f.flush().map_err(|e| e.to_string())?;
    }
    fs::rename(&out_tmp, env.out_dir.join("epg.xml.gz")).map_err(|e| e.to_string())?;
    let _ = fs::remove_file(&prog_tmp);

    let mut missing: Vec<String> = wanted
        .iter()
        .filter(|id| !assigned.contains_key(*id))
        .cloned()
        .collect();
    missing.sort();
    missing.truncate(300);

    let _ = write_json(
        &env.out_dir.join("epg_status.json"),
        &json!({
            "generated_at": iso_now(),
            "duration_s": t0.elapsed().as_secs(),
            "index_channels": index.len(),
            "wanted": wanted.len(),
            "channels": assigned.len(),
            "programmes": n_prog,
            "categories": genre_counts,
            "missing_ids": missing,
        }),
    );

    Ok((assigned.len(), n_prog, index.len()))
}

fn render_channel_xml(cid: &str, names: &[String], icon: &str) -> String {
    let mut s = format!("  <channel id=\"{}\">\n", xml_escape(cid));
    for nm in names {
        s.push_str(&format!("    <display-name>{}</display-name>\n", xml_escape(nm)));
    }
    if !icon.is_empty() {
        s.push_str(&format!("    <icon src=\"{}\" />\n", xml_escape(icon)));
    }
    s.push_str("  </channel>\n");
    s
}

pub async fn run_epg_grab(env: &EnvConfig) {
    let t0 = Instant::now();
    let meta_path = env.epg_dir.join("meta.json");
    let mut meta_map: BTreeMap<String, EpgSourceMeta> = read_json_or(&meta_path, BTreeMap::new());
    let mut files = Vec::new();

    for (name, url) in &env.epg_urls {
        if let Some(p) = download_epg_source(env, name, url, &mut meta_map).await {
            files.push((name.clone(), p));
        }
    }
    let _ = write_json(&meta_path, &meta_map);

    if files.is_empty() {
        error!("EPG: ни один источник недоступен");
        return;
    }

    let env_c = env.clone();
    match tokio::task::spawn_blocking(move || filter_epg_blocking(files, env_c)).await {
        Ok(Ok((ch_cnt, prog_cnt, idx_cnt))) => {
            info!(
                "EPG готов: каналов {ch_cnt}, передач {prog_cnt}, индекс {idx_cnt} за {:.1} с",
                t0.elapsed().as_secs_f64()
            );
        }
        Ok(Err(e)) => error!("EPG ошибка фильтрации: {e}"),
        Err(e) => error!("EPG join error: {e}"),
    }
    trim_heap();
}

pub fn has_epg_output(out_dir: &Path) -> bool {
    out_dir.join("epg.xml.gz").exists()
}

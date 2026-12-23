//! Этап 1 валидации: быстрый асинхронный HTTP/HLS-чекер (`tokio` + `reqwest`)
//! с per-host circuit-breaker, проверкой `#EXT-X-ENDLIST` / `VOD`, URL-заглушек,
//! 16-байтных ключей `AES-128`, синхробайта MPEG-TS `0x47` и автоподбором `User-Agent`/`Referer`.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use regex::Regex;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::Client;
use tracing::info;
use url::Url;

use crate::models::{CheckResult, BROWSER_UA};

fn stub_url_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)(zabava-block-htvod|/(?:offline|block|blocked|error|zaglushka|unavailable|expired|banned)\.m3u8|(?:^|/)(?:stub|error|offline|unavail|dummy|zaglushka|no[_-]?signal)\d*\.(?:ts|m4s|mp4|aac))",
        )
        .unwrap()
    })
}

fn key_method_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"METHOD=([A-Za-z0-9\-]+)").unwrap())
}

fn key_uri_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r#"URI="([^"]+)""#).unwrap())
}

fn bandwidth_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"BANDWIDTH=(\d+)").unwrap())
}

fn retryable_http_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^(?:variant |segment )?http (?:400|401|403|405|406|429|451)$").unwrap())
}

fn mpd_adapt_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?is)<AdaptationSet\b[^>]*>.*?</AdaptationSet>").unwrap())
}

fn mpd_drm_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?i)(?:<ContentProtection\b|cenc:default_KID|edef8ba9-79d6-4ace-a3c8-27dcd51d21ed|9a04f079-9840-4286-ab92-e65be0885f95)")
            .unwrap()
    })
}

fn check_mpd_manifest(text: &str, lat: u32) -> CheckResult {
    let low = text.to_ascii_lowercase();
    if let Some(mpd_pos) = low.find("<mpd") {
        let open_end = low[mpd_pos..]
            .find('>')
            .map(|i| mpd_pos + i)
            .unwrap_or(low.len());
        let mpd_tag = &low[mpd_pos..open_end];
        if mpd_tag.contains("type=\"static\"") || mpd_tag.contains("type='static'") {
            return CheckResult {
                ok: false,
                latency_ms: lat,
                reason: "stub: VOD/static MPD вместо live-эфира".to_string(),
                ..Default::default()
            };
        }
    }

    if !low.contains("<representation")
        || (!low.contains("<segmenttemplate")
            && !low.contains("<segmentlist")
            && !low.contains("<baseurl"))
    {
        return CheckResult {
            ok: false,
            latency_ms: lat,
            reason: "пустой MPD без сегментов".to_string(),
            ..Default::default()
        };
    }

    // Проверяем видео-дорожки на DRM (Widevine / PlayReady / CENC без ключа):
    // FFmpeg без ключа декодирует CENC-потоки в цветной шум макроблоков, поэтому
    // пропускаем на этап 2 только MPD, где есть хотя бы один открытый (clear) видео AdaptationSet.
    let mut saw_video_adapt = false;
    let mut saw_clear_video_adapt = false;
    for m in mpd_adapt_re().find_iter(text) {
        let block = m.as_str();
        let head_end = block.find('>').unwrap_or(block.len());
        let open_tag = block[..head_end].to_ascii_lowercase();
        let block_low = block.to_ascii_lowercase();
        let is_video = open_tag.contains("contenttype=\"video\"")
            || open_tag.contains("mimetype=\"video/")
            || (!open_tag.contains("audio")
                && !open_tag.contains("text")
                && !open_tag.contains("application")
                && (block_low.contains("mimetype=\"video/") || block_low.contains("height=\"")));
        if is_video {
            saw_video_adapt = true;
            if !mpd_drm_re().is_match(block) {
                saw_clear_video_adapt = true;
            }
        }
    }

    if (saw_video_adapt && !saw_clear_video_adapt)
        || (!saw_video_adapt && mpd_drm_re().is_match(text))
    {
        return CheckResult {
            ok: false,
            latency_ms: lat,
            reason: "drm: MPEG-DASH CENC/Widevine без ключа".to_string(),
            ..Default::default()
        };
    }

    CheckResult {
        ok: true,
        latency_ms: lat,
        reason: "ok".to_string(),
        method: "mpd".to_string(),
        ..Default::default()
    }
}

#[derive(Default)]
struct HostHealth {
    ok_count: u32,
    consecutive_net_fails: u32,
}

#[derive(Default)]
struct ParsedHls {
    variants: Vec<(u64, String)>,
    segments: Vec<String>,
    keys: Vec<(String, String)>,
    seq: Option<i64>,
    is_vod: bool,
}

fn join_url(base: &str, rel: &str) -> String {
    if rel.starts_with("http://") || rel.starts_with("https://") {
        return rel.to_string();
    }
    Url::parse(base)
        .and_then(|b| b.join(rel))
        .map(|u| u.to_string())
        .unwrap_or_else(|_| rel.to_string())
}

fn parse_hls(text: &str, base: &str) -> ParsedHls {
    let lines: Vec<&str> = text.lines().map(|l| l.trim()).collect();
    let mut out = ParsedHls::default();

    for (i, &ln) in lines.iter().enumerate() {
        if ln == "#EXT-X-ENDLIST" || ln.starts_with("#EXT-X-PLAYLIST-TYPE:VOD") {
            out.is_vod = true;
        } else if ln.starts_with("#EXT-X-KEY:") {
            let method = key_method_re()
                .captures(ln)
                .map(|c| c[1].to_uppercase())
                .unwrap_or_else(|| "NONE".to_string());
            let uri = key_uri_re()
                .captures(ln)
                .map(|c| join_url(base, &c[1]))
                .unwrap_or_default();
            let pair = (method, uri);
            if !out.keys.contains(&pair) {
                out.keys.push(pair);
            }
        } else if let Some(rest) = ln.strip_prefix("#EXT-X-MEDIA-SEQUENCE:") {
            if let Ok(seq) = rest.trim().parse::<i64>() {
                out.seq = Some(seq);
            }
        } else if ln.starts_with("#EXT-X-STREAM-INF") || ln.starts_with("#EXTINF") {
            let Some(&nxt) = lines[i + 1..]
                .iter()
                .find(|&&x| !x.is_empty() && !x.starts_with('#'))
            else {
                continue;
            };
            let full = join_url(base, nxt);
            if ln.starts_with("#EXT-X-STREAM-INF") {
                let bw = bandwidth_re()
                    .captures(ln)
                    .and_then(|c| c[1].parse::<u64>().ok())
                    .unwrap_or(0);
                out.variants.push((bw, full));
            } else {
                out.segments.push(full);
            }
        }
    }
    out
}

struct FetchResp {
    status: u16,
    ctype: String,
    body: Vec<u8>,
    final_url: String,
    latency_ms: u32,
}

pub struct HlsChecker {
    client: Client,
    timeout: Duration,
    concurrency: usize,
    segment_check: bool,
    deep: bool,
    default_ua: String,
    hosts: Mutex<HashMap<String, HostHealth>>,
}

impl HlsChecker {
    pub fn new(
        timeout_s: f64,
        concurrency: usize,
        segment_check: bool,
        deep: bool,
        default_ua: String,
    ) -> Self {
        let timeout = Duration::from_secs_f64(timeout_s.max(2.0));
        let client = Client::builder()
            .connect_timeout(timeout)
            .pool_max_idle_per_host(8)
            .redirect(reqwest::redirect::Policy::limited(8))
            .danger_accept_invalid_certs(true)
            .gzip(true)
            .build()
            .expect("failed to build HlsChecker client");

        Self {
            client,
            timeout,
            concurrency: concurrency.max(16),
            segment_check,
            deep,
            default_ua,
            hosts: Mutex::new(HashMap::new()),
        }
    }

    fn host_key(url: &str) -> Option<String> {
        let u = Url::parse(url).ok()?;
        let host = u.host_str()?;
        let port = u.port_or_known_default().unwrap_or(80);
        Some(format!("{host}:{port}"))
    }

    fn is_host_tripped(&self, host: &str) -> bool {
        if let Ok(guard) = self.hosts.lock() {
            if let Some(h) = guard.get(host) {
                return h.ok_count == 0 && h.consecutive_net_fails >= 4;
            }
        }
        false
    }

    fn record_host_net_error(&self, host: &str) {
        if let Ok(mut guard) = self.hosts.lock() {
            let e = guard.entry(host.to_string()).or_default();
            e.consecutive_net_fails = e.consecutive_net_fails.saturating_add(1);
        }
    }

    fn record_host_reachable(&self, host: &str, stream_ok: bool) {
        if let Ok(mut guard) = self.hosts.lock() {
            let e = guard.entry(host.to_string()).or_default();
            e.consecutive_net_fails = 0;
            if stream_ok {
                e.ok_count = e.ok_count.saturating_add(1);
            }
        }
    }

    async fn get_bounded(
        &self,
        url: &str,
        headers: &BTreeMap<String, String>,
        max_bytes: usize,
        sniff_playlist: bool,
    ) -> Result<FetchResp, String> {
        let t0 = Instant::now();
        let mut hmap = HeaderMap::new();
        hmap.insert(reqwest::header::ACCEPT, HeaderValue::from_static("*/*"));
        for (k, v) in headers {
            if let (Ok(hn), Ok(hv)) = (
                HeaderName::from_bytes(k.as_bytes()),
                HeaderValue::from_str(v),
            ) {
                hmap.insert(hn, hv);
            }
        }

        let mut resp = tokio::time::timeout(
            self.timeout,
            self.client.get(url).headers(hmap).send(),
        )
        .await
        .map_err(|_| "connect timeout".to_string())?
        .map_err(|e| {
            if e.is_timeout() {
                "timeout".to_string()
            } else if e.is_connect() {
                "connect error".to_string()
            } else {
                e.to_string()
            }
        })?;

        let status = resp.status().as_u16();
        let final_url = resp.url().to_string();
        let ctype = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_ascii_lowercase();

        if status >= 400 {
            return Ok(FetchResp {
                status,
                ctype,
                body: Vec::new(),
                final_url,
                latency_ms: t0.elapsed().as_millis() as u32,
            });
        }

        let mut body = Vec::with_capacity(max_bytes.min(32768));
        let mut first_ms: Option<u32> = None;

        loop {
            match tokio::time::timeout(self.timeout, resp.chunk()).await {
                Ok(Ok(Some(chunk))) => {
                    if first_ms.is_none() {
                        first_ms = Some(t0.elapsed().as_millis() as u32);
                    }
                    let take = (max_bytes - body.len()).min(chunk.len());
                    body.extend_from_slice(&chunk[..take]);
                    if body.len() >= max_bytes {
                        break;
                    }
                    if sniff_playlist && body.len() >= 24 {
                        let trimmed = trim_bom_ws(&body);
                        if !trimmed.starts_with(b"#EXTM3U")
                            && !trimmed.starts_with(b"<?xml")
                            && !trimmed.starts_with(b"<MPD")
                            && !trimmed.starts_with(b"<!")
                            && !trimmed.starts_with(b"<html")
                            && !trimmed.starts_with(b"<HTML")
                        {
                            // Прямой бесконечный TS/MP4/FLV-поток — дальше не качаем
                            break;
                        }
                    }
                }
                Ok(Ok(None)) => break,
                Ok(Err(e)) => {
                    if body.is_empty() {
                        return Err(e.to_string());
                    }
                    break;
                }
                Err(_) => {
                    if body.is_empty() {
                        return Err("read timeout".to_string());
                    }
                    break;
                }
            }
        }

        Ok(FetchResp {
            status,
            ctype,
            body,
            final_url,
            latency_ms: first_ms.unwrap_or_else(|| t0.elapsed().as_millis() as u32),
        })
    }

    async fn probe_once(
        &self,
        url: &str,
        headers: &BTreeMap<String, String>,
    ) -> Result<CheckResult, String> {
        let r = self.get_bounded(url, headers, 512 * 1024, true).await?;
        let lat = r.latency_ms;
        if r.status >= 400 {
            return Ok(CheckResult {
                ok: false,
                latency_ms: lat,
                reason: format!("http {}", r.status),
                ..Default::default()
            });
        }
        if stub_url_re().is_match(&r.final_url) {
            return Ok(CheckResult {
                ok: false,
                latency_ms: lat,
                reason: "stub: редирект на заглушку".to_string(),
                ..Default::default()
            });
        }

        let head = trim_bom_ws(&r.body);
        if head.starts_with(b"#EXTM3U") {
            let text = String::from_utf8_lossy(&r.body);
            let mut pl = parse_hls(&text, &r.final_url);
            let mut vfinal = r.final_url.clone();
            let mut depth = 0;

            while !pl.variants.is_empty() && depth < 2 {
                let vurl = pl.variants[0].1.clone();
                if stub_url_re().is_match(&vurl) {
                    return Ok(CheckResult {
                        ok: false,
                        latency_ms: lat,
                        reason: "stub: url варианта-заглушки".to_string(),
                        ..Default::default()
                    });
                }
                let vr = self.get_bounded(&vurl, headers, 512 * 1024, true).await?;
                if vr.status >= 400 {
                    return Ok(CheckResult {
                        ok: false,
                        latency_ms: lat,
                        reason: format!("variant http {}", vr.status),
                        ..Default::default()
                    });
                }
                if stub_url_re().is_match(&vr.final_url) {
                    return Ok(CheckResult {
                        ok: false,
                        latency_ms: lat,
                        reason: "stub: редирект варианта на заглушку".to_string(),
                        ..Default::default()
                    });
                }
                vfinal = vr.final_url;
                pl = parse_hls(&String::from_utf8_lossy(&vr.body), &vfinal);
                depth += 1;
            }

            if pl.segments.is_empty() {
                return Ok(CheckResult {
                    ok: false,
                    latency_ms: lat,
                    reason: "playlist без сегментов".to_string(),
                    ..Default::default()
                });
            }
            if pl.is_vod {
                return Ok(CheckResult {
                    ok: false,
                    latency_ms: lat,
                    reason: "stub: VOD/ENDLIST ролик вместо live-эфира".to_string(),
                    ..Default::default()
                });
            }
            let tail_start = pl.segments.len().saturating_sub(3);
            if pl.segments[tail_start..]
                .iter()
                .any(|s| stub_url_re().is_match(s))
            {
                return Ok(CheckResult {
                    ok: false,
                    latency_ms: lat,
                    reason: "stub: сегмент-заглушка".to_string(),
                    ..Default::default()
                });
            }

            let mut encrypted = false;
            for (method, key_uri) in &pl.keys {
                if method == "NONE" {
                    continue;
                }
                if method != "AES-128" {
                    return Ok(CheckResult {
                        ok: false,
                        latency_ms: lat,
                        reason: format!("drm: неподдерживаемый {method}"),
                        ..Default::default()
                    });
                }
                encrypted = true;
                if !key_uri.is_empty() {
                    let kr = self.get_bounded(key_uri, headers, 64, false).await?;
                    if kr.status >= 400 || kr.body.len() != 16 {
                        return Ok(CheckResult {
                            ok: false,
                            latency_ms: lat,
                            reason: format!("drm: ключ AES-128 недоступен ({})", kr.status),
                            ..Default::default()
                        });
                    }
                }
            }

            if !self.segment_check {
                return Ok(CheckResult {
                    ok: true,
                    latency_ms: lat,
                    reason: "ok".to_string(),
                    method: "playlist".to_string(),
                    ..Default::default()
                });
            }

            let seg = pl.segments.last().unwrap();
            let sr = self.get_bounded(seg, headers, 4096, false).await?;
            if sr.status >= 400 || sr.body.is_empty() {
                return Ok(CheckResult {
                    ok: false,
                    latency_ms: lat,
                    reason: format!("segment http {}", sr.status),
                    ..Default::default()
                });
            }
            if stub_url_re().is_match(&sr.final_url) {
                return Ok(CheckResult {
                    ok: false,
                    latency_ms: lat,
                    reason: "stub: редирект сегмента на заглушку".to_string(),
                    ..Default::default()
                });
            }
            let shead = String::from_utf8_lossy(&sr.body[..sr.body.len().min(48)]).to_ascii_lowercase();
            let shead_t = shead.trim_start();
            if shead_t.starts_with("<!doctype")
                || shead_t.starts_with("<html")
                || shead_t.starts_with("{\"error")
                || shead_t.starts_with("<error")
            {
                return Ok(CheckResult {
                    ok: false,
                    latency_ms: lat,
                    reason: "segment = html/error".to_string(),
                    ..Default::default()
                });
            }

            let seg_path = Url::parse(&sr.final_url)
                .map(|u| u.path().to_ascii_lowercase())
                .unwrap_or_default();
            if !encrypted
                && (seg_path.ends_with(".ts") || sr.ctype.contains("mp2t"))
                && sr.body.len() >= 376
            {
                let has_sync = (0..188).any(|i| sr.body[i] == 0x47 && sr.body[i + 188] == 0x47);
                if !has_sync {
                    return Ok(CheckResult {
                        ok: false,
                        latency_ms: lat,
                        reason: "segment не MPEG-TS".to_string(),
                        ..Default::default()
                    });
                }
            }

            if self.deep {
                if let Some(seq1) = pl.seq {
                    tokio::time::sleep(self.timeout.min(Duration::from_millis(5500))).await;
                    if let Ok(r2) = self.get_bounded(&vfinal, headers, 512 * 1024, true).await {
                        if r2.status < 400 {
                            let pl2 = parse_hls(&String::from_utf8_lossy(&r2.body), &r2.final_url);
                            if pl2.seq == Some(seq1) && pl2.segments == pl.segments {
                                return Ok(CheckResult {
                                    ok: false,
                                    latency_ms: lat,
                                    reason: "плейлист не обновляется (заморожен)".to_string(),
                                    ..Default::default()
                                });
                            }
                        }
                    }
                }
            }

            return Ok(CheckResult {
                ok: true,
                latency_ms: lat,
                reason: "ok".to_string(),
                method: "segment".to_string(),
                ..Default::default()
            });
        }

        if head.starts_with(b"<MPD")
            || r.ctype.contains("dash+xml")
            || (head.starts_with(b"<?xml")
                && r.body[..r.body.len().min(4096)]
                    .windows(4)
                    .any(|w| w.eq_ignore_ascii_case(b"<mpd")))
        {
            let text = String::from_utf8_lossy(&r.body);
            return Ok(check_mpd_manifest(&text, lat));
        }

        let head_lc = String::from_utf8_lossy(&head[..head.len().min(32)]).to_ascii_lowercase();
        if head_lc.starts_with("<!doctype") || head_lc.starts_with("<html") || r.ctype.contains("text/html") {
            return Ok(CheckResult {
                ok: false,
                latency_ms: lat,
                reason: "html вместо потока".to_string(),
                ..Default::default()
            });
        }

        let is_raw_ts = head.len() >= 376 && (0..188).any(|i| head[i] == 0x47 && head[i + 188] == 0x47);
        let is_media = is_raw_ts
            || (!head.is_empty() && head[0] == 0x47)
            || head.starts_with(b"FLV")
            || head[..head.len().min(16)].windows(4).any(|w| w == b"ftyp")
            || r.ctype.starts_with("video/")
            || r.ctype.starts_with("audio/")
            || r.ctype.starts_with("application/octet-stream");
        if is_media {
            return Ok(CheckResult {
                ok: true,
                latency_ms: lat,
                reason: "ok".to_string(),
                method: "stream".to_string(),
                ..Default::default()
            });
        }

        Ok(CheckResult {
            ok: false,
            latency_ms: lat,
            reason: format!(
                "неизвестный ответ ({})",
                if r.ctype.is_empty() { "no content-type" } else { &r.ctype }
            ),
            ..Default::default()
        })
    }

    pub async fn check(&self, url: &str, orig_headers: &BTreeMap<String, String>) -> CheckResult {
        let Ok(parsed) = Url::parse(url) else {
            return CheckResult {
                ok: false,
                reason: "некорректный URL".to_string(),
                ..Default::default()
            };
        };
        if !matches!(parsed.scheme(), "http" | "https") {
            return CheckResult {
                ok: false,
                reason: format!("схема {} не поддерживается", parsed.scheme()),
                ..Default::default()
            };
        }

        let host_key = Self::host_key(url).unwrap_or_default();
        if !host_key.is_empty() && self.is_host_tripped(&host_key) {
            return CheckResult {
                ok: false,
                latency_ms: 0,
                reason: "circuit-breaker: хост недоступен".to_string(),
                ..Default::default()
            };
        }

        let origin = format!(
            "{}://{}",
            parsed.scheme(),
            parsed.host_str().unwrap_or_default()
        );

        let mut base = BTreeMap::new();
        base.insert("User-Agent".to_string(), self.default_ua.clone());
        for (k, v) in orig_headers {
            if !v.is_empty() {
                base.insert(k.clone(), v.clone());
            }
        }

        let mut attempts: Vec<BTreeMap<String, String>> = Vec::with_capacity(6);
        attempts.push(base);

        // Для Xtream-панелей (/live/user/pass/id) уже задан okhttp/4.12.0; перебор 5 лишних UA
        // на оффлайн-канале только задерживает очередь аккаунта (max_connections=1) в 6 раз.
        if xtream_account_key(url).is_none() {
            let alt_specs: &[(&str, Option<&str>)] = &[
                (BROWSER_UA, None),
                (BROWSER_UA, Some("{origin}/")),
                ("WINK/1.44.1 (AndroidTV/9) HlsWinkPlayer", None),
                ("SmartTV", None),
                ("okhttp/4.12.0", None),
            ];
            for (ua, referer_tpl) in alt_specs {
                let mut h = BTreeMap::new();
                h.insert("User-Agent".to_string(), (*ua).to_string());
                if let Some(tpl) = referer_tpl {
                    h.insert("Referer".to_string(), tpl.replace("{origin}", &origin));
                } else if let Some(rf) = orig_headers.get("Referer") {
                    h.insert("Referer".to_string(), rf.clone());
                }
                if let Some(or) = orig_headers.get("Origin") {
                    h.insert("Origin".to_string(), or.clone());
                }
                attempts.push(h);
            }
        }

        let hard_budget = self.timeout * if self.deep { 6 } else { 4 };
        let res = tokio::time::timeout(hard_budget, async {
            let mut last = CheckResult {
                ok: false,
                reason: "no attempts".to_string(),
                ..Default::default()
            };
            for (idx, hdrs) in attempts.iter().enumerate() {
                match self.probe_once(url, hdrs).await {
                    Ok(mut r) => {
                        if !host_key.is_empty() {
                            self.record_host_reachable(&host_key, r.ok);
                        }
                        if r.ok {
                            if idx > 0 {
                                r.headers = hdrs.clone();
                            } else {
                                r.headers = orig_headers.clone();
                            }
                            return r;
                        }
                        let should_retry = r.reason.starts_with("stub:")
                            || retryable_http_re().is_match(&r.reason);
                        last = r;
                        if !should_retry {
                            return last;
                        }
                    }
                    Err(err) => {
                        if !host_key.is_empty() {
                            self.record_host_net_error(&host_key);
                        }
                        return CheckResult {
                            ok: false,
                            latency_ms: self.timeout.as_millis() as u32,
                            reason: err,
                            ..Default::default()
                        };
                    }
                }
            }
            last
        })
        .await;

        match res {
            Ok(r) => r,
            Err(_) => {
                if !host_key.is_empty() {
                    self.record_host_net_error(&host_key);
                }
                CheckResult {
                    ok: false,
                    latency_ms: hard_budget.as_millis() as u32,
                    reason: "timeout".to_string(),
                    ..Default::default()
                }
            }
        }
    }

    pub async fn check_many(
        self: Arc<Self>,
        items: Vec<(String, BTreeMap<String, String>)>,
    ) -> HashMap<String, CheckResult> {
        let total = items.len();
        let t0 = Instant::now();
        let sem = Arc::new(tokio::sync::Semaphore::new(self.concurrency));
        let done_cnt = Arc::new(AtomicUsize::new(0));
        let ok_cnt = Arc::new(AtomicUsize::new(0));
        let mut acct_locks: HashMap<String, Arc<tokio::sync::Mutex<()>>> = HashMap::new();
        for (url, _) in &items {
            if let Some(ak) = xtream_account_key(url) {
                acct_locks
                    .entry(ak)
                    .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())));
            }
        }
        let mut handles = Vec::with_capacity(total);

        for (url, headers) in items {
            let sem_c = sem.clone();
            let checker = self.clone();
            let done_c = done_cnt.clone();
            let ok_c = ok_cnt.clone();
            let acct_mtx = xtream_account_key(&url).and_then(|ak| acct_locks.get(&ak).cloned());
            handles.push(tokio::spawn(async move {
                // Для Xtream-аккаунтов (max_connections=1) держим не более 1 активного соединения на (host, user)
                let _acct_guard = match acct_mtx {
                    Some(ref m) => Some(m.lock().await),
                    None => None,
                };
                let _permit = sem_c.acquire().await;
                let r = checker.check(&url, &headers).await;
                drop(_permit);
                drop(_acct_guard);
                if r.ok {
                    ok_c.fetch_add(1, Ordering::Relaxed);
                }
                let n = done_c.fetch_add(1, Ordering::Relaxed) + 1;
                if n % 1000 == 0 || n == total {
                    info!(
                        "  HLS-проверка: {}/{} (живых {}), {:.1} с",
                        n,
                        total,
                        ok_c.load(Ordering::Relaxed),
                        t0.elapsed().as_secs_f64()
                    );
                }
                (url, r)
            }));
        }

        let mut results = HashMap::with_capacity(total);
        for h in handles {
            if let Ok((u, r)) = h.await {
                results.insert(u, r);
            }
        }
        results
    }
}

/// Возвращает ключ `(host:port/user)` для потоков Xtream Codes (`/live/<user>/<pass>/<id>`),
/// чтобы не превышать лимит `max_connections=1` при параллельной проверке каналов одной панели.
pub fn xtream_account_key(url: &str) -> Option<String> {
    let u = Url::parse(url).ok()?;
    let host = u.host_str()?;
    let port = u.port_or_known_default().unwrap_or(80);
    let segs: Vec<&str> = u.path().split('/').filter(|s| !s.is_empty()).collect();
    if segs.len() >= 4 && segs[0].eq_ignore_ascii_case("live") {
        return Some(format!("{host}:{port}/{}", segs[1]));
    }
    if segs.len() == 3
        && !segs[0].contains('.')
        && segs[2]
            .split('.')
            .next()
            .map(|id| !id.is_empty() && id.chars().all(|c| c.is_ascii_digit()))
            .unwrap_or(false)
    {
        return Some(format!("{host}:{port}/{}", segs[0]));
    }
    None
}

fn trim_bom_ws(mut b: &[u8]) -> &[u8] {
    if b.starts_with(&[0xEF, 0xBB, 0xBF]) {
        b = &b[3..];
    }
    while let Some(&first) = b.first() {
        if matches!(first, b' ' | b'\t' | b'\r' | b'\n') {
            b = &b[1..];
        } else {
            break;
        }
    }
    b
}

//! HTTP/Web/HDHomeRun сервер `iptv-rs` (слушает одновременно `:9191` и `:9192` без логинов).
//! Совместим с `open-ott-play` (`ottplay-foss` / `ottplay-android`), TiviMate, Televizo, Safari/iOS
//! и Jellyfin Live TV & DVR.

use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{BufReader, Read};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use axum::body::Body;
use axum::extract::{Path as AxumPath, Request, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use bytes::Bytes;
use flate2::read::MultiGzDecoder;
use serde_json::{json, Value};
use tokio::sync::{mpsc, Mutex, RwLock};
use tokio_stream::wrappers::ReceiverStream;
use tracing::{info, warn};

use crate::cluster::{run_extractor, run_merge};
use crate::epg::{has_epg_output, run_epg_grab};
use crate::m3u::{encode_path_segment, format_entry, m3u_header, render_output_m3u};
use crate::models::{read_json_or, rss_mb, Channel, EnvConfig};
use crate::proxy::ProxyManager;
use crate::publish::run_publish;
use crate::sources::run_telegram_grab;

const UI_HTML: &str = include_str!("ui.html");
const HDHR_DEVICE_ID: &str = "12345678";

pub struct AppState {
    pub env: EnvConfig,
    pub channels: RwLock<Arc<Vec<Channel>>>,
    pub by_key: RwLock<Arc<HashMap<String, Channel>>>,
    pub by_number: RwLock<Arc<HashMap<u32, Channel>>>,
    pub proxy: ProxyManager,
    pub job_lock: Mutex<()>,
    pub running_job: RwLock<Option<String>>,
    pub started_at: Instant,
}

impl AppState {
    pub fn new(env: EnvConfig, initial_channels: Vec<Channel>) -> Arc<Self> {
        let proxy = ProxyManager::new(env.default_ua.clone());
        let (by_key, by_num) = Self::build_maps(&initial_channels);
        Arc::new(Self {
            env,
            channels: RwLock::new(Arc::new(initial_channels)),
            by_key: RwLock::new(Arc::new(by_key)),
            by_number: RwLock::new(Arc::new(by_num)),
            proxy,
            job_lock: Mutex::new(()),
            running_job: RwLock::new(None),
            started_at: Instant::now(),
        })
    }

    fn build_maps(list: &[Channel]) -> (HashMap<String, Channel>, HashMap<u32, Channel>) {
        let mut by_k = HashMap::with_capacity(list.len());
        let mut by_n = HashMap::with_capacity(list.len());
        for c in list {
            by_k.insert(c.key.clone(), c.clone());
            if let Some(n) = c.number {
                by_n.insert(n, c.clone());
            }
        }
        (by_k, by_n)
    }

    pub async fn set_channels(&self, list: Vec<Channel>) {
        let (by_k, by_n) = Self::build_maps(&list);
        *self.channels.write().await = Arc::new(list);
        *self.by_key.write().await = Arc::new(by_k);
        *self.by_number.write().await = Arc::new(by_n);
    }

    pub async fn find_channel(&self, raw_key: &str) -> Option<Channel> {
        let clean = raw_key
            .trim_end_matches(".ts")
            .trim_end_matches(".m3u8")
            .trim_end_matches(".m3u");
        if let Some(ch) = self.by_key.read().await.get(clean).cloned() {
            return Some(ch);
        }
        if let Ok(num) = clean.parse::<u32>() {
            if let Some(ch) = self.by_number.read().await.get(&num).cloned() {
                return Some(ch);
            }
        }
        None
    }
}

pub fn spawn_background_job(state: Arc<AppState>, job: &'static str) -> bool {
    let state_c = state.clone();
    tokio::spawn(async move {
        let Ok(_guard) = state_c.job_lock.try_lock() else {
            info!("задача {job}: пропускаю, уже выполняется другая фоновая задача");
            return;
        };
        *state_c.running_job.write().await = Some(job.to_string());
        let st_inner = state_c.clone();
        let inner = tokio::spawn(async move {
            match job {
                "merge" | "merge-force" => {
                    let force_cv = job == "merge-force";
                    run_telegram_grab(&st_inner.env).await;
                    let chs = run_merge(&st_inner.env, force_cv).await;
                    st_inner.set_channels(chs).await;
                    if !has_epg_output(&st_inner.env.out_dir) {
                        *st_inner.running_job.write().await = Some("epg".to_string());
                        run_epg_grab(&st_inner.env).await;
                    }
                    if st_inner.env.gh_pages_enabled() {
                        *st_inner.running_job.write().await = Some("publish".to_string());
                        let _ = run_publish(&st_inner.env).await;
                    }
                }
                "epg" => {
                    run_epg_grab(&st_inner.env).await;
                    if st_inner.env.gh_pages_enabled() {
                        *st_inner.running_job.write().await = Some("publish".to_string());
                        let _ = run_publish(&st_inner.env).await;
                    }
                }
                "extractor" => {
                    run_extractor(&st_inner.env).await;
                    let chs = run_merge(&st_inner.env, false).await;
                    st_inner.set_channels(chs).await;
                    if st_inner.env.gh_pages_enabled() {
                        *st_inner.running_job.write().await = Some("publish".to_string());
                        let _ = run_publish(&st_inner.env).await;
                    }
                }
                "telegram" => {
                    run_telegram_grab(&st_inner.env).await;
                }
                "publish" => {
                    let _ = run_publish(&st_inner.env).await;
                }
                _ => {}
            }
        })
        .await;
        if let Err(e) = inner {
            warn!("фоновая задача {job} аварийно завершилась: {e}");
        }
        *state_c.running_job.write().await = None;
    });
    true
}

/// Глобальный CORS + Private Network Access (PNA) для браузерных/Tauri/SmartTV плееров (open-ott-play и др.).
async fn cors_pna_middleware(req: Request, next: Next) -> Response {
    if req.method() == Method::OPTIONS {
        let mut resp = StatusCode::NO_CONTENT.into_response();
        inject_cors_headers(resp.headers_mut());
        return resp;
    }
    let mut resp = next.run(req).await;
    inject_cors_headers(resp.headers_mut());
    resp
}

fn inject_cors_headers(h: &mut HeaderMap) {
    h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*"));
    h.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("GET, HEAD, POST, OPTIONS"),
    );
    h.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, HeaderValue::from_static("*"));
    h.insert(
        header::ACCESS_CONTROL_EXPOSE_HEADERS,
        HeaderValue::from_static("Content-Length, Content-Range, Content-Type, Accept-Ranges"),
    );
    if let Ok(name) = header::HeaderName::from_bytes(b"access-control-allow-private-network") {
        h.insert(name, HeaderValue::from_static("true"));
    }
}

pub fn build_router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/", get(ui_index))
        .route("/healthz", get(healthz))
        .route("/output/m3u", get(output_m3u).head(output_m3u_head))
        .route("/output/epg", get(output_epg_xml).head(output_epg_xml_head))
        .route("/epg.xml", get(output_epg_xml).head(output_epg_xml_head))
        .route("/epg.xml.gz", get(output_epg_gz).head(output_epg_gz_head))
        .route("/merged.m3u", get(merged_m3u).head(merged_m3u_head))
        .route("/channel/:name", get(channel_m3u))
        // In-memory Live HLS прокси (/output/m3u -> OTT-play Android, TiviMate, Televizo, Safari/Web)
        .route("/hls/:key/index.m3u8", get(hls_manifest).head(hls_manifest_head))
        .route("/hls/:key/:seg", get(hls_segment).head(hls_segment_head))
        // Непрерывный 188-байтный MPEG-TS прокси (/hdhr/lineup.json -> Jellyfin Live TV & DVR)
        .route("/proxy/ts/stream/:key", get(proxy_ts_stream).head(proxy_ts_stream_head))
        .route("/stream/:key", get(proxy_ts_stream).head(proxy_ts_stream_head))
        // HDHomeRun эмуляция тюнера для Jellyfin Live TV & DVR
        .route("/hdhr/discover.json", get(hdhr_discover_prefixed))
        .route("/discover.json", get(hdhr_discover_root))
        .route("/hdhr/lineup_status.json", get(hdhr_lineup_status))
        .route("/lineup_status.json", get(hdhr_lineup_status))
        .route("/hdhr/lineup.json", get(hdhr_lineup))
        .route("/lineup.json", get(hdhr_lineup))
        .route("/hdhr/device.xml", get(hdhr_device_xml_prefixed))
        .route("/device.xml", get(hdhr_device_xml_root))
        // JSON диагностика и API управления
        .route("/status.json", get(status_json))
        .route("/cv_report.json", get(cv_report_json))
        .route("/epg_status.json", get(epg_status_json))
        .route("/channels.json", get(channels_json))
        .route("/epg_ids.json", get(epg_ids_json))
        .route("/api/trigger/:job", post(api_trigger))
        .route("/api/channels/:key/switch", post(api_switch_channel))
        .layer(middleware::from_fn(cors_pna_middleware))
        .with_state(state)
}

fn request_base_url(headers: &HeaderMap, env: &EnvConfig) -> String {
    if let Some(host) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) {
        if !host.is_empty() {
            let proto = headers
                .get("x-forwarded-proto")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("http");
            return format!("{proto}://{host}");
        }
    }
    env.public_base_url.clone()
}

fn std_headers(content_type: &'static str) -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(header::CONTENT_TYPE, content_type.parse().unwrap());
    h.insert(
        header::CACHE_CONTROL,
        "no-store, no-cache, must-revalidate".parse().unwrap(),
    );
    h
}

async fn ui_index() -> impl IntoResponse {
    Html(UI_HTML)
}

async fn healthz(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let chs = state.channels.read().await;
    let active_ch = chs.iter().filter(|c| !c.backends.is_empty()).count();
    Json(json!({
        "ok": true,
        "channels": active_ch,
        "active_streams": state.proxy.active_streams().len(),
        "rss_mb": (rss_mb() * 10.0).round() / 10.0,
        "uptime_s": state.started_at.elapsed().as_secs(),
    }))
}

async fn output_m3u(headers: HeaderMap, State(state): State<Arc<AppState>>) -> Response {
    let base = request_base_url(&headers, &state.env);
    let chs = state.channels.read().await;
    let body = render_output_m3u(&chs, &base);
    (
        StatusCode::OK,
        std_headers("audio/x-mpegurl; charset=utf-8"),
        body,
    )
        .into_response()
}

async fn output_m3u_head() -> Response {
    (
        StatusCode::OK,
        std_headers("audio/x-mpegurl; charset=utf-8"),
        Body::empty(),
    )
        .into_response()
}

async fn merged_m3u(State(state): State<Arc<AppState>>) -> Response {
    let p = state.env.out_dir.join("merged.m3u");
    match tokio::fs::read(&p).await {
        Ok(bytes) => (
            StatusCode::OK,
            std_headers("audio/x-mpegurl; charset=utf-8"),
            bytes,
        )
            .into_response(),
        Err(_) => (StatusCode::NOT_FOUND, "merged.m3u not ready").into_response(),
    }
}

async fn merged_m3u_head(State(state): State<Arc<AppState>>) -> Response {
    let p = state.env.out_dir.join("merged.m3u");
    if p.exists() {
        (
            StatusCode::OK,
            std_headers("audio/x-mpegurl; charset=utf-8"),
            Body::empty(),
        )
            .into_response()
    } else {
        StatusCode::NOT_FOUND.into_response()
    }
}

async fn channel_m3u(
    headers: HeaderMap,
    AxumPath(name): AxumPath<String>,
    State(state): State<Arc<AppState>>,
) -> Response {
    let Some(ch) = state.find_channel(&name).await else {
        return (StatusCode::NOT_FOUND, "channel not found").into_response();
    };
    let base = request_base_url(&headers, &state.env);
    let head = m3u_header(&[format!("{base}/output/epg")]);
    let mut lines = Vec::with_capacity(ch.backends.len());
    for (idx, b) in ch.backends.iter().enumerate() {
        let mut attrs = BTreeMap::new();
        if !ch.tvg_id.is_empty() {
            attrs.insert("tvg-id".to_string(), ch.tvg_id.clone());
        }
        attrs.insert("group-title".to_string(), ch.name.clone());
        if !ch.logo.is_empty() {
            attrs.insert("tvg-logo".to_string(), ch.logo.clone());
        }
        let title = if b.res.is_empty() {
            format!("{} #{} [{}]", ch.name, idx + 1, b.src)
        } else {
            format!("{} #{} [{}, {}]", ch.name, idx + 1, b.src, b.res)
        };
        lines.push(format_entry(&title, &b.url, &attrs, Some(&b.headers), true));
    }
    let body = format!("{head}\n{}\n", lines.join("\n"));
    (
        StatusCode::OK,
        std_headers("audio/x-mpegurl; charset=utf-8"),
        body,
    )
        .into_response()
}

// ---------------------------------------------------------------------------
// Live HLS эндпоинты (/hls/:key/index.m3u8 и /hls/:key/:seg)
// ---------------------------------------------------------------------------

fn rewrite_hls_manifest_urls(raw: &[u8], base: &str, encoded_key: &str) -> String {
    let text = String::from_utf8_lossy(raw);
    let mut out = String::with_capacity(text.len() + 256);
    for line in text.lines() {
        let trimmed = line.trim();
        if !trimmed.is_empty() && !trimmed.starts_with('#') && trimmed.ends_with(".ts") {
            out.push_str(&format!("{base}/hls/{encoded_key}/{trimmed}\n"));
        } else {
            out.push_str(trimmed);
            out.push('\n');
        }
    }
    out
}

async fn hls_manifest(
    headers: HeaderMap,
    AxumPath(key): AxumPath<String>,
    State(state): State<Arc<AppState>>,
) -> Response {
    let Some(channel) = state.find_channel(&key).await else {
        warn!("hls 404: канал не найден ({key})");
        return (StatusCode::NOT_FOUND, "канал не найден").into_response();
    };
    let base = request_base_url(&headers, &state.env);
    let enc_key = encode_path_segment(&channel.key);
    match state.proxy.get_hls_manifest(channel).await {
        Ok(bytes) => {
            let body = rewrite_hls_manifest_urls(&bytes, &base, &enc_key);
            (
                StatusCode::OK,
                std_headers("application/vnd.apple.mpegurl; charset=utf-8"),
                body,
            )
                .into_response()
        }
        Err(msg) => (StatusCode::BAD_GATEWAY, msg).into_response(),
    }
}

async fn hls_manifest_head(
    AxumPath(key): AxumPath<String>,
    State(state): State<Arc<AppState>>,
) -> Response {
    if state.find_channel(&key).await.is_some() {
        (
            StatusCode::OK,
            std_headers("application/vnd.apple.mpegurl; charset=utf-8"),
            Body::empty(),
        )
            .into_response()
    } else {
        StatusCode::NOT_FOUND.into_response()
    }
}

fn parse_byte_range(range_hdr: &str, total: usize) -> Option<(usize, usize)> {
    let spec = range_hdr.trim().strip_prefix("bytes=")?;
    let (start_s, end_s) = spec.split_once('-')?;
    if start_s.is_empty() {
        let suffix: usize = end_s.parse().ok()?;
        if suffix == 0 || total == 0 {
            return None;
        }
        let start = total.saturating_sub(suffix);
        Some((start, total - 1))
    } else {
        let start: usize = start_s.parse().ok()?;
        if start >= total {
            return None;
        }
        let end = if end_s.is_empty() {
            total - 1
        } else {
            end_s.parse::<usize>().ok()?.min(total - 1)
        };
        if start <= end {
            Some((start, end))
        } else {
            None
        }
    }
}

async fn hls_segment(
    headers: HeaderMap,
    AxumPath((key, seg)): AxumPath<(String, String)>,
    State(state): State<Arc<AppState>>,
) -> Response {
    let Some(ch) = state.find_channel(&key).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Some(bytes) = state.proxy.get_hls_segment(&ch.key, &seg).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let total = bytes.len();
    let mut h = HeaderMap::new();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static("video/mp2t"));
    h.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));

    if let Some(r_str) = headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
        if let Some((start, end)) = parse_byte_range(r_str, total) {
            let len = end - start + 1;
            h.insert(
                header::CONTENT_LENGTH,
                HeaderValue::from_str(&len.to_string()).unwrap(),
            );
            h.insert(
                header::CONTENT_RANGE,
                HeaderValue::from_str(&format!("bytes {start}-{end}/{total}")).unwrap(),
            );
            return (
                StatusCode::PARTIAL_CONTENT,
                h,
                bytes[start..=end].to_vec(),
            )
                .into_response();
        }
    }

    h.insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&total.to_string()).unwrap(),
    );
    (StatusCode::OK, h, bytes).into_response()
}

async fn hls_segment_head(
    AxumPath((key, seg)): AxumPath<(String, String)>,
    State(state): State<Arc<AppState>>,
) -> Response {
    let Some(ch) = state.find_channel(&key).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Some(bytes) = state.proxy.get_hls_segment(&ch.key, &seg).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mut h = HeaderMap::new();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static("video/mp2t"));
    h.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    h.insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&bytes.len().to_string()).unwrap(),
    );
    (StatusCode::OK, h, Body::empty()).into_response()
}

// ---------------------------------------------------------------------------
// EPG и MPEG-TS эндпоинты
// ---------------------------------------------------------------------------

fn stream_file_chunks(path: PathBuf, gunzip: bool) -> Option<Body> {
    let file = File::open(&path).ok()?;
    let (tx, rx) = mpsc::channel::<Result<Bytes, std::io::Error>>(8);

    tokio::task::spawn_blocking(move || {
        let mut buf = vec![0u8; 64 * 1024];
        if gunzip {
            let mut dec = MultiGzDecoder::new(BufReader::with_capacity(64 * 1024, file));
            loop {
                match dec.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => {
                        if tx.blocking_send(Ok(Bytes::copy_from_slice(&buf[..n]))).is_err() {
                            break;
                        }
                    }
                    Err(e) => {
                        warn!("ошибка распаковки EPG на лету: {e}");
                        break;
                    }
                }
            }
        } else {
            let mut rdr = BufReader::with_capacity(64 * 1024, file);
            loop {
                match rdr.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => {
                        if tx.blocking_send(Ok(Bytes::copy_from_slice(&buf[..n]))).is_err() {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
        }
    });

    Some(Body::from_stream(ReceiverStream::new(rx)))
}

async fn output_epg_xml(State(state): State<Arc<AppState>>) -> Response {
    let p = state.env.out_dir.join("epg.xml.gz");
    match stream_file_chunks(p, true) {
        Some(body) => (
            StatusCode::OK,
            std_headers("application/xml; charset=utf-8"),
            body,
        )
            .into_response(),
        None => (
            StatusCode::OK,
            std_headers("application/xml; charset=utf-8"),
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><tv></tv>\n",
        )
            .into_response(),
    }
}

async fn output_epg_xml_head() -> Response {
    (
        StatusCode::OK,
        std_headers("application/xml; charset=utf-8"),
        Body::empty(),
    )
        .into_response()
}

async fn output_epg_gz(State(state): State<Arc<AppState>>) -> Response {
    let p = state.env.out_dir.join("epg.xml.gz");
    match stream_file_chunks(p, false) {
        Some(body) => (StatusCode::OK, std_headers("application/gzip"), body).into_response(),
        None => (StatusCode::NOT_FOUND, "epg.xml.gz not ready").into_response(),
    }
}

async fn output_epg_gz_head(State(state): State<Arc<AppState>>) -> Response {
    if state.env.out_dir.join("epg.xml.gz").exists() {
        (StatusCode::OK, std_headers("application/gzip"), Body::empty()).into_response()
    } else {
        StatusCode::NOT_FOUND.into_response()
    }
}

async fn proxy_ts_stream(
    AxumPath(key): AxumPath<String>,
    State(state): State<Arc<AppState>>,
) -> Response {
    let Some(channel) = state.find_channel(&key).await else {
        warn!("stream 404: канал не найден ({key})");
        return (StatusCode::NOT_FOUND, "канал не найден").into_response();
    };
    let Some(stream) = state.proxy.subscribe(channel) else {
        return (StatusCode::SERVICE_UNAVAILABLE, "у канала нет живых бэкендов").into_response();
    };
    let mut h = HeaderMap::new();
    h.insert(header::CONTENT_TYPE, "video/mp2t".parse().unwrap());
    h.insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
    (StatusCode::OK, h, Body::from_stream(stream)).into_response()
}

async fn proxy_ts_stream_head(
    AxumPath(key): AxumPath<String>,
    State(state): State<Arc<AppState>>,
) -> Response {
    if state.find_channel(&key).await.is_some() {
        let mut h = HeaderMap::new();
        h.insert(header::CONTENT_TYPE, "video/mp2t".parse().unwrap());
        h.insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
        (StatusCode::OK, h, Body::empty()).into_response()
    } else {
        StatusCode::NOT_FOUND.into_response()
    }
}

// ---------------------------------------------------------------------------
// HDHomeRun эмуляция для Jellyfin Live TV & DVR
// ---------------------------------------------------------------------------

fn render_discover(base: &str, prefix: &str) -> Value {
    let hdhr_base = format!("{base}{prefix}");
    json!({
        "FriendlyName": "iptv-rs HDHomeRun",
        "ModelNumber": "HDTC-2US",
        "FirmwareName": "hdhomerun3_atsc",
        "FirmwareVersion": "20200101",
        "DeviceID": HDHR_DEVICE_ID,
        "DeviceAuth": "test_auth_token",
        "BaseURL": hdhr_base,
        "LineupURL": format!("{hdhr_base}/lineup.json"),
        "TunerCount": 16
    })
}

async fn hdhr_discover_prefixed(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    let base = request_base_url(&headers, &state.env);
    Json(render_discover(&base, "/hdhr"))
}

async fn hdhr_discover_root(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    let base = request_base_url(&headers, &state.env);
    Json(render_discover(&base, ""))
}

async fn hdhr_lineup_status() -> impl IntoResponse {
    Json(json!({
        "ScanInProgress": 0,
        "ScanPossible": 0,
        "Source": "Cable",
        "SourceList": ["Cable"]
    }))
}

async fn hdhr_lineup(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    let base = request_base_url(&headers, &state.env);
    let chs = state.channels.read().await;
    let mut lineup = Vec::with_capacity(chs.len());
    for (idx, ch) in chs.iter().enumerate() {
        if ch.backends.is_empty() {
            continue;
        }
        let gnum = ch.number.unwrap_or((idx as u32) + 100).to_string();
        let is_hd = ch
            .backends
            .first()
            .map(|b| b.res.contains("1080") || b.res.contains("720"))
            .unwrap_or(false);
        lineup.push(json!({
            "GuideNumber": gnum,
            "GuideName": ch.name,
            "URL": format!("{base}/proxy/ts/stream/{}", encode_path_segment(&ch.key)),
            "Guide_ID": gnum,
            "Station": gnum,
            "HD": if is_hd { 1 } else { 0 }
        }));
    }
    Json(lineup)
}

fn render_device_xml(base: &str, prefix: &str) -> String {
    let hdhr_base = format!("{base}{prefix}");
    format!(
        "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n<root>\n  <DeviceID>{HDHR_DEVICE_ID}</DeviceID>\n  <FriendlyName>iptv-rs HDHomeRun</FriendlyName>\n  <ModelNumber>HDTC-2US</ModelNumber>\n  <FirmwareName>hdhomerun3_atsc</FirmwareName>\n  <FirmwareVersion>20200101</FirmwareVersion>\n  <DeviceAuth>test_auth_token</DeviceAuth>\n  <BaseURL>{hdhr_base}</BaseURL>\n  <LineupURL>{hdhr_base}/lineup.json</LineupURL>\n</root>\n"
    )
}

async fn hdhr_device_xml_prefixed(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Response {
    let base = request_base_url(&headers, &state.env);
    (
        StatusCode::OK,
        std_headers("application/xml; charset=utf-8"),
        render_device_xml(&base, "/hdhr"),
    )
        .into_response()
}

async fn hdhr_device_xml_root(
    headers: HeaderMap,
    State(state): State<Arc<AppState>>,
) -> Response {
    let base = request_base_url(&headers, &state.env);
    (
        StatusCode::OK,
        std_headers("application/xml; charset=utf-8"),
        render_device_xml(&base, ""),
    )
        .into_response()
}

// ---------------------------------------------------------------------------
// JSON-эндпоинты статуса и управления
// ---------------------------------------------------------------------------

async fn status_json(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let mut val: Value = read_json_or(&state.env.out_dir.join("status.json"), json!({}));
    if let Some(obj) = val.as_object_mut() {
        let chs = state.channels.read().await;
        let active_ch = chs.iter().filter(|c| !c.backends.is_empty()).count();
        let total_b: usize = chs.iter().map(|c| c.backends.len()).sum();
        obj.entry("channels").or_insert_with(|| json!(active_ch));
        obj.entry("backends").or_insert_with(|| json!(total_b));
        obj.insert("rss_mb".to_string(), json!((rss_mb() * 100.0).round() / 100.0));
        obj.insert("uptime_s".to_string(), json!(state.started_at.elapsed().as_secs()));
        obj.insert(
            "running_job".to_string(),
            json!(state.running_job.read().await.clone()),
        );
        obj.insert(
            "active_streams".to_string(),
            json!(state.proxy.active_streams()),
        );
        if state.env.gh_pages_enabled() {
            let pages_url = state.env.resolved_gh_pages_url();
            let mut pub_st: Value =
                read_json_or(&state.env.state_dir.join("publish_status.json"), json!({}));
            if let Some(pobj) = pub_st.as_object_mut() {
                pobj.insert("enabled".to_string(), json!(true));
                pobj.entry("url").or_insert_with(|| json!(pages_url));
                pobj.entry("playlist_url")
                    .or_insert_with(|| json!(format!("{pages_url}/playlist.m3u")));
                pobj.entry("epg_url")
                    .or_insert_with(|| json!(format!("{pages_url}/epg.xml.gz")));
            }
            obj.insert("gh_pages".to_string(), pub_st);
        }
    }
    Json(val)
}

async fn cv_report_json(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let val: Value = read_json_or(&state.env.out_dir.join("cv_report.json"), json!({}));
    Json(val)
}

async fn epg_status_json(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let val: Value = read_json_or(&state.env.out_dir.join("epg_status.json"), json!({}));
    Json(val)
}

async fn channels_json(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let chs = state.channels.read().await.clone();
    Json((*chs).clone())
}

async fn epg_ids_json(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let val: Value = read_json_or(&state.env.out_dir.join("epg_ids.json"), json!([]));
    Json(val)
}

async fn api_trigger(
    AxumPath(job): AxumPath<String>,
    State(state): State<Arc<AppState>>,
) -> Response {
    let static_job: &'static str = match job.as_str() {
        "merge" => "merge",
        "merge-force" => "merge-force",
        "epg" => "epg",
        "extractor" => "extractor",
        "telegram" => "telegram",
        "publish" => "publish",
        _ => return (StatusCode::BAD_REQUEST, "unknown job").into_response(),
    };
    spawn_background_job(state, static_job);
    Json(json!({"queued": true, "job": static_job})).into_response()
}

async fn api_switch_channel(
    AxumPath(key): AxumPath<String>,
    State(state): State<Arc<AppState>>,
) -> Response {
    let Some(ch) = state.find_channel(&key).await else {
        return (StatusCode::NOT_FOUND, "channel not found").into_response();
    };
    let next_idx = state.proxy.switch_backend(&ch.key, ch.backends.len());
    Json(json!({
        "ok": true,
        "channel": ch.key,
        "next_backend_index": next_idx.map(|i| i + 1),
        "total_backends": ch.backends.len()
    }))
    .into_response()
}

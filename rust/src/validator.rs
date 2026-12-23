//! Этапы 2–4 валидации видеопотоков (чистый Rust + FFmpeg NVDEC PPM pipe + C-FFI `libtesseract.so.5`):
//!   2) Декодирование 3 кадров через `ffmpeg -f image2pipe -c:v ppm pipe:1` с автоопределением
//!      NVIDIA NVDEC (`-hwaccel cuda` при наличии `/dev/nvidia0`) и автоматическим software-фолбэком;
//!   3) Нативный CV без OpenCV: чёрный/однотонный экран, настроечные полосы ГЦП (SMPTE 7 / EBU 8),
//!      межкадровое движение `motion_mad`, 64-битный `dHash` (в т.ч. кросс-прогонный детектор зависания),
//!      64-корзинная гистограмма `top2_bg` и энтропия Шеннона;
//!   4) Двухпроходный OCR (`rus+eng`) по сдвоенному холсту 860px (8x8 CLAHE сверху + инверсия с
//!      бинаризацией Otsu снизу) через пул из 3 постоянных `TessBaseAPI` в ОЗУ процесса.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ffi::{CStr, CString};
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

use libc::{c_char, c_int};
use regex::Regex;
use serde_json::json;
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use tracing::{info, warn};

use crate::m3u::fix_homoglyphs;
use crate::models::{
    iso_now, now_f64, read_json_or, short_hash, trim_heap, write_json, CVResult, EnvConfig,
    SourcesConfig,
};

// ---------------------------------------------------------------------------
// Прямой C-FFI к libtesseract.so.5 (пул инициализированных движков в RAM)
// ---------------------------------------------------------------------------

enum TessBaseAPI {}

extern "C" {
    fn TessBaseAPICreate() -> *mut TessBaseAPI;
    fn TessBaseAPIDelete(handle: *mut TessBaseAPI);
    fn TessBaseAPIInit3(
        handle: *mut TessBaseAPI,
        datapath: *const c_char,
        language: *const c_char,
    ) -> c_int;
    fn TessBaseAPISetPageSegMode(handle: *mut TessBaseAPI, mode: c_int);
    fn TessBaseAPISetVariable(
        handle: *mut TessBaseAPI,
        name: *const c_char,
        value: *const c_char,
    ) -> c_int;
    fn TessBaseAPISetImage(
        handle: *mut TessBaseAPI,
        imagedata: *const u8,
        width: c_int,
        height: c_int,
        bytes_per_pixel: c_int,
        bytes_per_line: c_int,
    );
    fn TessBaseAPIGetUTF8Text(handle: *mut TessBaseAPI) -> *mut c_char;
    fn TessBaseAPIClear(handle: *mut TessBaseAPI);
    fn TessDeleteText(text: *mut c_char);
}

struct TessEngine {
    ptr: *mut TessBaseAPI,
}

unsafe impl Send for TessEngine {}

impl TessEngine {
    fn new() -> Option<Self> {
        unsafe {
            let ptr = TessBaseAPICreate();
            if ptr.is_null() {
                return None;
            }
            let lang = CString::new("rus+eng").unwrap();
            if TessBaseAPIInit3(ptr, std::ptr::null(), lang.as_ptr()) != 0 {
                TessBaseAPIDelete(ptr);
                return None;
            }
            // PSM 11 = Sparse text: находит разрозненные надписи на промо-постерах с QR-кодами и иконками
            TessBaseAPISetPageSegMode(ptr, 11);
            let k_dbg = CString::new("debug_file").unwrap();
            let v_dbg = CString::new("/dev/null").unwrap();
            TessBaseAPISetVariable(ptr, k_dbg.as_ptr(), v_dbg.as_ptr());
            Some(Self { ptr })
        }
    }

    fn recognize_gray(&mut self, img: &[u8], width: usize, height: usize) -> String {
        if img.len() < width * height || width == 0 || height == 0 {
            return String::new();
        }
        unsafe {
            TessBaseAPISetImage(
                self.ptr,
                img.as_ptr(),
                width as c_int,
                height as c_int,
                1,
                width as c_int,
            );
            let raw_ptr = TessBaseAPIGetUTF8Text(self.ptr);
            let text = if raw_ptr.is_null() {
                String::new()
            } else {
                let s = CStr::from_ptr(raw_ptr).to_string_lossy().into_owned();
                TessDeleteText(raw_ptr);
                s
            };
            TessBaseAPIClear(self.ptr);
            text
        }
    }
}

impl Drop for TessEngine {
    fn drop(&mut self) {
        if !self.ptr.is_null() {
            unsafe {
                TessBaseAPIDelete(self.ptr);
            }
        }
    }
}

pub struct OcrPool {
    engines: Mutex<Vec<TessEngine>>,
    cvar: Condvar,
    available: bool,
}

impl OcrPool {
    pub fn new(size: usize) -> Arc<Self> {
        let mut vec = Vec::with_capacity(size);
        for _ in 0..size.max(1) {
            if let Some(eng) = TessEngine::new() {
                vec.push(eng);
            }
        }
        let available = !vec.is_empty();
        if !available {
            warn!("libtesseract rus+eng не инициализировался — OCR будет пропущен");
        }
        Arc::new(Self {
            engines: Mutex::new(vec),
            cvar: Condvar::new(),
            available,
        })
    }

    pub fn run_ocr(&self, canvas: &[u8], width: usize, height: usize) -> String {
        if !self.available {
            return String::new();
        }
        let mut eng = {
            let mut guard = self.engines.lock().unwrap();
            while guard.is_empty() {
                guard = self.cvar.wait(guard).unwrap();
            }
            guard.pop().unwrap()
        };
        let raw = eng.recognize_gray(canvas, width, height);
        {
            let mut guard = self.engines.lock().unwrap();
            guard.push(eng);
            self.cvar.notify_one();
        }
        let fixed = fix_homoglyphs(&raw).to_lowercase().replace('ё', "е");
        fixed.split_whitespace().collect::<Vec<_>>().join(" ")
    }
}

// ---------------------------------------------------------------------------
// Словари детектора текстовых видео-заглушек (Tier 1 + Tier 2, RU + EN)
// ---------------------------------------------------------------------------

fn hard_slate_patterns() -> &'static Vec<Regex> {
    static RE: OnceLock<Vec<Regex>> = OnceLock::new();
    RE.get_or_init(|| {
        let pats = [
            r"(?i)(?:канал|телеканал|вещани[ея]|трансляци[яи]|просмотр|видео|поток|стрим|эфир|контент)\s+(?:сейчас\s+|временно\s+|еще\s+)?не\s*доступ",
            r"(?i)не\s*доступ\w*\s+(?:в\s+(?:вашем|этом|данной)|на\s+(?:этой|данной)|для\s+просмотр)",
            r"(?i)не\s+показывает\s+видео\s+на\s+этой\s+территор",
            r"(?i)вещани[ея]\s+(?:временно\s+)?(?:прекращен|приостановлен|завершен|остановлен|ограничен)",
            r"(?i)трансляци[яи]\s+(?:временно\s+)?(?:прекращен|приостановлен|завершен|окончен|недоступ)",
            r"(?i)откройте\s+(?:его\s+|канал\s+)?в\s+официальном\s+приложени",
            r"(?i)(?:смотрите|смотреть)\s+(?:телеканалы|каналы|тв|эфир|трансляци\w*).*?(?:в\s+приложени|на\s+сайте)",
            r"(?i)(?:телеканалы|каналы)\s+на\s+телевизоре\s+в\s+приложени",
            r"(?i)в\s+приложени[ия]\s+(?:cinerama|wink|кинопоиск|kinopoisk|иви|ivi|okko|смотр[её]шк|триколор|билайн|мегафон|мтс|kion|premier|start)",
            r"(?i)(?:сканируйте|отсканируйте|наведите\s+камеру\s+на)\s+qr[\s\-]*код",
            r"(?i)чтобы\s+скачать\s+приложени",
            r"(?i)\b\d{2,3}\+\s*(?:телеканал\w*|telekanal\w*)\b",
            r"(?i)\b\d+\s*(?:дней|дня|день|kun)\s*(?:за|—|-)\s*\d+\s*(?:руб|uzs|сум|kzt|тенге)\b",
            r"(?i)(?:telekanallarni\s+tomosha\s+qiling|qr[\s\-]*kodni\s+skaner|ilovasida\s+televizorda)",
            r"(?i)\bcinerama\.uz(?:/tv)?\b",
            r"(?i)\bmcr\s+shabolovka\b",
            r"(?i)(?:подписк\w+|плейлист\w*|токен\w*|ссылк\w*|тариф\w*)\s+(?:ваш\w+\s+)?(?:истек|устарел|заблокирован|закончил|неактив)",
            r"(?i)(?:оплатите|продлите|оформите|активируйте)\s+(?:подписк|доступ|тариф|просмотр)",
            r"(?i)(?:необходимо|нужно)\s+оплатить\s+(?:просмотр|подписк|доступ|тариф)",
            r"(?i)(?:\b\d+\s*час\w*\s+на\s+оплат|цена\s+подписки\s+изменит|подключал\s+просмотр)",
            r"(?i)(?:переезжаем\s+на\s+новый\s+сервер|скоро\s+вернемся|cityeden\.info|сити\s*эдем\s*групп)",
            r"(?i)(?:лайм\s*hd\s*t[vy]|limehd\.tv|play[\s.]+[lj]imehd|необходимо\s+обновить\s+приложени|need\s+to\s+update\s+the\s+application)",
            r"(?i)(?:инструкци[яи]\s+по\s+установк|скачать\s+на\s+android|установите\s+его\s+из\s+google\s+play)",
            r"(?i)(?:обновите|скачайте\s+новый)\s+плейлист",
            r"(?i)(?:технически[ех]|профилактически[ех])\s+работ",
            r"(?i)\bнет\s+сигнала\b",
            r"(?i)ошибка\s+(?:воспроизведен|подключен|доступа|авторизац|потока|40[134]|50\d)",
            r"(?i)превышен\s+лимит\s+(?:подключен|устройств|запрос)",
            r"(?i)заблокирован\w*\s+по\s+требовани",
            r"(?i)доступ\s+к\s+(?:каналу|трансляции|вещанию)\s+(?:ограничен|закрыт|заблокирован|прекращен)",
            r"(?i)wink\.ru/support",
            r"(?i)(?:channel|stream|broadcast|video|content|program)\s+is\s+(?:temporarily\s+|currently\s+)?(?:not\s+available|unavailable|offline|blocked|suspended)",
            r"(?i)not\s+available\s+in\s+(?:your\s+(?:region|country|area)|this\s+player)",
            r"(?i)(?:please\s+)?use\s+the\s+official\s+app",
            r"(?i)(?:subscription|playlist|token|session|account)\s+(?:has\s+)?expired",
            r"(?i)\b(?:access\s+denied|geo[\s-]?blocked|no\s+signal|stream\s+offline|broadcast\s+ended)\b",
        ];
        pats.into_iter().map(|p| Regex::new(p).unwrap()).collect()
    })
}

fn soft_slate_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\b(?:недоступен|недоступна|недоступно|приостановлено|заблокирован|заблокировано|профилактика|unavailable|offline|geoblocked)\b",
        )
        .unwrap()
    })
}

fn match_ocr_slate(text: &str, is_static_or_flat: bool) -> Option<String> {
    if text.is_empty() {
        return None;
    }
    for rx in hard_slate_patterns() {
        if let Some(m) = rx.find(text) {
            return Some(m.as_str().trim().chars().take(70).collect());
        }
    }
    if is_static_or_flat {
        if let Some(m) = soft_slate_re().find(text) {
            return Some(m.as_str().trim().chars().take(70).collect());
        }
    }
    None
}

// ---------------------------------------------------------------------------
// Декодирование выборки кадров через FFmpeg (PPM P6 pipe + NVDEC cuda)
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct RgbFrame {
    width: usize,
    height: usize,
    data: Vec<u8>,
}

#[derive(Clone)]
struct GrayImg {
    width: usize,
    height: usize,
    data: Vec<u8>,
}

#[derive(Default)]
struct FfmpegMeta {
    codec: String,
    width: u32,
    height: u32,
    fps: f32,
    has_audio: bool,
}

fn has_nvidia_gpu() -> bool {
    static HAS: OnceLock<bool> = OnceLock::new();
    *HAS.get_or_init(|| Path::new("/dev/nvidia0").exists())
}

fn video_info_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"Stream #\d+:\d+.*?Video:\s*([a-zA-Z0-9_]+).*?,\s*(\d{2,5})x(\d{2,5})(?:.*?,?\s*(\d+(?:\.\d+)?)\s*(?:fps|tbr))?",
        )
        .unwrap()
    })
}

fn audio_info_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"Stream #\d+:\d+.*?Audio:\s*([a-zA-Z0-9_]+)").unwrap())
}

fn parse_ffmpeg_meta(stderr: &str) -> FfmpegMeta {
    let mut meta = FfmpegMeta {
        has_audio: audio_info_re().is_match(stderr),
        ..Default::default()
    };
    let mut best_px: u64 = 0;
    for cap in video_info_re().captures_iter(stderr) {
        let codec = &cap[1];
        if codec == "ppm" || codec == "png" {
            continue;
        }
        let w: u32 = cap[2].parse().unwrap_or(0);
        let h: u32 = cap[3].parse().unwrap_or(0);
        let fps: f32 = cap
            .get(4)
            .and_then(|m| m.as_str().parse().ok())
            .unwrap_or(0.0);
        let px = (w as u64) * (h as u64);
        if px > best_px {
            best_px = px;
            meta.codec = codec.to_string();
            meta.width = w;
            meta.height = h;
            meta.fps = fps;
        }
    }
    meta
}

fn summarize_ffmpeg_error(stderr: &str, rc: Option<i32>) -> String {
    if stderr.contains("Unable to open key file") {
        return "DRM/AES ключ недоступен".to_string();
    }
    let http_re = Regex::new(r"(?i)(?:Server returned|HTTP error)\s+(\d{3}[^\r\n]*)").unwrap();
    if let Some(c) = http_re.captures(stderr) {
        return format!("HTTP {}", c[1].trim().chars().take(60).collect::<String>());
    }
    if stderr.contains("Invalid data found when processing input") {
        return "невалидный формат потока".to_string();
    }
    if stderr.contains("Connection refused") {
        return "connection refused".to_string();
    }
    if stderr.contains("timed out") {
        return "timeout".to_string();
    }
    match rc {
        Some(0) | None => "нет видеокадров".to_string(),
        Some(code) => format!("ffmpeg rc={code}"),
    }
}

/// Разбирает поток конкатенированных бинарных кадров PPM (`P6\n<W> <H>\n255\n<RGB24>`).
fn parse_ppms(buf: &[u8]) -> Vec<RgbFrame> {
    let mut frames = Vec::new();
    let mut pos = 0usize;
    let n = buf.len();

    let next_token = |b: &[u8], p: &mut usize| -> Option<usize> {
        while *p < b.len() {
            if b[*p] == b'#' {
                while *p < b.len() && b[*p] != b'\n' {
                    *p += 1;
                }
            } else if b[*p].is_ascii_whitespace() {
                *p += 1;
            } else {
                break;
            }
        }
        let start = *p;
        while *p < b.len() && b[*p].is_ascii_digit() {
            *p += 1;
        }
        if *p == start {
            return None;
        }
        std::str::from_utf8(&b[start..*p]).ok()?.parse::<usize>().ok()
    };

    while pos + 12 < n {
        // Ищем маркер P6
        let Some(rel) = buf[pos..].windows(2).position(|w| w == b"P6") else {
            break;
        };
        pos += rel + 2;
        if pos >= n || !buf[pos].is_ascii_whitespace() {
            continue;
        }
        let Some(w) = next_token(buf, &mut pos) else {
            break;
        };
        let Some(h) = next_token(buf, &mut pos) else {
            break;
        };
        let Some(maxval) = next_token(buf, &mut pos) else {
            break;
        };
        if maxval != 255 || w == 0 || h == 0 || w > 4096 || h > 4096 || pos >= n {
            continue;
        }
        // Ровно один байт пробела/перевода строки перед бинарным блоком RGB24
        if !buf[pos].is_ascii_whitespace() {
            continue;
        }
        pos += 1;
        let need = w * h * 3;
        if pos + need > n {
            break;
        }
        frames.push(RgbFrame {
            width: w,
            height: h,
            data: buf[pos..pos + need].to_vec(),
        });
        pos += need;
    }
    frames
}

async fn run_ffmpeg_once(
    url: &str,
    headers: &BTreeMap<String, String>,
    default_ua: &str,
    sample_seconds: f64,
    num_frames: usize,
    hard_timeout: f64,
    use_cuda: bool,
) -> (Vec<RgbFrame>, FfmpegMeta, String, String) {
    let ua = headers
        .get("User-Agent")
        .filter(|s| !s.is_empty())
        .map(|s| s.as_str())
        .unwrap_or(default_ua);
    let rw_us = ((hard_timeout.min(7.5)) * 1_000_000.0) as u64;
    let fps_expr = format!(
        "{:.3}",
        (num_frames.saturating_sub(1).max(1) as f64) / (sample_seconds - 0.6).max(1.0)
    );

    let mut cmd = Command::new("ffmpeg");
    cmd.kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .arg("-hide_banner")
        .arg("-nostdin")
        .arg("-loglevel")
        .arg("info")
        .arg("-threads")
        .arg("1");
    if use_cuda {
        cmd.arg("-hwaccel").arg("cuda");
    }
    cmd.arg("-rw_timeout")
        .arg(rw_us.to_string())
        .arg("-analyzeduration")
        .arg("2500000")
        .arg("-probesize")
        .arg("2500000")
        .arg("-protocol_whitelist")
        .arg("file,http,https,tcp,tls,crypto,data")
        .arg("-user_agent")
        .arg(ua);

    if let Some(rf) = headers.get("Referer").filter(|s| !s.is_empty()) {
        cmd.arg("-referer").arg(rf);
    }
    if let Some(or) = headers.get("Origin").filter(|s| !s.is_empty()) {
        cmd.arg("-headers").arg(format!("Origin: {or}\r\n"));
    }

    cmd.arg("-i")
        .arg(url)
        .arg("-t")
        .arg(format!("{sample_seconds:.1}"))
        .arg("-vf")
        .arg(format!("fps={fps_expr},scale='min(860,iw)':-2"))
        .arg("-frames:v")
        .arg(num_frames.to_string())
        .arg("-an")
        .arg("-sn")
        .arg("-f")
        .arg("image2pipe")
        .arg("-c:v")
        .arg("ppm")
        .arg("pipe:1");

    let Ok(mut child) = cmd.spawn() else {
        return (
            Vec::new(),
            FfmpegMeta::default(),
            "не удалось запустить ffmpeg".to_string(),
            String::new(),
        );
    };

    let mut stdout = child.stdout.take().unwrap();
    let mut stderr = child.stderr.take().unwrap();

    let read_fut = async {
        let mut out_buf = Vec::with_capacity(860 * 484 * 3 * 3);
        let mut err_buf = Vec::with_capacity(8192);
        let (_, _) = tokio::join!(
            stdout.read_to_end(&mut out_buf),
            stderr.read_to_end(&mut err_buf)
        );
        let status = child.wait().await.ok().and_then(|s| s.code());
        (out_buf, err_buf, status)
    };

    match tokio::time::timeout(Duration::from_secs_f64(hard_timeout), read_fut).await {
        Ok((out_buf, err_buf, rc)) => {
            let err_str = String::from_utf8_lossy(&err_buf).into_owned();
            // Защита от зашифрованных CENC/Widevine DASH-потоков, где H.264 заголовки открыты,
            // а зашифрованные AES-CTR макроблоки декодируются в цветной шум с потоком ошибок MB/AAC
            let mb_errs = err_str.matches("error while decoding MB").count();
            let intra_errs = err_str.matches("top block unavailable").count();
            let pkt_errs = err_str
                .matches("Error submitting packet to decoder: Invalid data found")
                .count();
            if (mb_errs >= 6 && intra_errs >= 4) || pkt_errs >= 8 {
                let meta = parse_ffmpeg_meta(&err_str);
                return (
                    Vec::new(),
                    meta,
                    "поток зашифрован DRM/CENC без ключа".to_string(),
                    err_str,
                );
            }
            let frames = parse_ppms(&out_buf);
            let meta = parse_ffmpeg_meta(&err_str);
            let hint = summarize_ffmpeg_error(&err_str, rc);
            (frames, meta, hint, err_str)
        }
        Err(_) => (
            Vec::new(),
            FfmpegMeta::default(),
            "timeout".to_string(),
            String::new(),
        ),
    }
}

async fn decode_sample(
    url: &str,
    headers: &BTreeMap<String, String>,
    default_ua: &str,
    sample_seconds: f64,
    hard_timeout: f64,
) -> (Vec<RgbFrame>, FfmpegMeta, String) {
    let try_cuda = has_nvidia_gpu();
    let (frames, meta, hint, raw_err) = run_ffmpeg_once(
        url,
        headers,
        default_ua,
        sample_seconds,
        3,
        hard_timeout,
        try_cuda,
    )
    .await;

    if try_cuda && frames.is_empty() && meta.width > 0 {
        let err_lc = raw_err.to_ascii_lowercase();
        if err_lc.contains("cuda")
            || err_lc.contains("cuvid")
            || err_lc.contains("nvdec")
            || err_lc.contains("hwaccel")
            || err_lc.contains("hardware is lacking")
            || err_lc.contains("impossible to convert")
        {
            let (f2, m2, h2, _) = run_ffmpeg_once(
                url,
                headers,
                default_ua,
                sample_seconds,
                3,
                hard_timeout,
                false,
            )
            .await;
            return (f2, m2, h2);
        }
    }
    (frames, meta, hint)
}

// ---------------------------------------------------------------------------
// Нативный компьютерно-зрительный модуль (CV без OpenCV)
// ---------------------------------------------------------------------------

impl RgbFrame {
    fn crop_border(&self, frac: f32) -> RgbFrame {
        if self.height <= 40 || self.width <= 40 {
            return self.clone();
        }
        let dy = ((self.height as f32) * frac) as usize;
        let dx = ((self.width as f32) * frac) as usize;
        let nh = self.height.saturating_sub(2 * dy).max(1);
        let nw = self.width.saturating_sub(2 * dx).max(1);
        let mut out = Vec::with_capacity(nw * nh * 3);
        for y in dy..(dy + nh) {
            let row_start = (y * self.width + dx) * 3;
            out.extend_from_slice(&self.data[row_start..row_start + nw * 3]);
        }
        RgbFrame {
            width: nw,
            height: nh,
            data: out,
        }
    }

    fn crop_rect(&self, y0: usize, y1: usize, x0: usize, x1: usize) -> RgbFrame {
        let y0 = y0.min(self.height.saturating_sub(1));
        let y1 = y1.min(self.height).max(y0 + 1);
        let x0 = x0.min(self.width.saturating_sub(1));
        let x1 = x1.min(self.width).max(x0 + 1);
        let nw = x1 - x0;
        let nh = y1 - y0;
        let mut out = Vec::with_capacity(nw * nh * 3);
        for y in y0..y1 {
            let start = (y * self.width + x0) * 3;
            out.extend_from_slice(&self.data[start..start + nw * 3]);
        }
        RgbFrame {
            width: nw,
            height: nh,
            data: out,
        }
    }

    fn to_gray(&self) -> GrayImg {
        let mut g = Vec::with_capacity(self.width * self.height);
        for px in self.data.chunks_exact(3) {
            let y = ((77u32 * px[0] as u32 + 150u32 * px[1] as u32 + 29u32 * px[2] as u32) >> 8) as u8;
            g.push(y);
        }
        GrayImg {
            width: self.width,
            height: self.height,
            data: g,
        }
    }

    fn resize_box(&self, dst_w: usize, dst_h: usize) -> RgbFrame {
        let mut out = vec![0u8; dst_w * dst_h * 3];
        for dy in 0..dst_h {
            let sy0 = dy * self.height / dst_h;
            let sy1 = ((dy + 1) * self.height / dst_h).max(sy0 + 1).min(self.height);
            for dx in 0..dst_w {
                let sx0 = dx * self.width / dst_w;
                let sx1 = ((dx + 1) * self.width / dst_w).max(sx0 + 1).min(self.width);
                let mut sr = 0u32;
                let mut sg = 0u32;
                let mut sb = 0u32;
                let mut cnt = 0u32;
                for sy in sy0..sy1 {
                    for sx in sx0..sx1 {
                        let idx = (sy * self.width + sx) * 3;
                        sr += self.data[idx] as u32;
                        sg += self.data[idx + 1] as u32;
                        sb += self.data[idx + 2] as u32;
                        cnt += 1;
                    }
                }
                let oidx = (dy * dst_w + dx) * 3;
                out[oidx] = (sr / cnt) as u8;
                out[oidx + 1] = (sg / cnt) as u8;
                out[oidx + 2] = (sb / cnt) as u8;
            }
        }
        RgbFrame {
            width: dst_w,
            height: dst_h,
            data: out,
        }
    }

    fn blur3x3(&self) -> RgbFrame {
        if self.width < 3 || self.height < 3 {
            return self.clone();
        }
        let mut out = self.data.clone();
        let w = self.width;
        for y in 1..(self.height - 1) {
            for x in 1..(w - 1) {
                for c in 0..3 {
                    let sum = self.data[((y - 1) * w + (x - 1)) * 3 + c] as u32
                        + 2 * self.data[((y - 1) * w + x) * 3 + c] as u32
                        + self.data[((y - 1) * w + (x + 1)) * 3 + c] as u32
                        + 2 * self.data[(y * w + (x - 1)) * 3 + c] as u32
                        + 4 * self.data[(y * w + x) * 3 + c] as u32
                        + 2 * self.data[(y * w + (x + 1)) * 3 + c] as u32
                        + self.data[((y + 1) * w + (x - 1)) * 3 + c] as u32
                        + 2 * self.data[((y + 1) * w + x) * 3 + c] as u32
                        + self.data[((y + 1) * w + (x + 1)) * 3 + c] as u32;
                    out[(y * w + x) * 3 + c] = (sum >> 4) as u8;
                }
            }
        }
        RgbFrame {
            width: self.width,
            height: self.height,
            data: out,
        }
    }
}

impl GrayImg {
    fn resize_bilinear(&self, dst_w: usize, dst_h: usize) -> GrayImg {
        let mut out = vec![0u8; dst_w * dst_h];
        let x_ratio = (self.width.saturating_sub(1) as f32) / (dst_w.saturating_sub(1).max(1) as f32);
        let y_ratio = (self.height.saturating_sub(1) as f32) / (dst_h.saturating_sub(1).max(1) as f32);

        for y in 0..dst_h {
            let fy = y as f32 * y_ratio;
            let y0 = (fy as usize).min(self.height - 1);
            let y1 = (y0 + 1).min(self.height - 1);
            let wy = fy - y0 as f32;

            for x in 0..dst_w {
                let fx = x as f32 * x_ratio;
                let x0 = (fx as usize).min(self.width - 1);
                let x1 = (x0 + 1).min(self.width - 1);
                let wx = fx - x0 as f32;

                let p00 = self.data[y0 * self.width + x0] as f32;
                let p01 = self.data[y0 * self.width + x1] as f32;
                let p10 = self.data[y1 * self.width + x0] as f32;
                let p11 = self.data[y1 * self.width + x1] as f32;

                let top = p00 + wx * (p01 - p00);
                let bot = p10 + wx * (p11 - p10);
                let val = top + wy * (bot - top);
                out[y * dst_w + x] = val.round().clamp(0.0, 255.0) as u8;
            }
        }
        GrayImg {
            width: dst_w,
            height: dst_h,
            data: out,
        }
    }

    fn resize_box(&self, dst_w: usize, dst_h: usize) -> GrayImg {
        let mut out = vec![0u8; dst_w * dst_h];
        for dy in 0..dst_h {
            let sy0 = dy * self.height / dst_h;
            let sy1 = ((dy + 1) * self.height / dst_h).max(sy0 + 1).min(self.height);
            for dx in 0..dst_w {
                let sx0 = dx * self.width / dst_w;
                let sx1 = ((dx + 1) * self.width / dst_w).max(sx0 + 1).min(self.width);
                let mut sum = 0u32;
                let mut cnt = 0u32;
                for sy in sy0..sy1 {
                    for sx in sx0..sx1 {
                        sum += self.data[sy * self.width + sx] as u32;
                        cnt += 1;
                    }
                }
                out[dy * dst_w + dx] = (sum / cnt) as u8;
            }
        }
        GrayImg {
            width: dst_w,
            height: dst_h,
            data: out,
        }
    }

    fn blur3x3(&self) -> GrayImg {
        if self.width < 3 || self.height < 3 {
            return self.clone();
        }
        let mut out = self.data.clone();
        let w = self.width;
        for y in 1..(self.height - 1) {
            for x in 1..(w - 1) {
                let sum = self.data[(y - 1) * w + (x - 1)] as u32
                    + 2 * self.data[(y - 1) * w + x] as u32
                    + self.data[(y - 1) * w + (x + 1)] as u32
                    + 2 * self.data[y * w + (x - 1)] as u32
                    + 4 * self.data[y * w + x] as u32
                    + 2 * self.data[y * w + (x + 1)] as u32
                    + self.data[(y + 1) * w + (x - 1)] as u32
                    + 2 * self.data[(y + 1) * w + x] as u32
                    + self.data[(y + 1) * w + (x + 1)] as u32;
                out[y * w + x] = (sum >> 4) as u8;
            }
        }
        GrayImg {
            width: self.width,
            height: self.height,
            data: out,
        }
    }

    fn laplacian_var(&self) -> f64 {
        if self.width < 3 || self.height < 3 {
            return 0.0;
        }
        let w = self.width;
        let mut sum = 0.0f64;
        let mut sum2 = 0.0f64;
        let mut n = 0usize;
        for y in 1..(self.height - 1) {
            for x in 1..(w - 1) {
                let lap = (self.data[(y - 1) * w + x] as i32
                    + self.data[(y + 1) * w + x] as i32
                    + self.data[y * w + (x - 1)] as i32
                    + self.data[y * w + (x + 1)] as i32
                    - 4 * self.data[y * w + x] as i32) as f64;
                sum += lap;
                sum2 += lap * lap;
                n += 1;
            }
        }
        if n == 0 {
            0.0
        } else {
            let mean = sum / (n as f64);
            (sum2 / (n as f64)) - mean * mean
        }
    }
}

fn hist_percentile(hist: &[u32; 256], total: usize, pct: f64) -> f64 {
    let target = ((total as f64) * pct / 100.0).round() as u64;
    let mut acc = 0u64;
    for (val, &cnt) in hist.iter().enumerate() {
        acc += cnt as u64;
        if acc >= target {
            return val as f64;
        }
    }
    255.0
}

fn detect_blank_or_solid(frames: &[RgbFrame]) -> Option<(&'static str, &'static str)> {
    let mut all_black = true;
    let mut all_near_black_logo = true;
    let mut all_solid = true;

    for f in frames {
        let g = f.crop_border(0.07).to_gray();
        let n = g.data.len().max(1);
        let mut hist = [0u32; 256];
        let mut sum = 0.0f64;
        let mut sum2 = 0.0f64;
        let mut dark_px = 0usize;
        for &v in &g.data {
            hist[v as usize] += 1;
            if v < 20 {
                dark_px += 1;
            }
            let vf = v as f64;
            sum += vf;
            sum2 += vf * vf;
        }
        let mean = sum / (n as f64);
        let std = ((sum2 / (n as f64)) - mean * mean).max(0.0).sqrt();
        let dyn_range = hist_percentile(&hist, n, 98.0) - hist_percentile(&hist, n, 2.0);
        let dark_frac = (dark_px as f64) / (n as f64);

        if !(mean < 11.0 && std < 5.0 && dyn_range < 24.0) {
            all_black = false;
        }
        // Чёрный экран (97%+ пикселей темнее 20), на котором висит только мелкий логотип канала или NO SIGNAL
        if !(dark_frac >= 0.97 && mean < 10.5 && std < 25.0) {
            all_near_black_logo = false;
        }
        if !(std < 3.5 && dyn_range < 14.0) {
            all_solid = false;
        }
    }
    if all_black || all_near_black_logo {
        Some(("black_screen", "чёрный экран"))
    } else if all_solid {
        Some(("solid_color", "однотонный пустой экран"))
    } else {
        None
    }
}

fn compute_dhash(gray: &GrayImg) -> u64 {
    let small = gray.resize_box(9, 8);
    let mut val = 0u64;
    for y in 0..8 {
        for x in 0..8 {
            let bit = small.data[y * 9 + x + 1] > small.data[y * 9 + x];
            val = (val << 1) | (bit as u64);
        }
    }
    val
}

fn color_complexity(frame: &RgbFrame) -> (f32, f32) {
    let small = frame.crop_border(0.05).resize_box(160, 90);
    let mut counts = [0u32; 64];
    let total = (small.width * small.height).max(1) as f64;
    for px in small.data.chunks_exact(3) {
        let bin = (((px[0] >> 6) as usize) << 4)
            | (((px[1] >> 6) as usize) << 2)
            | ((px[2] >> 6) as usize);
        counts[bin] += 1;
    }
    let mut probs: Vec<f64> = counts
        .iter()
        .filter(|&&c| c > 0)
        .map(|&c| (c as f64) / total)
        .collect();
    probs.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let top2 = if probs.len() >= 2 {
        probs[probs.len() - 1] + probs[probs.len() - 2]
    } else {
        1.0
    };
    let entropy: f64 = probs.iter().map(|&p| -p * p.log2()).sum();
    (
        ((top2 * 1000.0).round() / 1000.0) as f32,
        ((entropy * 1000.0).round() / 1000.0) as f32,
    )
}

fn detect_color_bars(frame: &RgbFrame, motion_mad: f32) -> bool {
    if motion_mad > 2.5 || frame.height < 120 || frame.width < 160 {
        return false;
    }
    // Берём среднюю горизонтальную полосу y=0.28..0.53: она гарантированно НИЖЕ угловых логотипов
    // телеканалов (0.04..0.26) и ВЫШЕ нижних секций split-таблиц SMPTE (0.55..1.00).
    let band = frame
        .crop_rect(
            (frame.height as f32 * 0.28) as usize,
            (frame.height as f32 * 0.53) as usize,
            (frame.width as f32 * 0.02) as usize,
            (frame.width as f32 * 0.98) as usize,
        )
        .blur3x3();

    let bw = band.width;
    let bh = band.height;
    if bw < 32 || bh < 14 {
        return false;
    }

    // 1. По вертикали строки внутри полос почти идентичны
    let mut v_diff_sum = 0.0f64;
    for y in 1..bh {
        for x in 0..bw {
            let i1 = (y * bw + x) * 3;
            let i0 = ((y - 1) * bw + x) * 3;
            for c in 0..3 {
                v_diff_sum += (band.data[i1 + c] as f64 - band.data[i0 + c] as f64).abs();
            }
        }
    }
    let v_diff = v_diff_sum / (((bh - 1) * bw * 3) as f64);
    if v_diff > 3.2 {
        return false;
    }

    // 2. Усредняем каждый столбец по высоте полосы и выделяем горизонтальные плато постоянного цвета
    //    (работает одинаково для 7 полос SMPTE, 8 полос EBU и 4:3 ГЦП с чёрными полями по бокам)
    let mut cols: Vec<[f64; 3]> = Vec::with_capacity(bw);
    for x in 0..bw {
        let mut s = [0.0f64; 3];
        for y in 0..bh {
            let idx = (y * bw + x) * 3;
            s[0] += band.data[idx] as f64;
            s[1] += band.data[idx + 1] as f64;
            s[2] += band.data[idx + 2] as f64;
        }
        let bhf = bh as f64;
        cols.push([s[0] / bhf, s[1] / bhf, s[2] / bhf]);
    }

    let min_run = (bw / 18).max(4); // >= ~5.5% ширины кадра на одну полосу
    let mut plateaus: Vec<([f64; 3], usize)> = Vec::new();
    let mut x = 0usize;
    while x < bw {
        let anchor = cols[x];
        let mut end = x + 1;
        let mut acc = anchor;
        while end < bw {
            let c = cols[end];
            let d = (c[0] - anchor[0]).abs() + (c[1] - anchor[1]).abs() + (c[2] - anchor[2]).abs();
            if d > 26.0 {
                break;
            }
            acc[0] += c[0];
            acc[1] += c[1];
            acc[2] += c[2];
            end += 1;
        }
        let run_len = end - x;
        if run_len >= min_run {
            let rf = run_len as f64;
            plateaus.push(([acc[0] / rf, acc[1] / rf, acc[2] / rf], run_len));
        }
        x = end;
    }

    let covered_w: usize = plateaus.iter().map(|(_, len)| *len).sum();
    if plateaus.len() >= 6 && (covered_w as f64) >= (bw as f64) * 0.72 {
        let mut distinct: Vec<[f64; 3]> = Vec::new();
        let mut sat_high = 0usize;
        for (m, _) in &plateaus {
            let mx = m[0].max(m[1]).max(m[2]);
            let mn = m[0].min(m[1]).min(m[2]);
            let sat = if mx > 12.0 { 255.0 * (mx - mn) / mx } else { 0.0 };
            if sat > 90.0 {
                sat_high += 1;
            }
            let far = distinct.iter().all(|d| {
                ((m[0] - d[0]).powi(2) + (m[1] - d[1]).powi(2) + (m[2] - d[2]).powi(2)).sqrt() > 40.0
            });
            if far {
                distinct.push(*m);
            }
        }
        if distinct.len() >= 5 && sat_high >= 4 {
            return true;
        }
    }
    false
}

// ---------------------------------------------------------------------------
// Предобработка изображения для OCR: 8x8 CLAHE + инверсия + Otsu (без OpenCV)
// ---------------------------------------------------------------------------

fn clahe_8x8(img: &GrayImg, clip_limit: f32) -> Vec<u8> {
    const TX: usize = 8;
    const TY: usize = 8;
    let w = img.width;
    let h = img.height;
    let mut luts = [[[0u8; 256]; TX]; TY];

    for ty in 0..TY {
        let y0 = ty * h / TY;
        let y1 = ((ty + 1) * h / TY).max(y0 + 1);
        for tx in 0..TX {
            let x0 = tx * w / TX;
            let x1 = ((tx + 1) * w / TX).max(x0 + 1);
            let area = (y1 - y0) * (x1 - x0);
            let mut hist = [0u32; 256];
            for y in y0..y1 {
                for x in x0..x1 {
                    hist[img.data[y * w + x] as usize] += 1;
                }
            }
            let limit = ((clip_limit * (area as f32) / 256.0).round() as u32).max(1);
            let mut excess = 0u32;
            for bin in &mut hist {
                if *bin > limit {
                    excess += *bin - limit;
                    *bin = limit;
                }
            }
            let add = excess / 256;
            let rem = (excess % 256) as usize;
            for (i, bin) in hist.iter_mut().enumerate() {
                *bin += add + u32::from(i < rem);
            }

            let mut cdf = 0u64;
            let scale = 255.0 / (area.max(1) as f64);
            for i in 0..256 {
                cdf += hist[i] as u64;
                luts[ty][tx][i] = ((cdf as f64 * scale).round().clamp(0.0, 255.0)) as u8;
            }
        }
    }

    let mut out = vec![0u8; w * h];
    let tile_w = (w as f32) / (TX as f32);
    let tile_h = (h as f32) / (TY as f32);

    for y in 0..h {
        let fy = ((y as f32 + 0.5) / tile_h) - 0.5;
        let ty0 = (fy.floor().max(0.0) as usize).min(TY - 1);
        let ty1 = (ty0 + 1).min(TY - 1);
        let wy = (fy - ty0 as f32).clamp(0.0, 1.0);

        for x in 0..w {
            let fx = ((x as f32 + 0.5) / tile_w) - 0.5;
            let tx0 = (fx.floor().max(0.0) as usize).min(TX - 1);
            let tx1 = (tx0 + 1).min(TX - 1);
            let wx = (fx - tx0 as f32).clamp(0.0, 1.0);

            let v = img.data[y * w + x] as usize;
            let p00 = luts[ty0][tx0][v] as f32;
            let p01 = luts[ty0][tx1][v] as f32;
            let p10 = luts[ty1][tx0][v] as f32;
            let p11 = luts[ty1][tx1][v] as f32;

            let top = p00 + wx * (p01 - p00);
            let bot = p10 + wx * (p11 - p10);
            out[y * w + x] = (top + wy * (bot - top)).round().clamp(0.0, 255.0) as u8;
        }
    }
    out
}

fn otsu_threshold_inplace(buf: &mut [u8]) {
    if buf.is_empty() {
        return;
    }
    let mut hist = [0u64; 256];
    for &v in buf.iter() {
        hist[v as usize] += 1;
    }
    let total = buf.len() as f64;
    let sum_all: f64 = hist
        .iter()
        .enumerate()
        .map(|(i, &c)| (i as f64) * (c as f64))
        .sum();

    let mut sum_b = 0.0f64;
    let mut w_b = 0.0f64;
    let mut max_var = -1.0f64;
    let mut thresh = 127u8;

    for (t, &c) in hist.iter().enumerate() {
        w_b += c as f64;
        if w_b == 0.0 {
            continue;
        }
        let w_f = total - w_b;
        if w_f == 0.0 {
            break;
        }
        sum_b += (t as f64) * (c as f64);
        let m_b = sum_b / w_b;
        let m_f = (sum_all - sum_b) / w_f;
        let var_between = w_b * w_f * (m_b - m_f) * (m_b - m_f);
        if var_between > max_var {
            max_var = var_between;
            thresh = t as u8;
        }
    }

    for px in buf.iter_mut() {
        *px = if *px > thresh { 255 } else { 0 };
    }
}

/// Строит сдвоенный grayscale-холст 1080px шириной:
/// верх = CLAHE(gray) для тёмного/цветного текста на сложном фоне,
/// низ  = чистый Otsu(255 - gray) БЕЗ локального CLAHE (чтобы не раздувать шум сжатия на чёрных
///        заставках `iptv2022` и тёмных промо-банерах `cinerama.uz`).
fn build_ocr_canvas(frame: &RgbFrame) -> (Vec<u8>, usize, usize) {
    let raw_gray = frame.to_gray();
    let target_w = 1080usize;
    let target_h = ((raw_gray.height * target_w) / raw_gray.width.max(1)).max(80);
    let gray = raw_gray.resize_bilinear(target_w, target_h);

    let direct = clahe_8x8(&gray, 2.2);
    let mut inv_bin: Vec<u8> = gray.data.iter().map(|&v| 255u8.wrapping_sub(v)).collect();
    otsu_threshold_inplace(&mut inv_bin);

    let sep_h = 24usize;
    let full_h = target_h * 2 + sep_h;
    let mut stacked = Vec::with_capacity(target_w * full_h);
    stacked.extend_from_slice(&direct);
    stacked.resize(stacked.len() + target_w * sep_h, 255u8);
    stacked.extend_from_slice(&inv_bin);
    (stacked, target_w, full_h)
}

// ---------------------------------------------------------------------------
// Полная проверка одного потока и пакетного пула
// ---------------------------------------------------------------------------

pub async fn validate_stream(
    url: &str,
    headers: &BTreeMap<String, String>,
    default_ua: &str,
    prev_entry: Option<&CVResult>,
    sample_seconds: f64,
    hard_timeout: f64,
    always_ocr: bool,
    ocr_pool: Arc<OcrPool>,
) -> CVResult {
    let t0 = Instant::now();
    let checked_at = now_f64();
    let (frames, meta, err_hint) = decode_sample(
        url,
        headers,
        default_ua,
        sample_seconds,
        hard_timeout,
    )
    .await;

    let prev_clone = prev_entry.cloned();
    tokio::task::spawn_blocking(move || {
        let mut w = meta.width;
        let mut h = meta.height;
        let fps = meta.fps;
        let codec = meta.codec;
        let has_audio = meta.has_audio;

        if frames.is_empty() {
            let elapsed_ms = t0.elapsed().as_millis() as u64;
            if has_audio && w == 0 {
                return CVResult {
                    ok: false,
                    kind: "audio_only".to_string(),
                    reason: "только аудио без видео".to_string(),
                    has_audio: true,
                    checked_at,
                    elapsed_ms,
                    ..Default::default()
                };
            }
            return CVResult {
                ok: false,
                kind: "decode_error".to_string(),
                reason: format!("не декодируется ({err_hint})"),
                checked_at,
                elapsed_ms,
                ..Default::default()
            };
        }

        if w == 0 || h == 0 {
            w = frames[0].width as u32;
            h = frames[0].height as u32;
        }
        let frames_decoded = frames.len() as u32;

        if h < 144 || w < 180 {
            return CVResult {
                ok: false,
                kind: "low_res".to_string(),
                reason: format!("низкое разрешение {w}x{h}"),
                width: w,
                height: h,
                codec,
                frames_decoded,
                checked_at,
                elapsed_ms: t0.elapsed().as_millis() as u64,
                ..Default::default()
            };
        }

        // 0. Поток без звуковой дорожки (немой эфир / битый мультиплекс)
        if !has_audio {
            return CVResult {
                ok: false,
                kind: "no_audio".to_string(),
                reason: "нет звуковой дорожки".to_string(),
                width: w,
                height: h,
                fps,
                codec,
                has_audio: false,
                frames_decoded,
                checked_at,
                elapsed_ms: t0.elapsed().as_millis() as u64,
                ..Default::default()
            };
        }

        // 1. Чёрный или однотонный пустой экран
        if let Some((kind, reason)) = detect_blank_or_solid(&frames) {
            return CVResult {
                ok: false,
                kind: kind.to_string(),
                reason: reason.to_string(),
                width: w,
                height: h,
                fps,
                codec,
                has_audio,
                frames_decoded,
                checked_at,
                elapsed_ms: t0.elapsed().as_millis() as u64,
                ..Default::default()
            };
        }

        // 2. Межкадровое движение, dHash и цветовая сложность
        let grays_small: Vec<GrayImg> = frames
            .iter()
            .map(|f| f.crop_border(0.05).to_gray().resize_box(320, 180).blur3x3())
            .collect();
        let dhashes: Vec<u64> = grays_small.iter().map(compute_dhash).collect();

        let mut motion_mad = 0.0f32;
        let mut dhash_dist = 0u32;
        for i in 0..grays_small.len() {
            for j in (i + 1)..grays_small.len() {
                let a = &grays_small[i].data;
                let b = &grays_small[j].data;
                let diff_sum: u64 = a
                    .iter()
                    .zip(b.iter())
                    .map(|(&x, &y)| (x as i32 - y as i32).unsigned_abs() as u64)
                    .sum();
                let mad = (diff_sum as f32) / (a.len().max(1) as f32);
                if mad > motion_mad {
                    motion_mad = mad;
                }
                let dist = (dhashes[i] ^ dhashes[j]).count_ones();
                if dist > dhash_dist {
                    dhash_dist = dist;
                }
            }
        }
        motion_mad = (motion_mad * 1000.0).round() / 1000.0;
        let dhash_hex = format!("{:016x}", dhashes[0]);
        let (top2_bg, entropy) = color_complexity(frames.last().unwrap());

        // 3. Настроечная таблица ГЦП (SMPTE / EBU)
        if detect_color_bars(frames.last().unwrap(), motion_mad) {
            return CVResult {
                ok: false,
                kind: "color_bars".to_string(),
                reason: "настроечная таблица (цветные полосы)".to_string(),
                width: w,
                height: h,
                fps,
                codec,
                has_audio,
                frames_decoded,
                motion_mad,
                dhash: dhash_hex,
                dhash_dist,
                top2_bg,
                entropy,
                checked_at,
                elapsed_ms: t0.elapsed().as_millis() as u64,
                ..Default::default()
            };
        }

        // 4. Умный гейтинг OCR + двухпроходный Tesseract FFI по самому резкому кадру
        //    (порог движения расширен до 18.0, чтобы ловить анимированные заглушки с часами/космосом/инструкциями)
        let is_static_or_flat =
            (frames.len() >= 2 && motion_mad < 1.2) || top2_bg > 0.72 || entropy < 1.9;
        let need_ocr = always_ocr
            || is_static_or_flat
            || frames.len() < 2
            || motion_mad < 18.0
            || top2_bg > 0.48
            || entropy < 3.4;

        let mut ocr_text = String::new();
        if need_ocr {
            let sharpest = frames
                .iter()
                .max_by(|a, b| {
                    a.to_gray()
                        .laplacian_var()
                        .partial_cmp(&b.to_gray().laplacian_var())
                        .unwrap_or(std::cmp::Ordering::Equal)
                })
                .unwrap();
            let (canvas, cw, ch) = build_ocr_canvas(sharpest);
            ocr_text = ocr_pool.run_ocr(&canvas, cw, ch);
            if let Some(hit) = match_ocr_slate(&ocr_text, is_static_or_flat) {
                return CVResult {
                    ok: false,
                    kind: "ocr_slate".to_string(),
                    reason: format!("заглушка: «{hit}»"),
                    width: w,
                    height: h,
                    fps,
                    codec,
                    has_audio,
                    frames_decoded,
                    motion_mad,
                    dhash: dhash_hex,
                    dhash_dist,
                    top2_bg,
                    entropy,
                    ocr_text: ocr_text.chars().take(240).collect(),
                    checked_at,
                    elapsed_ms: t0.elapsed().as_millis() as u64,
                };
            }
        }

        // 5. Статичная заставка-заглушка без движения (включая зависшие 1-кадровые потоки с однотонным фоном)
        if ((frames.len() >= 2 && motion_mad < 0.65 && dhash_dist <= 1)
            || (frames.len() == 1 && top2_bg > 0.94))
            && top2_bg > 0.88
            && entropy < 1.35
        {
            return CVResult {
                ok: false,
                kind: "static_slate".to_string(),
                reason: format!(
                    "статичная заставка (движение=0, фон={}%)",
                    (top2_bg * 100.0) as i32
                ),
                width: w,
                height: h,
                fps,
                codec,
                has_audio,
                frames_decoded,
                motion_mad,
                dhash: dhash_hex,
                dhash_dist,
                top2_bg,
                entropy,
                ocr_text: ocr_text.chars().take(240).collect(),
                checked_at,
                elapsed_ms: t0.elapsed().as_millis() as u64,
            };
        }

        // 6. Кросс-прогонный детектор зависшего энкодера (интервал > 10 мин, тот же dHash и motion < 0.6)
        if let Some(prev) = prev_clone {
            if !prev.dhash.is_empty() && (checked_at - prev.checked_at) > 600.0 {
                if let Ok(prev_dh) = u64::from_str_radix(&prev.dhash, 16) {
                    if (prev_dh ^ dhashes[0]).count_ones() <= 1 && frames.len() >= 2 && motion_mad < 0.6 {
                        return CVResult {
                            ok: false,
                            kind: "frozen".to_string(),
                            reason: "зависший поток (кадр не изменился с прошлой проверки)".to_string(),
                            width: w,
                            height: h,
                            fps,
                            codec,
                            has_audio,
                            frames_decoded,
                            motion_mad,
                            dhash: dhash_hex,
                            dhash_dist,
                            top2_bg,
                            entropy,
                            ocr_text: ocr_text.chars().take(240).collect(),
                            checked_at,
                            elapsed_ms: t0.elapsed().as_millis() as u64,
                        };
                    }
                }
            }
        }

        CVResult {
            ok: true,
            kind: "ok".to_string(),
            reason: "ok".to_string(),
            width: w,
            height: h,
            fps,
            codec,
            has_audio,
            frames_decoded,
            motion_mad,
            dhash: dhash_hex,
            dhash_dist,
            top2_bg,
            entropy,
            ocr_text: ocr_text.chars().take(240).collect(),
            checked_at,
            elapsed_ms: t0.elapsed().as_millis() as u64,
        }
    })
    .await
    .unwrap_or_default()
}

pub fn cv_cache_key(url: &str, headers: &BTreeMap<String, String>) -> String {
    let ua = headers.get("User-Agent").map(|s| s.as_str()).unwrap_or("");
    let rf = headers.get("Referer").map(|s| s.as_str()).unwrap_or("");
    if ua.is_empty() && rf.is_empty() {
        url.to_string()
    } else {
        format!("{url}##{}", short_hash(&format!("{ua}|{rf}"), 8))
    }
}

pub async fn validate_pool(
    items: Vec<(String, BTreeMap<String, String>, bool)>,
    cfg: &SourcesConfig,
    env: &EnvConfig,
    force_all: bool,
) -> HashMap<String, CVResult> {
    if !cfg.cv_check.enabled && !force_all {
        return HashMap::new();
    }

    let workers = cfg.cv_check.workers.max(1);
    let ok_ttl = cfg.cv_check.ok_ttl_hours * 3600.0;
    let bad_ttl = cfg.cv_check.bad_ttl_hours * 3600.0;
    let batch_limit = cfg.cv_check.hourly_batch;
    let sample_s = cfg.cv_check.sample_seconds;
    let hard_timeout = cfg.cv_check.timeout;
    let always_ocr = cfg.cv_check.always_ocr;

    let cache_path = env.state_dir.join("cv_health.json");
    let cache: HashMap<String, CVResult> = read_json_or(&cache_path, HashMap::new());
    let now = now_f64();

    let mut urgent: Vec<(String, BTreeMap<String, String>, String)> = Vec::new();
    let mut due: Vec<(f64, String, BTreeMap<String, String>, String)> = Vec::new();
    let mut results: HashMap<String, CVResult> = HashMap::new();
    let mut seen_urls = HashSet::new();

    for (url, headers, is_prio) in items {
        if !seen_urls.insert(url.clone()) {
            continue;
        }
        let ck = cv_cache_key(&url, &headers);
        let prev = cache.get(&ck).or_else(|| cache.get(&url));
        if force_all || prev.is_none() {
            urgent.push((url, headers, ck));
            continue;
        }
        let p = prev.unwrap();
        let age = now - p.checked_at;
        let prio_ok_ttl = ok_ttl.min(7200.0);
        if is_prio && age >= if p.ok { prio_ok_ttl } else { bad_ttl } {
            urgent.push((url, headers, ck));
            continue;
        }
        let ttl = if p.ok { ok_ttl } else { bad_ttl };
        if age >= ttl {
            due.push((p.checked_at, url, headers, ck));
        } else {
            results.insert(url, p.clone());
        }
    }

    due.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
    let first_sweep = cache.len() < (seen_urls.len() / 4).max(50);
    let take_count = if force_all || first_sweep {
        due.len()
    } else {
        batch_limit.saturating_sub(urgent.len()).min(due.len())
    };

    for (_, url, _, ck) in &due[take_count..] {
        if let Some(p) = cache.get(ck).or_else(|| cache.get(url)) {
            results.insert(url.clone(), p.clone());
        }
    }

    let mut todo = urgent;
    let urgent_len = todo.len();
    for (_, u, h, ck) in due.into_iter().take(take_count) {
        todo.push((u, h, ck));
    }

    if todo.is_empty() {
        info!("CV-валидация: все {} потоков актуальны в кэше", results.len());
        return results;
    }

    info!(
        "CV+OCR валидация: к проверке {} потоков (новых/приоритетных {}, плановых {}, из кэша {}, воркеров {}, GPU={})",
        todo.len(),
        urgent_len,
        take_count,
        results.len(),
        workers,
        has_nvidia_gpu()
    );

    let t0 = Instant::now();
    // Пул из 3 постоянных движков libtesseract в RAM только на время прогона
    let ocr_pool = OcrPool::new(3.min(workers));
    let sem = Arc::new(tokio::sync::Semaphore::new(workers));
    let total = todo.len();
    let done_cnt = Arc::new(AtomicUsize::new(0));
    let ok_cnt = Arc::new(AtomicUsize::new(0));
    let cache_arc = Arc::new(cache);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();

    let mut acct_locks: HashMap<String, Arc<tokio::sync::Mutex<()>>> = HashMap::new();
    for (url, _, _) in &todo {
        if let Some(ak) = crate::hls_checker::xtream_account_key(url) {
            acct_locks
                .entry(ak)
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())));
        }
    }

    for (url, headers, ck) in todo {
        let sem_c = sem.clone();
        let pool_c = ocr_pool.clone();
        let cache_c = cache_arc.clone();
        let default_ua = env.default_ua.clone();
        let done_c = done_cnt.clone();
        let ok_c = ok_cnt.clone();
        let tx_c = tx.clone();
        let acct_mtx = crate::hls_checker::xtream_account_key(&url)
            .and_then(|ak| acct_locks.get(&ak).cloned());

        tokio::spawn(async move {
            let _acct_guard = match acct_mtx {
                Some(ref m) => Some(m.lock().await),
                None => None,
            };
            let _permit = sem_c.acquire().await;
            let prev = cache_c.get(&ck).or_else(|| cache_c.get(&url));
            let res = validate_stream(
                &url,
                &headers,
                &default_ua,
                prev,
                sample_s,
                hard_timeout,
                always_ocr,
                pool_c,
            )
            .await;
            drop(_permit);
            drop(_acct_guard);
            if res.ok {
                ok_c.fetch_add(1, Ordering::Relaxed);
            }
            let n = done_c.fetch_add(1, Ordering::Relaxed) + 1;
            if n % 100 == 0 || n == total {
                let ok_now = ok_c.load(Ordering::Relaxed);
                info!(
                    "  CV+OCR: {}/{} (живых {}, отбраковано {}), {:.1} с",
                    n,
                    total,
                    ok_now,
                    n.saturating_sub(ok_now),
                    t0.elapsed().as_secs_f64()
                );
            }
            let _ = tx_c.send((url, ck, res));
        });
    }
    drop(tx);

    let mut new_cache: HashMap<String, CVResult> = (*cache_arc).clone();
    drop(cache_arc);
    let mut reasons: BTreeMap<String, usize> = BTreeMap::new();
    let mut rejected_examples = Vec::new();
    let mut checked_now = 0usize;
    let mut passed_now = 0usize;

    while let Some((url, ck, res)) = rx.recv().await {
        checked_now += 1;
        if res.ok {
            passed_now += 1;
        } else {
            *reasons.entry(res.kind.clone()).or_insert(0) += 1;
            if rejected_examples.len() < 100 {
                rejected_examples.push(json!({
                    "url": url,
                    "kind": res.kind,
                    "reason": res.reason,
                    "ocr": res.ocr_text.chars().take(120).collect::<String>(),
                }));
            }
        }
        new_cache.insert(ck, res.clone());
        results.insert(url, res);
        if checked_now % 150 == 0 {
            let _ = write_json(&cache_path, &new_cache);
        }
    }

    // Освобождаем движки libtesseract сразу после завершения батча и возвращаем страницы в ОС
    drop(ocr_pool);
    let cutoff = now - 7.0 * 86400.0;
    new_cache.retain(|_, v| v.checked_at >= cutoff);
    let _ = write_json(&cache_path, &new_cache);
    let _ = write_json(
        &env.out_dir.join("cv_report.json"),
        &json!({
            "updated_at": iso_now(),
            "checked_now": checked_now,
            "passed_now": passed_now,
            "rejected_now": checked_now.saturating_sub(passed_now),
            "rejected_by_kind": reasons,
            "total_cached": new_cache.len(),
            "gpu_nvdec": has_nvidia_gpu(),
            "rejected_examples": rejected_examples,
        }),
    );
    trim_heap();
    results
}

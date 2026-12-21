//! Конфигурация, структуры состояния и файловые утилиты `iptv-rs`.
//! Все JSON-структуры обратно совместимы с существующим `/data/{out,state,epg}` от Python-стека.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use chrono::Local;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize};
use sha1::{Digest, Sha1};

pub const BROWSER_UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

#[derive(Clone, Debug)]
pub struct EnvConfig {
    #[allow(dead_code)]
    pub data_dir: PathBuf,
    pub config_dir: PathBuf,
    pub sources_dir: PathBuf,
    pub state_dir: PathBuf,
    pub out_dir: PathBuf,
    pub epg_dir: PathBuf,
    pub cache_dir: PathBuf,
    pub public_base_url: String,
    pub extra_epg: Vec<String>,
    pub epg_urls: Vec<(String, String)>,
    pub epg_past_hours: i64,
    pub epg_future_days: i64,
    pub xtream_sources: Vec<String>,
    pub telegram_channels: Vec<String>,
    pub telegram_pages: usize,
    pub telegram_keep_days: u64,
    pub telegram_proxy: String,
    pub extractor_extra_urls: Vec<String>,
    pub default_ua: String,
    pub github_token: String,
    pub gh_pages_repo: String,
    pub gh_pages_branch: String,
    pub gh_pages_url: String,
    pub gh_pages_deploy_key: String,
    pub gh_pages_token: String,
    #[allow(dead_code)]
    pub first_number: u32,
    pub listen_ports: Vec<u16>,
}

impl EnvConfig {
    pub fn from_env() -> Self {
        let data_dir = PathBuf::from(env_or("DATA_DIR", "/data"));
        let config_dir = PathBuf::from(env_or("CONFIG_DIR", "/config"));
        let sources_dir = data_dir.join("sources");
        let state_dir = data_dir.join("state");
        let out_dir = data_dir.join("out");
        let epg_dir = data_dir.join("epg");
        let cache_dir = sources_dir.join("_cache");

        for d in [
            &sources_dir,
            &sources_dir.join("extract"),
            &sources_dir.join("telegram"),
            &state_dir,
            &out_dir,
            &out_dir.join("channel"),
            &out_dir.join("merged.d"),
            &epg_dir,
            &epg_dir.join("raw"),
            &cache_dir,
        ] {
            let _ = fs::create_dir_all(d);
        }

        let public_base_url = env_or("PUBLIC_BASE_URL", "http://127.0.0.1:9191")
            .trim_end_matches('/')
            .to_string();
        let extra_epg = split_csv(&env_or("PLAYLIST_EXTRA_EPG", "https://iptvx.one/EPG"));

        let raw_epg = env_or(
            "EPG_URLS",
            "iptvx=https://iptvx.one/EPG,epgpw=https://epg.pw/xmltv/epg_RU.xml.gz",
        );
        let mut epg_urls = Vec::new();
        for (idx, item) in split_csv(&raw_epg).into_iter().enumerate() {
            let head = item.split("://").next().unwrap_or("");
            if head.contains('=') {
                if let Some((k, v)) = item.split_once('=') {
                    epg_urls.push((k.trim().to_string(), v.trim().to_string()));
                }
            } else {
                epg_urls.push((format!("src{idx}"), item));
            }
        }

        let first_number = std::env::var("FIRST_NUMBER")
            .or_else(|_| std::env::var("DISPATCHARR_FIRST_NUMBER"))
            .ok()
            .and_then(|v| v.trim().parse::<u32>().ok())
            .unwrap_or(100);

        let ports_raw = env_or("LISTEN_PORTS", "9191,9192");
        let mut listen_ports: Vec<u16> = split_csv(&ports_raw)
            .into_iter()
            .filter_map(|p| p.parse::<u16>().ok())
            .collect();
        if listen_ports.is_empty() {
            listen_ports = vec![9191, 9192];
        }

        Self {
            data_dir,
            config_dir,
            sources_dir,
            state_dir,
            out_dir,
            epg_dir,
            cache_dir,
            public_base_url,
            extra_epg,
            epg_urls,
            epg_past_hours: env_parse("EPG_PAST_HOURS", 12),
            epg_future_days: env_parse("EPG_FUTURE_DAYS", 8),
            xtream_sources: split_csv(&env_or("XTREAM_SOURCES", "")),
            telegram_channels: split_csv(&env_or("TELEGRAM_CHANNELS", "iptv_list_m3u,iptv_aggregator"))
                .into_iter()
                .map(|c| c.trim_start_matches('@').to_string())
                .filter(|c| !c.is_empty())
                .collect(),
            telegram_pages: env_parse("TELEGRAM_PAGES", 3),
            telegram_keep_days: env_parse("TELEGRAM_KEEP_DAYS", 7),
            telegram_proxy: env_or("TELEGRAM_PROXY", ""),
            extractor_extra_urls: split_csv(&env_or("EXTRACTOR_EXTRA_URLS", "")),
            default_ua: env_or("DEFAULT_UA", "VLC/3.0.21 LibVLC/3.0.21"),
            github_token: env_or("GITHUB_TOKEN", ""),
            gh_pages_repo: env_or("GH_PAGES_REPO", ""),
            gh_pages_branch: env_or("GH_PAGES_BRANCH", "gh-pages"),
            gh_pages_url: env_or("GH_PAGES_URL", ""),
            gh_pages_deploy_key: env_or("GH_PAGES_DEPLOY_KEY", ""),
            gh_pages_token: env_or("GH_PAGES_TOKEN", ""),
            first_number,
            listen_ports,
        }
    }

    pub fn gh_pages_enabled(&self) -> bool {
        !self.gh_pages_repo.is_empty()
            && (!self.gh_pages_deploy_key.is_empty() || !self.gh_pages_token.is_empty())
    }

    pub fn resolved_gh_pages_url(&self) -> String {
        if !self.gh_pages_url.is_empty() {
            return self.gh_pages_url.trim_end_matches('/').to_string();
        }
        if let Some((owner, repo)) = self.gh_pages_repo.split_once('/') {
            return format!("https://{}.github.io/{}", owner.to_lowercase(), repo);
        }
        String::new()
    }
}

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty() || default.is_empty())
        .unwrap_or_else(|| default.to_string())
}

fn env_parse<T: std::str::FromStr>(key: &str, default: T) -> T {
    std::env::var(key)
        .ok()
        .and_then(|s| s.trim().parse::<T>().ok())
        .unwrap_or(default)
}

fn split_csv(s: &str) -> Vec<String> {
    s.split(',')
        .map(|x| x.trim().to_string())
        .filter(|x| !x.is_empty())
        .collect()
}

// ---------------------------------------------------------------------------
// Конфиги YAML (/config/sources.yml и /config/aliases.yml)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Deserialize, Default)]
#[serde(default)]
pub struct SourcesConfig {
    pub check: CheckConfig,
    pub cv_check: CvCheckConfig,
    pub exclude: ExcludeConfig,
    pub sources: Vec<SourceSpec>,
    pub extractor: ExtractorConfig,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct CheckConfig {
    pub timeout: f64,
    pub concurrency: usize,
    pub segment_check: bool,
    pub max_backends: usize,
    pub dead_after_fails: u32,
}

impl Default for CheckConfig {
    fn default() -> Self {
        Self {
            timeout: 5.0,
            concurrency: 64,
            segment_check: true,
            max_backends: 15,
            dead_after_fails: 2,
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct CvCheckConfig {
    pub enabled: bool,
    pub workers: usize,
    pub sample_seconds: f64,
    pub timeout: f64,
    pub always_ocr: bool,
    pub ok_ttl_hours: f64,
    pub bad_ttl_hours: f64,
    pub hourly_batch: usize,
}

impl Default for CvCheckConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            workers: 6,
            sample_seconds: 2.8,
            timeout: 11.0,
            always_ocr: false,
            ok_ttl_hours: 6.0,
            bad_ttl_hours: 6.0,
            hourly_batch: 450,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Default)]
#[serde(default)]
pub struct ExcludeConfig {
    pub groups: String,
    pub names: String,
    pub urls: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct SourceSpec {
    pub name: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub url: String,
    pub repo: String,
    pub gist: String,
    pub glob: String,
    pub branches: Vec<String>,
    pub dirs: Vec<String>,
    pub patterns: Vec<String>,
    pub pattern: String,
    pub exclude: String,
    pub pick: String,
    pub countries: Vec<String>,
    pub priority: i32,
    pub include_groups: String,
    pub exclude_groups: String,
    pub optional: bool,
    pub secret: bool,
}

impl Default for SourceSpec {
    fn default() -> Self {
        Self {
            name: String::new(),
            kind: "url".to_string(),
            url: String::new(),
            repo: String::new(),
            gist: String::new(),
            glob: String::new(),
            branches: Vec::new(),
            dirs: Vec::new(),
            patterns: Vec::new(),
            pattern: String::new(),
            exclude: String::new(),
            pick: "first".to_string(),
            countries: vec!["RU".to_string()],
            priority: 5,
            include_groups: String::new(),
            exclude_groups: String::new(),
            optional: false,
            secret: false,
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct ExtractorConfig {
    pub targets: Vec<String>,
    pub min_backends: usize,
    pub max_backends: usize,
}

impl Default for ExtractorConfig {
    fn default() -> Self {
        Self {
            targets: vec!["match-premier".to_string(), "match-tv".to_string()],
            min_backends: 5,
            max_backends: 15,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Default)]
#[serde(default)]
pub struct AliasesConfig {
    pub virtual_channels: Vec<VirtualChannelSpec>,
    #[serde(deserialize_with = "deserialize_ordered_map")]
    pub groups: Vec<(String, String)>,
}

#[derive(Clone, Debug, Deserialize, Default)]
#[serde(default)]
pub struct VirtualChannelSpec {
    pub key: String,
    pub name: String,
    pub tvg_id: String,
    pub group: String,
    pub number: Option<u32>,
    pub aliases: Vec<String>,
}

fn deserialize_ordered_map<'de, D>(deserializer: D) -> Result<Vec<(String, String)>, D::Error>
where
    D: Deserializer<'de>,
{
    let val = serde_yaml::Value::deserialize(deserializer)?;
    let mut out = Vec::new();
    if let serde_yaml::Value::Mapping(map) = val {
        for (k, v) in map {
            if let (Some(ks), Some(vs)) = (k.as_str(), v.as_str()) {
                out.push((ks.to_string(), vs.to_string()));
            }
        }
    }
    Ok(out)
}

pub fn load_sources_cfg(config_dir: &Path) -> SourcesConfig {
    let p = config_dir.join("sources.yml");
    fs::read_to_string(&p)
        .ok()
        .and_then(|s| serde_yaml::from_str(&s).ok())
        .unwrap_or_default()
}

pub fn load_aliases_cfg(config_dir: &Path) -> AliasesConfig {
    let p = config_dir.join("aliases.yml");
    fs::read_to_string(&p)
        .ok()
        .and_then(|s| serde_yaml::from_str(&s).ok())
        .unwrap_or_default()
}

// ---------------------------------------------------------------------------
// Доменные структуры и JSON-состояние
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct Entry {
    pub name: String,
    pub url: String,
    pub attrs: BTreeMap<String, String>,
    pub headers: BTreeMap<String, String>,
    pub source: String,
    pub priority: i32,
    pub sources: Vec<String>,
}

impl Entry {
    pub fn group(&self) -> &str {
        self.attrs.get("group-title").map(|s| s.as_str()).unwrap_or("")
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct CheckResult {
    pub ok: bool,
    pub latency_ms: u32,
    pub reason: String,
    pub method: String,
    pub headers: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct HealthEntry {
    pub fails: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_ok: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lat: Option<u32>,
    pub method: String,
    pub headers: BTreeMap<String, String>,
    pub reason: String,
}

#[derive(Clone, Debug, Default)]
pub struct Verdict {
    pub alive: bool,
    pub flaky: bool,
    pub lat: Option<u32>,
    pub method: String,
    pub headers: BTreeMap<String, String>,
    pub reason: String,
    pub cv: Option<CVResult>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct CVResult {
    pub ok: bool,
    pub kind: String,
    pub reason: String,
    pub width: u32,
    pub height: u32,
    pub fps: f32,
    pub codec: String,
    pub has_audio: bool,
    pub frames_decoded: u32,
    pub motion_mad: f32,
    pub dhash: String,
    pub dhash_dist: u32,
    pub top2_bg: f32,
    pub entropy: f32,
    pub ocr_text: String,
    pub checked_at: f64,
    pub elapsed_ms: u64,
}

impl Default for CVResult {
    fn default() -> Self {
        Self {
            ok: false,
            kind: "unknown".to_string(),
            reason: String::new(),
            width: 0,
            height: 0,
            fps: 0.0,
            codec: String::new(),
            has_audio: false,
            frames_decoded: 0,
            motion_mad: 0.0,
            dhash: String::new(),
            dhash_dist: 0,
            top2_bg: 0.0,
            entropy: 0.0,
            ocr_text: String::new(),
            checked_at: 0.0,
            elapsed_ms: 0,
        }
    }
}

impl CVResult {
    /// Ранг качества для сортировки бэкендов (меньше = лучше: 1080p50 со звуком выше 576p25).
    pub fn quality_rank(&self) -> i32 {
        if !self.ok {
            return 12;
        }
        let fps_bonus = if self.fps >= 45.0 { 0 } else { 1 };
        let audio_penalty = if self.has_audio { 0 } else { 1 };
        let base = if self.height >= 1000 {
            fps_bonus
        } else if self.height >= 700 {
            2 + fps_bonus
        } else if self.height >= 480 {
            4
        } else if self.height > 0 {
            6
        } else {
            7
        };
        base + audio_penalty
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ChannelBackend {
    pub url: String,
    pub src: String,
    pub srcs: Vec<String>,
    pub priority: i32,
    pub latency_ms: Option<u32>,
    pub method: Option<String>,
    pub flaky: bool,
    pub headers: BTreeMap<String, String>,
    pub res: String,
    pub fps: f32,
    pub codec: String,
    pub has_audio: bool,
    pub catchup: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Channel {
    pub key: String,
    pub name: String,
    pub tvg_id: String,
    pub group: String,
    pub logo: String,
    #[serde(deserialize_with = "deserialize_opt_u32")]
    pub number: Option<u32>,
    pub catchup: BTreeMap<String, String>,
    pub backends: Vec<ChannelBackend>,
    #[serde(rename = "virtual")]
    pub is_virtual: bool,
}

fn deserialize_opt_u32<'de, D>(deserializer: D) -> Result<Option<u32>, D::Error>
where
    D: Deserializer<'de>,
{
    let val = Option::<serde_json::Value>::deserialize(deserializer)?;
    Ok(match val {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::Number(n)) => n
            .as_u64()
            .map(|x| x as u32)
            .or_else(|| n.as_f64().map(|x| x as u32)),
        Some(serde_json::Value::String(s)) => s.trim().parse::<u32>().ok(),
        _ => None,
    })
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct EpgChannelInfo {
    pub names: Vec<String>,
    pub icon: String,
    pub src: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct EpgChannelsFile {
    pub sources: Vec<String>,
    pub channels: HashMap<String, EpgChannelInfo>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct IptvOrgChannel {
    pub id: String,
    pub name: String,
    pub alt_names: Vec<String>,
    pub country: String,
    pub categories: Vec<String>,
    pub is_nsfw: bool,
    pub closed: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ActiveStreamInfo {
    pub key: String,
    pub name: String,
    pub backend_index: usize,
    pub backend_total: usize,
    pub backend_src: String,
    pub backend_host: String,
    pub res: String,
    pub viewers: usize,
    pub switches: u64,
    pub uptime_s: u64,
}

// ---------------------------------------------------------------------------
// Утилиты ввода-вывода и памяти
// ---------------------------------------------------------------------------

pub fn atomic_write(path: &Path, data: &[u8]) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let fname = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("file");
    let tmp = path.with_file_name(format!(".{fname}.tmp.{}", std::process::id()));
    {
        let mut f = fs::File::create(&tmp)?;
        f.write_all(data)?;
        f.sync_all()?;
    }
    fs::rename(&tmp, path)
}

pub fn read_json_or<T: DeserializeOwned>(path: &Path, default: T) -> T {
    fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or(default)
}

pub fn write_json<T: Serialize>(path: &Path, val: &T) -> std::io::Result<()> {
    let bytes = serde_json::to_vec_pretty(val)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    atomic_write(path, &bytes)
}

pub fn short_hash(s: &str, len: usize) -> String {
    let mut h = Sha1::new();
    h.update(s.as_bytes());
    let digest = h.finalize();
    let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
    hex.chars().take(len).collect()
}

pub fn now_f64() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

pub fn iso_now() -> String {
    Local::now().format("%Y-%m-%dT%H:%M:%S%z").to_string()
}

pub fn rss_mb() -> f64 {
    if let Ok(statm) = fs::read_to_string("/proc/self/statm") {
        if let Some(res_pages) = statm.split_whitespace().nth(1) {
            if let Ok(pages) = res_pages.parse::<u64>() {
                return (pages as f64 * 4096.0) / (1024.0 * 1024.0);
            }
        }
    }
    0.0
}

pub fn trim_heap() {
    #[cfg(target_os = "linux")]
    unsafe {
        extern "C" {
            fn malloc_trim(pad: libc::size_t) -> libc::c_int;
        }
        let _ = malloc_trim(0);
    }
}

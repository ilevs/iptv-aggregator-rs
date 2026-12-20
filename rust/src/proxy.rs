//! Двухрежимный Live стриминг-прокси с быстрым mid-match failover:
//!   1) **In-memory Live HLS (`/hls/:key/index.m3u8` + `/hls/:key/:seg.ts`)** в RAM (`/dev/shm/iptv_hls`):
//!      для `open-ott-play` (`ottplay-foss` / `ottplay-android`), TiviMate, Televizo, Safari/iOS, SmartTV и браузеров.
//!      При переключении бэкендов продолжается `#EXT-X-MEDIA-SEQUENCE` и вставляется `#EXT-X-DISCONTINUITY`,
//!      что позволяет плееру бесшовно сменить разрешение/PTS без разрыва воспроизведения.
//!   2) **Непрерывный MPEG-TS (`/proxy/ts/stream/:key`)** с выравниванием по 188 байт (`0x47`):
//!      для эмуляции тюнера HDHomeRun в Jellyfin Live TV & DVR.

use std::collections::{HashMap, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant, SystemTime};

use bytes::Bytes;
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use tokio::sync::{broadcast, Notify};
use tracing::{info, warn};
use url::Url;

use crate::models::{ActiveStreamInfo, Channel, ChannelBackend};

const TS_PACKET_SIZE: usize = 188;
const CHUNK_PACKETS: usize = 7; // 7 * 188 = 1316 байт
const RECENT_RING_CHUNKS: usize = 48;
const PENALTY_DURATION: Duration = Duration::from_secs(600);
const HLS_SHM_ROOT: &str = "/dev/shm/iptv_hls";
const HLS_IDLE_TIMEOUT_MS: u64 = 18_000;

pub struct ActiveChannel {
    pub key: String,
    pub name: String,
    tx: broadcast::Sender<Bytes>,
    recent: Mutex<VecDeque<Bytes>>,
    switch_notify: Notify,
    cur_idx: AtomicUsize,
    backend_total: AtomicUsize,
    cur_meta: RwLock<(String, String, String)>, // (src, host, res)
    switches: AtomicU64,
    viewers: AtomicUsize,
    started_at: Instant,
}

pub struct ActiveHlsChannel {
    pub key: String,
    pub name: String,
    pub dir: PathBuf,
    switch_notify: Notify,
    cur_idx: AtomicUsize,
    backend_total: AtomicUsize,
    cur_meta: RwLock<(String, String, String)>,
    switches: AtomicU64,
    last_access_ms: AtomicU64,
    started_at: Instant,
}

impl ActiveHlsChannel {
    fn now_rel_ms(&self) -> u64 {
        self.started_at.elapsed().as_millis() as u64
    }

    pub fn touch(&self) {
        self.last_access_ms.store(self.now_rel_ms(), Ordering::Relaxed);
    }

    pub fn idle_ms(&self) -> u64 {
        self.now_rel_ms()
            .saturating_sub(self.last_access_ms.load(Ordering::Relaxed))
    }
}

#[derive(Clone)]
pub struct ProxyManager {
    inner: Arc<ProxyInner>,
}

struct ProxyInner {
    default_ua: String,
    hls_root: PathBuf,
    streams: Mutex<HashMap<String, Arc<ActiveChannel>>>,
    hls_streams: Mutex<HashMap<String, Arc<ActiveHlsChannel>>>,
    penalties: Mutex<HashMap<String, Instant>>,
    preferred: Mutex<HashMap<String, usize>>,
}

struct GuardedReceiver {
    _guard: ViewerDropGuard,
    backlog: VecDeque<Bytes>,
    rx: tokio_stream::wrappers::BroadcastStream<Bytes>,
}

struct ViewerDropGuard(Arc<ActiveChannel>);

impl Drop for ViewerDropGuard {
    fn drop(&mut self) {
        self.0.viewers.fetch_sub(1, Ordering::SeqCst);
    }
}

impl tokio_stream::Stream for GuardedReceiver {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Some(b) = self.backlog.pop_front() {
            return Poll::Ready(Some(Ok(b)));
        }
        loop {
            match Pin::new(&mut self.rx).poll_next(cx) {
                Poll::Ready(Some(Ok(bytes))) => return Poll::Ready(Some(Ok(bytes))),
                Poll::Ready(Some(Err(_lagged))) => continue,
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

fn safe_dir_name(key: &str) -> String {
    let mut s = String::with_capacity(key.len() + 8);
    for b in key.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_') {
            s.push(*b as char);
        } else {
            s.push_str(&format!("_{b:02x}"));
        }
    }
    if s.is_empty() {
        "ch".to_string()
    } else {
        s
    }
}

impl ProxyManager {
    pub fn new(default_ua: String) -> Self {
        let hls_root = if Path::new("/dev/shm").exists() {
            PathBuf::from(HLS_SHM_ROOT)
        } else {
            std::env::temp_dir().join("iptv_hls")
        };
        let _ = fs::remove_dir_all(&hls_root);
        let _ = fs::create_dir_all(&hls_root);

        Self {
            inner: Arc::new(ProxyInner {
                default_ua,
                hls_root,
                streams: Mutex::new(HashMap::new()),
                hls_streams: Mutex::new(HashMap::new()),
                penalties: Mutex::new(HashMap::new()),
                preferred: Mutex::new(HashMap::new()),
            }),
        }
    }

    // -----------------------------------------------------------------------
    // 1. Live HLS прокси (/hls/:key/index.m3u8 и /hls/:key/:seg.ts)
    // -----------------------------------------------------------------------

    pub async fn get_hls_manifest(&self, channel: Channel) -> Result<Vec<u8>, &'static str> {
        if channel.backends.is_empty() {
            return Err("у канала нет живых бэкендов");
        }

        let mut spawn_needed = false;
        let session = {
            let mut guard = self.inner.hls_streams.lock().unwrap();
            if let Some(existing) = guard.get(&channel.key) {
                existing.touch();
                existing.clone()
            } else {
                let dir = self.inner.hls_root.join(safe_dir_name(&channel.key));
                let _ = fs::remove_dir_all(&dir);
                let _ = fs::create_dir_all(&dir);
                let sess = Arc::new(ActiveHlsChannel {
                    key: channel.key.clone(),
                    name: channel.name.clone(),
                    dir,
                    switch_notify: Notify::new(),
                    cur_idx: AtomicUsize::new(0),
                    backend_total: AtomicUsize::new(channel.backends.len()),
                    cur_meta: RwLock::new((String::new(), String::new(), String::new())),
                    switches: AtomicU64::new(0),
                    last_access_ms: AtomicU64::new(0),
                    started_at: Instant::now(),
                });
                guard.insert(channel.key.clone(), sess.clone());
                spawn_needed = true;
                sess
            }
        };

        if spawn_needed {
            let mgr = self.clone();
            let sess_c = session.clone();
            let ch_c = channel.clone();
            tokio::spawn(async move {
                mgr.run_hls_producer(ch_c, sess_c).await;
            });
        }

        let manifest_path = session.dir.join("index.m3u8");
        let wait_start = Instant::now();
        while wait_start.elapsed() < Duration::from_millis(9500) {
            session.touch();
            if let Ok(bytes) = tokio::fs::read(&manifest_path).await {
                if bytes.windows(3).any(|w| w == b".ts") {
                    return Ok(bytes);
                }
            }
            // Если продюсер уже завершился после перебора всех мёртвых бэкендов — не ждём дальше
            if !self.inner.hls_streams.lock().unwrap().contains_key(&channel.key) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(120)).await;
        }
        Err("таймаут запуска HLS-потока")
    }

    pub async fn get_hls_segment(&self, key: &str, seg_name: &str) -> Option<Vec<u8>> {
        if !seg_name.starts_with("seg_")
            || !seg_name.ends_with(".ts")
            || seg_name.contains('/')
            || seg_name.contains("..")
        {
            return None;
        }
        let dir = {
            let guard = self.inner.hls_streams.lock().unwrap();
            let sess = guard.get(key)?;
            sess.touch();
            sess.dir.clone()
        };
        tokio::fs::read(dir.join(seg_name)).await.ok()
    }

    async fn run_hls_producer(&self, channel: Channel, session: Arc<ActiveHlsChannel>) {
        let n = channel.backends.len();
        let mut idx = {
            let pref = self
                .inner
                .preferred
                .lock()
                .unwrap()
                .get(&channel.key)
                .copied()
                .unwrap_or(0);
            self.pick_backend(&channel.key, &channel.backends, pref)
        };
        let mut consecutive_empty_fails = 0usize;

        info!(
            "hls [{}] «{}»: старт (бэкендов {})",
            channel.key, channel.name, n
        );

        loop {
            if session.idle_ms() > HLS_IDLE_TIMEOUT_MS {
                break;
            }

            let backend = &channel.backends[idx];
            let host = Url::parse(&backend.url)
                .ok()
                .and_then(|u| u.host_str().map(|s| s.to_string()))
                .unwrap_or_default();
            session.cur_idx.store(idx, Ordering::Relaxed);
            *session.cur_meta.write().unwrap() =
                (backend.src.clone(), host, backend.res.clone());

            let (exit, produced_segments) = self.stream_one_hls_backend(backend, &session).await;
            if produced_segments {
                consecutive_empty_fails = 0;
            } else {
                consecutive_empty_fails += 1;
            }

            if session.idle_ms() > HLS_IDLE_TIMEOUT_MS {
                break;
            }

            match exit {
                BackendExit::IdleStop => break,
                BackendExit::ManualSwitch => {
                    consecutive_empty_fails = 0;
                    let wanted = self
                        .inner
                        .preferred
                        .lock()
                        .unwrap()
                        .get(&channel.key)
                        .copied()
                        .unwrap_or((idx + 1) % n);
                    idx = wanted % n;
                    session.switches.fetch_add(1, Ordering::Relaxed);
                    info!(
                        "hls [{}]: ручное переключение -> бэкенд #{}/{} ({})",
                        channel.key,
                        idx + 1,
                        n,
                        channel.backends[idx].src
                    );
                }
                BackendExit::Failed(reason) => {
                    if consecutive_empty_fails >= n.max(2) {
                        warn!(
                            "hls [{}] «{}»: все бэкенды ({}) недоступны ({}), останавливаю",
                            channel.key, channel.name, n, reason
                        );
                        break;
                    }
                    if n > 1 {
                        self.penalize(&backend.url);
                        let prev_idx = idx;
                        idx = self.pick_backend(&channel.key, &channel.backends, (idx + 1) % n);
                        session.switches.fetch_add(1, Ordering::Relaxed);
                        warn!(
                            "hls failover [{}] «{}»: бэкенд #{}/{} ({}) [{}] -> #{}/{} ({})",
                            channel.key,
                            channel.name,
                            prev_idx + 1,
                            n,
                            backend.src,
                            reason,
                            idx + 1,
                            n,
                            channel.backends[idx].src
                        );
                    } else {
                        warn!(
                            "hls [{}] «{}»: бэкенд ({}) оборвался ({}), переподключаюсь…",
                            channel.key, channel.name, backend.src, reason
                        );
                        tokio::time::sleep(Duration::from_millis(600)).await;
                    }
                }
            }
        }

        self.inner.hls_streams.lock().unwrap().remove(&channel.key);
        let _ = fs::remove_dir_all(&session.dir);
        info!("hls [{}] «{}»: остановлен", channel.key, channel.name);
    }

    async fn stream_one_hls_backend(
        &self,
        backend: &ChannelBackend,
        session: &Arc<ActiveHlsChannel>,
    ) -> (BackendExit, bool) {
        let ua = backend
            .headers
            .get("User-Agent")
            .filter(|s| !s.is_empty())
            .map(|s| s.as_str())
            .unwrap_or(&self.inner.default_ua);

        let manifest_path = session.dir.join("index.m3u8");
        let has_existing = manifest_path
            .metadata()
            .map(|m| m.len() > 16)
            .unwrap_or(false);
        let hls_flags = if has_existing {
            "delete_segments+append_list+discont_start+omit_endlist+temp_file"
        } else {
            "delete_segments+omit_endlist+temp_file"
        };
        let seg_pattern = session
            .dir
            .join("seg_%05d.ts")
            .to_string_lossy()
            .into_owned();
        let manifest_str = manifest_path.to_string_lossy().into_owned();

        let mut cmd = Command::new("ffmpeg");
        cmd.kill_on_drop(true)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .arg("-hide_banner")
            .arg("-nostdin")
            .arg("-loglevel")
            .arg("error")
            .arg("-fflags")
            .arg("+nobuffer+genpts+discardcorrupt")
            .arg("-analyzeduration")
            .arg("1500000")
            .arg("-probesize")
            .arg("1500000")
            .arg("-rw_timeout")
            .arg("9000000")
            .arg("-reconnect")
            .arg("1")
            .arg("-reconnect_streamed")
            .arg("1")
            .arg("-reconnect_on_network_error")
            .arg("1")
            .arg("-reconnect_delay_max")
            .arg("2")
            .arg("-user_agent")
            .arg(ua);

        if let Some(rf) = backend.headers.get("Referer").filter(|s| !s.is_empty()) {
            cmd.arg("-referer").arg(rf);
        }
        if let Some(or) = backend.headers.get("Origin").filter(|s| !s.is_empty()) {
            cmd.arg("-headers").arg(format!("Origin: {or}\r\n"));
        }

        cmd.arg("-i")
            .arg(&backend.url)
            .arg("-map")
            .arg("0:v:0?")
            .arg("-map")
            .arg("0:a:0?")
            .arg("-c")
            .arg("copy")
            .arg("-f")
            .arg("hls")
            .arg("-hls_time")
            .arg("2")
            .arg("-hls_list_size")
            .arg("6")
            .arg("-hls_flags")
            .arg(hls_flags)
            .arg("-hls_segment_filename")
            .arg(&seg_pattern)
            .arg(&manifest_str);

        let Ok(mut child) = cmd.spawn() else {
            return (BackendExit::Failed("spawn ffmpeg failed"), false);
        };

        let initial_mtime = fs::metadata(&manifest_path)
            .and_then(|m| m.modified())
            .ok();
        let mut last_mtime = initial_mtime;
        let mut last_progress = Instant::now();
        let mut got_segment = false;

        loop {
            if session.idle_ms() > HLS_IDLE_TIMEOUT_MS {
                let _ = child.kill().await;
                return (BackendExit::IdleStop, got_segment);
            }

            tokio::select! {
                _ = session.switch_notify.notified() => {
                    let _ = child.kill().await;
                    return (BackendExit::ManualSwitch, got_segment);
                }
                status = child.wait() => {
                    let _ = status;
                    return (BackendExit::Failed("EOF"), got_segment);
                }
                _ = tokio::time::sleep(Duration::from_millis(350)) => {
                    let cur_mtime = fs::metadata(&manifest_path)
                        .and_then(|m| m.modified())
                        .ok();
                    if cur_mtime != last_mtime && cur_mtime.is_some() {
                        last_mtime = cur_mtime;
                        last_progress = Instant::now();
                        got_segment = true;
                    } else {
                        let limit = if got_segment {
                            Duration::from_millis(15_000)
                        } else {
                            Duration::from_millis(7_500)
                        };
                        if last_progress.elapsed() >= limit {
                            let _ = child.kill().await;
                            return (
                                BackendExit::Failed(if got_segment {
                                    "stall timeout"
                                } else {
                                    "startup timeout"
                                }),
                                got_segment,
                            );
                        }
                    }
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // 2. Непрерывный MPEG-TS прокси (/proxy/ts/stream/:key для Jellyfin HDHR)
    // -----------------------------------------------------------------------

    pub fn subscribe(
        &self,
        channel: Channel,
    ) -> Option<impl tokio_stream::Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static>
    {
        if channel.backends.is_empty() {
            return None;
        }

        let mut spawn_needed = false;
        let active = {
            let mut guard = self.inner.streams.lock().unwrap();
            if let Some(existing) = guard.get(&channel.key) {
                existing.viewers.fetch_add(1, Ordering::SeqCst);
                existing.clone()
            } else {
                let (tx, _) = broadcast::channel(320);
                let act = Arc::new(ActiveChannel {
                    key: channel.key.clone(),
                    name: channel.name.clone(),
                    tx,
                    recent: Mutex::new(VecDeque::with_capacity(RECENT_RING_CHUNKS)),
                    switch_notify: Notify::new(),
                    cur_idx: AtomicUsize::new(0),
                    backend_total: AtomicUsize::new(channel.backends.len()),
                    cur_meta: RwLock::new((String::new(), String::new(), String::new())),
                    switches: AtomicU64::new(0),
                    viewers: AtomicUsize::new(1),
                    started_at: Instant::now(),
                });
                guard.insert(channel.key.clone(), act.clone());
                spawn_needed = true;
                act
            }
        };

        let rx = tokio_stream::wrappers::BroadcastStream::new(active.tx.subscribe());
        let backlog = active.recent.lock().unwrap().clone();

        if spawn_needed {
            let mgr = self.clone();
            let act_c = active.clone();
            tokio::spawn(async move {
                mgr.run_producer(channel, act_c).await;
            });
        }

        Some(GuardedReceiver {
            _guard: ViewerDropGuard(active),
            backlog,
            rx,
        })
    }

    pub fn switch_backend(&self, key: &str, total_backends: usize) -> Option<usize> {
        if total_backends == 0 {
            return None;
        }
        let next_idx = {
            let mut pref = self.inner.preferred.lock().unwrap();
            let cur = pref.get(key).copied().unwrap_or(0);
            let nxt = (cur + 1) % total_backends;
            pref.insert(key.to_string(), nxt);
            nxt
        };
        if let Some(act) = self.inner.streams.lock().unwrap().get(key).cloned() {
            act.switch_notify.notify_one();
        }
        if let Some(hls) = self.inner.hls_streams.lock().unwrap().get(key).cloned() {
            hls.switch_notify.notify_one();
        }
        Some(next_idx)
    }

    pub fn active_streams(&self) -> Vec<ActiveStreamInfo> {
        let mut list = Vec::new();
        {
            let guard = self.inner.streams.lock().unwrap();
            for a in guard.values() {
                let (src, host, res) = a.cur_meta.read().unwrap().clone();
                list.push(ActiveStreamInfo {
                    key: a.key.clone(),
                    name: format!("{} (TS)", a.name),
                    backend_index: a.cur_idx.load(Ordering::Relaxed) + 1,
                    backend_total: a.backend_total.load(Ordering::Relaxed),
                    backend_src: src,
                    backend_host: host,
                    res,
                    viewers: a.viewers.load(Ordering::Relaxed),
                    switches: a.switches.load(Ordering::Relaxed),
                    uptime_s: a.started_at.elapsed().as_secs(),
                });
            }
        }
        {
            let guard = self.inner.hls_streams.lock().unwrap();
            for a in guard.values() {
                let (src, host, res) = a.cur_meta.read().unwrap().clone();
                list.push(ActiveStreamInfo {
                    key: a.key.clone(),
                    name: format!("{} (HLS)", a.name),
                    backend_index: a.cur_idx.load(Ordering::Relaxed) + 1,
                    backend_total: a.backend_total.load(Ordering::Relaxed),
                    backend_src: src,
                    backend_host: host,
                    res,
                    viewers: 1,
                    switches: a.switches.load(Ordering::Relaxed),
                    uptime_s: a.started_at.elapsed().as_secs(),
                });
            }
        }
        list.sort_by(|a, b| a.key.cmp(&b.key));
        list
    }

    fn is_penalized(&self, url: &str) -> bool {
        let mut guard = self.inner.penalties.lock().unwrap();
        if let Some(&until) = guard.get(url) {
            if Instant::now() < until {
                return true;
            }
            guard.remove(url);
        }
        false
    }

    fn penalize(&self, url: &str) {
        self.inner
            .penalties
            .lock()
            .unwrap()
            .insert(url.to_string(), Instant::now() + PENALTY_DURATION);
    }

    fn pick_backend(&self, key: &str, backends: &[ChannelBackend], start_from: usize) -> usize {
        let n = backends.len();
        if n <= 1 {
            return 0;
        }
        for offset in 0..n {
            let idx = (start_from + offset) % n;
            if !self.is_penalized(&backends[idx].url) {
                self.inner.preferred.lock().unwrap().insert(key.to_string(), idx);
                return idx;
            }
        }
        start_from % n
    }

    async fn run_producer(&self, channel: Channel, active: Arc<ActiveChannel>) {
        let n = channel.backends.len();
        let mut idx = {
            let pref = self
                .inner
                .preferred
                .lock()
                .unwrap()
                .get(&channel.key)
                .copied()
                .unwrap_or(0);
            self.pick_backend(&channel.key, &channel.backends, pref)
        };
        let mut idle_since: Option<Instant> = None;
        let mut consecutive_empty_fails = 0usize;

        info!(
            "stream [{}] «{}»: старт (бэкендов {})",
            channel.key, channel.name, n
        );

        loop {
            if active.viewers.load(Ordering::SeqCst) == 0 {
                let since = *idle_since.get_or_insert_with(Instant::now);
                if since.elapsed() >= Duration::from_secs(3) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(300)).await;
                continue;
            }
            idle_since = None;

            let backend = &channel.backends[idx];
            let host = Url::parse(&backend.url)
                .ok()
                .and_then(|u| u.host_str().map(|s| s.to_string()))
                .unwrap_or_default();
            active.cur_idx.store(idx, Ordering::Relaxed);
            *active.cur_meta.write().unwrap() =
                (backend.src.clone(), host.clone(), backend.res.clone());

            let (outcome, got_packets) = self.stream_one_backend(backend, &active).await;
            if got_packets {
                consecutive_empty_fails = 0;
            } else {
                consecutive_empty_fails += 1;
            }

            if active.viewers.load(Ordering::SeqCst) == 0 {
                idle_since = Some(Instant::now());
                tokio::time::sleep(Duration::from_millis(400)).await;
                if active.viewers.load(Ordering::SeqCst) == 0 {
                    continue;
                }
            }

            match outcome {
                BackendExit::ManualSwitch => {
                    consecutive_empty_fails = 0;
                    let wanted = self
                        .inner
                        .preferred
                        .lock()
                        .unwrap()
                        .get(&channel.key)
                        .copied()
                        .unwrap_or((idx + 1) % n);
                    idx = wanted % n;
                    active.switches.fetch_add(1, Ordering::Relaxed);
                    info!(
                        "stream [{}]: ручное переключение -> бэкенд #{}/{} ({})",
                        channel.key,
                        idx + 1,
                        n,
                        channel.backends[idx].src
                    );
                }
                BackendExit::IdleStop => break,
                BackendExit::Failed(reason) => {
                    // Если все бэкенды подряд мертвы (0 пакетов) — закрываем HTTP-стрим вместо вечного цикла
                    if consecutive_empty_fails >= n.max(2) {
                        warn!(
                            "stream [{}] «{}»: все бэкенды ({}) недоступны ({}), закрываю соединение",
                            channel.key, channel.name, n, reason
                        );
                        break;
                    }
                    if n > 1 {
                        self.penalize(&backend.url);
                        let prev_idx = idx;
                        idx = self.pick_backend(&channel.key, &channel.backends, (idx + 1) % n);
                        active.switches.fetch_add(1, Ordering::Relaxed);
                        warn!(
                            "failover [{}] «{}»: бэкенд #{}/{} ({}) [{}] -> переключаю на #{}/{} ({})",
                            channel.key,
                            channel.name,
                            prev_idx + 1,
                            n,
                            backend.src,
                            reason,
                            idx + 1,
                            n,
                            channel.backends[idx].src
                        );
                    } else {
                        warn!(
                            "stream [{}] «{}»: единственный бэкенд ({}) оборвался ({}), переподключаюсь…",
                            channel.key, channel.name, backend.src, reason
                        );
                        tokio::time::sleep(Duration::from_millis(800)).await;
                    }
                }
            }
        }

        self.inner.streams.lock().unwrap().remove(&channel.key);
        info!("stream [{}] «{}»: остановлен", channel.key, channel.name);
    }

    async fn stream_one_backend(
        &self,
        backend: &ChannelBackend,
        active: &Arc<ActiveChannel>,
    ) -> (BackendExit, bool) {
        let ua = backend
            .headers
            .get("User-Agent")
            .filter(|s| !s.is_empty())
            .map(|s| s.as_str())
            .unwrap_or(&self.inner.default_ua);

        let mut cmd = Command::new("ffmpeg");
        cmd.kill_on_drop(true)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .arg("-hide_banner")
            .arg("-nostdin")
            .arg("-loglevel")
            .arg("error")
            .arg("-fflags")
            .arg("+nobuffer+genpts+discardcorrupt")
            .arg("-analyzeduration")
            .arg("1500000")
            .arg("-probesize")
            .arg("1500000")
            .arg("-rw_timeout")
            .arg("9000000")
            .arg("-reconnect")
            .arg("1")
            .arg("-reconnect_streamed")
            .arg("1")
            .arg("-reconnect_on_network_error")
            .arg("1")
            .arg("-reconnect_delay_max")
            .arg("2")
            .arg("-user_agent")
            .arg(ua);

        if let Some(rf) = backend.headers.get("Referer").filter(|s| !s.is_empty()) {
            cmd.arg("-referer").arg(rf);
        }
        if let Some(or) = backend.headers.get("Origin").filter(|s| !s.is_empty()) {
            cmd.arg("-headers").arg(format!("Origin: {or}\r\n"));
        }

        cmd.arg("-i")
            .arg(&backend.url)
            .arg("-map")
            .arg("0:v:0?")
            .arg("-map")
            .arg("0:a:0?")
            .arg("-c")
            .arg("copy")
            .arg("-mpegts_flags")
            .arg("+resend_headers")
            .arg("-f")
            .arg("mpegts")
            .arg("pipe:1");

        let Ok(mut child) = cmd.spawn() else {
            return (BackendExit::Failed("spawn ffmpeg failed"), false);
        };
        let mut stdout = child.stdout.take().unwrap();

        let mut raw_buf = [0u8; 16384];
        let mut carry: Vec<u8> = Vec::with_capacity(TS_PACKET_SIZE * (CHUNK_PACKETS + 2));
        let mut got_first_packet = false;
        let mut zero_viewers_since: Option<Instant> = None;

        loop {
            if active.viewers.load(Ordering::SeqCst) == 0 {
                let z = *zero_viewers_since.get_or_insert_with(Instant::now);
                if z.elapsed() >= Duration::from_secs(3) {
                    let _ = child.kill().await;
                    return (BackendExit::IdleStop, got_first_packet);
                }
            } else {
                zero_viewers_since = None;
            }

            let wait_limit = if got_first_packet {
                // Upstream HLS-источники часто имеют сегменты 6-10 с: ffmpeg скачивает сегмент
                // залпом за 0.2 с и ждёт публикации следующего сегмента до ~10-12 с.
                Duration::from_millis(14_500)
            } else {
                Duration::from_millis(7_000)
            };

            tokio::select! {
                _ = active.switch_notify.notified() => {
                    let _ = child.kill().await;
                    return (BackendExit::ManualSwitch, got_first_packet);
                }
                read_res = tokio::time::timeout(wait_limit, stdout.read(&mut raw_buf)) => {
                    match read_res {
                        Ok(Ok(0)) => {
                            let _ = child.kill().await;
                            return (BackendExit::Failed("EOF"), got_first_packet);
                        }
                        Ok(Ok(n)) => {
                            carry.extend_from_slice(&raw_buf[..n]);
                            if carry.len() >= TS_PACKET_SIZE * 2 && carry[0] != 0x47 {
                                if let Some(sync_off) = (0..TS_PACKET_SIZE).find(|&i| {
                                    i + TS_PACKET_SIZE < carry.len()
                                        && carry[i] == 0x47
                                        && carry[i + TS_PACKET_SIZE] == 0x47
                                }) {
                                    carry.drain(..sync_off);
                                } else {
                                    let keep = carry.len().min(TS_PACKET_SIZE);
                                    let drain_n = carry.len() - keep;
                                    carry.drain(..drain_n);
                                }
                            }

                            while carry.len() >= TS_PACKET_SIZE {
                                let packets = (carry.len() / TS_PACKET_SIZE).min(CHUNK_PACKETS);
                                let take_bytes = packets * TS_PACKET_SIZE;
                                let chunk = Bytes::copy_from_slice(&carry[..take_bytes]);
                                carry.drain(..take_bytes);
                                got_first_packet = true;

                                {
                                    let mut ring = active.recent.lock().unwrap();
                                    if ring.len() >= RECENT_RING_CHUNKS {
                                        ring.pop_front();
                                    }
                                    ring.push_back(chunk.clone());
                                }
                                let _ = active.tx.send(chunk);
                            }
                        }
                        Ok(Err(_)) => {
                            let _ = child.kill().await;
                            return (BackendExit::Failed("read error"), got_first_packet);
                        }
                        Err(_) => {
                            let _ = child.kill().await;
                            return (
                                BackendExit::Failed(if got_first_packet {
                                    "stall timeout 14.5s"
                                } else {
                                    "startup timeout 7s"
                                }),
                                got_first_packet,
                            );
                        }
                    }
                }
            }
        }
    }
}

#[allow(dead_code)]
fn _touch_system_time(_: SystemTime) {}

enum BackendExit {
    ManualSwitch,
    IdleStop,
    Failed(&'static str),
}

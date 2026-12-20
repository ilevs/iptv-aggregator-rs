//! Live MPEG-TS стриминг-прокси с мгновенным mid-match failover без разрыва HTTP-соединения зрителя.
//! - Один общий процесс `ffmpeg` на активный канал (мультикаст в памяти через `broadcast::Sender<Bytes>`).
//! - Строгое выравнивание по границе 188-байтных пакетов MPEG-TS (`0x47`), чтобы переключение бэкендов
//!   не ломало декодер в TiviMate, Televizo и Jellyfin.
//! - Передача индивидуальных `User-Agent`, `Referer` и `Origin` каждого бэкенда (чего не умел Dispatcharr).
//! - Авто-переключение за ~4.5 с при зависании/обрыве потока + 10-минутный штраф упавшему бэкенду.
//! - Авто-остановка через 3 с после ухода последнего зрителя (0% CPU в простое).

use std::collections::{HashMap, VecDeque};
use std::pin::Pin;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use tokio::sync::{broadcast, Notify};
use tracing::{info, warn};
use url::Url;

use crate::models::{ActiveStreamInfo, Channel, ChannelBackend};

const TS_PACKET_SIZE: usize = 188;
const CHUNK_PACKETS: usize = 7; // 7 * 188 = 1316 байт
const RECENT_RING_CHUNKS: usize = 48; // ~63 КБ мгновенного старта для новых зрителей
const PENALTY_DURATION: Duration = Duration::from_secs(600);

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

#[derive(Clone)]
pub struct ProxyManager {
    inner: Arc<ProxyInner>,
}

struct ProxyInner {
    default_ua: String,
    streams: Mutex<HashMap<String, Arc<ActiveChannel>>>,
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
                Poll::Ready(Some(Err(_lagged))) => continue, // медленный клиент пропускает старые пакеты и идёт в live
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl ProxyManager {
    pub fn new(default_ua: String) -> Self {
        Self {
            inner: Arc::new(ProxyInner {
                default_ua,
                streams: Mutex::new(HashMap::new()),
                penalties: Mutex::new(HashMap::new()),
                preferred: Mutex::new(HashMap::new()),
            }),
        }
    }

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

    /// Принудительно переключает канал на следующий бэкенд по кругу (из Web UI или API).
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
        Some(next_idx)
    }

    pub fn active_streams(&self) -> Vec<ActiveStreamInfo> {
        let guard = self.inner.streams.lock().unwrap();
        let mut list: Vec<ActiveStreamInfo> = guard
            .values()
            .map(|a| {
                let (src, host, res) = a.cur_meta.read().unwrap().clone();
                ActiveStreamInfo {
                    key: a.key.clone(),
                    name: a.name.clone(),
                    backend_index: a.cur_idx.load(Ordering::Relaxed) + 1,
                    backend_total: a.backend_total.load(Ordering::Relaxed),
                    backend_src: src,
                    backend_host: host,
                    res,
                    viewers: a.viewers.load(Ordering::Relaxed),
                    switches: a.switches.load(Ordering::Relaxed),
                    uptime_s: a.started_at.elapsed().as_secs(),
                }
            })
            .collect();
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

            let outcome = self.stream_one_backend(&channel, backend, idx, &active).await;

            if active.viewers.load(Ordering::SeqCst) == 0 {
                idle_since = Some(Instant::now());
                tokio::time::sleep(Duration::from_millis(400)).await;
                if active.viewers.load(Ordering::SeqCst) == 0 {
                    continue;
                }
            }

            match outcome {
                BackendExit::ManualSwitch => {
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
        info!("stream [{}] «{}»: остановлен (нет зрителей)", channel.key, channel.name);
    }

    async fn stream_one_backend(
        &self,
        _channel: &Channel,
        backend: &ChannelBackend,
        _idx: usize,
        active: &Arc<ActiveChannel>,
    ) -> BackendExit {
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
            .arg("+genpts+discardcorrupt")
            .arg("-rw_timeout")
            .arg("5500000")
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
            return BackendExit::Failed("spawn ffmpeg failed");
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
                    return BackendExit::IdleStop;
                }
            } else {
                zero_viewers_since = None;
            }

            let wait_limit = if got_first_packet {
                Duration::from_millis(4500)
            } else {
                Duration::from_millis(6500)
            };

            tokio::select! {
                _ = active.switch_notify.notified() => {
                    let _ = child.kill().await;
                    return BackendExit::ManualSwitch;
                }
                read_res = tokio::time::timeout(wait_limit, stdout.read(&mut raw_buf)) => {
                    match read_res {
                        Ok(Ok(0)) => {
                            let _ = child.kill().await;
                            return BackendExit::Failed("EOF");
                        }
                        Ok(Ok(n)) => {
                            carry.extend_from_slice(&raw_buf[..n]);
                            // Синхронизация по первому байту 0x47 с шагом 188 байт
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
                            return BackendExit::Failed("read error");
                        }
                        Err(_) => {
                            let _ = child.kill().await;
                            return BackendExit::Failed(if got_first_packet {
                                "stall timeout 4.5s"
                            } else {
                                "startup timeout 6.5s"
                            });
                        }
                    }
                }
            }
        }
    }
}

enum BackendExit {
    ManualSwitch,
    IdleStop,
    Failed(&'static str),
}

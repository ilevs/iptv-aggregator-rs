//! `iptv-rs` — единый бинарь self-hosted IPTV-агрегатора:
//!   * HTTP/Web/HDHomeRun сервер (`:9191` и `:9192` одновременно, без логинов);
//!   * Live MPEG-TS стриминг-прокси с быстрым failover посреди матча;
//!   * 4-ступенчатый валидатор потоков (tokio HLS + FFmpeg NVDEC PPM + нативный CV + libtesseract FFI);
//!   * Потоковый сборщик и фильтр XMLTV EPG;
//!   * Встроенный планировщик (`merge` 1ч, `telegram` 1ч, `extractor` 6ч, `epg` 12ч) + CLI-подкоманды.

mod categories;
mod cluster;
mod epg;
mod hls_checker;
mod m3u;
mod models;
mod proxy;
mod publish;
mod sources;
mod validator;
mod web;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use regex::Regex;
use tracing::{error, info};

use crate::categories::reclassify_cached_channels;
use crate::cluster::{run_extractor, run_merge};
use crate::epg::{has_epg_output, run_epg_grab};
use crate::models::{load_aliases_cfg, load_sources_cfg, read_json_or, Channel, EnvConfig};
use crate::publish::run_publish;
use crate::sources::run_telegram_grab;
use crate::validator::{validate_pool, validate_stream, OcrPool};
use crate::web::{build_router, spawn_background_job, AppState};

#[tokio::main]
async fn main() {
    let filter = std::env::var("RUST_LOG")
        .or_else(|_| std::env::var("LOG_LEVEL"))
        .unwrap_or_else(|_| "info".to_string())
        .to_lowercase();
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new(filter))
        .with_target(false)
        .init();

    let env = EnvConfig::from_env();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let subcmd = args.first().map(|s| s.as_str()).unwrap_or("serve");

    match subcmd {
        "serve" => run_server(env).await,
        "merge" => {
            let force_cv = args.iter().any(|a| a == "--force-cv" || a == "--all");
            run_merge(&env, force_cv).await;
        }
        "epg" => {
            run_epg_grab(&env).await;
        }
        "extractor" => {
            run_extractor(&env).await;
        }
        "telegram" => {
            run_telegram_grab(&env).await;
        }
        "publish" => {
            if let Err(e) = run_publish(&env).await {
                error!("publish: {e}");
                std::process::exit(1);
            }
        }
        "validate" => {
            let code = cli_validate(&env, &args[1..]).await;
            std::process::exit(code);
        }
        other => {
            eprintln!(
                "Неизвестная команда: {other}\nИспользование: iptv-rs [serve | merge [--force-cv] | epg | extractor | telegram | publish | validate --url <URL> | validate --pattern <REGEX>]"
            );
            std::process::exit(2);
        }
    }
}

async fn run_server(env: EnvConfig) {
    let mut initial: Vec<Channel> =
        read_json_or(&env.out_dir.join("channels.json"), Vec::new());

    let aliases = load_aliases_cfg(&env.config_dir);
    if reclassify_cached_channels(&mut initial, &aliases, &env) {
        info!(
            "iptv-rs старт: перекластеризованы категории и диапазоны номеров ({} каналов)",
            initial.len()
        );
    }
    initial.sort_by_key(|c| c.number.unwrap_or(u32::MAX));

    let active_cnt = initial.iter().filter(|c| !c.backends.is_empty()).count();
    let total_b: usize = initial.iter().map(|c| c.backends.len()).sum();
    info!(
        "iptv-rs старт: загружено из кэша {} живых каналов ({} бэкендов)",
        active_cnt, total_b
    );

    let ports = env.listen_ports.clone();
    let state = AppState::new(env, initial);

    // Фоновый планировщик:
    //   - первый старт: если каналов нет -> сразу merge+epg; если нет epg.xml.gz -> сразу epg
    //   - каждый 1 ч: telegram + merge
    //   - каждые 6 ч: extractor + merge
    //   - каждые 12 ч: epg
    {
        let st = state.clone();
        tokio::spawn(async move {
            let empty_boot = st.channels.read().await.is_empty();
            if empty_boot {
                spawn_background_job(st.clone(), "merge");
            } else if !has_epg_output(&st.env.out_dir) {
                spawn_background_job(st.clone(), "epg");
            }
        });
    }
    {
        let st = state.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval_at(
                tokio::time::Instant::now() + Duration::from_secs(3600),
                Duration::from_secs(3600),
            );
            loop {
                ticker.tick().await;
                spawn_background_job(st.clone(), "merge");
            }
        });
    }
    {
        let st = state.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval_at(
                tokio::time::Instant::now() + Duration::from_secs(6 * 3600),
                Duration::from_secs(6 * 3600),
            );
            loop {
                ticker.tick().await;
                spawn_background_job(st.clone(), "extractor");
            }
        });
    }
    {
        let st = state.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval_at(
                tokio::time::Instant::now() + Duration::from_secs(12 * 3600),
                Duration::from_secs(12 * 3600),
            );
            loop {
                ticker.tick().await;
                spawn_background_job(st.clone(), "epg");
            }
        });
    }

    let app = build_router(state);
    let mut join_set = tokio::task::JoinSet::new();

    for port in ports {
        let addr = SocketAddr::from(([0, 0, 0, 0], port));
        match tokio::net::TcpListener::bind(addr).await {
            Ok(listener) => {
                info!("HTTP/HDHR/Proxy сервер слушает http://{addr}");
                let router = app.clone();
                join_set.spawn(async move {
                    if let Err(e) = axum::serve(listener, router).await {
                        error!("ошибка HTTP-сервера на {addr}: {e}");
                    }
                });
            }
            Err(e) => {
                error!("не удалось занять порт {addr}: {e}");
                std::process::exit(1);
            }
        }
    }

    while join_set.join_next().await.is_some() {}
}

async fn cli_validate(env: &EnvConfig, args: &[String]) -> i32 {
    let mut url = String::new();
    let mut ua = String::new();
    let mut referer = String::new();
    let mut pattern = String::new();
    let mut force_all = false;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--url" if i + 1 < args.len() => {
                url = args[i + 1].clone();
                i += 2;
            }
            "--ua" if i + 1 < args.len() => {
                ua = args[i + 1].clone();
                i += 2;
            }
            "--referer" if i + 1 < args.len() => {
                referer = args[i + 1].clone();
                i += 2;
            }
            "--pattern" if i + 1 < args.len() => {
                pattern = args[i + 1].clone();
                i += 2;
            }
            "--all" | "--force" => {
                force_all = true;
                i += 1;
            }
            _ => i += 1,
        }
    }

    if !url.is_empty() {
        let mut hdr = BTreeMap::new();
        if !ua.is_empty() {
            hdr.insert("User-Agent".to_string(), ua);
        }
        if !referer.is_empty() {
            hdr.insert("Referer".to_string(), referer);
        }
        let pool = OcrPool::new(1);
        let res = validate_stream(&url, &hdr, &env.default_ua, None, 3.2, 13.0, true, pool).await;
        println!("{}", serde_json::to_string_pretty(&res).unwrap_or_default());
        return if res.ok { 0 } else { 1 };
    }

    let channels: Vec<Channel> = read_json_or(&env.out_dir.join("channels.json"), Vec::new());
    if channels.is_empty() {
        eprintln!("channels.json пуст — сначала запустите iptv-rs merge");
        return 2;
    }

    if !pattern.is_empty() {
        let Ok(rx) = Regex::new(&format!("(?i){pattern}")) else {
            eprintln!("некорректный regex: {pattern}");
            return 2;
        };
        let mut selected = Vec::new();
        for ch in &channels {
            if rx.is_match(&ch.name) || rx.is_match(&ch.key) {
                for b in &ch.backends {
                    selected.push((ch.name.clone(), b.url.clone(), b.headers.clone()));
                }
            }
        }
        if selected.is_empty() {
            eprintln!("по шаблону «{pattern}» каналов не найдено");
            return 1;
        }
        let pool = OcrPool::new(3);
        let sem = Arc::new(tokio::sync::Semaphore::new(6));
        let mut handles = Vec::new();
        for (name, u, hdr) in selected {
            let sem_c = sem.clone();
            let pool_c = pool.clone();
            let def_ua = env.default_ua.clone();
            handles.push(tokio::spawn(async move {
                let _p = sem_c.acquire().await;
                let r = validate_stream(&u, &hdr, &def_ua, None, 3.0, 12.0, true, pool_c).await;
                (name, u, r)
            }));
        }
        println!(
            "{:<26} | {:<13} | {:<15} | {:<15} | ПРИЧИНА / URL",
            "КАНАЛ", "СТАТУС", "ВИДЕО", "ДВИЖ/ФОН"
        );
        println!("{}", "-".repeat(130));
        let mut ok_n = 0usize;
        let mut total_n = 0usize;
        for h in handles {
            if let Ok((name, u, r)) = h.await {
                total_n += 1;
                if r.ok {
                    ok_n += 1;
                }
                let vid = if r.width > 0 {
                    format!("{}x{}@{}", r.width, r.height, r.fps as u32)
                } else {
                    "-".to_string()
                };
                let mv = format!("m={:.1} bg={}%", r.motion_mad, (r.top2_bg * 100.0) as u32);
                let st = if r.ok {
                    "OK".to_string()
                } else {
                    r.kind.to_uppercase()
                };
                let tail = if r.ok {
                    u.chars().take(64).collect::<String>()
                } else {
                    format!("{} | {}", r.reason, u.chars().take(45).collect::<String>())
                };
                let nm_short: String = name.chars().take(26).collect();
                println!("{nm_short:<26} | {st:<13} | {vid:<15} | {mv:<15} | {tail}");
            }
        }
        println!("\nИтого прошли CV+OCR: {ok_n} из {total_n}");
        return if ok_n > 0 { 0 } else { 1 };
    }

    let cfg = load_sources_cfg(&env.config_dir);
    let mut items = Vec::new();
    for ch in &channels {
        for b in &ch.backends {
            items.push((b.url.clone(), b.headers.clone(), ch.is_virtual));
        }
    }
    validate_pool(items, &cfg, env, force_all).await;
    0
}

//! Автопубликация статических плейлистов (`playlist.m3u`, `merged.m3u`), телепрограммы
//! (`epg.xml.gz`, `epg.xml`) и витрины (`index.html`) в ветку `gh-pages` (GitHub Pages).
//!
//! Особенности:
//!   * Всегда создаёт **одиночный orphan-коммит** (без родителей) во временном каталоге в RAM (`/dev/shm`),
//!     поэтому размер репозитория на GitHub никогда не растёт от ежечасных обновлений `epg.xml.gz`.
//!   * Никогда не включает локальный `PUBLIC_BASE_URL` или внутренние LAN-адреса в публикуемые файлы:
//!     `url-tvg` и `x-tvg-url` переписываются на публичный HTTPS-адрес GitHub Pages.
//!   * Для потоков, требующих кастомный `User-Agent` / `Referer` / `Origin`, записывает и `#EXTVLCOPT:`
//!     (Televizo, TiviMate, VLC, Kodi), и `#EXTHTTP:` (`ottplay-android`), чтобы спасённые CDN-потоки
//!     открывались напрямую с внешних CDN без участия домашнего прокси.
//!   * Поддерживает как repo-scoped SSH Deploy Key (`GH_PAGES_DEPLOY_KEY`), так и Fine-Grained PAT (`GH_PAGES_TOKEN`).

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Instant;

use flate2::read::MultiGzDecoder;
use serde_json::{json, Value};
use tokio::process::Command;
use tracing::{error, info, warn};

use crate::categories::CANONICAL_GROUPS;
use crate::m3u::format_entry;
use crate::models::{atomic_write, iso_now, read_json_or, write_json, Channel, EnvConfig};

fn format_direct_entry(
    title: &str,
    url: &str,
    attrs: &BTreeMap<String, String>,
    headers: &BTreeMap<String, String>,
) -> String {
    let base = format_entry(title, url, attrs, Some(headers), true);
    if headers.is_empty() {
        return base;
    }
    // Вставляем #EXTHTTP:{...} перед последней строкой (URL) для нативной поддержки в ottplay-android
    if let Ok(ext_http) = serde_json::to_string(headers) {
        if let Some((head_lines, last_url)) = base.rsplit_once('\n') {
            return format!("{head_lines}\n#EXTHTTP:{ext_http}\n{last_url}");
        }
    }
    base
}

fn render_static_playlists(channels: &[Channel], pages_url: &str) -> (String, String) {
    let epg_gz = format!("{pages_url}/epg.xml.gz");
    let epg_xml = format!("{pages_url}/epg.xml");
    let header = format!(
        "#EXTM3U x-tvg-url=\"{epg_gz},{epg_xml}\" url-tvg=\"{epg_gz}\"\n"
    );

    let mut single_out = String::with_capacity(channels.len() * 260 + 160);
    let mut merged_out = String::with_capacity(channels.len() * 420 + 160);
    single_out.push_str(&header);
    merged_out.push_str(&header);

    for ch in channels {
        if ch.backends.is_empty() {
            continue;
        }
        let tid = if ch.tvg_id.is_empty() {
            ch.number
                .map(|n| format!("chno-{n}"))
                .unwrap_or_else(|| ch.key.clone())
        } else {
            ch.tvg_id.clone()
        };

        // 1. playlist.m3u — 1 канал = лучший проверенный прямой бэкенд (backends[0])
        let b0 = &ch.backends[0];
        let mut attrs0 = BTreeMap::new();
        attrs0.insert("tvg-id".to_string(), tid.clone());
        attrs0.insert("tvg-name".to_string(), ch.name.clone());
        if !ch.logo.is_empty() {
            attrs0.insert("tvg-logo".to_string(), ch.logo.clone());
        }
        if let Some(num) = ch.number {
            attrs0.insert("tvg-chno".to_string(), num.to_string());
        }
        attrs0.insert("group-title".to_string(), ch.group.clone());
        let catchup_src = if !b0.catchup.is_empty() {
            &b0.catchup
        } else {
            &ch.catchup
        };
        for (k, v) in catchup_src {
            if !v.is_empty() {
                attrs0.insert(k.clone(), v.clone());
            }
        }
        single_out.push_str(&format_direct_entry(&ch.name, &b0.url, &attrs0, &b0.headers));
        single_out.push('\n');

        // 2. merged.m3u — все живые проверенные дубли канала подряд
        for (idx, b) in ch.backends.iter().enumerate() {
            let mut attrs = BTreeMap::new();
            attrs.insert("tvg-id".to_string(), tid.clone());
            attrs.insert("tvg-name".to_string(), ch.name.clone());
            if !ch.logo.is_empty() {
                attrs.insert("tvg-logo".to_string(), ch.logo.clone());
            }
            if let Some(num) = ch.number {
                attrs.insert("tvg-chno".to_string(), num.to_string());
            }
            attrs.insert("group-title".to_string(), ch.group.clone());
            for (k, v) in &b.catchup {
                if !v.is_empty() {
                    attrs.insert(k.clone(), v.clone());
                }
            }
            attrs.insert("x-prio".to_string(), (idx + 1).to_string());
            if !b.res.is_empty() {
                attrs.insert("x-res".to_string(), b.res.clone());
            }
            merged_out.push_str(&format_direct_entry(&ch.name, &b.url, &attrs, &b.headers));
            merged_out.push('\n');
        }
    }

    (single_out, merged_out)
}

fn html_esc(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn render_pages_index_html(
    pages_url: &str,
    repo: &str,
    updated_at: &str,
    channels_cnt: usize,
    backends_cnt: usize,
    epg_progs: u64,
    group_counts: &[(String, usize)],
) -> String {
    let rows_html: String = group_counts
        .iter()
        .map(|(g, cnt)| {
            format!(
                "<tr><td>{}</td><td style=\"text-align:right;font-family:ui-monospace,monospace\">{}</td></tr>",
                html_esc(g),
                cnt
            )
        })
        .collect::<Vec<_>>()
        .join("\n");

    let playlist_url = format!("{pages_url}/playlist.m3u");
    let merged_url = format!("{pages_url}/merged.m3u");
    let epg_gz_url = format!("{pages_url}/epg.xml.gz");
    let epg_xml_url = format!("{pages_url}/epg.xml");
    let repo_url = format!("https://github.com/{repo}");

    format!(
        r#"<!DOCTYPE html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>IPTV Плейлист и EPG — автообновление iptv-rs</title>
<style>
  :root {{
    --bg:#0b0f17; --panel:#131a26; --border:#222d40; --text:#e6edf7; --muted:#8b9bb4; --accent:#3b82f6; --ok:#10b981;
  }}
  * {{ box-sizing:border-box; }}
  body {{ margin:0; font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif; background:var(--bg); color:var(--text); line-height:1.5; }}
  .wrap {{ max-width:920px; margin:0 auto; padding:28px 18px 48px; }}
  h1 {{ margin:0 0 6px; font-size:24px; }}
  .sub {{ color:var(--muted); font-size:14px; margin-bottom:20px; }}
  .cards {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(180px,1fr)); gap:12px; margin-bottom:22px; }}
  .card {{ background:var(--panel); border:1px solid var(--border); border-radius:10px; padding:14px; }}
  .card .lbl {{ font-size:12px; color:var(--muted); }}
  .card .val {{ font-size:24px; font-weight:700; margin-top:4px; color:#6ee7b7; }}
  .box {{ background:var(--panel); border:1px solid var(--border); border-radius:10px; padding:16px; margin-bottom:16px; }}
  .box h2 {{ margin:0 0 10px; font-size:16px; }}
  .url-row {{ display:flex; gap:8px; align-items:center; margin:8px 0 12px; flex-wrap:wrap; }}
  code {{ flex:1; min-width:240px; background:#0b0f17; border:1px solid var(--border); padding:8px 11px; border-radius:7px; font-family:ui-monospace,monospace; font-size:13px; color:#93c5fd; word-break:break-all; }}
  button {{ background:#1d4ed8; color:#fff; border:1px solid #2563eb; padding:8px 14px; border-radius:7px; font-size:13px; cursor:pointer; }}
  button:hover {{ background:#2563eb; }}
  table {{ width:100%; border-collapse:collapse; font-size:13.5px; }}
  td, th {{ padding:7px 10px; border-bottom:1px solid var(--border); text-align:left; }}
  th {{ color:var(--muted); font-size:12px; text-transform:uppercase; }}
  a {{ color:#93c5fd; text-decoration:none; }}
  a:hover {{ text-decoration:underline; }}
</style>
</head>
<body>
<div class="wrap">
  <h1>IPTV Плейлист &amp; Телепрограмма (iptv-rs)</h1>
  <div class="sub">Автоматическая проверка потоков (HTTP/HLS + FFmpeg NVDEC + CV + Tesseract OCR) · обновлено: <strong>{updated}</strong> · <a href="{repo_url}" target="_blank">Исходный код на GitHub</a></div>

  <div class="cards">
    <div class="card"><div class="lbl">Живых каналов</div><div class="val">{channels_cnt}</div></div>
    <div class="card"><div class="lbl">Проверенных потоков</div><div class="val">{backends_cnt}</div></div>
    <div class="card"><div class="lbl">Категорий</div><div class="val">{cats_cnt}</div></div>
    <div class="card"><div class="lbl">Передач в телегиде</div><div class="val">{epg_progs}</div></div>
  </div>

  <div class="box">
    <h2>Ссылки для плееров (Televizo, TiviMate, OTT-play Android, VLC)</h2>
    <div style="font-size:13px;color:var(--muted)">Основной плейлист (1 канал = лучший проверенный поток в максимальном разрешении, EPG уже вшит в заголовок):</div>
    <div class="url-row"><code id="u1">{playlist_url}</code><button onclick="cp('u1',this)">Копировать</button></div>

    <div style="font-size:13px;color:var(--muted)">Телепрограмма XMLTV с описаниями и жанрами (сжатая <code>.xml.gz</code> и распакованная <code>.xml</code>):</div>
    <div class="url-row"><code id="u2">{epg_gz_url}</code><button onclick="cp('u2',this)">Копировать .gz</button></div>
    <div class="url-row"><code id="u3">{epg_xml_url}</code><button onclick="cp('u3',this)">Копировать .xml</button></div>

    <div style="font-size:13px;color:var(--muted)">Полный пул со всеми резервными дублями и метками архива <code>catchup</code>:</div>
    <div class="url-row"><code id="u4">{merged_url}</code><button onclick="cp('u4',this)">Копировать</button></div>
  </div>

  <div class="box">
    <h2>Категории каналов</h2>
    <table>
      <thead><tr><th>Категория</th><th style="text-align:right">Каналов</th></tr></thead>
      <tbody>{rows_html}</tbody>
    </table>
  </div>
</div>
<script>
function cp(id, btn) {{
  navigator.clipboard.writeText(document.getElementById(id).textContent);
  const old = btn.textContent; btn.textContent = 'Скопировано ✓';
  setTimeout(() => btn.textContent = old, 1400);
}}
</script>
</body>
</html>
"#,
        updated = html_esc(updated_at),
        repo_url = html_esc(&repo_url),
        channels_cnt = channels_cnt,
        backends_cnt = backends_cnt,
        cats_cnt = group_counts.len(),
        epg_progs = epg_progs,
        playlist_url = html_esc(&playlist_url),
        epg_gz_url = html_esc(&epg_gz_url),
        epg_xml_url = html_esc(&epg_xml_url),
        merged_url = html_esc(&merged_url),
        rows_html = rows_html,
    )
}

async fn run_git(
    cwd: &Path,
    args: &[&str],
    ssh_cmd: Option<&str>,
) -> Result<(), String> {
    let mut cmd = Command::new("git");
    cmd.current_dir(cwd)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(s) = ssh_cmd {
        cmd.env("GIT_SSH_COMMAND", s);
    }
    let out = cmd.output().await.map_err(|e| format!("git exec: {e}"))?;
    if out.status.success() {
        Ok(())
    } else {
        let err = String::from_utf8_lossy(&out.stderr);
        // Никогда не выводим токены, если они были в URL
        let safe_err = err
            .lines()
            .map(|l| {
                if let Some(idx) = l.find("x-access-token:") {
                    format!("{}x-access-token:***", &l[..idx])
                } else {
                    l.to_string()
                }
            })
            .collect::<Vec<_>>()
            .join("; ");
        Err(format!("git {} failed: {safe_err}", args.first().unwrap_or(&"")))
    }
}

pub async fn run_publish(env: &EnvConfig) -> Result<(), String> {
    if !env.gh_pages_enabled() {
        return Err("публикация GitHub Pages не настроена (задайте GH_PAGES_REPO и GH_PAGES_DEPLOY_KEY или GH_PAGES_TOKEN)".to_string());
    }
    let t0 = Instant::now();
    let repo = env.gh_pages_repo.trim();
    let branch = if env.gh_pages_branch.is_empty() {
        "gh-pages"
    } else {
        env.gh_pages_branch.as_str()
    };
    let pages_url = env.resolved_gh_pages_url();

    let channels: Vec<Channel> = read_json_or(&env.out_dir.join("channels.json"), Vec::new());
    let live_channels: Vec<Channel> = channels
        .into_iter()
        .filter_map(|mut c| {
            // Никогда не публикуем приватные пользовательские XTREAM_SOURCES (secret=true -> src="xtream1..N")
            c.backends.retain(|b| !b.src.starts_with("xtream"));
            if c.backends.is_empty() {
                None
            } else {
                Some(c)
            }
        })
        .collect();
    if live_channels.is_empty() {
        return Err("channels.json пуст — нечего публиковать".to_string());
    }

    let work_dir = if Path::new("/dev/shm").exists() {
        PathBuf::from("/dev/shm/iptv_ghpages")
    } else {
        std::env::temp_dir().join("iptv_ghpages")
    };
    let _ = fs::remove_dir_all(&work_dir);
    crate::models::trim_heap();
    fs::create_dir_all(&work_dir).map_err(|e| format!("mkdir work_dir: {e}"))?;

    let status_res = (|| -> Result<(usize, usize, u64), String> {
        let (single_m3u, merged_m3u) = render_static_playlists(&live_channels, &pages_url);
        let backends_cnt: usize = live_channels.iter().map(|c| c.backends.len()).sum();

        fs::write(work_dir.join(".nojekyll"), b"").map_err(|e| e.to_string())?;
        fs::write(work_dir.join("playlist.m3u"), single_m3u.as_bytes()).map_err(|e| e.to_string())?;
        fs::write(work_dir.join("merged.m3u"), merged_m3u.as_bytes()).map_err(|e| e.to_string())?;

        // Копируем epg.xml.gz и распаковываем epg.xml для 100% совместимости со всеми плеерами
        let epg_src = env.out_dir.join("epg.xml.gz");
        if epg_src.exists() {
            fs::copy(&epg_src, work_dir.join("epg.xml.gz")).map_err(|e| e.to_string())?;
            let fin = File::open(&epg_src).map_err(|e| e.to_string())?;
            let mut dec = MultiGzDecoder::new(BufReader::with_capacity(128 * 1024, fin));
            let mut fout =
                BufWriter::with_capacity(128 * 1024, File::create(work_dir.join("epg.xml")).map_err(|e| e.to_string())?);
            std::io::copy(&mut dec, &mut fout).map_err(|e| e.to_string())?;
            fout.flush().map_err(|e| e.to_string())?;
        }

        let epg_st: Value = read_json_or(&env.out_dir.join("epg_status.json"), json!({}));
        let epg_progs = epg_st
            .get("programmes")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let local_st: Value = read_json_or(&env.out_dir.join("status.json"), json!({}));
        let cv_rej = local_st
            .get("cv_rejected_urls")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);

        let mut counts_map: BTreeMap<String, usize> = BTreeMap::new();
        for c in &live_channels {
            *counts_map.entry(c.group.clone()).or_insert(0) += 1;
        }
        let mut ordered_groups: Vec<(String, usize)> = Vec::new();
        for &(g, _, _) in CANONICAL_GROUPS {
            if let Some(cnt) = counts_map.remove(g) {
                ordered_groups.push((g.to_string(), cnt));
            }
        }
        for (g, cnt) in counts_map {
            ordered_groups.push((g, cnt));
        }

        let now_str = iso_now();
        let pub_status = json!({
            "generated_at": now_str,
            "channels": live_channels.len(),
            "backends": backends_cnt,
            "cv_rejected_urls": cv_rej,
            "epg_programmes": epg_progs,
            "groups": ordered_groups.iter().map(|(g, n)| (g.clone(), json!(n))).collect::<serde_json::Map<String, Value>>(),
        });
        fs::write(
            work_dir.join("status.json"),
            serde_json::to_vec_pretty(&pub_status).unwrap_or_default(),
        )
        .map_err(|e| e.to_string())?;

        let html = render_pages_index_html(
            &pages_url,
            repo,
            &now_str,
            live_channels.len(),
            backends_cnt,
            epg_progs,
            &ordered_groups,
        );
        fs::write(work_dir.join("index.html"), html.as_bytes()).map_err(|e| e.to_string())?;
        Ok((live_channels.len(), backends_cnt, epg_progs))
    })();

    let (ch_cnt, bk_cnt, epg_progs) = match status_res {
        Ok(v) => v,
        Err(e) => {
            let _ = fs::remove_dir_all(&work_dir);
    crate::models::trim_heap();
            return Err(e);
        }
    };

    let (remote_url, ssh_cmd) = if !env.gh_pages_deploy_key.is_empty() {
        let key_path = &env.gh_pages_deploy_key;
        if !Path::new(key_path).exists() {
            let _ = fs::remove_dir_all(&work_dir);
    crate::models::trim_heap();
            return Err(format!("SSH deploy key не найден: {key_path}"));
        }
        let known_hosts = env.state_dir.join("github_known_hosts");
        (
            format!("git@github.com:{repo}.git"),
            Some(format!(
                "ssh -i {key_path} -o IdentitiesOnly=yes -o UserKnownHostsFile={} -o StrictHostKeyChecking=accept-new -o BatchMode=yes -o ConnectTimeout=15",
                known_hosts.display()
            )),
        )
    } else {
        (
            format!(
                "https://x-access-token:{}@github.com/{repo}.git",
                env.gh_pages_token
            ),
            None,
        )
    };

    let commit_msg = format!(
        "Автообновление плейлиста ({ch_cnt} каналов, {bk_cnt} потоков, {})",
        iso_now()
    );
    let push_spec = format!("HEAD:{branch}");
    let ssh_ref = ssh_cmd.as_deref();

    let git_res = async {
        run_git(&work_dir, &["init", "-q", "-b", branch], ssh_ref).await?;
        run_git(&work_dir, &["config", "user.name", "iptv-rs[bot]"], ssh_ref).await?;
        run_git(
            &work_dir,
            &[
                "config",
                "user.email",
                "41898282+github-actions[bot]@users.noreply.github.com",
            ],
            ssh_ref,
        )
        .await?;
        run_git(&work_dir, &["add", "-A"], ssh_ref).await?;
        run_git(&work_dir, &["commit", "-q", "-m", &commit_msg], ssh_ref).await?;
        run_git(
            &work_dir,
            &["push", "-q", "--force", &remote_url, &push_spec],
            ssh_ref,
        )
        .await?;
        Ok::<(), String>(())
    }
    .await;

    let _ = fs::remove_dir_all(&work_dir);
    crate::models::trim_heap();

    match git_res {
        Ok(()) => {
            let elapsed = t0.elapsed().as_secs_f64();
            info!(
                "GitHub Pages опубликован: {pages_url}/playlist.m3u ({ch_cnt} каналов, {bk_cnt} потоков, EPG {epg_progs}) за {elapsed:.1} с"
            );
            let _ = write_json(
                &env.state_dir.join("publish_status.json"),
                &json!({
                    "ok": true,
                    "published_at": iso_now(),
                    "url": pages_url,
                    "playlist_url": format!("{pages_url}/playlist.m3u"),
                    "epg_url": format!("{pages_url}/epg.xml.gz"),
                    "channels": ch_cnt,
                    "backends": bk_cnt,
                    "duration_s": (elapsed * 10.0).round() / 10.0,
                }),
            );
            Ok(())
        }
        Err(err) => {
            error!("ошибка публикации GitHub Pages: {err}");
            let _ = atomic_write(
                &env.state_dir.join("publish_status.json"),
                serde_json::to_vec_pretty(&json!({
                    "ok": false,
                    "published_at": iso_now(),
                    "url": pages_url,
                    "error": err,
                }))
                .unwrap_or_default()
                .as_slice(),
            );
            warn!("проверьте права deploy key / токена на ветку {branch}");
            Err(err)
        }
    }
}

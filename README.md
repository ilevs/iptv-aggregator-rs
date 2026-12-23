# iptv-aggregator-rs (`iptv-rs`)

Self-hosted IPTV-агрегатор в **одном Rust-бинаре (`~7.5 МБ`)** с 4-ступенчатой валидацией видеопотоков (асинхронный HLS/AES-128 чекер → FFmpeg NVDEC/CPU → нативный Rust CV → двуязычный OCR через C-FFI `libtesseract.so.5`), автоматической склейкой дублей, потоковой фильтрацией XMLTV EPG, эмуляцией тюнера HDHomeRun для Jellyfin DVR и встроенным live MPEG-TS failover-прокси.

Работает в одном контейнере **полностью без логинов**, потребляя **~16–20 МБ RAM** в простое.

---

## Зачем это нужно

В публичных M3U-плейлистах до 60% ссылок либо мертвы, либо отдают HTTP 200 и валидные `.ts`-сегменты, внутри которых вместо эфира крутится видео-заглушка (*«Канал недоступен в этом плеере»*, *«Телеканал недоступен в вашем регионе»*, *«Wink ещё не показывает видео на этой территории»*, цветные полосы ГЦП, чёрный экран или конечный VOD-ролик `#EXT-X-ENDLIST`).

`iptv-rs` решает эту проблему автоматически:
1. **Собирает 25+ независимых источников** (GitHub raw, версионированные файлы через GitHub Contents API `highest_version`, Gist, `iptv-org` JSON API, health-verified агрегаторы `autom3u` и `m3u.su` (`axenov.dev`), `loganettv`, зеркало Wink `ferdinand-II/playlist` (HLS + открытый MPEG-DASH `.mpd` с отсевом Widevine/CENC DRM без ключей), автосборщик бесплатных RU/CIS Xtream-панелей `iptvregion.eu.org` через `player_api.php` с canary-проверкой гео-блока и лимитом `1 поток на аккаунт`, публичные веб-превью Telegram `t.me/s/<канал>` и приватные Xtream Codes панели).
2. **Спасает заблокированные CDN-потоки:** если сервер на стандартный `User-Agent` отдаёт HTTP `403` или редирект на ролик-заглушку (`stub:`), чекер автоматически перебирает профили `Chrome`, `Chrome + Referer`, `WINK`, `SmartTV`, `okhttp` и запоминает рабочие заголовки за конкретным бэкендом.
3. **Декодирует реальные кадры и читает текст на экране (`CV + OCR`):** отбраковывает битые потоки, `audio_only`, чёрные/однотонные экраны, настроечные таблицы SMPTE/EBU, зависшие энкодеры (`64-bit dHash`) и текстовые заглушки на русском и английском языках.
4. **Склеивает 5–15 живых дублей в один канал** и ранжирует их по реальному разрешению, FPS и наличию звука (`1080p50` → `1080p25` → `720p` → `SD`).
5. **Умная категоризация каналов и программы передач (`categories.rs` + `epg.rs`):** жёстко отсекает 18+/NSFW потоки, классифицирует каналы по названию, справочнику `iptv-org` и источникам в **14 чистых категорий** с выделенными диапазонами номеров (`1..22` главные, `100..199` Спорт, `250..549` Кино и сериалы, `550..649` Новости, …, `1800..1999` Часовые пояса) и обогащает полный XMLTV EPG (`<desc>`, `<year>`) жанровыми тегами `<category>` (`Фильм / Movie`, `Сериал / Series`, `Спорт / Sports`, `Новости / News`, `Детям / Kids`) для цветовой сетки и фильтров в Jellyfin, Televizo и `ottplay-android`.
6. **Автофолбэк упавшего потока посреди матча:** двухрежимный стриминг-прокси отдаёт **in-memory Live HLS** (`/hls/<key>/index.m3u8` из `/dev/shm` со сквозным `#EXT-X-MEDIA-SEQUENCE` и `#EXT-X-DISCONTINUITY` для `ottplay-android`, TiviMate, Televizo, Safari/iOS и SmartTV) и **непрерывный MPEG-TS** (`/proxy/ts/stream/<key>` с выравниванием по 188 байт `0x47` для HDHomeRun в Jellyfin DVR).

---

## Архитектура

```
                  ┌────────────────────── ИСТОЧНИКИ ПЛЕЙЛИСТОВ (публичные, без логина) ──────────────────────┐
                  │ GitHub raw / API: Free-TV, LsMacox*, ngrch, m1trashka, iptvru*(ver), blackbird, smolnp*  │
                  │ iptv-org: streams/ru.m3u, countries/ru.m3u, JSON API (channels.json + streams.json)      │
                  │ autom3u, spheres0*, akatsuki*, gist*, bylie (catchup), t.me/s/<канал>, XTREAM_SOURCES    │
                  └────────────────────────────────────────────┬─────────────────────────────────────────────┘
                                                               │ HTTPS
 ┌──────────────────────────────────────── контейнер iptv-rs (единый бинарь ~7.5 МБ) ────────────────────────────────────────┐
 │                                                             ▼                                                             │
 │  ┌─────────────────────────────────────── Встроенный tokio-планировщик ────────────────────────────────────────────────┐  │
 │  │  • Каждый 1 ч: telegram + merge                                                                                     │  │
 │  │      1) Этап 1 (hls_checker.rs): 64 потока tokio + reqwest, per-host circuit-breaker, отсев VOD/ENDLIST и stub-URL, │  │
 │  │         проверка 16-байтных ключей AES-128 и синхробайта 0x47, автоподбор User-Agent / Referer.                     │  │
 │  │      2) Этап 2 (validator.rs): FFmpeg (-hwaccel cuda при наличии GPU NVIDIA, иначе CPU) -> сырой PPM pipe в ОЗУ.    │  │
 │  │      3) Этап 3 (нативный Rust CV, 0 МБ OpenCV): детекторы чёрного/однотонного экрана, полос ГЦП (SMPTE 7 / EBU 8),  │  │
 │  │         межкадрового движения motion_mad, 64-битного dHash (в т.ч. зависания между прогонами) и энтропии фона.      │  │
 │  │      4) Этап 4 (C-FFI libtesseract.so.5 rus+eng, PSM 11): пул из 3 движков в RAM, сдвоенный холст 1080px (8x8 CLAHE │  │
 │  │         + чистый Otsu по инверсии), словарь промо/QR-заставок и кросс-канальный dHash-детектор общих заглушек.      │  │
 │  │      5) Кластеризация (cluster.rs): DSU только по живым потокам + закреплённые кнопки 1..22.                        │  │
 │  │  • Каждые 6 ч: extractor — глубокий поиск дублей закреплённых каналов с проверкой движения #EXT-X-MEDIA-SEQUENCE.   │  │
 │  │  • Каждые 12 ч: epg (epg.rs) — потоковая фильтрация XMLTV (quick-xml + flate2, ~3 с и <30 МБ RAM).                  │  │
 │  └──────────────────────────────────────────────────────────┬──────────────────────────────────────────────────────────┘  │
 │                                                             ▼                                                             │
 │  ┌────────────────────────────────── Axum HTTP + HDHomeRun + Live MPEG-TS Proxy (:9191 и :9192) ───────────────────────┐  │
 │  │  • Общий кольцевой буфер broadcast<Bytes> на активный канал (мультикаст для нескольких зрителей)                    │  │
 │  │  • Выравнивание чанков строго по 188-байтным пакетам MPEG-TS (0x47) + проброс индивидуальных UA / Referer / Origin  │  │
 │  │  • Автофолбэк за ~4.5 с при обрыве/зависании апстрима + 10-минутный штраф упавшему бэкенду + авто-стоп через 3 с    │  │
 │  │  • Web UI без логина (/) + /output/m3u + /output/epg + /merged.m3u + /hdhr/* + /api/trigger/* + /healthz            │  │
 │  └──────────────────┬───────────────────────────────────────┬───────────────────────────────────────┬──────────────────┘  │
 └─────────────────────┼───────────────────────────────────────┼───────────────────────────────────────┼─────────────────────┘
                       │ /output/m3u + /output/epg             │ /hdhr + /output/epg                   │ /merged.m3u (catchup)
                       ▼                                       ▼                                       ▼
             TiviMate / Televizo                       Jellyfin Live TV & DVR                  VLC / IINA / PotPlayer
```

---

## Быстрый старт

```bash
git clone https://github.com/ilevs/iptv-aggregator-rs.git
cd iptv-aggregator-rs
cp .env.example .env
# При необходимости укажите внешний IP сервера в PUBLIC_BASE_URL внутри .env
docker compose up -d --build
```

При первом запуске `iptv-rs` сам скачает источники, проверит потоки, соберёт XMLTV EPG и начнёт раздачу на портах `:9191` и `:9192`.

### Аппаратное ускорение на GPU NVIDIA (опционально)

Если на хосте установлен `nvidia-container-toolkit`, `iptv-rs` автоматически обнаруживает `/dev/nvidia0` и декодирует проверочные видеокадры аппаратным чипом `NVDEC` (`ffmpeg -hwaccel cuda`) с автоматическим фолбэком на CPU для нестандартных форматов. Для включения создайте локальный `docker-compose.override.yml` (он добавлен в `.gitignore`):

```yaml
services:
  iptv:
    runtime: nvidia
```

---

## Эндпоинты (без логинов)

Замените `<SERVER_IP>` на IP-адрес вашего сервера в локальной сети или VPN:

| Эндпоинт | Назначение |
|---|---|
| `http://<SERVER_IP>:9191/` | Веб-панель: статус, поиск каналов, активные стримы, ручное переключение бэкендов и запуск задач |
| `http://<SERVER_IP>:9191/output/m3u` | **Основной плейлист для TiviMate / Televizo** (1 канал = 1 строка через failover-прокси, логотипы, кнопки `1..22` и `100+`) |
| `http://<SERVER_IP>:9191/output/epg` | **Телепрограмма XMLTV** (потоковая распаковка; сжатая версия доступна на `/epg.xml.gz`) |
| `http://<SERVER_IP>:9191/hdhr` | **Эмуляция тюнера HDHomeRun** (`discover.json`, `lineup.json`, `device.xml`, 16 тюнеров) для **Jellyfin Live TV & DVR** |
| `http://<SERVER_IP>:9191/merged.m3u` | Прямой плейлист всех живых дублей с `#EXTVLCOPT` (`User-Agent`/`Referer`) и архивом `catchup-*` |
| `http://<SERVER_IP>:9191/channel/<key>.m3u` | Индивидуальный плейлист всех живых бэкендов выбранного канала (например `/channel/match-premier.m3u`) |
| `http://<SERVER_IP>:9191/status.json` | Полная телеметрия сборки, источников, активных зрителей и расхода RAM (`rss_mb`) |
| `http://<SERVER_IP>:9191/cv_report.json` | Отчёт CV+OCR валидатора с примерами отбракованных видео-заглушек и распознанным текстом |
| `http://<SERVER_IP>:9191/healthz` | Быстрый healthcheck контейнера |

---

## Подключение плееров и медиасервера

### TiviMate / Televizo / Open OTT Play
1. Добавить плейлист (M3U URL): `http://<SERVER_IP>:9191/output/m3u` (каждый канал отдаётся как `/hls/<key>/index.m3u8` с полными заголовками CORS и Private Network Access).
2. Телепрограмма (EPG URL): подхватывается автоматически из заголовка `url-tvg` (`http://<SERVER_IP>:9191/output/epg`).

### Jellyfin Live TV & DVR
* Вручную: *Dashboard → Live TV → Tuner Devices → Add → HDHomeRun* → `http://<SERVER_IP>:9191/hdhr`; *TV Guide Data Providers → Add → XMLTV* → `http://<SERVER_IP>:9191/output/epg`.
* Или автоматически скриптом:
  ```bash
  JF_USER=admin JF_PASSWORD=your_password python3 scripts/jellyfin_livetv.py \
    --jellyfin http://127.0.0.1:8096 --iptv http://<SERVER_IP>:9191
  ```

---

## Бесплатная публикация плейлиста в интернет (GitHub Pages)

Чтобы смотреть проверенный плейлист вне домашней сети (на даче, в поездке, с телефона или поделиться ссылкой) **без открытия домашних портов и без нагрузки на домашний аплинк**, `iptv-rs` умеет автоматически публиковать статическую витрину в ветку `gh-pages` после каждого обновления каналов или телепрограммы (`merge` / `epg` / `extractor`):

* **Готовая публичная витрина:** https://ilevs.github.io/iptv-aggregator-rs/
* **Плейлист (1 канал = лучший проверенный HD-поток):** https://ilevs.github.io/iptv-aggregator-rs/playlist.m3u
* **Телепрограмма XMLTV (с описаниями и жанрами):** https://ilevs.github.io/iptv-aggregator-rs/epg.xml.gz (или `.../epg.xml`)
* **Полный пул со всеми резервными дублями и `catchup`:** https://ilevs.github.io/iptv-aggregator-rs/merged.m3u

Как это устроено:
1. В публикуемые файлы попадают только прямые проверенные CDN-потоки (со спасёнными заголовками `#EXTVLCOPT` для Televizo/TiviMate/VLC и `#EXTHTTP` для `ottplay-android`), а `url-tvg` автоматически указывает на GitHub Pages — локальные IP-адреса сервера никогда не попадают в публичный репозиторий.
2. Сборка выполняется в RAM (`/dev/shm/iptv_ghpages`) и пушится **одиночным orphan-коммитом** (`git push --force HEAD:gh-pages`), поэтому история Git не раздувается от ежечасных обновлений `epg.xml.gz`.
3. Для включения создайте SSH Deploy Key с правом записи только в ваш репозиторий и укажите в `.env`:
   ```dotenv
   GH_PAGES_REPO=owner/iptv-aggregator-rs
   GH_PAGES_DEPLOY_KEY=/data/state/gh_pages_ed25519
   ```
   Принудительная публикация вручную: `docker exec iptv-rs iptv-rs publish` или `curl -X POST http://127.0.0.1:9191/api/trigger/publish`.

---

## CLI и диагностика

Бинарь `iptv-rs` поддерживает прямые подкоманды для ручной диагностики и отладки валидатора:

```bash
# Диагностика одного URL (выводит полный JSON с метриками CV и распознанным текстом OCR)
docker exec iptv-rs iptv-rs validate --url "https://example.com/live/index.m3u8"

# Проверка всех бэкендов каналов по регулярному выражению с таблицей разрешений и движения
docker exec iptv-rs iptv-rs validate --pattern "^(Матч! Премьер|Матч ТВ|2x2)$"

# Запуск фоновых задач через HTTP API без остановки вещания
curl -X POST http://127.0.0.1:9191/api/trigger/merge
curl -X POST http://127.0.0.1:9191/api/trigger/epg
curl -X POST http://127.0.0.1:9191/api/trigger/extractor

# Принудительное переключение активного канала на следующий бэкенд посреди трансляции
curl -X POST http://127.0.0.1:9191/api/channels/match-tv/switch

# Внешний smoke-тест прямых ссылок из merged.m3u
./scripts/smoke_test.sh 'Матч|Первый' http://127.0.0.1:9191/merged.m3u
```

---

## Конфигурация

* [`config/sources.yml`](config/sources.yml) — список M3U/GitHub/Gist/iptv-org источников, фильтры нежелательных групп, таймауты HLS-чекера и параметры TTL-кэша CV+OCR валидатора (`cv_check`).
* [`config/aliases.yml`](config/aliases.yml) — закреплённые каналы кнопок `1..22` (`virtual_channels`: «Матч! Премьер», «Матч ТВ», федеральные каналы), их алиасы и регулярные выражения нормализации категорий.
* [`.env.example`](.env.example) — `PUBLIC_BASE_URL`, `EPG_URLS`, `XTREAM_SOURCES`, `TELEGRAM_CHANNELS`, `TELEGRAM_PROXY`, `GITHUB_TOKEN`, `HTTP_PROXY` / `HTTPS_PROXY`.

---

## Структура исходного кода

| Модуль | Описание |
|---|---|
| [`rust/src/main.rs`](rust/src/main.rs) | Точка входа, встроенный планировщик (`1ч` / `6ч` / `12ч`) и CLI-интерфейс |
| [`rust/src/models.rs`](rust/src/models.rs) | Конфигурация, структуры состояния, атомарная запись JSON и `malloc_trim` |
| [`rust/src/m3u.rs`](rust/src/m3u.rs) | Парсер и генератор M3U (`#EXTVLCOPT`, `#EXTHTTP`, `url\|...`, `catchup-*`), транслитерация и чистка гомоглифов |
| [`rust/src/sources.rs`](rust/src/sources.rs) | Загрузка источников (HTTP, GitHub API `highest_version`, Gist, `iptv-org`, `glob`, `t.me/s`) |
| [`rust/src/hls_checker.rs`](rust/src/hls_checker.rs) | Асинхронный HLS/MPEG-DASH чекер с per-host circuit-breaker, проверкой AES-128, отсевом DRM/CENC `.mpd` и спасением `User-Agent`/`Referer` |
| [`rust/src/validator.rs`](rust/src/validator.rs) | Декодирование PPM через FFmpeg, нативные CV-детекторы и пул движков `libtesseract.so.5` C-FFI (`PSM 11`, `8x8 CLAHE + Otsu`) |
| [`rust/src/categories.rs`](rust/src/categories.rs) | NSFW-фильтр, классификатор каналов по 14 категориям (с выделенными диапазонами номеров) и жанровый теггер передач |
| [`rust/src/cluster.rs`](rust/src/cluster.rs) | DSU-кластеризация живых потоков, кросс-канальный `dHash`-детектор промо-заглушек, ранжирование качества и `extractor` |
| [`rust/src/epg.rs`](rust/src/epg.rs) | Потоковый загрузчик и фильтр XMLTV (`quick-xml` + `flate2`, `ETag` / `Last-Modified`, обогащение `<category>`) |
| [`rust/src/proxy.rs`](rust/src/proxy.rs) | Двухрежимный стриминг-прокси (in-memory Live HLS `/dev/shm` + непрерывный 188-байтный MPEG-TS) с автофолбэком |
| [`rust/src/publish.rs`](rust/src/publish.rs) | Автопубликация статических `playlist.m3u`, `merged.m3u`, `epg.xml.gz` и витрины `index.html` в orphan-ветку `gh-pages` |
| [`rust/src/web.rs`](rust/src/web.rs), [`rust/src/ui.html`](rust/src/ui.html) | HTTP-сервер Axum, эмуляция HDHomeRun и веб-интерфейс |

---

## Лицензия

[MIT](LICENSE)

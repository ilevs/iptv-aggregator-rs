#!/usr/bin/env python3
"""Подключает iptv-rs к Jellyfin Live TV (идемпотентно):
  * тюнер HDHomeRun → http://<host>:9191/hdhr
  * XMLTV-гид       → http://<host>:9191/output/epg
  * запускает задачу «Refresh Guide».

Пример:
  JF_USER=admin JF_PASSWORD=secret python3 scripts/jellyfin_livetv.py \
      --jellyfin http://127.0.0.1:8096 --iptv http://127.0.0.1:9191
"""
import argparse
import json
import os
import sys
import urllib.request

ap = argparse.ArgumentParser(description="Привязка HDHomeRun и XMLTV iptv-rs к Jellyfin Live TV")
ap.add_argument("--jellyfin", default="http://127.0.0.1:8096", help="URL сервера Jellyfin")
ap.add_argument("--iptv", "--dispatcharr", dest="iptv", default="http://127.0.0.1:9191", help="URL сервера iptv-rs")
ap.add_argument("--user", default=os.environ.get("JF_USER", "admin"), help="Логин администратора Jellyfin")
ap.add_argument("--password", default=os.environ.get("JF_PASSWORD", ""), help="Пароль администратора Jellyfin (или JF_PASSWORD)")
args = ap.parse_args()

if not args.password:
    sys.exit("Укажите пароль администратора Jellyfin через переменную JF_PASSWORD или флаг --password")

AUTH = 'MediaBrowser Client="iptv-rs", Device="cli", DeviceId="iptv-rs-setup", Version="1.0"'
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def call(method, path, body=None, token=None):
    h = {"Content-Type": "application/json", "Authorization": AUTH + (f', Token="{token}"' if token else "")}
    req = urllib.request.Request(
        args.jellyfin.rstrip("/") + path,
        method=method,
        headers=h,
        data=json.dumps(body).encode() if body is not None else None,
    )
    with opener.open(req, timeout=60) as r:
        raw = r.read()
        return json.loads(raw) if raw and r.headers.get_content_type() == "application/json" else None


token = call("POST", "/Users/AuthenticateByName", {"Username": args.user, "Pw": args.password})["AccessToken"]
cfg = call("GET", "/System/Configuration/livetv", token=token)
base = args.iptv.rstrip("/")
hdhr = f"{base}/hdhr"
epg = f"{base}/output/epg"

if any(t.get("Url", "").rstrip("/") == hdhr for t in cfg.get("TunerHosts", [])):
    print("тюнер HDHomeRun уже подключён:", hdhr)
else:
    call(
        "POST",
        "/LiveTv/TunerHosts",
        {
            "Type": "hdhomerun",
            "Url": hdhr,
            "FriendlyName": "iptv-rs",
            "ImportFavoritesOnly": False,
            "AllowHWTranscoding": True,
            "EnableStreamLooping": False,
            "TunerCount": 0,
        },
        token,
    )
    print("добавлен тюнер HDHomeRun:", hdhr)

xmltv_categories = {
    "NewsCategories": ["news", "новости", "journalism", "current affairs"],
    "SportsCategories": ["sports", "спорт", "basketball", "baseball", "football", "hockey"],
    "KidsCategories": ["kids", "детям", "family", "children", "childrens", "disney"],
    "MovieCategories": ["movie", "фильм"],
}

existing_lp = next((p for p in cfg.get("ListingProviders", []) if p.get("Path") == epg), None)
if existing_lp:
    existing_lp.update(xmltv_categories)
    call("POST", "/System/Configuration/livetv", cfg, token)
    print("XMLTV уже подключён (категории жанров синхронизированы):", epg)
else:
    call(
        "POST",
        "/LiveTv/ListingProviders?validateListings=false&validateLogin=false",
        {"Type": "xmltv", "Path": epg, "EnableAllTuners": True, **xmltv_categories},
        token,
    )
    print("добавлен XMLTV:", epg)

for t in call("GET", "/ScheduledTasks?isHidden=false", token=token):
    if t.get("Key") == "RefreshGuide":
        call("POST", f"/ScheduledTasks/Running/{t['Id']}", token=token)
        print("запущено обновление гида")

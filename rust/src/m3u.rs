//! Парсер и генератор M3U, нормализация имён каналов, транслитерация и `tvg-id`.

use std::collections::{BTreeMap, HashSet};
use std::sync::OnceLock;

use regex::Regex;

use crate::models::{Channel, Entry};

pub const CATCHUP_KEYS: &[&str] = &[
    "catchup",
    "catchup-type",
    "catchup-days",
    "catchup-source",
    "timeshift",
    "tvg-rec",
];

const ATTR_ORDER: &[&str] = &[
    "tvg-id",
    "tvg-name",
    "tvg-logo",
    "tvg-chno",
    "group-title",
    "catchup",
    "catchup-type",
    "catchup-days",
    "catchup-source",
    "timeshift",
    "tvg-rec",
];

fn attr_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r#"([A-Za-z0-9_\-]+)="([^"]*)""#).unwrap())
}

fn quality_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\b(?:(?:f?hd|uhd|sd)\d{3,4}|hd|fhd|uhd|sd|hq|lq|4k|8k|hevc|h\.?26[45]|avc|\d{2,3}\s?fps|\d{3,4}[pi]|full\s?hd|ultra\s?hd|orig|original|backup|reserve|резерв|оригинал|geo-?blocked|not\s?24/7|v[1-9])\b",
        )
        .unwrap()
    })
}

fn timeshift_paren_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\(\s*([+-]\d{1,2})\s*\)").unwrap())
}

fn brackets_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"[\(\[\{][^\)\]\}]*[\)\]\}]").unwrap())
}

fn country_prefix_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)^\s*(?:vip\s+)?(?:[|┃\[(]\s*)?(?:ru|rus|by|kz|cis|eu\s*\|\s*ru(?:ssian?)?|euro\s*\|\s*ru(?:ssian?)?)\b\s*(?:[|┃\]):]+|\s+[-–—]+\s+)\s*(?:vip\s*[:|]\s*)?",
        )
        .unwrap()
    })
}

fn sskiy_typo_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?i)^sski[iy]\b").unwrap())
}

fn norm_header_name(k: &str) -> Option<&'static str> {
    match k.trim().to_ascii_lowercase().as_str() {
        "http-user-agent" | "user-agent" => Some("User-Agent"),
        "http-referrer" | "http-referer" | "referer" | "referrer" => Some("Referer"),
        "http-origin" | "origin" => Some("Origin"),
        _ => None,
    }
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex_str) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(val) = u8::from_str_radix(hex_str, 16) {
                    out.push(val);
                    i += 3;
                    continue;
                }
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

struct PendingEntry {
    name: String,
    attrs: BTreeMap<String, String>,
    headers: BTreeMap<String, String>,
}

/// Терпимый к мусору парсер M3U: `#EXTINF`, `#EXTVLCOPT`, `#EXTHTTP`, `#EXTGRP`, `url|User-Agent=...`
pub fn parse_m3u(text: &str, source: &str, priority: i32) -> (BTreeMap<String, String>, Vec<Entry>) {
    let mut header = BTreeMap::new();
    let mut entries = Vec::new();
    let mut cur: Option<PendingEntry> = None;
    let mut pending_headers: BTreeMap<String, String> = BTreeMap::new();

    for raw in text.lines() {
        let line = raw.trim().trim_start_matches('\u{feff}');
        if line.is_empty() {
            continue;
        }
        if line.starts_with("#EXTM3U") {
            for cap in attr_re().captures_iter(line) {
                header.insert(cap[1].to_ascii_lowercase(), cap[2].to_string());
            }
            continue;
        }
        if let Some(body) = line.strip_prefix("#EXTINF") {
            let mut attrs = BTreeMap::new();
            let mut last_end = 0;
            for m in attr_re().find_iter(body) {
                last_end = m.end();
                if let Some(cap) = attr_re().captures(m.as_str()) {
                    attrs.insert(cap[1].to_ascii_lowercase(), cap[2].trim().to_string());
                }
            }
            let rest = &body[last_end..];
            let mut name = if let Some((_, title)) = rest.split_once(',') {
                title.trim().to_string()
            } else {
                String::new()
            };
            if name.is_empty() {
                name = attrs.get("tvg-name").cloned().unwrap_or_default();
            }
            for &ck in CATCHUP_KEYS {
                if !attrs.contains_key(ck) {
                    if let Some(hv) = header.get(ck) {
                        attrs.insert(ck.to_string(), hv.clone());
                    }
                }
            }
            cur = Some(PendingEntry {
                name,
                attrs,
                headers: std::mem::take(&mut pending_headers),
            });
            continue;
        }
        if let Some(rest) = line.strip_prefix("#EXTVLCOPT:") {
            if let Some((k, v)) = rest.split_once('=') {
                if let Some(hn) = norm_header_name(k) {
                    let val = v.trim();
                    if !val.is_empty() {
                        match cur.as_mut() {
                            Some(c) => {
                                c.headers.insert(hn.to_string(), val.to_string());
                            }
                            None => {
                                pending_headers.insert(hn.to_string(), val.to_string());
                            }
                        }
                    }
                }
            }
            continue;
        }
        if let Some(rest) = line.strip_prefix("#EXTHTTP:") {
            if let Ok(serde_json::Value::Object(map)) = serde_json::from_str::<serde_json::Value>(rest) {
                for (k, v) in map {
                    if let Some(hn) = norm_header_name(&k) {
                        let vs = v.as_str().map(|s| s.to_string()).unwrap_or_else(|| v.to_string());
                        if !vs.trim().is_empty() {
                            match cur.as_mut() {
                                Some(c) => {
                                    c.headers.insert(hn.to_string(), vs.trim().to_string());
                                }
                                None => {
                                    pending_headers.insert(hn.to_string(), vs.trim().to_string());
                                }
                            }
                        }
                    }
                }
            }
            continue;
        }
        if let Some(rest) = line.strip_prefix("#EXTGRP:") {
            if let Some(c) = cur.as_mut() {
                if c.attrs.get("group-title").map(|s| s.is_empty()).unwrap_or(true) {
                    c.attrs.insert("group-title".to_string(), rest.trim().to_string());
                }
            }
            continue;
        }
        if line.starts_with('#') {
            continue;
        }
        let Some(mut c) = cur.take() else {
            continue;
        };
        let mut url = line.to_string();
        if let Some((u_part, h_part)) = line.split_once('|') {
            url = u_part.trim().to_string();
            for part in h_part.split('&') {
                if let Some((k, v)) = part.split_once('=') {
                    if let Some(hn) = norm_header_name(k) {
                        let dv = percent_decode(v.trim());
                        if !dv.is_empty() {
                            c.headers.insert(hn.to_string(), dv);
                        }
                    }
                }
            }
        }
        entries.push(Entry {
            name: c.name.trim().to_string(),
            url: url.trim().to_string(),
            attrs: c.attrs,
            headers: c.headers,
            source: source.to_string(),
            priority,
            sources: vec![source.to_string()],
        });
    }
    (header, entries)
}

fn sanitize_attr(v: &str) -> String {
    v.replace('"', "'")
        .replace(['\r', '\n'], " ")
        .trim()
        .to_string()
}

pub fn m3u_header(epg_urls: &[String]) -> String {
    let joined: Vec<&str> = epg_urls.iter().map(|s| s.as_str()).filter(|s| !s.is_empty()).collect();
    if joined.is_empty() {
        "#EXTM3U".to_string()
    } else {
        let epg = joined.join(",");
        format!(r#"#EXTM3U url-tvg="{epg}" x-tvg-url="{epg}""#)
    }
}

pub fn format_entry(
    name: &str,
    url: &str,
    attrs: &BTreeMap<String, String>,
    headers: Option<&BTreeMap<String, String>>,
    vlcopt: bool,
) -> String {
    let mut parts = Vec::new();
    let mut emitted = HashSet::new();
    for &k in ATTR_ORDER {
        if let Some(v) = attrs.get(k) {
            if !v.is_empty() {
                parts.push(format!(r#"{k}="{}""#, sanitize_attr(v)));
                emitted.insert(k);
            }
        }
    }
    for (k, v) in attrs {
        if !emitted.contains(k.as_str()) && !v.is_empty() {
            parts.push(format!(r#"{k}="{}""#, sanitize_attr(v)));
        }
    }
    let mut lines = Vec::with_capacity(5);
    if parts.is_empty() {
        lines.push(format!("#EXTINF:-1,{}", sanitize_attr(name)));
    } else {
        lines.push(format!("#EXTINF:-1 {},{}", parts.join(" "), sanitize_attr(name)));
    }
    if vlcopt {
        if let Some(h) = headers {
            if let Some(ua) = h.get("User-Agent").filter(|s| !s.is_empty()) {
                lines.push(format!("#EXTVLCOPT:http-user-agent={ua}"));
            }
            if let Some(rf) = h.get("Referer").filter(|s| !s.is_empty()) {
                lines.push(format!("#EXTVLCOPT:http-referrer={rf}"));
            }
            if let Some(or) = h.get("Origin").filter(|s| !s.is_empty()) {
                lines.push(format!("#EXTVLCOPT:http-origin={or}"));
            }
        }
    }
    lines.push(url.to_string());
    lines.join("\n")
}

pub fn encode_path_segment(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Генерирует чистовой плейлист `/output/m3u` (1 канал = 1 строка через встроенный HLS failover-прокси).
pub fn render_output_m3u(channels: &[Channel], base_url: &str) -> String {
    let epg_url = format!("{base_url}/output/epg");
    let mut out = String::with_capacity(channels.len() * 230 + 128);
    out.push_str(&format!(
        "#EXTM3U x-tvg-url=\"{epg_url}\" url-tvg=\"{epg_url}\"\n"
    ));
    for ch in channels {
        if ch.backends.is_empty() {
            continue;
        }
        let mut attrs = BTreeMap::new();
        let tid = if ch.tvg_id.is_empty() {
            ch.number
                .map(|n| format!("chno-{n}"))
                .unwrap_or_else(|| ch.key.clone())
        } else {
            ch.tvg_id.clone()
        };
        attrs.insert("tvg-id".to_string(), tid);
        attrs.insert("tvg-name".to_string(), ch.name.clone());
        if !ch.logo.is_empty() {
            attrs.insert("tvg-logo".to_string(), ch.logo.clone());
        }
        if let Some(num) = ch.number {
            attrs.insert("tvg-chno".to_string(), num.to_string());
        }
        attrs.insert("group-title".to_string(), ch.group.clone());
        let stream_url = format!(
            "{base_url}/hls/{}/index.m3u8",
            encode_path_segment(&ch.key)
        );
        out.push_str(&format_entry(&ch.name, &stream_url, &attrs, None, false));
        out.push('\n');
    }
    out
}

// ---------------------------------------------------------------------------
// Нормализация имён, гомоглифов и tvg-id
// ---------------------------------------------------------------------------

fn is_emoji(c: char) -> bool {
    let u = c as u32;
    (0x1F000..=0x1FFFF).contains(&u)
        || (0x2600..=0x27BF).contains(&u)
        || (0x2B00..=0x2BFF).contains(&u)
        || u == 0xFE0F
}

fn is_cyrillic_char(c: char) -> bool {
    matches!(c, 'а'..='я' | 'А'..='Я' | 'ё' | 'Ё')
}

pub fn has_cyrillic(s: &str) -> bool {
    s.chars().any(is_cyrillic_char)
}

fn map_homoglyph(c: char) -> char {
    match c {
        'a' => 'а',
        'e' => 'е',
        'o' => 'о',
        'p' => 'р',
        'c' => 'с',
        'x' => 'х',
        'y' => 'у',
        'K' => 'К',
        'M' => 'М',
        'T' => 'Т',
        'H' => 'Н',
        'B' => 'В',
        'A' => 'А',
        'E' => 'Е',
        'O' => 'О',
        'P' => 'Р',
        'C' => 'С',
        'X' => 'Х',
        other => other,
    }
}

/// Заменяет латинские буквы-двойники внутри преимущественно кириллических слов (важно и для OCR!).
pub fn fix_homoglyphs(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut word = String::new();

    let flush_word = |w: &mut String, dst: &mut String| {
        if w.is_empty() {
            return;
        }
        let total = w.chars().count();
        let cyr = w.chars().filter(|&c| is_cyrillic_char(c)).count();
        if cyr > 0 && cyr * 2 >= total {
            for ch in w.chars() {
                dst.push(map_homoglyph(ch));
            }
        } else {
            dst.push_str(w);
        }
        w.clear();
    };

    for ch in s.chars() {
        if ch.is_alphanumeric() || ch == '_' {
            word.push(ch);
        } else {
            flush_word(&mut word, &mut out);
            out.push(ch);
        }
    }
    flush_word(&mut word, &mut out);
    out
}

fn strip_emojis(s: &str) -> String {
    s.chars().map(|c| if is_emoji(c) { ' ' } else { c }).collect()
}

fn collapse_ws(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn digits_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\+?\d+").unwrap())
}

pub fn clean_display_name(name: &str) -> String {
    let s = strip_emojis(&fix_homoglyphs(name));
    let s = country_prefix_re().replace(&s, " ");
    let s = sskiy_typo_re().replace(s.trim_start(), "Русский");
    let s = timeshift_paren_re().replace_all(&s, " $1");
    let s = brackets_re().replace_all(&s, " ");
    let s = quality_re().replace_all(&s, " ");
    let s = collapse_ws(&s);
    let trimmed = s.trim_matches(|c: char| matches!(c, ' ' | '-' | '|' | '┃' | ':' | '•' | '·' | '.'));
    if trimmed.is_empty() {
        name.trim().to_string()
    } else {
        trimmed.to_string()
    }
}

fn translit_cyr(c: char) -> &'static str {
    match c {
        'а' => "a",
        'б' => "b",
        'в' => "v",
        'г' => "g",
        'д' => "d",
        'е' | 'ё' | 'э' | 'є' => "e",
        'ж' => "zh",
        'з' => "z",
        'и' | 'й' | 'ы' | 'і' | 'ї' => "i",
        'к' => "k",
        'л' => "l",
        'м' => "m",
        'н' => "n",
        'о' => "o",
        'п' => "p",
        'р' => "r",
        'с' => "s",
        'т' => "t",
        'у' | 'ў' => "u",
        'ф' => "f",
        'х' => "h",
        'ц' => "ts",
        'ч' => "ch",
        'ш' => "sh",
        'щ' => "sch",
        'ъ' | 'ь' => "",
        'ю' => "iu",
        'я' => "ia",
        'ґ' => "g",
        _ => "?",
    }
}

fn is_generic_key(s: &str) -> bool {
    matches!(
        s,
        "tv" | "tb"
            | "chanel"
            | "channel"
            | "live"
            | "news"
            | "sport"
            | "music"
            | "kino"
            | "radio"
            | "stream"
            | "test"
            | "euro"
            | "main"
            | "1"
            | "2"
    )
}

/// Нормализованный ключ канала: транслит кириллицы, сохранение других алфавитов и таймшифтов (`+4`).
pub fn name_key(name: &str) -> String {
    let mut fixed = fix_homoglyphs(name).to_lowercase().replace('ё', "е");
    // Склеиваем региональные дубли вида «Камчатка 1 | Камчатский край» <-> «Камчатка 1»,
    // если слева от «|» стоит собственное имя канала (не общее слово вроде «город» или «первый»)
    if let Some((left, _right)) = fixed.split_once('|') {
        let lt = left.trim();
        if lt.chars().count() >= 3
            && !matches!(
                lt,
                "ru" | "rus"
                    | "eu"
                    | "euro"
                    | "vip"
                    | "город"
                    | "город 24"
                    | "первый"
                    | "первый городской"
                    | "новое"
                    | "продвижение"
                    | "россия"
                    | "гтрк"
            )
        {
            fixed = lt.to_string();
        }
    }
    let s = strip_emojis(&fixed);
    let s = country_prefix_re().replace(&s, " ");
    let s = sskiy_typo_re().replace(s.trim_start(), "русский");
    let s = s
        .trim_start()
        .strip_prefix("смотрим 100%")
        .map(|rest| format!("100%{rest}"))
        .unwrap_or_else(|| s.into_owned());
    let s = timeshift_paren_re().replace_all(&s, " $1 ");
    let s = brackets_re().replace_all(&s, " ");
    let s = quality_re().replace_all(&s, " ");

    let mut tr = String::with_capacity(s.len() * 2);
    for ch in s.chars() {
        let rep = translit_cyr(ch);
        if rep != "?" {
            tr.push_str(rep);
        } else {
            tr.push(ch);
        }
    }
    let tr = quality_re().replace_all(&tr, " ");

    // Оставляем '+' только перед цифрой (+2, +4, +7), остальные неалфавитные символы -> пробел
    let chars: Vec<char> = tr.chars().collect();
    let mut cleaned = String::with_capacity(chars.len());
    for (idx, &ch) in chars.iter().enumerate() {
        if ch == '+' {
            if chars.get(idx + 1).map(|c| c.is_ascii_digit()).unwrap_or(false) {
                cleaned.push('+');
            } else {
                cleaned.push(' ');
            }
        } else if ch.is_alphanumeric() {
            cleaned.push(ch);
        } else {
            cleaned.push(' ');
        }
    }

    let mut norm = cleaned;
    for (a, b) in [
        ("kh", "h"),
        ("ks", "x"),
        ("ph", "f"),
        ("w", "v"),
        ("y", "i"),
        ("ie", "e"),
        ("j", "i"),
    ] {
        norm = norm.replace(a, b);
    }

    // Схлопываем повторяющиеся латинские буквы a..z (matchhh -> match)
    let mut dedup = String::with_capacity(norm.len());
    let mut prev: Option<char> = None;
    for ch in norm.chars() {
        if ch.is_ascii_lowercase() && prev == Some(ch) {
            continue;
        }
        dedup.push(ch);
        prev = Some(ch);
    }

    let res = collapse_ws(&dedup);
    if is_generic_key(&res) {
        String::new()
    } else {
        res
    }
}

pub fn norm_tvg_id(tvg_id: &str) -> String {
    let t = tvg_id.trim().to_lowercase();
    let base = t.split('@').next().unwrap_or("").trim();
    if base.is_empty()
        || matches!(base, "none" | "null" | "-" | "0" | "n/a")
        || base.chars().all(|c| c.is_ascii_digit())
    {
        String::new()
    } else {
        base.to_string()
    }
}

pub fn digits_sig(nk: &str) -> Vec<String> {
    digits_re()
        .find_iter(nk)
        .map(|m| m.as_str().to_string())
        .collect()
}

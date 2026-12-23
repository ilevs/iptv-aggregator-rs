//! Многофакторная классификация каналов и передач XMLTV EPG + диапазонная нумерация каналов.
//!
//! Решает две задачи одновременно:
//! 1. **Категории каналов (`group-title` в M3U и диапазоны номеров `GuideNumber` в Jellyfin HDHR):**
//!    - жёстко отсекает 18+/NSFW потоки (в т.ч. скрытые за тегами `GND` и `no_epg_xxx`),
//!    - игнорирует мусорные общие ярлыки источников (`GND`, `General`, `Russia`, `Общие`, `Undefined`),
//!    - комбинирует название канала, часовой пояс (`+1..+9`, `-1`), справочник `iptv-org` (`categories`,
//!      `country`, `is_nsfw`) и специфичные `group-title` живых источников в 14 чистых русскоязычных групп,
//!    - выделяет каждой группе собственный диапазон номеров (`100..199` Спорт, `250..549` Кино и сериалы,
//!      `550..649` Новости и т.д.), чтобы сетка Jellyfin Live TV была сгруппирована по жанрам.
//! 2. **Жанровая разметка самих передач (`<category>` внутри `<programme>` в XMLTV `/output/epg`):**
//!    - по заголовку (`х/ф`, `т/с`, `м/ф`, `д/ф`, спорт/новости), описанию (`<desc>`), году (`<year>`)
//!      и жанру канала проставляет русскую категорию (для Televizo / OTT-play / TiviMate) и стандартный
//!      англоязычный тег Jellyfin (`Movie`, `Series`, `Sports`, `News`, `Kids`, `Documentary`, `Music`, `Show`).

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::OnceLock;

use regex::Regex;

use crate::m3u::fix_homoglyphs;
use crate::models::{
    read_json_or, write_json, AliasesConfig, Channel, EnvConfig, IptvOrgChannel,
};

pub const CANONICAL_GROUPS: &[(&str, u32, u32)] = &[
    ("Спорт", 100, 199),
    ("Федеральные", 200, 249),
    ("Кино и сериалы", 250, 549),
    ("Новости", 550, 649),
    ("Познавательные", 650, 749),
    ("Развлекательные", 750, 849),
    ("Детские", 850, 949),
    ("Музыка", 950, 1049),
    ("Хобби и стиль", 1050, 1149),
    ("Религия", 1150, 1199),
    ("Региональные", 1200, 1649),
    ("СНГ и мир", 1650, 1749),
    ("Телемагазины", 1750, 1799),
    ("Часовые пояса", 1800, 1999),
];

pub fn group_rank(group: &str) -> usize {
    CANONICAL_GROUPS
        .iter()
        .position(|(g, _, _)| *g == group)
        .unwrap_or(CANONICAL_GROUPS.len())
}

pub fn group_number_range(group: &str) -> (u32, u32) {
    CANONICAL_GROUPS
        .iter()
        .find(|(g, _, _)| *g == group)
        .map(|(_, lo, hi)| (*lo, *hi))
        .unwrap_or((1650, 1749))
}

macro_rules! cached_re {
    ($fn_name:ident, $pat:expr) => {
        fn $fn_name() -> &'static Regex {
            static RE: OnceLock<Regex> = OnceLock::new();
            RE.get_or_init(|| Regex::new($pat).expect("invalid category regex"))
        }
    };
}

cached_re!(
    nsfw_re,
    r"(?i)(?:^|[^a-zа-яё0-9])(xxx|ххх|18\+|adult|взросл|porn|порно|эрот\w*|erot\w*|erox|brazzers|babes|dorcel|hustler|playboy|penthouse|redlight|vivid|reality\s*kings|passion\s*xxx|digital\s*desire|extasy|eropuls|fap|nude|шалун|русская\s*ночь|ночной\s*клуб|rouge\s*tv|miami\s*tv)(?:$|[^a-zа-яё0-9])"
);
cached_re!(
    generic_group_re,
    r"(?i)^(\s*|gnd\d*|general|общие|основные|эфирные|россия|russia|рф|ru|other|разное|прочие|undefined|uncategorized|unknown|tv|iptv|hd|4k.*|uhd.*)$"
);
cached_re!(
    timeshift_name_re,
    r"(?i)(?:^|\s|\()([+-][1-9]|мск\s*[+-]\s*[1-9]|msk\s*[+-]\s*[1-9])(?:\)|\s|$)"
);
cached_re!(
    timeshift_id_re,
    r"(?i)(?:@plus\d|@minus\d|[._-](?:plus|pl)[1-9](?:$|[^0-9])|\+[1-9]$)"
);
cached_re!(
    shop_re,
    r"(?i)(shopping|\bshop\b|ювелирочк|леомакс|leomax|телемагазин|витрина\s*тв|vitrina|top\s*shop|boutique)"
);
cached_re!(
    relig_re,
    r"(?i)(?:^|[^а-яёa-z0-9])(спас|союз|муз\s*союз|религ\w*|православ\w*|ислам\w*|islam\w*|мусульман\w*|хузур|al\s*sunnah|peace\s*tv|благая\s*весть|бог\s*благ|надежда|tbn|life\s*tv|три\s*ангела|слово\s*бож\w*|тео\s*тв)(?:$|[^а-яёa-z0-9])"
);
cached_re!(
    sport_strong_re,
    r"(?i)(спорт|sport|футбол|football|хоккей|hockey|\bкхл\b|\bkhl\b|eurosport|матч!?\s|матч\s*тв|match\s*tv|теннис|tennis|биатлон|баскетбол|волейбол|\bufc\b|\bmma\b|единоборств|боец|удар\b|старт\s*триумф|конный\s*мир|авто\s*плюс|extreme\s*sports|fight)"
);
cached_re!(
    sport_word_re,
    r"(?i)(?:^|[^а-яёa-z0-9])(бокс|box\s*tv|старт|матч)(?:$|[^а-яёa-z0-9])"
);
cached_re!(
    regional_re,
    r"(?i)(\|\s*[А-ЯЁA-Z]|област|край\b|краев|республик|губерни|город\s*24|санкт-петербург|^78\b|лен\s*тв\s*24|екатеринбург|новокузнецк|череповец|саратов|тольятти|краснодар|урал\s*24|щёлков|пенза|вологод|нальчик|кбр\b|тульск|ярослав|псков|марий\s*эл|мэтр\b|астрахан|камчат|отв-прим|приморь|сахалин|якут|татарстан|\bтнв\b|башкортостан|\bбст\b|учалы|кубань|дон\s*24|крым|севастопол|нижний\s*новгород|ннтв|волга\b|самар|воронеж|ростов|омск|томск|новосибирск|отс\b|иркутск|красноярск|енисей|тюмен|челябинск|отв\b|перм|рифей|брянск|курск|белгород|липецк|тамбов|рязан|калуг|твер|смоленск|мурманск|архангельск|коми|югра|ямал|чуваш|чебоксар|мордов|удмурт|алтай|катунь|бурят|ариг\s*ус|хакас|тыва|дагестан|ргвк|чечен|грозн|ингуш|осети|кабардин|адыге|калмык|ставропол|киров|костром|иванов|владимир|орёл|орлов|курган|оренбург|ульяновск|волгоград|забайкал|амур|хабаровск|губерния|магадан|чукот|биробиджан|телемикс|\bтвк\b|\bткр\b|\bнтс\b|четвёртый\s*канал|телеканал\s*86)"
);
cached_re!(
    kids_re,
    r"(?i)(детск\w*|kids|children|карусель|солнце|мульт\w*|cartoon|nickelodeon|nick\s*jr|disney|рыжий|смайл|baby|малыш|тиджи|tiji|gulli|(?:^|\s)о!(?:$|\s)|в\s*гостях\s*у\s*сказки|супергерои|анимац\w*|аниме|anime|для\s*всей\s*семьи|семейн\w*|уникум|радость\s*моя|лео\s*и\s*тиг|три\s*кота)"
);
cached_re!(
    music_re,
    r"(?i)(музык\w*|music|(?:^|[^а-яёa-z0-9])муз(?:$|[^а-яёa-z0-9])|ru\.?tv|bridge|шансон|жара|(?:^|[^а-яёa-z0-9])мтв(?:$|[^а-яёa-z0-9])|\bmtv\b|mezzo|europa\s*plus|европа\s*плюс|vh1|mcm|trace\s*urban|dance\s*hits|dance|rock\b|jazz|classic\s*music|radio\s*delta|city\s*tv|\btmf\b|1hd|1mus|blast\s*channel|ля-минор)"
);
cached_re!(
    news_re,
    r"(?i)(новост\w*|news|россия\s*24|рбк|известия|евроньюс|euronews|\bdw\b|deutsche\s*welle|bbc\s*world|cnn|cgtn(?:\s*русский|$)|france\s*24|al\s*jazeera|current\s*time|настоящее\s*время|tv\s*rain|дождь|вместе-рф|дума\s*тв|tv\s*brics|мир\s*24|беларусь\s*24|хабар\s*24|24\s*kz|360°?\s*новост|москва\s*24|конгресс|прнк)"
);
cached_re!(
    cis_world_re,
    r"(?i)(беларус|\bонт\b|ств\s*беларус|пинск|казах|qazaq|астана|ел\s*арна|армен|armenia|груз|imedi|\bformula\b|pirveli|азерб|azstar|baku|kanal\s*s|узбек|кыргыз|молдов|vocea\s*basarabiei|таджик|bahrain|albania|montreal|colmar|canal\s*8|tv3v|\binternational\b)"
);
cached_re!(
    hobby_re,
    r"(?i)(кухня|кулинар\w*|cook|вкус\b|шеф\b|еда\b|food|усадьб|usadba|загородн\w*|бобер|дом\s*и\s*стиль|охот[аник]\w*|рыбалк\w*|рыболов\w*|hunt|fish|авто\s*24|авто24|\bдрайв\b|\bdrive\b|оружие|fashion|мода|luxury|живи|здоровь\w*|зоопарк|zoopark|пёс\s*и\s*ко|питомц|travel|путешеств\w*|приключен\w*|adventure|открытый\s*мир|полет|авиа|яхт|relax|релакс|quadro|the\s*explorers|^home$|^world$|теледом)"
);
cached_re!(
    doc_re,
    r"(?i)(наука|science|истори\w*|history|природ\w*|nature|animal\s*planet|bbc\s*earth|cgtn\s*doc|viju\s*(?:history|nature|explore)|national\s*geographic|nat\s*geo|discovery|документ\w*|познавател\w*|просвещени\w*|россия\s*к|россия-к|культур\w*|знание|егэ|универ|univer|нано|nano|техно|\bт24\b|доктор|1med|медицин\w*|следствие\s*вели|криминал\w*|investigation|dateline|deadly\s*women|тайна|неизвестн\w*|terra|rtд|rtd|ртг|rtg|звезда\s*плюс|360°?\s*международ|министерство\s*идей|100%\s*факты|факты|аква)"
);
cached_re!(
    ent_re,
    r"(?i)(\bтнт\b|тнт\s*4|tnt|\bстс\b|стс\s*love|пятниц\w*|суббот\w*|\b2x2\b|\b2х2\b|домашни\w*|(?:^|\s)че!?(?:$|\s)|(?:^|\s)ю(?:$|\s)|квн|сарафан|юмор|ток-шоу|праздник|к\s*одному|100%\s*к\s*1|100%\s*(?:любовь|мужское|ток-шоу|праздник)|анекдот|rutube|калейдоскоп|клюква|твое\s*тв|твоё\s*тв|ты\s*супер|\btlc\b|магнат|развлек\w*)"
);
cached_re!(
    movie_re,
    r"(?i)(кино\w*|фильм\w*|film|movie|cinema|сериал\w*|series|мосфильм|дом\s*кино|русский\s*(?:роман|бестселлер|детектив|иллюзион)|иллюзион|феникс|любимое|родное|наше\s*новое|победа|ретро|вестерн\w*|нуар|боевик\w*|комеди\w*|ужас\w*|фантаст\w*|мистик\w*|детектив\w*|драма|мелодрам\w*|триллер\w*|шпионск\w*|ограблени\w*|голливуд\w*|классика|советск\w*|сваты|мистер\s*бин|бенни\s*хилл|осторожно\s*модерн|\bтв-?3\b|\btv-?3\b|hollywood|\bamc\b|paramount|sony|viju\s*tv1000|tv1000|amedia|start\s*air|start\s*world|нтв\s*(?:сериал|хит|право)|\bsci-?fi\b|^red$|^black$|100%\s*горького)"
);

// Регулярные выражения для жанровой классификации передач внутри XMLTV <programme>
cached_re!(
    prog_series_re,
    r"(?i)(^т/с\b|телесериал|\bсериал\b|многосерийн|ситком|докудрам|\b\d+\s*-?\s*я\s+сери[яи]|\bсезон\b)"
);
cached_re!(
    prog_kids_re,
    r"(?i)(^м/[фс]\b|мультфильм|мультсериал|анимацион|для\s+детей|детск\w+\s+(?:передач|программ|шоу)|сказк[аи]\b)"
);
cached_re!(
    prog_doc_re,
    r"(?i)(^д/[фс]\b|документальн|научно-популярн|познавательн\w+\s+(?:программ|передач|цикл)|историческ\w+\s+цикл|расследовани[ея]\b)"
);
cached_re!(
    prog_sport_re,
    r"(?i)(\bфутбол\b|\bхоккей\b|\bтеннис\b|\bбиатлон\b|\bбаскетбол\b|\bволейбол\b|(?:^|\s)бокс(?:\s|$|[.,:])|\bufc\b|\bmma\b|единоборств|формула-?1|автоспорт|\bрпл\b|\bкхл\b|\bнхл\b|\bнба\b|лига\s+чемпионов|чм-\d{4}|кубок\s+(?:мира|россии)|олимпиад|все\s+на\s+матч|прямая\s+трансляция.*(?:тур|матч|чемпионат|гран-при))"
);
cached_re!(
    prog_news_re,
    r"(?i)(^(?:новости|вести|время|сегодня|известия|события|итоги\s+дня|главное|экстренный\s+вызов|чп|обзор\s+прессы|бизнес|рынки)(?:\s|$|[.:!(])|информационн\w+\s+(?:программ|выпуск)|новости\s+дня)"
);
cached_re!(
    prog_movie_re,
    r"(?i)(^х/ф\b|художественн\w+\s+фильм|кинофильм|\b(?:триллер|боевик|мелодрама|комедия|драма|ужасы|фантастика|детектив|вестерн|приключенческ\w+\s+фильм|криминальн\w+\s+фильм)\b)"
);
cached_re!(
    prog_hobby_re,
    r"(?i)(кулинарн|рецепт|огород|сад\s+и|дача|охота|рыбалк|путешеств|автомобил|ремонт|интерьер)"
);
cached_re!(
    prog_show_re,
    r"(?i)(ток-шоу|реалити|юморист|стендап|stand-?up|\bквн\b|викторин|телеигр|концерт|музыкальн\w+\s+шоу|хит-парад)"
);

fn is_strict_federal_name(name: &str) -> bool {
    matches!(
        name.trim().to_lowercase().as_str(),
        "первый канал"
            | "россия 1"
            | "россия-1"
            | "нтв"
            | "пятый канал"
            | "тв центр"
            | "твц"
            | "рен тв"
            | "звезда"
            | "мир"
            | "отр"
    )
}

fn lookup_iptvorg<'a>(
    tvg_id: &str,
    db_lower: &'a HashMap<String, IptvOrgChannel>,
) -> Option<&'a IptvOrgChannel> {
    if tvg_id.is_empty() {
        return None;
    }
    let low = tvg_id.trim().to_lowercase();
    db_lower
        .get(&low)
        .or_else(|| low.split('@').next().and_then(|b| db_lower.get(b)))
}

fn map_iptvorg_category(cat: &str) -> Option<&'static str> {
    Some(match cat {
        "sports" => "Спорт",
        "news" | "business" | "legislative" | "weather" => "Новости",
        "movies" | "series" => "Кино и сериалы",
        "kids" | "animation" | "family" => "Детские",
        "music" => "Музыка",
        "documentary" | "science" | "education" | "culture" | "history" => "Познавательные",
        "travel" | "outdoor" | "cooking" | "auto" | "lifestyle" | "relax" => "Хобби и стиль",
        "shop" => "Телемагазины",
        "religious" => "Религия",
        "comedy" | "entertainment" => "Развлекательные",
        _ => return None,
    })
}

pub fn load_iptvorg_db_lower(cache_dir: &Path) -> HashMap<String, IptvOrgChannel> {
    let list: Vec<IptvOrgChannel> =
        read_json_or(&cache_dir.join("iptvorg_channels.json"), Vec::new());
    list.into_iter()
        .filter(|c| !c.id.is_empty())
        .map(|c| (c.id.to_lowercase(), c))
        .collect()
}

pub fn is_nsfw_channel(
    name: &str,
    tvg_id: &str,
    key: &str,
    raw_groups: &[&str],
    db_lower: &HashMap<String, IptvOrgChannel>,
) -> bool {
    if let Some(info) = lookup_iptvorg(tvg_id, db_lower) {
        if info.is_nsfw || info.categories.iter().any(|c| c == "xxx") {
            return true;
        }
    }
    if nsfw_re().is_match(name) || nsfw_re().is_match(tvg_id) || nsfw_re().is_match(key) {
        return true;
    }
    raw_groups.iter().any(|g| nsfw_re().is_match(g))
}

pub fn classify_channel_group(
    name: &str,
    tvg_id: &str,
    key: &str,
    vc_group: Option<&str>,
    raw_groups: &[&str],
    group_rules: &[(String, Regex)],
    db_lower: &HashMap<String, IptvOrgChannel>,
) -> String {
    // 1. Явная категория закреплённого виртуального канала (кнопки 1..22)
    if let Some(vg) = vc_group.filter(|s| !s.is_empty()) {
        return vg.to_string();
    }

    let fixed_name = fix_homoglyphs(name);

    // 2. Все часовые дубли (+1..+9, -1, МСК+...) — в отдельную группу «Часовые пояса»
    if timeshift_name_re().is_match(&fixed_name)
        || timeshift_id_re().is_match(tvg_id)
        || timeshift_id_re().is_match(key)
    {
        return "Часовые пояса".to_string();
    }

    // 3. Строгий список федеральных общероссийских эфирных каналов
    if is_strict_federal_name(&fixed_name) {
        return "Федеральные".to_string();
    }

    // 4. Высокоточные предметные правила по названию канала
    if shop_re().is_match(&fixed_name) {
        return "Телемагазины".to_string();
    }
    if relig_re().is_match(&fixed_name) {
        return "Религия".to_string();
    }
    if sport_strong_re().is_match(&fixed_name) {
        return "Спорт".to_string();
    }
    if regional_re().is_match(&fixed_name) {
        return "Региональные".to_string();
    }
    if sport_word_re().is_match(&fixed_name) {
        return "Спорт".to_string();
    }
    if kids_re().is_match(&fixed_name) {
        return "Детские".to_string();
    }
    if music_re().is_match(&fixed_name) {
        return "Музыка".to_string();
    }
    if news_re().is_match(&fixed_name) {
        return "Новости".to_string();
    }
    if hobby_re().is_match(&fixed_name) {
        return "Хобби и стиль".to_string();
    }
    if doc_re().is_match(&fixed_name) {
        return "Познавательные".to_string();
    }
    if ent_re().is_match(&fixed_name) {
        return "Развлекательные".to_string();
    }
    if movie_re().is_match(&fixed_name) {
        return "Кино и сериалы".to_string();
    }

    // 5. Официальный справочник iptv-org (categories и country)
    if let Some(info) = lookup_iptvorg(tvg_id, db_lower) {
        for cat in &info.categories {
            if let Some(mapped) = map_iptvorg_category(cat) {
                return mapped.to_string();
            }
        }
        if !info.country.is_empty() && !info.country.eq_ignore_ascii_case("RU") {
            return "СНГ и мир".to_string();
        }
    }

    if cis_world_re().is_match(&fixed_name) {
        return "СНГ и мир".to_string();
    }

    // 6. Голосование специфичных group-title из источников (с отбрасыванием общих ярлыков GND/General/Russia/Undefined)
    let mut votes: HashMap<String, usize> = HashMap::new();
    for &raw in raw_groups {
        let fg = fix_homoglyphs(raw);
        let trimmed = fg.trim();
        if generic_group_re().is_match(trimmed) {
            continue;
        }
        let mapped = map_raw_group_to_canonical(trimmed, group_rules);
        if let Some(canon) = mapped {
            // Не позволяем апстрим-ярлыкам раздувать «Федеральные» случайными каналами
            let safe = if canon == "Федеральные" {
                "Региональные".to_string()
            } else {
                canon
            };
            *votes.entry(safe).or_insert(0) += 1;
        }
    }

    if let Some((best, _)) = votes
        .into_iter()
        .max_by_key(|(g, cnt)| (*cnt, std::cmp::Reverse(group_rank(g))))
    {
        return best;
    }

    // 7. Финальный безопасный фолбэк (без Undefined / Разное / англоязычных микрогрупп)
    if fixed_name.chars().any(|c| matches!(c, 'а'..='я' | 'А'..='Я' | 'ё' | 'Ё')) {
        "Региональные".to_string()
    } else {
        "СНГ и мир".to_string()
    }
}

fn map_raw_group_to_canonical(raw: &str, group_rules: &[(String, Regex)]) -> Option<String> {
    for (name, rx) in group_rules {
        if rx.is_match(raw) {
            let normalized = match name.as_str() {
                "СНГ" | "Украина" | "International" => "СНГ и мир",
                "Хобби и увлечения" => "Хобби и стиль",
                "Общественные" => "Новости",
                other => other,
            };
            return Some(normalized.to_string());
        }
    }
    // Встроенные синонимы для нестандартных и эмодзи-групп источников
    let low = raw.to_lowercase();
    if low.contains("док") || low.contains("криминал") || low.contains("наук") {
        Some("Познавательные".to_string())
    } else if low.contains("дом и стиль")
        || low.contains("хобби")
        || low.contains("fashion")
        || low.contains("relax")
        || low.contains("кулин")
    {
        Some("Хобби и стиль".to_string())
    } else if low.contains("ислам") || low.contains("религ") {
        Some("Религия".to_string())
    } else if low.contains("обществ") {
        Some("Новости".to_string())
    } else if low.contains("снг") || low.contains("international") {
        Some("СНГ и мир".to_string())
    } else if CANONICAL_GROUPS.iter().any(|(g, _, _)| *g == raw) {
        Some(raw.to_string())
    } else {
        None
    }
}

/// Назначает каналам стабильные номера внутри выделенного диапазона их категории:
///   1..22 — закреплённые главные каналы,
///   100..199 — Спорт, 200..249 — Федеральные, 250..549 — Кино и сериалы,
///   550..649 — Новости, 650..749 — Познавательные, 750..849 — Развлекательные,
///   850..949 — Детские, 950..1049 — Музыка, 1050..1149 — Хобби и стиль,
///   1150..1199 — Религия, 1200..1649 — Региональные, 1650..1749 — СНГ и мир,
///   1750..1799 — Телемагазины, 1800..1999 — Часовые пояса.
pub fn assign_category_numbers(channels: &mut Vec<Channel>, env: &EnvConfig) {
    let num_path = env.state_dir.join("channel_numbers.json");
    let mut saved_numbers: HashMap<String, u32> = read_json_or(&num_path, HashMap::new());

    // Сначала закреплённые виртуальные каналы (1..22), остальные — по порядку категорий и алфавиту
    channels.sort_by(|a, b| {
        let a_pinned = a.is_virtual && a.number.map(|n| n < 100).unwrap_or(false);
        let b_pinned = b.is_virtual && b.number.map(|n| n < 100).unwrap_or(false);
        b_pinned
            .cmp(&a_pinned)
            .then_with(|| {
                if a_pinned && b_pinned {
                    a.number.cmp(&b.number)
                } else {
                    std::cmp::Ordering::Equal
                }
            })
            .then_with(|| group_rank(&a.group).cmp(&group_rank(&b.group)))
            .then_with(|| a.name.to_lowercase().cmp(&b.name.to_lowercase()))
    });

    let mut used_numbers: HashSet<u32> = HashSet::with_capacity(channels.len() + 32);

    // Фиксируем номера закреплённых виртуальных каналов (1..22)
    for ch in channels.iter_mut() {
        if ch.is_virtual {
            if let Some(n) = ch.number.filter(|&n| n > 0 && n < 100) {
                used_numbers.insert(n);
                saved_numbers.insert(ch.key.clone(), n);
                continue;
            }
        }
        ch.number = None;
    }

    // Сохраняем прежний номер канала, если он уже попадает в диапазон его категории
    for ch in channels.iter_mut() {
        if ch.number.is_some() {
            continue;
        }
        let (lo, hi) = group_number_range(&ch.group);
        if let Some(&old_no) = saved_numbers.get(&ch.key) {
            if old_no >= lo && old_no <= hi && !used_numbers.contains(&old_no) {
                ch.number = Some(old_no);
                used_numbers.insert(old_no);
            }
        }
    }

    // Назначаем свободные номера внутри диапазона категории (при переполнении — выше 2000)
    for ch in channels.iter_mut() {
        if ch.number.is_some() {
            continue;
        }
        let (lo, hi) = group_number_range(&ch.group);
        let mut cand = lo;
        while cand <= hi && used_numbers.contains(&cand) {
            cand += 1;
        }
        if cand > hi {
            cand = 2000;
            while used_numbers.contains(&cand) {
                cand += 1;
            }
        }
        ch.number = Some(cand);
        used_numbers.insert(cand);
        saved_numbers.insert(ch.key.clone(), cand);
    }

    let _ = write_json(&num_path, &saved_numbers);
    channels.sort_by_key(|c| c.number.unwrap_or(u32::MAX));
}

/// Мгновенная перекластеризация категорий и номеров уже собранного `channels.json` на старте сервера.
pub fn reclassify_cached_channels(
    channels: &mut Vec<Channel>,
    aliases: &AliasesConfig,
    env: &EnvConfig,
) -> bool {
    if channels.is_empty() {
        return false;
    }
    let db_lower = load_iptvorg_db_lower(&env.cache_dir);
    let group_rules: Vec<(String, Regex)> = aliases
        .groups
        .iter()
        .filter_map(|(g, rx)| Regex::new(rx).ok().map(|r| (g.clone(), r)))
        .collect();
    let vc_groups: HashMap<&str, &str> = aliases
        .virtual_channels
        .iter()
        .map(|v| (v.key.as_str(), v.group.as_str()))
        .collect();

    let before_len = channels.len();
    channels.retain(|ch| {
        let g_slice = [ch.group.as_str()];
        !is_nsfw_channel(&ch.name, &ch.tvg_id, &ch.key, &g_slice, &db_lower)
    });

    let mut changed = channels.len() != before_len;
    for ch in channels.iter_mut() {
        let vcg = if ch.is_virtual {
            vc_groups.get(ch.key.as_str()).copied()
        } else {
            None
        };
        let raw_slice = [ch.group.as_str()];
        let new_grp = classify_channel_group(
            &ch.name,
            &ch.tvg_id,
            &ch.key,
            vcg,
            &raw_slice,
            &group_rules,
            &db_lower,
        );
        if ch.group != new_grp {
            ch.group = new_grp;
            changed = true;
        }
    }

    let old_nums: Vec<Option<u32>> = channels.iter().map(|c| c.number).collect();
    assign_category_numbers(channels, env);
    let new_nums: Vec<Option<u32>> = channels.iter().map(|c| c.number).collect();
    if old_nums != new_nums {
        changed = true;
    }
    if changed {
        let _ = write_json(&env.out_dir.join("channels.json"), channels);
    }
    changed
}

/// Определяет жанр передачи XMLTV `(ru_genre, jellyfin_en_genre)` по заголовку, описанию, году и группе канала.
pub fn classify_programme_genre(
    title: &str,
    desc: &str,
    has_year: bool,
    channel_group: &str,
) -> (&'static str, &'static str) {
    let t = title.trim();
    let combined = if desc.is_empty() {
        t.to_string()
    } else {
        format!("{t} {desc}")
    };

    if channel_group == "Спорт" || prog_sport_re().is_match(t) {
        return ("Спорт", "Sports");
    }
    if channel_group == "Детские" || prog_kids_re().is_match(&combined) {
        return ("Детям", "Kids");
    }
    if prog_news_re().is_match(t)
        || (channel_group == "Новости"
            && !prog_doc_re().is_match(&combined)
            && !prog_movie_re().is_match(&combined))
    {
        return ("Новости", "News");
    }
    if prog_series_re().is_match(&combined) {
        return ("Сериал", "Series");
    }
    if prog_doc_re().is_match(&combined) {
        return ("Познавательное", "Documentary");
    }
    if prog_movie_re().is_match(&combined)
        || (has_year
            && desc.chars().count() > 40
            && !prog_show_re().is_match(&combined)
            && !prog_hobby_re().is_match(&combined))
    {
        return ("Фильм", "Movie");
    }
    if channel_group == "Музыка" {
        return ("Музыка", "Music");
    }
    if prog_hobby_re().is_match(&combined) || channel_group == "Хобби и стиль" {
        return ("Хобби и стиль", "Lifestyle");
    }
    if prog_show_re().is_match(&combined) {
        return ("Развлекательное", "Show");
    }

    match channel_group {
        "Познавательные" => ("Познавательное", "Documentary"),
        "Кино и сериалы" => ("Фильм", "Movie"),
        "Развлекательные" => ("Развлекательное", "Show"),
        _ => ("Телепередача", "General"),
    }
}

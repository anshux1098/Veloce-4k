use crate::config::RuntimeConfig;
use crate::config::user_prefs::UserPrefs;
use crate::model::{
    AudioCodec, Container, HdrFlags, MediaSource, MediaType, Resolution, SourceTier,
    StreamCandidate, TitleMeta, VideoCodec,
};
use regex::Regex;
use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

const MOVIE_MIN_1080P_BYTES: u64 = 900 * 1024 * 1024;
const EP_MIN_1080P_BYTES: u64 = 300 * 1024 * 1024;
const MOVIE_MIN_2160P_BYTES: u64 = 2500 * 1024 * 1024;
const EP_MIN_2160P_BYTES: u64 = 800 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AudioClass {
    English,
    EnglishDual,
    Original,
    Unknown,
    BlockedDub,
}

/// Zero-allocation single-pass ASCII tokenizer classifying stream audio language.
pub fn classify_audio(
    stream: &StreamCandidate,
    original_language: Option<&str>,
    blocked_tokens: &[String],
) -> AudioClass {
    let mut has_en = false;
    let mut has_blocked = false;
    let mut has_original = false;
    let orig_trimmed = original_language.map(str::trim).filter(|s| !s.is_empty());

    let mut check_text = |text: &str| {
        for tok in text
            .split(|c: char| !c.is_ascii_alphanumeric())
            .filter(|t| !t.is_empty())
        {
            if tok.eq_ignore_ascii_case("en")
                || tok.eq_ignore_ascii_case("eng")
                || tok.eq_ignore_ascii_case("english")
            {
                has_en = true;
            } else if tok.eq_ignore_ascii_case("original") {
                has_original = true;
            }
            if let Some(orig) = orig_trimmed {
                if tok.eq_ignore_ascii_case(orig) {
                    has_original = true;
                }
            }
            if blocked_tokens.iter().any(|b| tok.eq_ignore_ascii_case(b)) {
                has_blocked = true;
            }
        }
    };

    for lang in &stream.audio_languages {
        check_text(lang);
    }
    if let Some(ref fname) = stream.filename {
        check_text(fname);
    }

    if has_en && (stream.is_dual_audio || has_blocked) {
        AudioClass::EnglishDual
    } else if has_en {
        AudioClass::English
    } else if has_original {
        AudioClass::Original
    } else if has_blocked {
        AudioClass::BlockedDub
    } else {
        AudioClass::Unknown
    }
}

/// Parse rich release metadata (resolution, source tier, HDR/DV, codecs, channels, languages, size).
pub struct ParsedRelease {
    pub resolution: Resolution,
    pub source_tier: SourceTier,
    pub hdr: HdrFlags,
    pub video_codec: VideoCodec,
    pub audio_codec: AudioCodec,
    pub audio_channels: Option<String>,
    pub audio_languages: Vec<String>,
    pub is_dual_audio: bool,
    pub container: Container,
    pub size_bytes: Option<u64>,
}

pub fn parse_release(text: &str, url_hint: &str, explicit_size: Option<u64>) -> ParsedRelease {
    static RE_4K: OnceLock<Regex> = OnceLock::new();
    static RE_RES: OnceLock<Regex> = OnceLock::new();
    static RE_CH: OnceLock<Regex> = OnceLock::new();
    let re_4k = RE_4K.get_or_init(|| Regex::new(r"(?i)\b(2160p|4k|uhd)\b").unwrap());
    let re_res = RE_RES.get_or_init(|| Regex::new(r"(?i)\b(1440p|1080p|720p|480p)\b").unwrap());
    let re_ch = RE_CH.get_or_init(|| Regex::new(r"\b(7\.1|5\.1|2\.0)\b").unwrap());

    let lower = text.to_ascii_lowercase();
    let url_low = url_hint.to_ascii_lowercase();

    let resolution = if re_4k.is_match(&lower) || url_low.contains("/2160/") {
        Resolution::Uhd2160
    } else if let Some(cap) = re_res.captures(&lower) {
        match cap[1].to_ascii_lowercase().as_str() {
            "1440p" => Resolution::Qhd1440,
            "1080p" => Resolution::Fhd1080,
            "720p" => Resolution::Hd720,
            "480p" => Resolution::Sd480,
            _ => Resolution::Unknown,
        }
    } else if url_low.contains("/1080/") {
        Resolution::Fhd1080
    } else if url_low.contains("/720/") {
        Resolution::Hd720
    } else if url_low.contains("/480/") {
        Resolution::Sd480
    } else {
        Resolution::Unknown
    };

    let source_tier = if has_any_token(&lower, &["cam", "hdcam", "camrip", "hdts", "telesync", "telecine", "screener", "scr", "r5"]) {
        SourceTier::CamTs
    } else if lower.contains("remux") {
        SourceTier::Remux
    } else if has_any_token(&lower, &["bluray", "bdrip", "brrip", "blu-ray", "uhdrip"]) || lower.contains("blu-ray") {
        SourceTier::BluRay
    } else if lower.contains("web-dl") || lower.contains("webdl") || lower.contains("web.dl") {
        SourceTier::WebDl
    } else if lower.contains("webrip") || lower.contains("web-rip") {
        SourceTier::WebRip
    } else if lower.contains("hdtv") {
        SourceTier::Hdtv
    } else if url_low.contains(".m3u8") {
        SourceTier::Hls
    } else {
        SourceTier::Unknown
    };

    let dv = has_any_token(&lower, &["dv", "dovi"]) || lower.contains("dolby vision") || lower.contains("dolby.vision");
    let hdr10_plus = lower.contains("hdr10+") || lower.contains("hdr10plus") || lower.contains("hdr10.plus");
    let hdr10 = !hdr10_plus && (lower.contains("hdr10") || has_any_token(&lower, &["hdr"]));
    let hlg = has_any_token(&lower, &["hlg"]);

    let video_codec = if has_any_token(&lower, &["hevc", "x265", "h265"]) || lower.contains("h.265") {
        VideoCodec::Hevc
    } else if has_any_token(&lower, &["av1"]) {
        VideoCodec::Av1
    } else if has_any_token(&lower, &["avc", "x264", "h264"]) || lower.contains("h.264") {
        VideoCodec::Avc
    } else if lower.contains("vc-1") || has_any_token(&lower, &["vc1"]) {
        VideoCodec::Vc1
    } else {
        VideoCodec::Unknown
    };

    let has_atmos = lower.contains("atmos");
    let audio_codec = if lower.contains("truehd") && has_atmos {
        AudioCodec::TrueHdAtmos
    } else if lower.contains("dts-x") || lower.contains("dts:x") || lower.contains("dtsx") {
        AudioCodec::DtsX
    } else if lower.contains("truehd") {
        AudioCodec::TrueHd
    } else if lower.contains("dts-hd") || lower.contains("dtshd") || lower.contains("dts.hd") {
        AudioCodec::DtsHdMa
    } else if (lower.contains("eac3") || lower.contains("ddp") || lower.contains("dd+")) && has_atmos {
        AudioCodec::Eac3Atmos
    } else if lower.contains("eac3") || lower.contains("ddp") || lower.contains("dd+") {
        AudioCodec::Eac3
    } else if has_any_token(&lower, &["flac"]) {
        AudioCodec::Flac
    } else if has_any_token(&lower, &["dts"]) {
        AudioCodec::Dts
    } else if has_any_token(&lower, &["ac3", "dd5"]) || lower.contains("dd5.1") {
        AudioCodec::Ac3
    } else if has_any_token(&lower, &["opus"]) {
        AudioCodec::Opus
    } else if has_any_token(&lower, &["aac"]) {
        AudioCodec::Aac
    } else {
        AudioCodec::Unknown
    };

    let audio_channels = re_ch.captures(&lower).map(|c| c[1].to_string());
    let is_dual_audio = has_any_token(&lower, &["dual", "multi"]) || lower.contains("dual-audio") || lower.contains("dual.audio");

    let mut audio_languages = Vec::new();
    for (tok, label) in [
        ("english", "English"),
        ("eng", "English"),
        ("hindi", "Hindi"),
        ("tamil", "Tamil"),
        ("telugu", "Telugu"),
        ("french", "French"),
        ("german", "German"),
        ("spanish", "Spanish"),
        ("italian", "Italian"),
        ("portuguese", "Portuguese"),
        ("russian", "Russian"),
        ("japanese", "Japanese"),
        ("korean", "Korean"),
    ] {
        if has_any_token(&lower, &[tok]) && !audio_languages.iter().any(|l| l == label) {
            audio_languages.push(label.to_string());
        }
    }

    let container = if url_low.contains(".m3u8") {
        Container::Hls
    } else if url_low.contains(".mkv") || lower.contains(".mkv") || lower.contains(" mkv") {
        Container::Mkv
    } else if url_low.contains(".mp4") || lower.contains(".mp4") {
        Container::Mp4
    } else {
        Container::Unknown
    };

    let size_bytes = explicit_size.or_else(|| parse_human_size(text));

    ParsedRelease {
        resolution,
        source_tier,
        hdr: HdrFlags { dv, hdr10_plus, hdr10, hlg },
        video_codec,
        audio_codec,
        audio_channels,
        audio_languages,
        is_dual_audio,
        container,
        size_bytes,
    }
}

pub fn parse_human_size(text: &str) -> Option<u64> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| Regex::new(r"(?i)([0-9]+(?:\.[0-9]+)?)\s*(TB|TIB|GB|GIB|MB|MIB|KB)\b").unwrap());
    let caps = re.captures(text)?;
    let num: f64 = caps[1].parse().ok()?;
    if !num.is_finite() || num <= 0.0 {
        return None;
    }
    let mult = match caps[2].to_ascii_uppercase().as_str() {
        "TB" | "TIB" => 1024.0 * 1024.0 * 1024.0 * 1024.0,
        "GB" | "GIB" => 1024.0 * 1024.0 * 1024.0,
        "MB" | "MIB" => 1024.0 * 1024.0,
        "KB" => 1024.0,
        _ => 1.0,
    };
    Some((num * mult) as u64)
}

pub fn format_size_gb(bytes: u64) -> String {
    let gb = bytes as f64 / (1024.0 * 1024.0 * 1024.0);
    if gb >= 1.0 {
        format!("{gb:.2} GB")
    } else {
        let mb = bytes as f64 / (1024.0 * 1024.0);
        format!("{mb:.0} MB")
    }
}

fn has_any_token(lower: &str, needles: &[&str]) -> bool {
    lower
        .split(|c: char| !c.is_ascii_alphanumeric())
        .any(|t| !t.is_empty() && needles.contains(&t))
}

fn is_low_bitrate_fake(stream: &StreamCandidate, media_type: MediaType) -> bool {
    let Some(sz) = stream.file_size_bytes else {
        return false;
    };
    let is_movie = media_type == MediaType::Movie;
    match stream.resolution {
        Resolution::Uhd2160 => sz < if is_movie { MOVIE_MIN_2160P_BYTES } else { EP_MIN_2160P_BYTES },
        Resolution::Fhd1080 => sz < if is_movie { MOVIE_MIN_1080P_BYTES } else { EP_MIN_1080P_BYTES },
        _ => false,
    }
}

/// Desktop 4K scoring formula (ZERO 5 GB penalty; rewards Remux, DV/HDR10+, HEVC/AV1, TrueHD/DTS-HD/Atmos, MKV).
pub fn score_desktop_4k(stream: &StreamCandidate, audio_class: AudioClass) -> i32 {
    let mut score: i32 = match (stream.resolution, stream.source_tier) {
        (Resolution::Uhd2160, SourceTier::Remux) => 10_000,
        (Resolution::Uhd2160, SourceTier::BluRay) => 9_200,
        (Resolution::Uhd2160, SourceTier::WebDl) => 8_800,
        (Resolution::Uhd2160, _) => 8_300,
        (Resolution::Qhd1440, SourceTier::BluRay | SourceTier::WebDl) => 7_200,
        (Resolution::Qhd1440, _) => 7_000,
        (Resolution::Fhd1080, SourceTier::Remux) => 6_200,
        (Resolution::Fhd1080, SourceTier::BluRay) => 5_600,
        (Resolution::Fhd1080, SourceTier::WebDl) => 5_000,
        (Resolution::Fhd1080, _) => 4_500,
        (Resolution::Hd720, _) => 2_000,
        (Resolution::Sd480, _) => 500,
        (Resolution::Unknown, _) => 1_000,
    };

    // HDR bonus
    score += if stream.hdr.dv && stream.hdr.hdr10_plus {
        450
    } else if stream.hdr.dv && stream.hdr.hdr10 {
        400
    } else if stream.hdr.dv {
        380
    } else if stream.hdr.hdr10_plus {
        320
    } else if stream.hdr.hdr10 {
        220
    } else if stream.hdr.hlg {
        120
    } else {
        0
    };

    // Video codec
    score += match stream.video_codec {
        VideoCodec::Hevc => 180,
        VideoCodec::Av1 => 160,
        VideoCodec::Avc => 60,
        VideoCodec::Vc1 => 20,
        VideoCodec::Unknown => 0,
    };

    // Audio codec
    score += match stream.audio_codec {
        AudioCodec::TrueHdAtmos => 240,
        AudioCodec::DtsX => 220,
        AudioCodec::TrueHd => 200,
        AudioCodec::DtsHdMa => 190,
        AudioCodec::Eac3Atmos => 140,
        AudioCodec::Eac3 | AudioCodec::Flac => 100,
        AudioCodec::Dts | AudioCodec::Ac3 => 60,
        AudioCodec::Aac | AudioCodec::Opus => 20,
        AudioCodec::Unknown => 0,
    };

    // Container
    score += match stream.container {
        Container::Mkv => 80,
        Container::Mp4 => 40,
        Container::Hls => 20,
        Container::Unknown => 0,
    };

    // Audio language preference
    score += match audio_class {
        AudioClass::English => 300,
        AudioClass::EnglishDual => 280,
        AudioClass::Original => 220,
        AudioClass::Unknown => 150,
        AudioClass::BlockedDub => -500,
    };

    // Bitrate / file-size reward (caps at 40 GB so 70 GB Remux gets full bonus without breaking tiers)
    if let Some(sz) = stream.file_size_bytes {
        let gb = sz as f64 / (1024.0 * 1024.0 * 1024.0);
        score += ((gb * 8.0) as i32).clamp(0, 320);
    }

    // Transport & health
    match stream.source {
        MediaSource::Http { .. } => {
            score += 250 + (stream.cdn_rank / 2);
        }
        MediaSource::Torrent { seeders, .. } => {
            if stream.debrid_cached {
                score += 250;
            }
            if let Some(s) = seeders {
                if s >= 5 {
                    score += ((s as f64).log2() * 35.0) as i32;
                } else {
                    score -= 150;
                }
            }
        }
    }

    score
}

/// Apply post-cache transport, audio, strict-quality gates, deduplication, desktop ranking,
/// and rare-title fallback (ONLY when qualifying 1080p+/4K pool is empty).
pub fn filter_dedup_and_rank(
    raw: &[StreamCandidate],
    media_type: MediaType,
    meta: Option<&TitleMeta>,
    cfg: &RuntimeConfig,
    prefs: Option<&UserPrefs>,
) -> Vec<(StreamCandidate, i32)> {
    let allow_torrents = prefs
        .and_then(|p| p.allow_torrent_streams)
        .unwrap_or(cfg.file.proxy.allow_torrent_streams);
    let direct_mode = prefs
        .and_then(|p| p.direct_link_mode)
        .unwrap_or(cfg.file.proxy.direct_link_mode);
    let strict_quality = prefs
        .and_then(|p| p.strict_quality_only)
        .unwrap_or(cfg.file.resolution.strict_quality_only);
    let english_first = prefs
        .and_then(|p| p.english_first)
        .unwrap_or(cfg.file.resolution.english_first);
    let orig_lang = meta.and_then(|m| m.original_language.as_deref());
    let blocked = &cfg.file.resolution.blocked_audio_languages;

    let mut transport_audio_valid: Vec<(StreamCandidate, AudioClass, i32)> = Vec::new();
    let mut qualifying: Vec<(StreamCandidate, AudioClass, i32)> = Vec::new();

    for s in raw {
        // Transport filter
        match &s.source {
            MediaSource::Torrent { seeders, .. } => {
                if !allow_torrents || *seeders == Some(0) {
                    continue;
                }
            }
            MediaSource::Http { direct_link_safe, .. } => {
                if direct_mode && !*direct_link_safe {
                    continue;
                }
            }
        }

        let aclass = classify_audio(s, orig_lang, blocked);
        if english_first && aclass == AudioClass::BlockedDub {
            continue;
        }
        if s.source_tier == SourceTier::CamTs {
            continue;
        }

        let mut cand = s.clone();
        cand.is_fallback = false;
        let score = score_desktop_4k(&cand, aclass);

        transport_audio_valid.push((cand.clone(), aclass, score));

        if !strict_quality
            || (cand.resolution >= Resolution::Fhd1080 && !is_low_bitrate_fake(&cand, media_type))
        {
            qualifying.push((cand, aclass, score));
        }
    }

    let use_fallback = qualifying.is_empty() && !transport_audio_valid.is_empty();
    let pool: Vec<(StreamCandidate, i32)> = if use_fallback {
        let mut fb: Vec<(StreamCandidate, i32)> = transport_audio_valid
            .into_iter()
            .map(|(mut c, _, sc)| {
                c.is_fallback = true;
                (c, sc)
            })
            .collect();
        sort_scored(&mut fb);
        fb.truncate(5);
        fb
    } else {
        let mut q: Vec<(StreamCandidate, i32)> =
            qualifying.into_iter().map(|(c, _, sc)| (c, sc)).collect();
        sort_scored(&mut q);
        q
    };

    dedup_streams(pool)
}

fn sort_scored(list: &mut [(StreamCandidate, i32)]) {
    list.sort_by(|a, b| {
        a.0.is_fallback
            .cmp(&b.0.is_fallback)
            .then_with(|| b.1.cmp(&a.1))
            .then_with(|| b.0.resolution.cmp(&a.0.resolution))
            .then_with(|| b.0.file_size_bytes.unwrap_or(0).cmp(&a.0.file_size_bytes.unwrap_or(0)))
            .then_with(|| a.0.provider_id.cmp(&b.0.provider_id))
    });
}

fn dedup_streams(list: Vec<(StreamCandidate, i32)>) -> Vec<(StreamCandidate, i32)> {
    let mut torrent_map: HashMap<(String, u32), usize> = HashMap::new();
    let mut torrent_releases: HashSet<(String, Resolution, u64)> = HashSet::new();
    let mut seen_urls: HashSet<String> = HashSet::new();
    let mut release_counts: HashMap<(String, Resolution, u64), HashSet<String>> = HashMap::new();
    let mut out: Vec<(StreamCandidate, i32)> = Vec::new();

    for (cand, score) in list {
        match &cand.source {
            MediaSource::Torrent {
                info_hash,
                file_idx,
                sources,
                seeders,
            } => {
                let key = (info_hash.to_ascii_lowercase(), file_idx.unwrap_or(0));
                if let Some(&idx) = torrent_map.get(&key) {
                    if let MediaSource::Torrent {
                        sources: ref mut dst_sources,
                        seeders: ref mut dst_seeders,
                        ..
                    } = out[idx].0.source
                    {
                        for src in sources {
                            if dst_sources.len() < 20 && !dst_sources.contains(src) {
                                dst_sources.push(src.clone());
                            }
                        }
                        *dst_seeders = (*dst_seeders).max(*seeders);
                    }
                    continue;
                }
                // Collapse duplicate torrents of the exact same release (keeps highest-seeder copy).
                if let Some(stem) = cand.filename.as_deref().map(normalize_release_stem).filter(|s| s.len() >= 12) {
                    let bucket = cand.file_size_bytes.unwrap_or(0) / (50 * 1024 * 1024);
                    if !torrent_releases.insert((stem, cand.resolution, bucket)) {
                        continue;
                    }
                }
                torrent_map.insert(key, out.len());
                out.push((cand, score));
            }
            MediaSource::Http { url, .. } => {
                let norm = normalize_url_for_dedup(url);
                if !seen_urls.insert(norm) {
                    continue;
                }
                let stem = cand
                    .filename
                    .as_deref()
                    .map(normalize_release_stem)
                    .unwrap_or_default();
                if !stem.is_empty() {
                    let bucket = cand.file_size_bytes.unwrap_or(0) / (50 * 1024 * 1024);
                    let providers = release_counts
                        .entry((stem, cand.resolution, bucket))
                        .or_default();
                    if providers.len() >= 2 && !providers.contains(&cand.provider_id) {
                        continue;
                    }
                    providers.insert(cand.provider_id.clone());
                }
                out.push((cand, score));
            }
        }
    }

    out
}

/// Reserve slots for HTTP/HLS streams so high-count P2P addons never bury direct playback options.
/// Takes up to `overall_limit` top-ranked streams, then adds up to `http_reserve` additional HTTP/HLS
/// streams from the remaining ranked list (preserving overall rank order within each group).
pub fn select_with_http_reserve(
    ranked: Vec<(StreamCandidate, i32)>,
    overall_limit: usize,
    http_reserve: usize,
) -> Vec<(StreamCandidate, i32)> {
    let mut selected = Vec::with_capacity(overall_limit + http_reserve);
    let mut http_selected = 0usize;
    let mut overflow_http = Vec::new();

    for (idx, item) in ranked.into_iter().enumerate() {
        let is_http = matches!(item.0.source, MediaSource::Http { .. });
        if idx < overall_limit {
            if is_http {
                http_selected += 1;
            }
            selected.push(item);
        } else if is_http && http_selected + overflow_http.len() < http_reserve {
            overflow_http.push(item);
        }
    }
    selected.extend(overflow_http);
    selected
}

fn normalize_url_for_dedup(raw: &str) -> String {
    let Ok(u) = url::Url::parse(raw) else {
        return raw.to_string();
    };
    let host = u.host_str().unwrap_or("").to_ascii_lowercase();
    let mut kept_params: Vec<(String, String)> = u
        .query_pairs()
        .filter(|(k, _)| {
            let low = k.to_ascii_lowercase();
            !matches!(
                low.as_str(),
                "token"
                    | "sig"
                    | "signature"
                    | "exp"
                    | "expires"
                    | "md5"
                    | "st"
                    | "e"
                    | "h"
                    | "policy"
                    | "key-pair-id"
            )
        })
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    kept_params.sort();
    if kept_params.is_empty() {
        format!("{}://{host}{}", u.scheme(), u.path())
    } else {
        let query = kept_params
            .into_iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("&");
        format!("{}://{host}{}?{query}", u.scheme(), u.path())
    }
}

fn normalize_release_stem(name: &str) -> String {
    name.chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_lowercase())
        .take(48)
        .collect()
}

/// Format Stremio Desktop stream card `name` (left column) and `description` (right column).
pub fn format_stream_card(stream: &StreamCandidate, direct_link: bool) -> (String, String) {
    let icon = if stream.is_fallback {
        "⚠️"
    } else if matches!(stream.source, MediaSource::Torrent { .. }) {
        "🧲"
    } else if stream.resolution == Resolution::Uhd2160 || stream.debrid_cached {
        "⚡"
    } else {
        "▶"
    };

    let hdr_str = stream.hdr.label();
    let tier_str = stream.source_tier.label();
    let line2_left = if hdr_str.is_empty() {
        tier_str.to_string()
    } else {
        format!("{hdr_str} {tier_str}")
    };

    let name = if stream.is_fallback {
        format!("{icon} FALLBACK • {}\n{line2_left}", stream.resolution.label())
    } else {
        format!("{icon} Veloce • {}\n{line2_left}", stream.resolution.label())
    };

    let audio_str = match &stream.audio_channels {
        Some(ch) => format!("{} {ch}", stream.audio_codec.label()),
        None => stream.audio_codec.label().to_string(),
    };
    let lang_str = if stream.is_dual_audio {
        "English • Dual-Audio".to_string()
    } else if !stream.audio_languages.is_empty() {
        stream.audio_languages.join(" / ")
    } else {
        "English / Original".to_string()
    };

    let mut desc_lines = Vec::with_capacity(3);
    desc_lines.push(format!(
        "{} • {} • {} • {lang_str}",
        stream.container.label(),
        stream.video_codec.label(),
        audio_str
    ));

    let mut meta_parts = Vec::with_capacity(5);
    if let Some(sz) = stream.file_size_bytes {
        meta_parts.push(format!("📦 {}", format_size_gb(sz)));
    }
    meta_parts.push(format!("🏷️ {}", stream.provider_label));
    if let MediaSource::Torrent { seeders: Some(s), .. } = stream.source {
        meta_parts.push(format!("🌱 {s}"));
    }
    if stream.debrid_cached {
        meta_parts.push("⚡ Cached".to_string());
    }
    if direct_link && matches!(stream.source, MediaSource::Http { .. }) {
        meta_parts.push("Direct".to_string());
    }
    desc_lines.push(meta_parts.join(" • "));

    if let Some(ref fname) = stream.filename {
        let short: String = fname.chars().take(110).collect();
        desc_lines.push(format!("📄 {short}"));
    }

    (name, desc_lines.join("\n"))
}

/// Deterministic `bingeGroup` (consistent across episodes of a series for auto-binge failover).
pub fn build_binge_group(stream: &StreamCandidate) -> String {
    format!(
        "veloce-4k|{}|{}|{}",
        stream.provider_id,
        stream.resolution.label(),
        stream.source_tier.label()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_http(res: Resolution, tier: SourceTier, size_gb: u64, fname: &str, hdr: HdrFlags) -> StreamCandidate {
        StreamCandidate {
            provider_id: "4kh".to_string(),
            provider_label: "4KHDHub".to_string(),
            source: MediaSource::Http {
                url: format!("https://cdn.example.com/{fname}.mkv"),
                is_hls: false,
                headers: Default::default(),
                direct_link_safe: true,
            },
            resolution: res,
            source_tier: tier,
            hdr,
            video_codec: VideoCodec::Hevc,
            audio_codec: AudioCodec::TrueHdAtmos,
            audio_channels: Some("7.1".to_string()),
            audio_languages: vec!["English".to_string()],
            is_dual_audio: false,
            container: Container::Mkv,
            file_size_bytes: Some(size_gb * 1024 * 1024 * 1024),
            filename: Some(fname.to_string()),
            release_group: None,
            debrid_cached: false,
            cdn_rank: 90,
            is_fallback: false,
        }
    }

    #[test]
    fn desktop_4k_rewards_remux_without_5gb_penalty() {
        let cfg = RuntimeConfig::default();
        let remux = mk_http(
            Resolution::Uhd2160,
            SourceTier::Remux,
            62,
            "Dune.2024.2160p.REMUX.DV.HDR10+.TrueHD.Atmos.English",
            HdrFlags { dv: true, hdr10_plus: true, hdr10: false, hlg: false },
        );
        let fhd = mk_http(
            Resolution::Fhd1080,
            SourceTier::WebDl,
            4,
            "Dune.2024.1080p.WEB-DL.English",
            HdrFlags::default(),
        );
        let fake_1080 = mk_http(
            Resolution::Fhd1080,
            SourceTier::WebRip,
            0,
            "Dune.2024.1080p.WEBRip.500MB.English",
            HdrFlags::default(),
        );
        let cam = mk_http(
            Resolution::Fhd1080,
            SourceTier::CamTs,
            3,
            "Dune.2024.1080p.HDCAM.English",
            HdrFlags::default(),
        );
        let ranked = filter_dedup_and_rank(&[cam, fake_1080, fhd, remux], MediaType::Movie, None, &cfg, None);
        assert_eq!(ranked.len(), 2);
        assert_eq!(ranked[0].0.resolution, Resolution::Uhd2160);
        assert_eq!(ranked[0].0.source_tier, SourceTier::Remux);
        assert!(!ranked[0].0.is_fallback);
    }

    #[test]
    fn rare_title_fallback_only_when_no_qualifying_1080p() {
        let cfg = RuntimeConfig::default();
        let sd = mk_http(Resolution::Hd720, SourceTier::WebRip, 1, "Old.Movie.720p.English", HdrFlags::default());
        let out = filter_dedup_and_rank(&[sd], MediaType::Movie, None, &cfg, None);
        assert_eq!(out.len(), 1);
        assert!(out[0].0.is_fallback);
    }

    #[test]
    fn binge_group_excludes_episode_numbers() {
        let s = mk_http(Resolution::Uhd2160, SourceTier::BluRay, 18, "Show.S01E01", HdrFlags::default());
        assert_eq!(build_binge_group(&s), "veloce-4k|4kh|4K|BluRay");
    }

    #[test]
    fn dedup_preserves_identity_query_params_and_strips_signatures() {
        let a = normalize_url_for_dedup("https://cdn.example/play.php?id=1&token=aaa&exp=100");
        let b = normalize_url_for_dedup("https://cdn.example/play.php?id=1&token=bbb&exp=200");
        let c = normalize_url_for_dedup("https://cdn.example/play.php?id=2&token=aaa&exp=100");
        assert_eq!(a, b);
        assert_ne!(a, c);
    }

    #[test]
    fn http_reserve_keeps_http_streams_behind_p2p() {
        let mut items = Vec::new();
        for i in 0..45 {
            items.push((
                StreamCandidate {
                    provider_id: "t".to_string(),
                    provider_label: "Torrentio".to_string(),
                    source: MediaSource::Torrent {
                        info_hash: format!("{i:040x}"),
                        file_idx: Some(0),
                        sources: vec![],
                        seeders: Some(100),
                    },
                    resolution: Resolution::Uhd2160,
                    source_tier: SourceTier::Remux,
                    hdr: HdrFlags::default(),
                    video_codec: VideoCodec::Hevc,
                    audio_codec: AudioCodec::TrueHd,
                    audio_channels: None,
                    audio_languages: vec!["English".to_string()],
                    is_dual_audio: false,
                    container: Container::Mkv,
                    file_size_bytes: None,
                    filename: None,
                    release_group: None,
                    debrid_cached: false,
                    cdn_rank: 50,
                    is_fallback: false,
                },
                10_000 - i,
            ));
        }
        items.push((mk_http(Resolution::Fhd1080, SourceTier::WebDl, 4, "Movie.1080p", HdrFlags::default()), 5000));
        let picked = select_with_http_reserve(items, 40, 15);
        assert_eq!(picked.len(), 41);
        assert!(matches!(picked.last().unwrap().0.source, MediaSource::Http { .. }));
    }
}

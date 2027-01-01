use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt;
use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ModelError {
    #[error("unsupported media type: {0}")]
    UnsupportedMediaType(String),
    #[error("invalid content id: {0}")]
    InvalidContentId(String),
    #[error("series id must include season and episode (tt1234567:S:E)")]
    MissingSeriesEpisode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MediaType {
    Movie,
    Series,
}

impl MediaType {
    pub fn as_str(&self) -> &'static str {
        match self {
            MediaType::Movie => "movie",
            MediaType::Series => "series",
        }
    }

    pub fn parse(s: &str) -> Result<Self, ModelError> {
        match s.trim().to_ascii_lowercase().as_str() {
            "movie" => Ok(MediaType::Movie),
            "series" => Ok(MediaType::Series),
            other => Err(ModelError::UnsupportedMediaType(other.to_string())),
        }
    }
}

impl fmt::Display for MediaType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ContentId {
    pub media_type: MediaType,
    pub imdb_id: String,
    pub season: Option<u32>,
    pub episode: Option<u32>,
}

fn percent_decode_once(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(10 + (b - b'a')),
        b'A'..=b'F' => Some(10 + (b - b'A')),
        _ => None,
    }
}

fn is_valid_imdb_id(id: &str) -> bool {
    let Some(digits) = id.strip_prefix("tt") else {
        return false;
    };
    (6..=10).contains(&digits.len()) && digits.bytes().all(|b| b.is_ascii_digit())
}

impl ContentId {
    /// Parse a Stremio/Nuvio `(media_type, raw_id)` pair.
    /// Accepts URL-encoded `%3A`/`%3a`, strips trailing `.json`, allows `season == 0` specials,
    /// validates `^tt[0-9]{6,10}$`, and rejects traversal or malformed parts.
    pub fn parse(media_type: &str, raw_id: &str) -> Result<Self, ModelError> {
        let mtype = MediaType::parse(media_type)?;
        let decoded = percent_decode_once(raw_id.trim());
        let cleaned = decoded
            .strip_suffix(".json")
            .unwrap_or(&decoded)
            .trim();
        if cleaned.contains('/') || cleaned.contains('\\') || cleaned.contains("..") {
            return Err(ModelError::InvalidContentId(raw_id.to_string()));
        }

        let parts: Vec<&str> = cleaned.split(':').collect();
        let imdb_id = parts.first().copied().unwrap_or_default().trim();
        if !is_valid_imdb_id(imdb_id) {
            return Err(ModelError::InvalidContentId(raw_id.to_string()));
        }

        match mtype {
            MediaType::Movie => {
                if parts.len() != 1 {
                    return Err(ModelError::InvalidContentId(raw_id.to_string()));
                }
                Ok(Self {
                    media_type: MediaType::Movie,
                    imdb_id: imdb_id.to_string(),
                    season: None,
                    episode: None,
                })
            }
            MediaType::Series => {
                if parts.len() != 3 {
                    return Err(ModelError::MissingSeriesEpisode);
                }
                let season = parts[1]
                    .parse::<u32>()
                    .map_err(|_| ModelError::InvalidContentId(raw_id.to_string()))?;
                let episode = parts[2]
                    .parse::<u32>()
                    .map_err(|_| ModelError::InvalidContentId(raw_id.to_string()))?;
                if season > 200 || episode == 0 || episode > 5000 {
                    return Err(ModelError::InvalidContentId(raw_id.to_string()));
                }
                Ok(Self {
                    media_type: MediaType::Series,
                    imdb_id: imdb_id.to_string(),
                    season: Some(season),
                    episode: Some(episode),
                })
            }
        }
    }

    /// Canonical cache key without table prefix: `movie:tt1234567` or `series:tt1234567:1:2`.
    pub fn cache_key(&self) -> String {
        match (self.media_type, self.season, self.episode) {
            (MediaType::Series, Some(s), Some(e)) => format!("series:{}:{s}:{e}", self.imdb_id),
            _ => format!("movie:{}", self.imdb_id),
        }
    }

    /// Raw Stremio ID string (`tt1234567` or `tt1234567:1:2`).
    pub fn stremio_id(&self) -> String {
        match (self.season, self.episode) {
            (Some(s), Some(e)) => format!("{}:{s}:{e}", self.imdb_id),
            _ => self.imdb_id.clone(),
        }
    }

    pub fn next_episode(&self) -> Option<Self> {
        match (self.media_type, self.season, self.episode) {
            (MediaType::Series, Some(s), Some(e)) => Some(Self {
                media_type: MediaType::Series,
                imdb_id: self.imdb_id.clone(),
                season: Some(s),
                episode: Some(e + 1),
            }),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TitleMeta {
    pub imdb_id: String,
    pub media_type: String,
    pub title: String,
    pub year: Option<u16>,
    pub original_language: Option<String>,
    pub tmdb_id: Option<u64>,
    #[serde(default)]
    pub episode_titles: HashMap<String, String>,
    pub updated_at: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpHeaders {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub referer: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cookie: Option<String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub extra: HashMap<String, String>,
}

impl HttpHeaders {
    pub fn requires_proxy(&self) -> bool {
        self.referer.is_some()
            || self.origin.is_some()
            || self.cookie.is_some()
            || !self.extra.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum MediaSource {
    Http {
        url: String,
        #[serde(default)]
        is_hls: bool,
        #[serde(default)]
        headers: HttpHeaders,
        #[serde(default)]
        direct_link_safe: bool,
    },
    Torrent {
        info_hash: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        file_idx: Option<u32>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        sources: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        seeders: Option<u32>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Resolution {
    Unknown = 0,
    Sd480 = 480,
    Hd720 = 720,
    Fhd1080 = 1080,
    Qhd1440 = 1440,
    Uhd2160 = 2160,
}

impl Resolution {
    pub fn label(&self) -> &'static str {
        match self {
            Resolution::Uhd2160 => "4K",
            Resolution::Qhd1440 => "1440p",
            Resolution::Fhd1080 => "1080p",
            Resolution::Hd720 => "720p",
            Resolution::Sd480 => "480p",
            Resolution::Unknown => "SD",
        }
    }

    pub fn pixels(&self) -> u32 {
        *self as u32
    }

    pub fn from_height(h: u32) -> Self {
        if h >= 2000 {
            Resolution::Uhd2160
        } else if h >= 1300 {
            Resolution::Qhd1440
        } else if h >= 900 {
            Resolution::Fhd1080
        } else if h >= 600 {
            Resolution::Hd720
        } else if h >= 360 {
            Resolution::Sd480
        } else {
            Resolution::Unknown
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum SourceTier {
    Unknown = 0,
    CamTs = 1,
    Hdtv = 2,
    Hls = 3,
    WebRip = 4,
    WebDl = 5,
    BluRay = 6,
    Remux = 7,
}

impl SourceTier {
    pub fn label(&self) -> &'static str {
        match self {
            SourceTier::Remux => "REMUX",
            SourceTier::BluRay => "BluRay",
            SourceTier::WebDl => "WEB-DL",
            SourceTier::WebRip => "WEBRip",
            SourceTier::Hls => "HLS",
            SourceTier::Hdtv => "HDTV",
            SourceTier::CamTs => "CAM",
            SourceTier::Unknown => "WEB",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct HdrFlags {
    pub dv: bool,
    pub hdr10_plus: bool,
    pub hdr10: bool,
    pub hlg: bool,
}

impl HdrFlags {
    pub fn is_any(&self) -> bool {
        self.dv || self.hdr10_plus || self.hdr10 || self.hlg
    }

    pub fn label(&self) -> String {
        let mut parts = Vec::with_capacity(2);
        if self.dv {
            parts.push("DV");
        }
        if self.hdr10_plus {
            parts.push("HDR10+");
        } else if self.hdr10 {
            parts.push("HDR10");
        } else if self.hlg {
            parts.push("HLG");
        }
        parts.join(" ")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum VideoCodec {
    Unknown,
    Vc1,
    Avc,
    Av1,
    Hevc,
}

impl VideoCodec {
    pub fn label(&self) -> &'static str {
        match self {
            VideoCodec::Hevc => "HEVC",
            VideoCodec::Av1 => "AV1",
            VideoCodec::Avc => "H.264",
            VideoCodec::Vc1 => "VC-1",
            VideoCodec::Unknown => "Video",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AudioCodec {
    Unknown,
    Opus,
    Aac,
    Ac3,
    Dts,
    Flac,
    Eac3,
    Eac3Atmos,
    DtsHdMa,
    TrueHd,
    DtsX,
    TrueHdAtmos,
}

impl AudioCodec {
    pub fn label(&self) -> &'static str {
        match self {
            AudioCodec::TrueHdAtmos => "TrueHD Atmos",
            AudioCodec::DtsX => "DTS:X",
            AudioCodec::TrueHd => "TrueHD",
            AudioCodec::DtsHdMa => "DTS-HD MA",
            AudioCodec::Eac3Atmos => "EAC3 Atmos",
            AudioCodec::Eac3 => "EAC3",
            AudioCodec::Flac => "FLAC",
            AudioCodec::Dts => "DTS",
            AudioCodec::Ac3 => "AC3",
            AudioCodec::Aac => "AAC",
            AudioCodec::Opus => "Opus",
            AudioCodec::Unknown => "Audio",
        }
    }

    pub fn is_not_web_ready(&self) -> bool {
        matches!(
            self,
            AudioCodec::TrueHdAtmos
                | AudioCodec::TrueHd
                | AudioCodec::DtsX
                | AudioCodec::DtsHdMa
                | AudioCodec::Dts
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Container {
    Unknown,
    Hls,
    Mp4,
    Mkv,
}

impl Container {
    pub fn label(&self) -> &'static str {
        match self {
            Container::Mkv => "MKV",
            Container::Mp4 => "MP4",
            Container::Hls => "HLS",
            Container::Unknown => "FILE",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamCandidate {
    pub provider_id: String,
    pub provider_label: String,
    pub source: MediaSource,
    pub resolution: Resolution,
    pub source_tier: SourceTier,
    #[serde(default)]
    pub hdr: HdrFlags,
    pub video_codec: VideoCodec,
    pub audio_codec: AudioCodec,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audio_channels: Option<String>,
    #[serde(default)]
    pub audio_languages: Vec<String>,
    #[serde(default)]
    pub is_dual_audio: bool,
    pub container: Container,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_size_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filename: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release_group: Option<String>,
    #[serde(default)]
    pub debrid_cached: bool,
    #[serde(default)]
    pub cdn_rank: i32,
    #[serde(default)]
    pub is_fallback: bool,
}

impl StreamCandidate {
    pub fn is_not_web_ready(&self) -> bool {
        matches!(self.source, MediaSource::Torrent { .. })
            || self.container == Container::Mkv
            || matches!(self.video_codec, VideoCodec::Hevc | VideoCodec::Av1 | VideoCodec::Vc1)
            || self.audio_codec.is_not_web_ready()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubtitleItem {
    pub id: String,
    pub url: String,
    pub lang: String,
    #[serde(default)]
    pub is_hearing_impaired: bool,
    #[serde(default)]
    pub hash_match: bool,
    #[serde(default)]
    pub headers: HttpHeaders,
}

/// Monotonic quality tier shared by fan-out, DashMap RAM cache, and SQLite CAS.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[repr(u8)]
pub enum BundleQualityTier {
    Empty = 0,
    Fallback = 1,
    Fhd1080 = 2,
    Qhd1440 = 3,
    Uhd2160 = 4,
    Uhd2160Premium = 5,
}

impl BundleQualityTier {
    pub fn as_i64(self) -> i64 {
        self as u8 as i64
    }

    pub fn from_streams(streams: &[StreamCandidate]) -> Self {
        let mut best = BundleQualityTier::Empty;
        for s in streams {
            let tier = if s.is_fallback {
                BundleQualityTier::Fallback
            } else {
                match s.resolution {
                    Resolution::Uhd2160
                        if s.source_tier == SourceTier::Remux || s.hdr.is_any() =>
                    {
                        BundleQualityTier::Uhd2160Premium
                    }
                    Resolution::Uhd2160 => BundleQualityTier::Uhd2160,
                    Resolution::Qhd1440 => BundleQualityTier::Qhd1440,
                    Resolution::Fhd1080 => BundleQualityTier::Fhd1080,
                    _ => BundleQualityTier::Fallback,
                }
            };
            if tier > best {
                best = tier;
            }
        }
        best
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CachedStreamBundle {
    pub cache_key: String,
    pub streams: Vec<StreamCandidate>,
    pub subtitles: Vec<SubtitleItem>,
    pub quality_tier: BundleQualityTier,
    pub best_score: i32,
    pub is_complete: bool,
    pub config_epoch: u64,
    pub updated_at_ms: u64,
    pub expires_at: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegisteredTarget {
    pub id: String,
    pub url: String,
    #[serde(default)]
    pub headers: HttpHeaders,
    #[serde(default)]
    pub is_hls: bool,
    #[serde(default)]
    pub known_size: Option<u64>,
    #[serde(default)]
    pub content_key: Option<String>,
    #[serde(default)]
    pub media_type: Option<String>,
    #[serde(default)]
    pub imdb_id: Option<String>,
    #[serde(default)]
    pub season: Option<u32>,
    #[serde(default)]
    pub episode: Option<u32>,
    pub expires_at: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StremioStream {
    pub name: String,
    pub description: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub info_hash: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file_idx: Option<u32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sources: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub behavior_hints: Option<StremioBehaviorHints>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VeloceStreamMeta {
    pub provider_id: String,
    pub resolution: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hdr: Option<String>,
    pub source_tier: String,
    pub video_codec: String,
    pub audio_codec: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seeders: Option<u32>,
    pub score: i32,
    pub is_complete: bool,
    pub is_fallback: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StremioBehaviorHints {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub binge_group: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filename: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub video_size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub not_web_ready: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub proxy_headers: Option<StremioProxyHeaders>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub veloce: Option<VeloceStreamMeta>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StremioProxyHeaders {
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub request: HashMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StremioSubtitle {
    pub id: String,
    pub url: String,
    pub lang: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_movie_and_series_ids() {
        let m = ContentId::parse("movie", "tt15239678.json").unwrap();
        assert_eq!(m.cache_key(), "movie:tt15239678");
        assert_eq!(m.stremio_id(), "tt15239678");

        let s = ContentId::parse("series", "tt0944947%3A0%3a1.json").unwrap();
        assert_eq!(s.season, Some(0));
        assert_eq!(s.episode, Some(1));
        assert_eq!(s.cache_key(), "series:tt0944947:0:1");
        assert_eq!(s.next_episode().unwrap().cache_key(), "series:tt0944947:0:2");
    }

    #[test]
    fn reject_bad_ids() {
        assert!(ContentId::parse("series", "tt0944947").is_err());
        assert!(ContentId::parse("movie", "tt0944947:1:1").is_err());
        assert!(ContentId::parse("movie", "../tt0944947").is_err());
        assert!(ContentId::parse("movie", "kitsu:123").is_err());
        assert!(ContentId::parse("anime", "tt0944947").is_err());
        assert!(ContentId::parse("series", "tt0944947:1:0").is_err());
    }
}

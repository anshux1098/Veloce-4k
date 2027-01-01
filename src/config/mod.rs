pub mod persist;
pub mod user_prefs;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::env;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use thiserror::Error;

pub const DEFAULT_FOURKHDHUB_URLS: &[&str] = &[
    "https://4khdhub.lol",
    "https://4khdhub.dad",
    "https://4khdhub.fans",
];
pub const DEFAULT_VIDROCK_URL: &str = "https://vidrock.net";
pub const DEFAULT_CINEMETA_URL: &str = "https://v3-cinemeta.strem.io";
pub const DEFAULT_OPENSUBTITLES_URL: &str = "https://opensubtitles-v3.strem.io";

pub const DEFAULT_BLOCKED_AUDIO_LANGS: &[&str] = &[
    "hindi", "hin", "tamil", "tam", "telugu", "tel", "malayalam", "mal", "kannada", "kan",
    "bengali", "ben", "punjabi", "pan", "marathi", "mar", "gujarati", "guj", "urdu", "urd",
    "french", "fre", "fra", "vf", "vff", "truefrench", "german", "ger", "deu", "deutsch",
    "spanish", "spa", "espanol", "latino", "castellano", "italian", "ita", "italiano",
    "portuguese", "por", "dublado", "russian", "rus", "turkish", "tur", "arabic", "ara",
    "polish", "pol", "dutch", "dut", "nld", "indonesian", "ind", "vietnamese", "vie",
    "thai", "tha", "korean", "kor", "chinese", "chi", "zho", "mandarin", "cantonese",
];

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("SECRET_KEY is required (32+ URL-safe chars, no '/', '?', '#') when bound to non-loopback address {0} or PUBLIC_BASE_URL is public")]
    WeakOrMissingSecretKey(String),
    #[error("invalid value for {0}: {1}")]
    InvalidValue(&'static str, String),
    #[error("failed to read config {0}: {1}")]
    Io(String, std::io::Error),
    #[error("failed to parse TOML config {0}: {1}")]
    Toml(String, toml::de::Error),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthMode {
    LocalOpen,
    SecretPath,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct UpstreamAddonEntry {
    pub id: String,
    pub label: String,
    pub raw_url: String,
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ServerSection {
    pub bind_addr: String,
    pub port: u16,
    pub secret_key: Option<String>,
    pub stream_signing_secret: Option<String>,
    pub public_base_url: Option<String>,
    pub require_auth: bool,
    pub trust_proxy_headers: bool,
}

impl Default for ServerSection {
    fn default() -> Self {
        Self {
            bind_addr: "127.0.0.1".to_string(),
            port: 7000,
            secret_key: None,
            stream_signing_secret: None,
            public_base_url: None,
            require_auth: false,
            trust_proxy_headers: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ProxySection {
    pub direct_link_mode: bool,
    pub allow_torrent_streams: bool,
    pub ring_buffer_mb: usize,
    pub chunk_size_kb: usize,
    pub prefetch_workers: usize,
    pub head_prefetch_kb: usize,
    pub tail_prefetch_kb: usize,
    pub idle_timeout_secs: u64,
    pub stream_token_ttl_secs: u64,
    pub hls_max_concurrent_segs: usize,
}

impl Default for ProxySection {
    fn default() -> Self {
        Self {
            direct_link_mode: false,
            allow_torrent_streams: true,
            ring_buffer_mb: 128,
            chunk_size_kb: 2048,
            prefetch_workers: 8,
            head_prefetch_kb: 2048,
            tail_prefetch_kb: 2048,
            idle_timeout_secs: 30,
            stream_token_ttl_secs: 14400,
            hls_max_concurrent_segs: 12,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ResolutionSection {
    pub fourk_wait_ms: u64,
    pub fourk_grace_ms: u64,
    pub hard_deadline_ms: u64,
    pub bg_upgrade_cap_ms: u64,
    pub stream_cache_ttl_secs: u64,
    pub provider_cooldown_secs: u64,
    pub sqlite_path: String,
    pub strict_quality_only: bool,
    pub english_first: bool,
    pub blocked_audio_languages: Vec<String>,
}

impl Default for ResolutionSection {
    fn default() -> Self {
        Self {
            fourk_wait_ms: 2500,
            fourk_grace_ms: 500,
            hard_deadline_ms: 6500,
            bg_upgrade_cap_ms: 12000,
            stream_cache_ttl_secs: 3600,
            provider_cooldown_secs: 60,
            sqlite_path: "./data/veloce4k.db".to_string(),
            strict_quality_only: true,
            english_first: true,
            blocked_audio_languages: DEFAULT_BLOCKED_AUDIO_LANGS
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ProvidersSection {
    pub enable_4khdhub: bool,
    pub fourkhdhub_urls: Vec<String>,
    pub enable_vidrock: bool,
    pub vidrock_base_url: String,
    pub enable_opensubtitles: bool,
    pub opensubtitles_url: String,
    pub cinemeta_base_url: String,
    pub upstream_timeout_ms: u64,
    pub allow_local_upstreams: bool,
    pub remote_config_url: Option<String>,
    pub tmdb_api_key: Option<String>,
    pub upstream_addons: Vec<UpstreamAddonEntry>,
}

impl Default for ProvidersSection {
    fn default() -> Self {
        Self {
            enable_4khdhub: true,
            fourkhdhub_urls: DEFAULT_FOURKHDHUB_URLS
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
            enable_vidrock: true,
            vidrock_base_url: DEFAULT_VIDROCK_URL.to_string(),
            enable_opensubtitles: true,
            opensubtitles_url: DEFAULT_OPENSUBTITLES_URL.to_string(),
            cinemeta_base_url: DEFAULT_CINEMETA_URL.to_string(),
            upstream_timeout_ms: 4500,
            allow_local_upstreams: false,
            remote_config_url: None,
            tmdb_api_key: None,
            upstream_addons: Vec::new(),
        }
    }
}

/// Serializable config file representation (`config.toml`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct FileConfig {
    pub server: ServerSection,
    pub proxy: ProxySection,
    pub resolution: ResolutionSection,
    pub providers: ProvidersSection,
}

/// Live runtime configuration held inside `Arc<ArcSwap<RuntimeConfig>>`.
#[derive(Debug, Clone)]
pub struct RuntimeConfig {
    pub file: FileConfig,
    pub config_path: PathBuf,
    pub sqlite_path: PathBuf,
    pub auth_mode: AuthMode,
    pub config_epoch: u64,
    pub config_fingerprint: String,
    pub overridden_by_env: HashSet<String>,
    pub allow_insecure_test_upstream: bool,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        let file = FileConfig::default();
        let fp = compute_config_fingerprint(&file);
        Self {
            sqlite_path: PathBuf::from(&file.resolution.sqlite_path),
            file,
            config_path: PathBuf::from("config.toml"),
            auth_mode: AuthMode::LocalOpen,
            config_epoch: 1,
            config_fingerprint: fp,
            overridden_by_env: HashSet::new(),
            allow_insecure_test_upstream: false,
        }
    }
}

pub fn compute_config_fingerprint(cfg: &FileConfig) -> String {
    let mut h = Sha256::new();
    h.update(cfg.providers.enable_4khdhub.to_string().as_bytes());
    h.update(b"|");
    h.update(cfg.providers.enable_vidrock.to_string().as_bytes());
    h.update(b"|");
    for u in &cfg.providers.upstream_addons {
        if u.enabled {
            h.update(u.id.as_bytes());
            h.update(b",");
        }
    }
    hex::encode(&h.finalize()[..8])
}

pub fn is_loopback_addr_str(addr: &str) -> bool {
    let trimmed = addr.trim().trim_matches(|c| c == '[' || c == ']');
    if trimmed.eq_ignore_ascii_case("localhost") {
        return true;
    }
    trimmed
        .parse::<IpAddr>()
        .map(|ip| ip.is_loopback())
        .unwrap_or(false)
}

pub fn is_loopback_url_str(raw: &str) -> bool {
    let Ok(u) = url::Url::parse(raw.trim()) else {
        return false;
    };
    u.host_str().map(is_loopback_addr_str).unwrap_or(false)
}

pub fn is_valid_secret_key(key: &str) -> bool {
    if key.len() < 32 {
        return false;
    }
    let lower = key.to_ascii_lowercase();
    if lower.contains("change_me") || lower.contains("placeholder") || lower.contains("example") {
        return false;
    }
    key.bytes().all(|b| {
        b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~')
    })
}

pub fn resolve_auth_mode(server: &ServerSection) -> Result<AuthMode, ConfigError> {
    let bind_is_loopback = is_loopback_addr_str(&server.bind_addr);
    let public_is_loopback = server
        .public_base_url
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .map(is_loopback_url_str)
        .unwrap_or(true);

    let needs_auth = !bind_is_loopback || !public_is_loopback || server.require_auth;
    if needs_auth {
        match server.secret_key.as_deref().map(str::trim) {
            Some(k) if is_valid_secret_key(k) => Ok(AuthMode::SecretPath),
            _ => Err(ConfigError::WeakOrMissingSecretKey(server.bind_addr.clone())),
        }
    } else {
        Ok(AuthMode::LocalOpen)
    }
}

pub fn make_upstream_entry(raw_url: &str, enabled: bool) -> UpstreamAddonEntry {
    let normalized = normalize_upstream_base(raw_url);
    let host = url::Url::parse(&normalized)
        .ok()
        .and_then(|u| u.host_str().map(|h| h.to_ascii_lowercase()))
        .unwrap_or_else(|| "addon".to_string());
    let mut h = Sha256::new();
    h.update(normalized.as_bytes());
    let digest = hex::encode(&h.finalize()[..4]);
    let label = friendly_addon_label(&host);
    UpstreamAddonEntry {
        id: format!("upstream:{host}:{digest}"),
        label,
        raw_url: normalized,
        enabled,
    }
}

pub fn normalize_upstream_base(raw: &str) -> String {
    let mut s = raw.trim().to_string();
    if let Some(rest) = s.strip_prefix("stremio://") {
        s = format!("https://{rest}");
    } else if let Some(rest) = s.strip_prefix("STREMIO://") {
        s = format!("https://{rest}");
    }
    let lower = s.to_ascii_lowercase();
    if lower.ends_with("/manifest.json") {
        s.truncate(s.len() - "/manifest.json".len());
    }
    s.trim_end_matches('/').to_string()
}

pub fn friendly_addon_label(host: &str) -> String {
    let h = host.to_ascii_lowercase();
    if h.contains("torrentio") {
        "Torrentio".to_string()
    } else if h.contains("comet") {
        "Comet".to_string()
    } else if h.contains("mediafusion") {
        "MediaFusion".to_string()
    } else if h.contains("stremthru") {
        "StremThru".to_string()
    } else if h.contains("jackettio") {
        "Jackettio".to_string()
    } else if h.contains("annatar") {
        "Annatar".to_string()
    } else if h.contains("opensubtitles") {
        "OpenSubtitles".to_string()
    } else {
        let stem = h
            .split('.')
            .next()
            .filter(|s| !s.is_empty())
            .unwrap_or("Upstream");
        let mut chars = stem.chars();
        match chars.next() {
            Some(c) => format!("{}{}", c.to_ascii_uppercase(), chars.as_str()),
            None => "Upstream".to_string(),
        }
    }
}

fn env_non_empty(key: &str) -> Option<String> {
    env::var(key)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn env_bool(key: &str) -> Result<Option<bool>, ConfigError> {
    let Some(v) = env_non_empty(key) else {
        return Ok(None);
    };
    match v.to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(Some(true)),
        "0" | "false" | "no" | "off" => Ok(Some(false)),
        _ => Err(ConfigError::InvalidValue(
            Box::leak(key.to_string().into_boxed_str()),
            v,
        )),
    }
}

fn env_u64(key: &str) -> Result<Option<u64>, ConfigError> {
    let Some(v) = env_non_empty(key) else {
        return Ok(None);
    };
    v.parse::<u64>()
        .map(Some)
        .map_err(|_| ConfigError::InvalidValue("numeric env var", format!("{key}={v}")))
}

fn env_usize(key: &str) -> Result<Option<usize>, ConfigError> {
    Ok(env_u64(key)?.map(|v| v as usize))
}

fn env_csv(key: &str) -> Option<Vec<String>> {
    let raw = env_non_empty(key)?;
    let list: Vec<String> = raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .collect();
    if list.is_empty() {
        None
    } else {
        Some(list)
    }
}

impl RuntimeConfig {
    /// Load configuration with precedence: shell env / `.env` > `config.toml` > defaults.
    pub fn load() -> Result<Self, ConfigError> {
        let _ = dotenvy::dotenv();
        let config_path = env_non_empty("VELOCE_CONFIG")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("config.toml"));
        Self::load_from_path(&config_path)
    }

    pub fn load_from_path(config_path: &Path) -> Result<Self, ConfigError> {
        let mut file = if config_path.exists() {
            let text = std::fs::read_to_string(config_path)
                .map_err(|e| ConfigError::Io(config_path.display().to_string(), e))?;
            toml::from_str::<FileConfig>(&text)
                .map_err(|e| ConfigError::Toml(config_path.display().to_string(), e))?
        } else {
            FileConfig::default()
        };

        let mut overridden = HashSet::new();

        macro_rules! override_str {
            ($env:expr, $key:expr, $target:expr) => {
                if let Some(v) = env_non_empty($env) {
                    $target = v;
                    overridden.insert($key.to_string());
                }
            };
        }
        macro_rules! override_opt_str {
            ($env:expr, $key:expr, $target:expr) => {
                if let Some(v) = env_non_empty($env) {
                    $target = Some(v);
                    overridden.insert($key.to_string());
                }
            };
        }
        macro_rules! override_bool {
            ($env:expr, $key:expr, $target:expr) => {
                if let Some(v) = env_bool($env)? {
                    $target = v;
                    overridden.insert($key.to_string());
                }
            };
        }
        macro_rules! override_u64 {
            ($env:expr, $key:expr, $target:expr) => {
                if let Some(v) = env_u64($env)? {
                    $target = v;
                    overridden.insert($key.to_string());
                }
            };
        }
        macro_rules! override_usize {
            ($env:expr, $key:expr, $target:expr) => {
                if let Some(v) = env_usize($env)? {
                    $target = v;
                    overridden.insert($key.to_string());
                }
            };
        }

        // Server
        override_str!("BIND_ADDR", "server.bind_addr", file.server.bind_addr);
        if let Some(p) = env_u64("PORT")? {
            let p16 = u16::try_from(p)
                .map_err(|_| ConfigError::InvalidValue("PORT", p.to_string()))?;
            file.server.port = p16;
            overridden.insert("server.port".to_string());
        }
        override_opt_str!("SECRET_KEY", "server.secret_key", file.server.secret_key);
        override_opt_str!(
            "STREAM_SIGNING_SECRET",
            "server.stream_signing_secret",
            file.server.stream_signing_secret
        );
        override_opt_str!(
            "PUBLIC_BASE_URL",
            "server.public_base_url",
            file.server.public_base_url
        );
        override_bool!("REQUIRE_AUTH", "server.require_auth", file.server.require_auth);
        override_bool!(
            "TRUST_PROXY_HEADERS",
            "server.trust_proxy_headers",
            file.server.trust_proxy_headers
        );

        // Proxy
        override_bool!(
            "DIRECT_LINK_MODE",
            "proxy.direct_link_mode",
            file.proxy.direct_link_mode
        );
        override_bool!(
            "ALLOW_TORRENT_STREAMS",
            "proxy.allow_torrent_streams",
            file.proxy.allow_torrent_streams
        );
        override_usize!(
            "RING_BUFFER_MB",
            "proxy.ring_buffer_mb",
            file.proxy.ring_buffer_mb
        );
        override_usize!(
            "CHUNK_SIZE_KB",
            "proxy.chunk_size_kb",
            file.proxy.chunk_size_kb
        );
        override_usize!(
            "PREFETCH_WORKERS",
            "proxy.prefetch_workers",
            file.proxy.prefetch_workers
        );
        override_usize!(
            "HEAD_PREFETCH_KB",
            "proxy.head_prefetch_kb",
            file.proxy.head_prefetch_kb
        );
        override_usize!(
            "TAIL_PREFETCH_KB",
            "proxy.tail_prefetch_kb",
            file.proxy.tail_prefetch_kb
        );
        override_u64!(
            "IDLE_TIMEOUT_SECS",
            "proxy.idle_timeout_secs",
            file.proxy.idle_timeout_secs
        );
        override_u64!(
            "STREAM_TOKEN_TTL_SECS",
            "proxy.stream_token_ttl_secs",
            file.proxy.stream_token_ttl_secs
        );
        override_usize!(
            "HLS_MAX_CONCURRENT_SEGS",
            "proxy.hls_max_concurrent_segs",
            file.proxy.hls_max_concurrent_segs
        );

        // Resolution
        override_u64!(
            "FOURK_WAIT_MS",
            "resolution.fourk_wait_ms",
            file.resolution.fourk_wait_ms
        );
        override_u64!(
            "FOURK_GRACE_MS",
            "resolution.fourk_grace_ms",
            file.resolution.fourk_grace_ms
        );
        override_u64!(
            "HARD_DEADLINE_MS",
            "resolution.hard_deadline_ms",
            file.resolution.hard_deadline_ms
        );
        override_u64!(
            "BG_UPGRADE_CAP_MS",
            "resolution.bg_upgrade_cap_ms",
            file.resolution.bg_upgrade_cap_ms
        );
        override_u64!(
            "STREAM_CACHE_TTL_SECS",
            "resolution.stream_cache_ttl_secs",
            file.resolution.stream_cache_ttl_secs
        );
        override_u64!(
            "PROVIDER_COOLDOWN_SECS",
            "resolution.provider_cooldown_secs",
            file.resolution.provider_cooldown_secs
        );
        override_str!(
            "SQLITE_PATH",
            "resolution.sqlite_path",
            file.resolution.sqlite_path
        );
        override_bool!(
            "STRICT_QUALITY_ONLY",
            "resolution.strict_quality_only",
            file.resolution.strict_quality_only
        );
        override_bool!(
            "ENGLISH_FIRST",
            "resolution.english_first",
            file.resolution.english_first
        );
        if let Some(langs) = env_csv("BLOCKED_AUDIO_LANGUAGES") {
            file.resolution.blocked_audio_languages =
                langs.into_iter().map(|s| s.to_ascii_lowercase()).collect();
            overridden.insert("resolution.blocked_audio_languages".to_string());
        }

        // Providers
        override_bool!(
            "ENABLE_4KHDHUB",
            "providers.enable_4khdhub",
            file.providers.enable_4khdhub
        );
        if let Some(urls) = env_csv("FOURKHDHUB_URLS") {
            file.providers.fourkhdhub_urls = urls;
            overridden.insert("providers.fourkhdhub_urls".to_string());
        }
        override_bool!(
            "ENABLE_VIDROCK",
            "providers.enable_vidrock",
            file.providers.enable_vidrock
        );
        override_str!(
            "VIDROCK_BASE_URL",
            "providers.vidrock_base_url",
            file.providers.vidrock_base_url
        );
        override_bool!(
            "ENABLE_OPENSUBTITLES",
            "providers.enable_opensubtitles",
            file.providers.enable_opensubtitles
        );
        override_str!(
            "OPENSUBTITLES_URL",
            "providers.opensubtitles_url",
            file.providers.opensubtitles_url
        );
        override_str!(
            "CINEMETA_BASE_URL",
            "providers.cinemeta_base_url",
            file.providers.cinemeta_base_url
        );
        override_u64!(
            "UPSTREAM_TIMEOUT_MS",
            "providers.upstream_timeout_ms",
            file.providers.upstream_timeout_ms
        );
        override_bool!(
            "ALLOW_LOCAL_UPSTREAMS",
            "providers.allow_local_upstreams",
            file.providers.allow_local_upstreams
        );
        override_opt_str!(
            "REMOTE_CONFIG_URL",
            "providers.remote_config_url",
            file.providers.remote_config_url
        );
        override_opt_str!(
            "TMDB_API_KEY",
            "providers.tmdb_api_key",
            file.providers.tmdb_api_key
        );
        if let Some(urls) = env_csv("UPSTREAM_ADDON_URLS") {
            file.providers.upstream_addons = urls
                .into_iter()
                .map(|u| make_upstream_entry(&u, true))
                .collect();
            overridden.insert("providers.upstream_addons".to_string());
        }

        // Clamp sane operational bounds
        file.proxy.ring_buffer_mb = file.proxy.ring_buffer_mb.clamp(32, 512);
        file.proxy.chunk_size_kb = file.proxy.chunk_size_kb.clamp(64, 8192);
        file.proxy.prefetch_workers = file.proxy.prefetch_workers.clamp(1, 16);
        file.proxy.head_prefetch_kb = file.proxy.head_prefetch_kb.clamp(256, 8192);
        file.proxy.tail_prefetch_kb = file.proxy.tail_prefetch_kb.clamp(256, 8192);
        file.proxy.hls_max_concurrent_segs = file.proxy.hls_max_concurrent_segs.clamp(2, 32);
        file.resolution.fourk_wait_ms = file.resolution.fourk_wait_ms.clamp(500, 10000);
        file.resolution.fourk_grace_ms = file.resolution.fourk_grace_ms.clamp(0, 3000);
        file.resolution.hard_deadline_ms = file.resolution.hard_deadline_ms.clamp(2000, 15000);
        file.resolution.bg_upgrade_cap_ms = file.resolution.bg_upgrade_cap_ms.clamp(3000, 30000);
        file.providers.upstream_timeout_ms = file.providers.upstream_timeout_ms.clamp(1000, 10000);

        let auth_mode = resolve_auth_mode(&file.server)?;
        let fp = compute_config_fingerprint(&file);
        let sqlite_path = PathBuf::from(&file.resolution.sqlite_path);

        Ok(Self {
            file,
            config_path: config_path.to_path_buf(),
            sqlite_path,
            auth_mode,
            config_epoch: 1,
            config_fingerprint: fp,
            overridden_by_env: overridden,
            allow_insecure_test_upstream: false,
        })
    }

    pub fn ring_buffer_bytes(&self) -> usize {
        self.file.proxy.ring_buffer_mb * 1024 * 1024
    }

    pub fn chunk_size_bytes(&self) -> usize {
        self.file.proxy.chunk_size_kb * 1024
    }

    pub fn head_prefetch_bytes(&self) -> usize {
        self.file.proxy.head_prefetch_kb * 1024
    }

    pub fn tail_prefetch_bytes(&self) -> usize {
        self.file.proxy.tail_prefetch_kb * 1024
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_mode_fail_closed_matrix() {
        let mut s = ServerSection::default();
        assert_eq!(resolve_auth_mode(&s).unwrap(), AuthMode::LocalOpen);

        s.bind_addr = "0.0.0.0".to_string();
        assert!(resolve_auth_mode(&s).is_err());

        s.secret_key = Some("too_short".to_string());
        assert!(resolve_auth_mode(&s).is_err());

        s.secret_key = Some("a".repeat(32));
        assert_eq!(resolve_auth_mode(&s).unwrap(), AuthMode::SecretPath);

        s.bind_addr = "127.0.0.1".to_string();
        s.public_base_url = Some("https://veloce.example.com".to_string());
        s.secret_key = None;
        assert!(resolve_auth_mode(&s).is_err());
    }

    #[test]
    fn normalize_upstream_strips_manifest() {
        assert_eq!(
            normalize_upstream_base("stremio://torrentio.strem.fun/quality=4k/manifest.json"),
            "https://torrentio.strem.fun/quality=4k"
        );
        let entry = make_upstream_entry("https://torrentio.strem.fun/realdebrid=SECRETKEY/manifest.json", true);
        assert_eq!(entry.label, "Torrentio");
        assert!(!entry.id.contains("SECRETKEY"));
    }
}

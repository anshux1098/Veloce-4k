use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use hmac::{Hmac, Mac};
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use sha2::{Digest, Sha256};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use subtle::ConstantTimeEq;
use url::Url;

type HmacSha256 = Hmac<Sha256>;
const TOKEN_DOMAIN_SEP: &[u8] = b"veloce-4k:token:v1";

pub fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

pub fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Constant-time string comparison (prevents timing side-channels on SECRET_KEY / CSRF).
pub fn constant_time_eq(a: &str, b: &str) -> bool {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    if ab.len() != bb.len() {
        return false;
    }
    ab.ct_eq(bb).into()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum TokenKind {
    Play = 1,
    HlsAsset = 2,
    Sub = 3,
}

impl TokenKind {
    fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(TokenKind::Play),
            2 => Some(TokenKind::HlsAsset),
            3 => Some(TokenKind::Sub),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TokenVerifyError {
    Malformed,
    Expired,
    InvalidSignature,
    WrongKind,
}

#[derive(Debug, Clone)]
pub struct TokenSigner {
    key: Arc<[u8; 32]>,
}

impl TokenSigner {
    /// Derive a 32-byte domain-separated HMAC key.
    /// When both secrets are empty/omitted (`AuthMode::LocalOpen`), generates a fresh
    /// CSPRNG ephemeral key so tokens are NEVER signed with an empty string.
    pub fn new(secret_key: Option<&str>, signing_secret: Option<&str>) -> Self {
        let key_bytes: [u8; 32] = if let Some(explicit) = signing_secret
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let mut h = Sha256::new();
            h.update(TOKEN_DOMAIN_SEP);
            h.update(b":explicit:");
            h.update(explicit.as_bytes());
            h.finalize().into()
        } else if let Some(sk) = secret_key.map(str::trim).filter(|s| !s.is_empty()) {
            let mut h = Sha256::new();
            h.update(TOKEN_DOMAIN_SEP);
            h.update(b":derived:");
            h.update(sk.as_bytes());
            h.finalize().into()
        } else {
            let mut random = [0u8; 32];
            rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut random);
            random
        };
        Self {
            key: Arc::new(key_bytes),
        }
    }

    pub fn sign(&self, kind: TokenKind, target_id: &str, ttl_secs: u64) -> String {
        let exp = now_unix_secs().saturating_add(ttl_secs);
        let mut nonce = [0u8; 8];
        rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut nonce);
        let payload = format!("{}|{target_id}|{exp}|{}", kind as u8, hex::encode(nonce));
        let mac = self.compute_mac(payload.as_bytes());
        format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(payload.as_bytes()),
            URL_SAFE_NO_PAD.encode(mac)
        )
    }

    pub fn verify(&self, expected_kind: TokenKind, token: &str) -> Result<String, TokenVerifyError> {
        let (p_b64, s_b64) = token.split_once('.').ok_or(TokenVerifyError::Malformed)?;
        if s_b64.contains('.') {
            return Err(TokenVerifyError::Malformed);
        }
        let payload_bytes = URL_SAFE_NO_PAD
            .decode(p_b64)
            .map_err(|_| TokenVerifyError::Malformed)?;
        let sig_bytes = URL_SAFE_NO_PAD
            .decode(s_b64)
            .map_err(|_| TokenVerifyError::Malformed)?;
        let expected_mac = self.compute_mac(&payload_bytes);
        if sig_bytes.len() != expected_mac.len()
            || !bool::from(sig_bytes.ct_eq(&expected_mac))
        {
            return Err(TokenVerifyError::InvalidSignature);
        }
        let payload =
            std::str::from_utf8(&payload_bytes).map_err(|_| TokenVerifyError::Malformed)?;
        let mut parts = payload.split('|');
        let kind_u8 = parts
            .next()
            .and_then(|s| s.parse::<u8>().ok())
            .ok_or(TokenVerifyError::Malformed)?;
        let target_id = parts.next().ok_or(TokenVerifyError::Malformed)?;
        let exp = parts
            .next()
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or(TokenVerifyError::Malformed)?;
        let _nonce = parts.next().ok_or(TokenVerifyError::Malformed)?;
        if parts.next().is_some() || target_id.is_empty() {
            return Err(TokenVerifyError::Malformed);
        }
        let kind = TokenKind::from_u8(kind_u8).ok_or(TokenVerifyError::Malformed)?;
        if kind != expected_kind {
            return Err(TokenVerifyError::WrongKind);
        }
        if exp < now_unix_secs() {
            return Err(TokenVerifyError::Expired);
        }
        Ok(target_id.to_string())
    }

    fn compute_mac(&self, data: &[u8]) -> [u8; 32] {
        let mut mac = HmacSha256::new_from_slice(&*self.key).expect("HMAC accepts any key size");
        mac.update(TOKEN_DOMAIN_SEP);
        mac.update(data);
        mac.finalize().into_bytes().into()
    }
}

/// Strictly check whether an IP address is globally routable (blocks private/loopback/IMDS/CGNAT/mapped/NAT64/6to4/Teredo).
pub fn is_globally_routable(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_globally_routable_v4(v4),
        IpAddr::V6(v6) => is_globally_routable_v6(v6),
    }
}

fn is_globally_routable_v4(ip: Ipv4Addr) -> bool {
    let o = ip.octets();
    if ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_broadcast()
        || ip.is_multicast()
        || ip.is_unspecified()
        || ip.is_documentation()
    {
        return false;
    }
    // 0.0.0.0/8, CGNAT 100.64.0.0/10, benchmarking 198.18.0.0/15, reserved 240.0.0.0/4
    if o[0] == 0
        || (o[0] == 100 && (64..=127).contains(&o[1]))
        || (o[0] == 198 && (18..=19).contains(&o[1]))
        || o[0] >= 240
    {
        return false;
    }
    true
}

fn is_globally_routable_v6(ip: Ipv6Addr) -> bool {
    if ip.is_loopback() || ip.is_unspecified() || ip.is_multicast() {
        return false;
    }
    let seg = ip.segments();
    // ULA fc00::/7, link-local fe80::/10, documentation 2001:db8::/32
    if (seg[0] & 0xfe00) == 0xfc00
        || (seg[0] & 0xffc0) == 0xfe80
        || (seg[0] == 0x2001 && seg[1] == 0x0db8)
    {
        return false;
    }
    // IPv4-mapped ::ffff:0:0/96
    if let Some(v4) = ip.to_ipv4_mapped() {
        return is_globally_routable_v4(v4);
    }
    // NAT64 64:ff9b::/96 and 64:ff9b:1::/48
    if seg[0] == 0x0064 && seg[1] == 0xff9b {
        let v4 = Ipv4Addr::new(
            (seg[6] >> 8) as u8,
            (seg[6] & 0xff) as u8,
            (seg[7] >> 8) as u8,
            (seg[7] & 0xff) as u8,
        );
        return is_globally_routable_v4(v4);
    }
    // 6to4 2002::/16
    if seg[0] == 0x2002 {
        return false;
    }
    // Teredo 2001:0000::/32
    if seg[0] == 0x2001 && seg[1] == 0x0000 {
        return false;
    }
    true
}

pub fn is_blocked_hostname(host: &str) -> bool {
    let h = host.trim().trim_end_matches('.').to_ascii_lowercase();
    h.is_empty()
        || h == "localhost"
        || h.ends_with(".localhost")
        || h.ends_with(".local")
        || h.ends_with(".internal")
        || h == "metadata.google.internal"
}

/// Fast synchronous SSRF URL guard. Rejects non-HTTPS (unless `allow_http`), blocked hostnames,
/// non-global IP literals, and `data:`/`file:`/`ftp:` schemes.
pub fn validate_outbound_url(raw_url: &str, allow_http: bool, allow_local: bool) -> bool {
    let Ok(u) = Url::parse(raw_url.trim()) else {
        return false;
    };
    match u.scheme() {
        "https" => {}
        "http" if allow_http => {}
        _ => return false,
    }
    if !u.username().is_empty() || u.password().is_some() {
        return false;
    }
    let Some(host) = u.host_str() else {
        return false;
    };
    if allow_local {
        return true;
    }
    if is_blocked_hostname(host) {
        return false;
    }
    let stripped = host.trim_matches(|c| c == '[' || c == ']');
    if let Ok(ip) = stripped.parse::<IpAddr>() {
        return is_globally_routable(ip);
    }
    true
}

/// DNS resolver that fails closed if ANY resolved IP for a hostname is non-global (prevents DNS rebinding SSRF).
#[derive(Debug, Clone)]
pub struct AntiRebindResolver {
    pub allow_local: bool,
}

impl Resolve for AntiRebindResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str().to_string();
        let allow_local = self.allow_local;
        Box::pin(async move {
            if !allow_local && is_blocked_hostname(&host) {
                return Err(Box::new(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "blocked hostname",
                )) as Box<dyn std::error::Error + Send + Sync>);
            }
            let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), 0)).await?.collect();
            if addrs.is_empty() {
                return Err(Box::new(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    "dns returned no addresses",
                )) as Box<dyn std::error::Error + Send + Sync>);
            }
            if !allow_local {
                for sa in &addrs {
                    if !is_globally_routable(sa.ip()) {
                        return Err(Box::new(std::io::Error::new(
                            std::io::ErrorKind::PermissionDenied,
                            "resolved to non-global ip",
                        )) as Box<dyn std::error::Error + Send + Sync>);
                    }
                }
            }
            Ok(Box::new(addrs.into_iter()) as Addrs)
        })
    }
}

/// Redact paths & query strings from URLs so embedded debrid/API keys NEVER leak into logs or `/health`.
pub fn sanitize_url_for_log(raw: &str) -> String {
    match Url::parse(raw) {
        Ok(u) => {
            let host = u.host_str().unwrap_or("unknown");
            match u.port() {
                Some(p) => format!("{}://{host}:{p}/<redacted>", u.scheme()),
                None => format!("{}://{host}/<redacted>", u.scheme()),
            }
        }
        Err(_) => "<invalid-url>".to_string(),
    }
}

/// Format a `reqwest::Error` without leaking sensitive URL paths/tokens (like Real-Debrid/TorBox keys).
pub fn format_reqwest_err(err: &reqwest::Error) -> String {
    let url_hint = err
        .url()
        .map(|u| sanitize_url_for_log(u.as_str()))
        .unwrap_or_else(|| "<no-url>".to_string());
    let clean = err.to_string();
    let msg = if let Some(u) = err.url() {
        clean.replace(u.as_str(), &url_hint)
    } else {
        clean
    };
    if let Some(status) = err.status() {
        format!("HTTP {} on {url_hint}", status.as_u16())
    } else {
        format!("{msg} ({url_hint})")
    }
}

/// Validate a request `Host` header against localhost allowlist (DNS-rebinding guard for `/configure`).
pub fn is_allowed_localhost_host(host_header: &str, port: u16) -> bool {
    let h = host_header.trim().to_ascii_lowercase();
    h == format!("127.0.0.1:{port}")
        || h == format!("[::1]:{port}")
        || h == format!("localhost:{port}")
        || (port == 80 && (h == "127.0.0.1" || h == "[::1]" || h == "localhost"))
}

/// Mask a URL for safe display in `/configure` UI (preserves scheme + host, masks path/query).
pub fn mask_upstream_url(raw: &str) -> String {
    match Url::parse(raw) {
        Ok(u) => {
            let host = u.host_str().unwrap_or("unknown");
            let has_path = u.path().len() > 1 || u.query().is_some();
            if has_path {
                format!("{}://{host}/••••••", u.scheme())
            } else {
                format!("{}://{host}", u.scheme())
            }
        }
        Err(_) => "••••••".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_signer_roundtrip_and_scoping() {
        let signer = TokenSigner::new(None, None);
        let tok = signer.sign(TokenKind::Play, "tgt-123", 60);
        assert_eq!(signer.verify(TokenKind::Play, &tok).unwrap(), "tgt-123");
        assert_eq!(signer.verify(TokenKind::Sub, &tok), Err(TokenVerifyError::WrongKind));
        let tampered = format!("{tok}x");
        assert!(signer.verify(TokenKind::Play, &tampered).is_err());

        let expired = signer.sign(TokenKind::Play, "tgt-123", 0);
        std::thread::sleep(std::time::Duration::from_millis(1100));
        assert_eq!(signer.verify(TokenKind::Play, &expired), Err(TokenVerifyError::Expired));
    }

    #[test]
    fn ssrf_blocks_private_and_mapped_ips() {
        assert!(!is_globally_routable("127.0.0.1".parse().unwrap()));
        assert!(!is_globally_routable("10.0.0.1".parse().unwrap()));
        assert!(!is_globally_routable("192.168.1.5".parse().unwrap()));
        assert!(!is_globally_routable("169.254.169.254".parse().unwrap()));
        assert!(!is_globally_routable("100.64.0.1".parse().unwrap()));
        assert!(!is_globally_routable("::1".parse().unwrap()));
        assert!(!is_globally_routable("::ffff:127.0.0.1".parse().unwrap()));
        assert!(!is_globally_routable("fc00::1".parse().unwrap()));
        assert!(!is_globally_routable("fe80::1".parse().unwrap()));
        assert!(!is_globally_routable("64:ff9b::127.0.0.1".parse().unwrap()));
        assert!(!is_globally_routable("2002:7f00:0001::".parse().unwrap()));
        assert!(is_globally_routable("1.1.1.1".parse().unwrap()));
        assert!(is_globally_routable("2606:4700:4700::1111".parse().unwrap()));
    }

    #[test]
    fn sanitize_url_hides_debrid_keys() {
        let raw = "https://torrentio.strem.fun/realdebrid=MY_SUPER_SECRET_KEY/stream/movie/tt1234567.json";
        let sanitized = sanitize_url_for_log(raw);
        assert!(!sanitized.contains("MY_SUPER_SECRET_KEY"));
        assert!(sanitized.contains("torrentio.strem.fun"));
    }

    #[test]
    fn localhost_host_guard() {
        assert!(is_allowed_localhost_host("127.0.0.1:7000", 7000));
        assert!(is_allowed_localhost_host("localhost:7000", 7000));
        assert!(is_allowed_localhost_host("[::1]:7000", 7000));
        assert!(!is_allowed_localhost_host("evil.com:7000", 7000));
        assert!(!is_allowed_localhost_host("127.0.0.1:9999", 7000));
    }
}

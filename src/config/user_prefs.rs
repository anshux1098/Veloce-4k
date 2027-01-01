use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use serde::{Deserialize, Serialize};

const MAX_USER_PREFS_B64_LEN: usize = 512;

/// Optional allowlisted per-client URL overrides (`/c/{cfg}/...`).
/// Strictly forbids unknown fields and never accepts URLs or secrets (SSRF-proof).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UserPrefs {
    #[serde(default)]
    pub allow_torrent_streams: Option<bool>,
    #[serde(default)]
    pub direct_link_mode: Option<bool>,
    #[serde(default)]
    pub strict_quality_only: Option<bool>,
    #[serde(default)]
    pub english_first: Option<bool>,
}

impl UserPrefs {
    pub fn decode_b64(encoded: &str) -> Option<Self> {
        let trimmed = encoded.trim();
        if trimmed.is_empty() || trimmed.len() > MAX_USER_PREFS_B64_LEN {
            return None;
        }
        let raw = URL_SAFE_NO_PAD.decode(trimmed).ok()?;
        serde_json::from_slice(&raw).ok()
    }

    pub fn encode_b64(&self) -> String {
        let bytes = serde_json::to_vec(self).unwrap_or_else(|_| b"{}".to_vec());
        URL_SAFE_NO_PAD.encode(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_reject_unknown_fields() {
        let p = UserPrefs {
            allow_torrent_streams: Some(false),
            direct_link_mode: Some(true),
            strict_quality_only: None,
            english_first: Some(true),
        };
        let enc = p.encode_b64();
        assert_eq!(UserPrefs::decode_b64(&enc), Some(p));

        let bad = URL_SAFE_NO_PAD.encode(br#"{"upstream":"http://127.0.0.1"}"#);
        assert!(UserPrefs::decode_b64(&bad).is_none());
    }
}

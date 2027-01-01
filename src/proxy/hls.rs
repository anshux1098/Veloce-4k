use crate::model::RegisteredTarget;
use crate::net::security::{format_reqwest_err, now_unix_secs, validate_outbound_url, TokenKind};
use crate::providers::upstream_addon::read_body_capped;
use crate::proxy::{build_reqwest_headers, ProxyManager, MAX_HLS_PLAYLIST_BYTES};
use anyhow::{anyhow, Result};
use regex::Regex;
use sha2::{Digest, Sha256};
use std::sync::OnceLock;
use url::Url;

/// Rewrite HLS playlists (relative URIs + `#EXT-X-KEY` / `#EXT-X-MAP` / `#EXT-X-MEDIA` / `#EXT-X-I-FRAME-STREAM-INF`),
/// validate every extracted URI against SSRF, and emit signed ephemeral `/hls/{token}` child URLs.
pub async fn fetch_and_rewrite_playlist(
    proxy: &ProxyManager,
    target: &RegisteredTarget,
    public_base: &str,
) -> Result<String> {
    let base_norm = public_base.trim_end_matches('/');
    let cache_key = format!("hls:{}|{base_norm}", target.id);
    if let Some(cached) = proxy.cache.get_hls_manifest(&cache_key) {
        return Ok(cached);
    }

    let cfg = proxy.config.load();
    let allow_local =
        cfg.allow_insecure_test_upstream || cfg.file.providers.allow_local_upstreams;
    if !validate_outbound_url(&target.url, allow_local, allow_local) {
        return Err(anyhow!("HLS playlist URL rejected by SSRF guard"));
    }

    let headers = build_reqwest_headers(&target.headers);
    let resp = proxy
        .api_client
        .get(&target.url)
        .headers(headers)
        .send()
        .await
        .map_err(|e| anyhow!("HLS fetch error: {}", format_reqwest_err(&e)))?;
    if !resp.status().is_success() {
        return Err(anyhow!("HLS upstream HTTP {}", resp.status().as_u16()));
    }
    let final_url = resp.url().clone();
    let raw = read_body_capped(resp, MAX_HLS_PLAYLIST_BYTES).await?;
    let body = String::from_utf8(raw).map_err(|_| anyhow!("HLS playlist is not UTF-8"))?;

    let rewritten = rewrite_m3u8(&body, &final_url, allow_local, |resolved_url| {
        let mut h = Sha256::new();
        h.update(resolved_url.as_bytes());
        let child_id = format!("hls_{}", hex::encode(&h.finalize()[..12]));
        let child = RegisteredTarget {
            id: child_id.clone(),
            url: resolved_url.to_string(),
            headers: target.headers.clone(),
            is_hls: resolved_url.to_ascii_lowercase().contains(".m3u8"),
            known_size: None,
            content_key: target.content_key.clone(),
            media_type: None,
            imdb_id: None,
            season: None,
            episode: None,
            expires_at: now_unix_secs().saturating_add(cfg.file.proxy.stream_token_ttl_secs),
        };
        proxy.cache.register_target(child, true);
        let tok = proxy
            .signer
            .sign(TokenKind::HlsAsset, &child_id, cfg.file.proxy.stream_token_ttl_secs);
        format!("{}/hls/{tok}", public_base.trim_end_matches('/'))
    })?;

    proxy.cache.put_hls_manifest(&cache_key, rewritten.clone(), 30);
    Ok(rewritten)
}

pub fn rewrite_m3u8<F>(
    playlist: &str,
    base_url: &Url,
    allow_local: bool,
    mut sign_uri: F,
) -> Result<String>
where
    F: FnMut(&str) -> String,
{
    static URI_ATTR_RE: OnceLock<Regex> = OnceLock::new();
    let uri_re = URI_ATTR_RE.get_or_init(|| Regex::new(r#"URI="([^"]+)""#).unwrap());

    let mut out = String::with_capacity(playlist.len() + 256);
    for line in playlist.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            out.push('\n');
            continue;
        }
        if trimmed.starts_with('#') {
            if trimmed.starts_with("#EXT-X-KEY:")
                || trimmed.starts_with("#EXT-X-MAP:")
                || trimmed.starts_with("#EXT-X-MEDIA:")
                || trimmed.starts_with("#EXT-X-I-FRAME-STREAM-INF:")
            {
                let mut err_hit = false;
                let replaced = uri_re.replace_all(line, |caps: &regex::Captures| {
                    let raw_uri = caps[1].trim();
                    match resolve_and_validate(base_url, raw_uri, allow_local) {
                        Some(full) => format!("URI=\"{}\"", sign_uri(&full)),
                        None => {
                            err_hit = true;
                            "URI=\"\"".to_string()
                        }
                    }
                });
                if err_hit {
                    return Err(anyhow!("HLS tag URI rejected by SSRF guard"));
                }
                out.push_str(&replaced);
            } else {
                out.push_str(line);
            }
        } else {
            let full = resolve_and_validate(base_url, trimmed, allow_local)
                .ok_or_else(|| anyhow!("HLS segment URI rejected by SSRF guard"))?;
            out.push_str(&sign_uri(&full));
        }
        out.push('\n');
    }
    Ok(out)
}

fn resolve_and_validate(base: &Url, raw: &str, allow_local: bool) -> Option<String> {
    if raw.is_empty() {
        return None;
    }
    let low = raw.to_ascii_lowercase();
    if low.starts_with("data:") || low.starts_with("file:") || low.starts_with("ftp:") {
        return None;
    }
    let joined = base.join(raw).ok()?;
    let s = joined.to_string();
    if !validate_outbound_url(&s, allow_local, allow_local) {
        return None;
    }
    Some(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rewrites_relative_segments_and_aes_key_and_blocks_ssrf() {
        let base = Url::parse("https://cdn.example.com/hls/master/index.m3u8").unwrap();
        let m3u8 = "#EXTM3U\n#EXT-X-KEY:METHOD=AES-128,URI=\"keys/enc.key\"\n#EXTINF:6.0,\n../seg/001.ts?sig=abc\n";
        let out = rewrite_m3u8(m3u8, &base, false, |u| format!("http://127.0.0.1:7000/hls/{}", u.len())).unwrap();
        assert!(out.contains("URI=\"http://127.0.0.1:7000/hls/"));
        assert!(!out.contains("keys/enc.key"));
        assert!(!out.contains("../seg/001.ts"));

        let evil = "#EXTM3U\n#EXT-X-KEY:METHOD=AES-128,URI=\"http://127.0.0.1:8080/secret\"\nseg.ts\n";
        assert!(rewrite_m3u8(evil, &base, false, |u| u.to_string()).is_err());
    }
}

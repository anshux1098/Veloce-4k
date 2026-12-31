use crate::config::UpstreamAddonEntry;
use crate::model::{
    HttpHeaders, MediaSource, StreamCandidate, SubtitleItem,
};
use crate::net::security::{format_reqwest_err, validate_outbound_url};
use crate::providers::ranking::parse_release;
use crate::providers::{BoxFuture, ProviderCapabilities, ProviderOutput, QueryContext, StreamProvider};
use anyhow::{anyhow, Result};
use futures_util::StreamExt;
use regex::Regex;
use serde::Deserialize;
use std::collections::HashMap;
use std::sync::OnceLock;
use std::time::Duration;

pub const MAX_UPSTREAM_JSON_BYTES: usize = 2 * 1024 * 1024;

#[derive(Debug, Deserialize)]
struct UpstreamStreamResponse {
    #[serde(default)]
    streams: Vec<UpstreamStreamItem>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpstreamStreamItem {
    #[serde(default)]
    name: String,
    #[serde(default)]
    title: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    url: Option<String>,
    #[serde(default)]
    info_hash: Option<String>,
    #[serde(default)]
    file_idx: Option<u32>,
    #[serde(default)]
    sources: Vec<String>,
    #[serde(default)]
    behavior_hints: Option<UpstreamHints>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpstreamHints {
    #[serde(default)]
    video_size: Option<u64>,
    #[serde(default)]
    filename: Option<String>,
    #[serde(default)]
    proxy_headers: Option<UpstreamProxyHeaders>,
}

#[derive(Debug, Deserialize)]
struct UpstreamProxyHeaders {
    #[serde(default)]
    request: HashMap<String, String>,
}

/// Generic Stremio-protocol upstream addon aggregator provider.
/// Supports Torrentio, Comet, MediaFusion, StremThru, etc. — BOTH HTTP `url` and P2P `infoHash`.
/// NEVER logs or exposes the full upstream URL (protects embedded debrid API keys).
pub struct UpstreamAddonProvider {
    client: reqwest::Client,
    base_url: String,
    allow_local: bool,
    caps: ProviderCapabilities,
}

impl UpstreamAddonProvider {
    pub fn new(
        client: reqwest::Client,
        entry: &UpstreamAddonEntry,
        timeout_ms: u64,
        allow_local: bool,
    ) -> Self {
        Self {
            client,
            base_url: entry.raw_url.trim().trim_end_matches('/').to_string(),
            allow_local,
            caps: ProviderCapabilities {
                id: entry.id.clone(),
                label: entry.label.clone(),
                can_yield_4k: true,
                yields_torrents: true,
                supports_subtitles: false,
                default_timeout: Duration::from_millis(timeout_ms.clamp(1000, 10_000)),
                requires_tmdb: false,
            },
        }
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }
}

/// Stream-read a response body up to `max_bytes` to prevent OOM from oversized upstream responses.
pub async fn read_body_capped(resp: reqwest::Response, max_bytes: usize) -> Result<Vec<u8>> {
    if let Some(cl) = resp.content_length() {
        if cl as usize > max_bytes {
            return Err(anyhow!("upstream response exceeded {max_bytes} bytes"));
        }
    }
    let mut stream = resp.bytes_stream();
    let mut buf = Vec::with_capacity(8192);
    while let Some(chunk) = stream.next().await {
        let bytes = chunk.map_err(|e| anyhow!("body read error: {}", format_reqwest_err(&e)))?;
        if buf.len().saturating_add(bytes.len()) > max_bytes {
            return Err(anyhow!("upstream response exceeded {max_bytes} bytes"));
        }
        buf.extend_from_slice(&bytes);
    }
    Ok(buf)
}

impl StreamProvider for UpstreamAddonProvider {
    fn capabilities(&self) -> &ProviderCapabilities {
        &self.caps
    }

    fn fetch<'a>(&'a self, ctx: &'a QueryContext<'a>) -> BoxFuture<'a, Result<ProviderOutput>> {
        Box::pin(async move {
            let encoded_id: String =
                url::form_urlencoded::byte_serialize(ctx.content.stremio_id().as_bytes()).collect();
            let req_url = format!(
                "{}/stream/{}/{encoded_id}.json",
                self.base_url,
                ctx.content.media_type.as_str()
            );
            if !validate_outbound_url(&req_url, self.allow_local, self.allow_local) {
                return Err(anyhow!("{} URL rejected by SSRF guard", self.caps.label));
            }

            let resp = self
                .client
                .get(&req_url)
                .header("Accept", "application/json")
                .timeout(self.caps.default_timeout)
                .send()
                .await
                .map_err(|e| anyhow!("{} error: {}", self.caps.label, format_reqwest_err(&e)))?;

            let status = resp.status().as_u16();
            if status == 404 {
                return Ok(ProviderOutput::default());
            }
            if status != 200 {
                return Err(anyhow!("{} HTTP {status}", self.caps.label));
            }

            let raw = read_body_capped(resp, MAX_UPSTREAM_JSON_BYTES).await?;
            let parsed: UpstreamStreamResponse = serde_json::from_slice(&raw)
                .map_err(|_| anyhow!("{} invalid JSON payload", self.caps.label))?;

            let mut streams = Vec::with_capacity(parsed.streams.len());
            for item in parsed.streams {
                if let Some(cand) = convert_upstream_item(
                    item,
                    &self.caps.id,
                    &self.caps.label,
                    self.allow_local,
                    ctx.allow_torrents,
                ) {
                    streams.push(cand);
                }
            }

            Ok(ProviderOutput {
                streams,
                subtitles: Vec::<SubtitleItem>::new(),
            })
        })
    }
}

fn convert_upstream_item(
    item: UpstreamStreamItem,
    provider_id: &str,
    provider_label: &str,
    allow_local: bool,
    allow_torrents: bool,
) -> Option<StreamCandidate> {
    let text_blob = format!("{} {} {}", item.name, item.title, item.description);
    let hint_filename = item
        .behavior_hints
        .as_ref()
        .and_then(|h| h.filename.clone())
        .filter(|s| !s.trim().is_empty());
    let explicit_size = item.behavior_hints.as_ref().and_then(|h| h.video_size);

    let req_headers = item
        .behavior_hints
        .as_ref()
        .and_then(|h| h.proxy_headers.as_ref())
        .map(|ph| extract_headers(&ph.request))
        .unwrap_or_default();

    // Prefer HTTP `url` if present and passes SSRF; otherwise fall back to P2P `infoHash`.
    let http_source = item.url.as_deref().map(str::trim).filter(|s| !s.is_empty()).and_then(|u| {
        if !validate_outbound_url(u, allow_local, allow_local) {
            return None;
        }
        let is_hls = u.to_ascii_lowercase().contains(".m3u8");
        let direct_link_safe = !req_headers.requires_proxy() && u.starts_with("https://");
        Some(MediaSource::Http {
            url: u.to_string(),
            is_hls,
            headers: req_headers.clone(),
            direct_link_safe,
        })
    });

    let source = if let Some(hsrc) = http_source {
        hsrc
    } else if allow_torrents {
        let raw_hash = item.info_hash.as_deref()?.trim();
        let info_hash = normalize_info_hash(raw_hash)?;
        let sources = filter_tracker_sources(item.sources);
        let seeders = parse_seeders(&text_blob);
        MediaSource::Torrent {
            info_hash,
            file_idx: item.file_idx,
            sources,
            seeders,
        }
    } else {
        return None;
    };

    let url_hint = match &source {
        MediaSource::Http { url, .. } => url.as_str(),
        MediaSource::Torrent { .. } => hint_filename.as_deref().unwrap_or(""),
    };

    let rel = parse_release(&text_blob, url_hint, explicit_size);
    let debrid_cached = is_debrid_cached_marker(&text_blob);
    let display_filename = hint_filename.or_else(|| {
        let first_line = if !item.title.trim().is_empty() {
            item.title.lines().find(|l| !l.trim().is_empty())
        } else {
            item.description.lines().find(|l| !l.trim().is_empty())
        };
        first_line.map(|s| s.trim().to_string())
    });

    Some(StreamCandidate {
        provider_id: provider_id.to_string(),
        provider_label: provider_label.to_string(),
        source,
        resolution: rel.resolution,
        source_tier: rel.source_tier,
        hdr: rel.hdr,
        video_codec: rel.video_codec,
        audio_codec: rel.audio_codec,
        audio_channels: rel.audio_channels,
        audio_languages: rel.audio_languages,
        is_dual_audio: rel.is_dual_audio,
        container: rel.container,
        file_size_bytes: rel.size_bytes,
        filename: display_filename,
        release_group: None,
        debrid_cached,
        cdn_rank: if debrid_cached { 95 } else { 75 },
        is_fallback: false,
    })
}

fn extract_headers(raw: &HashMap<String, String>) -> HttpHeaders {
    let mut out = HttpHeaders::default();
    for (k, v) in raw {
        match k.to_ascii_lowercase().as_str() {
            "referer" => out.referer = Some(v.clone()),
            "origin" => out.origin = Some(v.clone()),
            "user-agent" => out.user_agent = Some(v.clone()),
            "cookie" => out.cookie = Some(v.clone()),
            _ => {
                out.extra.insert(k.clone(), v.clone());
            }
        }
    }
    out
}

pub fn normalize_info_hash(raw: &str) -> Option<String> {
    let s = raw.trim();
    if s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Some(s.to_ascii_lowercase());
    }
    // Support 32-char Base32 BitTorrent v1 info-hashes
    if s.len() == 32 && s.bytes().all(|b| matches!(b, b'A'..=b'Z' | b'a'..=b'z' | b'2'..=b'7')) {
        let mut bits: u32 = 0;
        let mut bit_count = 0;
        let mut bytes = Vec::with_capacity(20);
        for b in s.bytes() {
            let val = match b {
                b'A'..=b'Z' => b - b'A',
                b'a'..=b'z' => b - b'a',
                b'2'..=b'7' => b - b'2' + 26,
                _ => return None,
            } as u32;
            bits = (bits << 5) | val;
            bit_count += 5;
            if bit_count >= 8 {
                bit_count -= 8;
                bytes.push(((bits >> bit_count) & 0xff) as u8);
            }
        }
        if bytes.len() == 20 {
            return Some(hex::encode(bytes));
        }
    }
    None
}

fn filter_tracker_sources(sources: Vec<String>) -> Vec<String> {
    sources
        .into_iter()
        .filter(|s| {
            let low = s.trim().to_ascii_lowercase();
            low.starts_with("tracker:udp://")
                || low.starts_with("tracker:http://")
                || low.starts_with("tracker:https://")
                || low.starts_with("tracker:wss://")
                || (low.starts_with("dht:") && low.len() == 44)
        })
        .take(20)
        .collect()
}

fn parse_seeders(text: &str) -> Option<u32> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| Regex::new(r"(?:👤\s*|seeders?:?\s*|S:\s*)(\d+)").unwrap());
    re.captures(text).and_then(|c| c[1].parse::<u32>().ok())
}

fn is_debrid_cached_marker(text: &str) -> bool {
    let up = text.to_ascii_uppercase();
    up.contains("[RD+]")
        || up.contains("[AD+]")
        || up.contains("[TB+]")
        || up.contains("[PM+]")
        || up.contains("[DL+]")
        || up.contains("⚡")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_http_and_infohash_items() {
        let http_item = UpstreamStreamItem {
            name: "Torrentio\n4k".to_string(),
            title: "Movie.2024.2160p.REMUX.DV.HDR10+.TrueHD.Atmos\n👤 120 💾 58.4 GB [RD+]".to_string(),
            description: String::new(),
            url: Some("https://cdn.debrid.example/movie.mkv".to_string()),
            info_hash: None,
            file_idx: None,
            sources: vec![],
            behavior_hints: None,
        };
        let c = convert_upstream_item(http_item, "upstream:t:1", "Torrentio", false, true).unwrap();
        assert!(matches!(c.source, MediaSource::Http { direct_link_safe: true, .. }));
        assert!(c.debrid_cached);

        let p2p_item = UpstreamStreamItem {
            name: "Torrentio\n4k".to_string(),
            title: "Movie.2024.2160p.BluRay.HEVC\n👤 45 💾 18.2 GB".to_string(),
            description: String::new(),
            url: None,
            info_hash: Some("ABCDEF0123456789ABCDEF0123456789ABCDEF01".to_string()),
            file_idx: Some(2),
            sources: vec![
                "tracker:udp://tracker.example:6969/announce".to_string(),
                "javascript:alert(1)".to_string(),
            ],
            behavior_hints: None,
        };
        assert!(convert_upstream_item(
            UpstreamStreamItem {
                name: p2p_item.name.clone(),
                title: p2p_item.title.clone(),
                description: String::new(),
                url: None,
                info_hash: p2p_item.info_hash.clone(),
                file_idx: p2p_item.file_idx,
                sources: p2p_item.sources.clone(),
                behavior_hints: None,
            },
            "upstream:t:1",
            "Torrentio",
            false,
            false,
        )
        .is_none());

        let t = convert_upstream_item(p2p_item, "upstream:t:1", "Torrentio", false, true).unwrap();
        match t.source {
            MediaSource::Torrent { info_hash, file_idx, sources, seeders } => {
                assert_eq!(info_hash, "abcdef0123456789abcdef0123456789abcdef01");
                assert_eq!(file_idx, Some(2));
                assert_eq!(sources.len(), 1);
                assert_eq!(seeders, Some(45));
            }
            _ => panic!("expected torrent"),
        }
    }
}

use crate::config::user_prefs::UserPrefs;
use crate::model::{
    ContentId, MediaSource, RegisteredTarget, StremioBehaviorHints, StremioProxyHeaders,
    StremioStream, StremioSubtitle, VeloceStreamMeta,
};
use crate::net::security::{now_unix_secs, TokenKind};
use crate::providers::ranking::{
    build_binge_group, filter_dedup_and_rank, format_stream_card, select_with_http_reserve,
};
use crate::server::{infer_public_base, AppState, PrebuiltStreamResponse};
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use bytes::Bytes;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::Arc;

pub async fn get_manifest() -> impl IntoResponse {
    build_manifest_json()
}

pub async fn get_manifest_cfg(Path(_cfg): Path<String>) -> impl IntoResponse {
    build_manifest_json()
}

fn build_manifest_json() -> Response {
    let manifest = json!({
        "id": "org.veloce4k.addon",
        "version": env!("CARGO_PKG_VERSION"),
        "name": "veloce-4k",
        "description": "Fast desktop-first 4K Stremio & Nuvio addon with zero-account sources, pluggable upstream aggregation (HTTP + P2P infoHash), and bounded-RAM parallel Range proxy.",
        "resources": ["stream", "subtitles"],
        "types": ["movie", "series"],
        "catalogs": [],
        "idPrefixes": ["tt"],
        "behaviorHints": {
            "configurable": true,
            "configurationRequired": false
        }
    });
    (
        StatusCode::OK,
        [(header::CACHE_CONTROL, HeaderValue::from_static("public, max-age=3600"))],
        Json(manifest),
    )
        .into_response()
}

pub async fn get_stream(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((media_type, id)): Path<(String, String)>,
) -> Response {
    handle_stream(state, headers, &media_type, &id, None).await
}

pub async fn get_stream_extra(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((media_type, id, _extra)): Path<(String, String, String)>,
) -> Response {
    handle_stream(state, headers, &media_type, &id, None).await
}

pub async fn get_stream_cfg(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((cfg_b64, media_type, id)): Path<(String, String, String)>,
) -> Response {
    let prefs = UserPrefs::decode_b64(&cfg_b64);
    handle_stream(state, headers, &media_type, &id, prefs.as_ref()).await
}

pub async fn get_stream_cfg_extra(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((cfg_b64, media_type, id, _extra)): Path<(String, String, String, String)>,
) -> Response {
    let prefs = UserPrefs::decode_b64(&cfg_b64);
    handle_stream(state, headers, &media_type, &id, prefs.as_ref()).await
}

async fn handle_stream(
    state: Arc<AppState>,
    headers: HeaderMap,
    media_type: &str,
    raw_id: &str,
    prefs: Option<&UserPrefs>,
) -> Response {
    let Ok(content) = ContentId::parse(media_type, raw_id) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "streams": [] }))).into_response();
    };

    let (bundle, _cache_hit) = match state.engine.resolve_streams_bundle(&content).await {
        Ok(b) => b,
        Err(_) => {
            return (
                StatusCode::OK,
                [(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))],
                Json(json!({ "streams": [] })),
            )
                .into_response();
        }
    };

    let cfg = state.engine.active_config();
    let public_base = infer_public_base(&headers, &state);
    let client_direct = headers
        .get("x-veloce-client")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().eq_ignore_ascii_case("nuvio-rs"))
        .unwrap_or(false);
    let prefs_key = prefs.map(|p| p.encode_b64()).unwrap_or_default();
    let resp_cache_key = format!(
        "{}|{prefs_key}|{}|{public_base}",
        content.cache_key(),
        if client_direct { "direct" } else { "std" }
    );
    let now = now_unix_secs();

    // Zero-copy fast path: serve pre-ranked, pre-serialized JSON Bytes directly (~0.2ms, zero allocations).
    if let Some(hit) = state.prebuilt_streams.get(&resp_cache_key) {
        if hit.bundle_updated_at_ms == bundle.updated_at_ms
            && hit.config_epoch == cfg.config_epoch
            && hit.expires_at > now
        {
            let mut resp = Response::new(Body::from(hit.body.clone()));
            resp.headers_mut().insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            );
            resp.headers_mut()
                .insert(header::CACHE_CONTROL, hit.cache_control.clone());
            resp.headers_mut()
                .insert(header::VARY, HeaderValue::from_static("X-Veloce-Client"));
            return resp;
        }
    }

    let meta = state.cache.get_imdb_meta(&content.imdb_id, 30 * 86400);
    let ranked_all = filter_dedup_and_rank(&bundle.streams, content.media_type, meta.as_ref(), &cfg, prefs);
    // Reserve up to 15 HTTP/HLS slots alongside the top 40 overall so P2P addons never bury direct streams.
    let ranked = select_with_http_reserve(ranked_all, 40, 15);
    let direct_mode = prefs
        .and_then(|p| p.direct_link_mode)
        .unwrap_or(cfg.file.proxy.direct_link_mode)
        || client_direct;
    let ttl = cfg.file.proxy.stream_token_ttl_secs;

    let has_fallback = ranked.iter().any(|(s, _)| s.is_fallback);
    let mut out_streams = Vec::with_capacity(ranked.len());
    let mut persist_targets = Vec::new();

    for (cand, score) in ranked {
        let (name, description) = format_stream_card(&cand, direct_mode);
        let binge_group = build_binge_group(&cand);
        let not_web_ready = cand.is_not_web_ready().then_some(true);
        let hdr_str = cand.hdr.label();
        let seeders = match &cand.source {
            MediaSource::Torrent { seeders, .. } => *seeders,
            MediaSource::Http { .. } => None,
        };
        let veloce_meta = Some(VeloceStreamMeta {
            provider_id: cand.provider_id.clone(),
            resolution: cand.resolution.label().to_string(),
            hdr: (!hdr_str.is_empty()).then_some(hdr_str),
            source_tier: cand.source_tier.label().to_string(),
            video_codec: cand.video_codec.label().to_string(),
            audio_codec: cand.audio_codec.label().to_string(),
            seeders,
            score,
            is_complete: bundle.is_complete,
            is_fallback: cand.is_fallback,
        });

        match &cand.source {
            MediaSource::Torrent {
                info_hash,
                file_idx,
                sources,
                ..
            } => {
                // P2P infoHash ALWAYS bypasses local HTTP proxy.
                out_streams.push(StremioStream {
                    name,
                    description,
                    url: None,
                    info_hash: Some(info_hash.clone()),
                    file_idx: *file_idx,
                    sources: sources.clone(),
                    behavior_hints: Some(StremioBehaviorHints {
                        binge_group: Some(binge_group),
                        filename: cand.filename.clone(),
                        video_size: cand.file_size_bytes,
                        not_web_ready,
                        proxy_headers: None,
                        veloce: veloce_meta,
                    }),
                });
            }
            MediaSource::Http {
                url,
                is_hls,
                headers: req_headers,
                ..
            } => {
                let (emit_url, proxy_headers) = if direct_mode {
                    let mut ph_map = HashMap::new();
                    if let Some(ref r) = req_headers.referer {
                        ph_map.insert("Referer".to_string(), r.clone());
                    }
                    if let Some(ref o) = req_headers.origin {
                        ph_map.insert("Origin".to_string(), o.clone());
                    }
                    if let Some(ref ua) = req_headers.user_agent {
                        ph_map.insert("User-Agent".to_string(), ua.clone());
                    }
                    if let Some(ref c) = req_headers.cookie {
                        ph_map.insert("Cookie".to_string(), c.clone());
                    }
                    for (k, v) in &req_headers.extra {
                        ph_map.insert(k.clone(), v.clone());
                    }
                    let ph = (!ph_map.is_empty()).then_some(StremioProxyHeaders { request: ph_map });
                    (url.clone(), ph)
                } else {
                    let mut h = Sha256::new();
                    h.update(url.as_bytes());
                    h.update(content.cache_key().as_bytes());
                    let target_id = format!("tgt_{}", hex::encode(&h.finalize()[..12]));
                    let target = RegisteredTarget {
                        id: target_id.clone(),
                        url: url.clone(),
                        headers: req_headers.clone(),
                        is_hls: *is_hls,
                        known_size: cand.file_size_bytes,
                        content_key: Some(content.cache_key()),
                        media_type: Some(content.media_type.as_str().to_string()),
                        imdb_id: Some(content.imdb_id.clone()),
                        season: content.season,
                        episode: content.episode,
                        expires_at: now_unix_secs().saturating_add(ttl),
                    };
                    if *is_hls {
                        state.cache.register_target(target, true);
                    } else {
                        persist_targets.push(target);
                    }
                    let kind = if *is_hls {
                        TokenKind::HlsAsset
                    } else {
                        TokenKind::Play
                    };
                    let route = if *is_hls { "hls" } else { "play" };
                    let tok = state.proxy.signer.sign(kind, &target_id, ttl);
                    (format!("{public_base}/{route}/{tok}"), None)
                };

                out_streams.push(StremioStream {
                    name,
                    description,
                    url: Some(emit_url),
                    info_hash: None,
                    file_idx: None,
                    sources: Vec::new(),
                    behavior_hints: Some(StremioBehaviorHints {
                        binge_group: Some(binge_group),
                        filename: cand.filename.clone(),
                        video_size: cand.file_size_bytes,
                        not_web_ready,
                        proxy_headers,
                        veloce: veloce_meta,
                    }),
                });
            }
        }
    }

    if !persist_targets.is_empty() {
        state.cache.register_targets_batch(persist_targets);
    }

    // Emit `no-store` while bg 4K upgrade is pending, empty, or fallback so Stremio never hides the 4K upgrade.
    let cache_ctrl = if !bundle.is_complete || out_streams.is_empty() || has_fallback {
        HeaderValue::from_static("no-store")
    } else {
        HeaderValue::from_static("public, max-age=300, stale-while-revalidate=900")
    };

    let body_bytes = Bytes::from(
        serde_json::to_vec(&json!({ "streams": out_streams }))
            .unwrap_or_else(|_| b"{\"streams\":[]}".to_vec()),
    );

    if state.prebuilt_streams.len() >= 256 {
        state.prebuilt_streams.retain(|_, v| v.expires_at > now);
        if state.prebuilt_streams.len() >= 256 {
            state.prebuilt_streams.clear();
        }
    }
    state.prebuilt_streams.insert(
        resp_cache_key,
        PrebuiltStreamResponse {
            body: body_bytes.clone(),
            cache_control: cache_ctrl.clone(),
            bundle_updated_at_ms: bundle.updated_at_ms,
            config_epoch: cfg.config_epoch,
            expires_at: bundle.expires_at.min(now.saturating_add(ttl)),
        },
    );

    let mut resp = Response::new(Body::from(body_bytes));
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    resp.headers_mut().insert(header::CACHE_CONTROL, cache_ctrl);
    resp.headers_mut()
        .insert(header::VARY, HeaderValue::from_static("X-Veloce-Client"));
    resp
}

pub async fn post_prewarm(
    State(state): State<Arc<AppState>>,
    Path((media_type, id)): Path<(String, String)>,
) -> Response {
    handle_prewarm(state, &media_type, &id).await
}

pub async fn post_prewarm_cfg(
    State(state): State<Arc<AppState>>,
    Path((_cfg, media_type, id)): Path<(String, String, String)>,
) -> Response {
    handle_prewarm(state, &media_type, &id).await
}

async fn handle_prewarm(state: Arc<AppState>, media_type: &str, raw_id: &str) -> Response {
    let Ok(content) = ContentId::parse(media_type, raw_id) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "queued": false }))).into_response();
    };
    let key = content.cache_key();
    let engine = Arc::clone(&state.engine);
    let c = content.clone();
    tokio::spawn(async move {
        let _ = engine.resolve_streams_bundle(&c).await;
    });
    (
        StatusCode::ACCEPTED,
        Json(json!({ "queued": true, "cacheKey": key })),
    )
        .into_response()
}

pub async fn get_subtitles(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((media_type, id)): Path<(String, String)>,
) -> Response {
    handle_subtitles(state, headers, &media_type, &id, None).await
}

pub async fn get_subtitles_extra(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((media_type, id, extra)): Path<(String, String, String)>,
) -> Response {
    let clean_extra = extra.strip_suffix(".json").unwrap_or(&extra);
    handle_subtitles(state, headers, &media_type, &id, Some(clean_extra)).await
}

pub async fn get_subtitles_cfg(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((_cfg, media_type, id)): Path<(String, String, String)>,
) -> Response {
    handle_subtitles(state, headers, &media_type, &id, None).await
}

pub async fn get_subtitles_cfg_extra(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((_cfg, media_type, id, extra)): Path<(String, String, String, String)>,
) -> Response {
    let clean_extra = extra.strip_suffix(".json").unwrap_or(&extra);
    handle_subtitles(state, headers, &media_type, &id, Some(clean_extra)).await
}

async fn handle_subtitles(
    state: Arc<AppState>,
    headers: HeaderMap,
    media_type: &str,
    raw_id: &str,
    extra: Option<&str>,
) -> Response {
    let Ok(content) = ContentId::parse(media_type, raw_id) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "subtitles": [] }))).into_response();
    };
    let items = state.engine.resolve_subtitles(&content, extra).await;
    let cfg = state.engine.active_config();
    let direct_mode = cfg.file.proxy.direct_link_mode;
    let public_base = infer_public_base(&headers, &state);
    let ttl = cfg.file.proxy.stream_token_ttl_secs;

    let out: Vec<StremioSubtitle> = items
        .into_iter()
        .map(|s| {
            let url = if direct_mode && !s.headers.requires_proxy() {
                s.url
            } else {
                let mut h = Sha256::new();
                h.update(s.url.as_bytes());
                let tid = format!("sub_{}", hex::encode(&h.finalize()[..10]));
                let target = RegisteredTarget {
                    id: tid.clone(),
                    url: s.url,
                    headers: s.headers,
                    is_hls: false,
                    known_size: None,
                    content_key: None,
                    media_type: None,
                    imdb_id: None,
                    season: None,
                    episode: None,
                    expires_at: now_unix_secs().saturating_add(ttl),
                };
                state.cache.register_target(target, true);
                let tok = state.proxy.signer.sign(TokenKind::Sub, &tid, ttl);
                format!("{public_base}/sub/{tok}")
            };
            StremioSubtitle {
                id: s.id,
                url,
                lang: s.lang,
            }
        })
        .collect();

    (
        StatusCode::OK,
        [(header::CACHE_CONTROL, HeaderValue::from_static("public, max-age=1800"))],
        Json(json!({ "subtitles": out })),
    )
        .into_response()
}

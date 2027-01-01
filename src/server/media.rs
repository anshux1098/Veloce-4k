use crate::model::{ContentId, MediaType};
use crate::net::security::{TokenKind, TokenVerifyError};
use crate::proxy::hls::fetch_and_rewrite_playlist;
use crate::proxy::range_ring::parse_http_range_header;
use crate::proxy::build_reqwest_headers;
use crate::server::{infer_public_base, AppState};
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use futures_util::stream;
use serde_json::json;
use std::sync::Arc;

pub async fn get_health(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let cfg = state.engine.active_config();
    Json(json!({
        "status": "ok",
        "version": env!("CARGO_PKG_VERSION"),
        "companionApiVersion": 1,
        "perClientDirectMode": true,
        "prewarmEndpoint": true,
        "fourkhdhubActiveOrigin": state.engine.fourkhdhub_active_origin(),
        "authMode": cfg.auth_mode,
        "directLinkMode": cfg.file.proxy.direct_link_mode,
        "allowTorrentStreams": cfg.file.proxy.allow_torrent_streams,
        "ringBufferMb": cfg.file.proxy.ring_buffer_mb,
        "activeProxySessions": state.proxy.active_sessions(),
        "allocatedBufferBytes": state.proxy.allocated_buffer_bytes(),
        "cache": state.cache.stats(),
        "providers": state.engine.health_providers(),
    }))
}

fn verify_token_status(state: &AppState, kind: TokenKind, token: &str) -> Result<String, StatusCode> {
    state.proxy.signer.verify(kind, token).map_err(|e| match e {
        TokenVerifyError::Expired | TokenVerifyError::Malformed => StatusCode::UNAUTHORIZED,
        TokenVerifyError::InvalidSignature | TokenVerifyError::WrongKind => StatusCode::FORBIDDEN,
    })
}

pub async fn play_proxy(
    State(state): State<Arc<AppState>>,
    method: Method,
    headers: HeaderMap,
    Path(token): Path<String>,
) -> Response {
    if state.engine.active_config().file.proxy.direct_link_mode {
        return StatusCode::FORBIDDEN.into_response();
    }
    let target_id = match verify_token_status(&state, TokenKind::Play, &token) {
        Ok(id) => id,
        Err(code) => return code.into_response(),
    };
    let Some(target) = state.cache.get_target(&target_id) else {
        return StatusCode::NOT_FOUND.into_response();
    };

    // Trigger next-episode prewarming in the background for TV series ONLY on GET (never on HEAD probes).
    if method == Method::GET {
        if let (Some(ref mt), Some(ref imdb), Some(s), Some(e)) = (
            &target.media_type,
            &target.imdb_id,
            target.season,
            target.episode,
        ) {
            if mt == "series" {
                state.engine.spawn_next_episode_prewarm(ContentId {
                    media_type: MediaType::Series,
                    imdb_id: imdb.clone(),
                    season: Some(s),
                    episode: Some(e),
                });
            }
        }
    }

    let session = match state.proxy.get_or_open_session(&target).await {
        Ok(s) => s,
        Err(_) => return StatusCode::BAD_GATEWAY.into_response(),
    };

    if method == Method::HEAD {
        let mut resp = Response::new(Body::empty());
        *resp.status_mut() = StatusCode::OK;
        let h = resp.headers_mut();
        if let Ok(ct) = HeaderValue::from_str(&session.content_type) {
            h.insert(header::CONTENT_TYPE, ct);
        }
        if session.total_size > 0 {
            h.insert(
                header::CONTENT_LENGTH,
                HeaderValue::from_str(&session.total_size.to_string()).unwrap(),
            );
        }
        h.insert(
            header::ACCEPT_RANGES,
            HeaderValue::from_static(if session.range_supported { "bytes" } else { "none" }),
        );
        return resp;
    }

    // Zero-OOM direct streaming fallback when upstream ignores Range or omits Content-Length
    if !session.range_supported || session.total_size == 0 {
        let Ok((upstream, ct)) = session.open_passthrough_stream().await else {
            return StatusCode::BAD_GATEWAY.into_response();
        };
        let body = Body::from_stream(upstream.bytes_stream());
        let mut resp = Response::new(body);
        *resp.status_mut() = StatusCode::OK;
        if let Ok(v) = HeaderValue::from_str(&ct) {
            resp.headers_mut().insert(header::CONTENT_TYPE, v);
        }
        resp.headers_mut()
            .insert(header::ACCEPT_RANGES, HeaderValue::from_static("none"));
        return resp;
    }

    let (start, end, is_partial) = match headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
        Some(r) => match parse_http_range_header(r, session.total_size) {
            Ok((s, e)) => (s, e, true),
            Err(()) => {
                let mut resp = Response::new(Body::empty());
                *resp.status_mut() = StatusCode::RANGE_NOT_SATISFIABLE;
                resp.headers_mut().insert(
                    header::CONTENT_RANGE,
                    HeaderValue::from_str(&format!("bytes */{}", session.total_size)).unwrap(),
                );
                return resp;
            }
        },
        None => (0, session.total_size - 1, false),
    };

    let content_len = end - start + 1;
    let reader_guard = session.acquire_reader();
    let frame_size: u64 = 256 * 1024;
    let body_stream = stream::unfold(
        (Arc::clone(&session), reader_guard, start, end),
        move |(sess, guard, cur, last)| async move {
            if cur > last {
                return None;
            }
            let slice_end = (cur + frame_size - 1).min(last);
            match sess.read_slice(cur, slice_end).await {
                Ok(bytes) if !bytes.is_empty() => {
                    let next = cur + bytes.len() as u64;
                    Some((Ok::<_, std::io::Error>(bytes), (sess, guard, next, last)))
                }
                Ok(_) => None,
                Err(e) => Some((Err(std::io::Error::other(e.to_string())), (sess, guard, last + 1, last))),
            }
        },
    );

    let mut resp = Response::new(Body::from_stream(body_stream));
    *resp.status_mut() = if is_partial {
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    };
    let h = resp.headers_mut();
    if let Ok(ct) = HeaderValue::from_str(&session.content_type) {
        h.insert(header::CONTENT_TYPE, ct);
    }
    h.insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&content_len.to_string()).unwrap(),
    );
    h.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    if is_partial {
        h.insert(
            header::CONTENT_RANGE,
            HeaderValue::from_str(&format!("bytes {start}-{end}/{}", session.total_size)).unwrap(),
        );
    }
    resp
}

pub async fn hls_proxy(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(token): Path<String>,
) -> Response {
    if state.engine.active_config().file.proxy.direct_link_mode {
        return StatusCode::FORBIDDEN.into_response();
    }
    let target_id = match verify_token_status(&state, TokenKind::HlsAsset, &token) {
        Ok(id) => id,
        Err(code) => return code.into_response(),
    };
    let Some(target) = state.cache.get_target(&target_id) else {
        return StatusCode::NOT_FOUND.into_response();
    };

    if target.is_hls {
        let public_base = infer_public_base(&headers, &state);
        match fetch_and_rewrite_playlist(&state.proxy, &target, &public_base).await {
            Ok(body) => (
                StatusCode::OK,
                [(header::CONTENT_TYPE, HeaderValue::from_static("application/vnd.apple.mpegurl"))],
                body,
            )
                .into_response(),
            Err(_) => StatusCode::BAD_GATEWAY.into_response(),
        }
    } else {
        let Ok(_permit) = Arc::clone(&state.proxy.hls_sem).acquire_owned().await else {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        };
        let req_headers = build_reqwest_headers(&target.headers);
        let Ok(resp) = state
            .proxy
            .stream_client
            .get(&target.url)
            .headers(req_headers)
            .send()
            .await
        else {
            return StatusCode::BAD_GATEWAY.into_response();
        };
        if !resp.status().is_success() {
            return StatusCode::BAD_GATEWAY.into_response();
        }
        let ct = resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("video/mp2t")
            .to_string();
        let mut out = Response::new(Body::from_stream(resp.bytes_stream()));
        if let Ok(v) = HeaderValue::from_str(&ct) {
            out.headers_mut().insert(header::CONTENT_TYPE, v);
        }
        out
    }
}

pub async fn sub_proxy(
    State(state): State<Arc<AppState>>,
    Path(token): Path<String>,
) -> Response {
    let target_id = match verify_token_status(&state, TokenKind::Sub, &token) {
        Ok(id) => id,
        Err(code) => return code.into_response(),
    };
    let Some(target) = state.cache.get_target(&target_id) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    match state.proxy.fetch_subtitle_capped(&target).await {
        Ok((bytes, ct)) => {
            let mut resp = Response::new(Body::from(bytes));
            if let Ok(v) = HeaderValue::from_str(&ct) {
                resp.headers_mut().insert(header::CONTENT_TYPE, v);
            }
            resp.headers_mut().insert(
                header::CACHE_CONTROL,
                HeaderValue::from_static("public, max-age=1800"),
            );
            resp
        }
        Err(_) => StatusCode::BAD_GATEWAY.into_response(),
    }
}

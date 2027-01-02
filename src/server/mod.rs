pub mod configure;
pub mod media;
pub mod stremio;

use crate::cache::CacheStore;
use crate::config::persist::generate_secret_hex;
use crate::config::AuthMode;
use crate::engine::VeloceEngine;
use crate::net::security::{constant_time_eq, is_allowed_localhost_host};
use crate::proxy::ProxyManager;
use axum::extract::{Path, Request, State};
use axum::http::{header, HeaderValue, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::Router;
use bytes::Bytes;
use dashmap::DashMap;
use std::sync::Arc;
use std::time::Instant;
use tower_http::cors::{Any, CorsLayer};

#[derive(Clone)]
pub struct PrebuiltStreamResponse {
    pub body: Bytes,
    pub cache_control: HeaderValue,
    pub bundle_updated_at_ms: u64,
    pub config_epoch: u64,
    pub expires_at: u64,
}

pub struct AppState {
    pub engine: Arc<VeloceEngine>,
    pub cache: Arc<CacheStore>,
    pub proxy: ProxyManager,
    pub csrf_token: String,
    pub test_upstream_hits: DashMap<String, Vec<Instant>>,
    pub prebuilt_streams: DashMap<String, PrebuiltStreamResponse>,
}

impl AppState {
    pub fn new(engine: Arc<VeloceEngine>, cache: Arc<CacheStore>, proxy: ProxyManager) -> Self {
        Self {
            engine,
            cache,
            proxy,
            csrf_token: generate_secret_hex(),
            test_upstream_hits: DashMap::new(),
            prebuilt_streams: DashMap::new(),
        }
    }
}

pub fn build_router(state: Arc<AppState>) -> Router {
    let auth_mode = state.engine.active_config().auth_mode;

    let stremio_cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods([Method::GET, Method::HEAD, Method::POST, Method::OPTIONS])
        .allow_headers([
            header::RANGE,
            header::CONTENT_TYPE,
            header::HeaderName::from_static("x-veloce-client"),
        ])
        .expose_headers([
            header::CONTENT_LENGTH,
            header::CONTENT_RANGE,
            header::ACCEPT_RANGES,
            header::VARY,
        ]);

    let stremio_routes = Router::new()
        .route("/manifest.json", get(stremio::get_manifest))
        .route("/c/{cfg}/manifest.json", get(stremio::get_manifest_cfg))
        .route("/stream/{media_type}/{id}", get(stremio::get_stream))
        .route("/stream/{media_type}/{id}/{extra}", get(stremio::get_stream_extra))
        .route("/c/{cfg}/stream/{media_type}/{id}", get(stremio::get_stream_cfg))
        .route(
            "/c/{cfg}/stream/{media_type}/{id}/{extra}",
            get(stremio::get_stream_cfg_extra),
        )
        .route("/subtitles/{media_type}/{id}", get(stremio::get_subtitles))
        .route(
            "/subtitles/{media_type}/{id}/{extra}",
            get(stremio::get_subtitles_extra),
        )
        .route(
            "/c/{cfg}/subtitles/{media_type}/{id}",
            get(stremio::get_subtitles_cfg),
        )
        .route(
            "/c/{cfg}/subtitles/{media_type}/{id}/{extra}",
            get(stremio::get_subtitles_cfg_extra),
        )
        .route("/prewarm/{media_type}/{id}", post(stremio::post_prewarm))
        .route("/c/{cfg}/prewarm/{media_type}/{id}", post(stremio::post_prewarm_cfg))
        .route("/health", get(media::get_health))
        .layer(middleware::from_fn(pna_header_middleware))
        .layer(stremio_cors.clone());

    // Admin / configure routes: NO permissive CORS, strict Host + CSRF guards.
    let mutation_routes = Router::new()
        .route("/api/config", post(configure::post_config_api))
        .route("/api/test-upstream", post(configure::post_test_upstream))
        .layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            configure::csrf_mutation_middleware,
        ));

    let admin_routes = Router::new()
        .route("/", get(root_redirect))
        .route("/configure", get(configure::get_configure_html))
        .route("/api/config", get(configure::get_config_api))
        .merge(mutation_routes)
        .layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            localhost_host_guard,
        ));

    let addon_router = stremio_routes.merge(admin_routes);

    // Top-level HMAC-authenticated media proxy routes (scoped permissive CORS for players).
    let proxy_routes = Router::new()
        .route("/play/{token}", get(media::play_proxy).head(media::play_proxy))
        .route("/hls/{token}", get(media::hls_proxy).head(media::hls_proxy))
        .route("/sub/{token}", get(media::sub_proxy))
        .layer(middleware::from_fn(pna_header_middleware))
        .layer(stremio_cors);

    let mounted = match auth_mode {
        AuthMode::LocalOpen => addon_router,
        AuthMode::SecretPath => Router::new()
            .route("/", get(|| async { StatusCode::NOT_FOUND }))
            .nest(
                "/{secret}",
                addon_router.layer(middleware::from_fn_with_state(
                    Arc::clone(&state),
                    secret_path_middleware,
                )),
            ),
    };

    mounted.merge(proxy_routes).with_state(state)
}

async fn root_redirect(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let cfg = state.engine.active_config();
    match cfg.auth_mode {
        AuthMode::LocalOpen => Redirect::temporary("/configure"),
        AuthMode::SecretPath => {
            let sk = cfg.file.server.secret_key.as_deref().unwrap_or("");
            Redirect::temporary(&format!("/{sk}/configure"))
        }
    }
}

async fn pna_header_middleware(req: Request, next: Next) -> Response {
    let mut resp = next.run(req).await;
    resp.headers_mut().insert(
        "Access-Control-Allow-Private-Network",
        HeaderValue::from_static("true"),
    );
    resp
}

async fn secret_path_middleware(
    State(state): State<Arc<AppState>>,
    Path(secret): Path<String>,
    req: Request,
    next: Next,
) -> Response {
    let cfg = state.engine.active_config();
    let expected = cfg.file.server.secret_key.as_deref().unwrap_or("");
    if expected.is_empty() || !constant_time_eq(&secret, expected) {
        return StatusCode::NOT_FOUND.into_response();
    }
    next.run(req).await
}

async fn localhost_host_guard(
    State(state): State<Arc<AppState>>,
    req: Request,
    next: Next,
) -> Response {
    let cfg = state.engine.active_config();
    if cfg.auth_mode == AuthMode::LocalOpen {
        let host = req
            .headers()
            .get(header::HOST)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if !host.is_empty() && !is_allowed_localhost_host(host, cfg.file.server.port) {
            return StatusCode::FORBIDDEN.into_response();
        }
    }
    next.run(req).await
}

/// Infer safe external base URL without trusting `X-Forwarded-*` unless explicitly enabled.
pub fn infer_public_base(headers: &axum::http::HeaderMap, state: &AppState) -> String {
    let cfg = state.engine.active_config();
    if let Some(ref explicit) = cfg.file.server.public_base_url {
        let trimmed = explicit.trim().trim_end_matches('/');
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    let proto = if cfg.file.server.trust_proxy_headers {
        headers
            .get("x-forwarded-proto")
            .and_then(|v| v.to_str().ok())
            .filter(|&p| p == "https" || p == "http")
            .unwrap_or("http")
    } else {
        "http"
    };
    let raw_host = if cfg.file.server.trust_proxy_headers {
        headers
            .get("x-forwarded-host")
            .or_else(|| headers.get(header::HOST))
            .and_then(|v| v.to_str().ok())
    } else {
        headers.get(header::HOST).and_then(|v| v.to_str().ok())
    };
    if let Some(h) = raw_host {
        let clean = h.trim();
        let safe = !clean.is_empty()
            && !clean.contains('/')
            && !clean.contains('@')
            && !clean.chars().any(char::is_whitespace);
        if safe {
            return format!("{proto}://{clean}");
        }
    }
    format!("http://127.0.0.1:{}", cfg.file.server.port)
}

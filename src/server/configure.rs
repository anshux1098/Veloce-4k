use crate::config::persist::{generate_secret_hex, write_config_atomic};
use crate::config::{
    compute_config_fingerprint, make_upstream_entry, resolve_auth_mode, AuthMode,
};
use crate::net::security::{constant_time_eq, mask_upstream_url, validate_outbound_url};
use crate::providers::upstream_addon::read_body_capped;
use crate::server::{infer_public_base, AppState};
use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

const CONFIGURE_HTML: &str = include_str!("../../assets/configure.html");

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MaskedUpstreamView {
    pub id: String,
    pub label: String,
    pub masked_url: String,
    pub enabled: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpstreamEditItem {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub raw_url: Option<String>,
    #[serde(default)]
    pub unchanged: bool,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfigUpdatePayload {
    pub bind_addr: Option<String>,
    pub port: Option<u16>,
    pub direct_link_mode: Option<bool>,
    pub allow_torrent_streams: Option<bool>,
    pub ring_buffer_mb: Option<usize>,
    pub fourk_wait_ms: Option<u64>,
    pub strict_quality_only: Option<bool>,
    pub english_first: Option<bool>,
    pub blocked_audio_languages: Option<Vec<String>>,
    pub enable_4khdhub: Option<bool>,
    pub enable_vidrock: Option<bool>,
    pub enable_opensubtitles: Option<bool>,
    pub tmdb_api_key: Option<String>,
    pub remote_config_url: Option<String>,
    pub upstream_addons: Option<Vec<UpstreamEditItem>>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TestUpstreamPayload {
    pub url: String,
}

pub async fn get_configure_html(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let rendered = CONFIGURE_HTML.replace("__VELOCE_CSRF_TOKEN__", &state.csrf_token);
    Html(rendered)
}

pub async fn get_config_api(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let cfg = state.engine.active_config();
    let base = infer_public_base(&headers, &state);
    let (manifest_url, deep_link) = build_install_links(&base, cfg.auth_mode, cfg.file.server.secret_key.as_deref());
    let upstreams: Vec<MaskedUpstreamView> = cfg
        .file
        .providers
        .upstream_addons
        .iter()
        .map(|u| MaskedUpstreamView {
            id: u.id.clone(),
            label: u.label.clone(),
            masked_url: mask_upstream_url(&u.raw_url),
            enabled: u.enabled,
        })
        .collect();
    let mut env_keys: Vec<String> = cfg.overridden_by_env.iter().cloned().collect();
    env_keys.sort();

    Json(json!({
        "authMode": cfg.auth_mode,
        "manifestUrl": manifest_url,
        "stremioDeepLink": deep_link,
        "overriddenByEnv": env_keys,
        "server": {
            "bindAddr": cfg.file.server.bind_addr,
            "port": cfg.file.server.port,
            "hasSecretKey": cfg.file.server.secret_key.as_deref().map(|s| !s.is_empty()).unwrap_or(false),
        },
        "proxy": {
            "directLinkMode": cfg.file.proxy.direct_link_mode,
            "allowTorrentStreams": cfg.file.proxy.allow_torrent_streams,
            "ringBufferMb": cfg.file.proxy.ring_buffer_mb,
        },
        "resolution": {
            "fourkWaitMs": cfg.file.resolution.fourk_wait_ms,
            "strictQualityOnly": cfg.file.resolution.strict_quality_only,
            "englishFirst": cfg.file.resolution.english_first,
            "blockedAudioLanguages": cfg.file.resolution.blocked_audio_languages,
        },
        "providers": {
            "enable4khdhub": cfg.file.providers.enable_4khdhub,
            "enableVidrock": cfg.file.providers.enable_vidrock,
            "enableOpensubtitles": cfg.file.providers.enable_opensubtitles,
            "hasTmdbKey": cfg.file.providers.tmdb_api_key.as_deref().map(|s| !s.is_empty()).unwrap_or(false),
            "remoteConfigUrl": cfg.file.providers.remote_config_url,
            "upstreamAddons": upstreams,
        }
    }))
}

fn verify_mutation_guards(headers: &HeaderMap, state: &AppState) -> Result<(), StatusCode> {
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !ct.to_ascii_lowercase().starts_with("application/json") {
        return Err(StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }
    let csrf = headers
        .get("x-veloce-csrf")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !constant_time_eq(csrf, &state.csrf_token) {
        return Err(StatusCode::FORBIDDEN);
    }
    if let Some(sfs) = headers.get("sec-fetch-site").and_then(|v| v.to_str().ok()) {
        if sfs != "same-origin" && sfs != "none" {
            return Err(StatusCode::FORBIDDEN);
        }
    }
    if let (Some(origin), Some(host)) = (
        headers.get(header::ORIGIN).and_then(|v| v.to_str().ok()),
        headers.get(header::HOST).and_then(|v| v.to_str().ok()),
    ) {
        if let Ok(u) = url::Url::parse(origin) {
            let origin_host = match u.port() {
                Some(p) => format!("{}:{}", u.host_str().unwrap_or(""), p),
                None => u.host_str().unwrap_or("").to_string(),
            };
            if !origin_host.eq_ignore_ascii_case(host) {
                return Err(StatusCode::FORBIDDEN);
            }
        } else {
            return Err(StatusCode::FORBIDDEN);
        }
    }
    Ok(())
}

pub async fn csrf_mutation_middleware(
    State(state): State<Arc<AppState>>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    if let Err(code) = verify_mutation_guards(req.headers(), &state) {
        return code.into_response();
    }
    next.run(req).await
}

pub async fn post_config_api(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(payload): Json<ConfigUpdatePayload>,
) -> Response {
    let cur = state.engine.active_config();
    let mut next = (*cur).clone();
    let mut restart_required = false;
    let mut new_secret_generated = false;

    if let Some(bind) = payload.bind_addr {
        let trimmed = bind.trim().to_string();
        if trimmed != next.file.server.bind_addr {
            next.file.server.bind_addr = trimmed;
            restart_required = true;
        }
    }
    if let Some(p) = payload.port {
        if p > 0 && p != next.file.server.port {
            next.file.server.port = p;
            restart_required = true;
        }
    }
    if let Some(v) = payload.direct_link_mode {
        next.file.proxy.direct_link_mode = v;
    }
    if let Some(v) = payload.allow_torrent_streams {
        next.file.proxy.allow_torrent_streams = v;
    }
    if let Some(mb) = payload.ring_buffer_mb {
        next.file.proxy.ring_buffer_mb = mb.clamp(32, 512);
    }
    if let Some(ms) = payload.fourk_wait_ms {
        next.file.resolution.fourk_wait_ms = ms.clamp(500, 10_000);
    }
    if let Some(v) = payload.strict_quality_only {
        next.file.resolution.strict_quality_only = v;
    }
    if let Some(v) = payload.english_first {
        next.file.resolution.english_first = v;
    }
    if let Some(langs) = payload.blocked_audio_languages {
        next.file.resolution.blocked_audio_languages = langs
            .into_iter()
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .collect();
    }
    if let Some(v) = payload.enable_4khdhub {
        next.file.providers.enable_4khdhub = v;
    }
    if let Some(v) = payload.enable_vidrock {
        next.file.providers.enable_vidrock = v;
    }
    if let Some(v) = payload.enable_opensubtitles {
        next.file.providers.enable_opensubtitles = v;
    }
    if let Some(k) = payload.tmdb_api_key {
        let trimmed = k.trim();
        next.file.providers.tmdb_api_key = (!trimmed.is_empty()).then(|| trimmed.to_string());
    }
    if let Some(rc) = payload.remote_config_url {
        let trimmed = rc.trim();
        if trimmed.is_empty() {
            next.file.providers.remote_config_url = None;
        } else if validate_outbound_url(trimmed, false, false) {
            next.file.providers.remote_config_url = Some(trimmed.to_string());
        } else {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "saved": false, "error": "remote_config_url must be a public HTTPS URL" })),
            )
                .into_response();
        }
    }

    // Preserve masked upstream URLs when `{ id, unchanged: true }`.
    if let Some(edits) = payload.upstream_addons {
        let existing_map: HashMap<String, _> = cur
            .file
            .providers
            .upstream_addons
            .iter()
            .map(|u| (u.id.clone(), u.clone()))
            .collect();
        let allow_local =
            cur.allow_insecure_test_upstream || cur.file.providers.allow_local_upstreams;
        let mut rebuilt = Vec::with_capacity(edits.len());
        for item in edits {
            if item.unchanged {
                if let Some(id) = item.id {
                    if let Some(mut old) = existing_map.get(&id).cloned() {
                        old.enabled = item.enabled;
                        rebuilt.push(old);
                    }
                }
                continue;
            }
            let Some(raw) = item.raw_url.map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
            else {
                continue;
            };
            let entry = make_upstream_entry(&raw, item.enabled);
            if !validate_outbound_url(&entry.raw_url, allow_local, allow_local) {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "saved": false, "error": "Upstream addon URL must be a public HTTPS URL" })),
                )
                    .into_response();
            }
            rebuilt.push(entry);
        }
        next.file.providers.upstream_addons = rebuilt;
    }

    // Auto-generate SECRET_KEY if user switches bind_addr from loopback -> 0.0.0.0 / LAN.
    if resolve_auth_mode(&next.file.server).is_err() {
        next.file.server.secret_key = Some(generate_secret_hex());
        new_secret_generated = true;
        restart_required = true;
    }
    next.auth_mode = match resolve_auth_mode(&next.file.server) {
        Ok(m) => m,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "saved": false, "error": e.to_string() })),
            )
                .into_response();
        }
    };
    next.config_fingerprint = compute_config_fingerprint(&next.file);

    if let Err(e) = write_config_atomic(&next.config_path, &next.file) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "saved": false, "error": format!("Failed to persist config.toml: {e}") })),
        )
            .into_response();
    }

    let resp_auth_mode = next.auth_mode;
    let resp_secret = next.file.server.secret_key.clone();
    state.engine.apply_new_config(next);
    state.proxy.sync_budget_from_config();

    let base = infer_public_base(&headers, &state);
    let (manifest_url, deep_link) =
        build_install_links(&base, resp_auth_mode, resp_secret.as_deref());

    Json(json!({
        "saved": true,
        "restartRequired": restart_required,
        "newSecretGenerated": new_secret_generated,
        "manifestUrl": manifest_url,
        "stremioDeepLink": deep_link,
    }))
    .into_response()
}

/// Hardened upstream addon connectivity tester:
/// - Rate-limited (10 requests / 60s)
/// - SSRF-guarded (`AntiRebindResolver`), 4s timeout, 256 KB max body
/// - Returns ONLY `{ ok, addonName?, resources?, errorCode }` (never leaks raw bodies/URLs).
pub async fn post_test_upstream(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<TestUpstreamPayload>,
) -> Response {
    // Simple 10/min rate limit
    let now = Instant::now();
    let mut allowed = true;
    state
        .test_upstream_hits
        .entry("global".to_string())
        .and_modify(|list| {
            list.retain(|t| now.duration_since(*t) < Duration::from_secs(60));
            if list.len() >= 10 {
                allowed = false;
            } else {
                list.push(now);
            }
        })
        .or_insert_with(|| vec![now]);
    if !allowed {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            Json(json!({ "ok": false, "errorCode": "rate_limited" })),
        )
            .into_response();
    }

    let entry = make_upstream_entry(&payload.url, true);
    let cfg = state.engine.active_config();
    let allow_local = cfg.allow_insecure_test_upstream || cfg.file.providers.allow_local_upstreams;
    if !validate_outbound_url(&entry.raw_url, allow_local, allow_local) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "errorCode": "ssrf_blocked" })),
        )
            .into_response();
    }

    let manifest_url = format!("{}/manifest.json", entry.raw_url);
    let resp = match state
        .engine
        .api_client
        .get(&manifest_url)
        .timeout(Duration::from_secs(4))
        .send()
        .await
    {
        Ok(r) => r,
        Err(_) => {
            return Json(json!({ "ok": false, "errorCode": "unreachable" })).into_response();
        }
    };
    if !resp.status().is_success() {
        return Json(json!({ "ok": false, "errorCode": format!("http_{}", resp.status().as_u16()) }))
            .into_response();
    }
    let Ok(bytes) = read_body_capped(resp, 256 * 1024).await else {
        return Json(json!({ "ok": false, "errorCode": "response_too_large" })).into_response();
    };
    let Ok(val) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
        return Json(json!({ "ok": false, "errorCode": "invalid_manifest" })).into_response();
    };
    let name = val.get("name").and_then(|v| v.as_str()).unwrap_or(&entry.label);
    let resources: Vec<String> = val
        .get("resources")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|item| {
                    item.as_str()
                        .map(ToString::to_string)
                        .or_else(|| item.get("name").and_then(|n| n.as_str()).map(ToString::to_string))
                })
                .collect()
        })
        .unwrap_or_default();

    Json(json!({
        "ok": true,
        "addonName": name,
        "resources": resources,
    }))
    .into_response()
}

fn build_install_links(base: &str, mode: AuthMode, secret: Option<&str>) -> (String, String) {
    let b = base.trim_end_matches('/');
    let manifest_url = match mode {
        AuthMode::LocalOpen => format!("{b}/manifest.json"),
        AuthMode::SecretPath => format!("{b}/{}/manifest.json", secret.unwrap_or("")),
    };
    let deep_link = manifest_url
        .replacen("https://", "stremio://", 1)
        .replacen("http://", "stremio://", 1);
    (manifest_url, deep_link)
}

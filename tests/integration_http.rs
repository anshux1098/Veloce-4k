use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use axum::routing::get;
use axum::{Json, Router};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tower::ServiceExt;
use veloce_4k::cache::CacheStore;
use veloce_4k::config::{make_upstream_entry, RuntimeConfig};
use veloce_4k::engine::VeloceEngine;
use veloce_4k::net::security::TokenSigner;
use veloce_4k::proxy::ProxyManager;
use veloce_4k::server::{build_router, AppState};

async fn spawn_mock_upstream(
    fhd_hits: Arc<AtomicUsize>,
    uhd_hits: Arc<AtomicUsize>,
    uhd_delay_ms: u64,
) -> (String, String, String) {
    let app_fhd = Router::new().route(
        "/stream/{mtype}/{id}",
        get({
            let hits = Arc::clone(&fhd_hits);
            move || {
                let h = Arc::clone(&hits);
                async move {
                    h.fetch_add(1, Ordering::SeqCst);
                    Json(json!({
                        "streams": [{
                            "name": "Fast1080\n1080p",
                            "title": "Dune.Part.Two.2024.1080p.WEB-DL.H264.AAC.English\n💾 4.2 GB",
                            "url": "https://cdn.example.com/dune-1080p.mp4"
                        }]
                    }))
                }
            }
        }),
    );
    let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fhd_base = format!("http://{}", l1.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l1, app_fhd).await.unwrap() });

    let app_uhd = Router::new().route(
        "/stream/{mtype}/{id}",
        get({
            let hits = Arc::clone(&uhd_hits);
            move || {
                let h = Arc::clone(&hits);
                async move {
                    h.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(uhd_delay_ms)).await;
                    Json(json!({
                        "streams": [
                            {
                                "name": "Torrentio\n4k",
                                "title": "Dune.Part.Two.2024.2160p.REMUX.DV.HDR10+.HEVC.TrueHD.Atmos.7.1.English\n👤 140 💾 62.4 GB [RD+]",
                                "infoHash": "ABCDEF0123456789ABCDEF0123456789ABCDEF01",
                                "fileIdx": 0,
                                "sources": ["tracker:udp://tracker.example:6969/announce"]
                            }
                        ]
                    }))
                }
            }
        }),
    );
    let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uhd_base = format!("http://{}", l2.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l2, app_uhd).await.unwrap() });

    // Cinemeta mock returning 404 to prove UPSTREAM_ADDON_URLS still resolves without metadata
    let app_meta = Router::new().route(
        "/meta/{mtype}/{id}",
        get(|| async { StatusCode::NOT_FOUND }),
    );
    let l3 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let meta_base = format!("http://{}", l3.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l3, app_meta).await.unwrap() });

    (fhd_base, uhd_base, meta_base)
}

fn build_test_state(mut cfg: RuntimeConfig) -> Arc<AppState> {
    cfg.allow_insecure_test_upstream = true;
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("test.db");
    // Leak tempdir for lifetime of test process so SQLite stays open cleanly
    std::mem::forget(dir);
    let cache = Arc::new(CacheStore::open(&db).unwrap());
    let signer = TokenSigner::new(None, None);
    let engine = Arc::new(VeloceEngine::new(cfg, Arc::clone(&cache), signer.clone()));
    let proxy = ProxyManager::new(
        Arc::clone(&engine.config),
        Arc::clone(&cache),
        signer,
        engine.api_client.clone(),
    );
    Arc::new(AppState::new(engine, cache, proxy))
}

#[tokio::test]
async fn fast_1080p_waits_for_4k_and_cinemeta_404_still_works() {
    let fhd_hits = Arc::new(AtomicUsize::new(0));
    let uhd_hits = Arc::new(AtomicUsize::new(0));
    let (fhd_base, uhd_base, meta_base) =
        spawn_mock_upstream(Arc::clone(&fhd_hits), Arc::clone(&uhd_hits), 250).await;

    let mut cfg = RuntimeConfig::default();
    cfg.file.providers.enable_4khdhub = false;
    cfg.file.providers.enable_vidrock = false;
    cfg.file.providers.cinemeta_base_url = meta_base;
    cfg.file.resolution.fourk_wait_ms = 2000;
    cfg.file.providers.upstream_addons = vec![
        make_upstream_entry(&fhd_base, true),
        make_upstream_entry(&uhd_base, true),
    ];

    let state = build_test_state(cfg);
    let app = build_router(state);

    let req = Request::builder()
        .uri("/stream/movie/tt15239678.json")
        .header(header::HOST, "127.0.0.1:7000")
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers().get(header::CACHE_CONTROL).unwrap(),
        "public, max-age=300, stale-while-revalidate=900"
    );
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: Value = serde_json::from_slice(&body).unwrap();
    let streams = json["streams"].as_array().unwrap();
    assert_eq!(streams.len(), 2);
    // 4K REMUX infoHash MUST beat 1080p WEB-DL!
    assert_eq!(
        streams[0]["infoHash"].as_str().unwrap(),
        "abcdef0123456789abcdef0123456789abcdef01"
    );
    assert!(streams[0]["url"].is_null());
}

#[tokio::test]
async fn bg_4k_upgrade_returns_no_store_then_upgrades_cache() {
    let fhd_hits = Arc::new(AtomicUsize::new(0));
    let uhd_hits = Arc::new(AtomicUsize::new(0));
    let (fhd_base, uhd_base, meta_base) =
        spawn_mock_upstream(Arc::clone(&fhd_hits), Arc::clone(&uhd_hits), 850).await;

    let mut cfg = RuntimeConfig::default();
    cfg.file.providers.enable_4khdhub = false;
    cfg.file.providers.enable_vidrock = false;
    cfg.file.providers.cinemeta_base_url = meta_base;
    cfg.file.resolution.fourk_wait_ms = 500;
    cfg.file.resolution.bg_upgrade_cap_ms = 4000;
    cfg.file.providers.upstream_addons = vec![
        make_upstream_entry(&fhd_base, true),
        make_upstream_entry(&uhd_base, true),
    ];

    let state = build_test_state(cfg);
    let app = build_router(Arc::clone(&state));

    let resp1 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/stream/movie/tt9999991.json")
                .header(header::HOST, "127.0.0.1:7000")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp1.headers().get(header::CACHE_CONTROL).unwrap(), "no-store");

    // Wait for detached background 4K upgrade task to finish
    tokio::time::sleep(Duration::from_millis(650)).await;

    let resp2 = app
        .oneshot(
            Request::builder()
                .uri("/stream/movie/tt9999991.json")
                .header(header::HOST, "127.0.0.1:7000")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        resp2.headers().get(header::CACHE_CONTROL).unwrap(),
        "public, max-age=300, stale-while-revalidate=900"
    );
    let body2 = resp2.into_body().collect().await.unwrap().to_bytes();
    let json2: Value = serde_json::from_slice(&body2).unwrap();
    assert_eq!(
        json2["streams"][0]["infoHash"].as_str().unwrap(),
        "abcdef0123456789abcdef0123456789abcdef01"
    );
}

#[tokio::test]
async fn singleflight_coalesces_20_concurrent_requests() {
    let fhd_hits = Arc::new(AtomicUsize::new(0));
    let uhd_hits = Arc::new(AtomicUsize::new(0));
    let (_, uhd_base, meta_base) =
        spawn_mock_upstream(Arc::clone(&fhd_hits), Arc::clone(&uhd_hits), 150).await;

    let mut cfg = RuntimeConfig::default();
    cfg.file.providers.enable_4khdhub = false;
    cfg.file.providers.enable_vidrock = false;
    cfg.file.providers.cinemeta_base_url = meta_base;
    cfg.file.providers.upstream_addons = vec![make_upstream_entry(&uhd_base, true)];

    let state = build_test_state(cfg);
    let app = build_router(state);

    let mut handles = Vec::new();
    for _ in 0..20 {
        let a = app.clone();
        handles.push(tokio::spawn(async move {
            a.oneshot(
                Request::builder()
                    .uri("/stream/movie/tt8888881.json")
                    .header(header::HOST, "127.0.0.1:7000")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
            .status()
        }));
    }
    for h in handles {
        assert_eq!(h.await.unwrap(), StatusCode::OK);
    }
    assert_eq!(uhd_hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn configure_guards_block_rebinding_csrf_and_preserve_masked_keys() {
    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("config.toml");
    let mut cfg = RuntimeConfig {
        config_path: cfg_path,
        ..Default::default()
    };
    cfg.file.providers.upstream_addons = vec![make_upstream_entry(
        "https://torrentio.strem.fun/realdebrid=TOPSECRETKEY/manifest.json",
        true,
    )];
    let state = build_test_state(cfg);
    let csrf = state.csrf_token.clone();
    let app = build_router(Arc::clone(&state));

    // DNS rebinding Host rejected
    let r_rebind = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/configure")
                .header(header::HOST, "evil.com:7000")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_rebind.status(), StatusCode::FORBIDDEN);

    // Missing CSRF rejected EVEN for malformed JSON (middleware runs before Json extractor)
    let r_csrf_bad = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/config")
                .header(header::HOST, "127.0.0.1:7000")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{not-valid-json"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_csrf_bad.status(), StatusCode::FORBIDDEN);

    // Missing CSRF rejected
    let r_csrf = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/config")
                .header(header::HOST, "127.0.0.1:7000")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"ringBufferMb":192}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_csrf.status(), StatusCode::FORBIDDEN);

    // GET /api/config masks secret key
    let r_get = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/config")
                .header(header::HOST, "127.0.0.1:7000")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let get_bytes = r_get.into_body().collect().await.unwrap().to_bytes();
    let get_str = String::from_utf8(get_bytes.to_vec()).unwrap();
    assert!(!get_str.contains("TOPSECRETKEY"));
    let get_json: Value = serde_json::from_str(&get_str).unwrap();
    let id = get_json["providers"]["upstreamAddons"][0]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // Save with unchanged:true preserves raw URL secret!
    let save_body = json!({
        "ringBufferMb": 192,
        "upstreamAddons": [{ "id": id, "unchanged": true, "enabled": true }]
    });
    let r_save = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/config")
                .header(header::HOST, "127.0.0.1:7000")
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-veloce-csrf", csrf)
                .body(Body::from(save_body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_save.status(), StatusCode::OK);
    let stored = state.engine.active_config();
    assert!(stored.file.providers.upstream_addons[0]
        .raw_url
        .contains("TOPSECRETKEY"));
}

#[tokio::test]
async fn companion_api_per_client_direct_veloce_hints_prewarm_and_health() {
    let fhd_hits = Arc::new(AtomicUsize::new(0));
    let uhd_hits = Arc::new(AtomicUsize::new(0));
    let (fhd_base, _, meta_base) =
        spawn_mock_upstream(Arc::clone(&fhd_hits), Arc::clone(&uhd_hits), 50).await;

    let mut cfg = RuntimeConfig::default();
    cfg.file.providers.enable_4khdhub = false;
    cfg.file.providers.enable_vidrock = false;
    cfg.file.providers.cinemeta_base_url = meta_base;
    cfg.file.providers.upstream_addons = vec![make_upstream_entry(&fhd_base, true)];

    let state = build_test_state(cfg);
    let app = build_router(state);

    // 1. /health capabilities
    let rh = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/health")
                .header(header::HOST, "127.0.0.1:7000")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rh.status(), StatusCode::OK);
    let hjson: Value = serde_json::from_slice(&rh.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(hjson["companionApiVersion"], 1);
    assert_eq!(hjson["perClientDirectMode"], true);
    assert_eq!(hjson["prewarmEndpoint"], true);
    assert!(hjson["fourkhdhubActiveOrigin"].is_string());
    assert!(hjson["proxyMetrics"].is_object());

    // 2. Standard client receives /play/ proxy URL + Vary: X-Veloce-Client + behaviorHints.veloce
    let r_std = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/stream/movie/tt7777771.json")
                .header(header::HOST, "127.0.0.1:7000")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_std.headers().get(header::VARY).unwrap(), "X-Veloce-Client");
    let std_json: Value = serde_json::from_slice(&r_std.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert!(std_json["streams"][0]["url"].as_str().unwrap().contains("/play/"));
    assert_eq!(std_json["streams"][0]["behaviorHints"]["veloce"]["resolution"], "1080p");
    assert_eq!(std_json["streams"][0]["behaviorHints"]["veloce"]["isComplete"], true);

    // 3. X-Veloce-Client: nuvio-rs receives raw direct upstream URL (separate cache key!)
    let r_dir = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/stream/movie/tt7777771.json")
                .header(header::HOST, "127.0.0.1:7000")
                .header("x-veloce-client", "nuvio-rs")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_dir.headers().get(header::VARY).unwrap(), "X-Veloce-Client");
    let dir_json: Value = serde_json::from_slice(&r_dir.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(dir_json["streams"][0]["url"], "https://cdn.example.com/dune-1080p.mp4");

    // 4. POST /prewarm returns 202 Accepted
    let r_pw = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/prewarm/movie/tt7777771.json")
                .header(header::HOST, "127.0.0.1:7000")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_pw.status(), StatusCode::ACCEPTED);
    let pw_json: Value = serde_json::from_slice(&r_pw.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(pw_json["queued"], true);
}

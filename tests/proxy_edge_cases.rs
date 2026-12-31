use axum::body::Body;
use axum::http::{header, HeaderMap, HeaderValue, Response, StatusCode};
use axum::routing::get;
use axum::Router;
use bytes::Bytes;
use std::sync::Arc;
use tokio::net::TcpListener;
use veloce_4k::cache::CacheStore;
use veloce_4k::config::RuntimeConfig;
use veloce_4k::model::{HttpHeaders, RegisteredTarget};
use veloce_4k::net::security::{now_unix_secs, TokenSigner};
use veloce_4k::proxy::range_ring::parse_http_range_header;
use veloce_4k::proxy::ProxyManager;

const VIRTUAL_TOTAL: u64 = 32 * 1024 * 1024; // 32 MB virtual sparse file

async fn spawn_virtual_range_server() -> String {
    let app = Router::new()
        .route(
            "/sparse.mkv",
            get(|headers: HeaderMap| async move {
                if let Some(range) = headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
                    let Ok((start, end)) = parse_http_range_header(range, VIRTUAL_TOTAL) else {
                        return Response::builder()
                            .status(StatusCode::RANGE_NOT_SATISFIABLE)
                            .body(Body::empty())
                            .unwrap();
                    };
                    let len = (end - start + 1) as usize;
                    let mut buf = vec![0u8; len];
                    for (i, b) in buf.iter_mut().enumerate() {
                        *b = ((start + i as u64) % 251) as u8;
                    }
                    Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(header::CONTENT_TYPE, "video/x-matroska")
                        .header(header::CONTENT_LENGTH, len.to_string())
                        .header(
                            header::CONTENT_RANGE,
                            format!("bytes {start}-{end}/{VIRTUAL_TOTAL}"),
                        )
                        .body(Body::from(Bytes::from(buf)))
                        .unwrap()
                } else {
                    Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, "video/x-matroska")
                        .body(Body::from(vec![42u8; 4096]))
                        .unwrap()
                }
            }),
        )
        .route(
            "/no-range.mp4",
            get(|| async move {
                Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "video/mp4")
                    .header(header::CONTENT_LENGTH, "1024")
                    .body(Body::from(vec![7u8; 1024]))
                    .unwrap()
            }),
        )
        .route(
            "/expired.mkv",
            get(|| async move {
                Response::builder()
                    .status(StatusCode::GONE)
                    .body(Body::empty())
                    .unwrap()
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    base
}

fn make_proxy() -> (ProxyManager, Arc<CacheStore>) {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("proxy.db");
    std::mem::forget(dir);
    let cache = Arc::new(CacheStore::open(&db).unwrap());
    let mut cfg = RuntimeConfig::default();
    cfg.allow_insecure_test_upstream = true;
    cfg.file.proxy.ring_buffer_mb = 32;
    cfg.file.proxy.chunk_size_kb = 256;
    cfg.file.proxy.prefetch_workers = 4;
    let arc_cfg = Arc::new(arc_swap::ArcSwap::from_pointee(cfg));
    let signer = TokenSigner::new(None, None);
    let api_client = veloce_4k::net::host_pool::build_api_client(true);
    (ProxyManager::new(arc_cfg, Arc::clone(&cache), signer, api_client), cache)
}

#[tokio::test]
async fn range_ring_serves_exact_bytes_and_releases_ram_on_shutdown() {
    let base = spawn_virtual_range_server().await;
    let (proxy, _) = make_proxy();
    let target = RegisteredTarget {
        id: "t1".to_string(),
        url: format!("{base}/sparse.mkv"),
        headers: HttpHeaders::default(),
        is_hls: false,
        known_size: Some(VIRTUAL_TOTAL),
        content_key: Some("movie:tt1".to_string()),
        media_type: Some("movie".to_string()),
        imdb_id: Some("tt1".to_string()),
        season: None,
        episode: None,
        expires_at: now_unix_secs() + 3600,
    };

    let sess = proxy.get_or_open_session(&target).await.unwrap();
    assert!(sess.range_supported);
    assert_eq!(sess.total_size, VIRTUAL_TOTAL);

    // Pinned head & tail byte verification
    let head = sess.read_slice(0, 63).await.unwrap();
    for (i, &b) in head.iter().enumerate() {
        assert_eq!(b, (i % 251) as u8);
    }
    let tail_start = VIRTUAL_TOTAL - 64;
    let tail = sess.read_slice(tail_start, VIRTUAL_TOTAL - 1).await.unwrap();
    for (i, &b) in tail.iter().enumerate() {
        assert_eq!(b, ((tail_start + i as u64) % 251) as u8);
    }

    // Rapid seek storm across virtual file
    {
        let _g = sess.acquire_reader();
        for step in 0..20u64 {
            let off = ((step * 1_572_869) % (VIRTUAL_TOTAL - 4096)).max(1024);
            let data = sess.read_slice(off, off + 1023).await.unwrap();
            assert_eq!(data.len(), 1024);
            assert_eq!(data[0], (off % 251) as u8);
        }
    }

    drop(sess);
    proxy.shutdown_all();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(proxy.allocated_buffer_bytes(), 0);
}

#[tokio::test]
async fn upstream_ignoring_range_falls_back_to_passthrough() {
    let base = spawn_virtual_range_server().await;
    let (proxy, _) = make_proxy();
    let target = RegisteredTarget {
        id: "t-norange".to_string(),
        url: format!("{base}/no-range.mp4"),
        headers: HttpHeaders::default(),
        is_hls: false,
        known_size: None,
        content_key: None,
        media_type: None,
        imdb_id: None,
        season: None,
        episode: None,
        expires_at: now_unix_secs() + 3600,
    };
    let sess = proxy.get_or_open_session(&target).await.unwrap();
    assert!(!sess.range_supported);
    let (resp, ct) = sess.open_passthrough_stream().await.unwrap();
    assert_eq!(ct, "video/mp4");
    let body = resp.bytes().await.unwrap();
    assert_eq!(body.len(), 1024);
}

#[tokio::test]
async fn expired_410_evicts_target_from_cache() {
    let base = spawn_virtual_range_server().await;
    let (proxy, cache) = make_proxy();
    let target = RegisteredTarget {
        id: "t-exp".to_string(),
        url: format!("{base}/expired.mkv"),
        headers: HttpHeaders::default(),
        is_hls: false,
        known_size: None,
        content_key: Some("movie:tt_exp".to_string()),
        media_type: None,
        imdb_id: None,
        season: None,
        episode: None,
        expires_at: now_unix_secs() + 3600,
    };
    cache.register_target(target.clone(), false);
    assert!(proxy.get_or_open_session(&target).await.is_err());
    assert!(cache.get_target("t-exp").is_none());
}

#[test]
fn multi_range_and_zero_suffix_rejected() {
    assert!(parse_http_range_header("bytes=0-10, 20-30", 1000).is_err());
    assert!(parse_http_range_header("bytes=-0", 1000).is_err());
    assert_eq!(parse_http_range_header("bytes=-100", 1000).unwrap(), (900, 999));
    assert_eq!(parse_http_range_header("bytes=10-20", 1000).unwrap(), (10, 20));
}

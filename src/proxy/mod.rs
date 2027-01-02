pub mod hls;
pub mod range_ring;

use crate::cache::CacheStore;
use crate::config::RuntimeConfig;
use crate::model::{HttpHeaders, RegisteredTarget};
use crate::net::host_pool::build_stream_client;
use crate::net::security::{format_reqwest_err, now_unix_secs, validate_outbound_url, TokenSigner};
use crate::providers::upstream_addon::read_body_capped;
use crate::proxy::range_ring::{
    GlobalBufferBudget, ProxyMetrics, ProxyMetricsSnapshot, StreamSession,
};
use anyhow::{anyhow, Result};
use arc_swap::ArcSwap;
use dashmap::DashMap;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, COOKIE, ORIGIN, REFERER, USER_AGENT};
use std::sync::{Arc, Weak};
use tokio::sync::Semaphore;

pub const MAX_SUBTITLE_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_HLS_PLAYLIST_BYTES: usize = 2 * 1024 * 1024;

#[derive(Clone)]
pub struct ProxyManager {
    pub config: Arc<ArcSwap<RuntimeConfig>>,
    pub cache: Arc<CacheStore>,
    pub signer: TokenSigner,
    pub stream_client: reqwest::Client,
    pub api_client: reqwest::Client,
    pub budget: Arc<GlobalBufferBudget>,
    pub metrics: Arc<ProxyMetrics>,
    pub sessions: Arc<DashMap<String, Arc<StreamSession>>>,
    peer_sessions: Arc<DashMap<String, Weak<StreamSession>>>,
    pub host_max_range: Arc<DashMap<String, usize>>,
    hls_sem: Arc<ArcSwap<Semaphore>>,
}

impl ProxyManager {
    pub fn new(
        config: Arc<ArcSwap<RuntimeConfig>>,
        cache: Arc<CacheStore>,
        signer: TokenSigner,
        api_client: reqwest::Client,
    ) -> Self {
        let initial = config.load();
        let allow_local = initial.allow_insecure_test_upstream
            || initial.file.providers.allow_local_upstreams;
        let stream_client = build_stream_client(allow_local);
        let budget = Arc::new(GlobalBufferBudget::new(initial.ring_buffer_bytes()));
        let hls_sem = Arc::new(ArcSwap::from_pointee(Semaphore::new(
            initial.file.proxy.hls_max_concurrent_segs.max(2),
        )));
        Self {
            config,
            cache,
            signer,
            stream_client,
            api_client,
            budget,
            metrics: Arc::new(ProxyMetrics::default()),
            sessions: Arc::new(DashMap::new()),
            peer_sessions: Arc::new(DashMap::new()),
            host_max_range: Arc::new(DashMap::new()),
            hls_sem,
        }
    }

    pub fn sync_budget_from_config(&self) {
        let cfg = self.config.load();
        self.budget.set_cap(cfg.ring_buffer_bytes());
        self.hls_sem.store(Arc::new(Semaphore::new(
            cfg.file.proxy.hls_max_concurrent_segs.max(2),
        )));
    }

    pub fn active_hls_semaphore(&self) -> Arc<Semaphore> {
        self.hls_sem.load_full()
    }

    pub fn metrics_snapshot(&self) -> ProxyMetricsSnapshot {
        self.metrics.snapshot()
    }

    pub fn active_sessions(&self) -> usize {
        self.sessions.len()
    }

    pub fn allocated_buffer_bytes(&self) -> usize {
        self.budget.allocated()
    }

    pub fn reap_idle_sessions(&self, force_zero_readers: bool) {
        let idle_secs = self.config.load().file.proxy.idle_timeout_secs;
        let now = now_unix_secs();
        let mut to_remove = Vec::new();
        for kv in self.sessions.iter() {
            let sess = kv.value();
            let readers = sess.active_readers();
            let idle = now.saturating_sub(sess.last_active_unix());
            if readers == 0 && (force_zero_readers || idle >= idle_secs) {
                to_remove.push(kv.key().clone());
            }
        }
        for key in to_remove {
            self.peer_sessions.remove(&key);
            if let Some((_, sess)) = self.sessions.remove(&key) {
                sess.cancel();
            }
        }
    }

    pub fn shutdown_all(&self) {
        let keys: Vec<String> = self.sessions.iter().map(|kv| kv.key().clone()).collect();
        for k in keys {
            self.peer_sessions.remove(&k);
            if let Some((_, sess)) = self.sessions.remove(&k) {
                sess.cancel();
            }
        }
    }

    pub async fn get_or_open_session(&self, target: &RegisteredTarget) -> Result<Arc<StreamSession>> {
        self.budget.set_cap(self.config.load().ring_buffer_bytes());
        let cfg = self.config.load_full();
        let allow_local =
            cfg.allow_insecure_test_upstream || cfg.file.providers.allow_local_upstreams;
        if !validate_outbound_url(&target.url, allow_local, allow_local) {
            return Err(anyhow!("target URL rejected by SSRF guard"));
        }

        if let Some(existing) = self.sessions.get(&target.id) {
            if existing.is_healthy() {
                return Ok(Arc::clone(existing.value()));
            }
            drop(existing);
            self.peer_sessions.remove(&target.id);
            if let Some((_, old)) = self.sessions.remove(&target.id) {
                old.cancel();
            }
        }

        // Immediately reclaim any idle sessions before allocating for the new stream.
        self.reap_idle_sessions(true);

        let sess = StreamSession::open(
            target.clone(),
            self.stream_client.clone(),
            Arc::clone(&self.budget),
            Arc::clone(&self.metrics),
            Arc::clone(&self.host_max_range),
            Arc::clone(&self.peer_sessions),
            Arc::clone(&self.cache),
            &cfg,
        )
        .await?;

        self.peer_sessions
            .insert(target.id.clone(), Arc::downgrade(&sess));
        self.sessions.insert(target.id.clone(), Arc::clone(&sess));
        // If multiple sessions are active concurrently, shrink each session's cap fairly.
        let active_k = self.sessions.len().max(1);
        let share = self.budget.cap() / active_k;
        for kv in self.sessions.iter() {
            kv.value().evict_to_bytes(share);
        }
        Ok(sess)
    }

    pub async fn fetch_subtitle_capped(&self, target: &RegisteredTarget) -> Result<(Vec<u8>, String)> {
        let cfg = self.config.load();
        let allow_local =
            cfg.allow_insecure_test_upstream || cfg.file.providers.allow_local_upstreams;
        if !validate_outbound_url(&target.url, allow_local, allow_local) {
            return Err(anyhow!("subtitle URL rejected by SSRF guard"));
        }
        let mut req = self.api_client.get(&target.url);
        let headers = build_reqwest_headers(&target.headers);
        req = req.headers(headers);
        let resp = req
            .send()
            .await
            .map_err(|e| anyhow!("subtitle fetch failed: {}", format_reqwest_err(&e)))?;
        if !resp.status().is_success() {
            return Err(anyhow!("subtitle HTTP {}", resp.status().as_u16()));
        }
        let ct = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("text/vtt; charset=utf-8")
            .to_string();
        let bytes = read_body_capped(resp, MAX_SUBTITLE_BYTES).await?;
        Ok((bytes, ct))
    }
}

pub fn build_reqwest_headers(h: &HttpHeaders) -> HeaderMap {
    let mut map = HeaderMap::new();
    if let Some(ref v) = h.referer {
        if let Ok(hv) = HeaderValue::from_str(v) {
            map.insert(REFERER, hv);
        }
    }
    if let Some(ref v) = h.origin {
        if let Ok(hv) = HeaderValue::from_str(v) {
            map.insert(ORIGIN, hv);
        }
    }
    if let Some(ref v) = h.user_agent {
        if let Ok(hv) = HeaderValue::from_str(v) {
            map.insert(USER_AGENT, hv);
        }
    }
    if let Some(ref v) = h.cookie {
        if let Ok(hv) = HeaderValue::from_str(v) {
            map.insert(COOKIE, hv);
        }
    }
    for (k, v) in &h.extra {
        if let (Ok(name), Ok(val)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(v),
        ) {
            map.insert(name, val);
        }
    }
    map
}

use crate::cache::{
    CacheStore, StreamCacheLookup, DIRECT_LINK_SWR_GRACE_SECS, STREAM_SWR_GRACE_SECS,
    SUBTITLE_SWR_GRACE_SECS, SUBTITLE_TTL_SECS,
};
use crate::config::user_prefs::UserPrefs;
use crate::config::RuntimeConfig;
use crate::model::{
    CachedStreamBundle, ContentId, StreamCandidate, SubtitleItem,
};
use crate::net::host_pool::{build_api_client, ProviderHealth, ProviderMetrics};
use crate::net::remote_config::spawn_remote_config_poller;
use crate::net::security::TokenSigner;
use crate::providers::cinemeta::resolve_title_meta;
use crate::providers::fourkhdhub::FourKhdHubProvider;
use crate::providers::ranking::filter_dedup_and_rank;
use crate::providers::subtitles::fetch_aggregated_subtitles;
use crate::providers::upstream_addon::UpstreamAddonProvider;
use crate::providers::vidrock::VidRockProvider;
use crate::providers::{run_quality_aware_fanout, StreamProvider};
use anyhow::{anyhow, Result};
use arc_swap::ArcSwap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;

/// Decoupled core resolver/ranker/cache engine with zero `axum`/`http` types in its public API.
/// `nuvio-rs` can use `veloce-4k` over HTTP in v1 or embed `VeloceEngine` directly with `default-features = false` in v2.
pub struct VeloceEngine {
    pub config: Arc<ArcSwap<RuntimeConfig>>,
    pub cache: Arc<CacheStore>,
    pub signer: TokenSigner,
    pub api_client: reqwest::Client,
    pub metrics: Arc<ProviderMetrics>,
    fourkhdhub: Arc<FourKhdHubProvider>,
    vidrock: Arc<VidRockProvider>,
    prewarm_sem: Arc<Semaphore>,
}

impl VeloceEngine {
    pub fn new(initial_config: RuntimeConfig, cache: Arc<CacheStore>, signer: TokenSigner) -> Self {
        let allow_local = initial_config.allow_insecure_test_upstream
            || initial_config.file.providers.allow_local_upstreams;
        let api_client = build_api_client(allow_local);
        let metrics = Arc::new(ProviderMetrics::new(
            initial_config.file.resolution.provider_cooldown_secs,
        ));
        let fourkhdhub = Arc::new(FourKhdHubProvider::new(
            api_client.clone(),
            initial_config.file.providers.fourkhdhub_urls.clone(),
            Arc::clone(&cache),
            initial_config.allow_insecure_test_upstream,
        ));
        let vidrock = Arc::new(VidRockProvider::new(
            api_client.clone(),
            initial_config.file.providers.vidrock_base_url.clone(),
            initial_config.file.providers.tmdb_api_key.clone(),
            Arc::clone(&cache),
            initial_config.allow_insecure_test_upstream,
        ));

        cache.sync_config_fingerprint(&initial_config.config_fingerprint);
        spawn_remote_config_poller(
            api_client.clone(),
            initial_config.file.providers.remote_config_url.clone(),
            Arc::clone(&fourkhdhub.pool),
            initial_config.allow_insecure_test_upstream,
        );

        Self {
            config: Arc::new(ArcSwap::from_pointee(initial_config)),
            cache,
            signer,
            api_client,
            metrics,
            fourkhdhub,
            vidrock,
            prewarm_sem: Arc::new(Semaphore::new(2)),
        }
    }

    pub fn active_config(&self) -> Arc<RuntimeConfig> {
        self.config.load_full()
    }

    pub fn apply_new_config(&self, mut next: RuntimeConfig) {
        let cur = self.config.load();
        next.config_epoch = cur.config_epoch.saturating_add(1);
        next.allow_insecure_test_upstream = cur.allow_insecure_test_upstream;
        if next.config_fingerprint != cur.config_fingerprint {
            self.cache.sync_config_fingerprint(&next.config_fingerprint);
        }
        self.fourkhdhub
            .pool
            .replace_hosts(next.file.providers.fourkhdhub_urls.clone());
        self.config.store(Arc::new(next));
    }

    /// Resolve ranked desktop-4K streams plus bundle metadata (`is_complete`, `cache_hit`).
    pub async fn resolve_streams_bundle(
        self: &Arc<Self>,
        content: &ContentId,
    ) -> Result<(Arc<CachedStreamBundle>, bool)> {
        let cfg = self.active_config();
        let swr_grace = if cfg.file.proxy.direct_link_mode {
            DIRECT_LINK_SWR_GRACE_SECS
        } else {
            STREAM_SWR_GRACE_SECS
        };
        let key = content.cache_key();

        match self.cache.lookup_stream_async(&key, swr_grace).await {
            StreamCacheLookup::Fresh(bundle) => return Ok((bundle, true)),
            StreamCacheLookup::Stale(bundle) => {
                self.spawn_swr_refresh(content.clone());
                return Ok((bundle, true));
            }
            StreamCacheLookup::Miss => {}
        }

        if self.cache.is_negatively_cached(&key) {
            return Ok((
                Arc::new(CachedStreamBundle {
                    cache_key: key,
                    streams: Vec::new(),
                    subtitles: Vec::new(),
                    quality_tier: crate::model::BundleQualityTier::Empty,
                    best_score: 0,
                    is_complete: true,
                    config_epoch: cfg.config_epoch,
                    updated_at_ms: crate::net::security::now_unix_ms(),
                    expires_at: crate::net::security::now_unix_secs() + 120,
                }),
                true,
            ));
        }

        match self.cache.acquire_singleflight(&key) {
            Ok(guard) => {
                let bundle = Arc::new(self.refresh_uncached(content, cfg).await);
                guard.finish(Ok(Arc::clone(&bundle)));
                Ok((bundle, false))
            }
            Err(mut rx) => {
                let wait_cap = Duration::from_millis(cfg.file.resolution.hard_deadline_ms + 500);
                let res = tokio::time::timeout(wait_cap, async move {
                    loop {
                        if let Some(val) = rx.borrow().clone() {
                            return val;
                        }
                        if rx.changed().await.is_err() {
                            return Err("leader dropped".to_string());
                        }
                    }
                })
                .await
                .map_err(|_| anyhow!("singleflight wait timed out"))?
                .map_err(|e| anyhow!("{e}"))?;
                Ok((res, true))
            }
        }
    }

    /// Clean public library API returning ranked `StreamCandidate` items (for `nuvio-rs` embedding).
    pub async fn resolve_streams(
        self: &Arc<Self>,
        content: &ContentId,
        prefs: Option<&UserPrefs>,
    ) -> Result<Vec<(StreamCandidate, i32)>> {
        let (bundle, _) = self.resolve_streams_bundle(content).await?;
        let cfg = self.active_config();
        let meta = self.cache.get_imdb_meta(&content.imdb_id, 30 * 86400);
        Ok(filter_dedup_and_rank(
            &bundle.streams,
            content.media_type,
            meta.as_ref(),
            &cfg,
            prefs,
        ))
    }

    pub async fn resolve_subtitles(
        &self,
        content: &ContentId,
        extra: Option<&str>,
    ) -> Vec<SubtitleItem> {
        let key = content.cache_key();
        if extra.is_none() {
            if let Some((items, stale)) = self.cache.get_subtitles(&key, SUBTITLE_SWR_GRACE_SECS) {
                if !stale {
                    return items;
                }
            }
        }
        let cfg = self.active_config();
        let mut bases = Vec::new();
        if cfg.file.providers.enable_opensubtitles {
            bases.push(cfg.file.providers.opensubtitles_url.clone());
        }
        let allow_local =
            cfg.allow_insecure_test_upstream || cfg.file.providers.allow_local_upstreams;
        let mut items =
            fetch_aggregated_subtitles(&self.api_client, content, extra, bases, allow_local).await;
        // Merge any subtitles already attached to the cached stream bundle.
        if let Some(bundle) = self.cache.get_stream_snapshot(&key) {
            let mut seen: std::collections::HashSet<String> =
                items.iter().map(|s| s.url.clone()).collect();
            for sub in &bundle.subtitles {
                if seen.insert(sub.url.clone()) {
                    items.push(sub.clone());
                }
            }
        }
        if extra.is_none() && !items.is_empty() {
            self.cache.put_subtitles(&key, items.clone(), SUBTITLE_TTL_SECS);
        }
        items
    }

    pub fn spawn_next_episode_prewarm(self: &Arc<Self>, content: ContentId) {
        let Some(next) = content.next_episode() else {
            return;
        };
        let key = next.cache_key();
        if matches!(
            self.cache.lookup_stream_ram(&key, STREAM_SWR_GRACE_SECS),
            StreamCacheLookup::Fresh(_)
        ) {
            return;
        }
        if !self.cache.prewarm_inflight.insert(key.clone()) {
            return;
        }
        let this = Arc::clone(self);
        let sem = Arc::clone(&self.prewarm_sem);
        tokio::spawn(async move {
            struct Guard(Arc<CacheStore>, String);
            impl Drop for Guard {
                fn drop(&mut self) {
                    self.0.prewarm_inflight.remove(&self.1);
                }
            }
            let _g = Guard(Arc::clone(&this.cache), key);
            if let Ok(_permit) = sem.try_acquire() {
                let _ = this.resolve_streams_bundle(&next).await;
            }
        });
    }

    fn spawn_swr_refresh(self: &Arc<Self>, content: ContentId) {
        let key = content.cache_key();
        if !self.cache.upgrade_inflight.insert(key.clone()) {
            return;
        }
        let this = Arc::clone(self);
        tokio::spawn(async move {
            struct Guard(Arc<CacheStore>, String);
            impl Drop for Guard {
                fn drop(&mut self) {
                    self.0.upgrade_inflight.remove(&self.1);
                }
            }
            let _g = Guard(Arc::clone(&this.cache), key);
            let cfg = this.active_config();
            let _ = this.refresh_uncached(&content, cfg).await;
        });
    }

    async fn refresh_uncached(
        &self,
        content: &ContentId,
        cfg: Arc<RuntimeConfig>,
    ) -> CachedStreamBundle {
        let mut meta_providers: Vec<Arc<dyn StreamProvider>> = Vec::new();
        if cfg.file.providers.enable_4khdhub {
            meta_providers.push(Arc::clone(&self.fourkhdhub) as Arc<dyn StreamProvider>);
        }
        if cfg.file.providers.enable_vidrock {
            meta_providers.push(Arc::clone(&self.vidrock) as Arc<dyn StreamProvider>);
        }

        let mut immediate_providers: Vec<Arc<dyn StreamProvider>> = Vec::new();
        let allow_local =
            cfg.allow_insecure_test_upstream || cfg.file.providers.allow_local_upstreams;
        for entry in &cfg.file.providers.upstream_addons {
            if entry.enabled {
                immediate_providers.push(Arc::new(UpstreamAddonProvider::new(
                    self.api_client.clone(),
                    entry,
                    cfg.file.providers.upstream_timeout_ms,
                    allow_local,
                )));
            }
        }

        // Resolve Cinemeta concurrently with UPSTREAM_ADDON_URLS instead of blocking Torrentio!
        let meta_client = self.api_client.clone();
        let meta_cache = Arc::clone(&self.cache);
        let cinemeta_base = cfg.file.providers.cinemeta_base_url.clone();
        let meta_content = content.clone();
        let meta_fut = Box::pin(async move {
            resolve_title_meta(&meta_client, &meta_cache, &cinemeta_base, &meta_content).await
        });

        run_quality_aware_fanout(
            immediate_providers,
            meta_providers,
            meta_fut,
            content.clone(),
            cfg,
            Arc::clone(&self.cache),
            Arc::clone(&self.metrics),
        )
        .await
    }

    pub fn health_providers(&self) -> Vec<ProviderHealth> {
        self.metrics.snapshot()
    }

    pub fn fourkhdhub_active_origin(&self) -> Option<String> {
        self.fourkhdhub.pool.ranked_hosts().into_iter().next()
    }
}

pub mod cinemeta;
pub mod fourkhdhub;
pub mod ranking;
pub mod subtitles;
pub mod upstream_addon;
pub mod vidrock;

use crate::cache::CacheStore;
use crate::config::RuntimeConfig;
use crate::model::{
    BundleQualityTier, CachedStreamBundle, ContentId, Resolution, StreamCandidate, SubtitleItem,
    TitleMeta,
};
use crate::net::host_pool::ProviderMetrics;
use crate::net::security::{now_unix_ms, now_unix_secs};
use crate::providers::ranking::filter_dedup_and_rank;
use anyhow::Result;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::task::JoinSet;
use tracing::{debug, warn};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Debug, Clone)]
pub struct ProviderCapabilities {
    pub id: String,
    pub label: String,
    pub can_yield_4k: bool,
    pub yields_torrents: bool,
    pub supports_subtitles: bool,
    pub default_timeout: Duration,
    pub requires_tmdb: bool,
}

#[derive(Debug, Clone, Default)]
pub struct ProviderOutput {
    pub streams: Vec<StreamCandidate>,
    pub subtitles: Vec<SubtitleItem>,
}

#[derive(Clone)]
pub struct QueryContext<'a> {
    pub content: &'a ContentId,
    pub title_meta: Option<&'a TitleMeta>,
    pub allow_torrents: bool,
    pub direct_link_mode: bool,
    pub tmdb_api_key: Option<&'a str>,
}

/// Zero-macro async provider trait.
pub trait StreamProvider: Send + Sync {
    fn capabilities(&self) -> &ProviderCapabilities;
    fn fetch<'a>(&'a self, ctx: &'a QueryContext<'a>) -> BoxFuture<'a, Result<ProviderOutput>>;
}

struct TaskOutcome {
    id: String,
    label: String,
    can_yield_4k: bool,
    latency_ms: u64,
    result: Result<ProviderOutput>,
}

enum FanoutPhase {
    WaitingAny,
    Has1080pWaiting4k,
    Has4kGrace,
}

/// Quality-aware parallel fan-out:
/// - `immediate_providers` (e.g. `UPSTREAM_ADDON_URLS`) launch at t=0 in parallel with Cinemeta.
/// - `meta_providers` (`4KHDHub`, `VidRock`) launch the instant Cinemeta resolves (no blocking Torrentio!).
/// - A 1080p hit NEVER aborts pending `can_yield_4k` providers.
/// - Early exit is permitted ONLY after a verified direct HTTP or Debrid-cached 2160p hit (+ short grace).
/// - When `T_4K_WAIT` expires with 4K providers still running, returns the interim bundle with
///   `is_complete = false` and hands remaining 4K tasks to a deduplicated Background 4K Upgrade task.
pub async fn run_quality_aware_fanout(
    immediate_providers: Vec<Arc<dyn StreamProvider>>,
    meta_providers: Vec<Arc<dyn StreamProvider>>,
    meta_fut: BoxFuture<'static, Option<TitleMeta>>,
    content: ContentId,
    cfg: Arc<RuntimeConfig>,
    cache: Arc<CacheStore>,
    metrics: Arc<ProviderMetrics>,
) -> CachedStreamBundle {
    let t_start = Instant::now();
    let t_4k_wait = Duration::from_millis(cfg.file.resolution.fourk_wait_ms);
    let t_4k_grace = Duration::from_millis(cfg.file.resolution.fourk_grace_ms);
    let t_hard = Duration::from_millis(cfg.file.resolution.hard_deadline_ms);
    let t_bg_cap = Duration::from_millis(cfg.file.resolution.bg_upgrade_cap_ms);

    let mut set: JoinSet<TaskOutcome> = JoinSet::new();
    let mut pending_4k: usize = 0;
    let mut spawned_count: usize = 0;

    let spawn_provider = |provider: Arc<dyn StreamProvider>,
                          set: &mut JoinSet<TaskOutcome>,
                          pending_4k: &mut usize,
                          spawned_count: &mut usize,
                          title_meta: Option<TitleMeta>| {
        let caps = provider.capabilities().clone();
        let (allowed, _is_probe) = metrics.allow_request(&caps.id, &caps.label);
        if !allowed {
            return;
        }
        if caps.can_yield_4k {
            *pending_4k += 1;
        }
        *spawned_count += 1;
        let c = content.clone();
        let allow_torrents = cfg.file.proxy.allow_torrent_streams;
        let direct_link_mode = cfg.file.proxy.direct_link_mode;
        let tmdb_key = cfg.file.providers.tmdb_api_key.clone();
        set.spawn(async move {
            let t0 = Instant::now();
            let ctx = QueryContext {
                content: &c,
                title_meta: title_meta.as_ref(),
                allow_torrents,
                direct_link_mode,
                tmdb_api_key: tmdb_key.as_deref(),
            };
            let res = tokio::time::timeout(caps.default_timeout, provider.fetch(&ctx))
                .await
                .unwrap_or_else(|_| Err(anyhow::anyhow!("timeout after {:?}", caps.default_timeout)));
            TaskOutcome {
                id: caps.id,
                label: caps.label,
                can_yield_4k: caps.can_yield_4k,
                latency_ms: t0.elapsed().as_millis() as u64,
                result: res,
            }
        });
    };

    // Launch IMDb-ID providers immediately at t=0 (zero Cinemeta wait!).
    for provider in immediate_providers {
        spawn_provider(provider, &mut set, &mut pending_4k, &mut spawned_count, None);
    }

    let mut meta_pending = !meta_providers.is_empty();
    let mut meta_providers_opt = Some(meta_providers);
    let mut title_meta: Option<TitleMeta> = None;
    let mut meta_fut = meta_fut;

    // Reserve pending_4k count for meta-dependent 4K providers until Cinemeta resolves
    let reserved_meta_4k = meta_providers_opt
        .as_ref()
        .map(|v| v.iter().filter(|p| p.capabilities().can_yield_4k).count())
        .unwrap_or(0);
    pending_4k += reserved_meta_4k;

    let mut raw_streams: Vec<StreamCandidate> = Vec::new();
    let mut raw_subs: Vec<SubtitleItem> = Vec::new();
    let mut had_transient_error = false;
    let mut has_http_or_cached_4k = false;
    let mut has_any_4k = false;
    let mut has_1080 = false;
    let mut phase = FanoutPhase::WaitingAny;
    let mut wait_4k_sleep: Option<Pin<Box<tokio::time::Sleep>>> = None;
    let mut grace_4k_sleep: Option<Pin<Box<tokio::time::Sleep>>> = None;
    let hard_sleep = tokio::time::sleep(t_hard);
    tokio::pin!(hard_sleep);
    let mut handoff_bg_4k = false;

    loop {
        if set.is_empty() && !meta_pending {
            break;
        }
        tokio::select! {
            biased;

            meta_res = meta_fut.as_mut(), if meta_pending => {
                meta_pending = false;
                pending_4k = pending_4k.saturating_sub(reserved_meta_4k);
                title_meta = meta_res;
                if let Some(m_providers) = meta_providers_opt.take() {
                    if title_meta.is_some() {
                        for p in m_providers {
                            spawn_provider(p, &mut set, &mut pending_4k, &mut spawned_count, title_meta.clone());
                        }
                    }
                }
                if pending_4k == 0 && (has_http_or_cached_4k || has_any_4k || has_1080) && set.is_empty() {
                    break;
                }
            }

            joined = set.join_next(), if !set.is_empty() => {
                let Some(Ok(out)) = joined else {
                    continue;
                };
                if out.can_yield_4k {
                    pending_4k = pending_4k.saturating_sub(1);
                }
                match out.result {
                    Ok(payload) => {
                        metrics.record_success(&out.id, &out.label, out.latency_ms, payload.streams.len());
                        // Incremental evaluation over ONLY the newly arrived batch (avoids re-sorting 475 streams per tick).
                        if !payload.streams.is_empty() {
                            let batch_ranked = filter_dedup_and_rank(
                                &payload.streams,
                                content.media_type,
                                title_meta.as_ref(),
                                &cfg,
                                None,
                            );
                            for (s, _) in &batch_ranked {
                                if !s.is_fallback {
                                    if s.resolution == Resolution::Uhd2160 {
                                        has_any_4k = true;
                                        if matches!(s.source, crate::model::MediaSource::Http { .. }) || s.debrid_cached {
                                            has_http_or_cached_4k = true;
                                        }
                                    }
                                    if s.resolution >= Resolution::Fhd1080 {
                                        has_1080 = true;
                                    }
                                }
                            }
                        }
                        raw_streams.extend(payload.streams);
                        raw_subs.extend(payload.subtitles);
                    }
                    Err(e) => {
                        had_transient_error = true;
                        let status = extract_http_status(&e.to_string());
                        metrics.record_failure(&out.id, &out.label, out.latency_ms, status, None);
                        debug!("provider {} failed: {e}", out.id);
                    }
                }

                // Only arm the fast 500ms early-exit grace once a direct HTTP or Debrid-cached 4K arrives;
                // if only P2P infoHash 4K arrived, keep waiting (up to fourk_wait_ms) so built-in HTTP
                // providers (4KHDHub, VidRock) aren't aborted before they can respond.
                if has_http_or_cached_4k {
                    if pending_4k == 0 && !meta_pending {
                        set.abort_all();
                        break;
                    }
                    if !matches!(phase, FanoutPhase::Has4kGrace) {
                        phase = FanoutPhase::Has4kGrace;
                        wait_4k_sleep = None;
                        grace_4k_sleep = Some(Box::pin(tokio::time::sleep(t_4k_grace)));
                    }
                } else if has_1080 || has_any_4k {
                    if pending_4k == 0 && !meta_pending {
                        set.abort_all();
                        break;
                    }
                    if matches!(phase, FanoutPhase::WaitingAny) {
                        phase = FanoutPhase::Has1080pWaiting4k;
                        let remaining = t_4k_wait.saturating_sub(t_start.elapsed());
                        if remaining.is_zero() {
                            handoff_bg_4k = true;
                            break;
                        }
                        wait_4k_sleep = Some(Box::pin(tokio::time::sleep(remaining)));
                    }
                }
            }

            _ = async {
                if let Some(ref mut s) = wait_4k_sleep {
                    s.as_mut().await;
                }
            }, if wait_4k_sleep.is_some() => {
                // T_4K_WAIT elapsed with 4K providers still running -> DO NOT abort them; hand off to bg upgrade!
                handoff_bg_4k = pending_4k > 0;
                break;
            }

            _ = async {
                if let Some(ref mut s) = grace_4k_sleep {
                    s.as_mut().await;
                }
            }, if grace_4k_sleep.is_some() => {
                set.abort_all();
                break;
            }

            _ = &mut hard_sleep => {
                warn!("fan-out hit hard deadline for {}", content.cache_key());
                if pending_4k > 0 && !has_http_or_cached_4k {
                    handoff_bg_4k = true;
                } else {
                    set.abort_all();
                }
                break;
            }
        }
    }

    let is_complete = !handoff_bg_4k;
    let bundle = build_bundle(&content, &raw_streams, &raw_subs, title_meta.as_ref(), &cfg, is_complete);

    if bundle.streams.is_empty() {
        if spawned_count > 0 && !had_transient_error && is_complete {
            cache.put_negative(&content.cache_key(), "no_streams", crate::cache::NEGATIVE_STREAM_TTL_SECS);
        }
    } else {
        cache.put_streams_monotonic(bundle.clone(), cfg.config_epoch);
    }

    // Detached Background 4K Upgrade task (singleflight-deduped, monotonic CAS, config_epoch-checked).
    if handoff_bg_4k && !set.is_empty() {
        let upgrade_key = content.cache_key();
        if cache.upgrade_inflight.insert(upgrade_key.clone()) {
            let bg_raw = raw_streams;
            let bg_subs = raw_subs;
            let bg_cache = Arc::clone(&cache);
            let bg_metrics = Arc::clone(&metrics);
            let bg_cfg = Arc::clone(&cfg);
            let bg_content = content;
            let bg_meta = title_meta;

            tokio::spawn(async move {
                struct DropUpgradeKey(Arc<CacheStore>, String);
                impl Drop for DropUpgradeKey {
                    fn drop(&mut self) {
                        self.0.upgrade_inflight.remove(&self.1);
                    }
                }
                let _guard = DropUpgradeKey(Arc::clone(&bg_cache), upgrade_key.clone());

                let mut merged_streams = bg_raw;
                let mut merged_subs = bg_subs;
                let deadline = tokio::time::sleep(t_bg_cap);
                tokio::pin!(deadline);

                while !set.is_empty() {
                    tokio::select! {
                        biased;
                        res = set.join_next() => {
                            let Some(Ok(out)) = res else { continue };
                            match out.result {
                                Ok(payload) => {
                                    bg_metrics.record_success(&out.id, &out.label, out.latency_ms, payload.streams.len());
                                    merged_streams.extend(payload.streams);
                                    merged_subs.extend(payload.subtitles);
                                }
                                Err(e) => {
                                    let status = extract_http_status(&e.to_string());
                                    bg_metrics.record_failure(&out.id, &out.label, out.latency_ms, status, None);
                                }
                            }
                        }
                        _ = &mut deadline => {
                            set.abort_all();
                            break;
                        }
                    }
                }

                let upgraded = build_bundle(
                    &bg_content,
                    &merged_streams,
                    &merged_subs,
                    bg_meta.as_ref(),
                    &bg_cfg,
                    true,
                );
                if !upgraded.streams.is_empty() {
                    bg_cache.put_streams_monotonic(upgraded, bg_cfg.config_epoch);
                }
            });
        } else {
            set.abort_all();
        }
    }

    bundle
}

fn build_bundle(
    content: &ContentId,
    raw_streams: &[StreamCandidate],
    raw_subs: &[SubtitleItem],
    meta: Option<&TitleMeta>,
    cfg: &RuntimeConfig,
    is_complete: bool,
) -> CachedStreamBundle {
    let ranked = filter_dedup_and_rank(raw_streams, content.media_type, meta, cfg, None);
    let best_score = ranked.first().map(|(_, s)| *s).unwrap_or(0);
    let ranked_cands: Vec<StreamCandidate> = ranked.iter().map(|(c, _)| c.clone()).collect();
    let quality_tier = BundleQualityTier::from_streams(&ranked_cands);

    CachedStreamBundle {
        cache_key: content.cache_key(),
        // Store raw candidates so per-client `/c/{cfg}` preferences re-filter post-cache cleanly.
        streams: raw_streams.to_vec(),
        subtitles: raw_subs.to_vec(),
        quality_tier,
        best_score,
        is_complete,
        config_epoch: cfg.config_epoch,
        updated_at_ms: now_unix_ms(),
        expires_at: now_unix_secs().saturating_add(cfg.file.resolution.stream_cache_ttl_secs),
    }
}

fn extract_http_status(msg: &str) -> Option<u16> {
    let idx = msg.find("HTTP ")?;
    let rest = &msg[idx + 5..];
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    digits.parse::<u16>().ok()
}

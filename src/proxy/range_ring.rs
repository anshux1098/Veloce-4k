use crate::cache::CacheStore;
use crate::config::RuntimeConfig;
use crate::model::RegisteredTarget;
use crate::net::security::{format_reqwest_err, now_unix_secs};
use crate::proxy::build_reqwest_headers;
use anyhow::{anyhow, Result};
use bytes::{Bytes, BytesMut};
use dashmap::DashMap;
use futures_util::StreamExt;
use serde::Serialize;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use thiserror::Error;
use tokio::sync::{Notify, Semaphore};
use tokio_util::sync::CancellationToken;
use url::Url;

const STEP_DOWN_SIZES: &[usize] = &[
    4 * 1024 * 1024,
    2 * 1024 * 1024,
    1024 * 1024,
    512 * 1024,
    256 * 1024,
    64 * 1024,
];

#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
#[error("invalid HTTP Range header")]
pub struct RangeParseError;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyMetricsSnapshot {
    pub chunk_hits: u64,
    pub chunk_misses: u64,
    pub inflight_coalesced: u64,
    pub step_downs: u64,
    pub bytes_served: u64,
    pub evictions: u64,
    pub budget_skips: u64,
}

#[derive(Default)]
pub struct ProxyMetrics {
    pub chunk_hits: AtomicU64,
    pub chunk_misses: AtomicU64,
    pub inflight_coalesced: AtomicU64,
    pub step_downs: AtomicU64,
    pub bytes_served: AtomicU64,
    pub evictions: AtomicU64,
    pub budget_skips: AtomicU64,
}

impl ProxyMetrics {
    pub fn snapshot(&self) -> ProxyMetricsSnapshot {
        ProxyMetricsSnapshot {
            chunk_hits: self.chunk_hits.load(Ordering::Relaxed),
            chunk_misses: self.chunk_misses.load(Ordering::Relaxed),
            inflight_coalesced: self.inflight_coalesced.load(Ordering::Relaxed),
            step_downs: self.step_downs.load(Ordering::Relaxed),
            bytes_served: self.bytes_served.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
            budget_skips: self.budget_skips.load(Ordering::Relaxed),
        }
    }
}

/// Global bounded RAM accounting shared across ALL active proxy sessions.
pub struct GlobalBufferBudget {
    cap: AtomicUsize,
    allocated: AtomicUsize,
}

impl GlobalBufferBudget {
    pub fn new(cap_bytes: usize) -> Self {
        Self {
            cap: AtomicUsize::new(cap_bytes.max(1024 * 1024)),
            allocated: AtomicUsize::new(0),
        }
    }

    pub fn cap(&self) -> usize {
        self.cap.load(Ordering::Relaxed)
    }

    pub fn set_cap(&self, cap_bytes: usize) {
        self.cap.store(cap_bytes.max(1024 * 1024), Ordering::Relaxed);
    }

    pub fn allocated(&self) -> usize {
        self.allocated.load(Ordering::Relaxed)
    }

    /// Pre-reserve `bytes` before allocating buffers so peak memory stays strictly bounded.
    pub fn try_reserve(&self, bytes: usize) -> bool {
        let cap = self.cap();
        let mut cur = self.allocated.load(Ordering::Relaxed);
        loop {
            let next = cur.saturating_add(bytes);
            if next > cap {
                return false;
            }
            match self.allocated.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(actual) => cur = actual,
            }
        }
    }

    pub fn release(&self, bytes: usize) {
        let _ = self
            .allocated
            .fetch_update(Ordering::AcqRel, Ordering::Relaxed, |cur| {
                Some(cur.saturating_sub(bytes))
            });
    }
}

/// RAII handle accounting for an active HTTP reader on a `StreamSession`.
pub struct ReaderGuard {
    session: Arc<StreamSession>,
}

impl Drop for ReaderGuard {
    fn drop(&mut self) {
        self.session.active_readers.fetch_sub(1, Ordering::AcqRel);
        self.session
            .last_active_unix
            .store(now_unix_secs(), Ordering::Relaxed);
    }
}

struct PinnedSlice {
    start: u64,
    data: Bytes,
}

impl PinnedSlice {
    /// Serve exact slice or overlapping prefix up to end of pinned range (avoids re-fetching boundary chunk).
    fn slice_overlap(&self, offset: u64, end: u64) -> Option<Bytes> {
        let p_end = self.start + self.data.len() as u64;
        if offset < self.start || offset >= p_end {
            return None;
        }
        let s = (offset - self.start) as usize;
        let e = ((end + 1).min(p_end) - self.start) as usize;
        (s < e).then(|| self.data.slice(s..e))
    }
}

struct ChunkSlot {
    data: Bytes,
    last_used: u64,
}

struct InflightState {
    segments: Vec<Bytes>,
    total_len: usize,
    done: bool,
    step_down_retry: bool,
    error: Option<String>,
}

/// Singleflight progressive chunk state:
/// - Deduplicates concurrent foreground + lookahead fetches for the same aligned chunk.
/// - Publishes incoming network packets incrementally so foreground readers get low TTFB
///   without waiting for the entire 4 MiB chunk to finish downloading.
struct InflightChunk {
    chunk_start: u64,
    chunk_size: usize,
    is_foreground: AtomicBool,
    state: Mutex<InflightState>,
    notify: Notify,
}

impl InflightChunk {
    fn new(chunk_start: u64, chunk_size: usize, is_foreground: bool) -> Self {
        Self {
            chunk_start,
            chunk_size,
            is_foreground: AtomicBool::new(is_foreground),
            state: Mutex::new(InflightState {
                segments: Vec::with_capacity(8),
                total_len: 0,
                done: false,
                step_down_retry: false,
                error: None,
            }),
            notify: Notify::new(),
        }
    }

    fn push_segment(&self, seg: Bytes) {
        if let Ok(mut st) = self.state.lock() {
            st.total_len = st.total_len.saturating_add(seg.len());
            st.segments.push(seg);
        }
        self.notify.notify_waiters();
    }

    fn finish_ok(&self) -> Option<Bytes> {
        let out = if let Ok(mut st) = self.state.lock() {
            let total = st.total_len;
            let merged = if st.segments.len() == 1 {
                st.segments[0].clone()
            } else {
                let mut buf = BytesMut::with_capacity(total);
                for seg in &st.segments {
                    buf.extend_from_slice(seg);
                }
                buf.freeze()
            };
            st.done = true;
            Some(merged)
        } else {
            None
        };
        self.notify.notify_waiters();
        out
    }

    fn finish_err(&self, err: String, step_down_retry: bool) {
        if let Ok(mut st) = self.state.lock() {
            st.done = true;
            st.step_down_retry = step_down_retry;
            st.error = Some(err);
        }
        self.notify.notify_waiters();
    }

    fn try_read_range(&self, offset: u64, end: u64) -> ReadWaitOutcome {
        let Ok(st) = self.state.lock() else {
            return ReadWaitOutcome::Err("inflight lock poisoned".to_string(), false);
        };
        let rel_start = offset.saturating_sub(self.chunk_start) as usize;
        let rel_end = ((end - self.chunk_start) + 1) as usize;
        if st.total_len > rel_start && (st.total_len >= rel_end || st.done) {
            let avail_end = rel_end.min(st.total_len);
            let slice = slice_segments(&st.segments, rel_start, avail_end);
            return ReadWaitOutcome::Ready(slice);
        }
        if st.done {
            if let Some(ref e) = st.error {
                return ReadWaitOutcome::Err(e.clone(), st.step_down_retry);
            }
            return ReadWaitOutcome::Err("upstream returned truncated chunk".to_string(), false);
        }
        ReadWaitOutcome::Pending
    }
}

enum ReadWaitOutcome {
    Ready(Bytes),
    Pending,
    Err(String, bool),
}

fn slice_segments(segments: &[Bytes], start: usize, end: usize) -> Bytes {
    let mut cursor = 0usize;
    let need = end.saturating_sub(start);
    let mut out: Option<BytesMut> = None;

    for seg in segments {
        let seg_end = cursor + seg.len();
        if seg_end <= start {
            cursor = seg_end;
            continue;
        }
        if cursor >= end {
            break;
        }
        let local_s = start.saturating_sub(cursor);
        let local_e = end.min(seg_end) - cursor;
        if local_e - local_s == need && out.is_none() {
            // Fast path: zero-copy slice inside a single received packet.
            return seg.slice(local_s..local_e);
        }
        let buf = out.get_or_insert_with(|| BytesMut::with_capacity(need));
        buf.extend_from_slice(&seg[local_s..local_e]);
        cursor = seg_end;
    }

    out.map(BytesMut::freeze).unwrap_or_default()
}

/// RAII cleanup ensuring an `inflight_chunks` entry is removed even on cancellation/panic.
struct InflightChunkGuard<'a> {
    map: &'a DashMap<u64, Arc<InflightChunk>>,
    key: u64,
    entry: Arc<InflightChunk>,
    finished: bool,
}

impl<'a> InflightChunkGuard<'a> {
    fn new(map: &'a DashMap<u64, Arc<InflightChunk>>, key: u64, entry: Arc<InflightChunk>) -> Self {
        Self {
            map,
            key,
            entry,
            finished: false,
        }
    }

    fn complete_ok(mut self) -> Option<Bytes> {
        self.finished = true;
        let merged = self.entry.finish_ok();
        self.map.remove(&self.key);
        merged
    }

    fn complete_err(mut self, err: String, step_down_retry: bool) {
        self.finished = true;
        self.entry.finish_err(err, step_down_retry);
        self.map.remove(&self.key);
    }
}

impl Drop for InflightChunkGuard<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.entry.finish_err("chunk fetch cancelled".to_string(), false);
            self.map.remove(&self.key);
        }
    }
}

/// Bounded zero-copy RAM Range ring-buffer session with:
/// - Single-RTT `open` (combined Range probe + pinned MKV head) + background pinned tail
/// - Per-chunk singleflight deduplication & progressive packet delivery
/// - Boundary overlap slicing on pinned head/tail
/// - Retry-once chunk step-down on range-size `403`/`413`
/// - Strict cross-session global RAM cap (never overshoots `ring_buffer_mb`)
pub struct StreamSession {
    pub target: RegisteredTarget,
    pub total_size: u64,
    pub content_type: String,
    pub range_supported: bool,
    client: reqwest::Client,
    budget: Arc<GlobalBufferBudget>,
    metrics: Arc<ProxyMetrics>,
    host_max_range: Arc<DashMap<String, usize>>,
    peer_sessions: Arc<DashMap<String, Weak<StreamSession>>>,
    cache: Arc<CacheStore>,
    host_key: String,
    chunk_size: AtomicUsize,
    prefetch_workers: usize,
    worker_sem: Arc<Semaphore>,
    chunks: Mutex<BTreeMap<u64, ChunkSlot>>,
    inflight_chunks: DashMap<u64, Arc<InflightChunk>>,
    head_pin: Option<PinnedSlice>,
    tail_pin: Mutex<Option<PinnedSlice>>,
    pinned_bytes: AtomicUsize,
    session_bytes: AtomicUsize,
    active_readers: AtomicUsize,
    last_active_unix: AtomicU64,
    healthy: AtomicBool,
    seek_epoch_tx: tokio::sync::watch::Sender<u64>,
    cancel: CancellationToken,
    cursor_hint: AtomicU64,
    use_counter: AtomicU64,
}

impl Drop for StreamSession {
    fn drop(&mut self) {
        self.cancel.cancel();
        let mut released = self.pinned_bytes.swap(0, Ordering::AcqRel);
        if let Ok(mut map) = self.chunks.lock() {
            for (_, slot) in map.iter() {
                released = released.saturating_add(slot.data.len());
            }
            map.clear();
        }
        if let Ok(mut tp) = self.tail_pin.lock() {
            *tp = None;
        }
        self.budget.release(released);
    }
}

impl StreamSession {
    #[allow(clippy::too_many_arguments)]
    pub async fn open(
        target: RegisteredTarget,
        client: reqwest::Client,
        budget: Arc<GlobalBufferBudget>,
        metrics: Arc<ProxyMetrics>,
        host_max_range: Arc<DashMap<String, usize>>,
        peer_sessions: Arc<DashMap<String, Weak<StreamSession>>>,
        cache: Arc<CacheStore>,
        cfg: &RuntimeConfig,
    ) -> Result<Arc<Self>> {
        let host_key = Url::parse(&target.url)
            .ok()
            .and_then(|u| u.host_str().map(|h| h.to_ascii_lowercase()))
            .unwrap_or_else(|| "unknown".to_string());

        let head_probe_want = cfg.head_prefetch_bytes().clamp(256 * 1024, 2 * 1024 * 1024);
        let head_reserved = budget.try_reserve(head_probe_want);
        let probe_len = if head_reserved { head_probe_want as u64 } else { 1 };

        // Single RTT: probe Range support + total_size AND populate MKV head pin at once!
        let probe = match probe_and_fetch_head(&client, &target, &cache, probe_len).await {
            Ok(p) => p,
            Err(e) => {
                if head_reserved {
                    budget.release(head_probe_want);
                }
                return Err(e);
            }
        };

        let (head_pin, pinned_bytes) = if probe.range_supported && head_reserved {
            let actual = probe.head_bytes.len();
            if actual < head_probe_want {
                budget.release(head_probe_want - actual);
            }
            if actual > 0 {
                (
                    Some(PinnedSlice {
                        start: 0,
                        data: probe.head_bytes,
                    }),
                    actual,
                )
            } else {
                (None, 0)
            }
        } else {
            if head_reserved {
                budget.release(head_probe_want);
            }
            (None, 0)
        };

        let (base_chunk, base_workers) = pick_adaptive_profile(&host_key, probe.total_size, cfg);
        let effective_chunk = host_max_range
            .get(&host_key)
            .map(|v| (*v).min(base_chunk))
            .unwrap_or(base_chunk);

        let tail_want = if probe.range_supported && probe.total_size > 0 {
            (if probe.total_size >= 25 * 1024 * 1024 * 1024 {
                cfg.tail_prefetch_bytes().max(4 * 1024 * 1024)
            } else if probe.total_size >= 5 * 1024 * 1024 * 1024 {
                cfg.tail_prefetch_bytes().max(2 * 1024 * 1024)
            } else {
                cfg.tail_prefetch_bytes().min(1024 * 1024)
            })
            .min(probe.total_size as usize) as u64
        } else {
            0
        };

        let (seek_epoch_tx, _) = tokio::sync::watch::channel(0u64);
        let session = Arc::new(Self {
            target: target.clone(),
            total_size: probe.total_size,
            content_type: probe.content_type,
            range_supported: probe.range_supported,
            client: client.clone(),
            budget: Arc::clone(&budget),
            metrics,
            host_max_range,
            peer_sessions,
            cache,
            host_key,
            chunk_size: AtomicUsize::new(effective_chunk),
            prefetch_workers: base_workers,
            worker_sem: Arc::new(Semaphore::new(base_workers)),
            chunks: Mutex::new(BTreeMap::new()),
            inflight_chunks: DashMap::new(),
            head_pin,
            tail_pin: Mutex::new(None),
            pinned_bytes: AtomicUsize::new(pinned_bytes),
            session_bytes: AtomicUsize::new(pinned_bytes),
            active_readers: AtomicUsize::new(0),
            last_active_unix: AtomicU64::new(now_unix_secs()),
            healthy: AtomicBool::new(true),
            seek_epoch_tx,
            cancel: CancellationToken::new(),
            cursor_hint: AtomicU64::new(0),
            use_counter: AtomicU64::new(1),
        });

        // Fetch MKV tail (Cues index) concurrently in the background using a Weak ref
        // so startup byte-0 serves after 1 RTT and session Drop is never delayed.
        if probe.range_supported && tail_want > 0 {
            let tail_start = probe.total_size.saturating_sub(tail_want);
            let head_end = pinned_bytes as u64;
            if tail_start > head_end && budget.try_reserve(tail_want as usize) {
                let weak = Arc::downgrade(&session);
                let cancel = session.cancel.clone();
                let total_size = probe.total_size;
                tokio::spawn(async move {
                    let res = tokio::select! {
                        biased;
                        _ = cancel.cancelled() => Err(anyhow!("session cancelled")),
                        r = fetch_range_simple(&client, &target, tail_start, total_size - 1) => r,
                    };
                    match res {
                        Ok(bytes) => {
                            let actual = bytes.len();
                            if actual < tail_want as usize {
                                budget.release(tail_want as usize - actual);
                            }
                            if let Some(sess) = weak.upgrade() {
                                if !sess.cancel.is_cancelled() {
                                    if let Ok(mut tp) = sess.tail_pin.lock() {
                                        *tp = Some(PinnedSlice {
                                            start: tail_start,
                                            data: bytes,
                                        });
                                        sess.pinned_bytes.fetch_add(actual, Ordering::AcqRel);
                                        sess.session_bytes.fetch_add(actual, Ordering::AcqRel);
                                        return;
                                    }
                                }
                            }
                            budget.release(actual);
                        }
                        Err(_) => {
                            budget.release(tail_want as usize);
                        }
                    }
                });
            }
        }

        Ok(session)
    }

    pub fn acquire_reader(self: &Arc<Self>) -> ReaderGuard {
        self.active_readers.fetch_add(1, Ordering::AcqRel);
        self.last_active_unix
            .store(now_unix_secs(), Ordering::Relaxed);
        ReaderGuard {
            session: Arc::clone(self),
        }
    }

    pub fn active_readers(&self) -> usize {
        self.active_readers.load(Ordering::Acquire)
    }

    pub fn last_active_unix(&self) -> u64 {
        self.last_active_unix.load(Ordering::Relaxed)
    }

    pub fn is_healthy(&self) -> bool {
        self.healthy.load(Ordering::Acquire) && !self.cancel.is_cancelled()
    }

    pub fn cancel(&self) {
        self.cancel.cancel();
    }

    pub fn chunk_size(&self) -> usize {
        self.chunk_size.load(Ordering::Relaxed)
    }

    pub fn metrics_add_served(&self, bytes: u64) {
        self.metrics.bytes_served.fetch_add(bytes, Ordering::Relaxed);
    }

    pub fn evict_to_bytes(&self, target_cap: usize) -> usize {
        let mut freed = 0usize;
        let mut cur = self.session_bytes.load(Ordering::Relaxed);
        if cur <= target_cap {
            return 0;
        }
        let cursor = self.cursor_hint.load(Ordering::Relaxed);
        if let Ok(mut map) = self.chunks.lock() {
            while cur > target_cap && !map.is_empty() {
                let drop_key = map
                    .keys()
                    .copied()
                    .max_by_key(|k| k.abs_diff(cursor))
                    .unwrap();
                if let Some(slot) = map.remove(&drop_key) {
                    let len = slot.data.len();
                    cur = cur.saturating_sub(len);
                    freed = freed.saturating_add(len);
                    self.session_bytes.fetch_sub(len, Ordering::AcqRel);
                    self.budget.release(len);
                    self.metrics.evictions.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        freed
    }

    /// Reclaim up to `need` bytes from other active sessions (furthest from their playback cursors)
    /// so global RAM usage stays strictly capped at `ring_buffer_mb`.
    fn evict_from_peers(&self, need: usize) {
        let mut reclaimed = 0usize;
        let peers: Vec<Arc<StreamSession>> = self
            .peer_sessions
            .iter()
            .filter(|kv| kv.key() != &self.target.id)
            .filter_map(|kv| kv.value().upgrade())
            .collect();
        for peer in peers {
            if reclaimed >= need {
                break;
            }
            let cur = peer.session_bytes.load(Ordering::Relaxed);
            let pinned = peer.pinned_bytes.load(Ordering::Relaxed);
            let evictable = cur.saturating_sub(pinned);
            if evictable == 0 {
                continue;
            }
            let drop_amt = evictable.min(need.saturating_sub(reclaimed));
            reclaimed = reclaimed.saturating_add(peer.evict_to_bytes(cur.saturating_sub(drop_amt)));
        }
    }

    /// Read bytes starting at `offset` up to `end` (may return a shorter prefix at pinned boundaries
    /// so callers advance smoothly without re-downloading boundary chunks).
    pub async fn read_slice(self: &Arc<Self>, offset: u64, end: u64) -> Result<Bytes> {
        if offset > end || end >= self.total_size {
            return Err(anyhow!("invalid byte range {offset}-{end}/{}", self.total_size));
        }
        self.last_active_unix
            .store(now_unix_secs(), Ordering::Relaxed);

        // Fast path 1: pinned MKV head (including boundary overlap prefix)
        if let Some(ref hp) = self.head_pin {
            if let Some(slice) = hp.slice_overlap(offset, end) {
                self.metrics.chunk_hits.fetch_add(1, Ordering::Relaxed);
                return Ok(slice);
            }
        }
        // Fast path 2: pinned MKV tail (Cues index, including boundary overlap prefix)
        if let Ok(tp_guard) = self.tail_pin.lock() {
            if let Some(ref tp) = *tp_guard {
                if let Some(slice) = tp.slice_overlap(offset, end) {
                    self.metrics.chunk_hits.fetch_add(1, Ordering::Relaxed);
                    return Ok(slice);
                }
            }
        }

        let prev_cursor = self.cursor_hint.swap(offset, Ordering::Relaxed);
        let initial_chunk_sz = self.chunk_size() as u64;
        // Out-of-window seek bumps epoch to abort stale lookahead workers immediately.
        if offset.abs_diff(prev_cursor) > initial_chunk_sz * (self.prefetch_workers as u64 + 2) {
            let next_epoch = self.seek_epoch_tx.borrow().wrapping_add(1);
            let _ = self.seek_epoch_tx.send(next_epoch);
        }

        // Allow at most 1 retry if a range-size 403/413 triggers chunk step-down.
        for attempt in 0..=1 {
            let chunk_sz = self.chunk_size() as u64;
            let chunk_idx = offset / chunk_sz;
            let chunk_start = chunk_idx * chunk_sz;
            let chunk_end = (chunk_start + chunk_sz - 1).min(self.total_size - 1);
            let clamped_end = end.min(chunk_end);

            // Fast path 3: cached ring chunk
            if let Some(slice) = self.get_chunk_slice(chunk_idx, chunk_start, offset, clamped_end) {
                self.metrics.chunk_hits.fetch_add(1, Ordering::Relaxed);
                self.maybe_spawn_lookahead(chunk_idx + 1, chunk_sz);
                return Ok(slice);
            }

            // Fast path 4: coalesce onto an existing in-flight chunk fetch (lookahead or sibling reader)
            if let Some(inflight) = self.inflight_chunks.get(&chunk_idx).map(|r| Arc::clone(&r)) {
                if inflight.chunk_start == chunk_start && inflight.chunk_size == chunk_sz as usize {
                    inflight.is_foreground.store(true, Ordering::Release);
                    self.metrics.inflight_coalesced.fetch_add(1, Ordering::Relaxed);
                    match self.await_inflight(&inflight, offset, clamped_end).await {
                        Ok(slice) => {
                            self.maybe_spawn_lookahead(chunk_idx + 1, chunk_sz);
                            return Ok(slice);
                        }
                        Err((_, true)) if attempt == 0 => continue,
                        Err((msg, _)) => return Err(anyhow!("{msg}")),
                    }
                }
            }

            // Leader: register singleflight entry, fetch chunk, publish progressive packets for low TTFB.
            self.metrics.chunk_misses.fetch_add(1, Ordering::Relaxed);
            let inflight = Arc::new(InflightChunk::new(chunk_start, chunk_sz as usize, true));
            let mut is_leader = false;
            self.inflight_chunks
                .entry(chunk_idx)
                .or_insert_with(|| {
                    is_leader = true;
                    Arc::clone(&inflight)
                });
            if !is_leader {
                // Lost tiny race to another task -> coalesce onto winner.
                if let Some(winner) = self.inflight_chunks.get(&chunk_idx).map(|r| Arc::clone(&r)) {
                    winner.is_foreground.store(true, Ordering::Release);
                    self.metrics.inflight_coalesced.fetch_add(1, Ordering::Relaxed);
                    match self.await_inflight(&winner, offset, clamped_end).await {
                        Ok(slice) => {
                            self.maybe_spawn_lookahead(chunk_idx + 1, chunk_sz);
                            return Ok(slice);
                        }
                        Err((_, true)) if attempt == 0 => continue,
                        Err((msg, _)) => return Err(anyhow!("{msg}")),
                    }
                }
            }

            // Spawn the download so the foreground waiter can return the very first packet immediately
            // while the rest of the chunk finishes populating the ring buffer!
            let sess = Arc::clone(self);
            let entry = Arc::clone(&inflight);
            let epoch = *self.seek_epoch_tx.borrow();
            tokio::spawn(async move {
                sess.run_chunk_download(chunk_idx, chunk_start, chunk_end, epoch, entry, true)
                    .await;
            });

            match self.await_inflight(&inflight, offset, clamped_end).await {
                Ok(slice) => {
                    self.maybe_spawn_lookahead(chunk_idx + 1, chunk_sz);
                    return Ok(slice);
                }
                Err((_, true)) if attempt == 0 => continue,
                Err((msg, _)) => return Err(anyhow!("{msg}")),
            }
        }

        Err(anyhow!("range chunk fetch exhausted retries"))
    }

    async fn await_inflight(
        &self,
        inflight: &Arc<InflightChunk>,
        offset: u64,
        end: u64,
    ) -> std::result::Result<Bytes, (String, bool)> {
        loop {
            let notified = inflight.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            match inflight.try_read_range(offset, end) {
                ReadWaitOutcome::Ready(bytes) => return Ok(bytes),
                ReadWaitOutcome::Err(msg, retry) => return Err((msg, retry)),
                ReadWaitOutcome::Pending => {}
            }
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => return Err(("session cancelled".to_string(), false)),
                _ = &mut notified => {}
            }
        }
    }

    fn get_chunk_slice(&self, chunk_idx: u64, chunk_start: u64, offset: u64, end: u64) -> Option<Bytes> {
        let mut map = self.chunks.lock().ok()?;
        let slot = map.get_mut(&chunk_idx)?;
        let avail_end = chunk_start + slot.data.len() as u64;
        if offset < chunk_start || offset >= avail_end {
            return None;
        }
        slot.last_used = self.use_counter.fetch_add(1, Ordering::Relaxed);
        let s = (offset - chunk_start) as usize;
        let e = ((end + 1).min(avail_end) - chunk_start) as usize;
        Some(slot.data.slice(s..e))
    }

    /// Insert chunk strictly respecting the global `ring_buffer_mb` cap (no `force_add` overshoot).
    fn insert_chunk(&self, chunk_idx: u64, data: Bytes) {
        let len = data.len();
        if len == 0 {
            return;
        }
        if !self.budget.try_reserve(len) {
            let cur = self.session_bytes.load(Ordering::Relaxed);
            self.evict_to_bytes(cur.saturating_sub(len));
            if !self.budget.try_reserve(len) {
                self.evict_from_peers(len);
                if !self.budget.try_reserve(len) {
                    // Strictly stay under global RAM cap rather than overshooting with force_add.
                    self.metrics.budget_skips.fetch_add(1, Ordering::Relaxed);
                    return;
                }
            }
        }
        if let Ok(mut map) = self.chunks.lock() {
            if let Some(old) = map.insert(
                chunk_idx,
                ChunkSlot {
                    data,
                    last_used: self.use_counter.fetch_add(1, Ordering::Relaxed),
                },
            ) {
                self.budget.release(old.data.len());
                self.session_bytes.fetch_sub(old.data.len(), Ordering::AcqRel);
            }
            self.session_bytes.fetch_add(len, Ordering::AcqRel);
        } else {
            self.budget.release(len);
        }
    }

    fn maybe_spawn_lookahead(self: &Arc<Self>, next_idx: u64, chunk_sz: u64) {
        if self.active_readers() == 0 || !self.is_healthy() {
            return;
        }
        let max_chunks = (self.budget.cap() / (chunk_sz as usize).max(1)).max(2);
        let lookahead = self.prefetch_workers.min(max_chunks / 2).max(1);
        let epoch = *self.seek_epoch_tx.borrow();

        for i in 0..lookahead as u64 {
            let idx = next_idx + i;
            let start = idx * chunk_sz;
            if start >= self.total_size {
                break;
            }
            if let Ok(map) = self.chunks.lock() {
                if map.contains_key(&idx) {
                    continue;
                }
            }
            if self.inflight_chunks.contains_key(&idx) {
                continue;
            }
            let Ok(permit) = Arc::clone(&self.worker_sem).try_acquire_owned() else {
                break;
            };
            let entry = Arc::new(InflightChunk::new(start, chunk_sz as usize, false));
            let mut claimed = false;
            self.inflight_chunks
                .entry(idx)
                .or_insert_with(|| {
                    claimed = true;
                    Arc::clone(&entry)
                });
            if !claimed {
                drop(permit);
                continue;
            }
            let sess = Arc::clone(self);
            let end = (start + chunk_sz - 1).min(self.total_size - 1);
            tokio::spawn(async move {
                let _p = permit;
                if sess.active_readers() == 0 || !sess.is_healthy() {
                    let g = InflightChunkGuard::new(&sess.inflight_chunks, idx, entry);
                    g.complete_err("session inactive".to_string(), false);
                    return;
                }
                if !entry.is_foreground.load(Ordering::Acquire)
                    && *sess.seek_epoch_tx.borrow() != epoch
                {
                    let g = InflightChunkGuard::new(&sess.inflight_chunks, idx, entry);
                    g.complete_err("seek superseded".to_string(), false);
                    return;
                }
                sess.run_chunk_download(idx, start, end, epoch, entry, false)
                    .await;
            });
        }
    }

    async fn run_chunk_download(
        &self,
        chunk_idx: u64,
        start: u64,
        end: u64,
        epoch: u64,
        entry: Arc<InflightChunk>,
        is_fg_origin: bool,
    ) {
        let guard = InflightChunkGuard::new(&self.inflight_chunks, chunk_idx, Arc::clone(&entry));
        let mut epoch_rx = self.seek_epoch_tx.subscribe();
        let headers = build_reqwest_headers(&self.target.headers);
        let expected = (end - start + 1) as usize;
        let check_epoch = || !is_fg_origin && !entry.is_foreground.load(Ordering::Acquire);

        let resp = tokio::select! {
            biased;
            _ = self.cancel.cancelled() => {
                guard.complete_err("session cancelled".to_string(), false);
                return;
            }
            _ = epoch_rx.changed(), if check_epoch() => {
                guard.complete_err("seek superseded".to_string(), false);
                return;
            }
            r = self.client
                .get(&self.target.url)
                .headers(headers)
                .header(reqwest::header::RANGE, format!("bytes={start}-{end}"))
                .send() => match r {
                    Ok(resp) => resp,
                    Err(e) => {
                        guard.complete_err(
                            format!("chunk transport error: {}", format_reqwest_err(&e)),
                            false,
                        );
                        return;
                    }
                },
        };

        let status = resp.status().as_u16();
        if matches!(status, 403 | 413) {
            // Try stepping down chunk size FIRST before treating a mid-stream 403 as expired!
            if let Some(smaller) = step_down_chunk(expected) {
                self.chunk_size.store(smaller, Ordering::Relaxed);
                self.host_max_range.insert(self.host_key.clone(), smaller);
                self.metrics.step_downs.fetch_add(1, Ordering::Relaxed);
                guard.complete_err(format!("upstream HTTP {status}; stepping down"), true);
                return;
            }
            if status == 403 && start > 0 {
                // Already at smallest chunk size -> treat as expired signed URL.
                self.healthy.store(false, Ordering::Release);
                self.cache.evict_target(&self.target.id);
                if let Some(ref ck) = self.target.content_key {
                    self.cache.evict_stream_ram(ck);
                }
            }
            guard.complete_err(format!("upstream HTTP {status}"), false);
            return;
        }
        if status == 410 {
            self.healthy.store(false, Ordering::Release);
            self.cache.evict_target(&self.target.id);
            if let Some(ref ck) = self.target.content_key {
                self.cache.evict_stream_ram(ck);
            }
            guard.complete_err("upstream URL expired (HTTP 410)".to_string(), false);
            return;
        }
        if status != 206 {
            guard.complete_err(
                format!("expected HTTP 206 for Range request, got HTTP {status}"),
                false,
            );
            return;
        }
        if let Some(cr) = resp
            .headers()
            .get(reqwest::header::CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
        {
            if let Some(cr_start) = parse_content_range_start(cr) {
                if cr_start != start {
                    guard.complete_err(
                        format!("Content-Range start mismatch: expected {start}, got {cr_start}"),
                        false,
                    );
                    return;
                }
            }
        }

        let mut received = 0usize;
        let mut stream = resp.bytes_stream();
        loop {
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => {
                    guard.complete_err("session cancelled".to_string(), false);
                    return;
                }
                _ = epoch_rx.changed(), if check_epoch() => {
                    if *epoch_rx.borrow() != epoch {
                        guard.complete_err("seek superseded".to_string(), false);
                        return;
                    }
                }
                item = stream.next() => match item {
                    Some(Ok(chunk)) => {
                        if received.saturating_add(chunk.len()) > expected.saturating_add(4096) {
                            guard.complete_err("upstream exceeded requested byte range".to_string(), false);
                            return;
                        }
                        received = received.saturating_add(chunk.len());
                        entry.push_segment(chunk);
                    }
                    Some(Err(e)) => {
                        guard.complete_err(
                            format!("chunk read error: {}", format_reqwest_err(&e)),
                            false,
                        );
                        return;
                    }
                    None => break,
                }
            }
        }

        if let Some(full) = guard.complete_ok() {
            if self.is_healthy()
                && (is_fg_origin
                    || entry.is_foreground.load(Ordering::Acquire)
                    || (*self.seek_epoch_tx.borrow() == epoch && self.active_readers() > 0))
            {
                self.insert_chunk(chunk_idx, full);
            }
        }
    }

    /// Direct streaming passthrough for upstreams that ignore `Range` (`200 OK`) or omit `Content-Length`.
    pub async fn open_passthrough_stream(&self) -> Result<(reqwest::Response, String)> {
        let headers = build_reqwest_headers(&self.target.headers);
        let resp = self
            .client
            .get(&self.target.url)
            .headers(headers)
            .send()
            .await
            .map_err(|e| anyhow!("passthrough failed: {}", format_reqwest_err(&e)))?;
        if !resp.status().is_success() {
            return Err(anyhow!("passthrough HTTP {}", resp.status().as_u16()));
        }
        let ct = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or(&self.content_type)
            .to_string();
        Ok((resp, ct))
    }
}

fn pick_adaptive_profile(host: &str, total_size: u64, cfg: &RuntimeConfig) -> (usize, usize) {
    if host.ends_with(".workers.dev") {
        (512 * 1024, 6.min(cfg.file.proxy.prefetch_workers))
    } else if host.contains("pixeldrain.") {
        (2 * 1024 * 1024, 4.min(cfg.file.proxy.prefetch_workers))
    } else if total_size >= 5 * 1024 * 1024 * 1024 {
        (4 * 1024 * 1024, cfg.file.proxy.prefetch_workers.clamp(6, 10))
    } else if total_size >= 150 * 1024 * 1024 {
        (2 * 1024 * 1024, cfg.file.proxy.prefetch_workers.clamp(4, 8))
    } else {
        (cfg.chunk_size_bytes(), cfg.file.proxy.prefetch_workers)
    }
}

fn step_down_chunk(current: usize) -> Option<usize> {
    STEP_DOWN_SIZES.iter().copied().find(|&sz| sz < current)
}

struct ProbeHeadOutcome {
    total_size: u64,
    content_type: String,
    range_supported: bool,
    head_bytes: Bytes,
}

async fn probe_and_fetch_head(
    client: &reqwest::Client,
    target: &RegisteredTarget,
    cache: &CacheStore,
    head_len: u64,
) -> Result<ProbeHeadOutcome> {
    let headers = build_reqwest_headers(&target.headers);
    let end = head_len.saturating_sub(1);
    let resp = client
        .get(&target.url)
        .headers(headers)
        .header(reqwest::header::RANGE, format!("bytes=0-{end}"))
        .send()
        .await
        .map_err(|e| anyhow!("probe failed: {}", format_reqwest_err(&e)))?;

    let status = resp.status().as_u16();
    if matches!(status, 403 | 410) {
        cache.evict_target(&target.id);
        if let Some(ref ck) = target.content_key {
            cache.evict_stream_ram(ck);
        }
        return Err(anyhow!("probe HTTP {status}"));
    }
    if !resp.status().is_success() {
        return Err(anyhow!("probe HTTP {status}"));
    }

    let ct = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/octet-stream")
        .to_string();

    if status == 206 {
        let total = resp
            .headers()
            .get(reqwest::header::CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
            .and_then(parse_content_range_total)
            .or(target.known_size)
            .unwrap_or(0);
        if total == 0 || head_len <= 1 {
            drop(resp);
            return Ok(ProbeHeadOutcome {
                total_size: total,
                content_type: ct,
                range_supported: total > 0,
                head_bytes: Bytes::new(),
            });
        }
        let max_expected = (head_len as usize).saturating_add(4096);
        let mut buf = BytesMut::with_capacity((head_len as usize).min(total as usize));
        let mut stream = resp.bytes_stream();
        while let Some(item) = stream.next().await {
            match item {
                Ok(b) => {
                    if buf.len().saturating_add(b.len()) > max_expected {
                        break;
                    }
                    buf.extend_from_slice(&b);
                }
                Err(_) => break,
            }
        }
        Ok(ProbeHeadOutcome {
            total_size: total,
            content_type: ct,
            range_supported: true,
            head_bytes: buf.freeze(),
        })
    } else {
        // Upstream returned 200 OK to Range -> Range unsupported! Drop immediately (no OOM).
        let total = resp.content_length().or(target.known_size).unwrap_or(0);
        drop(resp);
        Ok(ProbeHeadOutcome {
            total_size: total,
            content_type: ct,
            range_supported: false,
            head_bytes: Bytes::new(),
        })
    }
}

async fn fetch_range_simple(
    client: &reqwest::Client,
    target: &RegisteredTarget,
    start: u64,
    end: u64,
) -> Result<Bytes> {
    let headers = build_reqwest_headers(&target.headers);
    let resp = client
        .get(&target.url)
        .headers(headers)
        .header(reqwest::header::RANGE, format!("bytes={start}-{end}"))
        .send()
        .await?;
    if resp.status().as_u16() != 206 {
        return Err(anyhow!("pin probe expected 206"));
    }
    let expected = (end - start + 1) as usize;
    let mut buf = BytesMut::with_capacity(expected);
    let mut stream = resp.bytes_stream();
    while let Some(item) = stream.next().await {
        let b = item?;
        if buf.len().saturating_add(b.len()) > expected.saturating_add(4096) {
            return Err(anyhow!("pin response exceeded range"));
        }
        buf.extend_from_slice(&b);
    }
    Ok(buf.freeze())
}

pub fn parse_content_range_total(cr: &str) -> Option<u64> {
    let total = cr.rsplit('/').next()?.trim();
    if total == "*" {
        return None;
    }
    total.parse::<u64>().ok().filter(|&n| n > 0)
}

pub fn parse_content_range_start(cr: &str) -> Option<u64> {
    let rest = cr.trim().strip_prefix("bytes ")?;
    let (range_part, _) = rest.split_once('/')?;
    let (start_s, _) = range_part.split_once('-')?;
    start_s.trim().parse::<u64>().ok()
}

pub fn parse_http_range_header(header: &str, total_size: u64) -> Result<(u64, u64), RangeParseError> {
    if total_size == 0 {
        return Err(RangeParseError);
    }
    let trimmed = header.trim();
    let spec = trimmed.strip_prefix("bytes=").ok_or(RangeParseError)?;
    if spec.contains(',') {
        return Err(RangeParseError);
    }
    let (start_s, end_s) = spec.split_once('-').ok_or(RangeParseError)?;
    if start_s.is_empty() {
        let suffix = end_s.parse::<u64>().map_err(|_| RangeParseError)?;
        if suffix == 0 {
            return Err(RangeParseError);
        }
        let start = total_size.saturating_sub(suffix);
        return Ok((start, total_size - 1));
    }
    let start = start_s.parse::<u64>().map_err(|_| RangeParseError)?;
    if start >= total_size {
        return Err(RangeParseError);
    }
    let end = if end_s.is_empty() {
        total_size - 1
    } else {
        end_s
            .parse::<u64>()
            .map_err(|_| RangeParseError)?
            .min(total_size - 1)
    };
    if start > end {
        return Err(RangeParseError);
    }
    Ok((start, end))
}

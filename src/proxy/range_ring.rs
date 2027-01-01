use crate::cache::CacheStore;
use crate::config::RuntimeConfig;
use crate::model::RegisteredTarget;
use crate::net::security::{format_reqwest_err, now_unix_secs};
use crate::proxy::build_reqwest_headers;
use anyhow::{anyhow, Result};
use bytes::{Bytes, BytesMut};
use dashmap::DashMap;
use futures_util::StreamExt;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::{watch, Semaphore};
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

    pub fn force_add(&self, bytes: usize) {
        self.allocated.fetch_add(bytes, Ordering::AcqRel);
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

impl Drop for PinnedSlice {
    fn drop(&mut self) {
        // Budget released explicitly when session drops
    }
}

struct ChunkSlot {
    data: Bytes,
    last_used: u64,
}

/// Bounded zero-copy RAM Range ring-buffer session with MKV head/tail seek pinning
/// and epoch-based rapid-seek cancellation.
pub struct StreamSession {
    pub target: RegisteredTarget,
    pub total_size: u64,
    pub content_type: String,
    pub range_supported: bool,
    client: reqwest::Client,
    budget: Arc<GlobalBufferBudget>,
    host_max_range: Arc<DashMap<String, usize>>,
    cache: Arc<CacheStore>,
    host_key: String,
    chunk_size: AtomicUsize,
    prefetch_workers: usize,
    worker_sem: Arc<Semaphore>,
    chunks: Mutex<BTreeMap<u64, ChunkSlot>>,
    head_pin: Option<PinnedSlice>,
    tail_pin: Option<PinnedSlice>,
    pinned_bytes: usize,
    session_bytes: AtomicUsize,
    active_readers: AtomicUsize,
    last_active_unix: AtomicU64,
    healthy: AtomicBool,
    seek_epoch_tx: watch::Sender<u64>,
    cancel: CancellationToken,
    cursor_hint: AtomicU64,
    use_counter: AtomicU64,
}

impl Drop for StreamSession {
    fn drop(&mut self) {
        self.cancel.cancel();
        let mut released = self.pinned_bytes;
        if let Ok(mut map) = self.chunks.lock() {
            for (_, slot) in map.iter() {
                released = released.saturating_add(slot.data.len());
            }
            map.clear();
        }
        self.budget.release(released);
    }
}

impl StreamSession {
    pub async fn open(
        target: RegisteredTarget,
        client: reqwest::Client,
        budget: Arc<GlobalBufferBudget>,
        host_max_range: Arc<DashMap<String, usize>>,
        cache: Arc<CacheStore>,
        cfg: &RuntimeConfig,
    ) -> Result<Arc<Self>> {
        let host_key = Url::parse(&target.url)
            .ok()
            .and_then(|u| u.host_str().map(|h| h.to_ascii_lowercase()))
            .unwrap_or_else(|| "unknown".to_string());

        let (total_size, content_type, range_supported) =
            probe_target(&client, &target, &cache).await?;

        let (base_chunk, base_workers) = pick_adaptive_profile(&host_key, total_size, cfg);
        let effective_chunk = host_max_range
            .get(&host_key)
            .map(|v| (*v).min(base_chunk))
            .unwrap_or(base_chunk);

        let (head_pin, tail_pin, pinned_bytes) = if range_supported && total_size > 0 {
            let head_want = (if total_size >= 5 * 1024 * 1024 * 1024 {
                cfg.head_prefetch_bytes().max(2 * 1024 * 1024)
            } else {
                cfg.head_prefetch_bytes().min(1024 * 1024)
            })
            .min(total_size as usize) as u64;

            let tail_want = (if total_size >= 25 * 1024 * 1024 * 1024 {
                cfg.tail_prefetch_bytes().max(4 * 1024 * 1024)
            } else if total_size >= 5 * 1024 * 1024 * 1024 {
                cfg.tail_prefetch_bytes().max(2 * 1024 * 1024)
            } else {
                cfg.tail_prefetch_bytes().min(1024 * 1024)
            })
            .min(total_size as usize) as u64;

            let mut total_pinned = 0usize;
            let hp = if budget.try_reserve(head_want as usize) {
                match fetch_range_simple(&client, &target, 0, head_want - 1).await {
                    Ok(bytes) => {
                        let actual = bytes.len();
                        if actual < head_want as usize {
                            budget.release(head_want as usize - actual);
                        }
                        total_pinned += actual;
                        Some(PinnedSlice { start: 0, data: bytes })
                    }
                    Err(_) => {
                        budget.release(head_want as usize);
                        None
                    }
                }
            } else {
                None
            };

            let tail_start = total_size.saturating_sub(tail_want);
            let tp = if tail_start > head_want && budget.try_reserve(tail_want as usize) {
                match fetch_range_simple(&client, &target, tail_start, total_size - 1).await {
                    Ok(bytes) => {
                        let actual = bytes.len();
                        if actual < tail_want as usize {
                            budget.release(tail_want as usize - actual);
                        }
                        total_pinned += actual;
                        Some(PinnedSlice {
                            start: tail_start,
                            data: bytes,
                        })
                    }
                    Err(_) => {
                        budget.release(tail_want as usize);
                        None
                    }
                }
            } else {
                None
            };
            (hp, tp, total_pinned)
        } else {
            (None, None, 0)
        };

        let (seek_epoch_tx, _) = watch::channel(0u64);
        Ok(Arc::new(Self {
            target,
            total_size,
            content_type,
            range_supported,
            client,
            budget,
            host_max_range,
            cache,
            host_key,
            chunk_size: AtomicUsize::new(effective_chunk),
            prefetch_workers: base_workers,
            worker_sem: Arc::new(Semaphore::new(base_workers)),
            chunks: Mutex::new(BTreeMap::new()),
            head_pin,
            tail_pin,
            pinned_bytes,
            session_bytes: AtomicUsize::new(pinned_bytes),
            active_readers: AtomicUsize::new(0),
            last_active_unix: AtomicU64::new(now_unix_secs()),
            healthy: AtomicBool::new(true),
            seek_epoch_tx,
            cancel: CancellationToken::new(),
            cursor_hint: AtomicU64::new(0),
            use_counter: AtomicU64::new(1),
        }))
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

    pub fn evict_to_bytes(&self, target_cap: usize) {
        let mut cur = self.session_bytes.load(Ordering::Relaxed);
        if cur <= target_cap {
            return;
        }
        let cursor = self.cursor_hint.load(Ordering::Relaxed);
        if let Ok(mut map) = self.chunks.lock() {
            while cur > target_cap && !map.is_empty() {
                // Evict chunk furthest from active playback cursor
                let drop_key = map
                    .keys()
                    .copied()
                    .max_by_key(|k| k.abs_diff(cursor))
                    .unwrap();
                if let Some(slot) = map.remove(&drop_key) {
                    let len = slot.data.len();
                    cur = cur.saturating_sub(len);
                    self.session_bytes.fetch_sub(len, Ordering::AcqRel);
                    self.budget.release(len);
                }
            }
        }
    }

    /// Read exact bytes `[offset..=end]`. Serves pinned MKV head/tail in `<0.1 ms`
    /// WITHOUT bumping `seek_epoch` or cancelling sequential prefetch workers!
    pub async fn read_slice(self: &Arc<Self>, offset: u64, end: u64) -> Result<Bytes> {
        if offset > end || end >= self.total_size {
            return Err(anyhow!("invalid byte range {offset}-{end}/{}", self.total_size));
        }
        self.last_active_unix
            .store(now_unix_secs(), Ordering::Relaxed);

        // Fast path 1: pinned MKV head
        if let Some(ref hp) = self.head_pin {
            let hp_end = hp.start + hp.data.len() as u64;
            if offset >= hp.start && (end + 1) <= hp_end {
                let s = (offset - hp.start) as usize;
                let e = (end + 1 - hp.start) as usize;
                return Ok(hp.data.slice(s..e));
            }
        }
        // Fast path 2: pinned MKV tail (Cues index)
        if let Some(ref tp) = self.tail_pin {
            let tp_end = tp.start + tp.data.len() as u64;
            if offset >= tp.start && (end + 1) <= tp_end {
                let s = (offset - tp.start) as usize;
                let e = (end + 1 - tp.start) as usize;
                return Ok(tp.data.slice(s..e));
            }
        }

        let prev_cursor = self.cursor_hint.swap(offset, Ordering::Relaxed);
        let chunk_sz = self.chunk_size() as u64;
        // Out-of-window seek bumps epoch to abort stale lookahead workers immediately.
        if offset.abs_diff(prev_cursor) > chunk_sz * (self.prefetch_workers as u64 + 2) {
            let next_epoch = self.seek_epoch_tx.borrow().wrapping_add(1);
            let _ = self.seek_epoch_tx.send(next_epoch);
        }

        let chunk_idx = offset / chunk_sz;
        let chunk_start = chunk_idx * chunk_sz;
        let chunk_end = (chunk_start + chunk_sz - 1).min(self.total_size - 1);

        // Fast path 3: cached ring chunk
        if let Some(slice) = self.get_chunk_slice(chunk_idx, chunk_start, offset, end) {
            self.maybe_spawn_lookahead(chunk_idx + 1);
            return Ok(slice);
        }

        // Fetch aligned chunk with strict 206 + Content-Range validation
        let epoch = *self.seek_epoch_tx.borrow();
        let data = self.fetch_chunk_exact(chunk_start, chunk_end, epoch).await?;
        self.insert_chunk(chunk_idx, data.clone());
        self.maybe_spawn_lookahead(chunk_idx + 1);

        let slice_start = (offset - chunk_start) as usize;
        let slice_end = ((end + 1).min(chunk_start + data.len() as u64) - chunk_start) as usize;
        if slice_start >= slice_end {
            return Err(anyhow!("upstream returned truncated chunk"));
        }
        Ok(data.slice(slice_start..slice_end))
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

    fn insert_chunk(&self, chunk_idx: u64, data: Bytes) {
        let len = data.len();
        // Make room if globally full
        if !self.budget.try_reserve(len) {
            self.evict_to_bytes(self.session_bytes.load(Ordering::Relaxed).saturating_sub(len));
            if !self.budget.try_reserve(len) {
                self.budget.force_add(len);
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

    fn maybe_spawn_lookahead(self: &Arc<Self>, next_idx: u64) {
        if self.active_readers() == 0 || !self.is_healthy() {
            return;
        }
        let chunk_sz = self.chunk_size() as u64;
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
            let Ok(permit) = Arc::clone(&self.worker_sem).try_acquire_owned() else {
                break;
            };
            let sess = Arc::clone(self);
            let end = (start + chunk_sz - 1).min(self.total_size - 1);
            tokio::spawn(async move {
                let _p = permit;
                if sess.active_readers() == 0 || !sess.is_healthy() {
                    return;
                }
                if *sess.seek_epoch_tx.borrow() != epoch {
                    return;
                }
                if let Ok(data) = sess.fetch_chunk_exact(start, end, epoch).await {
                    if *sess.seek_epoch_tx.borrow() == epoch && sess.active_readers() > 0 {
                        sess.insert_chunk(idx, data);
                    }
                }
            });
        }
    }

    async fn fetch_chunk_exact(&self, start: u64, end: u64, epoch: u64) -> Result<Bytes> {
        let mut epoch_rx = self.seek_epoch_tx.subscribe();
        let headers = build_reqwest_headers(&self.target.headers);
        let expected = (end - start + 1) as usize;

        let resp = tokio::select! {
            biased;
            _ = self.cancel.cancelled() => return Err(anyhow!("session cancelled")),
            _ = epoch_rx.changed() => return Err(anyhow!("seek superseded")),
            r = self.client
                .get(&self.target.url)
                .headers(headers)
                .header(reqwest::header::RANGE, format!("bytes={start}-{end}"))
                .send() => r.map_err(|e| anyhow!("chunk transport error: {}", format_reqwest_err(&e)))?,
        };

        let status = resp.status().as_u16();
        if matches!(status, 403 | 413) {
            if let Some(smaller) = step_down_chunk(self.chunk_size()) {
                self.chunk_size.store(smaller, Ordering::Relaxed);
                self.host_max_range.insert(self.host_key.clone(), smaller);
            }
            if status == 403 && start > 0 {
                // Expired signed CDN URL mid-playback -> fast-fail and evict cache target
                self.healthy.store(false, Ordering::Release);
                self.cache.evict_target(&self.target.id);
                if let Some(ref ck) = self.target.content_key {
                    self.cache.evict_stream_ram(ck);
                }
            }
            return Err(anyhow!("upstream HTTP {status}"));
        }
        if status == 410 {
            self.healthy.store(false, Ordering::Release);
            self.cache.evict_target(&self.target.id);
            if let Some(ref ck) = self.target.content_key {
                self.cache.evict_stream_ram(ck);
            }
            return Err(anyhow!("upstream URL expired (HTTP 410)"));
        }
        // Strictly require 206 Partial Content & matching Content-Range start byte!
        if status != 206 {
            return Err(anyhow!("expected HTTP 206 for Range request, got HTTP {status}"));
        }
        if let Some(cr) = resp
            .headers()
            .get(reqwest::header::CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
        {
            if let Some(cr_start) = parse_content_range_start(cr) {
                if cr_start != start {
                    return Err(anyhow!("Content-Range start mismatch: expected {start}, got {cr_start}"));
                }
            }
        }

        let mut buf = BytesMut::with_capacity(expected);
        let mut stream = resp.bytes_stream();
        loop {
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => return Err(anyhow!("session cancelled")),
                _ = epoch_rx.changed() => {
                    if *epoch_rx.borrow() != epoch {
                        return Err(anyhow!("seek superseded"));
                    }
                }
                item = stream.next() => match item {
                    Some(Ok(chunk)) => {
                        if buf.len().saturating_add(chunk.len()) > expected.saturating_add(4096) {
                            return Err(anyhow!("upstream exceeded requested byte range"));
                        }
                        buf.extend_from_slice(&chunk);
                    }
                    Some(Err(e)) => {
                        return Err(anyhow!("chunk read error: {}", format_reqwest_err(&e)));
                    }
                    None => break,
                }
            }
        }
        Ok(buf.freeze())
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

async fn probe_target(
    client: &reqwest::Client,
    target: &RegisteredTarget,
    cache: &CacheStore,
) -> Result<(u64, String, bool)> {
    let headers = build_reqwest_headers(&target.headers);
    let resp = client
        .get(&target.url)
        .headers(headers)
        .header(reqwest::header::RANGE, "bytes=0-0")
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
        // Drop body without reading more than the 1-byte probe
        drop(resp);
        Ok((total, ct, total > 0))
    } else {
        // Upstream returned 200 OK to Range: bytes=0-0 -> Range unsupported! Drop immediately (no OOM).
        let total = resp.content_length().or(target.known_size).unwrap_or(0);
        drop(resp);
        Ok((total, ct, false))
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

pub fn parse_http_range_header(header: &str, total_size: u64) -> Result<(u64, u64), ()> {
    if total_size == 0 {
        return Err(());
    }
    let trimmed = header.trim();
    let spec = trimmed.strip_prefix("bytes=").ok_or(())?;
    // Reject multi-range requests cleanly with 416
    if spec.contains(',') {
        return Err(());
    }
    let (start_s, end_s) = spec.split_once('-').ok_or(())?;
    if start_s.is_empty() {
        let suffix = end_s.parse::<u64>().map_err(|_| ())?;
        if suffix == 0 {
            return Err(());
        }
        let start = total_size.saturating_sub(suffix);
        return Ok((start, total_size - 1));
    }
    let start = start_s.parse::<u64>().map_err(|_| ())?;
    if start >= total_size {
        return Err(());
    }
    let end = if end_s.is_empty() {
        total_size - 1
    } else {
        end_s.parse::<u64>().map_err(|_| ())?.min(total_size - 1)
    };
    if start > end {
        return Err(());
    }
    Ok((start, end))
}

use crate::model::{CachedStreamBundle, RegisteredTarget, SubtitleItem, TitleMeta};
use crate::net::security::now_unix_secs;
use anyhow::Result;
use dashmap::DashMap;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use serde::Serialize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

pub const STREAM_SWR_GRACE_SECS: u64 = 3600;
pub const DIRECT_LINK_SWR_GRACE_SECS: u64 = 300;
pub const SUBTITLE_TTL_SECS: u64 = 6 * 3600;
pub const SUBTITLE_SWR_GRACE_SECS: u64 = 6 * 3600;
pub const NEGATIVE_STREAM_TTL_SECS: u64 = 120;
pub const NEGATIVE_META_TTL_SECS: u64 = 600;

const MAX_RAM_META: usize = 2048;
const MAX_RAM_MAPPINGS: usize = 4096;
const MAX_RAM_STREAMS: usize = 1024;
const MAX_RAM_SUBS: usize = 512;
const MAX_RAM_NEG: usize = 1024;
const MAX_RAM_TARGETS: usize = 8192;
const MAX_RAM_HLS_MANIFESTS: usize = 256;

#[derive(Clone)]
struct RamEntry<T> {
    value: Arc<T>,
    last_access: Arc<AtomicU32>,
    expires_at: u64,
}

impl<T> RamEntry<T> {
    fn new(value: Arc<T>, expires_at: u64) -> Self {
        Self {
            value,
            last_access: Arc::new(AtomicU32::new(now_unix_secs() as u32)),
            expires_at,
        }
    }

    fn touch(&self) {
        self.last_access
            .store(now_unix_secs() as u32, Ordering::Relaxed);
    }
}

#[derive(Debug, Clone)]
pub enum StreamCacheLookup {
    Fresh(Arc<CachedStreamBundle>),
    Stale(Arc<CachedStreamBundle>),
    Miss,
}

#[derive(Debug, Clone, Serialize)]
pub struct CacheStats {
    pub ram_streams: usize,
    pub ram_meta: usize,
    pub ram_subs: usize,
    pub ram_targets: usize,
    pub ram_hits: u64,
    pub ram_misses: u64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ProviderMapping {
    pub imdb_id: String,
    pub provider: String,
    pub subject_id: String,
    pub title: String,
    pub year: Option<u16>,
    pub updated_at: u64,
}

pub type InflightResult = Result<Arc<CachedStreamBundle>, String>;

/// RAII guard removing a singleflight key even if the leader panics or is cancelled.
pub struct SingleflightGuard {
    map: Arc<DashMap<String, watch::Receiver<Option<InflightResult>>>>,
    key: String,
    tx: Option<watch::Sender<Option<InflightResult>>>,
}

impl SingleflightGuard {
    pub fn finish(mut self, res: InflightResult) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(res));
        }
        self.map.remove(&self.key);
    }
}

impl Drop for SingleflightGuard {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(Err("lookup cancelled".to_string())));
        }
        self.map.remove(&self.key);
    }
}

/// Two-tier single-copy bounded `DashMap` RAM cache + non-blocking SQLite WAL pool
/// (1 writer + 2 read-only connections executed strictly on `spawn_blocking`).
pub struct CacheStore {
    db_path: PathBuf,
    writer: Arc<Mutex<Connection>>,
    readers: Mutex<Vec<Connection>>,
    meta_ram: DashMap<String, RamEntry<TitleMeta>>,
    mapping_ram: DashMap<String, RamEntry<ProviderMapping>>,
    stream_ram: DashMap<String, RamEntry<CachedStreamBundle>>,
    sub_ram: DashMap<String, RamEntry<Vec<SubtitleItem>>>,
    neg_ram: DashMap<String, RamEntry<String>>,
    target_ram: DashMap<String, RamEntry<RegisteredTarget>>,
    hls_manifest_ram: DashMap<String, RamEntry<String>>,
    inflight: Arc<DashMap<String, watch::Receiver<Option<InflightResult>>>>,
    pub upgrade_inflight: dashmap::DashSet<String>,
    pub prewarm_inflight: dashmap::DashSet<String>,
    ram_hits: AtomicU64,
    ram_misses: AtomicU64,
}

impl CacheStore {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)?;
        }
        let writer = Connection::open(path)?;
        configure_writer_pragmas(&writer)?;
        init_schema(&writer)?;

        let mut readers = Vec::with_capacity(2);
        for _ in 0..2 {
            let ro = Connection::open_with_flags(
                path,
                OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )?;
            let _ = ro.execute_batch(
                "PRAGMA busy_timeout = 5000; PRAGMA cache_size = -2000; PRAGMA mmap_size = 0;",
            );
            readers.push(ro);
        }

        Ok(Self {
            db_path: path.to_path_buf(),
            writer: Arc::new(Mutex::new(writer)),
            readers: Mutex::new(readers),
            meta_ram: DashMap::new(),
            mapping_ram: DashMap::new(),
            stream_ram: DashMap::new(),
            sub_ram: DashMap::new(),
            neg_ram: DashMap::new(),
            target_ram: DashMap::new(),
            hls_manifest_ram: DashMap::new(),
            inflight: Arc::new(DashMap::new()),
            upgrade_inflight: dashmap::DashSet::new(),
            prewarm_inflight: dashmap::DashSet::new(),
            ram_hits: AtomicU64::new(0),
            ram_misses: AtomicU64::new(0),
        })
    }

    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    /// Clean Windows-safe shutdown: drops read-only WAL pool BEFORE `wal_checkpoint(TRUNCATE)`.
    pub fn shutdown_checkpoint(&self) {
        if let Ok(mut pool) = self.readers.lock() {
            pool.clear();
        }
        if let Ok(conn) = self.writer.lock() {
            let _ = conn.execute_batch("PRAGMA optimize; PRAGMA wal_checkpoint(TRUNCATE);");
        }
    }

    pub fn stats(&self) -> CacheStats {
        CacheStats {
            ram_streams: self.stream_ram.len(),
            ram_meta: self.meta_ram.len(),
            ram_subs: self.sub_ram.len(),
            ram_targets: self.target_ram.len(),
            ram_hits: self.ram_hits.load(Ordering::Relaxed),
            ram_misses: self.ram_misses.load(Ordering::Relaxed),
        }
    }

    /// If `UPSTREAM_ADDON_URLS` / active providers changed, wipe stream & negative caches while preserving `imdb_meta`.
    pub fn sync_config_fingerprint(&self, fingerprint: &str) {
        let prev = self.get_kv("config_fingerprint");
        if prev.as_deref() == Some(fingerprint) {
            return;
        }
        self.stream_ram.clear();
        self.neg_ram.clear();
        if let Ok(conn) = self.writer.lock() {
            let _ = conn.execute_batch("DELETE FROM stream_cache; DELETE FROM negative_cache;");
        }
        self.put_kv("config_fingerprint", fingerprint, now_unix_secs().saturating_add(365 * 86400));
    }

    /// Acquire or join a singleflight lookup for `key`.
    pub fn acquire_singleflight(
        &self,
        key: &str,
    ) -> Result<SingleflightGuard, watch::Receiver<Option<InflightResult>>> {
        use dashmap::mapref::entry::Entry;
        match self.inflight.entry(key.to_string()) {
            Entry::Occupied(occ) => Err(occ.get().clone()),
            Entry::Vacant(vac) => {
                let (tx, rx) = watch::channel(None);
                vac.insert(rx);
                Ok(SingleflightGuard {
                    map: Arc::clone(&self.inflight),
                    key: key.to_string(),
                    tx: Some(tx),
                })
            }
        }
    }

    // --- Stream Cache (RAM + SQLite WAL + Monotonic 4K CAS) ---

    pub fn lookup_stream_ram(&self, content_key: &str, swr_grace_secs: u64) -> StreamCacheLookup {
        let key = format!("stream:{content_key}");
        let now = now_unix_secs();
        if let Some(entry) = self.stream_ram.get(&key) {
            if entry.expires_at > now {
                entry.touch();
                self.ram_hits.fetch_add(1, Ordering::Relaxed);
                return StreamCacheLookup::Fresh(Arc::clone(&entry.value));
            }
            if entry.expires_at.saturating_add(swr_grace_secs) > now {
                entry.touch();
                self.ram_hits.fetch_add(1, Ordering::Relaxed);
                return StreamCacheLookup::Stale(Arc::clone(&entry.value));
            }
        }
        self.ram_misses.fetch_add(1, Ordering::Relaxed);
        StreamCacheLookup::Miss
    }

    pub async fn lookup_stream_async(
        self: &Arc<Self>,
        content_key: &str,
        swr_grace_secs: u64,
    ) -> StreamCacheLookup {
        match self.lookup_stream_ram(content_key, swr_grace_secs) {
            StreamCacheLookup::Miss => {}
            hit => return hit,
        }
        let db_key = format!("stream:{content_key}");
        let this = Arc::clone(self);
        let res = tokio::task::spawn_blocking(move || this.read_stream_sqlite(&db_key)).await;
        let Ok(Some(bundle)) = res else {
            return StreamCacheLookup::Miss;
        };
        let now = now_unix_secs();
        let exp = bundle.expires_at;
        let arc = Arc::new(bundle);
        if exp.saturating_add(swr_grace_secs) <= now {
            return StreamCacheLookup::Miss;
        }
        self.insert_bounded(&self.stream_ram, MAX_RAM_STREAMS, format!("stream:{content_key}"), Arc::clone(&arc), exp);
        if exp > now {
            StreamCacheLookup::Fresh(arc)
        } else {
            StreamCacheLookup::Stale(arc)
        }
    }

    fn read_stream_sqlite(&self, db_key: &str) -> Option<CachedStreamBundle> {
        let conn = self.pop_reader()?;
        let out = conn
            .query_row(
                "SELECT payload_json FROM stream_cache WHERE cache_key = ?1",
                params![db_key],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .ok()
            .flatten()
            .and_then(|json| serde_json::from_str::<CachedStreamBundle>(&json).ok());
        self.return_reader(conn);
        out
    }

    /// Monotonic CAS write: a stale or lower-tier bundle (e.g. 1080p) can NEVER overwrite
    /// an unexpired higher-tier bundle (e.g. 4K) in RAM or SQLite.
    /// Also rejects bundles from an older `config_epoch`.
    pub fn put_streams_monotonic(&self, bundle: CachedStreamBundle, current_config_epoch: u64) -> bool {
        if bundle.config_epoch < current_config_epoch {
            return false;
        }
        let db_key = format!("stream:{}", bundle.cache_key);
        let now = now_unix_secs();
        let mut accepted = false;
        let arc_new = Arc::new(bundle);

        {
            use dashmap::mapref::entry::Entry;
            match self.stream_ram.entry(db_key.clone()) {
                Entry::Vacant(v) => {
                    accepted = true;
                    v.insert(RamEntry::new(Arc::clone(&arc_new), arc_new.expires_at));
                }
                Entry::Occupied(mut o) => {
                    let existing = &o.get().value;
                    if should_replace(existing, &arc_new, now) {
                        accepted = true;
                        o.insert(RamEntry::new(Arc::clone(&arc_new), arc_new.expires_at));
                    }
                }
            }
        }
        if self.stream_ram.len() > MAX_RAM_STREAMS {
            evict_overflow(&self.stream_ram, MAX_RAM_STREAMS);
        }

        if accepted {
            let writer = Arc::clone(&self.writer);
            let key_c = db_key.clone();
            let b = Arc::clone(&arc_new);
            let now_i64 = now as i64;
            drop(tokio::task::spawn_blocking(move || {
                let Ok(json) = serde_json::to_string(&*b) else {
                    return;
                };
                if let Ok(conn) = writer.lock() {
                    let _ = conn.execute(
                        "INSERT INTO stream_cache(cache_key, payload_json, quality_tier, best_score, is_complete, config_epoch, updated_at_ms, expires_at)
                         VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                         ON CONFLICT(cache_key) DO UPDATE SET
                           payload_json = excluded.payload_json,
                           quality_tier = excluded.quality_tier,
                           best_score = excluded.best_score,
                           is_complete = excluded.is_complete,
                           config_epoch = excluded.config_epoch,
                           updated_at_ms = excluded.updated_at_ms,
                           expires_at = excluded.expires_at
                         WHERE stream_cache.expires_at <= ?9
                            OR excluded.config_epoch > stream_cache.config_epoch
                            OR (excluded.config_epoch = stream_cache.config_epoch
                                AND (excluded.quality_tier > stream_cache.quality_tier
                                     OR (excluded.quality_tier = stream_cache.quality_tier
                                         AND excluded.is_complete >= stream_cache.is_complete
                                         AND excluded.updated_at_ms >= stream_cache.updated_at_ms)))",
                        params![
                            key_c,
                            json,
                            b.quality_tier.as_i64(),
                            b.best_score as i64,
                            if b.is_complete { 1i64 } else { 0i64 },
                            b.config_epoch as i64,
                            b.updated_at_ms as i64,
                            b.expires_at as i64,
                            now_i64,
                        ],
                    );
                }
            }));
        }
        accepted
    }

    pub fn evict_stream_ram(&self, content_key: &str) {
        self.stream_ram.remove(&format!("stream:{content_key}"));
    }

    pub fn get_stream_snapshot(&self, content_key: &str) -> Option<Arc<CachedStreamBundle>> {
        self.stream_ram
            .get(&format!("stream:{content_key}"))
            .map(|e| Arc::clone(&e.value))
    }

    // --- Negative Cache ---

    pub fn is_negatively_cached(&self, key: &str) -> bool {
        let now = now_unix_secs();
        let nkey = format!("neg:{key}");
        if let Some(e) = self.neg_ram.get(&nkey) {
            if e.expires_at > now {
                return true;
            }
        }
        false
    }

    pub fn put_negative(&self, key: &str, reason: &str, ttl_secs: u64) {
        let exp = now_unix_secs().saturating_add(ttl_secs);
        let nkey = format!("neg:{key}");
        self.insert_bounded(
            &self.neg_ram,
            MAX_RAM_NEG,
            nkey.clone(),
            Arc::new(reason.to_string()),
            exp,
        );
        let writer = Arc::clone(&self.writer);
        let reason_s = reason.to_string();
        drop(tokio::task::spawn_blocking(move || {
            if let Ok(conn) = writer.lock() {
                let _ = conn.execute(
                    "INSERT OR REPLACE INTO negative_cache(cache_key, reason, expires_at) VALUES(?1, ?2, ?3)",
                    params![nkey, reason_s, exp as i64],
                );
            }
        }));
    }

    // --- IMDB Metadata ---

    pub fn get_imdb_meta(&self, imdb_id: &str, max_age_secs: u64) -> Option<TitleMeta> {
        let now = now_unix_secs();
        if let Some(e) = self.meta_ram.get(imdb_id) {
            if e.value.updated_at.saturating_add(max_age_secs) > now {
                e.touch();
                return Some((*e.value).clone());
            }
        }
        let conn = self.pop_reader()?;
        let row = conn
            .query_row(
                "SELECT payload_json, updated_at FROM imdb_meta WHERE imdb_id = ?1",
                params![imdb_id],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
            )
            .optional()
            .ok()
            .flatten();
        self.return_reader(conn);
        let (json, updated_at) = row?;
        if (updated_at as u64).saturating_add(max_age_secs) <= now {
            return None;
        }
        let meta = serde_json::from_str::<TitleMeta>(&json).ok()?;
        let exp = meta.updated_at.saturating_add(max_age_secs);
        self.insert_bounded(
            &self.meta_ram,
            MAX_RAM_META,
            imdb_id.to_string(),
            Arc::new(meta.clone()),
            exp,
        );
        Some(meta)
    }

    pub fn put_imdb_meta(&self, meta: &TitleMeta) {
        let exp = meta.updated_at.saturating_add(30 * 86400);
        self.insert_bounded(
            &self.meta_ram,
            MAX_RAM_META,
            meta.imdb_id.clone(),
            Arc::new(meta.clone()),
            exp,
        );
        if let Ok(json) = serde_json::to_string(meta) {
            if let Ok(conn) = self.writer.lock() {
                let _ = conn.execute(
                    "INSERT OR REPLACE INTO imdb_meta(imdb_id, payload_json, updated_at) VALUES(?1, ?2, ?3)",
                    params![meta.imdb_id, json, meta.updated_at as i64],
                );
            }
        }
    }

    // --- Provider Mappings ---

    pub fn get_provider_mapping(&self, imdb_id: &str, provider: &str, max_age_secs: u64) -> Option<ProviderMapping> {
        let key = format!("{imdb_id}:{provider}");
        let now = now_unix_secs();
        if let Some(e) = self.mapping_ram.get(&key) {
            if e.value.updated_at.saturating_add(max_age_secs) > now {
                e.touch();
                return Some((*e.value).clone());
            }
        }
        let conn = self.pop_reader()?;
        let row = conn
            .query_row(
                "SELECT payload_json, updated_at FROM provider_mappings WHERE mapping_key = ?1",
                params![key],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
            )
            .optional()
            .ok()
            .flatten();
        self.return_reader(conn);
        let (json, updated_at) = row?;
        if (updated_at as u64).saturating_add(max_age_secs) <= now {
            return None;
        }
        let m = serde_json::from_str::<ProviderMapping>(&json).ok()?;
        self.insert_bounded(
            &self.mapping_ram,
            MAX_RAM_MAPPINGS,
            key,
            Arc::new(m.clone()),
            m.updated_at.saturating_add(max_age_secs),
        );
        Some(m)
    }

    pub fn put_provider_mapping(&self, m: &ProviderMapping) {
        let key = format!("{}:{}", m.imdb_id, m.provider);
        self.insert_bounded(
            &self.mapping_ram,
            MAX_RAM_MAPPINGS,
            key.clone(),
            Arc::new(m.clone()),
            m.updated_at.saturating_add(7 * 86400),
        );
        if let Ok(json) = serde_json::to_string(m) {
            if let Ok(conn) = self.writer.lock() {
                let _ = conn.execute(
                    "INSERT OR REPLACE INTO provider_mappings(mapping_key, payload_json, updated_at) VALUES(?1, ?2, ?3)",
                    params![key, json, m.updated_at as i64],
                );
            }
        }
    }

    // --- Subtitles Cache ---

    pub fn get_subtitles(&self, content_key: &str, swr_grace_secs: u64) -> Option<(Vec<SubtitleItem>, bool)> {
        let key = format!("sub:{content_key}");
        let now = now_unix_secs();
        if let Some(e) = self.sub_ram.get(&key) {
            if e.expires_at > now {
                e.touch();
                return Some(((*e.value).clone(), false));
            }
            if e.expires_at.saturating_add(swr_grace_secs) > now {
                e.touch();
                return Some(((*e.value).clone(), true));
            }
        }
        let conn = self.pop_reader()?;
        let row = conn
            .query_row(
                "SELECT payload_json, expires_at FROM subtitle_cache WHERE cache_key = ?1",
                params![key],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
            )
            .optional()
            .ok()
            .flatten();
        self.return_reader(conn);
        let (json, exp_i64) = row?;
        let exp = exp_i64 as u64;
        if exp.saturating_add(swr_grace_secs) <= now {
            return None;
        }
        let items = serde_json::from_str::<Vec<SubtitleItem>>(&json).ok()?;
        self.insert_bounded(&self.sub_ram, MAX_RAM_SUBS, key, Arc::new(items.clone()), exp);
        Some((items, exp <= now))
    }

    pub fn put_subtitles(&self, content_key: &str, items: Vec<SubtitleItem>, ttl_secs: u64) {
        let key = format!("sub:{content_key}");
        let exp = now_unix_secs().saturating_add(ttl_secs);
        self.insert_bounded(&self.sub_ram, MAX_RAM_SUBS, key.clone(), Arc::new(items.clone()), exp);
        if let Ok(json) = serde_json::to_string(&items) {
            let writer = Arc::clone(&self.writer);
            drop(tokio::task::spawn_blocking(move || {
                if let Ok(conn) = writer.lock() {
                    let _ = conn.execute(
                        "INSERT OR REPLACE INTO subtitle_cache(cache_key, payload_json, expires_at) VALUES(?1, ?2, ?3)",
                        params![key, json, exp as i64],
                    );
                }
            }));
        }
    }

    // --- Registered Proxy Targets ---

    pub fn register_target(&self, target: RegisteredTarget, ephemeral_ram_only: bool) {
        let id = target.id.clone();
        let exp = target.expires_at;
        self.insert_bounded(
            &self.target_ram,
            MAX_RAM_TARGETS,
            id.clone(),
            Arc::new(target.clone()),
            exp,
        );
        if !ephemeral_ram_only {
            if let Ok(json) = serde_json::to_string(&target) {
                let writer = Arc::clone(&self.writer);
                drop(tokio::task::spawn_blocking(move || {
                    if let Ok(conn) = writer.lock() {
                        let _ = conn.execute(
                            "INSERT OR REPLACE INTO registered_targets(id, payload_json, expires_at) VALUES(?1, ?2, ?3)",
                            params![id, json, exp as i64],
                        );
                    }
                }));
            }
        }
    }

    /// Insert targets into bounded RAM immediately and persist all of them in a single
    /// background `spawn_blocking` SQLite transaction (never blocks Tokio async threads).
    pub fn register_targets_batch(&self, targets: Vec<RegisteredTarget>) {
        if targets.is_empty() {
            return;
        }
        let mut to_persist = Vec::with_capacity(targets.len());
        for t in targets {
            let id = t.id.clone();
            let exp = t.expires_at;
            self.insert_bounded(
                &self.target_ram,
                MAX_RAM_TARGETS,
                id.clone(),
                Arc::new(t.clone()),
                exp,
            );
            to_persist.push((id, t, exp));
        }
        let writer = Arc::clone(&self.writer);
        drop(tokio::task::spawn_blocking(move || {
            let Ok(mut conn) = writer.lock() else {
                return;
            };
            let Ok(tx) = conn.transaction() else {
                return;
            };
            {
                let Ok(mut stmt) = tx.prepare_cached(
                    "INSERT OR REPLACE INTO registered_targets(id, payload_json, expires_at) VALUES(?1, ?2, ?3)",
                ) else {
                    return;
                };
                for (id, t, exp) in to_persist {
                    if let Ok(json) = serde_json::to_string(&t) {
                        let _ = stmt.execute(params![id, json, exp as i64]);
                    }
                }
            }
            let _ = tx.commit();
        }));
    }

    pub fn get_target(&self, id: &str) -> Option<RegisteredTarget> {
        let now = now_unix_secs();
        if let Some(e) = self.target_ram.get(id) {
            if e.expires_at > now {
                e.touch();
                return Some((*e.value).clone());
            }
        }
        let conn = self.pop_reader()?;
        let row = conn
            .query_row(
                "SELECT payload_json, expires_at FROM registered_targets WHERE id = ?1",
                params![id],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
            )
            .optional()
            .ok()
            .flatten();
        self.return_reader(conn);
        let (json, exp_i64) = row?;
        let exp = exp_i64 as u64;
        if exp <= now {
            return None;
        }
        let t = serde_json::from_str::<RegisteredTarget>(&json).ok()?;
        self.insert_bounded(&self.target_ram, MAX_RAM_TARGETS, id.to_string(), Arc::new(t.clone()), exp);
        Some(t)
    }

    pub fn evict_target(&self, id: &str) {
        self.target_ram.remove(id);
        if let Ok(conn) = self.writer.lock() {
            let _ = conn.execute("DELETE FROM registered_targets WHERE id = ?1", params![id]);
        }
    }

    // --- HLS Manifest RAM Cache (30s) ---

    pub fn get_hls_manifest(&self, key: &str) -> Option<String> {
        let now = now_unix_secs();
        self.hls_manifest_ram.get(key).and_then(|e| {
            if e.expires_at > now {
                e.touch();
                Some((*e.value).clone())
            } else {
                None
            }
        })
    }

    pub fn put_hls_manifest(&self, key: &str, body: String, ttl_secs: u64) {
        self.insert_bounded(
            &self.hls_manifest_ram,
            MAX_RAM_HLS_MANIFESTS,
            key.to_string(),
            Arc::new(body),
            now_unix_secs().saturating_add(ttl_secs),
        );
    }

    // --- KV Store ---

    pub fn get_kv(&self, key: &str) -> Option<String> {
        let now = now_unix_secs() as i64;
        let conn = self.pop_reader()?;
        let val = conn
            .query_row(
                "SELECT value FROM kv_store WHERE key = ?1 AND expires_at > ?2",
                params![key, now],
                |r| r.get::<_, String>(0),
            )
            .optional()
            .ok()
            .flatten();
        self.return_reader(conn);
        val
    }

    pub fn put_kv(&self, key: &str, value: &str, expires_at: u64) {
        if let Ok(conn) = self.writer.lock() {
            let _ = conn.execute(
                "INSERT OR REPLACE INTO kv_store(key, value, expires_at) VALUES(?1, ?2, ?3)",
                params![key, value, expires_at as i64],
            );
        }
    }

    pub fn sweep_expired(&self) {
        let now = now_unix_secs();
        self.stream_ram
            .retain(|_, v| v.expires_at.saturating_add(STREAM_SWR_GRACE_SECS) > now);
        self.sub_ram
            .retain(|_, v| v.expires_at.saturating_add(SUBTITLE_SWR_GRACE_SECS) > now);
        self.neg_ram.retain(|_, v| v.expires_at > now);
        self.target_ram.retain(|_, v| v.expires_at > now);
        self.hls_manifest_ram.retain(|_, v| v.expires_at > now);
        if let Ok(conn) = self.writer.lock() {
            let now_i = now as i64;
            let _ = conn.execute(
                "DELETE FROM stream_cache WHERE expires_at < ?1",
                params![now_i.saturating_sub(STREAM_SWR_GRACE_SECS as i64)],
            );
            let _ = conn.execute(
                "DELETE FROM subtitle_cache WHERE expires_at < ?1",
                params![now_i.saturating_sub(SUBTITLE_SWR_GRACE_SECS as i64)],
            );
            let _ = conn.execute("DELETE FROM negative_cache WHERE expires_at < ?1", params![now_i]);
            let _ = conn.execute("DELETE FROM registered_targets WHERE expires_at < ?1", params![now_i]);
            let _ = conn.execute("DELETE FROM kv_store WHERE expires_at < ?1", params![now_i]);
        }
    }

    fn insert_bounded<T>(
        &self,
        map: &DashMap<String, RamEntry<T>>,
        cap: usize,
        key: String,
        value: Arc<T>,
        expires_at: u64,
    ) {
        if map.len() >= cap {
            evict_overflow(map, cap.saturating_sub(1));
        }
        map.insert(key, RamEntry::new(value, expires_at));
    }

    fn pop_reader(&self) -> Option<Connection> {
        if let Ok(mut pool) = self.readers.lock() {
            if let Some(c) = pool.pop() {
                return Some(c);
            }
        }
        Connection::open_with_flags(
            &self.db_path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .ok()
    }

    fn return_reader(&self, conn: Connection) {
        if let Ok(mut pool) = self.readers.lock() {
            if pool.len() < 4 {
                pool.push(conn);
            }
        }
    }
}

fn should_replace(existing: &CachedStreamBundle, incoming: &CachedStreamBundle, now: u64) -> bool {
    if existing.expires_at <= now {
        return true;
    }
    if incoming.config_epoch > existing.config_epoch {
        return true;
    }
    if incoming.config_epoch < existing.config_epoch {
        return false;
    }
    if incoming.quality_tier > existing.quality_tier {
        return true;
    }
    incoming.quality_tier == existing.quality_tier
        && incoming.is_complete >= existing.is_complete
        && incoming.updated_at_ms >= existing.updated_at_ms
}

fn evict_overflow<T>(map: &DashMap<String, RamEntry<T>>, target_len: usize) {
    let now = now_unix_secs();
    map.retain(|_, v| v.expires_at > now);
    if map.len() <= target_len {
        return;
    }
    let mut keys: Vec<(String, u32)> = map
        .iter()
        .map(|kv| (kv.key().clone(), kv.value().last_access.load(Ordering::Relaxed)))
        .collect();
    keys.sort_by_key(|(_, ts)| *ts);
    let drop_count = map.len().saturating_sub(target_len);
    for (k, _) in keys.into_iter().take(drop_count) {
        map.remove(&k);
    }
}

fn configure_writer_pragmas(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = NORMAL;
         PRAGMA temp_store = MEMORY;
         PRAGMA cache_size = -4000;
         PRAGMA mmap_size = 0;
         PRAGMA wal_autocheckpoint = 1000;
         PRAGMA busy_timeout = 5000;",
    )?;
    Ok(())
}

fn init_schema(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS imdb_meta (
           imdb_id TEXT PRIMARY KEY,
           payload_json TEXT NOT NULL,
           updated_at INTEGER NOT NULL
         );
         CREATE TABLE IF NOT EXISTS provider_mappings (
           mapping_key TEXT PRIMARY KEY,
           payload_json TEXT NOT NULL,
           updated_at INTEGER NOT NULL
         );
         CREATE TABLE IF NOT EXISTS stream_cache (
           cache_key TEXT PRIMARY KEY,
           payload_json TEXT NOT NULL,
           quality_tier INTEGER NOT NULL,
           best_score INTEGER NOT NULL,
           is_complete INTEGER NOT NULL,
           config_epoch INTEGER NOT NULL,
           updated_at_ms INTEGER NOT NULL,
           expires_at INTEGER NOT NULL
         );
         CREATE INDEX IF NOT EXISTS idx_stream_cache_exp ON stream_cache(expires_at);
         CREATE TABLE IF NOT EXISTS subtitle_cache (
           cache_key TEXT PRIMARY KEY,
           payload_json TEXT NOT NULL,
           expires_at INTEGER NOT NULL
         );
         CREATE TABLE IF NOT EXISTS negative_cache (
           cache_key TEXT PRIMARY KEY,
           reason TEXT NOT NULL,
           expires_at INTEGER NOT NULL
         );
         CREATE TABLE IF NOT EXISTS registered_targets (
           id TEXT PRIMARY KEY,
           payload_json TEXT NOT NULL,
           expires_at INTEGER NOT NULL
         );
         CREATE TABLE IF NOT EXISTS kv_store (
           key TEXT PRIMARY KEY,
           value TEXT NOT NULL,
           expires_at INTEGER NOT NULL
         );",
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::BundleQualityTier;

    fn mk_bundle(tier: BundleQualityTier, complete: bool, epoch: u64, ts: u64) -> CachedStreamBundle {
        CachedStreamBundle {
            cache_key: "movie:tt15239678".to_string(),
            streams: Vec::new(),
            subtitles: Vec::new(),
            quality_tier: tier,
            best_score: tier.as_i64() as i32 * 1000,
            is_complete: complete,
            config_epoch: epoch,
            updated_at_ms: ts,
            expires_at: now_unix_secs() + 3600,
        }
    }

    #[tokio::test]
    async fn monotonic_cas_prevents_1080p_overwriting_4k() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("test.db");
        let cache = CacheStore::open(&db).unwrap();

        let uhd = mk_bundle(BundleQualityTier::Uhd2160Premium, true, 1, 100);
        assert!(cache.put_streams_monotonic(uhd, 1));

        let fhd = mk_bundle(BundleQualityTier::Fhd1080, true, 1, 999);
        assert!(!cache.put_streams_monotonic(fhd, 1));

        let cur = cache.get_stream_snapshot("movie:tt15239678").unwrap();
        assert_eq!(cur.quality_tier, BundleQualityTier::Uhd2160Premium);

        // Stale epoch rejected
        let old_epoch = mk_bundle(BundleQualityTier::Uhd2160Premium, true, 1, 1000);
        assert!(!cache.put_streams_monotonic(old_epoch, 2));

        // Let background spawn_blocking write settle before checkpointing WAL.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        cache.shutdown_checkpoint();
        assert!(!db.with_extension("db-wal").exists() || std::fs::metadata(db.with_extension("db-wal")).map(|m| m.len()).unwrap_or(0) == 0);
    }
}

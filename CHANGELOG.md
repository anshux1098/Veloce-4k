# Changelog

All notable changes to **veloce-4k** are documented here.

## [0.1.2] - 2027-01-01

### Performance & Polish
- **Zero-copy pre-serialized `Bytes` `/stream` cache:** Warm cache hits bypass re-ranking, card formatting, and JSON serialization completely (dropping warm `/stream` p50 from ~2.9 ms to ~0.2 ms with zero per-request allocations).
- **Parallel Cinemeta + `UPSTREAM_ADDON_URLS` cold start:** IMDb-ID upstream addons (Torrentio, Comet, MediaFusion, StremThru) launch at `t = 0` in parallel with Cinemeta instead of waiting behind Cinemeta's HTTP roundtrip.
- **Zero-allocation audio tokenizer (`classify_audio`) & incremental fan-out evaluation:** Eliminated per-token heap `String` allocations and redundant full-list re-ranking on every provider tick.
- **Torrent release deduplication:** Collapses duplicate torrents of the exact same release (`(release_stem, resolution, size_bucket)`), keeping the highest-seeder copy for cleaner top-5 variety.
- **Faster cold-start default:** Lowered default `fourk_wait_ms` from `4000 ms` to `2500 ms` (with background 4K upgrades still active).

## [0.1.1] - 2027-01-01

### Fixed & Improved
- Default `4KHDHub` mirror updated to `https://4khdhub.lol` (`.dad` and `.fans` now 302-redirect there); auto-promoted live origins are persisted in SQLite `kv_store` and page timeout aligned to `3500 ms`.
- CSRF mutation guard moved into route middleware so malformed JSON without CSRF returns `403 Forbidden` before body extraction.
- Batched non-HLS target registration off Tokio worker threads via `CacheStore::register_targets_batch` (single background `spawn_blocking` SQLite transaction).
- Only arm fast 500 ms `Has4kGrace` abort when direct HTTP or Debrid-cached 4K arrives — P2P-only 4K hits no longer abort built-in HTTP providers (`4KHDHub`, `VidRock`).
- Capped `/stream` responses to the top 50 ranked, deduplicated streams for faster UI rendering and smaller RAM footprint.
- Hot-reloaded `TMDB_API_KEY` passed via `QueryContext` (no restart required after `/configure` update).
- Merged cached stream-bundle subtitles into `/subtitles` responses alongside OpenSubtitles v3.

## [0.1.0] - 2027-01-01

### Added
- Fresh standalone Rust 2021 crate with `default = ["server"]` (embeddable core library with `--no-default-features` for `nuvio-rs`).
- Unified `ContentId` / `StreamCandidate` / `MediaSource::{Http, Torrent}` / `BundleQualityTier` data model.
- Typed `config.toml` + `.env` / shell env precedence with atomic Windows-safe persistence.
- Fail-closed auth model: open mode strictly on loopback (`127.0.0.1` / `::1`); mandatory 32+ char `SECRET_KEY` when bound to `0.0.0.0` or exposed publicly.
- Security layer: constant-time secret/CSRF checks, domain-separated HMAC-SHA256 proxy tokens, `AntiRebindResolver` SSRF guard, and URL/debrid-key log redaction.
- Two-tier cache: bounded single-copy `DashMap` RAM tier + non-blocking SQLite WAL pool (`spawn_blocking`), SWR, singleflight coalescing, negative caching, monotonic 4K CAS upgrades, and clean Windows WAL shutdown checkpoint.
- Quality-aware fan-out state machine (`4KHDHub` + `VidRock` + `UPSTREAM_ADDON_URLS` + `OpenSubtitles v3`) with background 4K upgrade task (never aborts pending 4K providers on fast 1080p hits).
- Strict desktop 4K ranking (no 5 GB penalty; rewards Remux, DV/HDR10+, HEVC/AV1, TrueHD Atmos/DTS-HD MA, MKV), cross-provider dedup, rare-title fallback, and fixed cross-episode `bingeGroup`.
- Bounded-RAM parallel HTTP Range ring-buffer proxy (`/play`), HLS playlist rewriter (`/hls`), and subtitle passthrough (`/sub`) with global RAM cap, MKV head/tail seek pinning, range step-down, and zero-OOM non-Range streaming fallback.
- Embedded dark-mode `/configure` web UI with masked upstream URL preservation, connectivity tester, live hot-reload (`ArcSwap`), and 1-click Stremio install.
- Windows launcher (`run-local.ps1` with auto-detection of VS LLVM ARM64 `clang.exe`), benchmark script (`bench.ps1`), and 25 unit/integration/proxy edge-case tests.

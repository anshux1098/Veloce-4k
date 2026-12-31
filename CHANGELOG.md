# Changelog

All notable changes to **veloce-4k** are documented here.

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

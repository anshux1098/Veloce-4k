<div align="center">

# veloce-4k

**Fast, desktop-first 4K Stremio & Nuvio addon written in Rust.**

[![Rust](https://img.shields.io/badge/Rust-2021-orange?style=for-the-badge&logo=rust&logoColor=white)](https://www.rust-lang.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green?style=for-the-badge)](LICENSE)
[![Release](https://img.shields.io/github/v/release/anshux1098/Veloce-4k?style=for-the-badge&color=blue)](https://github.com/anshux1098/Veloce-4k/releases)

**Zero-account 4K resolution · Pluggable `UPSTREAM_ADDON_URLS` (HTTP + P2P `infoHash`) · ~10.8 MB idle RAM · Built-in `/configure` UI**

[Quick Start](#quick-start) · [Adding Torrentio & Other Addons](#adding-torrentio--other-addons) · [Benchmarks](#benchmarks) · [Configuration](#configuration) · [Architecture](#architecture) · [Security](#security)

</div>

---

## Why `veloce-4k`?

Most self-hosted addons compromise 4K quality for Smart TV compatibility (penalizing files over 5 GB, downgrading `HEVC`/`MKV`/`TrueHD Atmos`, or aborting 4K scrapers the instant a 1080p stream answers). **`veloce-4k`** is built from the ground up for **Stremio Desktop** and **Nuvio**:

- **Strict Desktop 4K Ranking (No 5 GB Penalty):** Ranks **`2160p REMUX / DV / HDR10+`** → **`2160p BluRay / WEB-DL`** → **`1440p`** → **`1080p REMUX / BluRay`** → **`1080p WEB-DL / HLS`**. Drops SD/480p, CAM/TS, and low-bitrate fake encodes — and shows clearly labeled fallback streams *only* if zero real 1080p+/4K streams exist.
- **Quality-Aware Fan-Out:** Waits up to `4000 ms` for 4K providers (a fast 1080p stream **never** aborts pending 4K lookups) and runs a deduplicated background 4K upgrade task so repeat opens serve straight from RAM cache.
- **Zero-Account + Bring Your Own Addons:** Built-in **`4KHDHub`**, **`VidRock`**, and **`OpenSubtitles v3`** — plus pluggable **`UPSTREAM_ADDON_URLS`** for Torrentio, Comet, MediaFusion, StremThru, or any Stremio-protocol addon (**both** direct HTTP `url` and P2P `infoHash` streams supported).
- **Bounded-RAM Parallel Range Proxy:** Desktop-tuned `128 MB` global ring-buffer cap (configurable `32–512 MB`), pinned MKV head/tail seek prefetch (`< 1 ms` seeks), automatic `403`/`413` chunk step-down, and zero-OOM streaming fallback for non-Range upstreams.
- **Easy `/configure` Web Page:** Paste upstream addons, test connectivity, toggle settings live without restarting, and copy your install URL — zero config-file editing required.
- **Embeddable Core Library:** The HTTP server is gated behind `default = ["server"]`, so Rust apps like `nuvio-rs` can embed `VeloceEngine` directly with `default-features = false`.

---

## Quick Start

### Option A — Prebuilt Binary (Releases)
1. Download the binary for your OS from the **[Releases page](https://github.com/anshux1098/Veloce-4k/releases)** (`windows-x86_64`, `linux-x86_64`, `macos-arm64`).
2. Run it — on first launch it automatically creates `./data/` and `./config.toml` bound safely to `127.0.0.1:7000` (no firewall popup) and opens **`http://127.0.0.1:7000/configure`**.

### Option B — Build & Run from Source (Windows PowerShell)
```powershell
git clone https://github.com/anshux1098/Veloce-4k.git
cd Veloce-4k
.\run-local.ps1
```
*(On Windows ARM64, `run-local.ps1` automatically detects Visual Studio's LLVM `clang.exe` for `ring`/`rustls`.)*

### Option C — Build from Source (macOS / Linux)
```bash
git clone https://github.com/anshux1098/Veloce-4k.git
cd Veloce-4k
cargo build --release --bin veloce-4k
./target/release/veloce-4k
```

### Installing into Stremio Desktop or Nuvio
- Copy **`http://127.0.0.1:7000/manifest.json`** from `/configure` and paste it into your app's **Addons** box.
- > **Tip (`nuvio-rs` / local `http://`):** Some apps automatically rewrite `stremio://` links to `https://`. For local `127.0.0.1` installs, always paste the explicit **`http://127.0.0.1:7000/manifest.json`** URL.

### Home Wi-Fi / LAN Mode
```powershell
.\run-local.ps1 -Lan
```
Switching to `0.0.0.0` automatically enforces **32+ character `SECRET_KEY` path authentication** (`http://<LAN-IP>:7000/<SECRET_KEY>/manifest.json`).

---

## Adding Torrentio & Other Addons

1. Open **`http://127.0.0.1:7000/configure`**.
2. Paste any Stremio-protocol addon URL (e.g., Torrentio, Comet, MediaFusion, StremThru — `/manifest.json` or base URL).
3. Click **Test** to verify connectivity, then **Add** → **Save Settings**.
4. Leave **Allow P2P Torrent Links (`infoHash`)** **ON** for Stremio Desktop / Nuvio (passes P2P links straight through without proxying), or toggle it **OFF** if your player only supports HTTP URLs.

> Debrid API keys embedded in upstream URLs are **masked** in `/configure`, **hashed** in `/health`, and **redacted** from logs and error messages.

---

## Benchmarks

Measured against the **v0.1.0 release build** (`opt-level = 3`, thin LTO, stripped, `panic = "abort"`) on Windows ARM64 (`aarch64-pc-windows-msvc`):

| Metric | Measured Result |
| :--- | :--- |
| Release binary size (`veloce-4k.exe`) | **8.13 MB** |
| Idle RAM (`WorkingSet64`) | **10.76 MB** |
| RAM after 60 local requests | **11.21 MB** |
| `GET /health` latency (`curl.exe`) | **1.34 ms** |
| `GET /manifest.json` latency (`curl.exe`) | **1.64 ms** |
| Active 4K MKV proxy RAM | Strictly bounded by `ring_buffer_mb` + ~45 MB (drops to 0 on stop) |
| Test suite (`cargo test --all-targets`) | **25 / 25 passing** (0 warnings) |

Re-run local checks anytime:
```powershell
cargo test --all-targets
.\bench.ps1
```

---

## Configuration

Settings live in `config.toml` (auto-created on first launch and updated live by `/configure`). Environment variables and `.env` take precedence — see [`.env.example`](.env.example) and [`config.example.toml`](config.example.toml).

| Setting | Default | Description |
| :--- | :--- | :--- |
| `bind_addr` / `port` | `127.0.0.1:7000` | Open on loopback; non-loopback **requires** 32+ char `SECRET_KEY` |
| `allow_torrent_streams` | `true` | Pass P2P `infoHash` streams through to Stremio Desktop / Nuvio |
| `direct_link_mode` | `false` | `false` = local Range ring-buffer proxy; `true` = direct CDN URLs only |
| `ring_buffer_mb` | `128` | Global RAM cap across all proxy sessions (`64` low-RAM laptop, `192–256` large 4K Remux) |
| `fourk_wait_ms` | `4000` | Wait window for 4K providers before interim 1080p return + bg 4K upgrade |
| `strict_quality_only` | `true` | Drop `< 1080p`, CAM/TS, and low-bitrate fake 1080p/4K encodes |
| `english_first` | `true` | Keep English, Original & Dual-Audio; drop pure dubbed non-English tracks |
| `enable_4khdhub` | `true` | Built-in zero-account 4K/1080p MKV source |
| `enable_vidrock` | `true` | Built-in zero-account fast 1080p HLS fallback |
| `enable_opensubtitles` | `true` | Zero-account OpenSubtitles v3 English-first subtitles |
| `tmdb_api_key` | *(optional)* | Optional free TMDB v3 key for VidRock TMDB lookup & `original_language` |
| `remote_config_url` | *(optional)* | Optional HTTPS JSON mirror list refreshed every 12 hours |

---

## Architecture

```mermaid
flowchart LR
    Client["Stremio Desktop / Nuvio"] --> Router["Axum Router + Auth / Host / CSRF"]
    Router --> Cache["DashMap RAM + Non-Blocking SQLite WAL"]
    Cache -->|"~1 ms Warm Hit"| Client
    Cache -->|"Miss / SWR"| Engine["VeloceEngine (Singleflight)"]
    Engine --> FanOut["Quality-Aware Fan-Out (4K Wait + Bg Upgrade)"]
    FanOut --> P1["4KHDHub (4K/1080p MKV)"]
    FanOut --> P2["VidRock (1080p HLS)"]
    FanOut --> P3["UPSTREAM_ADDON_URLS (HTTP + infoHash)"]
    FanOut --> P4["OpenSubtitles v3"]
    FanOut --> Rank["Desktop 4K Ranker + Dedup + Fallback"]
    Rank -->|"Monotonic CAS"| Cache
    Rank -->|"infoHash / Direct"| Client
    Rank -->|"HTTP (Default)"| Proxy["Bounded-RAM Range Proxy (/play, /hls, /sub)"]
    Proxy --> Client
```

## Security

See **[SECURITY.md](SECURITY.md)** for the full threat model (fail-closed `SECRET_KEY` on non-loopback binds, DNS-rebinding & CSRF guards on `/configure`, scoped CORS, `AntiRebindResolver` SSRF protection, HMAC-signed proxy tokens, and automatic secret redaction).

## Contributing & License

Contributions welcome — see **[CONTRIBUTING.md](CONTRIBUTING.md)**. Released under the **[MIT License](LICENSE)**.

> **Disclaimer:** `veloce-4k` is a self-hosted indexing and streaming proxy tool for educational and personal use. You are responsible for how you configure and use it in your jurisdiction.

# veloce-4k

**Fast, desktop-first 4K Stremio & Nuvio addon written in Rust.**

- **Desktop 4K Priority:** Ranks `2160p REMUX / DV / HDR10+` → `2160p BluRay / WEB-DL` → `1440p` → `1080p REMUX / BluRay` → `1080p WEB-DL / HLS` with **no 5 GB penalty**. Drops SD/480p, CAM/TS, and low-bitrate fake 1080p (shows labeled fallback only when zero qualifying streams exist).
- **Quality-Aware Fan-Out:** Waits up to `4000 ms` for 4K providers (a fast 1080p hit **never** aborts pending 4K lookups) and runs a deduplicated background 4K upgrade task if needed.
- **Zero-Account + Pluggable Upstreams:** Built-in `4KHDHub` + `VidRock` + `OpenSubtitles v3`, plus `UPSTREAM_ADDON_URLS` for any Stremio-protocol addon (Torrentio, Comet, MediaFusion, StremThru) — supporting **both** HTTP `url` and P2P `infoHash` streams (`ALLOW_TORRENT_STREAMS=true` by default).
- **Bounded-RAM Parallel Range Proxy:** Desktop-tuned `128 MB` global ring-buffer cap (configurable `32–512 MB`), MKV head/tail seek pinning (`< 1 ms` seeks), adaptive chunk step-down, and zero-OOM fallback for non-Range upstreams.
- **Built-in `/configure` UI:** Paste upstream addons, test connectivity, toggle settings live (no restart needed), and click **Install in Stremio**.
- **Embeddable for `nuvio-rs`:** HTTP server is gated behind `default = ["server"]` — future Rust integrations can embed `VeloceEngine` directly with `default-features = false`.

## Quick Start (Windows)

```powershell
.\run-local.ps1
```

On first launch, `veloce-4k`:
1. Creates `./data/` and `./config.toml` bound safely to `127.0.0.1:7000` (no Windows Firewall prompt).
2. Opens `http://127.0.0.1:7000/configure` in your browser.
3. Click **Install in Stremio** (or paste `http://127.0.0.1:7000/manifest.json` into Stremio Desktop / `nuvio-rs`).

To expose on home Wi-Fi / LAN (automatically enforces `SECRET_KEY` path authentication):

```powershell
.\run-local.ps1 -Lan
```

## Configuration

Settings live in `config.toml` (managed by `/configure`). Environment variables and `.env` take precedence over `config.toml` — see [`.env.example`](.env.example) and [`config.example.toml`](config.example.toml).

| Setting | Default | Notes |
| :--- | :--- | :--- |
| `bind_addr` / `port` | `127.0.0.1:7000` | Open on loopback; non-loopback **requires** 32+ char `SECRET_KEY` |
| `allow_torrent_streams` | `true` | Pass P2P `infoHash` streams straight to Stremio Desktop / `nuvio-rs` |
| `direct_link_mode` | `false` | `false` = local Range buffer proxy; `true` = direct CDN URLs only |
| `ring_buffer_mb` | `128` | Global RAM cap across all active proxy streams (`64` for low-RAM laptops) |
| `fourk_wait_ms` | `4000` | Wait window for 4K providers before interim 1080p return + bg 4K upgrade |
| `strict_quality_only` | `true` | Drop `< 1080p`, CAM/TS, and low-bitrate fake 1080p/4K encodes |
| `english_first` | `true` | Keep English, Original & Dual-Audio; drop pure dubbed non-English tracks |

## RAM Usage

- **Idle:** ~20–35 MB
- **Browsing / Caching / Torrentio (`infoHash`):** ~35–60 MB
- **Active 4K MKV Proxy Playback:** Bounded by `ring_buffer_mb` + ~45 MB (~160–175 MB peak at `128 MB` default; drops immediately when playback stops)

## Testing & Benchmarks

```powershell
cargo test --all-targets
.\bench.ps1
```

## License

[MIT](LICENSE)

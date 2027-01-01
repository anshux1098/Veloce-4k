# Contributing to `veloce-4k`

Contributions, bug reports, and performance PRs are welcome!

## Development Setup

```powershell
git clone https://github.com/anshux1098/Veloce-4k.git
cd Veloce-4k
cargo test --all-targets
cargo check --no-default-features
```

On Windows ARM64, `ring`/`rustls` requires `clang.exe` (included with Visual Studio Build Tools C++ LLVM components — `run-local.ps1` auto-detects it).

## Code Style & Checks

- Keep core logic inside `src/` decoupled from `axum`/`tower-http` (`#[cfg(feature = "server")]`) so `default-features = false` always compiles cleanly.
- Never log raw `UPSTREAM_ADDON_URLS` (they can contain embedded Debrid API keys). Always use `net::security::format_reqwest_err` and `sanitize_url_for_log`.
- Run tests before submitting a PR:
  ```sh
  cargo test --all-targets
  cargo check --no-default-features
  ```

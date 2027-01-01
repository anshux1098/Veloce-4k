use anyhow::Result;
use std::io::{self, IsTerminal};
use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tracing::{error, info};
use tracing_subscriber::EnvFilter;
use veloce_4k::cache::CacheStore;
use veloce_4k::config::persist::write_config_atomic;
use veloce_4k::config::{AuthMode, FileConfig, RuntimeConfig};
use veloce_4k::engine::VeloceEngine;
use veloce_4k::net::security::TokenSigner;
use veloce_4k::proxy::ProxyManager;
use veloce_4k::server::{build_router, AppState};

fn pause_if_interactive_windows() {
    #[cfg(windows)]
    {
        if io::stdin().is_terminal() && io::stdout().is_terminal() {
            println!("\nPress Enter to exit...");
            let mut buf = String::new();
            let _ = io::stdin().read_line(&mut buf);
        }
    }
}

fn ensure_default_config_if_missing(config_path: &Path) -> bool {
    if config_path.exists() {
        return false;
    }
    let _ = std::fs::create_dir_all("data");
    let cfg = FileConfig::default();
    if let Err(e) = write_config_atomic(config_path, &cfg) {
        error!("Could not create default {}: {e}", config_path.display());
        return false;
    }
    true
}

fn open_browser(url: &str) {
    #[cfg(windows)]
    {
        let _ = std::process::Command::new("cmd")
            .args(["/C", "start", "", url])
            .spawn();
    }
    #[cfg(target_os = "macos")]
    {
        let _ = std::process::Command::new("open").arg(url).spawn();
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        let _ = std::process::Command::new("xdg-open").arg(url).spawn();
    }
}

fn main() -> Result<()> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .init();

    let worker_threads = std::thread::available_parallelism()
        .map(|n| n.get().clamp(2, 4))
        .unwrap_or(2);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads)
        .max_blocking_threads(8)
        .enable_all()
        .build()?;

    rt.block_on(async_main())
}

async fn async_main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let force_open = args.iter().any(|a| a == "--open");
    let no_open = args.iter().any(|a| a == "--no-open");

    let cfg_path = std::env::var("VELOCE_CONFIG")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| std::path::PathBuf::from("config.toml"));
    let first_run = ensure_default_config_if_missing(&cfg_path);

    let config = match RuntimeConfig::load() {
        Ok(c) => c,
        Err(e) => {
            error!("Configuration error: {e}");
            pause_if_interactive_windows();
            std::process::exit(1);
        }
    };

    let cache = match CacheStore::open(&config.sqlite_path) {
        Ok(c) => Arc::new(c),
        Err(e) => {
            error!(
                "Failed to open SQLite cache at {}: {e}",
                config.sqlite_path.display()
            );
            pause_if_interactive_windows();
            std::process::exit(1);
        }
    };

    let signer = TokenSigner::new(
        config.file.server.secret_key.as_deref(),
        config.file.server.stream_signing_secret.as_deref(),
    );
    let auth_mode = config.auth_mode;
    let secret_for_print = config.file.server.secret_key.clone();
    let port = config.file.server.port;
    let bind_addr = config.file.server.bind_addr.clone();

    let engine = Arc::new(VeloceEngine::new(config, Arc::clone(&cache), signer.clone()));
    let proxy = ProxyManager::new(
        Arc::clone(&engine.config),
        Arc::clone(&cache),
        signer,
        engine.api_client.clone(),
    );

    // Periodic expired cache & idle session sweep
    let sweep_cache = Arc::clone(&cache);
    let sweep_proxy = proxy.clone();
    let sweep_task = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(60));
        loop {
            ticker.tick().await;
            sweep_proxy.reap_idle_sessions(false);
            sweep_cache.sweep_expired();
        }
    });

    let state = Arc::new(AppState::new(
        Arc::clone(&engine),
        Arc::clone(&cache),
        proxy.clone(),
    ));
    let app = build_router(Arc::clone(&state));

    let bind_ip: IpAddr = bind_addr.parse()?;
    let addr = SocketAddr::new(bind_ip, port);
    let listener = match TcpListener::bind(addr).await {
        Ok(l) => l,
        Err(e) => {
            if e.kind() == io::ErrorKind::AddrInUse {
                error!("Port {port} is already in use — veloce-4k may already be running.");
            } else {
                error!("Failed to bind to {addr}: {e}");
            }
            pause_if_interactive_windows();
            std::process::exit(1);
        }
    };

    let (base_url, configure_url, manifest_url) = match auth_mode {
        AuthMode::LocalOpen => {
            let b = format!("http://127.0.0.1:{port}");
            (b.clone(), format!("{b}/configure"), format!("{b}/manifest.json"))
        }
        AuthMode::SecretPath => {
            let sk = secret_for_print.unwrap_or_default();
            let b = format!("http://127.0.0.1:{port}/{sk}");
            (b.clone(), format!("{b}/configure"), format!("{b}/manifest.json"))
        }
    };

    let v6_listener = if bind_ip == IpAddr::V4(std::net::Ipv4Addr::LOCALHOST) {
        let v6_addr = SocketAddr::new(IpAddr::V6(std::net::Ipv6Addr::LOCALHOST), port);
        TcpListener::bind(v6_addr).await.ok()
    } else {
        None
    };

    if v6_listener.is_some() {
        info!("veloce-4k listening on http://{addr} and http://[::1]:{port} (auth_mode={auth_mode:?}, ring_buffer_mb={})", engine.active_config().file.proxy.ring_buffer_mb);
    } else {
        info!("veloce-4k listening on http://{addr} (auth_mode={auth_mode:?}, ring_buffer_mb={})", engine.active_config().file.proxy.ring_buffer_mb);
    }
    println!();
    println!("============================================================");
    println!(" veloce-4k is running!");
    println!(" Configure Page : {configure_url}");
    println!(" Stremio Link   : {manifest_url}");
    println!(" Health Check   : {base_url}/health");
    println!("============================================================");
    println!(" Keep this window open while watching (Ctrl+C to stop).");
    println!();

    if (first_run || force_open) && !no_open && io::stdout().is_terminal() {
        open_browser(&configure_url);
    }

    if let Some(l6) = v6_listener {
        let app6 = app.clone();
        let s4 = axum::serve(listener, app).with_graceful_shutdown(shutdown_signal());
        let s6 = axum::serve(l6, app6).with_graceful_shutdown(shutdown_signal());
        let _ = tokio::join!(s4, s6);
    } else {
        axum::serve(listener, app)
            .with_graceful_shutdown(shutdown_signal())
            .await?;
    }

    // Clean Windows-safe shutdown order: cancel proxy -> abort sweeper -> checkpoint WAL.
    sweep_task.abort();
    proxy.shutdown_all();
    tokio::time::sleep(Duration::from_millis(50)).await;
    cache.shutdown_checkpoint();
    info!("veloce-4k shutdown complete");
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    info!("Shutdown signal received");
}

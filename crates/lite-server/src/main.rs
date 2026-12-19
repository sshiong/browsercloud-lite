//! `browsercloud-lite`: single-binary pure-Rust L0 Lite Agent Browser Cloud server.

use anyhow::{Context, Result};
use lite_server::{build_router, LiteConfig, LiteRuntime, LiteStore};
use std::io::{Read, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tracing_subscriber::filter::{LevelFilter, Targets};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

fn run_healthcheck(port: u16) -> Result<()> {
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(3))
        .with_context(|| format!("healthcheck connect failed on {addr}"))?;
    stream.set_read_timeout(Some(Duration::from_secs(3)))?;
    stream.set_write_timeout(Some(Duration::from_secs(3)))?;
    write!(
        stream,
        "GET /healthz HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n"
    )?;
    stream.flush()?;
    let mut body = String::new();
    stream.read_to_string(&mut body)?;
    let first_line = body.lines().next().unwrap_or_default();
    anyhow::ensure!(
        first_line.starts_with("HTTP/1.1 200") || first_line.starts_with("HTTP/1.0 200"),
        "unexpected healthcheck status: {first_line}"
    );
    anyhow::ensure!(
        body.contains("\"status\":\"UP\""),
        "healthcheck payload did not report UP"
    );
    Ok(())
}

fn main() -> Result<()> {
    // Large hosts can have many more cores than active browser sessions.
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    if std::env::var_os("TOKIO_WORKER_THREADS").is_none() {
        builder.worker_threads(
            std::thread::available_parallelism()
                .map_or(2, usize::from)
                .min(4),
        );
    }
    builder.enable_all().build()?.block_on(serve())
}

async fn serve() -> Result<()> {
    if let Some(path) = std::env::var_os("LITE_FLEET_CONFIG") {
        return lite_server::fleet::serve(path.into(), shutdown_signal()).await;
    }
    if std::env::args().nth(1).as_deref() == Some("--healthcheck") {
        let port = std::env::var("LITE_BIND_ADDR")
            .ok()
            .and_then(|raw| raw.parse::<SocketAddr>().ok().map(|s| s.port()))
            .or_else(|| {
                std::env::var("LITE_PORT")
                    .ok()
                    .and_then(|v| v.parse::<u16>().ok())
            })
            .unwrap_or(8130);
        return run_healthcheck(port);
    }

    let filter = std::env::var("RUST_LOG")
        .ok()
        .and_then(|s| s.parse::<Targets>().ok())
        .unwrap_or_else(|| Targets::new().with_default(LevelFilter::INFO));
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer())
        .with(filter)
        .init();

    let bind_addr: SocketAddr = std::env::var("LITE_BIND_ADDR")
        .unwrap_or_else(|_| {
            format!(
                "127.0.0.1:{}",
                std::env::var("LITE_PORT").unwrap_or_else(|_| "8130".into())
            )
        })
        .parse()
        .context("LITE_BIND_ADDR must be a valid host:port")?;
    let data_dir =
        PathBuf::from(std::env::var("LITE_DATA_DIR").unwrap_or_else(|_| "/data".to_owned()));
    let chromium_path = PathBuf::from(
        std::env::var("CHROMIUM_PATH").unwrap_or_else(|_| "/usr/bin/chromium".to_owned()),
    );
    let max_sessions: u32 = std::env::var("LITE_MAX_SESSIONS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(4)
        .clamp(1, 64);
    let warm_pool_size: usize = std::env::var("LITE_WARM_POOL_SIZE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
        .min(4);
    let default_idle_timeout_seconds: u64 = std::env::var("LITE_IDLE_TIMEOUT_SECONDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(900)
        .clamp(30, 86_400);
    let allow_private_network = std::env::var("LITE_ALLOW_PRIVATE_NETWORK")
        .map(|v| v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    let allowed_hosts = split_allowlist(
        std::env::var("LITE_ALLOWED_HOSTS")
            .unwrap_or_else(|_| "127.0.0.1:* localhost:*".to_owned()),
    );
    let allowed_origins = split_allowlist(
        std::env::var("LITE_ALLOWED_ORIGINS")
            .unwrap_or_else(|_| "http://127.0.0.1:* http://localhost:*".to_owned()),
    );

    let store = Arc::new(LiteStore::open(&data_dir.join("lite.sqlite3"))?);
    let explicit_token = std::env::var("LITE_BOOTSTRAP_TOKEN").ok();
    if store.list_tokens()?.is_empty() {
        let token=explicit_token.as_deref().map(str::trim).filter(|s|s.len()>=32)
            .context("Set LITE_BOOTSTRAP_TOKEN to a high-entropy secret of at least 32 bytes for initial provisioning")?;
        store.ensure_bootstrap_token(Some(token), max_sessions)?;
    }

    let config = LiteConfig {
        data_dir,
        chromium_path,
        max_sessions,
        warm_pool_size,
        default_idle_timeout_seconds,
        allow_private_network,
        allowed_hosts,
        allowed_origins,
    };
    let runtime = Arc::new(LiteRuntime::new(config, store)?);
    let bg_runtime = runtime.clone();
    let maintenance = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(10));
        loop {
            ticker.tick().await;
            bg_runtime.maintenance_tick().await;
        }
    });

    let app = lite_server::viewer::mount(build_router(runtime.clone()));
    let listener = tokio::net::TcpListener::bind(bind_addr)
        .await
        .with_context(|| format!("failed to bind {bind_addr}"))?;
    tracing::info!(
        %bind_addr,
        max_sessions,
        "BrowserCloud Lite listening at http://{bind_addr} — UI at http://{bind_addr}/viewer (or /), MCP at /mcp, REST at /api/v1/lite/*, health at /healthz"
    );

    axum::serve(listener, app)
        .tcp_nodelay(true)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    maintenance.abort();
    runtime.shutdown().await;
    Ok(())
}

fn split_allowlist(raw: String) -> Vec<String> {
    raw.split(|c: char| c.is_whitespace() || c == ',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

// The bootstrap secret is never exported to a file.

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

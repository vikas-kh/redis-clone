//! `redis-clone` binary: parse flags, start the server, stop on Ctrl+C / SIGTERM.
//!
//! ```text
//! cargo run --release -- --port 6380 --appendonly yes
//! redis-cli -p 6380
//! ```

use clap::Parser;
use tracing::info;
use tracing_subscriber::EnvFilter;

use redis_clone::Config;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let config = Config::parse();

    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(&config.loglevel));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .init();

    info!(
        "redis-clone {} starting (pid {}, appendonly: {}, save: \"{}\")",
        env!("CARGO_PKG_VERSION"),
        std::process::id(),
        if config.appendonly { "yes" } else { "no" },
        config.save
    );

    let server = redis_clone::start(config).await?;
    info!("ready to accept connections on {}", server.addr());

    let db = server.db();
    tokio::spawn(async move {
        shutdown_signal().await;
        info!("received shutdown signal");
        db.trigger_shutdown();
    });

    server.wait().await
}

/// Resolves on Ctrl+C, or SIGTERM on Unix (what `kill` and Docker send).
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("install SIGTERM handler");
        tokio::select! {
            _ = ctrl_c => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    ctrl_c.await;
}

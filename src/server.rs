//! The server: accept connections, run background jobs, shut down cleanly.
//!
//! ```text
//! start()
//!   ├── load data from disk (AOF or snapshot)
//!   ├── start the AOF writer thread
//!   ├── bind the TCP listener
//!   └── spawn serve():
//!         ├── cron task, every 100 ms: expire keys; every 1 s: auto-save checks
//!         └── accept loop: one task per client (limited by --maxclients)
//!
//! shutdown (Ctrl+C, SIGTERM or the SHUTDOWN command):
//!   stop accepting → tell clients to finish → save snapshot → fsync AOF
//! ```

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio::task::{JoinHandle, JoinSet};
use tracing::{debug, info, warn};

use crate::config::Config;
use crate::db::{Db, Stats};
use crate::{client, persistence, replication};

/// A running server.
pub struct ServerHandle {
    addr: SocketAddr,
    db: Db,
    task: JoinHandle<anyhow::Result<()>>,
}

impl ServerHandle {
    /// The address the server is listening on (useful with `--port 0`).
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn db(&self) -> Db {
        self.db.clone()
    }

    /// Ask the server to shut down gracefully.
    pub fn shutdown(&self) {
        self.db.trigger_shutdown();
    }

    /// Wait until the server has fully stopped.
    pub async fn wait(self) -> anyhow::Result<()> {
        self.task.await?
    }
}

/// Load data, bind the port and start serving in the background.
pub async fn start(config: Config) -> anyhow::Result<ServerHandle> {
    let db = Db::new(config.clone());
    persistence::load_on_startup(&db)?;
    persistence::start_aof(&db)?;

    let listener = TcpListener::bind((config.bind.as_str(), config.port)).await?;
    let addr = listener.local_addr()?;

    if let Some(master) = &config.replicaof {
        replication::replicaof(&db, Some((master.host.clone(), master.port)));
    }

    let task = tokio::spawn(serve(listener, db.clone()));
    Ok(ServerHandle { addr, db, task })
}

async fn serve(listener: TcpListener, db: Db) -> anyhow::Result<()> {
    let mut shutdown = db.shutdown_receiver();
    let limit = Arc::new(Semaphore::new(db.config.maxclients));
    let cron = tokio::spawn(cron(db.clone()));
    let mut clients = JoinSet::new();

    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (mut socket, addr) = match accepted {
                    Ok(pair) => pair,
                    Err(e) => {
                        // e.g. "too many open files": back off briefly instead of spinning.
                        warn!("accept failed: {e}");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                };
                Stats::incr(&db.stats.total_connections);
                let Ok(permit) = limit.clone().try_acquire_owned() else {
                    Stats::incr(&db.stats.rejected_connections);
                    tokio::spawn(async move {
                        let _ = socket.write_all(b"-ERR max number of clients reached\r\n").await;
                    });
                    continue;
                };
                let _ = socket.set_nodelay(true);
                let db = db.clone();
                let client_shutdown = db.shutdown_receiver();
                clients.spawn(async move {
                    debug!("client connected: {addr}");
                    if let Err(e) = client::handle(db, socket, addr, client_shutdown).await {
                        debug!("client {addr} error: {e}");
                    }
                    debug!("client disconnected: {addr}");
                    drop(permit);
                });
            }
            _ = crate::db::shutdown_requested(&mut shutdown) => break,
        }
        // Reap finished client tasks so the set doesn't grow forever.
        while clients.try_join_next().is_some() {}
    }

    info!("shutting down: no longer accepting connections");
    drop(listener);
    let drain = async { while clients.join_next().await.is_some() {} };
    if tokio::time::timeout(Duration::from_secs(5), drain)
        .await
        .is_err()
    {
        warn!("some clients did not finish in time; closing them");
    }
    clients.shutdown().await;
    cron.abort();
    replication::stop(&db);
    persistence::on_shutdown(&db).await;
    info!("bye");
    Ok(())
}

/// Periodic background work (Redis calls this `serverCron`).
async fn cron(db: Db) {
    let mut tick = tokio::time::interval(Duration::from_millis(100));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut ticks: u64 = 0;
    loop {
        tick.tick().await;
        ticks += 1;

        // Active expiry: delete keys whose TTL passed, in small batches so we
        // never hold the lock for long.
        let started = std::time::Instant::now();
        loop {
            let removed = db.lock().purge_expired(200);
            if removed < 200 || started.elapsed() > Duration::from_millis(5) {
                break;
            }
            tokio::task::yield_now().await;
        }

        if ticks.is_multiple_of(10) {
            persistence::background_checks(&db);
        }
    }
}

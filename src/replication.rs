//! Master → replica replication (between redis-clone servers).
//!
//! ```text
//!  replica                                   master
//!  ───────                                   ──────
//!  connect, send SYNC  ───────────────────▶  under the lock: take a snapshot AND
//!                                            subscribe to the command stream
//!                      ◀── +FULLRESYNC ────
//!  FLUSHALL locally
//!  apply each command  ◀── snapshot as commands (SET, RPUSH, ZADD, ...)
//!  apply each command  ◀── every later write command, live
//! ```
//!
//! Because the snapshot and the subscription happen in the same critical
//! section, no write is lost or applied twice. If the replica falls too far
//! behind (the stream buffer overflows) or the link drops, the replica simply
//! reconnects and does a fresh full sync.
//!
//! This is a simplified protocol: it works between redis-clone instances,
//! not with real Redis (which transfers an RDB file).

use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use tokio::net::TcpStream;
use tokio::sync::{broadcast, watch};
use tracing::{info, warn};

use crate::cmd;
use crate::connection::Connection;
use crate::db::{Db, Role, Stats};
use crate::frame::{encode_command, Frame};
use crate::persistence::rewrite;

// ─────────────────────────────── master side ─────────────────────────────

/// Serve a replica that sent SYNC. Takes over the connection until it closes.
pub async fn serve_replica(
    conn: &mut Connection,
    db: &Db,
    shutdown: &mut watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let (snapshot, mut stream) = {
        let state = db.lock();
        (state.snapshot(), state.subscribe_replication())
    };
    Stats::incr(&db.stats.connected_replicas);
    let _guard = DecrementOnDrop(db.clone());
    info!("replica connected: sending {} keys", snapshot.len());

    conn.queue_raw(b"+FULLRESYNC redis-clone 0\r\n");
    rewrite::encode_snapshot::<std::io::Error>(&snapshot, |chunk| {
        conn.queue_raw(chunk);
        Ok(())
    })?;
    conn.flush().await?;
    drop(snapshot);

    loop {
        tokio::select! {
            msg = stream.recv() => match msg {
                Ok(bytes) => {
                    conn.queue_raw(&bytes);
                    // Send whatever else is already waiting in one write.
                    while let Ok(more) = stream.try_recv() {
                        conn.queue_raw(&more);
                    }
                    conn.flush().await?;
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    warn!("replica fell behind by {n} commands; disconnecting so it can resync");
                    return Ok(());
                }
                Err(broadcast::error::RecvError::Closed) => return Ok(()),
            },
            // Replicas may send REPLCONF ACK etc.; we only watch for disconnects.
            frame = conn.read_frame() => {
                if frame?.is_none() {
                    info!("replica disconnected");
                    return Ok(());
                }
            }
            _ = shutdown.changed() => return Ok(()),
        }
    }
}

struct DecrementOnDrop(Db);

impl Drop for DecrementOnDrop {
    fn drop(&mut self) {
        Stats::decr(&self.0.stats.connected_replicas);
    }
}

// ─────────────────────────────── replica side ────────────────────────────

/// REPLICAOF host port  /  REPLICAOF NO ONE (`target = None`).
pub fn replicaof(db: &Db, target: Option<(String, u16)>) {
    let mut repl = db.replication.lock().unwrap_or_else(|p| p.into_inner());
    if let Some(task) = repl.task.take() {
        task.abort();
    }
    db.master_link_up.store(false, Ordering::SeqCst);
    match target {
        None => {
            repl.role = Role::Master;
            db.is_replica.store(false, Ordering::SeqCst);
            info!("now a master");
        }
        Some((host, port)) => {
            repl.role = Role::Replica {
                host: host.clone(),
                port,
            };
            db.is_replica.store(true, Ordering::SeqCst);
            let db = db.clone();
            repl.task = Some(tokio::spawn(
                async move { run_replica(db, host, port).await },
            ));
        }
    }
}

/// Stop replicating (at shutdown).
pub fn stop(db: &Db) {
    let mut repl = db.replication.lock().unwrap_or_else(|p| p.into_inner());
    if let Some(task) = repl.task.take() {
        task.abort();
    }
}

/// Keep a link to the master alive, reconnecting after failures.
async fn run_replica(db: Db, host: String, port: u16) {
    loop {
        info!("connecting to master {host}:{port}");
        match sync_with_master(&db, &host, port).await {
            Ok(()) => warn!("master closed the replication link"),
            Err(e) => warn!("replication link error: {e}"),
        }
        db.master_link_up.store(false, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn sync_with_master(db: &Db, host: &str, port: u16) -> anyhow::Result<()> {
    let socket = TcpStream::connect((host, port)).await?;
    socket.set_nodelay(true)?;
    let mut conn = Connection::new(socket);

    if let Some(password) = &db.config.masterauth {
        let mut auth = Vec::new();
        encode_command(
            &[Bytes::from_static(b"AUTH"), Bytes::from(password.clone())],
            &mut auth,
        );
        conn.queue_raw(&auth);
        conn.flush().await?;
        match conn.read_frame().await? {
            Some(Frame::Simple(_)) => {}
            other => anyhow::bail!("master rejected AUTH: {other:?}"),
        }
    }

    let mut sync = Vec::new();
    encode_command(&[Bytes::from_static(b"SYNC")], &mut sync);
    conn.queue_raw(&sync);
    conn.flush().await?;

    match conn.read_frame().await? {
        Some(Frame::Simple(s)) if s.starts_with("FULLRESYNC") => {}
        other => anyhow::bail!("unexpected reply to SYNC: {other:?}"),
    }

    // Start from an empty dataset; the master sends everything.
    apply(db, vec![Bytes::from_static(b"FLUSHALL")]);
    db.master_link_up.store(true, Ordering::SeqCst);
    info!("replication link up with {host}:{port}");

    while let Some(frame) = conn.read_frame().await? {
        let Frame::Array(parts) = frame else { continue };
        let argv: Vec<Bytes> = parts
            .into_iter()
            .filter_map(|p| match p {
                Frame::Bulk(b) => Some(b),
                _ => None,
            })
            .collect();
        if !argv.is_empty() {
            apply(db, argv);
        }
    }
    Ok(())
}

/// Apply one command from the master (bypasses the read-only check).
fn apply(db: &Db, argv: Vec<Bytes>) {
    match cmd::validate(&argv) {
        Ok(spec) if spec.handler.is_some() => {
            if let Frame::Error(e) = cmd::execute(db, spec, &argv) {
                warn!("replicated command failed: {e}");
            }
        }
        Ok(_) => {} // connection-level commands are never replicated
        Err(e) => warn!("bad command from master: {}", e.0),
    }
}

/// ROLE command reply.
pub fn role(db: &Db) -> Frame {
    let repl = db.replication.lock().unwrap_or_else(|p| p.into_inner());
    match &repl.role {
        Role::Master => Frame::Array(vec![
            Frame::text("master"),
            Frame::Integer(0),
            Frame::Array(vec![]),
        ]),
        Role::Replica { host, port } => Frame::Array(vec![
            Frame::text("slave"),
            Frame::bulk(Bytes::from(host.clone())),
            Frame::Integer(*port as i64),
            Frame::text(if db.master_link_up.load(Ordering::SeqCst) {
                "connected"
            } else {
                "connecting"
            }),
            Frame::Integer(0),
        ]),
    }
}

//! Persistence: keeping data safe on disk.
//!
//! Two independent mechanisms, like Redis:
//!
//! * **Snapshots** (`dump.rcdb`): the whole dataset in a compact binary file.
//!   Written by SAVE/BGSAVE, automatically by the `--save` rules, and at
//!   shutdown. Small and fast to load, but you lose writes since the last one.
//! * **Append-only file** (`appendonly.aof`, `--appendonly yes`): every write
//!   command, appended as it happens. Loses at most ~1 second of writes
//!   (with `--appendfsync everysec`). Compacted by BGREWRITEAOF.
//!
//! On startup the AOF is preferred (it is more complete), else the snapshot.

pub mod aof;
pub mod rewrite;
pub mod snapshot;

use std::fs::OpenOptions;
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio::sync::oneshot;
use tracing::{error, info, warn};

use crate::db::{Db, Snapshot, SHUTDOWN_NOSAVE, SHUTDOWN_SAVE};
use crate::util::now_ms;
use aof::AofMsg;

/// Load data from disk into memory before accepting clients.
pub fn load_on_startup(db: &Db) -> anyhow::Result<()> {
    let config = &db.config;
    std::fs::create_dir_all(&config.dir)?;
    let aof_path = config.aof_path();
    let snapshot_path = config.snapshot_path();

    if config.appendonly && aof_path.exists() {
        let started = std::time::Instant::now();
        let n = aof::load(&aof_path, db)?;
        info!(
            "loaded {n} commands from {} in {:?}",
            aof_path.display(),
            started.elapsed()
        );
    } else if snapshot_path.exists() {
        let started = std::time::Instant::now();
        let entries = snapshot::load(&snapshot_path)?;
        let n = entries.len();
        let mut state = db.lock();
        for (key, value, expires_at) in entries {
            state.load_entry(key, value, expires_at);
        }
        info!(
            "loaded {n} keys from {} in {:?}",
            snapshot_path.display(),
            started.elapsed()
        );
    }
    Ok(())
}

/// If the AOF is enabled, start the writer thread and connect it to the db.
/// When the AOF doesn't exist yet (first start, or AOF just switched on), it
/// is created from the current data so it is complete from the beginning.
pub fn start_aof(db: &Db) -> anyhow::Result<()> {
    if !db.config.appendonly {
        return Ok(());
    }
    let path = db.config.aof_path();
    if !path.exists() {
        let snapshot = db.lock().snapshot();
        write_commands_file(&path, &snapshot)?;
    }
    let tx = aof::spawn_writer(path, db.config.appendfsync, db.aof_sizes.clone())?;
    db.lock().attach_aof(tx);
    Ok(())
}

/// Write a snapshot as RESP commands (a compact AOF).
fn write_commands_file(path: &Path, snapshot: &Snapshot) -> std::io::Result<()> {
    let file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(path)?;
    let mut out = BufWriter::with_capacity(256 * 1024, file);
    rewrite::encode_snapshot(snapshot, |chunk| out.write_all(chunk))?;
    let file = out.into_inner().map_err(|e| e.into_error())?;
    file.sync_all()
}

/// Save a snapshot file in the background. Errors if one is already running.
pub async fn save_snapshot(db: &Db) -> Result<(), String> {
    if db.bgsave_in_progress.swap(true, Ordering::SeqCst) {
        return Err("ERR Background save already in progress".into());
    }
    // Copy the data under the lock (fast), write it without the lock (slow).
    let (snapshot, changes) = {
        let state = db.lock();
        (state.snapshot(), state.changes_since_save)
    };
    let path = db.config.snapshot_path();
    let started = std::time::Instant::now();
    let result = tokio::task::spawn_blocking(move || snapshot::save(&path, &snapshot))
        .await
        .map_err(|e| e.to_string())
        .and_then(|r| r.map_err(|e| e.to_string()));

    match &result {
        Ok(()) => {
            let mut state = db.lock();
            state.changes_since_save = state.changes_since_save.saturating_sub(changes);
            state.last_save_unix = now_ms() / 1000;
            info!("snapshot saved in {:?}", started.elapsed());
        }
        Err(e) => error!("snapshot failed: {e}"),
    }
    db.last_bgsave_ok.store(result.is_ok(), Ordering::SeqCst);
    db.bgsave_in_progress.store(false, Ordering::SeqCst);
    result.map_err(|e| format!("ERR {e}"))
}

/// Compact the AOF (see `aof.rs` for how commands during the rewrite are kept).
pub async fn rewrite_aof(db: &Db) -> Result<(), String> {
    if !db.lock().aof_enabled() {
        return Err("ERR AOF is not enabled (start with --appendonly yes)".into());
    }
    if db.aof_rewrite_in_progress.swap(true, Ordering::SeqCst) {
        return Err("ERR Background append only file rewriting already in progress".into());
    }
    let snapshot = {
        let state = db.lock();
        state.send_aof(AofMsg::RewriteStart);
        state.snapshot()
    };
    let temp = db
        .config
        .dir
        .join(format!("temp-rewriteaof-{}.aof", std::process::id()));
    let temp_for_task = temp.clone();
    let written =
        tokio::task::spawn_blocking(move || write_commands_file(&temp_for_task, &snapshot))
            .await
            .map_err(|e| e.to_string())
            .and_then(|r| r.map_err(|e| e.to_string()));

    let result = match written {
        Ok(()) => {
            let (done_tx, done_rx) = oneshot::channel();
            db.lock().send_aof(AofMsg::RewriteFinish {
                temp,
                done: done_tx,
            });
            match done_rx.await {
                Ok(Ok(())) => Ok(()),
                Ok(Err(e)) => Err(e.to_string()),
                Err(_) => Err("AOF writer stopped".to_string()),
            }
        }
        Err(e) => {
            db.lock().send_aof(AofMsg::RewriteAbort);
            let _ = std::fs::remove_file(&temp);
            Err(e)
        }
    };
    if let Err(e) = &result {
        error!("AOF rewrite failed: {e}");
    }
    db.aof_rewrite_in_progress.store(false, Ordering::SeqCst);
    result.map_err(|e| format!("ERR {e}"))
}

/// Called every second: start automatic snapshots / AOF rewrites when due.
pub fn background_checks(db: &Db) {
    // Snapshot rules: "save if at least C changes in S seconds".
    let due =
        {
            let state = db.lock();
            let elapsed = (now_ms() / 1000).saturating_sub(state.last_save_unix);
            db.config.save.0.iter().any(|&(secs, changes)| {
                state.changes_since_save >= changes.max(1) && elapsed >= secs
            })
        };
    if due && !db.bgsave_in_progress.load(Ordering::SeqCst) {
        let db = db.clone();
        tokio::spawn(async move {
            let _ = save_snapshot(&db).await;
        });
    }

    // AOF auto-rewrite: when the file doubled (by default) since the last rewrite.
    let pct = db.config.auto_aof_rewrite_percentage;
    if pct > 0 && db.config.appendonly && !db.aof_rewrite_in_progress.load(Ordering::SeqCst) {
        let current = db.aof_sizes.current.load(Ordering::Relaxed);
        let base = db.aof_sizes.base.load(Ordering::Relaxed).max(1);
        if current >= db.config.auto_aof_rewrite_min_size && current >= base + base * pct / 100 {
            info!("starting automatic AOF rewrite ({current} bytes, base {base})");
            let db = db.clone();
            tokio::spawn(async move {
                let _ = rewrite_aof(&db).await;
            });
        }
    }
}

/// Final persistence work before the process exits.
pub async fn on_shutdown(db: &Db) {
    let mode = db.shutdown_mode.load(Ordering::SeqCst);
    let save = mode == SHUTDOWN_SAVE || (mode != SHUTDOWN_NOSAVE && !db.config.save.is_empty());
    if save {
        // Wait for a running background save to finish, then save the latest data.
        for _ in 0..600 {
            if !db.bgsave_in_progress.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        info!("saving final snapshot before exit");
        if let Err(e) = save_snapshot(db).await {
            warn!("final snapshot failed: {e}");
        }
    }
    let (tx, rx) = oneshot::channel();
    if db.lock().send_aof(AofMsg::Sync(tx)) {
        let _ = tokio::time::timeout(Duration::from_secs(5), rx).await;
    }
}

//! Append-only file (AOF).
//!
//! Every write command is appended to a file in RESP format — exactly the
//! bytes a client would send. On startup we replay the file to rebuild memory.
//!
//! Writing happens on a dedicated OS thread, so client tasks never wait for
//! the disk. Commands arrive through a channel *in the order they executed*
//! (they are sent while the database lock is held).
//!
//! **Rewrite (compaction):** after `INCR counter` a million times the file
//! holds a million commands, but one `SET counter 1000000` would do. A rewrite
//! writes a fresh file from a snapshot of memory. Commands that run while the
//! new file is being written are kept in a buffer and appended to it before
//! it atomically replaces the old file:
//!
//! ```text
//!  lock: snapshot + send RewriteStart ──▶ writer starts buffering new commands
//!  background: write snapshot to temp file
//!  send RewriteFinish ──▶ writer appends buffer to temp, fsyncs, renames over old file
//! ```

use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::sync::oneshot;
use tracing::{error, info, warn};

use crate::cmd;
use crate::config::FsyncPolicy;
use crate::db::{AofSizes, Db};
use crate::frame::{self, Frame, ParseError};

/// Messages for the writer thread.
pub enum AofMsg {
    /// Append these (already encoded) bytes.
    Append(Bytes),
    /// A rewrite started: also keep new commands in memory from now on.
    RewriteStart,
    /// The rewrite's temp file is ready: finish it and swap it in.
    RewriteFinish {
        temp: PathBuf,
        done: oneshot::Sender<io::Result<()>>,
    },
    /// The rewrite failed: stop buffering.
    RewriteAbort,
    /// Flush and fsync now, then reply (used at shutdown).
    Sync(oneshot::Sender<()>),
}

struct Writer {
    path: PathBuf,
    file: BufWriter<File>,
    policy: FsyncPolicy,
    rewrite_buffer: Option<Vec<u8>>,
    unsynced: bool,
    last_sync: Instant,
    sizes: Arc<AofSizes>,
}

/// Start the writer thread and return the channel to talk to it.
pub fn spawn_writer(
    path: PathBuf,
    policy: FsyncPolicy,
    sizes: Arc<AofSizes>,
) -> io::Result<Sender<AofMsg>> {
    let file = OpenOptions::new().create(true).append(true).open(&path)?;
    let size = file.metadata()?.len();
    sizes.current.store(size, Ordering::Relaxed);
    sizes.base.store(size, Ordering::Relaxed);

    let (tx, rx) = std::sync::mpsc::channel();
    let mut writer = Writer {
        path,
        file: BufWriter::with_capacity(64 * 1024, file),
        policy,
        rewrite_buffer: None,
        unsynced: false,
        last_sync: Instant::now(),
        sizes,
    };
    std::thread::Builder::new()
        .name("aof-writer".into())
        .spawn(move || writer.run(rx))?;
    Ok(tx)
}

impl Writer {
    fn run(&mut self, rx: Receiver<AofMsg>) {
        loop {
            match rx.recv_timeout(Duration::from_millis(100)) {
                Ok(msg) => {
                    self.handle(msg);
                    // Group commit: handle everything already waiting, then write once.
                    while let Ok(msg) = rx.try_recv() {
                        self.handle(msg);
                    }
                    if let Err(e) = self.file.flush() {
                        error!("AOF write failed: {e}");
                    }
                    if self.policy == FsyncPolicy::Always {
                        self.sync();
                    }
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => {
                    self.sync();
                    return;
                }
            }
            if self.policy == FsyncPolicy::Everysec
                && self.last_sync.elapsed() >= Duration::from_secs(1)
            {
                self.sync();
            }
        }
    }

    fn handle(&mut self, msg: AofMsg) {
        match msg {
            AofMsg::Append(bytes) => {
                if let Err(e) = self.file.write_all(&bytes) {
                    error!("AOF write failed: {e}");
                }
                if let Some(buf) = &mut self.rewrite_buffer {
                    buf.extend_from_slice(&bytes);
                }
                self.sizes
                    .current
                    .fetch_add(bytes.len() as u64, Ordering::Relaxed);
                self.unsynced = true;
            }
            AofMsg::RewriteStart => self.rewrite_buffer = Some(Vec::new()),
            AofMsg::RewriteAbort => self.rewrite_buffer = None,
            AofMsg::RewriteFinish { temp, done } => {
                let result = self.finish_rewrite(&temp);
                if result.is_err() {
                    let _ = std::fs::remove_file(&temp);
                }
                let _ = done.send(result);
            }
            AofMsg::Sync(reply) => {
                let _ = self.file.flush();
                self.sync();
                let _ = reply.send(());
            }
        }
    }

    fn finish_rewrite(&mut self, temp: &Path) -> io::Result<()> {
        let buffer = self.rewrite_buffer.take().unwrap_or_default();
        let mut new_file = OpenOptions::new().append(true).open(temp)?;
        new_file.write_all(&buffer)?;
        new_file.sync_all()?;
        self.file.flush()?;
        std::fs::rename(temp, &self.path)?;
        let file = OpenOptions::new().append(true).open(&self.path)?;
        let size = file.metadata()?.len();
        self.file = BufWriter::with_capacity(64 * 1024, file);
        self.sizes.current.store(size, Ordering::Relaxed);
        self.sizes.base.store(size, Ordering::Relaxed);
        info!("AOF rewrite complete ({size} bytes)");
        Ok(())
    }

    fn sync(&mut self) {
        if self.unsynced {
            if let Err(e) = self
                .file
                .flush()
                .and_then(|_| self.file.get_ref().sync_data())
            {
                error!("AOF fsync failed: {e}");
            }
            self.unsynced = false;
        }
        self.last_sync = Instant::now();
    }
}

/// Replay an AOF file into the database. Returns the number of commands.
/// A truncated last command (e.g. power loss mid-write) is cut off with a
/// warning, like Redis' `aof-load-truncated yes`.
pub fn load(path: &Path, db: &Db) -> anyhow::Result<usize> {
    let data = std::fs::read(path)?;
    let mut offset = 0;
    let mut count = 0;
    let mut state = db.lock();
    while offset < data.len() {
        match frame::parse(&data[offset..]) {
            Ok((frame, used)) => {
                let argv = match frame {
                    Frame::Array(parts) => parts
                        .into_iter()
                        .map(|p| match p {
                            Frame::Bulk(b) => Ok(b),
                            _ => Err(anyhow::anyhow!(
                                "AOF: expected bulk strings at offset {offset}"
                            )),
                        })
                        .collect::<anyhow::Result<Vec<Bytes>>>()?,
                    _ => anyhow::bail!("AOF: expected a command array at offset {offset}"),
                };
                if !argv.is_empty() {
                    let spec = cmd::validate(&argv)
                        .map_err(|e| anyhow::anyhow!("AOF offset {offset}: {}", e.0))?;
                    let reply = cmd::run_locked(&mut state, spec, &argv);
                    if let Frame::Error(e) = reply {
                        warn!("AOF command at offset {offset} failed: {e}");
                    }
                    count += 1;
                }
                offset += used;
            }
            Err(ParseError::Incomplete) => {
                warn!(
                    "AOF is truncated: ignoring the last {} bytes and repairing the file",
                    data.len() - offset
                );
                drop(state);
                OpenOptions::new()
                    .write(true)
                    .open(path)?
                    .set_len(offset as u64)?;
                state = db.lock();
                break;
            }
            Err(ParseError::Invalid(e)) => anyhow::bail!("AOF is corrupt at offset {offset}: {e}"),
        }
    }
    // Loading isn't a "change" that needs saving again.
    state.changes_since_save = 0;
    let _ = state.take_lists_pushed();
    Ok(count)
}

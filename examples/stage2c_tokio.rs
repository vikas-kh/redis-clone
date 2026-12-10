//! Stage 2 — concurrent server with Tokio (async tasks on top of epoll).
//! Run with: cargo run --example stage2c_tokio
//!
//! Earlier versions, kept for comparison:
//!   cargo run --example stage1_blocking   — one client at a time
//!   cargo run --example stage2a_threads   — one OS thread per client
//!
//! How it works:
//!   - `#[tokio::main]` starts the Tokio runtime: a small pool of worker threads
//!     (one per CPU core) plus an epoll-based "reactor".
//!   - Each client becomes a *task* (`tokio::spawn`): a small state machine
//!     stored on the heap (a few hundred bytes), not an 8 MB thread stack.
//!   - When a task does `.await` on a socket that has no data yet, Tokio
//!     registers the socket with epoll, parks the task, and runs other tasks.
//!     When epoll reports "socket ready", the task is woken up and continues.
//!
//!   So 10,000 idle clients = 10,000 parked tasks + 10,000 fds in epoll,
//!   served by just a handful of threads. Same idea as real Redis's ae.c loop.

use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const ADDR: &str = "127.0.0.1:6380";

/// Number of currently connected clients. Atomic, because many tasks (possibly
/// on different worker threads) update it at the same time without a lock.
static ACTIVE_CLIENTS: AtomicUsize = AtomicUsize::new(0);

fn contains_ignore_case(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|w| w.eq_ignore_ascii_case(needle))
}

/// Serve one client. Same logic as Stage 1, but `async`:
/// every `.await` is a point where this task may pause and let others run.
async fn handle_client(mut socket: TcpStream) -> anyhow::Result<()> {
    let mut buf = [0u8; 1024];
    loop {
        // No data yet? The task sleeps here (no thread is blocked!).
        let n = socket.read(&mut buf).await?;
        if n == 0 {
            return Ok(()); // client closed the connection
        }

        let reply: &[u8] = if contains_ignore_case(&buf[..n], b"PING") {
            b"+PONG\r\n"
        } else {
            b"-ERR unknown command\r\n"
        };
        socket.write_all(reply).await?;
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let listener = TcpListener::bind(ADDR).await?;
    println!("Listening on {ADDR} (tokio)");

    loop {
        // Wait (asynchronously) for the next connection.
        let (socket, addr) = listener.accept().await?;
        let active = ACTIVE_CLIENTS.fetch_add(1, Ordering::Relaxed) + 1;
        println!("Client connected: {addr}  (active: {active})");

        // Spawn an independent task for this client and immediately go back
        // to accept(). `async move` moves `socket` and `addr` into the task.
        tokio::spawn(async move {
            if let Err(e) = handle_client(socket).await {
                eprintln!("client {addr} error: {e}");
            }
            let active = ACTIVE_CLIENTS.fetch_sub(1, Ordering::Relaxed) - 1;
            println!("Client disconnected: {addr}  (active: {active})");
        });
    }
}

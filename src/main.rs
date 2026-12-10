//! Stage 3 — the server now UNDERSTANDS the Redis protocol (RESP).
//! Run with: cargo run
//!
//! Earlier versions, kept for comparison:
//!   cargo run --example stage1_blocking   — one client at a time
//!   cargo run --example stage2a_threads   — one OS thread per client
//!   cargo run --example stage2c_tokio     — Tokio, but only searches for "PING"
//!
//! Flow for each client:
//!   bytes from socket ──▶ Connection::read_frame ──▶ Frame
//!                                                    │
//!                                       respond(frame) → reply Frame
//!                                                    │
//!   bytes to socket   ◀── Connection::write_frame ◀──┘

mod connection;
mod frame;

use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use tokio::net::{TcpListener, TcpStream};

use connection::Connection;
use frame::Frame;

const ADDR: &str = "127.0.0.1:6380";

static ACTIVE_CLIENTS: AtomicUsize = AtomicUsize::new(0);

/// Talk to one client: read a frame, answer it, repeat.
async fn handle_client(socket: TcpStream) -> anyhow::Result<()> {
    let mut conn = Connection::new(socket);

    loop {
        let frame = match conn.read_frame().await {
            Ok(Some(frame)) => frame,
            Ok(None) => return Ok(()), // client left
            Err(e) => {
                // Broken protocol: tell the client why, then close (as real Redis does).
                let _ = conn.write_frame(&Frame::Error(format!("ERR {e}"))).await;
                return Err(e);
            }
        };

        println!("  frame: {frame:?}");

        if let Some(reply) = respond(frame) {
            conn.write_frame(&reply).await?;
        }
    }
}

/// Decide the reply for one frame.
///
/// TEMPORARY: just enough commands to test the parser. Stage 5 replaces
/// this with a proper `Command` type and real commands (SET, GET, ...).
fn respond(frame: Frame) -> Option<Frame> {
    // A command must be an array: [name, arg1, arg2, ...]
    let parts = match frame {
        Frame::Array(parts) => parts,
        _ => return Some(Frame::Error("ERR expected an array".into())),
    };

    // An empty line from nc/telnet → Redis ignores it, no reply.
    if parts.is_empty() {
        return None;
    }

    // Every part must be a bulk string.
    let mut args: Vec<Bytes> = Vec::with_capacity(parts.len());
    for part in parts {
        match part {
            Frame::Bulk(bytes) => args.push(bytes),
            _ => return Some(Frame::Error("ERR expected bulk strings".into())),
        }
    }

    // Command names are case-insensitive: "ping", "PING", "Ping" all work.
    let name = String::from_utf8_lossy(&args[0]).to_lowercase();

    let reply = match (name.as_str(), args.len()) {
        // PING          → +PONG
        // PING message  → the message back, as a bulk string
        ("ping", 1) => Frame::Simple("PONG".into()),
        ("ping", 2) => Frame::Bulk(args[1].clone()),

        // ECHO message  → the message back
        ("echo", 2) => Frame::Bulk(args[1].clone()),

        // redis-cli sends "COMMAND DOCS" when it starts in interactive mode.
        // An empty array means "no docs", which is fine.
        ("command", _) => Frame::Array(vec![]),

        ("ping" | "echo", _) => Frame::Error(format!(
            "ERR wrong number of arguments for '{name}' command"
        )),

        _ => Frame::Error(format!("ERR unknown command '{name}'")),
    };
    Some(reply)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let listener = TcpListener::bind(ADDR).await?;
    println!("Listening on {ADDR}");

    loop {
        let (socket, addr) = listener.accept().await?;
        let active = ACTIVE_CLIENTS.fetch_add(1, Ordering::Relaxed) + 1;
        println!("Client connected: {addr}  (active: {active})");

        tokio::spawn(async move {
            if let Err(e) = handle_client(socket).await {
                eprintln!("client {addr} error: {e}");
            }
            let active = ACTIVE_CLIENTS.fetch_sub(1, Ordering::Relaxed) - 1;
            println!("Client disconnected: {addr}  (active: {active})");
        });
    }
}

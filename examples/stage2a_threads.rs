//! Stage 2a — one OS thread per client (standard library only).
//! Run with: cargo run --example stage2a_threads
//!
//! The ONLY change from Stage 1 is in `main`: instead of calling
//! `handle_client(stream)` directly (which blocks the accept loop), we hand
//! the stream to a new thread and go straight back to `accept()`.
//!
//!   main thread:   accept → spawn → accept → spawn → accept → ...
//!   thread 1:      read/write client A until it disconnects
//!   thread 2:      read/write client B until it disconnects
//!
//! Works, but every thread costs an OS stack (8 MB virtual by default on
//! Linux) plus kernel scheduling. 10,000 clients = 10,000 threads.
//! Stage 2c (src/main.rs) solves this with Tokio.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;

const ADDR: &str = "127.0.0.1:6380";

fn contains_ignore_case(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|w| w.eq_ignore_ascii_case(needle))
}

fn handle_client(mut stream: TcpStream) -> std::io::Result<()> {
    let peer = stream.peer_addr()?;
    // Print which thread is serving this client, to SEE the concurrency.
    println!("Client connected: {peer} on {:?}", thread::current().id());

    let mut buf = [0u8; 1024];
    loop {
        let n = stream.read(&mut buf)?;
        if n == 0 {
            println!("Client disconnected: {peer}");
            return Ok(());
        }
        let reply: &[u8] = if contains_ignore_case(&buf[..n], b"PING") {
            b"+PONG\r\n"
        } else {
            b"-ERR unknown command\r\n"
        };
        stream.write_all(reply)?;
    }
}

fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind(ADDR)?;
    println!("Listening on {ADDR} (thread per client)");

    for stream in listener.incoming() {
        let stream = match stream {
            Ok(s) => s,
            Err(e) => {
                eprintln!("accept failed: {e}");
                continue;
            }
        };

        // `move` transfers ownership of `stream` into the closure, so the
        // new thread owns it. The main thread can no longer touch it, which is
        // exactly what we want (no two threads sharing one socket by accident).
        thread::spawn(move || {
            if let Err(e) = handle_client(stream) {
                eprintln!("client error: {e}");
            }
        });
        // The loop continues immediately → back to accept().
    }
    Ok(())
}

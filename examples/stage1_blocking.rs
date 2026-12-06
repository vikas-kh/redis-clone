//! Stage 1 — a minimal blocking TCP server using only the standard library.
//! Run with: cargo run --example stage1_blocking
//!
//! Lifecycle (what the OS does underneath):
//!   socket() → setsockopt(SO_REUSEADDR) → bind() → listen()   ← TcpListener::bind
//!   accept()                                                   ← listener.incoming()
//!   read() / write()                                           ← stream.read / write_all
//!   close()                                                    ← automatic when TcpStream is dropped
//!
//! Limitation (fixed in Stage 2): clients are handled one at a time. While one
//! client is connected, the accept loop is stuck inside `handle_client`, so
//! every other client waits.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};

/// Port 6380, because a real Redis is already running on 6379.
const ADDR: &str = "127.0.0.1:6380";

/// Turn raw bytes into a printable string, showing \r and \n explicitly
/// so we can SEE the protocol that clients send.
fn show_raw(bytes: &[u8]) -> String {
    bytes
        .iter()
        .map(|&b| match b {
            b'\r' => "\\r".to_string(),
            b'\n' => "\\n".to_string(),
            _ => (b as char).to_string(),
        })
        .collect()
}

/// Does `haystack` contain `needle`, ignoring ASCII upper/lower case?
/// Works on bytes, so no null-terminator or UTF-8 worries.
fn contains_ignore_case(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window.eq_ignore_ascii_case(needle))
}

/// Serve one client until it disconnects.
///
/// `stream` is moved in (we own it). When this function returns, `stream`
/// is dropped and the socket is closed automatically.
fn handle_client(mut stream: TcpStream) -> std::io::Result<()> {
    let peer = stream.peer_addr()?;
    println!("Client connected: {peer}");

    let mut buf = [0u8; 1024];
    loop {
        // read() blocks until data arrives.
        //   Ok(0)  → client closed the connection (EOF)
        //   Ok(n)  → got n bytes in buf[..n]
        //   Err(e) → error; `?` returns it to the caller
        let n = stream.read(&mut buf)?;
        if n == 0 {
            println!("Client disconnected: {peer}");
            return Ok(());
        }

        let data = &buf[..n];
        println!("  received {n} bytes: \"{}\"", show_raw(data));

        // Not real parsing yet (that's Stage 3) — just a substring check.
        let reply: &[u8] = if contains_ignore_case(data, b"PING") {
            b"+PONG\r\n"
        } else {
            b"-ERR unknown command\r\n"
        };

        // write_all, not write: write() may send only part of the buffer.
        stream.write_all(reply)?;
    }
}

fn main() -> std::io::Result<()> {
    // socket + SO_REUSEADDR + bind + listen, in one call.
    // If the port is taken, `?` makes main return the error and exit(1).
    let listener = TcpListener::bind(ADDR)?;
    println!("Listening on {ADDR}");

    // incoming() calls accept() on every iteration.
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                // One bad client must not kill the server, so we log
                // instead of using `?` here.
                if let Err(e) = handle_client(stream) {
                    eprintln!("client error: {e}");
                }
            }
            Err(e) => eprintln!("accept failed: {e}"),
        }
    }
    Ok(())
}

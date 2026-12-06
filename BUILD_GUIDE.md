# Building a Redis Clone in Rust

A step-by-step guide to building a Redis-compatible in-memory key-value server in Rust.
At the end you will have a server that the real `redis-cli` and `redis-benchmark` can talk to.

> We use **port 6380** for our clone, so it doesn't clash with a real Redis running on 6379.

---

## Table of Contents

1. [Goals & Architecture](#1-goals--architecture)
2. [Prerequisites](#2-prerequisites)
3. [Project Layout](#3-project-layout)
4. [Stage 1 — TCP Server (std::net)](#stage-1--tcp-server-stdnet)
5. [Stage 2 — Concurrency: Threads, then Tokio](#stage-2--concurrency-threads-then-tokio)
6. [Stage 3 — RESP Protocol Parser](#stage-3--resp-protocol-parser)
7. [Stage 4 — The Keyspace (shared state)](#stage-4--the-keyspace-shared-state)
8. [Stage 5 — Command Dispatcher & Basic Commands](#stage-5--command-dispatcher--basic-commands)
9. [Stage 6 — Key Expiry](#stage-6--key-expiry)
10. [Stage 7 — More Data Types](#stage-7--more-data-types)
11. [Stage 8 — Persistence (AOF & RDB)](#stage-8--persistence-aof--rdb)
12. [Stage 9 — Advanced Features](#stage-9--advanced-features)
13. [Testing & Debugging](#testing--debugging)
14. [Milestone Checklist](#milestone-checklist)
15. [References](#references)

---

## 1. Goals & Architecture

Real Redis is **single-threaded** and **event-driven**: one thread uses `epoll` to watch every
client socket and handles whichever one is ready.

In Rust we get the same model from **Tokio**, an async runtime. Underneath, Tokio uses
`epoll` (through the `mio` crate). Each client becomes a cheap **task** instead of an OS thread,
so thousands of clients cost very little.

```
                ┌──────────────────────────────────────────────────┐
 redis-cli ───▶ │  Tokio runtime (epoll underneath)                │
 redis-cli ───▶ │                                                  │
 redis-cli ───▶ │   TcpListener::accept() ──▶ spawn task per client│
                │                                                  │
                │   client task:                                   │
                │     read bytes → BytesMut buffer                 │
                │     → RESP parse → Frame::Array(["SET","k","v"]) │
                │     → Command::from_frame()                      │
                │     → execute against Db                         │
                │     → encode reply Frame → write to socket       │
                │                                                  │
                │   Db = Arc<Mutex<HashMap<Bytes, Entry>>>         │
                │   background task: expire keys, AOF fsync        │
                └──────────────────────────────────────────────────┘
```

**Core components:**

| Component        | Rust tool                                            |
|------------------|------------------------------------------------------|
| Networking       | `std::net` (Stage 1) → `tokio::net` (Stage 2+)       |
| Event loop       | Tokio runtime (`#[tokio::main]`)                     |
| Byte buffers     | `bytes` crate: `Bytes`, `BytesMut`                   |
| RESP parser      | Your own `Frame` enum + parser                       |
| Keyspace         | `HashMap` inside `Arc<Mutex<..>>`                    |
| Commands         | `enum Command` + `match`                             |
| Expiry           | `Instant` timestamps + background task               |
| Persistence      | `tokio::fs` append-only file                         |
| Errors           | `Result<T, E>`, optionally the `anyhow` / `thiserror` crates |

### Why Rust is a great fit
- **No use-after-free or buffer overflows**: the compiler catches the bugs that crash C servers.
- **`enum` + `match`** is perfect for protocol frames and commands.
- **Ownership** makes it clear who owns each buffer and connection.
- **Tokio** gives you an epoll event loop without writing one by hand.

---

## 2. Prerequisites

### Install Rust
```bash
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
source "$HOME/.cargo/env"
rustc --version && cargo --version
```

### Test tools
```bash
sudo apt install redis-tools netcat-openbsd   # redis-cli, redis-benchmark, nc
```

### Rust topics you should know (or learn as we go)
- Ownership, borrowing, lifetimes (basic)
- `struct`, `enum`, `match`, `impl`
- `Result`, `Option`, the `?` operator
- `Vec<u8>`, `String`, `&[u8]`, `&str`
- Traits (basic), `Arc`, `Mutex`
- `async` / `.await` (introduced in Stage 2)

---

## 3. Project Layout

```bash
cargo new redis-clone   # or, inside the existing folder: cargo init --name redis-clone
```

Target layout by the end:

```
redis-clone/
├── Cargo.toml
├── BUILD_GUIDE.md
├── src/
│   ├── main.rs          # entry point: start listener, spawn tasks
│   ├── connection.rs    # read frames from / write frames to a TcpStream
│   ├── frame.rs         # RESP Frame enum, parser, encoder
│   ├── cmd/
│   │   ├── mod.rs       # enum Command, from_frame(), execute()
│   │   ├── string.rs    # GET, SET, INCR, ...
│   │   ├── list.rs      # LPUSH, LRANGE, ...
│   │   ├── hash.rs      # HSET, HGET, ...
│   │   ├── set.rs       # SADD, SMEMBERS, ...
│   │   └── zset.rs      # ZADD, ZRANGE, ...
│   ├── db.rs            # Db struct, Entry, Value enum, expiry
│   ├── aof.rs           # append-only file persistence
│   └── server.rs        # accept loop, shutdown
└── tests/
    └── integration.rs   # tests using a real TCP client
```

### Cargo.toml (dependencies are added stage by stage)

```toml
[package]
name = "redis-clone"
version = "0.1.0"
edition = "2021"

[dependencies]
tokio = { version = "1", features = ["full"] }   # Stage 2
bytes = "1"                                      # Stage 3
anyhow = "1"                                     # easy error handling
```

> Stage 1 uses **no dependencies at all**, only the standard library. That way you first
> understand what Tokio does for you.

---

## Stage 1 — TCP Server (std::net)

**Goal:** accept a connection and reply `+PONG\r\n` to anything sent.

### Concepts
- **Socket lifecycle:** `socket → bind → listen → accept → read/write → close`.
  In Rust, `TcpListener::bind()` does `socket + bind + listen` in one call.
- **Listening socket vs connected socket:** `TcpListener` only accepts connections.
  Each `accept()` returns a new `TcpStream` that talks to one client.
- **RAII:** when a `TcpStream` goes out of scope, Rust closes the socket automatically.
  There's no `close()` call to forget.
- **`read()` returns `Ok(0)` when the client disconnects.**

### Code

```rust
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};

const ADDR: &str = "127.0.0.1:6380";

/// Show invisible bytes like \r and \n so we can SEE the protocol.
fn show_raw(bytes: &[u8]) -> String {
    bytes.iter().map(|&b| match b {
        b'\r' => "\\r".to_string(),
        b'\n' => "\\n".to_string(),
        _     => (b as char).to_string(),
    }).collect()
}

fn handle_client(mut stream: TcpStream) -> std::io::Result<()> {
    let peer = stream.peer_addr()?;
    println!("Client connected: {peer}");

    let mut buf = [0u8; 1024];
    loop {
        let n = stream.read(&mut buf)?;
        if n == 0 {
            println!("Client disconnected: {peer}");
            return Ok(());
        }
        println!("  received {n} bytes: \"{}\"", show_raw(&buf[..n]));
        stream.write_all(b"+PONG\r\n")?;
    }
}

fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind(ADDR)?;   // socket + bind + listen
    println!("Listening on {ADDR}");

    for stream in listener.incoming() {        // accept() in a loop
        match stream {
            Ok(stream) => {
                if let Err(e) = handle_client(stream) {
                    eprintln!("client error: {e}");
                }
            }
            Err(e) => eprintln!("accept failed: {e}"),
        }
    }
    Ok(())
}
```

### Test
```bash
cargo run
redis-cli -p 6380 PING       # → PONG
```

You'll see `redis-cli` really sends `*1\r\n$4\r\nPING\r\n`. That's RESP (Stage 3).

### Experiments
- Run `redis-cli -p 6380 SET a b`. Why do you get `PONG`?
- Connect with `nc localhost 6380` and type plain text.
- **Leave one `nc` open, then run `redis-cli -p 6380 PING` in another terminal.** It hangs.
  Why? (Hint: `handle_client` is called inside the accept loop.) Stage 2 fixes this.

---

## Stage 2 — Concurrency: Threads, then Tokio

**Goal:** serve many clients at the same time.

### Step 2a: One thread per client (simple, std only)

```rust
for stream in listener.incoming() {
    let stream = stream?;
    std::thread::spawn(move || {
        if let Err(e) = handle_client(stream) {
            eprintln!("client error: {e}");
        }
    });
}
```

- `move` transfers ownership of `stream` into the thread.
- This works, but each OS thread uses about 2–8 MB of stack and the OS has to switch between
  threads. 10,000 clients means 10,000 threads, which doesn't scale.

### Step 2b: What epoll does (concept)
Instead of one thread waiting on one socket, **one thread asks the OS "which of these
10,000 sockets have data ready?"** and handles only those. That's `epoll`, and it's what real
Redis does in `ae.c`. Writing it by hand needs non-blocking sockets, buffers, and a state
machine for each client.

> Optional deep dive: build a tiny epoll loop with the `mio` crate to see it without
> Tokio's abstraction. It's good for understanding, but not needed for the rest of the guide.

### Step 2c: Tokio, async tasks on top of epoll

```rust
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:6380").await?;
    println!("Listening on 6380");

    loop {
        let (socket, addr) = listener.accept().await?;
        println!("Client connected: {addr}");
        tokio::spawn(async move {
            if let Err(e) = handle_client(socket).await {
                eprintln!("client {addr} error: {e}");
            }
        });
    }
}

async fn handle_client(mut socket: TcpStream) -> anyhow::Result<()> {
    let mut buf = [0u8; 1024];
    loop {
        let n = socket.read(&mut buf).await?;
        if n == 0 { return Ok(()); }
        socket.write_all(b"+PONG\r\n").await?;
    }
}
```

### Key ideas
- `async fn` returns a **Future**: a paused computation.
- `.await` means "if this isn't ready, let other tasks run, and wake me when it is."
- `tokio::spawn` creates a **task**: a few hundred bytes, not megabytes like a thread.
- Underneath, Tokio registers sockets with epoll and wakes up the right task.

**Milestone:** two or more clients at once work. Try the "leave `nc` open" experiment again.

---

## Stage 3 — RESP Protocol Parser

RESP (REdis Serialization Protocol) is the wire format. Every line ends with `\r\n`.

| Prefix | Type          | Example                            |
|--------|---------------|------------------------------------|
| `+`    | Simple string | `+OK\r\n`                          |
| `-`    | Error         | `-ERR unknown command\r\n`         |
| `:`    | Integer       | `:1000\r\n`                        |
| `$`    | Bulk string   | `$5\r\nhello\r\n`                  |
| `$-1`  | Null          | `$-1\r\n`                          |
| `*`    | Array         | `*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n` |

Clients **always** send commands as an array of bulk strings:
```
SET foo bar  →  *3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n
```

### The Frame enum (`src/frame.rs`)

```rust
use bytes::Bytes;

#[derive(Debug, Clone, PartialEq)]
pub enum Frame {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Bytes),       // binary-safe! values can contain any bytes, even \0
    Null,
    Array(Vec<Frame>),
}

#[derive(Debug)]
pub enum ParseError {
    Incomplete,        // not enough data yet, read more from the socket
    Invalid(String),   // protocol error, close the connection
}
```

### The parsing problem: partial data
TCP is a **stream of bytes**, not a stream of messages. One `read()` might give you:
- half a command (`*3\r\n$3\r\nSE`)
- exactly one command
- three pipelined commands at once

So the parser must:
1. Try to parse one frame from the start of the buffer.
2. If the data is incomplete, return `Incomplete` **without consuming anything**, then read
   more data and try again.
3. If it succeeds, return the frame **and how many bytes it used**, so the caller can remove
   those bytes from the buffer.

```rust
/// Parse one frame from `buf`. On success returns (frame, bytes_consumed).
pub fn parse(buf: &[u8]) -> Result<(Frame, usize), ParseError> {
    let mut pos = 0;
    let frame = parse_frame(buf, &mut pos)?;
    Ok((frame, pos))
}

fn parse_frame(buf: &[u8], pos: &mut usize) -> Result<Frame, ParseError> {
    let line = read_line(buf, pos)?;                // bytes up to \r\n
    let (kind, rest) = line.split_first().ok_or(ParseError::Incomplete)?;
    match kind {
        b'+' => Ok(Frame::Simple(to_string(rest)?)),
        b'-' => Ok(Frame::Error(to_string(rest)?)),
        b':' => Ok(Frame::Integer(to_int(rest)?)),
        b'$' => {
            let len = to_int(rest)?;
            if len == -1 { return Ok(Frame::Null); }
            let len = len as usize;
            if buf.len() < *pos + len + 2 { return Err(ParseError::Incomplete); }
            let data = Bytes::copy_from_slice(&buf[*pos..*pos + len]);
            *pos += len + 2;                        // skip data + \r\n
            Ok(Frame::Bulk(data))
        }
        b'*' => {
            let count = to_int(rest)?;
            let mut items = Vec::with_capacity(count as usize);
            for _ in 0..count {
                items.push(parse_frame(buf, pos)?); // recursion handles nesting
            }
            Ok(Frame::Array(items))
        }
        other => Err(ParseError::Invalid(format!("unknown type byte {other}"))),
    }
}

// TODO (you write these): read_line, to_string, to_int
```

### Encoding replies

```rust
impl Frame {
    pub fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Frame::Simple(s)  => { out.extend_from_slice(format!("+{s}\r\n").as_bytes()); }
            Frame::Error(s)   => { out.extend_from_slice(format!("-{s}\r\n").as_bytes()); }
            Frame::Integer(n) => { out.extend_from_slice(format!(":{n}\r\n").as_bytes()); }
            Frame::Null       => { out.extend_from_slice(b"$-1\r\n"); }
            Frame::Bulk(b)    => {
                out.extend_from_slice(format!("${}\r\n", b.len()).as_bytes());
                out.extend_from_slice(b);
                out.extend_from_slice(b"\r\n");
            }
            Frame::Array(items) => {
                out.extend_from_slice(format!("*{}\r\n", items.len()).as_bytes());
                for item in items { item.encode(out); }
            }
        }
    }
}
```

### Connection wrapper (`src/connection.rs`)

```rust
use bytes::{Buf, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use tokio::net::TcpStream;

pub struct Connection {
    stream: BufWriter<TcpStream>,
    buffer: BytesMut,              // growable buffer for incoming bytes
}

impl Connection {
    pub fn new(socket: TcpStream) -> Self {
        Self { stream: BufWriter::new(socket), buffer: BytesMut::with_capacity(4096) }
    }

    /// Returns Ok(None) when the client closed the connection cleanly.
    pub async fn read_frame(&mut self) -> anyhow::Result<Option<Frame>> {
        loop {
            match frame::parse(&self.buffer) {
                Ok((frame, used)) => {
                    self.buffer.advance(used);   // drop the parsed bytes
                    return Ok(Some(frame));
                }
                Err(ParseError::Incomplete) => {}            // need more data
                Err(ParseError::Invalid(e)) => anyhow::bail!(e),
            }
            if self.stream.read_buf(&mut self.buffer).await? == 0 {
                return if self.buffer.is_empty() { Ok(None) }
                       else { anyhow::bail!("connection reset mid-frame") };
            }
        }
    }

    pub async fn write_frame(&mut self, frame: &Frame) -> anyhow::Result<()> {
        let mut out = Vec::new();
        frame.encode(&mut out);
        self.stream.write_all(&out).await?;
        self.stream.flush().await?;
        Ok(())
    }
}
```

### Unit tests (Rust makes this easy)

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_set_command() {
        let input = b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n";
        let (frame, used) = parse(input).unwrap();
        assert_eq!(used, input.len());
        assert_eq!(frame, Frame::Array(vec![
            Frame::Bulk("SET".into()), Frame::Bulk("foo".into()), Frame::Bulk("bar".into()),
        ]));
    }

    #[test]
    fn incomplete_returns_incomplete() {
        assert!(matches!(parse(b"*3\r\n$3\r\nSE"), Err(ParseError::Incomplete)));
    }
}
```
Run them with `cargo test`.

---

## Stage 4 — The Keyspace (shared state)

The whole database is one map: `key → value`. Many client tasks access it at once, so it
must be **shared safely**.

### Shared state in Rust
- `Arc<T>`: **A**tomically **R**eference **C**ounted pointer, so many tasks can own the same data.
- `Mutex<T>`: only one task can touch the data at a time.
- `Arc<Mutex<HashMap<..>>>` is the standard pattern.

```rust
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

#[derive(Debug, Clone)]
pub enum Value {
    String(Bytes),
    List(std::collections::VecDeque<Bytes>),
    Hash(HashMap<Bytes, Bytes>),
    Set(std::collections::HashSet<Bytes>),
    // ZSet added in Stage 7
}

#[derive(Debug)]
pub struct Entry {
    pub value: Value,
    pub expires_at: Option<Instant>,
}

#[derive(Clone)]                     // cloning a Db clones the Arc, not the data
pub struct Db {
    inner: Arc<Mutex<HashMap<Bytes, Entry>>>,
}

impl Db {
    pub fn new() -> Self { Self { inner: Arc::new(Mutex::new(HashMap::new())) } }

    pub fn get(&self, key: &[u8]) -> Option<Bytes> {
        let map = self.inner.lock().unwrap();
        match map.get(key) {
            Some(Entry { value: Value::String(b), .. }) => Some(b.clone()),
            _ => None,
        }
    }

    pub fn set(&self, key: Bytes, val: Bytes) {
        let mut map = self.inner.lock().unwrap();
        map.insert(key, Entry { value: Value::String(val), expires_at: None });
    }
}
```

### Why `std::sync::Mutex` and not `tokio::sync::Mutex`?
Our critical sections are tiny (a single HashMap operation) and **never `.await` while
holding the lock**. In that case `std::sync::Mutex` is faster. Only use `tokio::sync::Mutex`
if you must hold the lock across an `.await`.

### Alternative design (closer to real Redis): single owner + channels
Run **one task** that owns the HashMap (no Mutex), and have client tasks send it commands
over an `mpsc` channel, getting replies through a `oneshot` channel. Like Redis, it runs
commands one at a time. Try this later as an exercise and compare the performance.

### Optional deep dive: build your own hash table
Real Redis uses its own `dict` with **incremental rehashing**: two tables, moving a few
buckets per operation so a resize never freezes the server. Implementing a `MyDict<K, V>` with
separate chaining and incremental rehashing is an excellent Rust exercise (generics, `Option<Box<..>>`,
`Hash` trait).

---

## Stage 5 — Command Dispatcher & Basic Commands

### Parse frames into a typed `Command`

```rust
pub enum Command {
    Ping(Option<Bytes>),
    Echo(Bytes),
    Get(Bytes),
    Set { key: Bytes, value: Bytes, expire: Option<std::time::Duration> },
    Del(Vec<Bytes>),
    Exists(Vec<Bytes>),
    Incr(Bytes),
    IncrBy(Bytes, i64),
    Decr(Bytes),
    Keys(Bytes),
    DbSize,
    FlushAll,
    CommandDocs,          // redis-cli sends "COMMAND DOCS" on connect
    Unknown(String),
}

impl Command {
    pub fn from_frame(frame: Frame) -> Result<Command, String> {
        let Frame::Array(parts) = frame else {
            return Err("ERR expected array".into());
        };
        let mut args = parts.into_iter().map(|f| match f {
            Frame::Bulk(b) => Ok(b),
            _ => Err("ERR expected bulk string".to_string()),
        });
        let name = args.next().ok_or("ERR empty command")??;
        let name = String::from_utf8_lossy(&name).to_lowercase();   // case-insensitive

        match name.as_str() {
            "ping" => Ok(Command::Ping(args.next().transpose()?)),
            "get"  => Ok(Command::Get(next_arg(&mut args, "get")?)),
            "set"  => { /* parse key, value, optional EX/PX/NX/XX */ todo!() }
            // ...
            _ => Ok(Command::Unknown(name)),
        }
    }
}
```

### Execute

```rust
impl Command {
    pub fn execute(self, db: &Db) -> Frame {
        match self {
            Command::Ping(None)      => Frame::Simple("PONG".into()),
            Command::Ping(Some(msg)) => Frame::Bulk(msg),
            Command::Echo(msg)       => Frame::Bulk(msg),
            Command::Get(key) => match db.get(&key) {
                Ok(Some(v)) => Frame::Bulk(v),
                Ok(None)    => Frame::Null,
                Err(e)      => Frame::Error(e),   // WRONGTYPE
            },
            Command::Set { key, value, expire } => {
                db.set(key, value, expire);
                Frame::Simple("OK".into())
            }
            Command::Unknown(name) =>
                Frame::Error(format!("ERR unknown command '{name}'")),
            // ...
        }
    }
}
```

### Client loop

```rust
async fn handle_client(socket: TcpStream, db: Db) -> anyhow::Result<()> {
    let mut conn = Connection::new(socket);
    while let Some(frame) = conn.read_frame().await? {
        let reply = match Command::from_frame(frame) {
            Ok(cmd) => cmd.execute(&db),
            Err(e)  => Frame::Error(e),
        };
        conn.write_frame(&reply).await?;
    }
    Ok(())
}
```

### Error messages to match real Redis
- `ERR wrong number of arguments for 'get' command`
- `WRONGTYPE Operation against a key holding the wrong kind of value`
- `ERR value is not an integer or out of range` (use `checked_add` for `INCR` overflow)

**Milestone:** `SET`, `GET`, `DEL`, `EXISTS`, `INCR`, `DECR`, `KEYS *` all work from `redis-cli`,
and pipelining works:
```bash
printf 'PING\r\nPING\r\nPING\r\n' | nc -q1 localhost 6380
```

---

## Stage 6 — Key Expiry

### Commands
- `SET key val EX seconds | PX ms | NX | XX`
- `EXPIRE key seconds`, `PEXPIRE key ms`
- `TTL key` (`-2` = no key, `-1` = no expiry), `PTTL key`
- `PERSIST key`

### Two strategies (use both, as Redis does)

**1. Lazy expiry:** check whenever a key is accessed.
```rust
fn get_live<'a>(map: &'a mut HashMap<Bytes, Entry>, key: &[u8]) -> Option<&'a mut Entry> {
    let expired = matches!(map.get(key), Some(e) if e.expires_at.is_some_and(|t| t <= Instant::now()));
    if expired { map.remove(key); return None; }
    map.get_mut(key)
}
```

**2. Active expiry:** a background task.
```rust
tokio::spawn({
    let db = db.clone();
    async move {
        let mut tick = tokio::time::interval(std::time::Duration::from_millis(100));
        loop {
            tick.tick().await;
            db.purge_expired();   // sample ~20 keys with TTL, delete expired, repeat if >25%
        }
    }
});
```

> Better design: keep a `BTreeSet<(Instant, Bytes)>` ordered by expiry time, so the
> background task can find the next key to expire in O(log n) without scanning. That's how
> the `mini-redis` project does it.

> **Time note:** `Instant` is monotonic, so it's right for TTLs in memory. For persistence
> (Stage 8) convert to Unix time (`SystemTime`), because `Instant` means nothing after a restart.

---

## Stage 7 — More Data Types

Every type command must check the variant and return `WRONGTYPE` if it doesn't match:
```rust
match &mut entry.value {
    Value::List(list) => { /* ok */ }
    _ => return Err("WRONGTYPE Operation against a key holding the wrong kind of value".into()),
}
```

### Lists — `VecDeque<Bytes>`
| Command | Notes |
|---------|-------|
| `LPUSH / RPUSH key v [v...]` | create if missing, return new length |
| `LPOP / RPOP key [count]`    | remove the key when the list becomes empty |
| `LLEN key`                   | |
| `LRANGE key start stop`      | negative indices (`-1` = last), clamp to bounds |
| `LINDEX`, `LSET`             | |

### Hashes — `HashMap<Bytes, Bytes>`
`HSET`, `HGET`, `HDEL`, `HGETALL`, `HLEN`, `HEXISTS`, `HINCRBY`, `HKEYS`, `HVALS`

### Sets — `HashSet<Bytes>`
`SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD`, `SINTER`, `SUNION`, `SDIFF`

### Sorted Sets
Two structures kept in sync:
- `HashMap<Bytes, f64>`: member → score, for O(1) `ZSCORE`
- An ordered structure keyed by `(score, member)`, for range queries and rank

**Option A (easy):** `BTreeSet<(OrderedFloat<f64>, Bytes)>`. You need a wrapper because `f64`
doesn't implement `Ord` (NaN!). Write your own `struct Score(f64)` with `impl Ord`, or use the
`ordered-float` crate.

**Option B (learning):** implement a **skip list** like real Redis. It's a great Rust challenge,
because linked structures fight the borrow checker. Use an arena (`Vec<Node>` + indices) instead
of raw pointers.

```rust
struct Node {
    member: Bytes,
    score: f64,
    forward: Vec<Option<usize>>,   // index into arena, one per level
    span: Vec<usize>,              // for O(log n) ZRANK
}
struct SkipList { nodes: Vec<Node>, head: usize, level: usize, len: usize }
```

Commands: `ZADD`, `ZREM`, `ZSCORE`, `ZRANK`, `ZRANGE [WITHSCORES]`, `ZRANGEBYSCORE`, `ZCARD`, `ZINCRBY`

### Generic key commands
`TYPE`, `RENAME`, `SCAN` (cursor-based iteration, do it later)

---

## Stage 8 — Persistence (AOF & RDB)

### AOF (Append Only File) — start here
1. After every **write** command, append the original command frame (RESP-encoded) to
   `appendonly.aof`.
2. Send writes to a dedicated **AOF task** through an `mpsc` channel, so client tasks never
   wait on disk.
3. `fsync` policy: `always` / `everysec` (default) / `no`, using `file.sync_data().await`.
4. **On startup:** read the file, parse frames with your own RESP parser, and run each
   `Command` against the `Db` before accepting clients.

```rust
// in the client loop, after executing a write command:
if cmd_is_write {
    aof_tx.send(frame_bytes).await?;
}

// AOF task
async fn aof_writer(mut rx: mpsc::Receiver<Vec<u8>>, path: &str) -> anyhow::Result<()> {
    let mut file = tokio::fs::OpenOptions::new().create(true).append(true).open(path).await?;
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            Some(bytes) = rx.recv() => file.write_all(&bytes).await?,
            _ = tick.tick()         => file.sync_data().await?,   // everysec
        }
    }
}
```

> **Expiry gotcha:** turn relative TTLs (`EXPIRE k 10`) into absolute ones
> (`PEXPIREAT k <unix_ms>`) before writing them to the AOF, otherwise replaying the file gives
> every key a fresh TTL.

**AOF rewrite:** take a snapshot of the dataset (clone it while holding the lock, or iterate
in chunks), write the minimum commands to rebuild it to a temp file, then atomically
`rename()` it over the old file.

### RDB (snapshot) — optional
- `SAVE`: serialize the whole map into a binary file of your own format:
  `[type: u8][key_len: u32][key][value...][expiry: Option<u64>]`
- `BGSAVE`: clone the data and serialize it in `tokio::task::spawn_blocking` so the runtime
  isn't blocked. (Real Redis uses `fork()` for copy-on-write.)
- Optional: use `serde` + `bincode` to see how a library compares with your hand-written format.

---

## Stage 9 — Advanced Features

| Feature | What you'll learn in Rust |
|---------|---------------------------|
| **Pub/Sub** (`SUBSCRIBE`, `PUBLISH`) | `tokio::sync::broadcast` channels; `tokio::select!` across many receivers; `StreamMap` |
| **Transactions** (`MULTI`, `EXEC`, `DISCARD`, `WATCH`) | per-connection state; queue `Vec<Command>` and run it under one lock |
| **Blocking ops** (`BLPOP`) | `tokio::sync::Notify`, `tokio::time::timeout` |
| **Graceful shutdown** | `tokio::signal::ctrl_c()`, broadcast a shutdown signal, `JoinSet` |
| **Connection limit** | `tokio::sync::Semaphore` |
| **Replication** (`REPLICAOF`) | the server acts as a client too; stream write commands to replicas |
| **`INFO` / `CONFIG GET`** | `AtomicU64` counters for stats |
| **Eviction** (`maxmemory` + LRU) | approximate LRU by sampling, as Redis does |
| **Sharded Db** | `Vec<Mutex<HashMap>>`, picking a shard by `hash(key) % N`, which reduces lock contention |

---

## Testing & Debugging

### Manual
```bash
cargo run
redis-cli -p 6380
127.0.0.1:6380> SET user:1 vikas
OK
127.0.0.1:6380> GET user:1
"vikas"
```

### Raw protocol
```bash
printf '*2\r\n$4\r\nECHO\r\n$5\r\nhello\r\n' | nc -q1 localhost 6380
```

### Unit tests
Put `#[cfg(test)] mod tests` in `frame.rs`, `db.rs`, and `cmd/*.rs`, then run `cargo test`.

### Integration tests (`tests/integration.rs`)
Start the server on a random port inside the test, connect with `tokio::net::TcpStream`,
send raw RESP bytes, and check the replies. Optionally use the `redis` crate as a real client:
```toml
[dev-dependencies]
redis = { version = "0.27", features = ["tokio-comp"] }
```

### Useful tools
```bash
cargo clippy                 # linter, teaches idiomatic Rust
cargo fmt                    # formatter
RUST_LOG=debug cargo run     # if you add the `tracing` crate
cargo build --release        # always benchmark release builds!
```

### Benchmark against real Redis
```bash
cargo build --release && ./target/release/redis-clone
redis-benchmark -p 6380 -t set,get -n 100000 -c 50
redis-benchmark -p 6380 -t set,get -n 100000 -c 50 -P 16   # pipelined
redis-benchmark -p 6379 -t set,get -n 100000 -c 50         # real Redis, for comparison
```

### Common bugs
- **Partial reads**: assuming one `read()` gives exactly one command.
- **Holding a `std::sync::Mutex` across `.await`**: the compiler stops you with
  "future is not `Send`". Drop the lock guard before awaiting.
- **Forgetting `flush()`** on a `BufWriter`: the client hangs waiting for a reply.
- **Using `String` for keys/values**: Redis data is binary. Use `Bytes` / `Vec<u8>`.
- **redis-cli interactive mode looks strange**: implement `COMMAND` / `COMMAND DOCS`
  (replying with an empty array `*0\r\n` is fine).
- **Benchmarking a debug build**: debug Rust can be 10–50× slower.

---

## Milestone Checklist

- [x] **M1** std TCP server replies `PONG`
- [x] **M2** Concurrent clients (threads → Tokio tasks)
- [ ] **M3** RESP `Frame` parser + encoder with unit tests; pipelining works
- [ ] **M4** Shared `Db` with `Arc<Mutex<HashMap>>`
- [ ] **M5** `Command` enum: `PING`/`ECHO`/`SET`/`GET`/`DEL`/`EXISTS`/`INCR`/`KEYS`
- [ ] **M6** Expiry: `EX`/`PX`, `EXPIRE`, `TTL`, lazy + active
- [ ] **M7** Lists
- [ ] **M8** Hashes & Sets
- [ ] **M9** Sorted sets (BTreeSet, then optionally a skip list)
- [ ] **M10** AOF persistence + reload on startup
- [ ] **M11** Pub/Sub
- [ ] **M12** `MULTI`/`EXEC` transactions
- [ ] **M13** Graceful shutdown + connection limits
- [ ] **M14** RDB snapshots / replication

---

## References

- RESP protocol spec: https://redis.io/docs/latest/develop/reference/protocol-spec/
- The Rust Book: https://doc.rust-lang.org/book/
- Tokio tutorial (it builds a mini Redis!): https://tokio.rs/tokio/tutorial
- `mini-redis` source (Tokio's reference implementation): https://github.com/tokio-rs/mini-redis
- Redis source code (C): https://github.com/redis/redis — `src/ae.c`, `src/dict.c`, `src/t_zset.c`
- `bytes` crate docs: https://docs.rs/bytes
- William Pugh, *Skip Lists: A Probabilistic Alternative to Balanced Trees* (1990)

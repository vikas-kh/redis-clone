//! Test helpers: start a real server on a random port and talk RESP to it.

#![allow(dead_code)]

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use redis_clone::connection::Connection;
use redis_clone::frame::{encode_command, Frame};
use redis_clone::{Config, ServerHandle};
use tokio::net::TcpStream;

pub struct TestServer {
    pub handle: Option<ServerHandle>,
    pub dir: PathBuf,
    pub args: Vec<String>,
}

fn temp_dir() -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "redis-clone-test-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

impl TestServer {
    /// Start with persistence off (no snapshot rules) plus `extra` flags.
    pub async fn start(extra: &[&str]) -> TestServer {
        Self::start_in(temp_dir(), extra).await
    }

    pub async fn start_in(dir: PathBuf, extra: &[&str]) -> TestServer {
        let mut args: Vec<String> = vec![
            "--port".into(),
            "0".into(),
            "--dir".into(),
            dir.display().to_string(),
        ];
        if !extra.contains(&"--save") {
            args.push("--save".into());
            args.push("".into());
        }
        args.extend(extra.iter().map(|s| s.to_string()));
        let refs: Vec<&str> = args.iter().map(String::as_str).collect();
        let handle = redis_clone::start(Config::from_args(&refs))
            .await
            .expect("server starts");
        TestServer {
            handle: Some(handle),
            dir,
            args: extra.iter().map(|s| s.to_string()).collect(),
        }
    }

    pub fn addr(&self) -> std::net::SocketAddr {
        self.handle.as_ref().unwrap().addr()
    }

    pub fn port(&self) -> u16 {
        self.addr().port()
    }

    pub async fn client(&self) -> TestClient {
        TestClient::connect(self.addr()).await
    }

    /// Graceful shutdown, then start again with the same directory and flags.
    pub async fn restart(mut self) -> TestServer {
        self.stop().await;
        let args: Vec<String> = self.args.clone();
        let refs: Vec<&str> = args.iter().map(String::as_str).collect();
        TestServer::start_in(self.dir.clone(), &refs).await
    }

    pub async fn stop(&mut self) {
        if let Some(handle) = self.handle.take() {
            handle.shutdown();
            tokio::time::timeout(Duration::from_secs(10), handle.wait())
                .await
                .expect("server stops in time")
                .expect("server stops cleanly");
        }
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        if let Some(handle) = &self.handle {
            handle.shutdown();
        }
    }
}

pub struct TestClient {
    pub conn: Connection,
}

impl TestClient {
    pub async fn connect(addr: std::net::SocketAddr) -> TestClient {
        let stream = TcpStream::connect(addr).await.expect("connect");
        TestClient {
            conn: Connection::new(stream),
        }
    }

    /// Send a command without waiting for the reply.
    pub async fn send(&mut self, args: &[&str]) {
        let argv: Vec<Bytes> = args
            .iter()
            .map(|a| Bytes::copy_from_slice(a.as_bytes()))
            .collect();
        let mut buf = Vec::new();
        encode_command(&argv, &mut buf);
        self.conn.queue_raw(&buf);
        self.conn.flush().await.expect("send");
    }

    /// Send raw bytes.
    pub async fn send_raw(&mut self, bytes: &[u8]) {
        self.conn.queue_raw(bytes);
        self.conn.flush().await.expect("send");
    }

    /// Read one reply (fails the test after 5 seconds).
    pub async fn read(&mut self) -> Frame {
        tokio::time::timeout(Duration::from_secs(5), self.conn.read_frame())
            .await
            .expect("reply within 5s")
            .expect("valid frame")
            .expect("connection open")
    }

    /// Read a reply if one arrives within `ms` milliseconds.
    pub async fn try_read(&mut self, ms: u64) -> Option<Frame> {
        tokio::time::timeout(Duration::from_millis(ms), self.conn.read_frame())
            .await
            .ok()
            .and_then(|r| r.ok().flatten())
    }

    pub async fn cmd(&mut self, args: &[&str]) -> Frame {
        self.send(args).await;
        self.read().await
    }

    /// Run a command and return its reply as a string (bulk/simple/int).
    pub async fn get_str(&mut self, args: &[&str]) -> String {
        match self.cmd(args).await {
            Frame::Bulk(b) => String::from_utf8_lossy(&b).into_owned(),
            Frame::Simple(s) => s,
            Frame::Integer(n) => n.to_string(),
            other => panic!("expected a string reply, got {other:?}"),
        }
    }

    /// INFO field value, e.g. info_field("persistence", "aof_rewrite_in_progress").
    pub async fn info_field(&mut self, section: &str, field: &str) -> String {
        let info = self.get_str(&["INFO", section]).await;
        info.lines()
            .find_map(|l| l.strip_prefix(&format!("{field}:")))
            .unwrap_or_else(|| panic!("no field {field} in INFO {section}"))
            .trim()
            .to_string()
    }
}

// ─── reply builders for assertions ───

pub fn ok() -> Frame {
    Frame::Simple("OK".into())
}

pub fn bulk(s: &str) -> Frame {
    Frame::Bulk(Bytes::copy_from_slice(s.as_bytes()))
}

pub fn int(n: i64) -> Frame {
    Frame::Integer(n)
}

pub fn nil() -> Frame {
    Frame::Null
}

pub fn arr(items: &[&str]) -> Frame {
    Frame::Array(items.iter().map(|s| bulk(s)).collect())
}

pub fn is_error(f: &Frame, prefix: &str) -> bool {
    matches!(f, Frame::Error(e) if e.starts_with(prefix))
}

/// Poll a condition (any async expression) until it is true.
#[macro_export]
macro_rules! wait_until {
    ($secs:expr, $cond:expr) => {{
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs($secs);
        loop {
            if $cond {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                panic!("condition not met within {}s: {}", $secs, stringify!($cond));
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
    }};
}

/// Poll `check` until it returns true (fails after `secs` seconds).
pub async fn eventually<F, Fut>(secs: u64, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(secs);
    while tokio::time::Instant::now() < deadline {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("condition not met within {secs}s");
}

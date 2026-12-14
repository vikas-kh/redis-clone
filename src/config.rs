//! Server configuration, read from command-line flags.
//!
//! ```text
//! redis-clone --port 6380 --appendonly yes --requirepass secret
//! redis-clone --help
//! ```

use std::path::PathBuf;

use clap::{Parser, ValueEnum};

#[derive(Parser, Debug, Clone)]
#[command(
    name = "redis-clone",
    version,
    about = "A Redis-compatible in-memory data store written in Rust"
)]
pub struct Config {
    /// Address to listen on. Use 0.0.0.0 to accept connections from other machines.
    #[arg(long, default_value = "127.0.0.1")]
    pub bind: String,

    /// TCP port (0 = pick any free port).
    #[arg(long, short = 'p', default_value_t = 6380)]
    pub port: u16,

    /// Require clients to AUTH with this password.
    #[arg(long)]
    pub requirepass: Option<String>,

    /// Maximum number of simultaneously connected clients.
    #[arg(long, default_value_t = 10_000)]
    pub maxclients: usize,

    /// Directory for the snapshot and append-only files.
    #[arg(long, default_value = ".")]
    pub dir: PathBuf,

    /// Snapshot file name (our own binary format, not Redis RDB).
    #[arg(long, default_value = "dump.rcdb")]
    pub dbfilename: String,

    /// Snapshot rules "<seconds> <changes> ...": save if at least <changes>
    /// writes happened in <seconds>. Use "" to disable automatic snapshots.
    #[arg(long, default_value = "3600 1 300 100 60 10000", value_parser = parse_save_rules)]
    pub save: SaveRules,

    /// Enable the append-only file (yes/no).
    #[arg(long, default_value = "no", value_parser = parse_yes_no, action = clap::ArgAction::Set)]
    pub appendonly: bool,

    /// Append-only file name.
    #[arg(long, default_value = "appendonly.aof")]
    pub appendfilename: String,

    /// When to fsync the append-only file.
    #[arg(long, value_enum, default_value_t = FsyncPolicy::Everysec)]
    pub appendfsync: FsyncPolicy,

    /// Rewrite the AOF when it grows by this percentage over its last rewritten size (0 = off).
    #[arg(long, default_value_t = 100)]
    pub auto_aof_rewrite_percentage: u64,

    /// Don't auto-rewrite an AOF smaller than this (e.g. 64mb).
    #[arg(long, default_value = "64mb", value_parser = parse_memory)]
    pub auto_aof_rewrite_min_size: u64,

    /// Start as a replica of "<host> <port>".
    #[arg(long, value_parser = parse_replicaof)]
    pub replicaof: Option<ReplicaOf>,

    /// Password a replica uses to AUTH with its master.
    #[arg(long)]
    pub masterauth: Option<String>,

    /// Log level: error, warn, info, debug or trace (RUST_LOG overrides it).
    #[arg(long, default_value = "info")]
    pub loglevel: String,
}

impl Config {
    /// Build a config from a list of flags, e.g. `Config::from_args(&["--port", "0"])`.
    pub fn from_args(args: &[&str]) -> Config {
        Config::parse_from(std::iter::once("redis-clone").chain(args.iter().copied()))
    }

    pub fn aof_path(&self) -> PathBuf {
        self.dir.join(&self.appendfilename)
    }

    pub fn snapshot_path(&self) -> PathBuf {
        self.dir.join(&self.dbfilename)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum FsyncPolicy {
    /// fsync after every batch of writes: safest, slowest.
    Always,
    /// fsync once per second: lose at most ~1s of writes on a crash.
    Everysec,
    /// Let the operating system decide: fastest.
    No,
}

impl FsyncPolicy {
    pub fn as_str(&self) -> &'static str {
        match self {
            FsyncPolicy::Always => "always",
            FsyncPolicy::Everysec => "everysec",
            FsyncPolicy::No => "no",
        }
    }
}

/// List of (seconds, changes) snapshot rules.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SaveRules(pub Vec<(u64, u64)>);

impl SaveRules {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl std::fmt::Display for SaveRules {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let parts: Vec<String> = self.0.iter().map(|(s, c)| format!("{s} {c}")).collect();
        write!(f, "{}", parts.join(" "))
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ReplicaOf {
    pub host: String,
    pub port: u16,
}

fn parse_save_rules(s: &str) -> Result<SaveRules, String> {
    let nums: Vec<u64> = s
        .split_whitespace()
        .map(|n| {
            n.parse::<u64>()
                .map_err(|_| format!("'{n}' is not a number"))
        })
        .collect::<Result<_, _>>()?;
    if !nums.len().is_multiple_of(2) {
        return Err("expected pairs of '<seconds> <changes>'".into());
    }
    Ok(SaveRules(nums.chunks(2).map(|c| (c[0], c[1])).collect()))
}

fn parse_yes_no(s: &str) -> Result<bool, String> {
    match s.to_ascii_lowercase().as_str() {
        "yes" | "true" | "1" => Ok(true),
        "no" | "false" | "0" => Ok(false),
        _ => Err(format!("expected yes or no, got '{s}'")),
    }
}

/// "64mb" → 67108864. Units: b, kb, mb, gb (powers of 1024).
pub fn parse_memory(s: &str) -> Result<u64, String> {
    let lower = s.trim().to_ascii_lowercase();
    let (num, mult) = if let Some(n) = lower.strip_suffix("gb") {
        (n, 1u64 << 30)
    } else if let Some(n) = lower.strip_suffix("mb") {
        (n, 1 << 20)
    } else if let Some(n) = lower.strip_suffix("kb") {
        (n, 1 << 10)
    } else if let Some(n) = lower.strip_suffix('b') {
        (n, 1)
    } else {
        (lower.as_str(), 1)
    };
    num.trim()
        .parse::<u64>()
        .map(|n| n.saturating_mul(mult))
        .map_err(|_| format!("invalid memory size '{s}'"))
}

fn parse_replicaof(s: &str) -> Result<ReplicaOf, String> {
    let mut parts = s.split_whitespace();
    match (parts.next(), parts.next(), parts.next()) {
        (Some(host), Some(port), None) => Ok(ReplicaOf {
            host: host.to_string(),
            port: port.parse().map_err(|_| format!("invalid port '{port}'"))?,
        }),
        _ => Err("expected \"<host> <port>\"".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_and_flags() {
        let c = Config::from_args(&[]);
        assert_eq!(c.port, 6380);
        assert!(!c.appendonly);
        assert_eq!(c.save.0.len(), 3);

        let c = Config::from_args(&[
            "--port",
            "7000",
            "--appendonly",
            "yes",
            "--save",
            "",
            "--appendfsync",
            "always",
            "--replicaof",
            "10.0.0.1 6379",
        ]);
        assert_eq!(c.port, 7000);
        assert!(c.appendonly);
        assert!(c.save.is_empty());
        assert_eq!(c.appendfsync, FsyncPolicy::Always);
        assert_eq!(
            c.replicaof,
            Some(ReplicaOf {
                host: "10.0.0.1".into(),
                port: 6379
            })
        );
    }

    #[test]
    fn memory_units() {
        assert_eq!(parse_memory("64mb"), Ok(64 << 20));
        assert_eq!(parse_memory("1GB"), Ok(1 << 30));
        assert_eq!(parse_memory("100"), Ok(100));
        assert!(parse_memory("lots").is_err());
    }
}

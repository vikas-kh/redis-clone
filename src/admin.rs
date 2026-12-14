//! INFO and CONFIG: looking at the server from the outside.

use std::fmt::Write as _;
use std::sync::atomic::Ordering;

use bytes::Bytes;

use crate::cmd::{is, CmdError};
use crate::db::{Db, Role, Stats};
use crate::frame::Frame;
use crate::glob::glob_match;

const VERSION: &str = env!("CARGO_PKG_VERSION");

/// INFO [section] — human-readable "key:value" lines grouped in sections.
pub fn info(db: &Db, section: Option<&[u8]>) -> Frame {
    let want = |name: &str| match section {
        None => true,
        Some(s) => is(s, name) || is(s, "all") || is(s, "default") || is(s, "everything"),
    };
    let mut out = String::new();
    let stats = &db.stats;

    if want("server") {
        let uptime = db.started_at.elapsed().as_secs();
        let _ = write!(
            out,
            "# Server\r\nredis_version:7.2.0\r\nredis_clone_version:{VERSION}\r\nredis_mode:standalone\r\n\
             os:{}\r\narch_bits:64\r\nprocess_id:{}\r\ntcp_port:{}\r\nuptime_in_seconds:{uptime}\r\n\
             uptime_in_days:{}\r\nexecutable:redis-clone\r\n\r\n",
            std::env::consts::OS,
            std::process::id(),
            db.config.port,
            uptime / 86_400,
        );
    }
    if want("clients") {
        let _ = write!(
            out,
            "# Clients\r\nconnected_clients:{}\r\nblocked_clients:{}\r\nmaxclients:{}\r\n\r\n",
            Stats::get(&stats.connected_clients),
            Stats::get(&stats.blocked_clients),
            db.config.maxclients,
        );
    }
    let state = db.lock();
    if want("persistence") {
        let _ = write!(
            out,
            "# Persistence\r\nloading:0\r\nrdb_changes_since_last_save:{}\r\nrdb_bgsave_in_progress:{}\r\n\
             rdb_last_save_time:{}\r\nrdb_last_bgsave_status:{}\r\naof_enabled:{}\r\n\
             aof_rewrite_in_progress:{}\r\naof_current_size:{}\r\naof_base_size:{}\r\n\r\n",
            state.changes_since_save,
            db.bgsave_in_progress.load(Ordering::SeqCst) as u8,
            state.last_save_unix,
            if db.last_bgsave_ok.load(Ordering::SeqCst) { "ok" } else { "err" },
            state.aof_enabled() as u8,
            db.aof_rewrite_in_progress.load(Ordering::SeqCst) as u8,
            db.aof_sizes.current.load(Ordering::Relaxed),
            db.aof_sizes.base.load(Ordering::Relaxed),
        );
    }
    if want("stats") {
        let _ = write!(
            out,
            "# Stats\r\ntotal_connections_received:{}\r\ntotal_commands_processed:{}\r\n\
             rejected_connections:{}\r\nexpired_keys:{}\r\nkeyspace_hits:{}\r\nkeyspace_misses:{}\r\n\
             pubsub_channels:{}\r\npubsub_patterns:{}\r\n\r\n",
            Stats::get(&stats.total_connections),
            Stats::get(&stats.total_commands),
            Stats::get(&stats.rejected_connections),
            state.expired_keys,
            state.keyspace_hits,
            state.keyspace_misses,
            state.pubsub.channels(None).len(),
            state.pubsub.pattern_count(),
        );
    }
    if want("replication") {
        let role = db
            .replication
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .role
            .clone();
        match role {
            Role::Master => {
                let _ = write!(
                    out,
                    "# Replication\r\nrole:master\r\nconnected_slaves:{}\r\n\r\n",
                    Stats::get(&stats.connected_replicas)
                );
            }
            Role::Replica { host, port } => {
                let link = if db.master_link_up.load(Ordering::SeqCst) {
                    "up"
                } else {
                    "down"
                };
                let _ = write!(
                    out,
                    "# Replication\r\nrole:slave\r\nmaster_host:{host}\r\nmaster_port:{port}\r\n\
                     master_link_status:{link}\r\nconnected_slaves:{}\r\n\r\n",
                    Stats::get(&stats.connected_replicas)
                );
            }
        }
    }
    if want("keyspace") {
        out.push_str("# Keyspace\r\n");
        if !state.is_empty() {
            let _ = write!(
                out,
                "db0:keys={},expires={},avg_ttl=0\r\n",
                state.len(),
                state.keys_with_expiry()
            );
        }
    }
    drop(state);
    Frame::Bulk(Bytes::from(out.trim_end().to_string() + "\r\n"))
}

/// Read-only configuration values, as CONFIG GET reports them.
fn config_values(db: &Db) -> Vec<(&'static str, String)> {
    let c = &db.config;
    vec![
        ("bind", c.bind.clone()),
        ("port", c.port.to_string()),
        ("maxclients", c.maxclients.to_string()),
        ("dir", c.dir.display().to_string()),
        ("dbfilename", c.dbfilename.clone()),
        ("save", c.save.to_string()),
        (
            "appendonly",
            if c.appendonly { "yes" } else { "no" }.to_string(),
        ),
        ("appendfilename", c.appendfilename.clone()),
        ("appendfsync", c.appendfsync.as_str().to_string()),
        (
            "auto-aof-rewrite-percentage",
            c.auto_aof_rewrite_percentage.to_string(),
        ),
        (
            "auto-aof-rewrite-min-size",
            c.auto_aof_rewrite_min_size.to_string(),
        ),
        ("requirepass", c.requirepass.clone().unwrap_or_default()),
        ("databases", "1".to_string()),
        (
            "replicaof",
            c.replicaof
                .as_ref()
                .map(|r| format!("{} {}", r.host, r.port))
                .unwrap_or_default(),
        ),
    ]
}

/// CONFIG GET pattern [pattern ...] | CONFIG SET (not supported) | CONFIG RESETSTAT
pub fn config(db: &Db, args: &[Bytes]) -> Result<Frame, CmdError> {
    let sub = &args[0];
    if is(sub, "get") && args.len() >= 2 {
        let mut out = Vec::new();
        for (name, value) in config_values(db) {
            if args[1..]
                .iter()
                .any(|p| glob_match(&p.to_ascii_lowercase(), name.as_bytes()))
            {
                out.push(Frame::bulk(Bytes::from_static(name.as_bytes())));
                out.push(Frame::bulk(Bytes::from(value)));
            }
        }
        Ok(Frame::Array(out))
    } else if is(sub, "set") {
        Err(CmdError::new(
            "ERR CONFIG SET is not supported: restart with the new flag instead",
        ))
    } else if is(sub, "resetstat") {
        let mut state = db.lock();
        state.keyspace_hits = 0;
        state.keyspace_misses = 0;
        state.expired_keys = 0;
        db.stats.total_commands.store(0, Ordering::Relaxed);
        db.stats.total_connections.store(0, Ordering::Relaxed);
        db.stats.rejected_connections.store(0, Ordering::Relaxed);
        Ok(Frame::ok())
    } else {
        Err(CmdError(format!(
            "ERR unknown subcommand or wrong number of arguments for '{}'",
            String::from_utf8_lossy(sub)
        )))
    }
}

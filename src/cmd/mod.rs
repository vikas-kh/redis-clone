//! Commands: the table of every supported command and the code that runs them.
//!
//! Each command has a [`CommandSpec`]: its name, its arity (number of
//! arguments, Redis-style), whether it writes data, and a handler function.
//!
//! * **Normal** commands have a handler `fn(&mut State, &[Bytes]) -> CmdResult`.
//!   They only need the keyspace, run under the lock, and can be used inside
//!   MULTI/EXEC, replayed from the AOF, and applied on replicas.
//! * **Connection** commands (`handler: None`) need the client's own state or
//!   the network (AUTH, MULTI, SUBSCRIBE, SAVE, REPLICAOF...). They are
//!   handled in `client.rs`.
//!
//! Arity follows Redis: a positive number means exactly that many words
//! (including the command name), a negative number means "at least".

pub mod hashes;
pub mod keys;
pub mod lists;
pub mod server;
pub mod sets;
pub mod strings;
pub mod zsets;

use std::collections::HashMap;
use std::sync::OnceLock;

use bytes::Bytes;

use crate::db::{Db, State};
use crate::frame::Frame;
use crate::util;

/// An error reply, e.g. `ERR syntax error` or `WRONGTYPE ...`.
#[derive(Debug, Clone, PartialEq)]
pub struct CmdError(pub String);

pub type CmdResult = Result<Frame, CmdError>;

pub type Handler = fn(&mut State, &[Bytes]) -> CmdResult;

impl CmdError {
    pub fn new(msg: impl Into<String>) -> CmdError {
        CmdError(msg.into())
    }

    pub fn wrong_type() -> CmdError {
        CmdError::new("WRONGTYPE Operation against a key holding the wrong kind of value")
    }

    pub fn not_integer() -> CmdError {
        CmdError::new("ERR value is not an integer or out of range")
    }

    pub fn not_float() -> CmdError {
        CmdError::new("ERR value is not a valid float")
    }

    pub fn syntax() -> CmdError {
        CmdError::new("ERR syntax error")
    }

    pub fn no_such_key() -> CmdError {
        CmdError::new("ERR no such key")
    }

    pub fn arity(name: &str) -> CmdError {
        CmdError(format!(
            "ERR wrong number of arguments for '{name}' command"
        ))
    }
}

impl From<CmdError> for Frame {
    fn from(e: CmdError) -> Frame {
        Frame::Error(e.0)
    }
}

pub struct CommandSpec {
    pub name: &'static str,
    pub arity: i32,
    pub write: bool,
    pub handler: Option<Handler>,
}

impl CommandSpec {
    pub fn arity_ok(&self, argc: usize) -> bool {
        if self.arity >= 0 {
            argc == self.arity as usize
        } else {
            argc >= self.arity.unsigned_abs() as usize
        }
    }
}

const R: bool = false;
const W: bool = true;

fn normal(name: &'static str, arity: i32, write: bool, handler: Handler) -> CommandSpec {
    CommandSpec {
        name,
        arity,
        write,
        handler: Some(handler),
    }
}

fn special(name: &'static str, arity: i32, write: bool) -> CommandSpec {
    CommandSpec {
        name,
        arity,
        write,
        handler: None,
    }
}

fn build_table() -> HashMap<&'static str, CommandSpec> {
    use hashes as h;
    use keys as k;
    use lists as l;
    use server as srv;
    use sets as s;
    use strings as st;
    use zsets as z;

    let specs = vec![
        // ── strings ──
        normal("get", 2, R, st::get),
        normal("set", -3, W, st::set),
        normal("setnx", 3, W, st::setnx),
        normal("setex", 4, W, st::setex),
        normal("psetex", 4, W, st::psetex),
        normal("getset", 3, W, st::getset),
        normal("getdel", 2, W, st::getdel),
        normal("getex", -2, W, st::getex),
        normal("mget", -2, R, st::mget),
        normal("mset", -3, W, st::mset),
        normal("msetnx", -3, W, st::msetnx),
        normal("append", 3, W, st::append),
        normal("strlen", 2, R, st::strlen),
        normal("incr", 2, W, st::incr),
        normal("decr", 2, W, st::decr),
        normal("incrby", 3, W, st::incrby),
        normal("decrby", 3, W, st::decrby),
        normal("incrbyfloat", 3, W, st::incrbyfloat),
        normal("getrange", 4, R, st::getrange),
        normal("substr", 4, R, st::getrange),
        normal("setrange", 4, W, st::setrange),
        // ── keys ──
        normal("del", -2, W, k::del),
        normal("unlink", -2, W, k::del),
        normal("exists", -2, R, k::exists),
        normal("type", 2, R, k::type_cmd),
        normal("rename", 3, W, k::rename),
        normal("renamenx", 3, W, k::renamenx),
        normal("copy", -3, W, k::copy),
        normal("keys", 2, R, k::keys),
        normal("scan", -2, R, k::scan),
        normal("randomkey", 1, R, k::randomkey),
        normal("dbsize", 1, R, k::dbsize),
        normal("flushdb", -1, W, k::flushall),
        normal("flushall", -1, W, k::flushall),
        normal("expire", -3, W, k::expire),
        normal("pexpire", -3, W, k::pexpire),
        normal("expireat", -3, W, k::expireat),
        normal("pexpireat", -3, W, k::pexpireat),
        normal("ttl", 2, R, k::ttl),
        normal("pttl", 2, R, k::pttl),
        normal("expiretime", 2, R, k::expiretime),
        normal("pexpiretime", 2, R, k::pexpiretime),
        normal("persist", 2, W, k::persist),
        normal("touch", -2, R, k::exists),
        // ── lists ──
        normal("lpush", -3, W, l::lpush),
        normal("rpush", -3, W, l::rpush),
        normal("lpushx", -3, W, l::lpushx),
        normal("rpushx", -3, W, l::rpushx),
        normal("lpop", -2, W, l::lpop),
        normal("rpop", -2, W, l::rpop),
        normal("llen", 2, R, l::llen),
        normal("lrange", 4, R, l::lrange),
        normal("lindex", 3, R, l::lindex),
        normal("lset", 4, W, l::lset),
        normal("lrem", 4, W, l::lrem),
        normal("ltrim", 4, W, l::ltrim),
        normal("linsert", 5, W, l::linsert),
        normal("lpos", -3, R, l::lpos),
        normal("lmove", 5, W, l::lmove),
        normal("rpoplpush", 3, W, l::rpoplpush),
        normal("blpop", -3, W, l::blpop),
        normal("brpop", -3, W, l::brpop),
        normal("blmove", 6, W, l::blmove),
        // ── hashes ──
        normal("hset", -4, W, h::hset),
        normal("hmset", -4, W, h::hmset),
        normal("hsetnx", 4, W, h::hsetnx),
        normal("hget", 3, R, h::hget),
        normal("hmget", -3, R, h::hmget),
        normal("hdel", -3, W, h::hdel),
        normal("hexists", 3, R, h::hexists),
        normal("hlen", 2, R, h::hlen),
        normal("hkeys", 2, R, h::hkeys),
        normal("hvals", 2, R, h::hvals),
        normal("hgetall", 2, R, h::hgetall),
        normal("hincrby", 4, W, h::hincrby),
        normal("hincrbyfloat", 4, W, h::hincrbyfloat),
        normal("hstrlen", 3, R, h::hstrlen),
        normal("hrandfield", -2, R, h::hrandfield),
        normal("hscan", -3, R, h::hscan),
        // ── sets ──
        normal("sadd", -3, W, s::sadd),
        normal("srem", -3, W, s::srem),
        normal("smembers", 2, R, s::smembers),
        normal("sismember", 3, R, s::sismember),
        normal("smismember", -3, R, s::smismember),
        normal("scard", 2, R, s::scard),
        normal("spop", -2, W, s::spop),
        normal("srandmember", -2, R, s::srandmember),
        normal("smove", 4, W, s::smove),
        normal("sinter", -2, R, s::sinter),
        normal("sunion", -2, R, s::sunion),
        normal("sdiff", -2, R, s::sdiff),
        normal("sintercard", -3, R, s::sintercard),
        normal("sinterstore", -3, W, s::sinterstore),
        normal("sunionstore", -3, W, s::sunionstore),
        normal("sdiffstore", -3, W, s::sdiffstore),
        normal("sscan", -3, R, s::sscan),
        // ── sorted sets ──
        normal("zadd", -4, W, z::zadd),
        normal("zincrby", 4, W, z::zincrby),
        normal("zrem", -3, W, z::zrem),
        normal("zscore", 3, R, z::zscore),
        normal("zmscore", -3, R, z::zmscore),
        normal("zcard", 2, R, z::zcard),
        normal("zcount", 4, R, z::zcount),
        normal("zrank", -3, R, z::zrank),
        normal("zrevrank", -3, R, z::zrevrank),
        normal("zrange", -4, R, z::zrange),
        normal("zrevrange", -4, R, z::zrevrange),
        normal("zrangebyscore", -4, R, z::zrangebyscore),
        normal("zrevrangebyscore", -4, R, z::zrevrangebyscore),
        normal("zrangebylex", -4, R, z::zrangebylex),
        normal("zrevrangebylex", -4, R, z::zrevrangebylex),
        normal("zlexcount", 4, R, z::zlexcount),
        normal("zpopmin", -2, W, z::zpopmin),
        normal("zpopmax", -2, W, z::zpopmax),
        normal("zremrangebyrank", 4, W, z::zremrangebyrank),
        normal("zremrangebyscore", 4, W, z::zremrangebyscore),
        normal("zunionstore", -4, W, z::zunionstore),
        normal("zinterstore", -4, W, z::zinterstore),
        normal("zscan", -3, R, z::zscan),
        // ── server (normal) ──
        normal("ping", -1, R, srv::ping),
        normal("echo", 2, R, srv::echo),
        normal("time", 1, R, srv::time),
        normal("lastsave", 1, R, srv::lastsave),
        normal("publish", 3, R, srv::publish),
        normal("pubsub", -2, R, srv::pubsub),
        normal("select", 2, R, srv::select),
        normal("command", -1, R, srv::command),
        normal("replconf", -1, R, srv::replconf),
        // ── connection-level (handled in client.rs) ──
        special("auth", -2, R),
        special("hello", -1, R),
        special("quit", -1, R),
        special("reset", 1, R),
        special("multi", 1, R),
        special("exec", 1, R),
        special("discard", 1, R),
        special("watch", -2, R),
        special("unwatch", 1, R),
        special("subscribe", -2, R),
        special("unsubscribe", -1, R),
        special("psubscribe", -2, R),
        special("punsubscribe", -1, R),
        special("client", -2, R),
        special("monitor", 1, R),
        special("info", -1, R),
        special("config", -2, R),
        special("save", 1, R),
        special("bgsave", -1, R),
        special("bgrewriteaof", 1, R),
        special("shutdown", -1, R),
        special("replicaof", 3, R),
        special("slaveof", 3, R),
        special("role", 1, R),
        special("sync", 1, R),
        special("psync", -1, R),
    ];
    specs.into_iter().map(|s| (s.name, s)).collect()
}

/// The command table (built once, on first use).
pub fn table() -> &'static HashMap<&'static str, CommandSpec> {
    static TABLE: OnceLock<HashMap<&'static str, CommandSpec>> = OnceLock::new();
    TABLE.get_or_init(build_table)
}

/// Find a command by name (case-insensitive).
pub fn lookup(name: &[u8]) -> Option<&'static CommandSpec> {
    if name.len() > 32 {
        return None;
    }
    let lower = String::from_utf8_lossy(name).to_ascii_lowercase();
    table().get(lower.as_str())
}

/// Check the name and the number of arguments.
pub fn validate(argv: &[Bytes]) -> Result<&'static CommandSpec, CmdError> {
    let spec = lookup(&argv[0]).ok_or_else(|| {
        let args: Vec<String> = argv[1..]
            .iter()
            .take(5)
            .map(|a| format!("'{}'", String::from_utf8_lossy(a)))
            .collect();
        CmdError(format!(
            "ERR unknown command '{}', with args beginning with: {}",
            String::from_utf8_lossy(&argv[0]),
            args.join(" ")
        ))
    })?;
    if !spec.arity_ok(argv.len()) {
        return Err(CmdError::arity(spec.name));
    }
    Ok(spec)
}

/// Run a normal command while the caller holds the lock.
pub fn run_locked(state: &mut State, spec: &CommandSpec, argv: &[Bytes]) -> Frame {
    let Some(handler) = spec.handler else {
        return Frame::error(format!("ERR '{}' is not allowed here", spec.name));
    };
    let reply = handler(state, &argv[1..]).unwrap_or_else(Frame::from);
    state.finish_command(argv, spec.write, reply.is_error());
    reply
}

/// Lock the database, run one normal command, and wake BLPOP waiters if needed.
pub fn execute(db: &Db, spec: &CommandSpec, argv: &[Bytes]) -> Frame {
    let (reply, pushed) = {
        let mut state = db.lock();
        let reply = run_locked(&mut state, spec, argv);
        (reply, state.take_lists_pushed())
    };
    if pushed {
        db.list_notify.notify_waiters();
    }
    reply
}

// ─────────────────────────── argument helpers ───────────────────────────

/// Case-insensitive comparison of an argument with an option name.
pub fn is(arg: &[u8], word: &str) -> bool {
    arg.eq_ignore_ascii_case(word.as_bytes())
}

pub fn arg_i64(arg: &[u8]) -> Result<i64, CmdError> {
    util::parse_i64(arg).ok_or_else(CmdError::not_integer)
}

pub fn arg_f64(arg: &[u8]) -> Result<f64, CmdError> {
    util::parse_f64(arg).ok_or_else(CmdError::not_float)
}

/// A non-negative count.
pub fn arg_count(arg: &[u8]) -> Result<usize, CmdError> {
    match util::parse_i64(arg) {
        Some(n) if n >= 0 => Ok(n as usize),
        Some(_) => Err(CmdError::new("ERR value is out of range, must be positive")),
        None => Err(CmdError::not_integer()),
    }
}

pub fn float_frame(v: f64) -> Frame {
    Frame::Bulk(Bytes::from(util::format_f64(v)))
}

pub fn bytes_of(s: &str) -> Bytes {
    Bytes::copy_from_slice(s.as_bytes())
}

/// Parse `[MATCH pattern] [COUNT n]` options for the *SCAN commands.
/// Returns (pattern, count, remaining unparsed options).
pub fn scan_options(args: &[Bytes]) -> Result<(Option<Bytes>, usize, Option<Bytes>), CmdError> {
    let mut pattern = None;
    let mut count = 10;
    let mut type_filter = None;
    let mut i = 0;
    while i < args.len() {
        if i + 1 >= args.len() {
            return Err(CmdError::syntax());
        }
        if is(&args[i], "match") {
            pattern = Some(args[i + 1].clone());
        } else if is(&args[i], "count") {
            count = arg_count(&args[i + 1])?;
            if count == 0 {
                return Err(CmdError::syntax());
            }
        } else if is(&args[i], "type") {
            type_filter = Some(args[i + 1].clone());
        } else {
            return Err(CmdError::syntax());
        }
        i += 2;
    }
    Ok((pattern, count, type_filter))
}

/// Parse a SCAN-family cursor.
pub fn arg_cursor(arg: &[u8]) -> Result<u64, CmdError> {
    std::str::from_utf8(arg)
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .ok_or_else(|| CmdError::new("ERR invalid cursor"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_command_name_is_lowercase_and_unique() {
        let t = table();
        for (name, spec) in t {
            assert_eq!(*name, spec.name);
            assert_eq!(name.to_ascii_lowercase(), *name);
            assert!(spec.arity != 0);
        }
        assert!(t.len() > 140, "only {} commands", t.len());
    }

    #[test]
    fn lookup_is_case_insensitive_and_checks_arity() {
        assert!(lookup(b"GeT").is_some());
        let argv = vec![bytes_of("get")];
        assert_eq!(validate(&argv).err(), Some(CmdError::arity("get")));
        let argv = vec![bytes_of("nope"), bytes_of("x")];
        assert!(validate(&argv)
            .err()
            .unwrap()
            .0
            .starts_with("ERR unknown command 'nope'"));
    }
}

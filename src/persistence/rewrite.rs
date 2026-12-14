//! Turn a snapshot of the keyspace into the shortest list of commands that
//! rebuilds it. Used for AOF rewriting and for the initial sync of a replica.
//!
//!   list "q" = [a, b, c] with TTL  →  RPUSH q a b c
//!                                     PEXPIREAT q 1735000000000

use bytes::Bytes;

use crate::db::{Snapshot, Value};
use crate::frame::encode_command;
use crate::util::format_f64;

/// Big collections are split into several commands of this many items.
const ITEMS_PER_COMMAND: usize = 64;

fn word(s: &'static str) -> Bytes {
    Bytes::from_static(s.as_bytes())
}

/// Commands that recreate one key.
pub fn commands_for(key: &Bytes, value: &Value, expires_at: Option<u64>) -> Vec<Vec<Bytes>> {
    let mut out = Vec::new();
    let mut batched = |name: &'static str, items: Vec<Bytes>, per_item: usize| {
        for chunk in items.chunks(ITEMS_PER_COMMAND * per_item) {
            let mut cmd = Vec::with_capacity(2 + chunk.len());
            cmd.push(word(name));
            cmd.push(key.clone());
            cmd.extend_from_slice(chunk);
            out.push(cmd);
        }
    };
    match value {
        Value::Str(s) => batched("SET", vec![s.clone()], 1),
        Value::List(list) => batched("RPUSH", list.iter().cloned().collect(), 1),
        Value::Set(set) => batched("SADD", set.iter().cloned().collect(), 1),
        Value::Hash(hash) => batched(
            "HSET",
            hash.iter()
                .flat_map(|(f, v)| [f.clone(), v.clone()])
                .collect(),
            2,
        ),
        Value::ZSet(zset) => batched(
            "ZADD",
            zset.iter()
                .flat_map(|(m, s)| [Bytes::from(format_f64(s)), m.clone()])
                .collect(),
            2,
        ),
    }
    if let Some(at) = expires_at {
        out.push(vec![
            word("PEXPIREAT"),
            key.clone(),
            Bytes::from(at.to_string()),
        ]);
    }
    out
}

/// Encode a whole snapshot as RESP commands, calling `sink` for each chunk.
pub fn encode_snapshot<E>(
    snapshot: &Snapshot,
    mut sink: impl FnMut(&[u8]) -> Result<(), E>,
) -> Result<(), E> {
    let mut buf = Vec::with_capacity(64 * 1024);
    for (key, value, expires_at) in snapshot {
        for cmd in commands_for(key, value, *expires_at) {
            encode_command(&cmd, &mut buf);
        }
        if buf.len() >= 64 * 1024 {
            sink(&buf)?;
            buf.clear();
        }
    }
    if !buf.is_empty() {
        sink(&buf)?;
    }
    Ok(())
}

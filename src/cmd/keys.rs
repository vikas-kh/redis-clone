//! Generic key commands: DEL, EXISTS, TYPE, RENAME, KEYS, SCAN, EXPIRE, TTL, ...

use bytes::Bytes;

use super::{arg_cursor, arg_i64, bytes_of, is, scan_options, CmdError, CmdResult};
use crate::db::{Expiry, State};
use crate::frame::Frame;
use crate::glob::glob_match;
use crate::util::now_ms;

pub fn del(st: &mut State, args: &[Bytes]) -> CmdResult {
    let deleted = args.iter().filter(|key| st.delete(key)).count();
    Ok(Frame::Integer(deleted as i64))
}

/// EXISTS key [key ...] — counts duplicates, like Redis. Also used for TOUCH.
pub fn exists(st: &mut State, args: &[Bytes]) -> CmdResult {
    let found = args.iter().filter(|key| st.exists(key)).count();
    Ok(Frame::Integer(found as i64))
}

pub fn type_cmd(st: &mut State, args: &[Bytes]) -> CmdResult {
    Ok(Frame::simple(st.type_of(&args[0]).unwrap_or("none")))
}

pub fn rename(st: &mut State, args: &[Bytes]) -> CmdResult {
    let entry = st.take(&args[0]).ok_or_else(CmdError::no_such_key)?;
    st.put(args[1].clone(), entry);
    Ok(Frame::ok())
}

pub fn renamenx(st: &mut State, args: &[Bytes]) -> CmdResult {
    if !st.exists(&args[0]) {
        return Err(CmdError::no_such_key());
    }
    if st.exists(&args[1]) {
        return Ok(Frame::Integer(0));
    }
    let entry = st.take(&args[0]).ok_or_else(CmdError::no_such_key)?;
    st.put(args[1].clone(), entry);
    Ok(Frame::Integer(1))
}

/// COPY source destination [REPLACE]
pub fn copy(st: &mut State, args: &[Bytes]) -> CmdResult {
    let replace = match args.len() {
        2 => false,
        3 if is(&args[2], "replace") => true,
        _ => return Err(CmdError::syntax()),
    };
    let Some(value) = st.lookup(&args[0]).cloned() else {
        return Ok(Frame::Integer(0));
    };
    if !replace && st.exists(&args[1]) {
        return Ok(Frame::Integer(0));
    }
    let expiry = st.expiry_of(&args[0]).flatten();
    st.set_value(
        args[1].clone(),
        value,
        expiry.map_or(Expiry::Clear, Expiry::At),
    );
    Ok(Frame::Integer(1))
}

pub fn keys(st: &mut State, args: &[Bytes]) -> CmdResult {
    let pattern = &args[0];
    let mut keys: Vec<Bytes> = st
        .keys()
        .into_iter()
        .filter(|k| glob_match(pattern, k))
        .collect();
    keys.sort();
    Ok(Frame::bulks(keys))
}

/// SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]
pub fn scan(st: &mut State, args: &[Bytes]) -> CmdResult {
    let cursor = arg_cursor(&args[0])?;
    let (pattern, count, type_filter) = scan_options(&args[1..])?;
    let (next, keys) = st.scan(cursor, count);
    let keys: Vec<Bytes> = keys
        .into_iter()
        .filter(|k| pattern.as_ref().is_none_or(|p| glob_match(p, k)))
        .filter(|k| {
            type_filter
                .as_ref()
                .is_none_or(|t| st.type_of(k).is_some_and(|name| is(t, name)))
        })
        .collect();
    Ok(Frame::Array(vec![
        Frame::Bulk(Bytes::from(next.to_string())),
        Frame::bulks(keys),
    ]))
}

pub fn randomkey(st: &mut State, _args: &[Bytes]) -> CmdResult {
    Ok(Frame::bulk_or_null(st.random_key()))
}

pub fn dbsize(st: &mut State, _args: &[Bytes]) -> CmdResult {
    Ok(Frame::Integer(st.len() as i64))
}

/// FLUSHALL / FLUSHDB [ASYNC|SYNC]
pub fn flushall(st: &mut State, args: &[Bytes]) -> CmdResult {
    match args {
        [] => {}
        [mode] if is(mode, "async") || is(mode, "sync") => {}
        _ => return Err(CmdError::syntax()),
    }
    st.flush_all();
    Ok(Frame::ok())
}

/// Shared logic for EXPIRE / PEXPIRE / EXPIREAT / PEXPIREAT.
/// `to_abs_ms` turns the given number into an absolute Unix time in ms.
fn expire_generic(st: &mut State, args: &[Bytes], to_abs_ms: fn(i64) -> Option<i64>) -> CmdResult {
    let key = &args[0];
    let n = arg_i64(&args[1])?;
    let at =
        to_abs_ms(n).ok_or_else(|| CmdError::new("ERR invalid expire time in 'expire' command"))?;

    let (mut nx, mut xx, mut gt, mut lt) = (false, false, false, false);
    for opt in &args[2..] {
        if is(opt, "nx") {
            nx = true;
        } else if is(opt, "xx") {
            xx = true;
        } else if is(opt, "gt") {
            gt = true;
        } else if is(opt, "lt") {
            lt = true;
        } else {
            return Err(CmdError::new(format!(
                "ERR Unsupported option {}",
                String::from_utf8_lossy(opt)
            )));
        }
    }
    if nx && (xx || gt || lt) {
        return Err(CmdError::new(
            "ERR NX and XX, GT or LT options at the same time are not compatible",
        ));
    }
    if gt && lt {
        return Err(CmdError::new(
            "ERR GT and LT options at the same time are not compatible",
        ));
    }

    let Some(current) = st.expiry_of(key) else {
        return Ok(Frame::Integer(0));
    };
    // "No TTL" behaves like an infinite TTL for GT/LT.
    let allowed = match current {
        None => !xx && !gt,
        Some(cur) => !nx && (!gt || at > cur as i64) && (!lt || at < cur as i64),
    };
    if !allowed {
        return Ok(Frame::Integer(0));
    }

    if at <= now_ms() as i64 {
        st.delete(key);
        st.rewrite_propagation(vec![vec![bytes_of("DEL"), key.clone()]]);
    } else {
        st.set_expiry(key, Some(at as u64));
        st.rewrite_propagation(vec![vec![
            bytes_of("PEXPIREAT"),
            key.clone(),
            Bytes::from(at.to_string()),
        ]]);
    }
    Ok(Frame::Integer(1))
}

pub fn expire(st: &mut State, args: &[Bytes]) -> CmdResult {
    expire_generic(st, args, |s| {
        s.checked_mul(1000)?.checked_add(now_ms() as i64)
    })
}

pub fn pexpire(st: &mut State, args: &[Bytes]) -> CmdResult {
    expire_generic(st, args, |ms| ms.checked_add(now_ms() as i64))
}

pub fn expireat(st: &mut State, args: &[Bytes]) -> CmdResult {
    expire_generic(st, args, |s| s.checked_mul(1000))
}

pub fn pexpireat(st: &mut State, args: &[Bytes]) -> CmdResult {
    expire_generic(st, args, Some)
}

/// Remaining time to live in ms: -2 = no key, -1 = no TTL.
fn ttl_ms(st: &mut State, key: &[u8]) -> i64 {
    match st.expiry_of(key) {
        None => -2,
        Some(None) => -1,
        Some(Some(at)) => at.saturating_sub(now_ms()) as i64,
    }
}

pub fn ttl(st: &mut State, args: &[Bytes]) -> CmdResult {
    let ms = ttl_ms(st, &args[0]);
    Ok(Frame::Integer(if ms < 0 { ms } else { (ms + 500) / 1000 }))
}

pub fn pttl(st: &mut State, args: &[Bytes]) -> CmdResult {
    Ok(Frame::Integer(ttl_ms(st, &args[0])))
}

pub fn expiretime(st: &mut State, args: &[Bytes]) -> CmdResult {
    Ok(Frame::Integer(match st.expiry_of(&args[0]) {
        None => -2,
        Some(None) => -1,
        Some(Some(at)) => (at / 1000) as i64,
    }))
}

pub fn pexpiretime(st: &mut State, args: &[Bytes]) -> CmdResult {
    Ok(Frame::Integer(match st.expiry_of(&args[0]) {
        None => -2,
        Some(None) => -1,
        Some(Some(at)) => at as i64,
    }))
}

pub fn persist(st: &mut State, args: &[Bytes]) -> CmdResult {
    match st.expiry_of(&args[0]) {
        Some(Some(_)) => {
            st.set_expiry(&args[0], None);
            Ok(Frame::Integer(1))
        }
        _ => Ok(Frame::Integer(0)),
    }
}

/// Used by HSCAN/SSCAN/ZSCAN: we return all matching items in one call
/// (cursor "0"), which the SCAN contract allows.
pub fn scan_all(
    items: Vec<Frame>,
    keys_for_match: Vec<Bytes>,
    args: &[Bytes],
    pairs: bool,
) -> CmdResult {
    arg_cursor(&args[1])?;
    let (pattern, _count, type_filter) = scan_options(&args[2..])?;
    if type_filter.is_some() {
        return Err(CmdError::syntax());
    }
    let mut out = Vec::new();
    let step = if pairs { 2 } else { 1 };
    for (i, key) in keys_for_match.iter().enumerate() {
        if pattern.as_ref().is_none_or(|p| glob_match(p, key)) {
            out.extend_from_slice(&items[i * step..i * step + step]);
        }
    }
    Ok(Frame::Array(vec![Frame::text("0"), Frame::Array(out)]))
}

/// Helper so other modules can check that a value has the expected type.
pub fn check_type(st: &mut State, key: &[u8], expected: &str) -> Result<bool, CmdError> {
    match st.lookup(key) {
        None => Ok(false),
        Some(v) if v.type_name() == expected => Ok(true),
        Some(_) => Err(CmdError::wrong_type()),
    }
}

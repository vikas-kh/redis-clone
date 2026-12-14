//! String commands: GET, SET, INCR, APPEND, ...
//!
//! A string value is any sequence of bytes (text, numbers, or binary data).
//! Numbers are stored as their decimal text, e.g. INCR turns "41" into "42".

use bytes::{Bytes, BytesMut};

use super::{arg_f64, arg_i64, bytes_of, float_frame, is, CmdError, CmdResult};
use crate::db::{Expiry, State, Value};
use crate::frame::Frame;
use crate::util::{format_f64, normalize_range, now_ms, parse_f64, parse_i64};

/// Largest string we allow (same as Redis: 512 MB).
const MAX_STRING_LEN: usize = 512 * 1024 * 1024;

pub fn get(st: &mut State, args: &[Bytes]) -> CmdResult {
    Ok(Frame::bulk_or_null(st.read_str(&args[0])?))
}

/// Parse one expiry option (EX/PX/EXAT/PXAT + number) into an absolute ms time.
fn parse_expiry(option: &[u8], value: &[u8], command: &str) -> Result<u64, CmdError> {
    let n = arg_i64(value)?;
    let invalid = || CmdError(format!("ERR invalid expire time in '{command}' command"));
    if n <= 0 {
        return Err(invalid());
    }
    let n = n as u64;
    let now = now_ms();
    let at = if is(option, "ex") {
        n.checked_mul(1000).and_then(|ms| ms.checked_add(now))
    } else if is(option, "px") {
        n.checked_add(now)
    } else if is(option, "exat") {
        n.checked_mul(1000)
    } else {
        Some(n) // pxat
    };
    at.filter(|&t| t < i64::MAX as u64).ok_or_else(invalid)
}

fn is_expiry_option(arg: &[u8]) -> bool {
    is(arg, "ex") || is(arg, "px") || is(arg, "exat") || is(arg, "pxat")
}

/// SET key value [NX|XX] [GET] [EX s|PX ms|EXAT ts|PXAT ms|KEEPTTL]
pub fn set(st: &mut State, args: &[Bytes]) -> CmdResult {
    let (key, value) = (&args[0], &args[1]);
    let (mut nx, mut xx, mut get_old) = (false, false, false);
    let mut expiry = Expiry::Clear;
    let mut expiry_given = false;

    let mut i = 2;
    while i < args.len() {
        let opt = &args[i];
        if is(opt, "nx") && !xx {
            nx = true;
        } else if is(opt, "xx") && !nx {
            xx = true;
        } else if is(opt, "get") {
            get_old = true;
        } else if is(opt, "keepttl") && !expiry_given {
            expiry = Expiry::Keep;
            expiry_given = true;
        } else if is_expiry_option(opt) && !expiry_given && i + 1 < args.len() {
            expiry = Expiry::At(parse_expiry(opt, &args[i + 1], "set")?);
            expiry_given = true;
            i += 1;
        } else {
            return Err(CmdError::syntax());
        }
        i += 1;
    }

    let old = if get_old { st.read_str(key)? } else { None };
    let exists = st.exists(key);
    let old_reply = || Frame::bulk_or_null(old.clone());
    if (nx && exists) || (xx && !exists) {
        return Ok(if get_old { old_reply() } else { Frame::Null });
    }

    st.set_value(key.clone(), Value::Str(value.clone()), expiry);
    if let Expiry::At(at) = expiry {
        // Store an absolute time in the AOF so replaying it later is correct.
        st.rewrite_propagation(vec![vec![
            bytes_of("SET"),
            key.clone(),
            value.clone(),
            bytes_of("PXAT"),
            Bytes::from(at.to_string()),
        ]]);
    }
    Ok(if get_old { old_reply() } else { Frame::ok() })
}

pub fn setnx(st: &mut State, args: &[Bytes]) -> CmdResult {
    if st.exists(&args[0]) {
        return Ok(Frame::Integer(0));
    }
    st.set_value(args[0].clone(), Value::Str(args[1].clone()), Expiry::Clear);
    Ok(Frame::Integer(1))
}

fn set_with_ttl(st: &mut State, args: &[Bytes], option: &str, command: &str) -> CmdResult {
    let at = parse_expiry(option.as_bytes(), &args[1], command)?;
    st.set_value(args[0].clone(), Value::Str(args[2].clone()), Expiry::At(at));
    st.rewrite_propagation(vec![vec![
        bytes_of("SET"),
        args[0].clone(),
        args[2].clone(),
        bytes_of("PXAT"),
        Bytes::from(at.to_string()),
    ]]);
    Ok(Frame::ok())
}

/// SETEX key seconds value
pub fn setex(st: &mut State, args: &[Bytes]) -> CmdResult {
    set_with_ttl(st, args, "ex", "setex")
}

/// PSETEX key milliseconds value
pub fn psetex(st: &mut State, args: &[Bytes]) -> CmdResult {
    set_with_ttl(st, args, "px", "psetex")
}

pub fn getset(st: &mut State, args: &[Bytes]) -> CmdResult {
    let old = st.read_str(&args[0])?;
    st.set_value(args[0].clone(), Value::Str(args[1].clone()), Expiry::Clear);
    Ok(Frame::bulk_or_null(old))
}

pub fn getdel(st: &mut State, args: &[Bytes]) -> CmdResult {
    let old = st.read_str(&args[0])?;
    if old.is_some() {
        st.delete(&args[0]);
    }
    Ok(Frame::bulk_or_null(old))
}

/// GETEX key [EX s|PX ms|EXAT ts|PXAT ms|PERSIST]
pub fn getex(st: &mut State, args: &[Bytes]) -> CmdResult {
    let key = &args[0];
    let change = match args.len() {
        1 => None,
        2 if is(&args[1], "persist") => Some(None),
        3 if is_expiry_option(&args[1]) => Some(Some(parse_expiry(&args[1], &args[2], "getex")?)),
        _ => return Err(CmdError::syntax()),
    };
    let value = st.read_str(key)?;
    if value.is_some() {
        match change {
            Some(Some(at)) => {
                st.set_expiry(key, Some(at));
                st.rewrite_propagation(vec![vec![
                    bytes_of("PEXPIREAT"),
                    key.clone(),
                    Bytes::from(at.to_string()),
                ]]);
            }
            Some(None) if st.expiry_of(key).flatten().is_some() => {
                st.set_expiry(key, None);
                st.rewrite_propagation(vec![vec![bytes_of("PERSIST"), key.clone()]]);
            }
            Some(None) => {}
            None => {}
        }
    }
    Ok(Frame::bulk_or_null(value))
}

pub fn mget(st: &mut State, args: &[Bytes]) -> CmdResult {
    let values = args
        .iter()
        .map(|key| match st.lookup(key) {
            Some(Value::Str(s)) => Frame::Bulk(s.clone()),
            _ => Frame::Null, // missing or not a string
        })
        .collect();
    Ok(Frame::Array(values))
}

pub fn mset(st: &mut State, args: &[Bytes]) -> CmdResult {
    if !args.len().is_multiple_of(2) {
        return Err(CmdError::arity("mset"));
    }
    for pair in args.chunks(2) {
        st.set_value(pair[0].clone(), Value::Str(pair[1].clone()), Expiry::Clear);
    }
    Ok(Frame::ok())
}

pub fn msetnx(st: &mut State, args: &[Bytes]) -> CmdResult {
    if !args.len().is_multiple_of(2) {
        return Err(CmdError::arity("msetnx"));
    }
    if args.chunks(2).any(|pair| st.exists(&pair[0])) {
        return Ok(Frame::Integer(0));
    }
    for pair in args.chunks(2) {
        st.set_value(pair[0].clone(), Value::Str(pair[1].clone()), Expiry::Clear);
    }
    Ok(Frame::Integer(1))
}

pub fn append(st: &mut State, args: &[Bytes]) -> CmdResult {
    let old = st.read_str(&args[0])?.unwrap_or_default();
    if old.len() + args[1].len() > MAX_STRING_LEN {
        return Err(CmdError::new(
            "ERR string exceeds maximum allowed size (proto-max-bulk-len)",
        ));
    }
    let mut new = BytesMut::with_capacity(old.len() + args[1].len());
    new.extend_from_slice(&old);
    new.extend_from_slice(&args[1]);
    let len = new.len();
    st.set_value(args[0].clone(), Value::Str(new.freeze()), Expiry::Keep);
    Ok(Frame::Integer(len as i64))
}

pub fn strlen(st: &mut State, args: &[Bytes]) -> CmdResult {
    Ok(Frame::Integer(
        st.read_str(&args[0])?.map_or(0, |s| s.len()) as i64,
    ))
}

fn incr_by(st: &mut State, key: &Bytes, delta: i64) -> CmdResult {
    let current = match st.read_str(key)? {
        Some(s) => parse_i64(&s).ok_or_else(CmdError::not_integer)?,
        None => 0,
    };
    let new = current
        .checked_add(delta)
        .ok_or_else(|| CmdError::new("ERR increment or decrement would overflow"))?;
    st.set_value(
        key.clone(),
        Value::Str(Bytes::from(new.to_string())),
        Expiry::Keep,
    );
    Ok(Frame::Integer(new))
}

pub fn incr(st: &mut State, args: &[Bytes]) -> CmdResult {
    incr_by(st, &args[0], 1)
}

pub fn decr(st: &mut State, args: &[Bytes]) -> CmdResult {
    incr_by(st, &args[0], -1)
}

pub fn incrby(st: &mut State, args: &[Bytes]) -> CmdResult {
    incr_by(st, &args[0], arg_i64(&args[1])?)
}

pub fn decrby(st: &mut State, args: &[Bytes]) -> CmdResult {
    let delta = arg_i64(&args[1])?;
    let delta = delta
        .checked_neg()
        .ok_or_else(|| CmdError::new("ERR decrement would overflow"))?;
    incr_by(st, &args[0], delta)
}

pub fn incrbyfloat(st: &mut State, args: &[Bytes]) -> CmdResult {
    let key = &args[0];
    let delta = arg_f64(&args[1])?;
    let current = match st.read_str(key)? {
        Some(s) => parse_f64(&s).ok_or_else(CmdError::not_float)?,
        None => 0.0,
    };
    let new = current + delta;
    if !new.is_finite() {
        return Err(CmdError::new("ERR increment would produce NaN or Infinity"));
    }
    let text = Bytes::from(format_f64(new));
    st.set_value(key.clone(), Value::Str(text.clone()), Expiry::Keep);
    // Float math may differ slightly between machines: store the exact result.
    st.rewrite_propagation(vec![vec![
        bytes_of("SET"),
        key.clone(),
        text,
        bytes_of("KEEPTTL"),
    ]]);
    Ok(float_frame(new))
}

/// GETRANGE key start end (inclusive, negative = from the end)
pub fn getrange(st: &mut State, args: &[Bytes]) -> CmdResult {
    let (start, end) = (arg_i64(&args[1])?, arg_i64(&args[2])?);
    let value = st.read_str(&args[0])?.unwrap_or_default();
    // Redis quirk: a negative start with a negative end beyond the start is empty.
    if start < 0 && end < 0 && start > end {
        return Ok(Frame::Bulk(Bytes::new()));
    }
    Ok(match normalize_range(start, end, value.len()) {
        Some((s, e)) => Frame::Bulk(value.slice(s..=e)),
        None => Frame::Bulk(Bytes::new()),
    })
}

/// SETRANGE key offset value
pub fn setrange(st: &mut State, args: &[Bytes]) -> CmdResult {
    let key = &args[0];
    let offset = arg_i64(&args[1])?;
    if offset < 0 {
        return Err(CmdError::new("ERR offset is out of range"));
    }
    let offset = offset as usize;
    let patch = &args[2];
    let old = st.read_str(key)?;
    if patch.is_empty() {
        return Ok(Frame::Integer(old.map_or(0, |s| s.len()) as i64));
    }
    if offset + patch.len() > MAX_STRING_LEN {
        return Err(CmdError::new(
            "ERR string exceeds maximum allowed size (proto-max-bulk-len)",
        ));
    }
    let mut new = BytesMut::from(&old.unwrap_or_default()[..]);
    if new.len() < offset + patch.len() {
        new.resize(offset + patch.len(), 0);
    }
    new[offset..offset + patch.len()].copy_from_slice(patch);
    let len = new.len();
    st.set_value(key.clone(), Value::Str(new.freeze()), Expiry::Keep);
    Ok(Frame::Integer(len as i64))
}

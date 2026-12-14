//! Hash commands. A hash is a map of field → value inside one key,
//! like a small object: `HSET user:1 name vikas age 30`.

use bytes::Bytes;

use super::keys::scan_all;
use super::{arg_f64, arg_i64, bytes_of, float_frame, is, CmdError, CmdResult};
use crate::db::State;
use crate::frame::Frame;
use crate::util::{format_f64, parse_f64, parse_i64, random_below};

/// HSET key field value [field value ...] → number of NEW fields.
pub fn hset(st: &mut State, args: &[Bytes]) -> CmdResult {
    if args.len() % 2 != 1 {
        return Err(CmdError::arity("hset"));
    }
    let hash = st.hash_or_create(&args[0])?;
    let added = args[1..]
        .chunks(2)
        .filter(|pair| hash.insert(pair[0].clone(), pair[1].clone()).is_none())
        .count();
    Ok(Frame::Integer(added as i64))
}

pub fn hmset(st: &mut State, args: &[Bytes]) -> CmdResult {
    if args.len() % 2 != 1 {
        return Err(CmdError::arity("hmset"));
    }
    hset(st, args)?;
    Ok(Frame::ok())
}

pub fn hsetnx(st: &mut State, args: &[Bytes]) -> CmdResult {
    if st
        .read_hash(&args[0])?
        .is_some_and(|h| h.contains_key(&args[1]))
    {
        return Ok(Frame::Integer(0));
    }
    st.hash_or_create(&args[0])?
        .insert(args[1].clone(), args[2].clone());
    Ok(Frame::Integer(1))
}

pub fn hget(st: &mut State, args: &[Bytes]) -> CmdResult {
    let value = st
        .read_hash(&args[0])?
        .and_then(|h| h.get(&args[1]).cloned());
    Ok(Frame::bulk_or_null(value))
}

pub fn hmget(st: &mut State, args: &[Bytes]) -> CmdResult {
    let hash = st.read_hash(&args[0])?;
    Ok(Frame::Array(
        args[1..]
            .iter()
            .map(|f| Frame::bulk_or_null(hash.and_then(|h| h.get(f).cloned())))
            .collect(),
    ))
}

pub fn hdel(st: &mut State, args: &[Bytes]) -> CmdResult {
    let Some(hash) = st.write_hash(&args[0])? else {
        return Ok(Frame::Integer(0));
    };
    let removed = args[1..]
        .iter()
        .filter(|f| hash.remove(*f).is_some())
        .count();
    Ok(Frame::Integer(removed as i64))
}

pub fn hexists(st: &mut State, args: &[Bytes]) -> CmdResult {
    let found = st
        .read_hash(&args[0])?
        .is_some_and(|h| h.contains_key(&args[1]));
    Ok(Frame::Integer(found as i64))
}

pub fn hlen(st: &mut State, args: &[Bytes]) -> CmdResult {
    Ok(Frame::Integer(
        st.read_hash(&args[0])?.map_or(0, |h| h.len()) as i64,
    ))
}

pub fn hkeys(st: &mut State, args: &[Bytes]) -> CmdResult {
    let keys = st
        .read_hash(&args[0])?
        .map(|h| h.keys().cloned().collect())
        .unwrap_or_default();
    Ok(Frame::bulks::<Vec<Bytes>>(keys))
}

pub fn hvals(st: &mut State, args: &[Bytes]) -> CmdResult {
    let vals = st
        .read_hash(&args[0])?
        .map(|h| h.values().cloned().collect())
        .unwrap_or_default();
    Ok(Frame::bulks::<Vec<Bytes>>(vals))
}

pub fn hgetall(st: &mut State, args: &[Bytes]) -> CmdResult {
    let mut out = Vec::new();
    if let Some(hash) = st.read_hash(&args[0])? {
        for (field, value) in hash {
            out.push(Frame::Bulk(field.clone()));
            out.push(Frame::Bulk(value.clone()));
        }
    }
    Ok(Frame::Array(out))
}

pub fn hincrby(st: &mut State, args: &[Bytes]) -> CmdResult {
    let delta = arg_i64(&args[2])?;
    let hash = st.hash_or_create(&args[0])?;
    let current = match hash.get(&args[1]) {
        Some(v) => parse_i64(v).ok_or_else(|| CmdError::new("ERR hash value is not an integer"))?,
        None => 0,
    };
    let new = current
        .checked_add(delta)
        .ok_or_else(|| CmdError::new("ERR increment or decrement would overflow"))?;
    hash.insert(args[1].clone(), Bytes::from(new.to_string()));
    Ok(Frame::Integer(new))
}

pub fn hincrbyfloat(st: &mut State, args: &[Bytes]) -> CmdResult {
    let delta = arg_f64(&args[2])?;
    let hash = st.hash_or_create(&args[0])?;
    let current = match hash.get(&args[1]) {
        Some(v) => parse_f64(v).ok_or_else(|| CmdError::new("ERR hash value is not a float"))?,
        None => 0.0,
    };
    let new = current + delta;
    if !new.is_finite() {
        return Err(CmdError::new("ERR increment would produce NaN or Infinity"));
    }
    let text = Bytes::from(format_f64(new));
    hash.insert(args[1].clone(), text.clone());
    st.rewrite_propagation(vec![vec![
        bytes_of("HSET"),
        args[0].clone(),
        args[1].clone(),
        text,
    ]]);
    Ok(float_frame(new))
}

pub fn hstrlen(st: &mut State, args: &[Bytes]) -> CmdResult {
    let len = st
        .read_hash(&args[0])?
        .and_then(|h| h.get(&args[1]))
        .map_or(0, |v| v.len());
    Ok(Frame::Integer(len as i64))
}

/// HRANDFIELD key [count [WITHVALUES]]
pub fn hrandfield(st: &mut State, args: &[Bytes]) -> CmdResult {
    let (count, with_values) = match args.len() {
        1 => (None, false),
        2 => (Some(arg_i64(&args[1])?), false),
        3 if is(&args[2], "withvalues") => (Some(arg_i64(&args[1])?), true),
        _ => return Err(CmdError::syntax()),
    };
    let Some(hash) = st.read_hash(&args[0])? else {
        return Ok(if count.is_some() {
            Frame::Array(vec![])
        } else {
            Frame::Null
        });
    };
    let entries: Vec<(&Bytes, &Bytes)> = hash.iter().collect();
    let picked: Vec<(&Bytes, &Bytes)> = match count {
        None => return Ok(Frame::Bulk(entries[random_below(entries.len())].0.clone())),
        // Negative count: may repeat fields.
        Some(n) if n < 0 => (0..n.unsigned_abs())
            .map(|_| entries[random_below(entries.len())])
            .collect(),
        Some(n) => {
            let mut all = entries;
            let n = (n as usize).min(all.len());
            for i in 0..n {
                let j = i + random_below(all.len() - i);
                all.swap(i, j);
            }
            all.truncate(n);
            all
        }
    };
    let mut out = Vec::new();
    for (field, value) in picked {
        out.push(Frame::Bulk(field.clone()));
        if with_values {
            out.push(Frame::Bulk(value.clone()));
        }
    }
    Ok(Frame::Array(out))
}

/// HSCAN key cursor [MATCH pattern] [COUNT count]
pub fn hscan(st: &mut State, args: &[Bytes]) -> CmdResult {
    let mut items = Vec::new();
    let mut keys = Vec::new();
    if let Some(hash) = st.read_hash(&args[0])? {
        for (field, value) in hash {
            items.push(Frame::Bulk(field.clone()));
            items.push(Frame::Bulk(value.clone()));
            keys.push(field.clone());
        }
    }
    scan_all(items, keys, args, true)
}

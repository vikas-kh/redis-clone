//! Set commands. A set is an unordered collection of unique members.

use std::collections::HashSet;

use bytes::Bytes;

use super::keys::{check_type, scan_all};
use super::{arg_count, arg_i64, bytes_of, is, CmdError, CmdResult};
use crate::db::{Expiry, State, Value};
use crate::frame::Frame;
use crate::util::random_below;

pub fn sadd(st: &mut State, args: &[Bytes]) -> CmdResult {
    let set = st.set_or_create(&args[0])?;
    let added = args[1..]
        .iter()
        .filter(|m| set.insert((*m).clone()))
        .count();
    Ok(Frame::Integer(added as i64))
}

pub fn srem(st: &mut State, args: &[Bytes]) -> CmdResult {
    let Some(set) = st.write_set(&args[0])? else {
        return Ok(Frame::Integer(0));
    };
    let removed = args[1..].iter().filter(|m| set.remove(*m)).count();
    Ok(Frame::Integer(removed as i64))
}

pub fn smembers(st: &mut State, args: &[Bytes]) -> CmdResult {
    let mut members: Vec<Bytes> = st
        .read_set(&args[0])?
        .map(|s| s.iter().cloned().collect())
        .unwrap_or_default();
    members.sort();
    Ok(Frame::bulks(members))
}

pub fn sismember(st: &mut State, args: &[Bytes]) -> CmdResult {
    let found = st.read_set(&args[0])?.is_some_and(|s| s.contains(&args[1]));
    Ok(Frame::Integer(found as i64))
}

pub fn smismember(st: &mut State, args: &[Bytes]) -> CmdResult {
    let set = st.read_set(&args[0])?;
    Ok(Frame::Array(
        args[1..]
            .iter()
            .map(|m| Frame::Integer(set.is_some_and(|s| s.contains(m)) as i64))
            .collect(),
    ))
}

pub fn scard(st: &mut State, args: &[Bytes]) -> CmdResult {
    Ok(Frame::Integer(
        st.read_set(&args[0])?.map_or(0, |s| s.len()) as i64,
    ))
}

/// Pick `n` distinct random members.
fn sample(set: &HashSet<Bytes>, n: usize) -> Vec<Bytes> {
    let mut all: Vec<&Bytes> = set.iter().collect();
    let n = n.min(all.len());
    for i in 0..n {
        let j = i + random_below(all.len() - i);
        all.swap(i, j);
    }
    all.into_iter().take(n).cloned().collect()
}

/// SPOP key [count]
pub fn spop(st: &mut State, args: &[Bytes]) -> CmdResult {
    let count = match args.len() {
        1 => None,
        2 => Some(arg_count(&args[1])?),
        _ => return Err(CmdError::syntax()),
    };
    let Some(set) = st.write_set(&args[0])? else {
        return Ok(if count.is_some() {
            Frame::Array(vec![])
        } else {
            Frame::Null
        });
    };
    let popped = sample(set, count.unwrap_or(1));
    for m in &popped {
        set.remove(m);
    }
    // Random choices must not be re-made on replay: store exactly what was removed.
    if !popped.is_empty() {
        let mut command = vec![bytes_of("SREM"), args[0].clone()];
        command.extend(popped.iter().cloned());
        st.rewrite_propagation(vec![command]);
    }
    Ok(match count {
        None => Frame::bulk_or_null(popped.into_iter().next()),
        Some(_) => Frame::bulks(popped),
    })
}

/// SRANDMEMBER key [count] — negative count may return duplicates.
pub fn srandmember(st: &mut State, args: &[Bytes]) -> CmdResult {
    let count = match args.len() {
        1 => None,
        2 => Some(arg_i64(&args[1])?),
        _ => return Err(CmdError::syntax()),
    };
    let Some(set) = st.read_set(&args[0])? else {
        return Ok(if count.is_some() {
            Frame::Array(vec![])
        } else {
            Frame::Null
        });
    };
    Ok(match count {
        None => Frame::bulk_or_null(sample(set, 1).into_iter().next()),
        Some(n) if n >= 0 => Frame::bulks(sample(set, n as usize)),
        Some(n) => {
            let all: Vec<&Bytes> = set.iter().collect();
            Frame::bulks((0..n.unsigned_abs()).map(|_| all[random_below(all.len())].clone()))
        }
    })
}

/// SMOVE source destination member
pub fn smove(st: &mut State, args: &[Bytes]) -> CmdResult {
    let (src, dst, member) = (&args[0], &args[1], &args[2]);
    if !check_type(st, src, "set")? {
        return Ok(Frame::Integer(0));
    }
    check_type(st, dst, "set")?;
    let removed = st.write_set(src)?.is_some_and(|s| s.remove(member));
    if !removed {
        return Ok(Frame::Integer(0));
    }
    st.set_or_create(dst)?.insert(member.clone());
    Ok(Frame::Integer(1))
}

/// Load several sets (missing keys are empty sets).
fn load_sets(st: &mut State, keys: &[Bytes]) -> Result<Vec<HashSet<Bytes>>, CmdError> {
    keys.iter()
        .map(|k| Ok(st.read_set(k)?.cloned().unwrap_or_default()))
        .collect()
}

fn intersect(sets: Vec<HashSet<Bytes>>) -> HashSet<Bytes> {
    let mut sets = sets;
    sets.sort_by_key(|s| s.len()); // start from the smallest: fewer checks
    let mut iter = sets.into_iter();
    let first = iter.next().unwrap_or_default();
    let rest: Vec<HashSet<Bytes>> = iter.collect();
    first
        .into_iter()
        .filter(|m| rest.iter().all(|s| s.contains(m)))
        .collect()
}

fn union(sets: Vec<HashSet<Bytes>>) -> HashSet<Bytes> {
    sets.into_iter().flatten().collect()
}

fn difference(sets: Vec<HashSet<Bytes>>) -> HashSet<Bytes> {
    let mut iter = sets.into_iter();
    let first = iter.next().unwrap_or_default();
    let rest: Vec<HashSet<Bytes>> = iter.collect();
    first
        .into_iter()
        .filter(|m| !rest.iter().any(|s| s.contains(m)))
        .collect()
}

fn sorted(set: HashSet<Bytes>) -> Frame {
    let mut v: Vec<Bytes> = set.into_iter().collect();
    v.sort();
    Frame::bulks(v)
}

pub fn sinter(st: &mut State, args: &[Bytes]) -> CmdResult {
    Ok(sorted(intersect(load_sets(st, args)?)))
}

pub fn sunion(st: &mut State, args: &[Bytes]) -> CmdResult {
    Ok(sorted(union(load_sets(st, args)?)))
}

pub fn sdiff(st: &mut State, args: &[Bytes]) -> CmdResult {
    Ok(sorted(difference(load_sets(st, args)?)))
}

/// SINTERCARD numkeys key [key ...] [LIMIT limit]
pub fn sintercard(st: &mut State, args: &[Bytes]) -> CmdResult {
    let numkeys = arg_count(&args[0])?;
    if numkeys == 0 {
        return Err(CmdError::new("ERR numkeys should be greater than 0"));
    }
    if args.len() < 1 + numkeys {
        return Err(CmdError::new(
            "ERR Number of keys can't be greater than number of args",
        ));
    }
    let keys = &args[1..1 + numkeys];
    let limit = match &args[1 + numkeys..] {
        [] => 0,
        [opt, n] if is(opt, "limit") => arg_count(n)?,
        _ => return Err(CmdError::syntax()),
    };
    let n = intersect(load_sets(st, keys)?).len();
    Ok(Frame::Integer(
        if limit > 0 { n.min(limit) } else { n } as i64
    ))
}

fn store(st: &mut State, dst: &Bytes, result: HashSet<Bytes>) -> CmdResult {
    let len = result.len();
    if result.is_empty() {
        st.delete(dst);
    } else {
        st.set_value(dst.clone(), Value::Set(result), Expiry::Clear);
    }
    Ok(Frame::Integer(len as i64))
}

pub fn sinterstore(st: &mut State, args: &[Bytes]) -> CmdResult {
    let result = intersect(load_sets(st, &args[1..])?);
    store(st, &args[0], result)
}

pub fn sunionstore(st: &mut State, args: &[Bytes]) -> CmdResult {
    let result = union(load_sets(st, &args[1..])?);
    store(st, &args[0], result)
}

pub fn sdiffstore(st: &mut State, args: &[Bytes]) -> CmdResult {
    let result = difference(load_sets(st, &args[1..])?);
    store(st, &args[0], result)
}

/// SSCAN key cursor [MATCH pattern] [COUNT count]
pub fn sscan(st: &mut State, args: &[Bytes]) -> CmdResult {
    let mut members: Vec<Bytes> = st
        .read_set(&args[0])?
        .map(|s| s.iter().cloned().collect())
        .unwrap_or_default();
    members.sort();
    let items = members.iter().cloned().map(Frame::Bulk).collect();
    scan_all(items, members, args, false)
}

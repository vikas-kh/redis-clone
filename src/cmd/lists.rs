//! List commands. A list is a `VecDeque<Bytes>`: O(1) push/pop at both ends.
//!
//! BLPOP/BRPOP/BLMOVE here are the *non-blocking* core: they pop if data is
//! available and return a null reply otherwise. `client.rs` turns that into
//! real blocking by waiting for a push notification and retrying.

use std::collections::VecDeque;

use bytes::Bytes;

use super::keys::check_type;
use super::{arg_count, arg_f64, arg_i64, bytes_of, is, CmdError, CmdResult};
use crate::db::State;
use crate::frame::Frame;
use crate::util::normalize_range;

#[derive(Clone, Copy, PartialEq)]
enum End {
    Left,
    Right,
}

fn parse_end(arg: &[u8]) -> Result<End, CmdError> {
    if is(arg, "left") {
        Ok(End::Left)
    } else if is(arg, "right") {
        Ok(End::Right)
    } else {
        Err(CmdError::syntax())
    }
}

fn push(list: &mut VecDeque<Bytes>, end: End, value: Bytes) {
    match end {
        End::Left => list.push_front(value),
        End::Right => list.push_back(value),
    }
}

fn pop(list: &mut VecDeque<Bytes>, end: End) -> Option<Bytes> {
    match end {
        End::Left => list.pop_front(),
        End::Right => list.pop_back(),
    }
}

fn push_generic(st: &mut State, args: &[Bytes], end: End, only_if_exists: bool) -> CmdResult {
    let key = &args[0];
    let list = if only_if_exists {
        match st.write_list(key)? {
            Some(list) => list,
            None => return Ok(Frame::Integer(0)),
        }
    } else {
        st.list_or_create(key)?
    };
    for value in &args[1..] {
        push(list, end, value.clone());
    }
    let len = list.len();
    st.notify_list_push();
    Ok(Frame::Integer(len as i64))
}

pub fn lpush(st: &mut State, args: &[Bytes]) -> CmdResult {
    push_generic(st, args, End::Left, false)
}

pub fn rpush(st: &mut State, args: &[Bytes]) -> CmdResult {
    push_generic(st, args, End::Right, false)
}

pub fn lpushx(st: &mut State, args: &[Bytes]) -> CmdResult {
    push_generic(st, args, End::Left, true)
}

pub fn rpushx(st: &mut State, args: &[Bytes]) -> CmdResult {
    push_generic(st, args, End::Right, true)
}

/// LPOP/RPOP key [count]
fn pop_generic(st: &mut State, args: &[Bytes], end: End) -> CmdResult {
    let count = match args.len() {
        1 => None,
        2 => Some(arg_count(&args[1])?),
        _ => return Err(CmdError::syntax()),
    };
    let Some(list) = st.write_list(&args[0])? else {
        return Ok(if count.is_some() {
            Frame::NullArray
        } else {
            Frame::Null
        });
    };
    Ok(match count {
        None => Frame::bulk_or_null(pop(list, end)),
        Some(n) => {
            let mut out = Vec::with_capacity(n.min(list.len()));
            while out.len() < n {
                match pop(list, end) {
                    Some(v) => out.push(v),
                    None => break,
                }
            }
            Frame::bulks(out)
        }
    })
}

pub fn lpop(st: &mut State, args: &[Bytes]) -> CmdResult {
    pop_generic(st, args, End::Left)
}

pub fn rpop(st: &mut State, args: &[Bytes]) -> CmdResult {
    pop_generic(st, args, End::Right)
}

pub fn llen(st: &mut State, args: &[Bytes]) -> CmdResult {
    Ok(Frame::Integer(
        st.read_list(&args[0])?.map_or(0, |l| l.len()) as i64,
    ))
}

pub fn lrange(st: &mut State, args: &[Bytes]) -> CmdResult {
    let (start, stop) = (arg_i64(&args[1])?, arg_i64(&args[2])?);
    let Some(list) = st.read_list(&args[0])? else {
        return Ok(Frame::Array(vec![]));
    };
    Ok(match normalize_range(start, stop, list.len()) {
        Some((s, e)) => Frame::bulks(list.range(s..=e).cloned()),
        None => Frame::Array(vec![]),
    })
}

/// Turn a possibly negative index into a position, if in range.
fn index(idx: i64, len: usize) -> Option<usize> {
    let i = if idx < 0 { len as i64 + idx } else { idx };
    (0..len as i64).contains(&i).then_some(i as usize)
}

pub fn lindex(st: &mut State, args: &[Bytes]) -> CmdResult {
    let idx = arg_i64(&args[1])?;
    let Some(list) = st.read_list(&args[0])? else {
        return Ok(Frame::Null);
    };
    Ok(Frame::bulk_or_null(
        index(idx, list.len()).map(|i| list[i].clone()),
    ))
}

pub fn lset(st: &mut State, args: &[Bytes]) -> CmdResult {
    let idx = arg_i64(&args[1])?;
    let list = st.write_list(&args[0])?.ok_or_else(CmdError::no_such_key)?;
    let i = index(idx, list.len()).ok_or_else(|| CmdError::new("ERR index out of range"))?;
    list[i] = args[2].clone();
    Ok(Frame::ok())
}

/// LREM key count element: count > 0 from head, < 0 from tail, 0 = all.
pub fn lrem(st: &mut State, args: &[Bytes]) -> CmdResult {
    let count = arg_i64(&args[1])?;
    let target = &args[2];
    if !check_type(st, &args[0], "list")? {
        return Ok(Frame::Integer(0));
    }
    let list = st.write_list(&args[0])?.expect("checked above");
    let limit = if count == 0 {
        usize::MAX
    } else {
        count.unsigned_abs() as usize
    };
    let mut removed = 0;
    if count >= 0 {
        let mut i = 0;
        while i < list.len() && removed < limit {
            if list[i] == target {
                list.remove(i);
                removed += 1;
            } else {
                i += 1;
            }
        }
    } else {
        let mut i = list.len();
        while i > 0 && removed < limit {
            i -= 1;
            if list[i] == target {
                list.remove(i);
                removed += 1;
            }
        }
    }
    Ok(Frame::Integer(removed as i64))
}

pub fn ltrim(st: &mut State, args: &[Bytes]) -> CmdResult {
    let (start, stop) = (arg_i64(&args[1])?, arg_i64(&args[2])?);
    if let Some(list) = st.write_list(&args[0])? {
        match normalize_range(start, stop, list.len()) {
            Some((s, e)) => {
                list.truncate(e + 1);
                list.drain(..s);
            }
            None => list.clear(),
        }
    }
    Ok(Frame::ok())
}

/// LINSERT key BEFORE|AFTER pivot element
pub fn linsert(st: &mut State, args: &[Bytes]) -> CmdResult {
    let before = if is(&args[1], "before") {
        true
    } else if is(&args[1], "after") {
        false
    } else {
        return Err(CmdError::syntax());
    };
    if !check_type(st, &args[0], "list")? {
        return Ok(Frame::Integer(0));
    }
    let list = st.write_list(&args[0])?.expect("checked above");
    let Some(pos) = list.iter().position(|v| v == &args[2]) else {
        return Ok(Frame::Integer(-1));
    };
    list.insert(if before { pos } else { pos + 1 }, args[3].clone());
    let len = list.len();
    st.notify_list_push();
    Ok(Frame::Integer(len as i64))
}

/// LPOS key element [RANK rank] [COUNT num] [MAXLEN len]
pub fn lpos(st: &mut State, args: &[Bytes]) -> CmdResult {
    let target = &args[1];
    let (mut rank, mut count, mut maxlen) = (1i64, None::<usize>, 0usize);
    let mut i = 2;
    while i < args.len() {
        let value = args.get(i + 1).ok_or_else(CmdError::syntax)?;
        if is(&args[i], "rank") {
            rank = arg_i64(value)?;
            if rank == 0 || rank == i64::MIN {
                return Err(CmdError::new(
                    "ERR RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative to start from the end of the list",
                ));
            }
        } else if is(&args[i], "count") {
            count = Some(arg_count(value)?);
        } else if is(&args[i], "maxlen") {
            maxlen = arg_count(value)?;
        } else {
            return Err(CmdError::syntax());
        }
        i += 2;
    }

    let list = st.read_list(&args[0])?;
    let mut matches = Vec::new();
    if let Some(list) = list {
        let want = match count {
            Some(0) => usize::MAX,
            Some(n) => n,
            None => 1,
        };
        let mut skip = rank.unsigned_abs() as usize - 1;
        let len = list.len();
        let scan_len = if maxlen == 0 { len } else { maxlen.min(len) };
        for step in 0..scan_len {
            let pos = if rank > 0 { step } else { len - 1 - step };
            if list[pos] == target {
                if skip > 0 {
                    skip -= 1;
                } else {
                    matches.push(pos as i64);
                    if matches.len() >= want {
                        break;
                    }
                }
            }
        }
    }
    Ok(match count {
        None => matches.first().map_or(Frame::Null, |&p| Frame::Integer(p)),
        Some(_) => Frame::Array(matches.into_iter().map(Frame::Integer).collect()),
    })
}

/// Pop from `src` and push onto `dst`. Returns the moved element.
fn move_element(
    st: &mut State,
    src: &Bytes,
    dst: &Bytes,
    from: End,
    to: End,
) -> Result<Option<Bytes>, CmdError> {
    // Check the destination type *before* popping, so a WRONGTYPE error
    // doesn't lose the element.
    if !check_type(st, src, "list")? {
        return Ok(None);
    }
    check_type(st, dst, "list")?;
    let value = {
        let list = st.write_list(src)?.expect("checked above");
        pop(list, from)
    };
    let Some(value) = value else { return Ok(None) };
    push(st.list_or_create(dst)?, to, value.clone());
    st.notify_list_push();
    Ok(Some(value))
}

/// LMOVE source destination LEFT|RIGHT LEFT|RIGHT
pub fn lmove(st: &mut State, args: &[Bytes]) -> CmdResult {
    let (from, to) = (parse_end(&args[2])?, parse_end(&args[3])?);
    Ok(Frame::bulk_or_null(move_element(
        st, &args[0], &args[1], from, to,
    )?))
}

pub fn rpoplpush(st: &mut State, args: &[Bytes]) -> CmdResult {
    Ok(Frame::bulk_or_null(move_element(
        st,
        &args[0],
        &args[1],
        End::Right,
        End::Left,
    )?))
}

/// Validate a blocking timeout (seconds, may be fractional; 0 = forever).
pub fn parse_timeout(arg: &[u8]) -> Result<f64, CmdError> {
    let t =
        arg_f64(arg).map_err(|_| CmdError::new("ERR timeout is not a float or out of range"))?;
    if t < 0.0 {
        return Err(CmdError::new("ERR timeout is negative"));
    }
    if !t.is_finite() {
        return Err(CmdError::new("ERR timeout is out of range"));
    }
    Ok(t)
}

/// Non-blocking core of BLPOP/BRPOP: pop from the first non-empty list.
fn bpop(st: &mut State, args: &[Bytes], end: End) -> CmdResult {
    let (keys, timeout) = args.split_at(args.len() - 1);
    parse_timeout(&timeout[0])?;
    for key in keys {
        if let Some(list) = st.write_list(key)? {
            if let Some(value) = pop(list, end) {
                // Replay as a plain pop: replicas and the AOF never block.
                let name = if end == End::Left { "LPOP" } else { "RPOP" };
                st.rewrite_propagation(vec![vec![bytes_of(name), key.clone()]]);
                return Ok(Frame::Array(vec![
                    Frame::Bulk(key.clone()),
                    Frame::Bulk(value),
                ]));
            }
        }
    }
    Ok(Frame::NullArray)
}

pub fn blpop(st: &mut State, args: &[Bytes]) -> CmdResult {
    bpop(st, args, End::Left)
}

pub fn brpop(st: &mut State, args: &[Bytes]) -> CmdResult {
    bpop(st, args, End::Right)
}

/// BLMOVE source destination LEFT|RIGHT LEFT|RIGHT timeout
pub fn blmove(st: &mut State, args: &[Bytes]) -> CmdResult {
    let (from, to) = (parse_end(&args[2])?, parse_end(&args[3])?);
    parse_timeout(&args[4])?;
    match move_element(st, &args[0], &args[1], from, to)? {
        Some(value) => {
            let mut command = vec![bytes_of("LMOVE")];
            command.extend_from_slice(&args[..4]);
            st.rewrite_propagation(vec![command]);
            Ok(Frame::Bulk(value))
        }
        None => Ok(Frame::Null),
    }
}

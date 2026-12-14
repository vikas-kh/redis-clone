//! Sorted set commands. Every member has a score; members are kept ordered by
//! (score, member). Backed by `db::zset::SortedSet` (hash map + skip list).

use std::collections::HashMap;

use bytes::Bytes;

use super::keys::scan_all;
use super::{arg_count, arg_f64, arg_i64, float_frame, is, CmdError, CmdResult};
use crate::db::skiplist::ScoreBound;
use crate::db::{Expiry, SortedSet, State, Value};
use crate::frame::Frame;
use crate::util::{normalize_range, parse_f64};

// ─────────────────────────────── helpers ───────────────────────────────

fn parse_score_bound(arg: &[u8]) -> Result<ScoreBound, CmdError> {
    let (exclusive, number) = match arg.strip_prefix(b"(") {
        Some(rest) => (true, rest),
        None => (false, arg),
    };
    let value = parse_f64(number).ok_or_else(|| CmdError::new("ERR min or max is not a float"))?;
    Ok(ScoreBound { value, exclusive })
}

#[derive(Clone)]
enum LexBound {
    NegInf,
    PosInf,
    Inclusive(Bytes),
    Exclusive(Bytes),
}

fn parse_lex_bound(arg: &Bytes) -> Result<LexBound, CmdError> {
    match arg.first() {
        Some(b'-') if arg.len() == 1 => Ok(LexBound::NegInf),
        Some(b'+') if arg.len() == 1 => Ok(LexBound::PosInf),
        Some(b'[') => Ok(LexBound::Inclusive(arg.slice(1..))),
        Some(b'(') => Ok(LexBound::Exclusive(arg.slice(1..))),
        _ => Err(CmdError::new("ERR min or max not valid string range item")),
    }
}

fn lex_above_min(member: &[u8], min: &LexBound) -> bool {
    match min {
        LexBound::NegInf => true,
        LexBound::PosInf => false,
        LexBound::Inclusive(v) => member >= &v[..],
        LexBound::Exclusive(v) => member > &v[..],
    }
}

fn lex_below_max(member: &[u8], max: &LexBound) -> bool {
    match max {
        LexBound::NegInf => false,
        LexBound::PosInf => true,
        LexBound::Inclusive(v) => member <= &v[..],
        LexBound::Exclusive(v) => member < &v[..],
    }
}

/// Members (optionally with scores) as a flat RESP array.
fn reply_members(items: Vec<(Bytes, f64)>, with_scores: bool) -> Frame {
    let mut out = Vec::with_capacity(items.len() * if with_scores { 2 } else { 1 });
    for (member, score) in items {
        out.push(Frame::Bulk(member));
        if with_scores {
            out.push(float_frame(score));
        }
    }
    Frame::Array(out)
}

/// LIMIT offset count (count `None` = no limit).
type Limit = Option<(usize, Option<usize>)>;

/// Apply LIMIT offset count (negative count = no limit) to a list.
fn apply_limit<T>(items: Vec<T>, limit: Limit) -> Vec<T> {
    match limit {
        None => items,
        Some((offset, count)) => items
            .into_iter()
            .skip(offset)
            .take(count.unwrap_or(usize::MAX))
            .collect(),
    }
}

fn parse_limit(offset: &[u8], count: &[u8]) -> Result<(usize, Option<usize>), CmdError> {
    let offset = arg_i64(offset)?;
    let count = arg_i64(count)?;
    // A negative offset returns nothing, like Redis.
    let offset = if offset < 0 {
        usize::MAX
    } else {
        offset as usize
    };
    Ok((
        offset,
        if count < 0 {
            None
        } else {
            Some(count as usize)
        },
    ))
}

// ─────────────────────────────── commands ──────────────────────────────

/// ZADD key [NX|XX] [GT|LT] [CH] [INCR] score member [score member ...]
pub fn zadd(st: &mut State, args: &[Bytes]) -> CmdResult {
    let key = &args[0];
    let (mut nx, mut xx, mut gt, mut lt, mut ch, mut incr) =
        (false, false, false, false, false, false);
    let mut i = 1;
    while i < args.len() {
        let a = &args[i];
        if is(a, "nx") {
            nx = true;
        } else if is(a, "xx") {
            xx = true;
        } else if is(a, "gt") {
            gt = true;
        } else if is(a, "lt") {
            lt = true;
        } else if is(a, "ch") {
            ch = true;
        } else if is(a, "incr") {
            incr = true;
        } else {
            break;
        }
        i += 1;
    }
    let pairs = &args[i..];
    if pairs.is_empty() || !pairs.len().is_multiple_of(2) {
        return Err(CmdError::syntax());
    }
    if nx && xx {
        return Err(CmdError::new(
            "ERR XX and NX options at the same time are not compatible",
        ));
    }
    if (gt && lt) || (nx && (gt || lt)) {
        return Err(CmdError::new(
            "ERR GT, LT, and/or NX options at the same time are not compatible",
        ));
    }
    if incr && pairs.len() != 2 {
        return Err(CmdError::new(
            "ERR INCR option supports a single increment-element pair",
        ));
    }
    // Parse every score first, so a bad one changes nothing.
    let parsed: Vec<(f64, Bytes)> = pairs
        .chunks(2)
        .map(|p| Ok((arg_f64(&p[0])?, p[1].clone())))
        .collect::<Result<_, CmdError>>()?;

    if xx && st.read_zset(key)?.is_none() {
        return Ok(if incr { Frame::Null } else { Frame::Integer(0) });
    }
    let zset = st.zset_or_create(key)?;
    let (mut added, mut updated) = (0, 0);
    let mut incr_result = None;
    for (score, member) in parsed {
        match zset.score(&member) {
            Some(current) => {
                if nx {
                    continue;
                }
                let new = if incr { current + score } else { score };
                if new.is_nan() {
                    return Err(CmdError::new("ERR resulting score is not a number (NaN)"));
                }
                if (gt && new <= current) || (lt && new >= current) {
                    continue;
                }
                if new != current {
                    zset.insert(member, new);
                    updated += 1;
                }
                incr_result = Some(new);
            }
            None => {
                if xx {
                    continue;
                }
                zset.insert(member, score);
                added += 1;
                incr_result = Some(score);
            }
        }
    }
    Ok(if incr {
        incr_result.map_or(Frame::Null, float_frame)
    } else {
        Frame::Integer(if ch { added + updated } else { added })
    })
}

pub fn zincrby(st: &mut State, args: &[Bytes]) -> CmdResult {
    let delta = arg_f64(&args[1])?;
    let zset = st.zset_or_create(&args[0])?;
    let new = zset.score(&args[2]).unwrap_or(0.0) + delta;
    if new.is_nan() {
        return Err(CmdError::new("ERR resulting score is not a number (NaN)"));
    }
    zset.insert(args[2].clone(), new);
    Ok(float_frame(new))
}

pub fn zrem(st: &mut State, args: &[Bytes]) -> CmdResult {
    let Some(zset) = st.write_zset(&args[0])? else {
        return Ok(Frame::Integer(0));
    };
    let removed = args[1..].iter().filter(|m| zset.remove(m)).count();
    Ok(Frame::Integer(removed as i64))
}

pub fn zscore(st: &mut State, args: &[Bytes]) -> CmdResult {
    let score = st.read_zset(&args[0])?.and_then(|z| z.score(&args[1]));
    Ok(score.map_or(Frame::Null, float_frame))
}

pub fn zmscore(st: &mut State, args: &[Bytes]) -> CmdResult {
    let zset = st.read_zset(&args[0])?;
    Ok(Frame::Array(
        args[1..]
            .iter()
            .map(|m| {
                zset.and_then(|z| z.score(m))
                    .map_or(Frame::Null, float_frame)
            })
            .collect(),
    ))
}

pub fn zcard(st: &mut State, args: &[Bytes]) -> CmdResult {
    Ok(Frame::Integer(
        st.read_zset(&args[0])?.map_or(0, |z| z.len()) as i64,
    ))
}

pub fn zcount(st: &mut State, args: &[Bytes]) -> CmdResult {
    let (min, max) = (parse_score_bound(&args[1])?, parse_score_bound(&args[2])?);
    let n = st
        .read_zset(&args[0])?
        .map_or(0, |z| z.count_in_range(min, max));
    Ok(Frame::Integer(n as i64))
}

fn rank_generic(st: &mut State, args: &[Bytes], rev: bool) -> CmdResult {
    let with_score = match args.len() {
        2 => false,
        3 if is(&args[2], "withscore") => true,
        _ => return Err(CmdError::syntax()),
    };
    let Some(zset) = st.read_zset(&args[0])? else {
        return Ok(Frame::Null);
    };
    Ok(match zset.rank(&args[1], rev) {
        None => Frame::Null,
        Some(r) if with_score => Frame::Array(vec![
            Frame::Integer(r as i64),
            float_frame(zset.score(&args[1]).unwrap_or_default()),
        ]),
        Some(r) => Frame::Integer(r as i64),
    })
}

pub fn zrank(st: &mut State, args: &[Bytes]) -> CmdResult {
    rank_generic(st, args, false)
}

pub fn zrevrank(st: &mut State, args: &[Bytes]) -> CmdResult {
    rank_generic(st, args, true)
}

#[derive(Clone, Copy, PartialEq)]
enum RangeBy {
    Rank,
    Score,
    Lex,
}

/// Options shared by every ZRANGE variant.
#[derive(Clone, Copy)]
struct RangeOpts {
    by: RangeBy,
    rev: bool,
    limit: Limit,
    with_scores: bool,
}

/// Shared implementation of every ZRANGE variant. For BYSCORE/BYLEX with
/// `rev`, `start` is the maximum and `stop` the minimum (Redis convention).
fn range_generic(
    st: &mut State,
    key: &[u8],
    start: &Bytes,
    stop: &Bytes,
    opts: RangeOpts,
) -> CmdResult {
    let RangeOpts {
        by,
        rev,
        limit,
        with_scores,
    } = opts;
    if limit.is_some() && by == RangeBy::Rank {
        return Err(CmdError::new(
            "ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX",
        ));
    }
    // Validate bounds even if the key is missing.
    let items = match by {
        RangeBy::Rank => {
            let (s, e) = (arg_i64(start)?, arg_i64(stop)?);
            let Some(zset) = st.read_zset(key)? else {
                return Ok(Frame::Array(vec![]));
            };
            match normalize_range(s, e, zset.len()) {
                Some((s, e)) => zset.range_by_rank(s, e, rev),
                None => vec![],
            }
        }
        RangeBy::Score => {
            let (a, b) = (parse_score_bound(start)?, parse_score_bound(stop)?);
            let (min, max) = if rev { (b, a) } else { (a, b) };
            let Some(zset) = st.read_zset(key)? else {
                return Ok(Frame::Array(vec![]));
            };
            let (offset, count) = limit.unwrap_or((0, None));
            zset.range_by_score(min, max, rev, offset, count)
        }
        RangeBy::Lex => {
            let (a, b) = (parse_lex_bound(start)?, parse_lex_bound(stop)?);
            let (min, max) = if rev { (b, a) } else { (a, b) };
            let Some(zset) = st.read_zset(key)? else {
                return Ok(Frame::Array(vec![]));
            };
            let mut items: Vec<(Bytes, f64)> = zset
                .iter()
                .filter(|(m, _)| lex_above_min(m, &min) && lex_below_max(m, &max))
                .map(|(m, s)| (m.clone(), s))
                .collect();
            if rev {
                items.reverse();
            }
            apply_limit(items, limit)
        }
    };
    Ok(reply_members(items, with_scores && by != RangeBy::Lex))
}

/// ZRANGE key start stop [BYSCORE|BYLEX] [REV] [LIMIT offset count] [WITHSCORES]
pub fn zrange(st: &mut State, args: &[Bytes]) -> CmdResult {
    let (mut by, mut rev, mut limit, mut with_scores) = (RangeBy::Rank, false, None, false);
    let mut i = 3;
    while i < args.len() {
        let a = &args[i];
        if is(a, "byscore") {
            by = RangeBy::Score;
        } else if is(a, "bylex") {
            by = RangeBy::Lex;
        } else if is(a, "rev") {
            rev = true;
        } else if is(a, "withscores") {
            with_scores = true;
        } else if is(a, "limit") && i + 2 < args.len() {
            limit = Some(parse_limit(&args[i + 1], &args[i + 2])?);
            i += 2;
        } else {
            return Err(CmdError::syntax());
        }
        i += 1;
    }
    range_generic(
        st,
        &args[0],
        &args[1],
        &args[2],
        RangeOpts {
            by,
            rev,
            limit,
            with_scores,
        },
    )
}

pub fn zrevrange(st: &mut State, args: &[Bytes]) -> CmdResult {
    let with_scores = match args.len() {
        3 => false,
        4 if is(&args[3], "withscores") => true,
        _ => return Err(CmdError::syntax()),
    };
    range_generic(
        st,
        &args[0],
        &args[1],
        &args[2],
        RangeOpts {
            by: RangeBy::Rank,
            rev: true,
            limit: None,
            with_scores,
        },
    )
}

/// Options for ZRANGEBYSCORE-style commands: [WITHSCORES] [LIMIT offset count]
fn legacy_options(args: &[Bytes], allow_scores: bool) -> Result<(bool, Limit), CmdError> {
    let (mut with_scores, mut limit) = (false, None);
    let mut i = 0;
    while i < args.len() {
        if allow_scores && is(&args[i], "withscores") {
            with_scores = true;
            i += 1;
        } else if is(&args[i], "limit") && i + 2 < args.len() {
            limit = Some(parse_limit(&args[i + 1], &args[i + 2])?);
            i += 3;
        } else {
            return Err(CmdError::syntax());
        }
    }
    Ok((with_scores, limit))
}

pub fn zrangebyscore(st: &mut State, args: &[Bytes]) -> CmdResult {
    let (with_scores, limit) = legacy_options(&args[3..], true)?;
    range_generic(
        st,
        &args[0],
        &args[1],
        &args[2],
        RangeOpts {
            by: RangeBy::Score,
            rev: false,
            limit,
            with_scores,
        },
    )
}

pub fn zrevrangebyscore(st: &mut State, args: &[Bytes]) -> CmdResult {
    let (with_scores, limit) = legacy_options(&args[3..], true)?;
    range_generic(
        st,
        &args[0],
        &args[1],
        &args[2],
        RangeOpts {
            by: RangeBy::Score,
            rev: true,
            limit,
            with_scores,
        },
    )
}

pub fn zrangebylex(st: &mut State, args: &[Bytes]) -> CmdResult {
    let (_, limit) = legacy_options(&args[3..], false)?;
    range_generic(
        st,
        &args[0],
        &args[1],
        &args[2],
        RangeOpts {
            by: RangeBy::Lex,
            rev: false,
            limit,
            with_scores: false,
        },
    )
}

pub fn zrevrangebylex(st: &mut State, args: &[Bytes]) -> CmdResult {
    let (_, limit) = legacy_options(&args[3..], false)?;
    range_generic(
        st,
        &args[0],
        &args[1],
        &args[2],
        RangeOpts {
            by: RangeBy::Lex,
            rev: true,
            limit,
            with_scores: false,
        },
    )
}

pub fn zlexcount(st: &mut State, args: &[Bytes]) -> CmdResult {
    let (min, max) = (parse_lex_bound(&args[1])?, parse_lex_bound(&args[2])?);
    let n = st.read_zset(&args[0])?.map_or(0, |z| {
        z.iter()
            .filter(|(m, _)| lex_above_min(m, &min) && lex_below_max(m, &max))
            .count()
    });
    Ok(Frame::Integer(n as i64))
}

fn pop_generic(st: &mut State, args: &[Bytes], max: bool) -> CmdResult {
    let count = match args.len() {
        1 => 1,
        2 => arg_count(&args[1])?,
        _ => return Err(CmdError::syntax()),
    };
    let Some(zset) = st.write_zset(&args[0])? else {
        return Ok(Frame::Array(vec![]));
    };
    Ok(reply_members(zset.pop(count, max), true))
}

pub fn zpopmin(st: &mut State, args: &[Bytes]) -> CmdResult {
    pop_generic(st, args, false)
}

pub fn zpopmax(st: &mut State, args: &[Bytes]) -> CmdResult {
    pop_generic(st, args, true)
}

pub fn zremrangebyrank(st: &mut State, args: &[Bytes]) -> CmdResult {
    let (s, e) = (arg_i64(&args[1])?, arg_i64(&args[2])?);
    let Some(zset) = st.write_zset(&args[0])? else {
        return Ok(Frame::Integer(0));
    };
    let Some((s, e)) = normalize_range(s, e, zset.len()) else {
        return Ok(Frame::Integer(0));
    };
    let victims = zset.range_by_rank(s, e, false);
    for (member, _) in &victims {
        zset.remove(member);
    }
    Ok(Frame::Integer(victims.len() as i64))
}

pub fn zremrangebyscore(st: &mut State, args: &[Bytes]) -> CmdResult {
    let (min, max) = (parse_score_bound(&args[1])?, parse_score_bound(&args[2])?);
    let Some(zset) = st.write_zset(&args[0])? else {
        return Ok(Frame::Integer(0));
    };
    let victims = zset.range_by_score(min, max, false, 0, None);
    for (member, _) in &victims {
        zset.remove(member);
    }
    Ok(Frame::Integer(victims.len() as i64))
}

#[derive(Clone, Copy)]
enum Aggregate {
    Sum,
    Min,
    Max,
}

impl Aggregate {
    fn combine(self, a: f64, b: f64) -> f64 {
        match self {
            Aggregate::Sum => {
                let s = a + b;
                if s.is_nan() {
                    0.0 // inf + -inf
                } else {
                    s
                }
            }
            Aggregate::Min => a.min(b),
            Aggregate::Max => a.max(b),
        }
    }
}

/// ZUNIONSTORE / ZINTERSTORE destination numkeys key [key ...]
///   [WEIGHTS weight ...] [AGGREGATE SUM|MIN|MAX]
fn store_generic(st: &mut State, args: &[Bytes], union: bool) -> CmdResult {
    let dst = &args[0];
    let numkeys = arg_count(&args[1])?;
    if numkeys == 0 {
        return Err(CmdError::new(
            "ERR at least 1 input key is needed for this command",
        ));
    }
    if args.len() < 2 + numkeys {
        return Err(CmdError::syntax());
    }
    let keys = &args[2..2 + numkeys];
    let mut weights = vec![1.0; numkeys];
    let mut aggregate = Aggregate::Sum;
    let mut i = 2 + numkeys;
    while i < args.len() {
        if is(&args[i], "weights") && i + numkeys < args.len() {
            for (w, arg) in weights.iter_mut().zip(&args[i + 1..=i + numkeys]) {
                *w = parse_f64(arg)
                    .ok_or_else(|| CmdError::new("ERR weight value is not a float"))?;
            }
            i += 1 + numkeys;
        } else if is(&args[i], "aggregate") && i + 1 < args.len() {
            let a = &args[i + 1];
            aggregate = if is(a, "sum") {
                Aggregate::Sum
            } else if is(a, "min") {
                Aggregate::Min
            } else if is(a, "max") {
                Aggregate::Max
            } else {
                return Err(CmdError::syntax());
            };
            i += 2;
        } else {
            return Err(CmdError::syntax());
        }
    }

    // Read every source (plain sets count as score 1).
    let mut sources: Vec<HashMap<Bytes, f64>> = Vec::with_capacity(numkeys);
    for (key, weight) in keys.iter().zip(&weights) {
        let weighted = |s: f64| {
            let v = s * weight;
            if v.is_nan() {
                0.0
            } else {
                v
            }
        };
        let map = match st.lookup(key) {
            None => HashMap::new(),
            Some(Value::ZSet(z)) => z.iter().map(|(m, s)| (m.clone(), weighted(s))).collect(),
            Some(Value::Set(s)) => s.iter().map(|m| (m.clone(), weighted(1.0))).collect(),
            Some(_) => return Err(CmdError::wrong_type()),
        };
        sources.push(map);
    }

    let mut result: HashMap<Bytes, f64> = HashMap::new();
    if union {
        for source in sources {
            for (m, s) in source {
                result
                    .entry(m)
                    .and_modify(|cur| *cur = aggregate.combine(*cur, s))
                    .or_insert(s);
            }
        }
    } else {
        let mut iter = sources.into_iter();
        if let Some(first) = iter.next() {
            let rest: Vec<HashMap<Bytes, f64>> = iter.collect();
            for (m, mut s) in first {
                if rest.iter().all(|r| r.contains_key(&m)) {
                    for r in &rest {
                        s = aggregate.combine(s, r[&m]);
                    }
                    result.insert(m, s);
                }
            }
        }
    }

    let len = result.len();
    if result.is_empty() {
        st.delete(dst);
    } else {
        let mut zset = SortedSet::new();
        for (m, s) in result {
            zset.insert(m, s);
        }
        st.set_value(dst.clone(), Value::ZSet(zset), Expiry::Clear);
    }
    Ok(Frame::Integer(len as i64))
}

pub fn zunionstore(st: &mut State, args: &[Bytes]) -> CmdResult {
    store_generic(st, args, true)
}

pub fn zinterstore(st: &mut State, args: &[Bytes]) -> CmdResult {
    store_generic(st, args, false)
}

/// ZSCAN key cursor [MATCH pattern] [COUNT count]
pub fn zscan(st: &mut State, args: &[Bytes]) -> CmdResult {
    let mut items = Vec::new();
    let mut members = Vec::new();
    if let Some(zset) = st.read_zset(&args[0])? {
        for (m, s) in zset.iter() {
            items.push(Frame::Bulk(m.clone()));
            items.push(float_frame(s));
            members.push(m.clone());
        }
    }
    scan_all(items, members, args, true)
}

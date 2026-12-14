//! Server and connection commands that only need the keyspace:
//! PING, ECHO, TIME, LASTSAVE, PUBLISH, PUBSUB, SELECT, COMMAND, REPLCONF.
//! (INFO, CONFIG, SAVE, ... need more context and live in `client.rs`.)

use bytes::Bytes;

use super::{is, table, CmdError, CmdResult};
use crate::db::State;
use crate::frame::Frame;
use crate::util::now_us;

pub fn ping(_st: &mut State, args: &[Bytes]) -> CmdResult {
    match args {
        [] => Ok(Frame::simple("PONG")),
        [msg] => Ok(Frame::Bulk(msg.clone())),
        _ => Err(CmdError::arity("ping")),
    }
}

pub fn echo(_st: &mut State, args: &[Bytes]) -> CmdResult {
    Ok(Frame::Bulk(args[0].clone()))
}

/// TIME → [unix seconds, microseconds]
pub fn time(_st: &mut State, _args: &[Bytes]) -> CmdResult {
    let us = now_us();
    Ok(Frame::Array(vec![
        Frame::Bulk(Bytes::from((us / 1_000_000).to_string())),
        Frame::Bulk(Bytes::from((us % 1_000_000).to_string())),
    ]))
}

pub fn lastsave(st: &mut State, _args: &[Bytes]) -> CmdResult {
    Ok(Frame::Integer(st.last_save_unix as i64))
}

/// PUBLISH channel message → number of clients that received it.
pub fn publish(st: &mut State, args: &[Bytes]) -> CmdResult {
    Ok(Frame::Integer(st.pubsub.publish(&args[0], &args[1]) as i64))
}

/// PUBSUB CHANNELS [pattern] | NUMSUB [channel ...] | NUMPAT
pub fn pubsub(st: &mut State, args: &[Bytes]) -> CmdResult {
    let sub = &args[0];
    if is(sub, "channels") && args.len() <= 2 {
        Ok(Frame::bulks(
            st.pubsub.channels(args.get(1).map(|p| &p[..])),
        ))
    } else if is(sub, "numsub") {
        let mut out = Vec::new();
        for channel in &args[1..] {
            out.push(Frame::Bulk(channel.clone()));
            out.push(Frame::Integer(st.pubsub.subscriber_count(channel) as i64));
        }
        Ok(Frame::Array(out))
    } else if is(sub, "numpat") && args.len() == 1 {
        Ok(Frame::Integer(st.pubsub.pattern_count() as i64))
    } else {
        Err(CmdError(format!(
            "ERR unknown subcommand '{}'. Try PUBSUB HELP.",
            String::from_utf8_lossy(sub)
        )))
    }
}

/// Only database 0 exists.
pub fn select(_st: &mut State, args: &[Bytes]) -> CmdResult {
    match crate::util::parse_i64(&args[0]) {
        Some(0) => Ok(Frame::ok()),
        Some(_) => Err(CmdError::new("ERR DB index is out of range")),
        None => Err(CmdError::not_integer()),
    }
}

fn command_info(name: &str) -> Frame {
    let spec = &table()[name];
    let flags = if spec.write { "write" } else { "readonly" };
    Frame::Array(vec![
        Frame::bulk(Bytes::from(name.to_string())),
        Frame::Integer(spec.arity as i64),
        Frame::Array(vec![Frame::simple(flags)]),
        Frame::Integer(0),
        Frame::Integer(0),
        Frame::Integer(0),
    ])
}

/// COMMAND [COUNT | LIST | INFO name... | DOCS ...]
pub fn command(_st: &mut State, args: &[Bytes]) -> CmdResult {
    let mut names: Vec<&str> = table().keys().copied().collect();
    names.sort_unstable();
    match args.first() {
        None => Ok(Frame::Array(names.into_iter().map(command_info).collect())),
        Some(sub) if is(sub, "count") => Ok(Frame::Integer(names.len() as i64)),
        Some(sub) if is(sub, "list") => Ok(Frame::Array(
            names
                .into_iter()
                .map(|n| Frame::bulk(Bytes::from(n.to_string())))
                .collect(),
        )),
        Some(sub) if is(sub, "info") => Ok(Frame::Array(
            args[1..]
                .iter()
                .map(|n| {
                    let lower = String::from_utf8_lossy(n).to_ascii_lowercase();
                    if table().contains_key(lower.as_str()) {
                        command_info(&lower)
                    } else {
                        Frame::Null
                    }
                })
                .collect(),
        )),
        // redis-cli asks for docs on startup; "no docs" is a fine answer.
        Some(sub) if is(sub, "docs") => Ok(Frame::Array(vec![])),
        Some(sub) => Err(CmdError(format!(
            "ERR unknown subcommand '{}'. Try COMMAND HELP.",
            String::from_utf8_lossy(sub)
        ))),
    }
}

/// Replicas send REPLCONF during the handshake; we just acknowledge it.
pub fn replconf(_st: &mut State, _args: &[Bytes]) -> CmdResult {
    Ok(Frame::ok())
}

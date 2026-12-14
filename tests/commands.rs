//! Data-type commands, tested end-to-end over TCP.

#[macro_use]
mod common;

use std::time::Duration;

use common::*;
use redis_clone::frame::Frame;

#[tokio::test]
async fn strings() {
    let s = TestServer::start(&[]).await;
    let mut c = s.client().await;

    assert_eq!(c.cmd(&["SET", "k", "v"]).await, ok());
    assert_eq!(c.cmd(&["GET", "k"]).await, bulk("v"));
    assert_eq!(c.cmd(&["GET", "missing"]).await, nil());
    assert_eq!(c.cmd(&["SET", "k", "x", "NX"]).await, nil());
    assert_eq!(c.cmd(&["SET", "new", "x", "XX"]).await, nil());
    assert_eq!(c.cmd(&["SET", "k", "v2", "GET"]).await, bulk("v"));
    assert_eq!(c.cmd(&["SETNX", "k", "zzz"]).await, int(0));
    assert_eq!(c.cmd(&["MSET", "a", "1", "b", "2"]).await, ok());
    assert_eq!(
        c.cmd(&["MGET", "a", "b", "nope"]).await,
        Frame::Array(vec![bulk("1"), bulk("2"), nil()])
    );
    assert_eq!(c.cmd(&["MSETNX", "a", "9", "zz", "9"]).await, int(0));
    assert_eq!(c.cmd(&["APPEND", "a", "23"]).await, int(3));
    assert_eq!(c.cmd(&["STRLEN", "a"]).await, int(3));
    assert_eq!(c.cmd(&["INCR", "a"]).await, int(124));
    assert_eq!(c.cmd(&["INCRBY", "a", "-24"]).await, int(100));
    assert_eq!(c.cmd(&["DECRBY", "a", "50"]).await, int(50));
    assert_eq!(c.cmd(&["INCRBYFLOAT", "f", "1.5"]).await, bulk("1.5"));
    assert_eq!(c.cmd(&["INCRBYFLOAT", "f", "1.5"]).await, bulk("3"));
    assert!(is_error(
        &c.cmd(&["INCR", "k"]).await,
        "ERR value is not an integer"
    ));
    c.cmd(&["SET", "big", "9223372036854775807"]).await;
    assert!(is_error(
        &c.cmd(&["INCR", "big"]).await,
        "ERR increment or decrement would overflow"
    ));
    c.cmd(&["SET", "s", "Hello World"]).await;
    assert_eq!(c.cmd(&["GETRANGE", "s", "0", "4"]).await, bulk("Hello"));
    assert_eq!(c.cmd(&["GETRANGE", "s", "-5", "-1"]).await, bulk("World"));
    assert_eq!(c.cmd(&["SETRANGE", "s", "6", "Redis"]).await, int(11));
    assert_eq!(c.cmd(&["GET", "s"]).await, bulk("Hello Redis"));
    assert_eq!(c.cmd(&["SETRANGE", "pad", "3", "x"]).await, int(4));
    assert_eq!(
        c.cmd(&["GET", "pad"]).await,
        Frame::Bulk(bytes::Bytes::from_static(b"\0\0\0x"))
    );
    assert_eq!(c.cmd(&["GETDEL", "s"]).await, bulk("Hello Redis"));
    assert_eq!(c.cmd(&["EXISTS", "s"]).await, int(0));
    assert_eq!(c.cmd(&["GETSET", "gs", "1"]).await, nil());
    assert_eq!(c.cmd(&["GETSET", "gs", "2"]).await, bulk("1"));
}

#[tokio::test]
async fn expiry() {
    let s = TestServer::start(&[]).await;
    let mut c = s.client().await;

    c.cmd(&["SET", "k", "v", "PX", "100"]).await;
    let pttl = c.get_str(&["PTTL", "k"]).await.parse::<i64>().unwrap();
    assert!(pttl > 0 && pttl <= 100);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(c.cmd(&["GET", "k"]).await, nil());

    c.cmd(&["SET", "k", "v"]).await;
    assert_eq!(c.cmd(&["TTL", "k"]).await, int(-1));
    assert_eq!(c.cmd(&["TTL", "missing"]).await, int(-2));
    assert_eq!(c.cmd(&["EXPIRE", "k", "100", "XX"]).await, int(0));
    assert_eq!(c.cmd(&["EXPIRE", "k", "100", "NX"]).await, int(1));
    assert_eq!(c.cmd(&["EXPIRE", "k", "50", "GT"]).await, int(0));
    assert_eq!(c.cmd(&["EXPIRE", "k", "200", "GT"]).await, int(1));
    assert_eq!(c.cmd(&["TTL", "k"]).await, int(200));
    assert_eq!(c.cmd(&["PERSIST", "k"]).await, int(1));
    assert_eq!(c.cmd(&["TTL", "k"]).await, int(-1));
    assert_eq!(c.cmd(&["SETEX", "e", "10", "v"]).await, ok());
    assert_eq!(c.cmd(&["TTL", "e"]).await, int(10));
    assert_eq!(c.cmd(&["GETEX", "e", "PERSIST"]).await, bulk("v"));
    assert_eq!(c.cmd(&["TTL", "e"]).await, int(-1));
    // An expire time in the past deletes the key right away.
    assert_eq!(c.cmd(&["PEXPIREAT", "e", "1000"]).await, int(1));
    assert_eq!(c.cmd(&["EXISTS", "e"]).await, int(0));
    // KEEPTTL keeps the old TTL.
    c.cmd(&["SET", "kt", "1", "EX", "100"]).await;
    c.cmd(&["SET", "kt", "2", "KEEPTTL"]).await;
    assert_eq!(c.cmd(&["TTL", "kt"]).await, int(100));
    assert!(is_error(
        &c.cmd(&["SET", "x", "1", "EX", "0"]).await,
        "ERR invalid expire time"
    ));
}

#[tokio::test]
async fn active_expiry_removes_keys_nobody_reads() {
    let s = TestServer::start(&[]).await;
    let mut c = s.client().await;
    for i in 0..300 {
        c.cmd(&["SET", &format!("tmp:{i}"), "x", "PX", "50"]).await;
    }
    c.cmd(&["SET", "keep", "x"]).await;
    eventually(3, || async {
        s.handle.as_ref().unwrap().db().lock().len() == 1
    })
    .await;
    let expired: u64 = c.info_field("stats", "expired_keys").await.parse().unwrap();
    assert_eq!(expired, 300);
}

#[tokio::test]
async fn keyspace() {
    let s = TestServer::start(&[]).await;
    let mut c = s.client().await;
    for k in ["user:1", "user:2", "order:1"] {
        c.cmd(&["SET", k, "x"]).await;
    }
    assert_eq!(c.cmd(&["KEYS", "user:*"]).await, arr(&["user:1", "user:2"]));
    assert_eq!(c.cmd(&["EXISTS", "user:1", "user:1", "nope"]).await, int(2));
    assert_eq!(
        c.cmd(&["TYPE", "user:1"]).await,
        Frame::Simple("string".into())
    );
    assert_eq!(c.cmd(&["TYPE", "nope"]).await, Frame::Simple("none".into()));
    assert_eq!(c.cmd(&["RENAME", "order:1", "order:9"]).await, ok());
    assert!(is_error(
        &c.cmd(&["RENAME", "nope", "x"]).await,
        "ERR no such key"
    ));
    assert_eq!(c.cmd(&["RENAMENX", "order:9", "user:1"]).await, int(0));
    assert_eq!(c.cmd(&["COPY", "order:9", "copy"]).await, int(1));
    assert_eq!(c.cmd(&["GET", "copy"]).await, bulk("x"));
    assert_eq!(c.cmd(&["DEL", "user:1", "user:2", "nope"]).await, int(2));
    assert_eq!(c.cmd(&["DBSIZE"]).await, int(2));
    assert!(matches!(c.cmd(&["RANDOMKEY"]).await, Frame::Bulk(_)));
    assert_eq!(c.cmd(&["FLUSHALL"]).await, ok());
    assert_eq!(c.cmd(&["DBSIZE"]).await, int(0));
    assert_eq!(c.cmd(&["RANDOMKEY"]).await, nil());
}

#[tokio::test]
async fn scan_returns_every_key() {
    let s = TestServer::start(&[]).await;
    let mut c = s.client().await;
    for i in 0..250 {
        c.cmd(&["SET", &format!("k{i}"), "v"]).await;
    }
    c.cmd(&["RPUSH", "alist", "x"]).await;
    let mut seen = std::collections::HashSet::new();
    let mut cursor = "0".to_string();
    loop {
        let Frame::Array(parts) = c.cmd(&["SCAN", &cursor, "COUNT", "20"]).await else {
            panic!()
        };
        let Frame::Bulk(next) = &parts[0] else {
            panic!()
        };
        let Frame::Array(keys) = &parts[1] else {
            panic!()
        };
        for k in keys {
            if let Frame::Bulk(b) = k {
                seen.insert(b.clone());
            }
        }
        cursor = String::from_utf8_lossy(next).into_owned();
        if cursor == "0" {
            break;
        }
    }
    assert_eq!(seen.len(), 251);
    // TYPE and MATCH filters.
    let Frame::Array(parts) = c.cmd(&["SCAN", "0", "COUNT", "1000", "TYPE", "list"]).await else {
        panic!()
    };
    assert_eq!(parts[1], arr(&["alist"]));
    let Frame::Array(parts) = c.cmd(&["SCAN", "0", "COUNT", "1000", "MATCH", "k1?"]).await else {
        panic!()
    };
    let Frame::Array(keys) = &parts[1] else {
        panic!()
    };
    assert_eq!(keys.len(), 10);
}

#[tokio::test]
async fn lists() {
    let s = TestServer::start(&[]).await;
    let mut c = s.client().await;
    assert_eq!(c.cmd(&["RPUSH", "l", "a", "b", "c"]).await, int(3));
    assert_eq!(c.cmd(&["LPUSH", "l", "z"]).await, int(4));
    assert_eq!(
        c.cmd(&["LRANGE", "l", "0", "-1"]).await,
        arr(&["z", "a", "b", "c"])
    );
    assert_eq!(c.cmd(&["LRANGE", "l", "-2", "100"]).await, arr(&["b", "c"]));
    assert_eq!(c.cmd(&["LINDEX", "l", "-1"]).await, bulk("c"));
    assert_eq!(c.cmd(&["LSET", "l", "0", "y"]).await, ok());
    assert!(is_error(
        &c.cmd(&["LSET", "l", "10", "y"]).await,
        "ERR index out of range"
    ));
    assert_eq!(c.cmd(&["LINSERT", "l", "BEFORE", "b", "ab"]).await, int(5));
    assert_eq!(
        c.cmd(&["LINSERT", "l", "AFTER", "nope", "x"]).await,
        int(-1)
    );
    assert_eq!(c.cmd(&["LPOS", "l", "b"]).await, int(3));
    c.cmd(&["RPUSH", "l", "a", "a"]).await;
    assert_eq!(c.cmd(&["LREM", "l", "-1", "a"]).await, int(1));
    assert_eq!(c.cmd(&["LREM", "l", "0", "a"]).await, int(2));
    assert_eq!(
        c.cmd(&["LRANGE", "l", "0", "-1"]).await,
        arr(&["y", "ab", "b", "c"])
    );
    assert_eq!(c.cmd(&["LTRIM", "l", "1", "2"]).await, ok());
    assert_eq!(c.cmd(&["LRANGE", "l", "0", "-1"]).await, arr(&["ab", "b"]));
    assert_eq!(
        c.cmd(&["LMOVE", "l", "dst", "LEFT", "RIGHT"]).await,
        bulk("ab")
    );
    assert_eq!(c.cmd(&["RPOPLPUSH", "l", "dst"]).await, bulk("b"));
    assert_eq!(
        c.cmd(&["LRANGE", "dst", "0", "-1"]).await,
        arr(&["b", "ab"])
    );
    // An emptied list disappears.
    assert_eq!(c.cmd(&["EXISTS", "l"]).await, int(0));
    assert_eq!(c.cmd(&["LPOP", "dst", "5"]).await, arr(&["b", "ab"]));
    assert_eq!(c.cmd(&["LPOP", "dst"]).await, nil());
    assert_eq!(c.cmd(&["LPOP", "dst", "2"]).await, Frame::NullArray);
    assert_eq!(c.cmd(&["LPUSHX", "dst", "x"]).await, int(0));
    assert_eq!(c.cmd(&["LLEN", "dst"]).await, int(0));
}

#[tokio::test]
async fn hashes() {
    let s = TestServer::start(&[]).await;
    let mut c = s.client().await;
    assert_eq!(
        c.cmd(&["HSET", "h", "name", "vikas", "age", "30"]).await,
        int(2)
    );
    assert_eq!(c.cmd(&["HSET", "h", "age", "31"]).await, int(0));
    assert_eq!(c.cmd(&["HGET", "h", "age"]).await, bulk("31"));
    assert_eq!(
        c.cmd(&["HMGET", "h", "name", "nope"]).await,
        Frame::Array(vec![bulk("vikas"), nil()])
    );
    assert_eq!(c.cmd(&["HLEN", "h"]).await, int(2));
    assert_eq!(c.cmd(&["HEXISTS", "h", "name"]).await, int(1));
    assert_eq!(c.cmd(&["HSETNX", "h", "name", "x"]).await, int(0));
    assert_eq!(c.cmd(&["HINCRBY", "h", "age", "9"]).await, int(40));
    assert_eq!(
        c.cmd(&["HINCRBYFLOAT", "h", "score", "0.5"]).await,
        bulk("0.5")
    );
    assert_eq!(c.cmd(&["HSTRLEN", "h", "name"]).await, int(5));
    let Frame::Array(all) = c.cmd(&["HGETALL", "h"]).await else {
        panic!()
    };
    assert_eq!(all.len(), 6);
    assert_eq!(c.cmd(&["HDEL", "h", "name", "age", "score"]).await, int(3));
    assert_eq!(c.cmd(&["EXISTS", "h"]).await, int(0));
    assert!(is_error(
        &c.cmd(&["HSET", "h", "only-field"]).await,
        "ERR wrong number of arguments"
    ));
}

#[tokio::test]
async fn sets() {
    let s = TestServer::start(&[]).await;
    let mut c = s.client().await;
    assert_eq!(c.cmd(&["SADD", "a", "1", "2", "3", "3"]).await, int(3));
    c.cmd(&["SADD", "b", "2", "3", "4"]).await;
    assert_eq!(c.cmd(&["SINTER", "a", "b"]).await, arr(&["2", "3"]));
    assert_eq!(
        c.cmd(&["SUNION", "a", "b"]).await,
        arr(&["1", "2", "3", "4"])
    );
    assert_eq!(c.cmd(&["SDIFF", "a", "b"]).await, arr(&["1"]));
    assert_eq!(c.cmd(&["SINTERCARD", "2", "a", "b"]).await, int(2));
    assert_eq!(c.cmd(&["SINTERSTORE", "dst", "a", "b"]).await, int(2));
    assert_eq!(c.cmd(&["SMEMBERS", "dst"]).await, arr(&["2", "3"]));
    assert_eq!(c.cmd(&["SISMEMBER", "a", "1"]).await, int(1));
    assert_eq!(
        c.cmd(&["SMISMEMBER", "a", "1", "9"]).await,
        Frame::Array(vec![int(1), int(0)])
    );
    assert_eq!(c.cmd(&["SMOVE", "a", "b", "1"]).await, int(1));
    assert_eq!(c.cmd(&["SCARD", "b"]).await, int(4));
    assert_eq!(c.cmd(&["SREM", "a", "2", "3"]).await, int(2));
    assert_eq!(c.cmd(&["EXISTS", "a"]).await, int(0));
    let Frame::Array(popped) = c.cmd(&["SPOP", "b", "10"]).await else {
        panic!()
    };
    assert_eq!(popped.len(), 4);
    assert_eq!(c.cmd(&["EXISTS", "b"]).await, int(0));
}

#[tokio::test]
async fn sorted_sets() {
    let s = TestServer::start(&[]).await;
    let mut c = s.client().await;
    assert_eq!(
        c.cmd(&["ZADD", "z", "1", "a", "2", "b", "3", "c"]).await,
        int(3)
    );
    assert_eq!(
        c.cmd(&["ZADD", "z", "NX", "10", "a", "4", "d"]).await,
        int(1)
    );
    assert_eq!(c.cmd(&["ZADD", "z", "XX", "CH", "5", "a"]).await, int(1));
    assert_eq!(c.cmd(&["ZADD", "z", "GT", "1", "a"]).await, int(0));
    assert_eq!(c.cmd(&["ZSCORE", "z", "a"]).await, bulk("5"));
    assert_eq!(c.cmd(&["ZADD", "z", "INCR", "0.5", "a"]).await, bulk("5.5"));
    assert_eq!(
        c.cmd(&["ZRANGE", "z", "0", "-1"]).await,
        arr(&["b", "c", "d", "a"])
    );
    assert_eq!(
        c.cmd(&["ZRANGE", "z", "0", "1", "REV", "WITHSCORES"]).await,
        arr(&["a", "5.5", "d", "4"])
    );
    assert_eq!(c.cmd(&["ZREVRANGE", "z", "0", "0"]).await, arr(&["a"]));
    assert_eq!(
        c.cmd(&["ZRANGEBYSCORE", "z", "(2", "+inf", "LIMIT", "1", "2"])
            .await,
        arr(&["d", "a"])
    );
    assert_eq!(
        c.cmd(&["ZREVRANGEBYSCORE", "z", "4", "-inf"]).await,
        arr(&["d", "c", "b"])
    );
    assert_eq!(
        c.cmd(&["ZRANGE", "z", "4", "(3", "BYSCORE", "REV"]).await,
        arr(&["d"])
    );
    assert_eq!(c.cmd(&["ZCOUNT", "z", "2", "4"]).await, int(3));
    assert_eq!(c.cmd(&["ZRANK", "z", "a"]).await, int(3));
    assert_eq!(
        c.cmd(&["ZREVRANK", "z", "a", "WITHSCORE"]).await,
        Frame::Array(vec![int(0), bulk("5.5")])
    );
    assert_eq!(c.cmd(&["ZINCRBY", "z", "-5", "a"]).await, bulk("0.5"));
    assert_eq!(c.cmd(&["ZPOPMIN", "z"]).await, arr(&["a", "0.5"]));
    assert_eq!(
        c.cmd(&["ZPOPMAX", "z", "2"]).await,
        arr(&["d", "4", "c", "3"])
    );
    assert_eq!(c.cmd(&["ZCARD", "z"]).await, int(1));
    assert!(is_error(
        &c.cmd(&["ZADD", "z", "x", "m"]).await,
        "ERR value is not a valid float"
    ));
    assert!(is_error(
        &c.cmd(&["ZADD", "z", "NX", "XX", "1", "m"]).await,
        "ERR XX and NX"
    ));

    // Lexicographic ranges (all scores equal).
    c.cmd(&[
        "ZADD", "lex", "0", "apple", "0", "banana", "0", "cherry", "0", "date",
    ])
    .await;
    assert_eq!(
        c.cmd(&["ZRANGEBYLEX", "lex", "[b", "(d"]).await,
        arr(&["banana", "cherry"])
    );
    assert_eq!(
        c.cmd(&["ZREVRANGEBYLEX", "lex", "+", "-", "LIMIT", "0", "2"])
            .await,
        arr(&["date", "cherry"])
    );
    assert_eq!(c.cmd(&["ZLEXCOUNT", "lex", "-", "+"]).await, int(4));

    // Store operations with weights.
    c.cmd(&["ZADD", "s1", "1", "x", "2", "y"]).await;
    c.cmd(&["ZADD", "s2", "10", "y", "20", "z"]).await;
    assert_eq!(
        c.cmd(&["ZUNIONSTORE", "u", "2", "s1", "s2", "WEIGHTS", "2", "1"])
            .await,
        int(3)
    );
    assert_eq!(
        c.cmd(&["ZRANGE", "u", "0", "-1", "WITHSCORES"]).await,
        arr(&["x", "2", "y", "14", "z", "20"])
    );
    assert_eq!(
        c.cmd(&["ZINTERSTORE", "i", "2", "s1", "s2", "AGGREGATE", "MAX"])
            .await,
        int(1)
    );
    assert_eq!(c.cmd(&["ZSCORE", "i", "y"]).await, bulk("10"));
    assert_eq!(
        c.cmd(&["ZREMRANGEBYSCORE", "u", "-inf", "(14"]).await,
        int(1)
    );
    assert_eq!(c.cmd(&["ZREMRANGEBYRANK", "u", "0", "-1"]).await, int(2));
    assert_eq!(c.cmd(&["EXISTS", "u"]).await, int(0));
}

#[tokio::test]
async fn large_sorted_set_ranks_are_correct() {
    let s = TestServer::start(&[]).await;
    let mut c = s.client().await;
    let mut args = vec!["ZADD".to_string(), "big".to_string()];
    for i in 0..5000 {
        args.push(((i * 7919) % 5000).to_string()); // scores in scrambled order
        args.push(format!("m{i}"));
    }
    let refs: Vec<&str> = args.iter().map(String::as_str).collect();
    assert_eq!(c.cmd(&refs).await, int(5000));
    for score in [0, 1, 2500, 4999] {
        let Frame::Array(found) = c
            .cmd(&[
                "ZRANGEBYSCORE",
                "big",
                &score.to_string(),
                &score.to_string(),
            ])
            .await
        else {
            panic!()
        };
        let Frame::Bulk(member) = &found[0] else {
            panic!()
        };
        let member = String::from_utf8_lossy(member).into_owned();
        assert_eq!(c.cmd(&["ZRANK", "big", &member]).await, int(score));
    }
    assert_eq!(c.cmd(&["ZCOUNT", "big", "1000", "(2000"]).await, int(1000));
}

#[tokio::test]
async fn errors() {
    let s = TestServer::start(&[]).await;
    let mut c = s.client().await;
    c.cmd(&["SET", "str", "v"]).await;
    for cmd in [
        vec!["LPUSH", "str", "x"],
        vec!["HGET", "str", "f"],
        vec!["SADD", "str", "m"],
        vec!["ZADD", "str", "1", "m"],
    ] {
        assert!(is_error(&c.cmd(&cmd).await, "WRONGTYPE"), "{cmd:?}");
    }
    assert!(is_error(
        &c.cmd(&["NOSUCHCMD", "a"]).await,
        "ERR unknown command 'NOSUCHCMD'"
    ));
    assert!(is_error(
        &c.cmd(&["GET"]).await,
        "ERR wrong number of arguments for 'get'"
    ));
    assert!(is_error(
        &c.cmd(&["SET", "a", "b", "BOGUS"]).await,
        "ERR syntax error"
    ));
    // The connection still works after errors.
    assert_eq!(c.cmd(&["PING"]).await, Frame::Simple("PONG".into()));
}

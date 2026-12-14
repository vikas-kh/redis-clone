//! Server features: pipelining, transactions, pub/sub, blocking commands,
//! authentication, client limits, MONITOR, concurrency.

#[macro_use]
mod common;

use std::time::{Duration, Instant};

use common::*;
use redis_clone::frame::Frame;

#[tokio::test]
async fn pipelining_many_commands_in_one_write() {
    let s = TestServer::start(&[]).await;
    let mut c = s.client().await;
    let mut batch = Vec::new();
    for i in 0..1000 {
        let cmd = format!(
            "*3\r\n$3\r\nSET\r\n${}\r\nk{i}\r\n$1\r\nv\r\n",
            format!("k{i}").len()
        );
        batch.extend_from_slice(cmd.as_bytes());
    }
    batch.extend_from_slice(b"*1\r\n$6\r\nDBSIZE\r\n");
    c.send_raw(&batch).await;
    for _ in 0..1000 {
        assert_eq!(c.read().await, ok());
    }
    assert_eq!(c.read().await, int(1000));
}

#[tokio::test]
async fn inline_commands_work() {
    let s = TestServer::start(&[]).await;
    let mut c = s.client().await;
    c.send_raw(b"SET greeting hello\r\nGET greeting\r\n\r\nPING\r\n")
        .await;
    assert_eq!(c.read().await, ok());
    assert_eq!(c.read().await, bulk("hello"));
    assert_eq!(c.read().await, Frame::Simple("PONG".into()));
}

#[tokio::test]
async fn protocol_error_closes_connection() {
    let s = TestServer::start(&[]).await;
    let mut c = s.client().await;
    c.send_raw(b"*1\r\n?bad\r\n").await;
    assert!(is_error(&c.read().await, "ERR Protocol error"));
    assert!(c.try_read(500).await.is_none());
}

#[tokio::test]
async fn transactions() {
    let s = TestServer::start(&[]).await;
    let mut c = s.client().await;
    assert_eq!(c.cmd(&["MULTI"]).await, ok());
    assert_eq!(
        c.cmd(&["SET", "a", "1"]).await,
        Frame::Simple("QUEUED".into())
    );
    assert_eq!(c.cmd(&["INCR", "a"]).await, Frame::Simple("QUEUED".into()));
    assert_eq!(
        c.cmd(&["LPUSH", "a", "x"]).await,
        Frame::Simple("QUEUED".into())
    );
    let Frame::Array(replies) = c.cmd(&["EXEC"]).await else {
        panic!()
    };
    assert_eq!(replies[0], ok());
    assert_eq!(replies[1], int(2));
    assert!(is_error(&replies[2], "WRONGTYPE")); // runtime errors don't abort the rest

    // DISCARD drops the queue.
    c.cmd(&["MULTI"]).await;
    c.cmd(&["SET", "a", "999"]).await;
    assert_eq!(c.cmd(&["DISCARD"]).await, ok());
    assert_eq!(c.cmd(&["GET", "a"]).await, bulk("2"));

    // A command error while queueing aborts EXEC.
    c.cmd(&["MULTI"]).await;
    assert!(is_error(&c.cmd(&["GET"]).await, "ERR wrong number"));
    c.cmd(&["SET", "a", "3"]).await;
    assert!(is_error(&c.cmd(&["EXEC"]).await, "EXECABORT"));
    assert_eq!(c.cmd(&["GET", "a"]).await, bulk("2"));

    assert!(is_error(&c.cmd(&["EXEC"]).await, "ERR EXEC without MULTI"));
    c.cmd(&["MULTI"]).await;
    assert!(is_error(
        &c.cmd(&["MULTI"]).await,
        "ERR MULTI calls can not be nested"
    ));
    assert!(is_error(
        &c.cmd(&["WATCH", "a"]).await,
        "ERR WATCH inside MULTI"
    ));
    c.cmd(&["DISCARD"]).await;
}

#[tokio::test]
async fn watch_aborts_when_key_changes() {
    let s = TestServer::start(&[]).await;
    let mut c1 = s.client().await;
    let mut c2 = s.client().await;
    c1.cmd(&["SET", "balance", "100"]).await;

    // Optimistic lock fails if someone else writes in between.
    assert_eq!(c1.cmd(&["WATCH", "balance"]).await, ok());
    c1.cmd(&["MULTI"]).await;
    c1.cmd(&["INCRBY", "balance", "10"]).await;
    c2.cmd(&["SET", "balance", "0"]).await;
    assert_eq!(c1.cmd(&["EXEC"]).await, Frame::NullArray);
    assert_eq!(c1.cmd(&["GET", "balance"]).await, bulk("0"));

    // ...and succeeds if nobody did.
    c1.cmd(&["WATCH", "balance"]).await;
    c1.cmd(&["MULTI"]).await;
    c1.cmd(&["INCRBY", "balance", "10"]).await;
    assert_eq!(c1.cmd(&["EXEC"]).await, Frame::Array(vec![int(10)]));

    // UNWATCH forgets the keys.
    c1.cmd(&["WATCH", "balance"]).await;
    c2.cmd(&["SET", "balance", "5"]).await;
    c1.cmd(&["UNWATCH"]).await;
    c1.cmd(&["MULTI"]).await;
    c1.cmd(&["GET", "balance"]).await;
    assert_eq!(c1.cmd(&["EXEC"]).await, Frame::Array(vec![bulk("5")]));
}

#[tokio::test]
async fn pubsub() {
    let s = TestServer::start(&[]).await;
    let mut sub = s.client().await;
    let mut psub = s.client().await;
    let mut publisher = s.client().await;

    assert_eq!(
        sub.cmd(&["SUBSCRIBE", "news", "sport"]).await,
        Frame::Array(vec![bulk("subscribe"), bulk("news"), int(1)])
    );
    assert_eq!(
        sub.read().await,
        Frame::Array(vec![bulk("subscribe"), bulk("sport"), int(2)])
    );
    assert_eq!(
        psub.cmd(&["PSUBSCRIBE", "news.*"]).await,
        Frame::Array(vec![bulk("psubscribe"), bulk("news.*"), int(1)])
    );

    assert_eq!(publisher.cmd(&["PUBLISH", "news", "hello"]).await, int(1));
    assert_eq!(
        sub.read().await,
        Frame::Array(vec![bulk("message"), bulk("news"), bulk("hello")])
    );
    assert_eq!(
        publisher.cmd(&["PUBLISH", "news.tech", "rust"]).await,
        int(1)
    );
    assert_eq!(
        psub.read().await,
        Frame::Array(vec![
            bulk("pmessage"),
            bulk("news.*"),
            bulk("news.tech"),
            bulk("rust")
        ])
    );
    assert_eq!(publisher.cmd(&["PUBLISH", "nobody", "x"]).await, int(0));
    assert_eq!(
        publisher.cmd(&["PUBSUB", "CHANNELS"]).await,
        arr(&["news", "sport"])
    );
    assert_eq!(
        publisher.cmd(&["PUBSUB", "NUMSUB", "news"]).await,
        Frame::Array(vec![bulk("news"), int(1)])
    );
    assert_eq!(publisher.cmd(&["PUBSUB", "NUMPAT"]).await, int(1));

    // Only pub/sub commands are allowed while subscribed.
    assert!(is_error(
        &sub.cmd(&["GET", "x"]).await,
        "ERR Can't execute 'get'"
    ));
    assert_eq!(
        sub.cmd(&["PING"]).await,
        Frame::Array(vec![bulk("pong"), bulk("")])
    );

    assert_eq!(
        sub.cmd(&["UNSUBSCRIBE"]).await,
        Frame::Array(vec![bulk("unsubscribe"), bulk("news"), int(1)])
    );
    assert_eq!(
        sub.read().await,
        Frame::Array(vec![bulk("unsubscribe"), bulk("sport"), int(0)])
    );
    assert_eq!(sub.cmd(&["GET", "x"]).await, nil()); // back to normal mode
    assert_eq!(publisher.cmd(&["PUBLISH", "news", "again"]).await, int(0));

    // Disconnecting cleans up subscriptions.
    drop(psub);
    eventually(2, || {
        let db = s.handle.as_ref().unwrap().db();
        async move { db.lock().pubsub.pattern_count() == 0 }
    })
    .await;
}

#[tokio::test]
async fn blpop_waits_for_a_push() {
    let s = TestServer::start(&[]).await;
    let mut waiter = s.client().await;
    let mut pusher = s.client().await;

    waiter.send(&["BLPOP", "jobs", "other", "5"]).await;
    assert!(waiter.try_read(200).await.is_none(), "should block");
    assert!(pusher
        .cmd(&["INFO", "clients"])
        .await
        .to_bytes()
        .windows(17)
        .any(|w| w == b"blocked_clients:1"));
    pusher.cmd(&["RPUSH", "jobs", "job-1"]).await;
    assert_eq!(waiter.read().await, arr(&["jobs", "job-1"]));
    assert_eq!(pusher.cmd(&["EXISTS", "jobs"]).await, int(0));

    // Data already there: returns immediately.
    pusher.cmd(&["RPUSH", "jobs", "a", "b"]).await;
    assert_eq!(
        waiter.cmd(&["BRPOP", "jobs", "1"]).await,
        arr(&["jobs", "b"])
    );

    // BLMOVE moves an element once one appears.
    waiter
        .send(&["BLMOVE", "src", "dst", "LEFT", "RIGHT", "5"])
        .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    pusher.cmd(&["LPUSH", "src", "x"]).await;
    assert_eq!(waiter.read().await, bulk("x"));
    assert_eq!(pusher.cmd(&["LRANGE", "dst", "0", "-1"]).await, arr(&["x"]));
}

#[tokio::test]
async fn blpop_times_out() {
    let s = TestServer::start(&[]).await;
    let mut c = s.client().await;
    let started = Instant::now();
    assert_eq!(c.cmd(&["BLPOP", "empty", "0.3"]).await, Frame::NullArray);
    let waited = started.elapsed();
    assert!(
        waited >= Duration::from_millis(280) && waited < Duration::from_secs(2),
        "{waited:?}"
    );
    assert!(is_error(
        &c.cmd(&["BLPOP", "empty", "-1"]).await,
        "ERR timeout is negative"
    ));
    // Inside MULTI a blocking command never blocks.
    c.cmd(&["MULTI"]).await;
    c.cmd(&["BLPOP", "empty", "0"]).await;
    assert_eq!(c.cmd(&["EXEC"]).await, Frame::Array(vec![Frame::NullArray]));
}

#[tokio::test]
async fn authentication() {
    let s = TestServer::start(&["--requirepass", "s3cret"]).await;
    let mut c = s.client().await;
    assert!(is_error(&c.cmd(&["GET", "k"]).await, "NOAUTH"));
    assert!(is_error(&c.cmd(&["AUTH", "wrong"]).await, "WRONGPASS"));
    assert_eq!(c.cmd(&["AUTH", "s3cret"]).await, ok());
    assert_eq!(c.cmd(&["SET", "k", "v"]).await, ok());

    let mut c2 = s.client().await;
    assert_eq!(c2.cmd(&["AUTH", "default", "s3cret"]).await, ok());
    assert_eq!(c2.cmd(&["GET", "k"]).await, bulk("v"));

    let mut c3 = s.client().await;
    let Frame::Array(hello) = c3.cmd(&["HELLO", "2", "AUTH", "default", "s3cret"]).await else {
        panic!()
    };
    assert_eq!(hello[0], bulk("server"));
    assert_eq!(c3.cmd(&["GET", "k"]).await, bulk("v"));
}

#[tokio::test]
async fn max_clients_is_enforced() {
    let s = TestServer::start(&["--maxclients", "2"]).await;
    let mut a = s.client().await;
    let mut b = s.client().await;
    assert_eq!(a.cmd(&["PING"]).await, Frame::Simple("PONG".into()));
    assert_eq!(b.cmd(&["PING"]).await, Frame::Simple("PONG".into()));
    let mut c = s.client().await;
    assert!(is_error(
        &c.read().await,
        "ERR max number of clients reached"
    ));
    drop(a);
    // A slot frees up once a client leaves.
    eventually(2, || async {
        let mut d = s.client().await;
        d.send(&["PING"]).await;
        d.try_read(200).await == Some(Frame::Simple("PONG".into()))
    })
    .await;
}

#[tokio::test]
async fn monitor_streams_commands() {
    let s = TestServer::start(&[]).await;
    let mut mon = s.client().await;
    let mut c = s.client().await;
    assert_eq!(mon.cmd(&["MONITOR"]).await, ok());
    c.cmd(&["SET", "watched", "value with \"quotes\""]).await;
    let Frame::Simple(line) = mon.read().await else {
        panic!()
    };
    assert!(
        line.contains(r#""SET" "watched" "value with \"quotes\"""#),
        "{line}"
    );
}

#[tokio::test]
async fn admin_commands() {
    let s = TestServer::start(&[]).await;
    let mut c = s.client().await;
    let id = c.get_str(&["CLIENT", "ID"]).await;
    assert!(id.parse::<u64>().is_ok());
    assert_eq!(c.cmd(&["CLIENT", "GETNAME"]).await, nil());
    assert_eq!(c.cmd(&["CLIENT", "SETNAME", "tester"]).await, ok());
    assert_eq!(c.cmd(&["CLIENT", "GETNAME"]).await, bulk("tester"));
    assert!(c.get_str(&["CLIENT", "LIST"]).await.contains("name=tester"));
    assert_eq!(c.info_field("server", "redis_version").await, "7.2.0");
    assert_eq!(c.info_field("replication", "role").await, "master");
    assert!(
        c.get_str(&["COMMAND", "COUNT"])
            .await
            .parse::<u64>()
            .unwrap()
            > 140
    );
    assert_eq!(
        c.cmd(&["CONFIG", "GET", "appendonly"]).await,
        arr(&["appendonly", "no"])
    );
    assert_eq!(c.cmd(&["SELECT", "0"]).await, ok());
    assert!(is_error(
        &c.cmd(&["SELECT", "1"]).await,
        "ERR DB index is out of range"
    ));
    assert_eq!(c.cmd(&["ECHO", "hi"]).await, bulk("hi"));
    let Frame::Array(t) = c.cmd(&["TIME"]).await else {
        panic!()
    };
    assert_eq!(t.len(), 2);
    assert_eq!(
        c.cmd(&["ROLE"]).await,
        Frame::Array(vec![bulk("master"), int(0), Frame::Array(vec![])])
    );
    assert_eq!(c.cmd(&["RESET"]).await, Frame::Simple("RESET".into()));
    assert_eq!(c.cmd(&["QUIT"]).await, ok());
    assert!(c.try_read(300).await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_increments_are_atomic() {
    let s = TestServer::start(&[]).await;
    let mut tasks = Vec::new();
    for _ in 0..20 {
        let addr = s.addr();
        tasks.push(tokio::spawn(async move {
            let mut c = TestClient::connect(addr).await;
            for _ in 0..200 {
                c.cmd(&["INCR", "counter"]).await;
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    let mut c = s.client().await;
    assert_eq!(c.cmd(&["GET", "counter"]).await, bulk("4000"));
}

#[tokio::test]
async fn shutdown_command_stops_server() {
    let mut s = TestServer::start(&[]).await;
    let mut c = s.client().await;
    c.send(&["SHUTDOWN", "NOSAVE"]).await;
    assert!(c.try_read(500).await.is_none());
    let handle = s.handle.take().unwrap();
    tokio::time::timeout(Duration::from_secs(5), handle.wait())
        .await
        .unwrap()
        .unwrap();
}

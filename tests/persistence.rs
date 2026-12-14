//! Data survives restarts: append-only file, snapshots, AOF rewrite.

#[macro_use]
mod common;

use common::*;
use redis_clone::frame::Frame;

async fn write_sample_data(c: &mut TestClient) {
    c.cmd(&["SET", "str", "hello"]).await;
    c.cmd(&["SET", "ttl", "v", "EX", "1000"]).await;
    c.cmd(&["RPUSH", "list", "a", "b", "c"]).await;
    c.cmd(&["HSET", "hash", "f1", "v1", "f2", "v2"]).await;
    c.cmd(&["SADD", "set", "x", "y"]).await;
    c.cmd(&["ZADD", "zset", "1.5", "m1", "2", "m2"]).await;
    c.cmd(&["INCR", "counter"]).await;
    c.cmd(&["INCRBYFLOAT", "float", "0.1"]).await;
    c.cmd(&["SET", "gone", "x"]).await;
    c.cmd(&["DEL", "gone"]).await;
}

async fn check_sample_data(c: &mut TestClient) {
    assert_eq!(c.cmd(&["GET", "str"]).await, bulk("hello"));
    let ttl: i64 = c.get_str(&["TTL", "ttl"]).await.parse().unwrap();
    assert!((990..=1000).contains(&ttl), "ttl {ttl}");
    assert_eq!(
        c.cmd(&["LRANGE", "list", "0", "-1"]).await,
        arr(&["a", "b", "c"])
    );
    assert_eq!(c.cmd(&["HGET", "hash", "f2"]).await, bulk("v2"));
    assert_eq!(c.cmd(&["SMEMBERS", "set"]).await, arr(&["x", "y"]));
    assert_eq!(
        c.cmd(&["ZRANGE", "zset", "0", "-1", "WITHSCORES"]).await,
        arr(&["m1", "1.5", "m2", "2"])
    );
    assert_eq!(c.cmd(&["GET", "counter"]).await, bulk("1"));
    assert_eq!(c.cmd(&["GET", "float"]).await, bulk("0.1"));
    assert_eq!(c.cmd(&["EXISTS", "gone"]).await, int(0));
}

#[tokio::test]
async fn aof_survives_restart() {
    let s = TestServer::start(&["--appendonly", "yes", "--appendfsync", "always"]).await;
    let mut c = s.client().await;
    write_sample_data(&mut c).await;
    drop(c);

    let s = s.restart().await;
    let mut c = s.client().await;
    check_sample_data(&mut c).await;
    assert_eq!(c.info_field("persistence", "aof_enabled").await, "1");
}

#[tokio::test]
async fn snapshot_survives_restart() {
    let s = TestServer::start(&[]).await;
    let mut c = s.client().await;
    write_sample_data(&mut c).await;
    assert_eq!(c.cmd(&["SAVE"]).await, ok());
    assert_eq!(
        c.info_field("persistence", "rdb_changes_since_last_save")
            .await,
        "0"
    );
    drop(c);
    assert!(s.dir.join("dump.rcdb").exists());

    let s = s.restart().await;
    let mut c = s.client().await;
    check_sample_data(&mut c).await;
}

#[tokio::test]
async fn shutdown_saves_snapshot_when_rules_are_set() {
    let s = TestServer::start(&["--save", "3600 1"]).await;
    let mut c = s.client().await;
    c.cmd(&["SET", "k", "saved-on-exit"]).await;
    drop(c);
    let s = s.restart().await;
    let mut c = s.client().await;
    assert_eq!(c.cmd(&["GET", "k"]).await, bulk("saved-on-exit"));
}

#[tokio::test]
async fn bgsave_runs_in_background() {
    let s = TestServer::start(&[]).await;
    let mut c = s.client().await;
    c.cmd(&["SET", "k", "v"]).await;
    let before: u64 = c.get_str(&["LASTSAVE"]).await.parse().unwrap();
    assert_eq!(
        c.cmd(&["BGSAVE"]).await,
        Frame::Simple("Background saving started".into())
    );
    eventually(5, || {
        let dir = s.dir.clone();
        async move { dir.join("dump.rcdb").exists() }
    })
    .await;
    let mut c2 = s.client().await;
    wait_until!(
        5,
        c2.info_field("persistence", "rdb_bgsave_in_progress").await == "0"
    );
    let after: u64 = c.get_str(&["LASTSAVE"]).await.parse().unwrap();
    assert!(after >= before);
}

#[tokio::test]
async fn aof_rewrite_compacts_and_keeps_concurrent_writes() {
    let s = TestServer::start(&["--appendonly", "yes"]).await;
    let mut c = s.client().await;
    for _ in 0..2000 {
        c.cmd(&["INCR", "counter"]).await;
    }
    let aof = s.dir.join("appendonly.aof");
    let mut c2 = s.client().await;
    wait_until!(
        5,
        c2.info_field("persistence", "aof_current_size")
            .await
            .parse::<u64>()
            .unwrap()
            > 0
    );
    let size_before: u64 = c
        .info_field("persistence", "aof_current_size")
        .await
        .parse()
        .unwrap();

    assert_eq!(
        c.cmd(&["BGREWRITEAOF"]).await,
        Frame::Simple("Background append only file rewriting started".into())
    );
    // Writes while the rewrite runs must not be lost.
    for i in 0..100 {
        c.cmd(&["SET", &format!("during:{i}"), "x"]).await;
    }
    wait_until!(
        5,
        c2.info_field("persistence", "aof_rewrite_in_progress")
            .await
            == "0"
    );
    c.cmd(&["SET", "after", "rewrite"]).await;

    let size_after: u64 = c
        .info_field("persistence", "aof_base_size")
        .await
        .parse()
        .unwrap();
    assert!(
        size_after < size_before,
        "rewrite should shrink the file: {size_before} -> {size_after}"
    );
    drop(c);
    drop(c2);
    assert!(aof.exists());

    let s = s.restart().await;
    let mut c = s.client().await;
    assert_eq!(c.cmd(&["GET", "counter"]).await, bulk("2000"));
    assert_eq!(c.cmd(&["GET", "during:99"]).await, bulk("x"));
    assert_eq!(c.cmd(&["GET", "after"]).await, bulk("rewrite"));
    assert_eq!(c.cmd(&["DBSIZE"]).await, int(102));
}

#[tokio::test]
async fn truncated_aof_is_repaired() {
    let dir = std::env::temp_dir().join(format!("redis-clone-trunc-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    // One complete command, then half of another (as if power failed mid-write).
    std::fs::write(
        dir.join("appendonly.aof"),
        b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n*3\r\n$3\r\nSET\r\n$1\r\nb",
    )
    .unwrap();
    let s = TestServer::start_in(dir.clone(), &["--appendonly", "yes"]).await;
    let mut c = s.client().await;
    assert_eq!(c.cmd(&["GET", "a"]).await, bulk("1"));
    assert_eq!(c.cmd(&["EXISTS", "b"]).await, int(0));
    // New writes append cleanly after the repaired end.
    c.cmd(&["SET", "c", "3"]).await;
    drop(c);
    let s = s.restart().await;
    let mut c = s.client().await;
    assert_eq!(
        c.cmd(&["MGET", "a", "c"]).await,
        Frame::Array(vec![bulk("1"), bulk("3")])
    );
}

#[tokio::test]
async fn expired_keys_do_not_come_back() {
    let s = TestServer::start(&["--appendonly", "yes", "--appendfsync", "always"]).await;
    let mut c = s.client().await;
    c.cmd(&["SET", "short", "v", "PX", "100"]).await;
    c.cmd(&["SET", "long", "v", "EX", "100"]).await;
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    drop(c);
    let s = s.restart().await;
    let mut c = s.client().await;
    assert_eq!(c.cmd(&["EXISTS", "short"]).await, int(0));
    assert_eq!(c.cmd(&["EXISTS", "long"]).await, int(1));
}

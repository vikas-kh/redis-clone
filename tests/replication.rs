//! Master → replica replication.

#[macro_use]
mod common;

use common::*;
use redis_clone::frame::Frame;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replica_receives_existing_and_new_data() {
    let master = TestServer::start(&[]).await;
    let mut m = master.client().await;
    m.cmd(&["SET", "before", "sync"]).await;
    m.cmd(&["RPUSH", "list", "a", "b"]).await;
    m.cmd(&["SET", "ttl", "v", "EX", "500"]).await;

    let replicaof = format!("127.0.0.1 {}", master.port());
    let replica = TestServer::start(&["--replicaof", &replicaof]).await;
    let mut r = replica.client().await;

    wait_until!(5, r.cmd(&["GET", "before"]).await == bulk("sync"));
    assert_eq!(
        r.cmd(&["LRANGE", "list", "0", "-1"]).await,
        arr(&["a", "b"])
    );
    let ttl: i64 = r.get_str(&["TTL", "ttl"]).await.parse().unwrap();
    assert!(ttl > 490, "ttl {ttl}");

    // Live writes stream over.
    m.cmd(&["SET", "after", "sync"]).await;
    m.cmd(&["INCR", "counter"]).await;
    m.cmd(&["DEL", "before"]).await;
    m.cmd(&["SPOP", "missing"]).await;
    m.cmd(&["SADD", "s", "1", "2", "3"]).await;
    m.cmd(&["SPOP", "s"]).await; // random: replicated as SREM of the exact member
    m.cmd(&["SET", "marker", "done"]).await;
    wait_until!(5, r.cmd(&["GET", "marker"]).await == bulk("done"));
    assert_eq!(r.cmd(&["GET", "counter"]).await, bulk("1"));
    assert_eq!(r.cmd(&["GET", "after"]).await, bulk("sync"));
    assert_eq!(r.cmd(&["EXISTS", "before"]).await, int(0));
    assert_eq!(
        r.cmd(&["SMEMBERS", "s"]).await,
        m.cmd(&["SMEMBERS", "s"]).await
    );

    // Replicas are read-only.
    assert!(is_error(&r.cmd(&["SET", "x", "1"]).await, "READONLY"));
    assert_eq!(r.info_field("replication", "role").await, "slave");
    assert_eq!(
        r.info_field("replication", "master_link_status").await,
        "up"
    );
    assert_eq!(m.info_field("replication", "connected_slaves").await, "1");
    let Frame::Array(role) = r.cmd(&["ROLE"]).await else {
        panic!()
    };
    assert_eq!(role[0], bulk("slave"));

    // Promote the replica.
    assert_eq!(r.cmd(&["REPLICAOF", "NO", "ONE"]).await, ok());
    assert_eq!(r.cmd(&["SET", "x", "1"]).await, ok());
    assert_eq!(r.info_field("replication", "role").await, "master");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicaof_command_at_runtime() {
    let master = TestServer::start(&[]).await;
    let mut m = master.client().await;
    m.cmd(&["SET", "k", "from-master"]).await;

    let replica = TestServer::start(&[]).await;
    let mut r = replica.client().await;
    r.cmd(&["SET", "local", "will be replaced"]).await;
    assert_eq!(
        r.cmd(&["REPLICAOF", "127.0.0.1", &master.port().to_string()])
            .await,
        ok()
    );
    wait_until!(5, r.cmd(&["GET", "k"]).await == bulk("from-master"));
    assert_eq!(r.cmd(&["EXISTS", "local"]).await, int(0)); // full resync replaces local data

    // Transactions replicate too.
    m.cmd(&["MULTI"]).await;
    m.cmd(&["SET", "t1", "a"]).await;
    m.cmd(&["SET", "t2", "b"]).await;
    m.cmd(&["EXEC"]).await;
    wait_until!(5, r.cmd(&["GET", "t2"]).await == bulk("b"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replica_authenticates_with_masterauth() {
    let master = TestServer::start(&["--requirepass", "pw"]).await;
    let mut m = master.client().await;
    m.cmd(&["AUTH", "pw"]).await;
    m.cmd(&["SET", "secret", "data"]).await;

    let replicaof = format!("127.0.0.1 {}", master.port());
    let replica = TestServer::start(&["--replicaof", &replicaof, "--masterauth", "pw"]).await;
    let mut r = replica.client().await;
    wait_until!(5, r.cmd(&["GET", "secret"]).await == bulk("data"));
}

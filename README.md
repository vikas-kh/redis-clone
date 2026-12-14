# redis-clone

A Redis-compatible in-memory data store written in Rust with [Tokio](https://tokio.rs).

It speaks the real Redis protocol (RESP2), so the official `redis-cli`, `redis-benchmark`
and normal Redis client libraries work with it unchanged.

```text
$ cargo run --release
$ redis-cli -p 6380
127.0.0.1:6380> SET user:1 vikas EX 60
OK
127.0.0.1:6380> ZADD scores 10 alice 20 bob
(integer) 2
127.0.0.1:6380> ZRANGE scores 0 -1 WITHSCORES
1) "alice"
2) "10"
3) "bob"
4) "20"
```

## Features

| Area | What works |
|---|---|
| **Protocol** | RESP2 parser and encoder, pipelining, inline commands (`telnet`/`nc`), binary-safe values |
| **Strings** | `GET SET` (NX/XX/GET/EX/PX/EXAT/PXAT/KEEPTTL), `MGET MSET MSETNX`, `INCR`/`DECR` family, `INCRBYFLOAT`, `APPEND`, `GETRANGE SETRANGE`, `GETEX GETDEL GETSET`, … |
| **Keys** | `DEL EXISTS TYPE RENAME COPY KEYS SCAN RANDOMKEY DBSIZE FLUSHALL`, `EXPIRE` family with NX/XX/GT/LT, `TTL PTTL EXPIRETIME PERSIST` |
| **Lists** | `LPUSH RPUSH LPOP RPOP LRANGE LINDEX LSET LREM LTRIM LINSERT LPOS LMOVE`, blocking `BLPOP BRPOP BLMOVE` |
| **Hashes** | `HSET HGET HMGET HGETALL HDEL HINCRBY HINCRBYFLOAT HRANDFIELD HSCAN`, … |
| **Sets** | `SADD SREM SMEMBERS SPOP SRANDMEMBER SINTER SUNION SDIFF` (+ `STORE` variants), `SINTERCARD SSCAN`, … |
| **Sorted sets** | A skip list with rank spans: `ZADD` (all flags), `ZRANGE` (BYSCORE/BYLEX/REV/LIMIT), `ZRANK` with WITHSCORE, `ZPOPMIN/MAX`, `ZUNIONSTORE ZINTERSTORE` with WEIGHTS/AGGREGATE, `ZSCAN`, … |
| **Expiry** | Lazy on access, plus an active background sweep, so unused keys are freed too |
| **Transactions** | `MULTI EXEC DISCARD`, optimistic locking with `WATCH UNWATCH` |
| **Pub/Sub** | `SUBSCRIBE PSUBSCRIBE PUBLISH UNSUBSCRIBE PUNSUBSCRIBE PUBSUB` with glob patterns |
| **Persistence** | Append-only file (fsync `always`/`everysec`/`no`), background AOF rewrite, auto rewrite, repair of a truncated tail, binary snapshots with a checksum, `SAVE BGSAVE`, auto-save rules |
| **Replication** | `--replicaof host port` or `REPLICAOF` at runtime: full sync then live streaming, read-only replicas, automatic reconnect, `masterauth` |
| **Security & limits** | `requirepass` / `AUTH` / `HELLO AUTH`, `maxclients` |
| **Admin** | `INFO` (server, clients, persistence, stats, replication, keyspace), `CONFIG GET`, `CLIENT LIST/ID/SETNAME/…`, `MONITOR`, `COMMAND`, `ROLE`, `SHUTDOWN [NOSAVE|SAVE]` |

About 150 commands in total (`redis-cli -p 6380 COMMAND COUNT`).

## Quick start

You need Rust 1.87 or newer (`rustup` from <https://rustup.rs>).

```bash
cargo run --release                                   # port 6380, data in memory only
cargo run --release -- --appendonly yes               # log every write to appendonly.aof
cargo run --release -- --port 7000 --requirepass pw   # custom port and password
cargo run --release -- --help                         # every option
```

The default port is **6380**, so it can run next to a real Redis on 6379.

### Options

| Flag | Default | Meaning |
|---|---|---|
| `--bind` | `127.0.0.1` | Address to listen on |
| `-p, --port` | `6380` | Port (`0` = pick any free port) |
| `--requirepass` | none | Password clients must send with `AUTH` |
| `--maxclients` | `10000` | Extra clients are refused with an error |
| `--dir` | `.` | Folder for data files |
| `--dbfilename` | `dump.rcdb` | Snapshot file name |
| `--save` | `"3600 1 300 100 60 10000"` | Auto-snapshot rules: "after N seconds, if M keys changed". `""` turns them off |
| `--appendonly` | `no` | Turn on the append-only file |
| `--appendfilename` | `appendonly.aof` | AOF file name |
| `--appendfsync` | `everysec` | `always`, `everysec` or `no` |
| `--auto-aof-rewrite-percentage` | `100` | Rewrite the AOF when it doubles in size… |
| `--auto-aof-rewrite-min-size` | `64mb` | …and is at least this big |
| `--replicaof` | none | `"host port"` of a master to copy |
| `--masterauth` | none | Password for the master |
| `--loglevel` | `info` | `error`, `warn`, `info`, `debug`, `trace` (or set `RUST_LOG`) |

## How it works

```text
             ┌───────────────── one Tokio task per client ─────────────────┐
 TCP bytes → │ Connection (buffer) → frame::parse → Frame::Array → argv    │
             │        ↓                                                    │
             │ client.rs: AUTH / MULTI / pub-sub mode / blocking commands  │
             │        ↓                                                    │
             │ cmd::lookup(name) → arity check → handler(&mut State, args) │
             └────────┬────────────────────────────────────────────────────┘
                      ↓ lock (never held across .await)
             ┌──────────────── Db = Arc<Shared> ───────────────────────────┐
             │ Mutex<State>: keys → Entry { Value, expires_at }            │
             │   finish_command(): drop empty keys, mark WATCH keys dirty, │
             │   send the write to the AOF thread and to replicas          │
             └────────┬───────────────────────────┬────────────────────────┘
                      ↓ mpsc channel              ↓ broadcast channel
               aof-writer thread             replica connections
               (group commit + fsync)        (stream of RESP commands)
```

**One lock, short critical sections.** All data lives in one `State` behind a `Mutex`.
Each command takes the lock, does its work in memory (microseconds) and releases it,
so every command is atomic, just like in Redis. Network I/O happens outside the lock,
in parallel across all CPU cores.

**Writes are logged as deterministic commands.** Before a write goes to the AOF or to a
replica, it is rewritten so that replaying it always gives the same result:

| Client sent | Logged as | Why |
|---|---|---|
| `SET k v EX 10` | `SET k v PXAT <unix-ms>` | A relative time would restart on replay |
| `SPOP s` | `SREM s <member that was removed>` | Random, so each copy would pick a different member |
| `INCRBYFLOAT k 0.1` | `SET k <result> KEEPTTL` | Avoids float drift |
| `BLPOP q 0` | `LPOP q` | Replay must never block |
| *(key expired)* | `DEL k` | Replicas never expire keys themselves; they follow the master |

**Sorted sets** use a skip list where every link stores a *span* (how many nodes it jumps
over), so `ZRANK` and `ZRANGE` by index take O(log n). Nodes live in a `Vec` arena and
link by index, so there is no `unsafe` code. A `HashMap` gives O(1) `ZSCORE`.

**Blocking commands** (`BLPOP`, …) wait on a `tokio::sync::Notify` that is woken after any
push. The waiter registers *before* it checks the list, so no wake-up is ever missed.

**AOF rewrite** works like this. The writer thread starts buffering new writes. A task takes a copy of
the data under the lock, writes it out as commands into a temp file, and the writer appends
the buffered writes and atomically renames the file. Writes made during the rewrite are
never lost.

**Graceful shutdown** happens on Ctrl+C, SIGTERM or `SHUTDOWN`. The server stops accepting connections, lets clients finish,
saves a snapshot if save rules are set, and fsyncs the AOF.

## Project layout

```text
src/
  main.rs            command-line entry point (flags, logging, signals)
  lib.rs             library root, so tests can start real servers
  server.rs          accept loop, maxclients, background cron, shutdown
  client.rs          one connection: auth, MULTI, pub/sub, blocking, MONITOR
  connection.rs      buffered socket reads/writes
  frame.rs           RESP parser and encoder
  config.rs          command-line flags (clap)
  db/
    mod.rs           State (keyspace, expiry, WATCH, propagation), Shared, Db
    skiplist.rs      skip list with spans
    zset.rs          sorted set = skip list + hash map
    pubsub.rs        channel and pattern subscribers
  cmd/
    mod.rs           command table, arity checks, errors, helpers
    strings.rs keys.rs lists.rs hashes.rs sets.rs zsets.rs server.rs
  persistence/
    aof.rs           writer thread, fsync policies, loading, repair
    snapshot.rs      binary snapshot format with a checksum
    rewrite.rs       turn data back into commands (AOF rewrite, replica sync)
    mod.rs           startup loading, BGSAVE, BGREWRITEAOF, auto-save, shutdown
  replication.rs     master side (serve replicas) and replica side (sync loop)
  admin.rs           INFO and CONFIG
  glob.rs util.rs    pattern matching, number parsing, hashing, random
tests/               end-to-end tests over real TCP connections
examples/            the early learning stages (blocking server, threads, Tokio)
BUILD_GUIDE.md       step-by-step guide to building this from scratch
```

## Testing

```bash
cargo test                     # 32 unit tests + 35 end-to-end tests
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

The end-to-end tests start real servers on random ports and cover:
- every data type
- pipelining, transactions and WATCH
- pub/sub and blocking pops
- AUTH and maxclients
- AOF and snapshot restarts, AOF rewrite while writes keep coming, and truncated-AOF repair
- master → replica sync

## Benchmarks

`redis-benchmark -q -n 200000 -c 50` run on the same laptop against this server and
against a real Redis 7 (single-threaded by default), release build:

| Test | redis-clone | Redis 7 |
|---|---:|---:|
| SET | 205k req/s | 156k req/s |
| GET | 220k req/s | 164k req/s |
| INCR | 220k req/s | 164k req/s |
| LPUSH | 210k req/s | 157k req/s |
| ZADD | 208k req/s | 162k req/s |
| LRANGE_100 | 108k req/s | 87k req/s |
| SET, pipelined (`-P 16`) | 628k req/s | 1,272k req/s |
| GET, pipelined (`-P 16`) | 1,221k req/s | 1,618k req/s |

With many separate clients, the clone does network work on all CPU cores, so it is faster.
With deep pipelining, real Redis wins because it never locks: every command here
takes the shared lock. Numbers depend on the machine, so treat them as a rough comparison.

## Differences from real Redis

- Only database `0` (`SELECT 0`).
- RESP2 only (`HELLO 3` is refused).
- Snapshots use their own format (`dump.rcdb`), not Redis's RDB.
- Replication is between redis-clone servers only, always with a full sync (no partial resync).
- No Lua scripting, streams, cluster mode, ACL users or keyspace notifications.
- `CONFIG SET` is not supported. Restart with new flags instead.

## Learning path

This project was built in stages. See [BUILD_GUIDE.md](BUILD_GUIDE.md):

1. `cargo run --example stage1_blocking`: a blocking TCP server that answers `PONG`
2. `cargo run --example stage2a_threads`: one thread per client
3. `cargo run --example stage2c_tokio`: async tasks with Tokio
4. The RESP parser in `src/frame.rs`, then the full server in `src/`

## License

MIT

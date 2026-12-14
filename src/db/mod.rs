//! The database: all keys and values, plus everything shared between clients.
//!
//! ```text
//!  Db  (cheap to clone: just an Arc)
//!   └── Shared
//!        ├── state: Mutex<State>     ← keyspace, expirations, WATCH, pub/sub
//!        ├── list_notify             ← wakes clients blocked in BLPOP
//!        ├── stats                   ← atomic counters for INFO
//!        ├── config, monitor feed, shutdown signal, replication role, ...
//! ```
//!
//! Every command runs while holding the `state` lock, so commands are atomic
//! and execute one at a time — the same guarantee single-threaded Redis gives.
//! The lock is only held for the few microseconds a command takes, and never
//! across an `.await`.
//!
//! After each command, [`State::finish_command`]:
//!   * deletes collections that became empty (Redis never stores empty lists),
//!   * marks clients that WATCH a modified key as "dirty",
//!   * sends write commands to the append-only file and to replicas.

pub mod pubsub;
pub mod skiplist;
pub mod zset;

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use bytes::Bytes;
use tokio::sync::{broadcast, watch, Notify};
use tokio::task::JoinHandle;

use crate::cmd::CmdError;
use crate::config::Config;
use crate::frame::encode_command;
use crate::persistence::aof::AofMsg;
use crate::util::{fnv1a, now_ms, random_below};

pub use pubsub::PubSub;
pub use zset::SortedSet;

// ─────────────────────────────── values ───────────────────────────────

/// A value stored under a key.
#[derive(Clone, Debug)]
pub enum Value {
    Str(Bytes),
    List(VecDeque<Bytes>),
    Hash(HashMap<Bytes, Bytes>),
    Set(HashSet<Bytes>),
    ZSet(SortedSet),
}

impl Value {
    /// Name returned by the TYPE command.
    pub fn type_name(&self) -> &'static str {
        match self {
            Value::Str(_) => "string",
            Value::List(_) => "list",
            Value::Hash(_) => "hash",
            Value::Set(_) => "set",
            Value::ZSet(_) => "zset",
        }
    }

    fn is_empty_collection(&self) -> bool {
        match self {
            Value::Str(_) => false,
            Value::List(l) => l.is_empty(),
            Value::Hash(h) => h.is_empty(),
            Value::Set(s) => s.is_empty(),
            Value::ZSet(z) => z.is_empty(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Entry {
    pub value: Value,
    /// Unix time in milliseconds when the key expires.
    pub expires_at: Option<u64>,
}

/// A point-in-time copy of the whole keyspace: (key, value, expires_at).
pub type Snapshot = Vec<(Bytes, Value, Option<u64>)>;

/// What to do with a key's TTL when overwriting its value.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Expiry {
    /// Remove any TTL (plain SET).
    Clear,
    /// Keep the existing TTL (APPEND, INCR, SET ... KEEPTTL).
    Keep,
    /// Expire at this Unix time in milliseconds.
    At(u64),
}

/// A client's WATCH registration: its id and its "dirty" flag.
type Watcher = (u64, Arc<AtomicBool>);

// ─────────────────────────────── state ────────────────────────────────

/// Everything protected by the big lock.
pub struct State {
    entries: HashMap<Bytes, Entry>,
    /// Keys with a TTL, ordered by expiry time, for fast active expiry.
    expirations: BTreeSet<(u64, Bytes)>,
    watchers: HashMap<Bytes, Vec<Watcher>>,
    /// Keys modified by the command currently running.
    touched: Vec<Bytes>,
    /// Set by commands that change data without touching a specific key (FLUSHALL).
    force_changed: bool,
    /// Set when a list received new elements (wakes BLPOP waiters).
    lists_pushed: bool,
    /// Commands to send to the AOF / replicas once this command finishes.
    propagate: Vec<Vec<Bytes>>,
    /// If set, propagate these commands instead of the one the client sent
    /// (e.g. `SET k v EX 10` is stored as `SET k v PXAT <absolute time>`).
    propagate_override: Option<Vec<Vec<Bytes>>>,
    aof_tx: Option<std::sync::mpsc::Sender<AofMsg>>,
    repl_tx: broadcast::Sender<Bytes>,
    pub pubsub: PubSub,
    pub changes_since_save: u64,
    pub last_save_unix: u64,
    pub keyspace_hits: u64,
    pub keyspace_misses: u64,
    pub expired_keys: u64,
}

macro_rules! typed_access {
    ($read:ident, $write:ident, $create:ident, $variant:ident, $ty:ty, $new:expr) => {
        /// Read a value of this type. `Ok(None)` if the key doesn't exist.
        pub fn $read(&mut self, key: &[u8]) -> Result<Option<&$ty>, CmdError> {
            match self.lookup(key) {
                None => Ok(None),
                Some(Value::$variant(v)) => Ok(Some(v)),
                Some(_) => Err(CmdError::wrong_type()),
            }
        }

        /// Modify an existing value of this type. Marks the key as touched.
        pub fn $write(&mut self, key: &Bytes) -> Result<Option<&mut $ty>, CmdError> {
            self.expire_if_needed(key);
            match self
                .entries
                .get(key)
                .map(|e| matches!(e.value, Value::$variant(_)))
            {
                None => return Ok(None),
                Some(false) => return Err(CmdError::wrong_type()),
                Some(true) => {}
            }
            self.touched.push(key.clone());
            match self.entries.get_mut(key).map(|e| &mut e.value) {
                Some(Value::$variant(v)) => Ok(Some(v)),
                _ => unreachable!("type checked above"),
            }
        }

        /// Like the write accessor, but creates an empty value if missing.
        pub fn $create(&mut self, key: &Bytes) -> Result<&mut $ty, CmdError> {
            self.expire_if_needed(key);
            match self
                .entries
                .get(key)
                .map(|e| matches!(e.value, Value::$variant(_)))
            {
                Some(false) => return Err(CmdError::wrong_type()),
                Some(true) => {}
                None => {
                    self.entries.insert(
                        key.clone(),
                        Entry {
                            value: Value::$variant($new),
                            expires_at: None,
                        },
                    );
                }
            }
            self.touched.push(key.clone());
            match self.entries.get_mut(key).map(|e| &mut e.value) {
                Some(Value::$variant(v)) => Ok(v),
                _ => unreachable!("type checked above"),
            }
        }
    };
}

impl State {
    fn new() -> State {
        let (repl_tx, _) = broadcast::channel(64 * 1024);
        State {
            entries: HashMap::new(),
            expirations: BTreeSet::new(),
            watchers: HashMap::new(),
            touched: Vec::new(),
            force_changed: false,
            lists_pushed: false,
            propagate: Vec::new(),
            propagate_override: None,
            aof_tx: None,
            repl_tx,
            pubsub: PubSub::default(),
            changes_since_save: 0,
            last_save_unix: now_ms() / 1000,
            keyspace_hits: 0,
            keyspace_misses: 0,
            expired_keys: 0,
        }
    }

    typed_access!(
        read_list,
        write_list,
        list_or_create,
        List,
        VecDeque<Bytes>,
        VecDeque::new()
    );
    typed_access!(read_hash, write_hash, hash_or_create, Hash, HashMap<Bytes, Bytes>, HashMap::new());
    typed_access!(
        read_set,
        write_set,
        set_or_create,
        Set,
        HashSet<Bytes>,
        HashSet::new()
    );
    typed_access!(
        read_zset,
        write_zset,
        zset_or_create,
        ZSet,
        SortedSet,
        SortedSet::new()
    );

    // ───────────── generic key access ─────────────

    /// Look up a key for reading (expired keys are deleted first).
    pub fn lookup(&mut self, key: &[u8]) -> Option<&Value> {
        self.expire_if_needed(key);
        match self.entries.get(key) {
            Some(entry) => {
                self.keyspace_hits += 1;
                Some(&entry.value)
            }
            None => {
                self.keyspace_misses += 1;
                None
            }
        }
    }

    /// Read a string value (cloned; `Bytes` clones are cheap).
    pub fn read_str(&mut self, key: &[u8]) -> Result<Option<Bytes>, CmdError> {
        match self.lookup(key) {
            None => Ok(None),
            Some(Value::Str(s)) => Ok(Some(s.clone())),
            Some(_) => Err(CmdError::wrong_type()),
        }
    }

    pub fn exists(&mut self, key: &[u8]) -> bool {
        self.expire_if_needed(key);
        self.entries.contains_key(key)
    }

    /// Type name of a key, without touching hit/miss statistics.
    pub fn type_of(&mut self, key: &[u8]) -> Option<&'static str> {
        self.expire_if_needed(key);
        self.entries.get(key).map(|e| e.value.type_name())
    }

    /// Store a value, replacing whatever was there.
    pub fn set_value(&mut self, key: Bytes, value: Value, expiry: Expiry) {
        self.expire_if_needed(&key);
        let old_expiry = self.entries.get(&key).and_then(|e| e.expires_at);
        let new_expiry = match expiry {
            Expiry::Clear => None,
            Expiry::Keep => old_expiry,
            Expiry::At(at) => Some(at),
        };
        if let Some(old) = old_expiry {
            self.expirations.remove(&(old, key.clone()));
        }
        if let Some(new) = new_expiry {
            self.expirations.insert((new, key.clone()));
        }
        self.touched.push(key.clone());
        self.entries.insert(
            key,
            Entry {
                value,
                expires_at: new_expiry,
            },
        );
    }

    /// Delete a key. Returns true if it existed.
    pub fn delete(&mut self, key: &[u8]) -> bool {
        self.expire_if_needed(key);
        match self.remove_entry(key) {
            Some((key, _)) => {
                self.touched.push(key);
                true
            }
            None => false,
        }
    }

    /// Remove a key and return it, keeping `expirations` in sync.
    fn remove_entry(&mut self, key: &[u8]) -> Option<(Bytes, Entry)> {
        let (key, entry) = self.entries.remove_entry(key)?;
        if let Some(at) = entry.expires_at {
            self.expirations.remove(&(at, key.clone()));
        }
        Some((key, entry))
    }

    /// Take a key's entry out (for RENAME / LMOVE-style moves).
    pub fn take(&mut self, key: &[u8]) -> Option<Entry> {
        self.expire_if_needed(key);
        let (key, entry) = self.remove_entry(key)?;
        self.touched.push(key);
        Some(entry)
    }

    /// Put an entry back under a (possibly new) key, keeping its TTL.
    pub fn put(&mut self, key: Bytes, entry: Entry) {
        let expiry = entry.expires_at.map_or(Expiry::Clear, Expiry::At);
        self.set_value(key, entry.value, expiry);
    }

    /// Set or clear a key's expiry time. Returns false if the key doesn't exist.
    pub fn set_expiry(&mut self, key: &Bytes, at: Option<u64>) -> bool {
        self.expire_if_needed(key);
        let Some(entry) = self.entries.get_mut(key) else {
            return false;
        };
        let old = std::mem::replace(&mut entry.expires_at, at);
        if let Some(old) = old {
            self.expirations.remove(&(old, key.clone()));
        }
        if let Some(at) = at {
            self.expirations.insert((at, key.clone()));
        }
        self.touched.push(key.clone());
        true
    }

    /// `None` = no such key, `Some(None)` = no TTL, `Some(Some(t))` = expires at t.
    pub fn expiry_of(&mut self, key: &[u8]) -> Option<Option<u64>> {
        self.expire_if_needed(key);
        self.entries.get(key).map(|e| e.expires_at)
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn keys_with_expiry(&self) -> usize {
        self.expirations.len()
    }

    /// All live (not expired) keys.
    pub fn keys(&self) -> Vec<Bytes> {
        let now = now_ms();
        self.entries
            .iter()
            .filter(|(_, e)| e.expires_at.is_none_or(|t| t > now))
            .map(|(k, _)| k.clone())
            .collect()
    }

    /// One step of SCAN. Keys are visited in order of a stable hash, so a key
    /// that exists for the whole scan is returned at least once even if other
    /// keys are added or removed between calls. Returns (next cursor, keys).
    pub fn scan(&self, cursor: u64, count: usize) -> (u64, Vec<Bytes>) {
        let now = now_ms();
        let mut candidates: Vec<(u64, &Bytes)> = self
            .entries
            .iter()
            .filter(|(_, e)| e.expires_at.is_none_or(|t| t > now))
            .map(|(k, _)| (fnv1a(k) >> 1, k)) // >> 1 keeps cursors positive in i64
            .filter(|(h, _)| *h >= cursor)
            .collect();
        candidates.sort_unstable();

        let mut out = Vec::new();
        let mut i = 0;
        while i < candidates.len() && out.len() < count.max(1) {
            // Take all keys sharing one hash together so none is skipped.
            let h = candidates[i].0;
            while i < candidates.len() && candidates[i].0 == h {
                out.push(candidates[i].1.clone());
                i += 1;
            }
        }
        let next = candidates.get(i).map_or(0, |(h, _)| *h);
        (next, out)
    }

    pub fn random_key(&self) -> Option<Bytes> {
        let keys = self.keys();
        if keys.is_empty() {
            None
        } else {
            Some(keys[random_below(keys.len())].clone())
        }
    }

    /// Delete everything.
    pub fn flush_all(&mut self) {
        for watchers in self.watchers.values() {
            for (_, dirty) in watchers {
                dirty.store(true, Ordering::SeqCst);
            }
        }
        if !self.entries.is_empty() {
            self.force_changed = true;
        }
        self.changes_since_save += self.entries.len() as u64;
        self.entries.clear();
        self.expirations.clear();
    }

    /// Insert directly while loading a snapshot (no propagation, no touch).
    pub fn load_entry(&mut self, key: Bytes, value: Value, expires_at: Option<u64>) {
        if let Some(at) = expires_at {
            self.expirations.insert((at, key.clone()));
        }
        self.entries.insert(key, Entry { value, expires_at });
    }

    /// Copy every live key (used by snapshots, AOF rewrite and replication).
    pub fn snapshot(&self) -> Snapshot {
        let now = now_ms();
        self.entries
            .iter()
            .filter(|(_, e)| e.expires_at.is_none_or(|t| t > now))
            .map(|(k, e)| (k.clone(), e.value.clone(), e.expires_at))
            .collect()
    }

    // ───────────── expiry ─────────────

    /// Lazy expiry: if `key` has expired, delete it now.
    fn expire_if_needed(&mut self, key: &[u8]) {
        let expired = matches!(
            self.entries.get(key),
            Some(Entry { expires_at: Some(t), .. }) if *t <= now_ms()
        );
        if expired {
            if let Some((key, _)) = self.remove_entry(key) {
                self.on_expired(key);
            }
        }
    }

    fn on_expired(&mut self, key: Bytes) {
        self.expired_keys += 1;
        self.changes_since_save += 1;
        self.signal_modified(&key);
        // Tell the AOF and replicas, so they delete it too.
        self.propagate.push(vec![Bytes::from_static(b"DEL"), key]);
    }

    /// Active expiry: delete up to `limit` keys whose time has passed.
    /// Returns how many were deleted.
    pub fn purge_expired(&mut self, limit: usize) -> usize {
        let now = now_ms();
        let mut removed = 0;
        while removed < limit {
            let Some((at, key)) = self.expirations.first().cloned() else {
                break;
            };
            if at > now {
                break;
            }
            self.expirations.pop_first();
            if self.entries.remove(&key).is_some() {
                self.on_expired(key);
                removed += 1;
            }
        }
        self.flush_propagation();
        removed
    }

    // ───────────── WATCH ─────────────

    pub fn watch(&mut self, key: Bytes, client: u64, dirty: Arc<AtomicBool>) {
        let list = self.watchers.entry(key).or_default();
        if !list.iter().any(|(id, _)| *id == client) {
            list.push((client, dirty));
        }
    }

    pub fn unwatch(&mut self, client: u64, keys: &[Bytes]) {
        for key in keys {
            if let Some(list) = self.watchers.get_mut(key) {
                list.retain(|(id, _)| *id != client);
                if list.is_empty() {
                    self.watchers.remove(key);
                }
            }
        }
    }

    fn signal_modified(&self, key: &[u8]) {
        if let Some(list) = self.watchers.get(key) {
            for (_, dirty) in list {
                dirty.store(true, Ordering::SeqCst);
            }
        }
    }

    // ───────────── command bookkeeping ─────────────

    /// Mark that the current command changed data without a specific key.
    pub fn mark_changed(&mut self) {
        self.force_changed = true;
    }

    /// Wake clients blocked on lists (call after pushing elements).
    pub fn notify_list_push(&mut self) {
        self.lists_pushed = true;
    }

    pub fn take_lists_pushed(&mut self) -> bool {
        std::mem::take(&mut self.lists_pushed)
    }

    /// Propagate these commands instead of the original one.
    pub fn rewrite_propagation(&mut self, commands: Vec<Vec<Bytes>>) {
        self.propagate_override = Some(commands);
    }

    /// Called by the executor after every command.
    pub fn finish_command(&mut self, argv: &[Bytes], is_write: bool, failed: bool) {
        let touched = std::mem::take(&mut self.touched);
        for key in &touched {
            let now_empty = self
                .entries
                .get(key)
                .is_some_and(|e| e.value.is_empty_collection());
            if now_empty {
                self.remove_entry(key);
            }
            self.signal_modified(key);
        }
        self.changes_since_save += touched.len() as u64;

        let changed = !touched.is_empty() || std::mem::take(&mut self.force_changed);
        let rewritten = self.propagate_override.take();
        if is_write && changed && !failed {
            match rewritten {
                Some(commands) => self.propagate.extend(commands),
                None => self.propagate.push(argv.to_vec()),
            }
        }
        self.flush_propagation();
    }

    /// Send queued commands to the AOF writer and replicas. Happens while the
    /// lock is held, so every consumer sees commands in exactly the same order.
    fn flush_propagation(&mut self) {
        if self.propagate.is_empty() {
            return;
        }
        let has_replicas = self.repl_tx.receiver_count() > 0;
        for argv in self.propagate.drain(..) {
            if self.aof_tx.is_none() && !has_replicas {
                continue;
            }
            let mut buf = Vec::new();
            encode_command(&argv, &mut buf);
            let bytes = Bytes::from(buf);
            if let Some(tx) = &self.aof_tx {
                let _ = tx.send(AofMsg::Append(bytes.clone()));
            }
            if has_replicas {
                let _ = self.repl_tx.send(bytes);
            }
        }
    }

    // ───────────── persistence / replication hooks ─────────────

    pub fn attach_aof(&mut self, tx: std::sync::mpsc::Sender<AofMsg>) {
        self.aof_tx = Some(tx);
    }

    pub fn aof_enabled(&self) -> bool {
        self.aof_tx.is_some()
    }

    /// Send a control message to the AOF writer (no-op if AOF is off).
    pub fn send_aof(&self, msg: AofMsg) -> bool {
        match &self.aof_tx {
            Some(tx) => tx.send(msg).is_ok(),
            None => false,
        }
    }

    /// Subscribe to the stream of propagated commands (for a new replica).
    pub fn subscribe_replication(&self) -> broadcast::Receiver<Bytes> {
        self.repl_tx.subscribe()
    }
}

// ─────────────────────────────── shared ───────────────────────────────

/// Counters reported by INFO. Atomics, so clients update them without locking.
#[derive(Default)]
pub struct Stats {
    pub total_connections: AtomicU64,
    pub rejected_connections: AtomicU64,
    pub connected_clients: AtomicU64,
    pub blocked_clients: AtomicU64,
    pub total_commands: AtomicU64,
    pub connected_replicas: AtomicU64,
}

impl Stats {
    pub fn incr(counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub fn decr(counter: &AtomicU64) {
        counter.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn get(counter: &AtomicU64) -> u64 {
        counter.load(Ordering::Relaxed)
    }
}

/// Information about a connected client (for CLIENT LIST).
#[derive(Clone, Debug)]
pub struct ClientMeta {
    pub addr: SocketAddr,
    pub name: Option<Bytes>,
    pub connected_at: Instant,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Role {
    Master,
    Replica { host: String, port: u16 },
}

pub struct Replication {
    pub role: Role,
    pub task: Option<JoinHandle<()>>,
}

/// What SHUTDOWN asked for.
pub const SHUTDOWN_DEFAULT: u8 = 0;
pub const SHUTDOWN_SAVE: u8 = 1;
pub const SHUTDOWN_NOSAVE: u8 = 2;

pub struct Shared {
    state: Mutex<State>,
    pub config: Config,
    pub list_notify: Notify,
    pub stats: Stats,
    /// Lines for clients running MONITOR.
    pub monitor: broadcast::Sender<Bytes>,
    shutdown: watch::Sender<bool>,
    pub shutdown_mode: AtomicU8,
    pub replication: Mutex<Replication>,
    pub is_replica: AtomicBool,
    pub master_link_up: AtomicBool,
    pub clients: Mutex<HashMap<u64, ClientMeta>>,
    next_client_id: AtomicU64,
    pub requirepass: Option<String>,
    pub started_at: Instant,
    pub bgsave_in_progress: AtomicBool,
    pub last_bgsave_ok: AtomicBool,
    pub aof_rewrite_in_progress: AtomicBool,
    pub aof_sizes: Arc<AofSizes>,
}

/// AOF file sizes, updated by the writer thread (for auto-rewrite and INFO).
#[derive(Default)]
pub struct AofSizes {
    pub current: AtomicU64,
    pub base: AtomicU64,
}

/// Handle to the database. Clone it freely: every clone points to the same data.
#[derive(Clone)]
pub struct Db {
    shared: Arc<Shared>,
}

impl Deref for Db {
    type Target = Shared;
    fn deref(&self) -> &Shared {
        &self.shared
    }
}

impl Db {
    pub fn new(config: Config) -> Db {
        let (monitor, _) = broadcast::channel(4096);
        let (shutdown, _) = watch::channel(false);
        let requirepass = config.requirepass.clone().filter(|p| !p.is_empty());
        Db {
            shared: Arc::new(Shared {
                state: Mutex::new(State::new()),
                config,
                list_notify: Notify::new(),
                stats: Stats::default(),
                monitor,
                shutdown,
                shutdown_mode: AtomicU8::new(SHUTDOWN_DEFAULT),
                replication: Mutex::new(Replication {
                    role: Role::Master,
                    task: None,
                }),
                is_replica: AtomicBool::new(false),
                master_link_up: AtomicBool::new(false),
                clients: Mutex::new(HashMap::new()),
                next_client_id: AtomicU64::new(1),
                requirepass,
                started_at: Instant::now(),
                bgsave_in_progress: AtomicBool::new(false),
                last_bgsave_ok: AtomicBool::new(true),
                aof_rewrite_in_progress: AtomicBool::new(false),
                aof_sizes: Arc::new(AofSizes::default()),
            }),
        }
    }

    /// Lock the state. If a command ever panicked while holding the lock we
    /// still continue (the data is consistent: each command finishes or not).
    pub fn lock(&self) -> MutexGuard<'_, State> {
        self.shared
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn next_client_id(&self) -> u64 {
        self.next_client_id.fetch_add(1, Ordering::Relaxed)
    }

    pub fn is_replica(&self) -> bool {
        self.is_replica.load(Ordering::Relaxed)
    }

    pub fn trigger_shutdown(&self) {
        let _ = self.shutdown.send(true);
    }

    pub fn shutdown_receiver(&self) -> watch::Receiver<bool> {
        self.shutdown.subscribe()
    }

    pub fn is_shutting_down(&self) -> bool {
        *self.shutdown.borrow()
    }
}

/// Resolves once shutdown has been requested (immediately if it already was).
pub async fn shutdown_requested(rx: &mut watch::Receiver<bool>) {
    // `wait_for` returns a read guard; drop it right away so callers stay `Send`.
    let _ = rx.wait_for(|&stop| stop).await.map(|_| ());
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    #[test]
    fn lazy_expiry_and_propagation() {
        let mut st = State::new();
        st.set_value(b("k"), Value::Str(b("v")), Expiry::At(now_ms() - 1));
        st.finish_command(&[b("SET")], true, false);
        assert!(st.lookup(b"k").is_none());
        assert_eq!(st.expired_keys, 1);
        assert_eq!(st.keys_with_expiry(), 0);
    }

    #[test]
    fn empty_collections_are_removed() {
        let mut st = State::new();
        st.list_or_create(&b("l")).unwrap().push_back(b("x"));
        st.finish_command(&[], true, false);
        st.write_list(&b("l")).unwrap().unwrap().pop_front();
        st.finish_command(&[], true, false);
        assert!(!st.exists(b"l"));
    }

    #[test]
    fn wrong_type_is_reported() {
        let mut st = State::new();
        st.set_value(b("s"), Value::Str(b("v")), Expiry::Clear);
        assert!(st.read_list(b"s").is_err());
        assert!(st.write_hash(&b("s")).is_err());
    }

    #[test]
    fn watch_marks_dirty() {
        let mut st = State::new();
        let flag = Arc::new(AtomicBool::new(false));
        st.watch(b("k"), 1, flag.clone());
        st.set_value(b("k"), Value::Str(b("v")), Expiry::Clear);
        st.finish_command(&[], true, false);
        assert!(flag.load(Ordering::SeqCst));
    }

    #[test]
    fn scan_visits_every_key_once() {
        let mut st = State::new();
        for i in 0..500 {
            st.load_entry(b(&format!("key:{i}")), Value::Str(b("v")), None);
        }
        let mut seen = HashSet::new();
        let mut cursor = 0;
        loop {
            let (next, keys) = st.scan(cursor, 37);
            for k in keys {
                assert!(seen.insert(k), "duplicate key");
            }
            if next == 0 {
                break;
            }
            cursor = next;
        }
        assert_eq!(seen.len(), 500);
    }
}

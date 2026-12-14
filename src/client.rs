//! One connected client: read commands, run them, write replies.
//!
//! ```text
//! loop:
//!   1. run every complete command already in the input buffer (pipelining)
//!   2. flush all replies with one write()
//!   3. wait for: more input │ a pub/sub message │ a MONITOR line │ shutdown
//! ```
//!
//! Besides normal commands, the client keeps per-connection state:
//! authentication, a MULTI queue, WATCHed keys, pub/sub subscriptions.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::net::TcpStream;
use tokio::sync::{broadcast, mpsc, watch};

use crate::cmd::{self, is, lists::parse_timeout, CmdError, CommandSpec};
use crate::connection::Connection;
use crate::db::{ClientMeta, Db, Stats, SHUTDOWN_NOSAVE, SHUTDOWN_SAVE};
use crate::frame::Frame;
use crate::util::now_us;
use crate::{admin, persistence, replication};

/// Serve one client until it disconnects or the server shuts down.
pub async fn handle(
    db: Db,
    socket: TcpStream,
    addr: SocketAddr,
    shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let mut client = Client::new(db, addr);
    let mut conn = Connection::new(socket);
    let result = client.run(&mut conn, shutdown).await;
    client.cleanup();
    result
}

/// What the connection loop should do after a command.
enum Next {
    Continue,
    Close,
    StartMonitor,
    BecomeReplicaLink,
}

struct Client {
    db: Db,
    id: u64,
    addr: SocketAddr,
    authenticated: bool,
    /// Commands queued between MULTI and EXEC.
    multi: Option<Vec<Vec<Bytes>>>,
    /// A queued command had an error: EXEC must abort.
    multi_failed: bool,
    watched: Vec<Bytes>,
    /// Set to true (by the db) when a WATCHed key changes.
    watch_dirty: Arc<AtomicBool>,
    channels: HashSet<Bytes>,
    patterns: HashSet<Bytes>,
    /// Our mailbox for pub/sub messages (the sender is shared with PubSub).
    push_tx: mpsc::UnboundedSender<Frame>,
    push_rx: Option<mpsc::UnboundedReceiver<Frame>>,
}

impl Client {
    fn new(db: Db, addr: SocketAddr) -> Client {
        let id = db.next_client_id();
        let (push_tx, push_rx) = mpsc::unbounded_channel();
        db.clients.lock().unwrap_or_else(|p| p.into_inner()).insert(
            id,
            ClientMeta {
                addr,
                name: None,
                connected_at: Instant::now(),
            },
        );
        Stats::incr(&db.stats.connected_clients);
        Client {
            authenticated: db.requirepass.is_none(),
            db,
            id,
            addr,
            multi: None,
            multi_failed: false,
            watched: Vec::new(),
            watch_dirty: Arc::new(AtomicBool::new(false)),
            channels: HashSet::new(),
            patterns: HashSet::new(),
            push_tx,
            push_rx: Some(push_rx),
        }
    }

    async fn run(
        &mut self,
        conn: &mut Connection,
        mut shutdown: watch::Receiver<bool>,
    ) -> anyhow::Result<()> {
        let mut push_rx = self.push_rx.take().expect("run is called once");
        let mut monitor: Option<broadcast::Receiver<Bytes>> = None;

        loop {
            // 1. Run every complete command we already have.
            loop {
                let frame = match conn.parse_buffered() {
                    Ok(Some(frame)) => frame,
                    Ok(None) => break,
                    Err(e) => {
                        conn.queue_frame(&Frame::error(format!("ERR Protocol error: {e}")));
                        let _ = conn.flush().await;
                        return Err(e.into());
                    }
                };
                let Some(argv) = to_argv(frame) else {
                    conn.queue_frame(&Frame::error(
                        "ERR Protocol error: expected an array of bulk strings",
                    ));
                    continue;
                };
                if argv.is_empty() {
                    continue; // empty inline line
                }
                match self.dispatch(conn, argv, &mut shutdown).await {
                    Next::Continue => {}
                    Next::Close => {
                        conn.flush().await?;
                        return Ok(());
                    }
                    Next::StartMonitor => monitor = Some(self.db.monitor.subscribe()),
                    Next::BecomeReplicaLink => {
                        conn.flush().await?;
                        return replication::serve_replica(conn, &self.db, &mut shutdown).await;
                    }
                }
                if conn.pending_output() > 64 * 1024 {
                    conn.flush().await?;
                }
            }

            // 2. Send all replies at once.
            conn.flush().await?;

            // 3. Wait for something to happen.
            tokio::select! {
                read = conn.fill() => {
                    if read? == 0 {
                        return Ok(()); // client closed the connection
                    }
                }
                Some(message) = push_rx.recv() => {
                    conn.queue_frame(&message);
                    while let Ok(more) = push_rx.try_recv() {
                        conn.queue_frame(&more);
                    }
                }
                line = next_monitor_line(&mut monitor) => {
                    conn.queue_frame(&Frame::Simple(line));
                }
                _ = crate::db::shutdown_requested(&mut shutdown) => return Ok(()),
            }
        }
    }

    async fn dispatch(
        &mut self,
        conn: &mut Connection,
        argv: Vec<Bytes>,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Next {
        Stats::incr(&self.db.stats.total_commands);

        let spec = match cmd::validate(&argv) {
            Ok(spec) => spec,
            Err(e) => {
                if self.multi.is_some() {
                    self.multi_failed = true;
                }
                conn.queue_frame(&e.into());
                return Next::Continue;
            }
        };
        let name = spec.name;

        if !self.authenticated && !matches!(name, "auth" | "hello" | "quit") {
            conn.queue_frame(&Frame::error("NOAUTH Authentication required."));
            return Next::Continue;
        }
        if self.is_subscribed()
            && !matches!(
                name,
                "subscribe"
                    | "unsubscribe"
                    | "psubscribe"
                    | "punsubscribe"
                    | "ping"
                    | "quit"
                    | "reset"
            )
        {
            conn.queue_frame(&Frame::error(format!(
                "ERR Can't execute '{name}': only (P)SUBSCRIBE / (P)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"
            )));
            return Next::Continue;
        }
        if spec.write && self.db.is_replica() {
            conn.queue_frame(&Frame::error(
                "READONLY You can't write against a read only replica.",
            ));
            return Next::Continue;
        }
        if let Some(queue) = self.multi.as_mut().filter(|_| {
            !matches!(
                name,
                "exec" | "discard" | "multi" | "watch" | "quit" | "reset"
            )
        }) {
            if spec.handler.is_some() {
                queue.push(argv);
                conn.queue_frame(&Frame::simple("QUEUED"));
            } else {
                self.multi_failed = true;
                conn.queue_frame(&Frame::error(format!(
                    "ERR Command '{name}' is not allowed inside a transaction"
                )));
            }
            return Next::Continue;
        }
        if !matches!(name, "auth" | "hello") {
            self.feed_monitor(&argv);
        }

        let reply = match name {
            "auth" => self.auth(&argv[1..]),
            "hello" => self.hello(&argv[1..]),
            "quit" => {
                conn.queue_frame(&Frame::ok());
                return Next::Close;
            }
            "reset" => self.reset(),
            "multi" => self.multi(),
            "exec" => self.exec(),
            "discard" => self.discard(),
            "watch" => self.watch(&argv[1..]),
            "unwatch" => {
                self.unwatch_all();
                Frame::ok()
            }
            "subscribe" | "psubscribe" => {
                for frame in self.subscribe(&argv[1..], name == "psubscribe") {
                    conn.queue_frame(&frame);
                }
                return Next::Continue;
            }
            "unsubscribe" | "punsubscribe" => {
                for frame in self.unsubscribe(&argv[1..], name == "punsubscribe") {
                    conn.queue_frame(&frame);
                }
                return Next::Continue;
            }
            "ping" if self.is_subscribed() => Frame::Array(vec![
                Frame::text("pong"),
                Frame::Bulk(argv.get(1).cloned().unwrap_or_default()),
            ]),
            "client" => self.client_command(&argv[1..]),
            "monitor" => {
                conn.queue_frame(&Frame::ok());
                return Next::StartMonitor;
            }
            "info" => admin::info(&self.db, argv.get(1).map(|a| &a[..])),
            "config" => admin::config(&self.db, &argv[1..]).unwrap_or_else(Frame::from),
            "save" => match persistence::save_snapshot(&self.db).await {
                Ok(()) => Frame::ok(),
                Err(e) => Frame::Error(e),
            },
            "bgsave" => self.bgsave(),
            "bgrewriteaof" => self.bgrewriteaof(),
            "shutdown" => match shutdown_mode(&argv[1..]) {
                Ok(mode) => {
                    self.db.shutdown_mode.store(mode, Ordering::SeqCst);
                    self.db.trigger_shutdown();
                    return Next::Close;
                }
                Err(e) => e.into(),
            },
            "replicaof" | "slaveof" => self.replicaof(&argv[1], &argv[2]),
            "role" => replication::role(&self.db),
            "sync" | "psync" => return Next::BecomeReplicaLink,
            "blpop" | "brpop" | "blmove" => self.blocking(spec, &argv, shutdown).await,
            _ => cmd::execute(&self.db, spec, &argv),
        };
        conn.queue_frame(&reply);
        Next::Continue
    }

    // ─────────────────────────── authentication ───────────────────────────

    fn auth(&mut self, args: &[Bytes]) -> Frame {
        let Some(required) = &self.db.requirepass else {
            return Frame::error(
                "ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?",
            );
        };
        let (user, password) = match args {
            [password] => (&b"default"[..], password),
            [user, password] => (&user[..], password),
            _ => return CmdError::syntax().into(),
        };
        if user == b"default" && constant_time_eq(password, required.as_bytes()) {
            self.authenticated = true;
            Frame::ok()
        } else {
            Frame::error("WRONGPASS invalid username-password pair or user is disabled.")
        }
    }

    /// HELLO [protover [AUTH user pass] [SETNAME name]] — RESP2 only.
    fn hello(&mut self, args: &[Bytes]) -> Frame {
        if let Some(version) = args.first() {
            match crate::util::parse_i64(version) {
                Some(2) => {}
                Some(_) => return Frame::error("NOPROTO unsupported protocol version"),
                None => {
                    return Frame::error("ERR Protocol version is not an integer or out of range")
                }
            }
        }
        let mut i = 1;
        while i < args.len() {
            if is(&args[i], "auth") && i + 2 < args.len() {
                let reply = self.auth(&args[i + 1..i + 3]);
                if reply.is_error() {
                    return reply;
                }
                i += 3;
            } else if is(&args[i], "setname") && i + 1 < args.len() {
                self.set_name(Some(args[i + 1].clone()));
                i += 2;
            } else {
                return CmdError::syntax().into();
            }
        }
        if !self.authenticated {
            return Frame::error("NOAUTH HELLO must be called with the client already authenticated, otherwise the HELLO <proto> AUTH <user> <pass> option can be used to authenticate the client and select the RESP protocol version at the same time");
        }
        let role = if self.db.is_replica() {
            "replica"
        } else {
            "master"
        };
        Frame::Array(vec![
            Frame::text("server"),
            Frame::text("redis"),
            Frame::text("version"),
            Frame::text("7.2.0"),
            Frame::text("proto"),
            Frame::Integer(2),
            Frame::text("id"),
            Frame::Integer(self.id as i64),
            Frame::text("mode"),
            Frame::text("standalone"),
            Frame::text("role"),
            Frame::text(role),
            Frame::text("modules"),
            Frame::Array(vec![]),
        ])
    }

    fn reset(&mut self) -> Frame {
        self.multi = None;
        self.multi_failed = false;
        self.unwatch_all();
        self.unsubscribe(&[], false);
        self.unsubscribe(&[], true);
        self.authenticated = self.db.requirepass.is_none();
        Frame::simple("RESET")
    }

    // ─────────────────────────── transactions ───────────────────────────

    fn multi(&mut self) -> Frame {
        if self.multi.is_some() {
            return Frame::error("ERR MULTI calls can not be nested");
        }
        self.multi = Some(Vec::new());
        Frame::ok()
    }

    fn discard(&mut self) -> Frame {
        if self.multi.take().is_none() {
            return Frame::error("ERR DISCARD without MULTI");
        }
        self.multi_failed = false;
        self.unwatch_all();
        Frame::ok()
    }

    /// Run all queued commands atomically, under one lock.
    fn exec(&mut self) -> Frame {
        let Some(queued) = self.multi.take() else {
            return Frame::error("ERR EXEC without MULTI");
        };
        if std::mem::take(&mut self.multi_failed) {
            self.unwatch_all();
            return Frame::error("EXECABORT Transaction discarded because of previous errors.");
        }
        let (reply, pushed) = {
            let mut state = self.db.lock();
            let reply = if self.watch_dirty.load(Ordering::SeqCst) {
                Frame::NullArray // a WATCHed key changed: abort
            } else {
                Frame::Array(
                    queued
                        .iter()
                        .map(|argv| {
                            let spec = cmd::lookup(&argv[0]).expect("validated when queued");
                            cmd::run_locked(&mut state, spec, argv)
                        })
                        .collect(),
                )
            };
            state.unwatch(self.id, &self.watched);
            (reply, state.take_lists_pushed())
        };
        self.watched.clear();
        self.watch_dirty.store(false, Ordering::SeqCst);
        if pushed {
            self.db.list_notify.notify_waiters();
        }
        reply
    }

    fn watch(&mut self, keys: &[Bytes]) -> Frame {
        if self.multi.is_some() {
            return Frame::error("ERR WATCH inside MULTI is not allowed");
        }
        let mut state = self.db.lock();
        for key in keys {
            if !self.watched.contains(key) {
                state.watch(key.clone(), self.id, self.watch_dirty.clone());
                self.watched.push(key.clone());
            }
        }
        Frame::ok()
    }

    fn unwatch_all(&mut self) {
        if !self.watched.is_empty() {
            self.db.lock().unwatch(self.id, &self.watched);
            self.watched.clear();
        }
        self.watch_dirty.store(false, Ordering::SeqCst);
    }

    // ─────────────────────────── pub/sub ───────────────────────────

    fn is_subscribed(&self) -> bool {
        !self.channels.is_empty() || !self.patterns.is_empty()
    }

    fn subscription_count(&self) -> i64 {
        (self.channels.len() + self.patterns.len()) as i64
    }

    fn subscribe(&mut self, names: &[Bytes], pattern: bool) -> Vec<Frame> {
        let kind = if pattern { "psubscribe" } else { "subscribe" };
        let mut replies = Vec::with_capacity(names.len());
        let mut state = self.db.lock();
        for name in names {
            let set = if pattern {
                &mut self.patterns
            } else {
                &mut self.channels
            };
            if set.insert(name.clone()) {
                if pattern {
                    state
                        .pubsub
                        .psubscribe(name.clone(), self.id, self.push_tx.clone());
                } else {
                    state
                        .pubsub
                        .subscribe(name.clone(), self.id, self.push_tx.clone());
                }
            }
            replies.push(Frame::Array(vec![
                Frame::text(kind),
                Frame::Bulk(name.clone()),
                Frame::Integer(self.subscription_count()),
            ]));
        }
        replies
    }

    /// With no names: unsubscribe from everything.
    fn unsubscribe(&mut self, names: &[Bytes], pattern: bool) -> Vec<Frame> {
        let kind = if pattern {
            "punsubscribe"
        } else {
            "unsubscribe"
        };
        let targets: Vec<Bytes> = if names.is_empty() {
            let mut all: Vec<Bytes> = if pattern {
                &self.patterns
            } else {
                &self.channels
            }
            .iter()
            .cloned()
            .collect();
            all.sort();
            all
        } else {
            names.to_vec()
        };
        if targets.is_empty() {
            return vec![Frame::Array(vec![
                Frame::text(kind),
                Frame::Null,
                Frame::Integer(self.subscription_count()),
            ])];
        }
        let mut replies = Vec::with_capacity(targets.len());
        let mut state = self.db.lock();
        for name in targets {
            let set = if pattern {
                &mut self.patterns
            } else {
                &mut self.channels
            };
            if set.remove(&name) {
                if pattern {
                    state.pubsub.punsubscribe(&name, self.id);
                } else {
                    state.pubsub.unsubscribe(&name, self.id);
                }
            }
            replies.push(Frame::Array(vec![
                Frame::text(kind),
                Frame::Bulk(name),
                Frame::Integer(self.subscription_count()),
            ]));
        }
        replies
    }

    // ─────────────────────────── blocking commands ───────────────────────────

    /// BLPOP / BRPOP / BLMOVE: try the command; if there is nothing to pop,
    /// wait for any list push (or the timeout) and try again.
    async fn blocking(
        &mut self,
        spec: &CommandSpec,
        argv: &[Bytes],
        shutdown: &mut watch::Receiver<bool>,
    ) -> Frame {
        let timeout = match parse_timeout(&argv[argv.len() - 1]) {
            Ok(t) => t,
            Err(e) => return e.into(),
        };
        let deadline = Duration::try_from_secs_f64(timeout)
            .ok()
            .filter(|d| !d.is_zero())
            .and_then(|d| tokio::time::Instant::now().checked_add(d));

        let mut blocked = false;
        let reply = loop {
            // Register for wake-ups *before* checking, so a push that happens
            // between the check and the wait is not missed.
            let notified = self.db.list_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let reply = cmd::execute(&self.db, spec, argv);
            if !matches!(reply, Frame::Null | Frame::NullArray) {
                break reply;
            }
            if !blocked {
                blocked = true;
                Stats::incr(&self.db.stats.blocked_clients);
            }
            tokio::select! {
                _ = &mut notified => {}
                _ = sleep_until(deadline) => break reply,
                _ = crate::db::shutdown_requested(shutdown) => break reply,
            }
        };
        if blocked {
            Stats::decr(&self.db.stats.blocked_clients);
        }
        reply
    }

    // ─────────────────────────── admin ───────────────────────────

    fn client_command(&mut self, args: &[Bytes]) -> Frame {
        let sub = &args[0];
        if is(sub, "id") {
            Frame::Integer(self.id as i64)
        } else if is(sub, "setname") && args.len() == 2 {
            if args[1]
                .iter()
                .any(|b| b.is_ascii_whitespace() || !b.is_ascii_graphic())
            {
                return Frame::error(
                    "ERR Client names cannot contain spaces, newlines or special characters.",
                );
            }
            let name = if args[1].is_empty() {
                None
            } else {
                Some(args[1].clone())
            };
            self.set_name(name);
            Frame::ok()
        } else if is(sub, "getname") {
            let clients = self.db.clients.lock().unwrap_or_else(|p| p.into_inner());
            Frame::bulk_or_null(clients.get(&self.id).and_then(|c| c.name.clone()))
        } else if is(sub, "list") || is(sub, "info") {
            let clients = self.db.clients.lock().unwrap_or_else(|p| p.into_inner());
            let mut ids: Vec<&u64> = clients.keys().collect();
            ids.sort();
            let mut out = String::new();
            for id in ids {
                if is(sub, "info") && *id != self.id {
                    continue;
                }
                let c = &clients[id];
                out.push_str(&format!(
                    "id={} addr={} name={} age={}\n",
                    id,
                    c.addr,
                    c.name
                        .as_ref()
                        .map(|n| String::from_utf8_lossy(n).into_owned())
                        .unwrap_or_default(),
                    c.connected_at.elapsed().as_secs()
                ));
            }
            Frame::bulk(Bytes::from(out))
        } else if is(sub, "setinfo")
            || is(sub, "no-evict")
            || is(sub, "no-touch")
            || is(sub, "reply")
        {
            Frame::ok() // accepted for compatibility with client libraries
        } else {
            Frame::error(format!(
                "ERR unknown subcommand '{}'. Try CLIENT HELP.",
                String::from_utf8_lossy(sub)
            ))
        }
    }

    fn set_name(&self, name: Option<Bytes>) {
        if let Some(meta) = self
            .db
            .clients
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(&self.id)
        {
            meta.name = name;
        }
    }

    fn bgsave(&self) -> Frame {
        if self.db.bgsave_in_progress.load(Ordering::SeqCst) {
            return Frame::error("ERR Background save already in progress");
        }
        let db = self.db.clone();
        tokio::spawn(async move {
            let _ = persistence::save_snapshot(&db).await;
        });
        Frame::simple("Background saving started")
    }

    fn bgrewriteaof(&self) -> Frame {
        if !self.db.lock().aof_enabled() {
            return Frame::error("ERR AOF is not enabled (start with --appendonly yes)");
        }
        if self.db.aof_rewrite_in_progress.load(Ordering::SeqCst) {
            return Frame::error("ERR Background append only file rewriting already in progress");
        }
        let db = self.db.clone();
        tokio::spawn(async move {
            let _ = persistence::rewrite_aof(&db).await;
        });
        Frame::simple("Background append only file rewriting started")
    }

    fn replicaof(&self, host: &Bytes, port: &Bytes) -> Frame {
        if is(host, "no") && is(port, "one") {
            replication::replicaof(&self.db, None);
            return Frame::ok();
        }
        let Some(port) = std::str::from_utf8(port)
            .ok()
            .and_then(|p| p.parse::<u16>().ok())
        else {
            return Frame::error("ERR Invalid master port");
        };
        replication::replicaof(
            &self.db,
            Some((String::from_utf8_lossy(host).into_owned(), port)),
        );
        Frame::ok()
    }

    fn feed_monitor(&self, argv: &[Bytes]) {
        if self.db.monitor.receiver_count() == 0 {
            return;
        }
        let us = now_us();
        let mut line = format!("{}.{:06} [0 {}]", us / 1_000_000, us % 1_000_000, self.addr);
        for arg in argv {
            line.push_str(" \"");
            for &b in arg.iter() {
                match b {
                    b'"' => line.push_str("\\\""),
                    b'\\' => line.push_str("\\\\"),
                    b'\n' => line.push_str("\\n"),
                    b'\r' => line.push_str("\\r"),
                    b'\t' => line.push_str("\\t"),
                    0x20..=0x7e => line.push(b as char),
                    _ => line.push_str(&format!("\\x{b:02x}")),
                }
            }
            line.push('"');
        }
        let _ = self.db.monitor.send(Bytes::from(line));
    }

    /// Release everything this client registered.
    fn cleanup(&mut self) {
        self.unwatch_all();
        if self.is_subscribed() {
            let mut state = self.db.lock();
            for channel in self.channels.drain() {
                state.pubsub.unsubscribe(&channel, self.id);
            }
            for pattern in self.patterns.drain() {
                state.pubsub.punsubscribe(&pattern, self.id);
            }
        }
        self.db
            .clients
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.id);
        Stats::decr(&self.db.stats.connected_clients);
    }
}

/// A command frame must be an array of bulk strings.
fn to_argv(frame: Frame) -> Option<Vec<Bytes>> {
    match frame {
        Frame::Array(parts) => parts
            .into_iter()
            .map(|p| match p {
                Frame::Bulk(b) => Some(b),
                _ => None,
            })
            .collect(),
        _ => None,
    }
}

fn shutdown_mode(args: &[Bytes]) -> Result<u8, CmdError> {
    let mut mode = crate::db::SHUTDOWN_DEFAULT;
    for arg in args {
        if is(arg, "nosave") {
            mode = SHUTDOWN_NOSAVE;
        } else if is(arg, "save") {
            mode = SHUTDOWN_SAVE;
        } else if !(is(arg, "now") || is(arg, "force")) {
            return Err(CmdError::syntax());
        }
    }
    Ok(mode)
}

/// Compare passwords without leaking how many leading bytes matched.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

async fn sleep_until(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(d) => tokio::time::sleep_until(d).await,
        None => std::future::pending().await,
    }
}

async fn next_monitor_line(rx: &mut Option<broadcast::Receiver<Bytes>>) -> String {
    let Some(rx) = rx else {
        return std::future::pending().await;
    };
    loop {
        match rx.recv().await {
            Ok(line) => return String::from_utf8_lossy(&line).into_owned(),
            Err(broadcast::error::RecvError::Lagged(_)) => continue,
            Err(broadcast::error::RecvError::Closed) => return std::future::pending().await,
        }
    }
}

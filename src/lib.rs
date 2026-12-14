//! # redis-clone
//!
//! A Redis-compatible in-memory data store, written in Rust with Tokio.
//!
//! The crate is a library (so integration tests can start real servers) plus
//! a small binary in `main.rs`.
//!
//! | Module          | What it does                                              |
//! |-----------------|-----------------------------------------------------------|
//! | [`frame`]       | RESP protocol: bytes ⇄ [`frame::Frame`]                   |
//! | [`connection`]  | Buffered reading/writing of frames on a TCP socket        |
//! | [`db`]          | Keyspace, expiry, WATCH, pub/sub registry, shared state   |
//! | [`cmd`]         | Command table + ~150 command implementations              |
//! | [`persistence`] | Snapshots, append-only file, AOF rewrite                  |
//! | [`replication`] | Master → replica streaming                                |
//! | [`server`]      | Accept loop, background jobs, graceful shutdown           |

pub mod admin;
mod client;
pub mod cmd;
pub mod config;
pub mod connection;
pub mod db;
pub mod frame;
pub mod glob;
pub mod persistence;
pub mod replication;
pub mod server;
pub mod util;

pub use config::Config;
pub use server::{start, ServerHandle};

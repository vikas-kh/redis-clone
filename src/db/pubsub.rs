//! Publish/Subscribe registry.
//!
//! Every client has its own channel ("mailbox") for push messages. Subscribing
//! stores a clone of the client's mailbox sender under the channel name (or
//! pattern). PUBLISH looks up the subscribers and drops a message into each
//! mailbox; the client's connection task then writes it to the socket.

use std::collections::HashMap;

use bytes::Bytes;
use tokio::sync::mpsc::UnboundedSender;

use crate::frame::Frame;
use crate::glob::glob_match;

pub type PushSender = UnboundedSender<Frame>;

#[derive(Default)]
pub struct PubSub {
    channels: HashMap<Bytes, HashMap<u64, PushSender>>,
    patterns: HashMap<Bytes, HashMap<u64, PushSender>>,
}

impl PubSub {
    pub fn subscribe(&mut self, channel: Bytes, client: u64, tx: PushSender) {
        self.channels.entry(channel).or_default().insert(client, tx);
    }

    pub fn unsubscribe(&mut self, channel: &[u8], client: u64) {
        if let Some(subs) = self.channels.get_mut(channel) {
            subs.remove(&client);
            if subs.is_empty() {
                self.channels.remove(channel);
            }
        }
    }

    pub fn psubscribe(&mut self, pattern: Bytes, client: u64, tx: PushSender) {
        self.patterns.entry(pattern).or_default().insert(client, tx);
    }

    pub fn punsubscribe(&mut self, pattern: &[u8], client: u64) {
        if let Some(subs) = self.patterns.get_mut(pattern) {
            subs.remove(&client);
            if subs.is_empty() {
                self.patterns.remove(pattern);
            }
        }
    }

    /// Deliver a message. Returns how many clients received it.
    pub fn publish(&self, channel: &Bytes, message: &Bytes) -> usize {
        let mut delivered = 0;
        if let Some(subs) = self.channels.get(channel) {
            let frame = Frame::Array(vec![
                Frame::text("message"),
                Frame::Bulk(channel.clone()),
                Frame::Bulk(message.clone()),
            ]);
            for tx in subs.values() {
                if tx.send(frame.clone()).is_ok() {
                    delivered += 1;
                }
            }
        }
        for (pattern, subs) in &self.patterns {
            if glob_match(pattern, channel) {
                let frame = Frame::Array(vec![
                    Frame::text("pmessage"),
                    Frame::Bulk(pattern.clone()),
                    Frame::Bulk(channel.clone()),
                    Frame::Bulk(message.clone()),
                ]);
                for tx in subs.values() {
                    if tx.send(frame.clone()).is_ok() {
                        delivered += 1;
                    }
                }
            }
        }
        delivered
    }

    /// Active channels (with at least one subscriber), optionally filtered.
    pub fn channels(&self, pattern: Option<&[u8]>) -> Vec<Bytes> {
        let mut out: Vec<Bytes> = self
            .channels
            .keys()
            .filter(|c| pattern.is_none_or(|p| glob_match(p, c)))
            .cloned()
            .collect();
        out.sort();
        out
    }

    pub fn subscriber_count(&self, channel: &[u8]) -> usize {
        self.channels.get(channel).map_or(0, |s| s.len())
    }

    pub fn pattern_count(&self) -> usize {
        self.patterns.len()
    }
}

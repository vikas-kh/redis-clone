//! Skip list ordered by (score, member) — the same structure real Redis uses
//! for sorted sets.
//!
//! A skip list is a linked list with "express lanes". Every node is in level 0;
//! about 1/4 of nodes are also in level 1, 1/16 in level 2, and so on. A search
//! starts in the highest lane and drops down a level whenever the next node
//! would overshoot, so it takes O(log n) steps on average.
//!
//! ```text
//! level 2: HEAD ─────────────────────────▶ 40 ────────────────────▶ None
//! level 1: HEAD ────────▶ 20 ────────────▶ 40 ────────▶ 60 ───────▶ None
//! level 0: HEAD ─▶ 10 ─▶ 20 ─▶ 30 ─▶ 40 ─▶ 50 ─▶ 60 ─▶ 70 ─▶ None
//! ```
//!
//! Each forward link also stores its **span**: how many level-0 nodes it jumps
//! over. Adding up spans along a search path gives a node's *rank* (its index)
//! in O(log n) — that is how ZRANK and ZRANGE by index stay fast.
//!
//! Nodes live in a `Vec` (an "arena") and refer to each other by index instead
//! of pointers. That keeps the code 100% safe Rust with no `unsafe`, `Rc` or
//! `RefCell`. Freed slots are reused through a free list.

use std::cmp::Ordering;

use bytes::Bytes;

use crate::util::random_u64;

const MAX_LEVEL: usize = 32;
/// Index of the head sentinel node in the arena.
const HEAD: usize = 0;

#[derive(Clone, Debug)]
struct Link {
    forward: Option<usize>,
    span: usize,
}

#[derive(Clone, Debug)]
struct Node {
    member: Bytes,
    score: f64,
    backward: Option<usize>,
    links: Vec<Link>,
}

#[derive(Clone, Debug)]
pub struct SkipList {
    nodes: Vec<Node>,
    free: Vec<usize>,
    level: usize,
    len: usize,
    tail: Option<usize>,
}

/// Score bound for range queries: `5` is inclusive, `(5` is exclusive.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ScoreBound {
    pub value: f64,
    pub exclusive: bool,
}

impl ScoreBound {
    pub fn inclusive(value: f64) -> Self {
        ScoreBound {
            value,
            exclusive: false,
        }
    }

    /// Is `score` above this bound used as a minimum?
    pub fn allows_as_min(&self, score: f64) -> bool {
        if self.exclusive {
            score > self.value
        } else {
            score >= self.value
        }
    }

    /// Is `score` below this bound used as a maximum?
    pub fn allows_as_max(&self, score: f64) -> bool {
        if self.exclusive {
            score < self.value
        } else {
            score <= self.value
        }
    }
}

fn compare(score_a: f64, member_a: &[u8], score_b: f64, member_b: &[u8]) -> Ordering {
    score_a
        .partial_cmp(&score_b)
        .unwrap_or(Ordering::Equal)
        .then_with(|| member_a.cmp(member_b))
}

fn random_level() -> usize {
    let mut level = 1;
    // Each extra level with probability 1/4.
    while level < MAX_LEVEL && random_u64().is_multiple_of(4) {
        level += 1;
    }
    level
}

impl Default for SkipList {
    fn default() -> Self {
        Self::new()
    }
}

impl SkipList {
    pub fn new() -> SkipList {
        let head = Node {
            member: Bytes::new(),
            score: 0.0,
            backward: None,
            links: vec![
                Link {
                    forward: None,
                    span: 0
                };
                MAX_LEVEL
            ],
        };
        SkipList {
            nodes: vec![head],
            free: Vec::new(),
            level: 1,
            len: 0,
            tail: None,
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Is node `idx` ordered before (score, member)?
    fn before(&self, idx: usize, score: f64, member: &[u8]) -> bool {
        let n = &self.nodes[idx];
        compare(n.score, &n.member, score, member) == Ordering::Less
    }

    fn alloc(&mut self, node: Node) -> usize {
        match self.free.pop() {
            Some(idx) => {
                self.nodes[idx] = node;
                idx
            }
            None => {
                self.nodes.push(node);
                self.nodes.len() - 1
            }
        }
    }

    /// Insert a member. The caller guarantees it is not already present.
    pub fn insert(&mut self, score: f64, member: Bytes) {
        let mut update = [HEAD; MAX_LEVEL];
        let mut rank = [0usize; MAX_LEVEL];

        // Find, on every level, the last node before the insert position.
        let mut x = HEAD;
        for i in (0..self.level).rev() {
            rank[i] = if i == self.level - 1 { 0 } else { rank[i + 1] };
            while let Some(next) = self.nodes[x].links[i].forward {
                if self.before(next, score, &member) {
                    rank[i] += self.nodes[x].links[i].span;
                    x = next;
                } else {
                    break;
                }
            }
            update[i] = x;
        }

        let level = random_level();
        if level > self.level {
            for i in self.level..level {
                rank[i] = 0;
                update[i] = HEAD;
                self.nodes[HEAD].links[i].span = self.len;
            }
            self.level = level;
        }

        let new = self.alloc(Node {
            member,
            score,
            backward: None,
            links: vec![
                Link {
                    forward: None,
                    span: 0
                };
                level
            ],
        });

        for i in 0..level {
            let prev = update[i];
            let jumped = rank[0] - rank[i];
            self.nodes[new].links[i].forward = self.nodes[prev].links[i].forward;
            self.nodes[prev].links[i].forward = Some(new);
            self.nodes[new].links[i].span = self.nodes[prev].links[i].span - jumped;
            self.nodes[prev].links[i].span = jumped + 1;
        }
        // Links above the new node's height now jump over one more node.
        for (i, &prev) in update.iter().enumerate().take(self.level).skip(level) {
            self.nodes[prev].links[i].span += 1;
        }

        self.nodes[new].backward = if update[0] == HEAD {
            None
        } else {
            Some(update[0])
        };
        match self.nodes[new].links[0].forward {
            Some(next) => self.nodes[next].backward = Some(new),
            None => self.tail = Some(new),
        }
        self.len += 1;
    }

    /// Remove (score, member). Returns false if it was not there.
    pub fn delete(&mut self, score: f64, member: &[u8]) -> bool {
        let mut update = [HEAD; MAX_LEVEL];
        let mut x = HEAD;
        for i in (0..self.level).rev() {
            while let Some(next) = self.nodes[x].links[i].forward {
                if self.before(next, score, member) {
                    x = next;
                } else {
                    break;
                }
            }
            update[i] = x;
        }
        match self.nodes[x].links[0].forward {
            Some(target)
                if self.nodes[target].score == score && self.nodes[target].member == member =>
            {
                self.unlink(target, &update);
                true
            }
            _ => false,
        }
    }

    fn unlink(&mut self, x: usize, update: &[usize; MAX_LEVEL]) {
        for (i, &prev) in update.iter().enumerate().take(self.level) {
            if self.nodes[prev].links[i].forward == Some(x) {
                self.nodes[prev].links[i].span += self.nodes[x].links[i].span;
                self.nodes[prev].links[i].span -= 1;
                self.nodes[prev].links[i].forward = self.nodes[x].links[i].forward;
            } else {
                self.nodes[prev].links[i].span -= 1;
            }
        }
        match self.nodes[x].links[0].forward {
            Some(next) => self.nodes[next].backward = self.nodes[x].backward,
            None => self.tail = self.nodes[x].backward,
        }
        while self.level > 1 && self.nodes[HEAD].links[self.level - 1].forward.is_none() {
            self.level -= 1;
        }
        self.len -= 1;
        // Release the slot for reuse.
        self.nodes[x].member = Bytes::new();
        self.nodes[x].links = Vec::new();
        self.free.push(x);
    }

    /// 0-based rank of (score, member), or None if not present.
    pub fn rank(&self, score: f64, member: &[u8]) -> Option<usize> {
        let mut x = HEAD;
        let mut rank = 0;
        for i in (0..self.level).rev() {
            while let Some(next) = self.nodes[x].links[i].forward {
                let n = &self.nodes[next];
                if compare(n.score, &n.member, score, member) != Ordering::Greater {
                    rank += self.nodes[x].links[i].span;
                    x = next;
                } else {
                    break;
                }
            }
            if x != HEAD && self.nodes[x].score == score && self.nodes[x].member == member {
                return Some(rank - 1);
            }
        }
        None
    }

    /// Node at 0-based `rank`.
    pub fn by_rank(&self, rank: usize) -> Option<usize> {
        if rank >= self.len {
            return None;
        }
        let target = rank + 1;
        let mut traversed = 0;
        let mut x = HEAD;
        for i in (0..self.level).rev() {
            while let Some(next) = self.nodes[x].links[i].forward {
                if traversed + self.nodes[x].links[i].span <= target {
                    traversed += self.nodes[x].links[i].span;
                    x = next;
                } else {
                    break;
                }
            }
            if traversed == target {
                return Some(x);
            }
        }
        None
    }

    /// First node with min <= score <= max.
    pub fn first_in_range(&self, min: ScoreBound, max: ScoreBound) -> Option<usize> {
        let mut x = HEAD;
        for i in (0..self.level).rev() {
            while let Some(next) = self.nodes[x].links[i].forward {
                if !min.allows_as_min(self.nodes[next].score) {
                    x = next;
                } else {
                    break;
                }
            }
        }
        let candidate = self.nodes[x].links[0].forward?;
        max.allows_as_max(self.nodes[candidate].score)
            .then_some(candidate)
    }

    /// Last node with min <= score <= max.
    pub fn last_in_range(&self, min: ScoreBound, max: ScoreBound) -> Option<usize> {
        let mut x = HEAD;
        for i in (0..self.level).rev() {
            while let Some(next) = self.nodes[x].links[i].forward {
                if max.allows_as_max(self.nodes[next].score) {
                    x = next;
                } else {
                    break;
                }
            }
        }
        (x != HEAD && min.allows_as_min(self.nodes[x].score)).then_some(x)
    }

    pub fn first(&self) -> Option<usize> {
        self.nodes[HEAD].links[0].forward
    }

    pub fn last(&self) -> Option<usize> {
        self.tail
    }

    pub fn next(&self, idx: usize) -> Option<usize> {
        self.nodes[idx].links[0].forward
    }

    pub fn prev(&self, idx: usize) -> Option<usize> {
        self.nodes[idx].backward
    }

    pub fn member(&self, idx: usize) -> &Bytes {
        &self.nodes[idx].member
    }

    pub fn score(&self, idx: usize) -> f64 {
        self.nodes[idx].score
    }

    /// Iterate (member, score) in ascending order.
    pub fn iter(&self) -> impl Iterator<Item = (&Bytes, f64)> + '_ {
        let mut cur = self.first();
        std::iter::from_fn(move || {
            let idx = cur?;
            cur = self.next(idx);
            Some((&self.nodes[idx].member, self.nodes[idx].score))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    /// Reference ordering that BTreeSet can use: (score bits made sortable, member).
    fn key(score: f64, member: &[u8]) -> (i64, Vec<u8>) {
        // Map f64 to an i64 with the same ordering (for finite numbers).
        let bits = score.to_bits() as i64;
        let ordered = if bits < 0 { bits ^ i64::MAX } else { bits };
        (ordered, member.to_vec())
    }

    #[test]
    fn insert_rank_delete_basic() {
        let mut sl = SkipList::new();
        for (s, m) in [(3.0, "c"), (1.0, "a"), (2.0, "b"), (2.0, "bb")] {
            sl.insert(s, Bytes::from(m));
        }
        let order: Vec<_> = sl.iter().map(|(m, s)| (m.clone(), s)).collect();
        assert_eq!(
            order,
            vec![
                (Bytes::from("a"), 1.0),
                (Bytes::from("b"), 2.0),
                (Bytes::from("bb"), 2.0),
                (Bytes::from("c"), 3.0)
            ]
        );
        assert_eq!(sl.rank(2.0, b"bb"), Some(2));
        assert_eq!(sl.rank(9.0, b"zz"), None);
        assert_eq!(sl.member(sl.by_rank(3).unwrap()), &Bytes::from("c"));
        assert!(sl.delete(2.0, b"b"));
        assert!(!sl.delete(2.0, b"b"));
        assert_eq!(sl.rank(3.0, b"c"), Some(2));
        assert_eq!(sl.len(), 3);
    }

    #[test]
    fn random_operations_match_reference() {
        let mut sl = SkipList::new();
        let mut reference: BTreeSet<(i64, Vec<u8>)> = BTreeSet::new();
        let mut present: Vec<(f64, Vec<u8>)> = Vec::new();

        for step in 0..4000 {
            if present.is_empty() || !random_u64().is_multiple_of(3) {
                let score = (random_u64() % 50) as f64 - 25.0;
                let member = format!("m{}", random_u64() % 500).into_bytes();
                if present.iter().any(|(_, m)| *m == member) {
                    continue;
                }
                sl.insert(score, Bytes::from(member.clone()));
                reference.insert(key(score, &member));
                present.push((score, member));
            } else {
                let i = random_u64() as usize % present.len();
                let (score, member) = present.swap_remove(i);
                assert!(sl.delete(score, &member));
                reference.remove(&key(score, &member));
            }

            if step % 50 == 0 {
                assert_eq!(sl.len(), reference.len());
                let ours: Vec<_> = sl.iter().map(|(m, s)| key(s, m)).collect();
                let expected: Vec<_> = reference.iter().cloned().collect();
                assert_eq!(ours, expected);
                for (rank, (m, s)) in sl.iter().enumerate() {
                    assert_eq!(sl.rank(s, m), Some(rank));
                    assert_eq!(
                        sl.by_rank(rank).map(|i| sl.member(i).clone()),
                        Some(m.clone())
                    );
                }
                // Backward links must mirror forward order.
                let mut back = Vec::new();
                let mut cur = sl.last();
                while let Some(i) = cur {
                    back.push(key(sl.score(i), sl.member(i)));
                    cur = sl.prev(i);
                }
                back.reverse();
                assert_eq!(back, expected);
            }
        }
    }

    #[test]
    fn score_ranges() {
        let mut sl = SkipList::new();
        for i in 0..10 {
            sl.insert(i as f64, Bytes::from(format!("m{i}")));
        }
        let lo = ScoreBound {
            value: 3.0,
            exclusive: true,
        };
        let hi = ScoreBound::inclusive(6.0);
        assert_eq!(sl.score(sl.first_in_range(lo, hi).unwrap()), 4.0);
        assert_eq!(sl.score(sl.last_in_range(lo, hi).unwrap()), 6.0);
        let empty_lo = ScoreBound::inclusive(20.0);
        assert!(sl
            .first_in_range(empty_lo, ScoreBound::inclusive(30.0))
            .is_none());
        assert!(sl
            .last_in_range(empty_lo, ScoreBound::inclusive(30.0))
            .is_none());
    }
}

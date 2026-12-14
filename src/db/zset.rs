//! Sorted set = hash map (member → score) + skip list (ordered by score).
//!
//! The hash map answers "what is this member's score?" in O(1).
//! The skip list answers "what is at rank N / in score range X..Y?" in O(log n).
//! Every change updates both, so they always agree.

use std::collections::HashMap;

use bytes::Bytes;

use super::skiplist::{ScoreBound, SkipList};

#[derive(Clone, Debug, Default)]
pub struct SortedSet {
    scores: HashMap<Bytes, f64>,
    list: SkipList,
}

impl SortedSet {
    pub fn new() -> SortedSet {
        SortedSet::default()
    }

    pub fn len(&self) -> usize {
        self.scores.len()
    }

    pub fn is_empty(&self) -> bool {
        self.scores.is_empty()
    }

    pub fn score(&self, member: &[u8]) -> Option<f64> {
        self.scores.get(member).copied()
    }

    /// Insert or update. Returns true if the member is new.
    pub fn insert(&mut self, member: Bytes, score: f64) -> bool {
        match self.scores.get_mut(&member) {
            Some(old) => {
                if *old != score {
                    self.list.delete(*old, &member);
                    self.list.insert(score, member);
                    *old = score;
                }
                false
            }
            None => {
                self.list.insert(score, member.clone());
                self.scores.insert(member, score);
                true
            }
        }
    }

    pub fn remove(&mut self, member: &[u8]) -> bool {
        match self.scores.remove(member) {
            Some(score) => {
                self.list.delete(score, member);
                true
            }
            None => false,
        }
    }

    /// 0-based rank; `rev` counts from the highest score.
    pub fn rank(&self, member: &[u8], rev: bool) -> Option<usize> {
        let score = self.score(member)?;
        let rank = self.list.rank(score, member)?;
        Some(if rev { self.len() - 1 - rank } else { rank })
    }

    /// Members with rank in `start..=stop` (already normalized, in bounds).
    pub fn range_by_rank(&self, start: usize, stop: usize, rev: bool) -> Vec<(Bytes, f64)> {
        let count = stop + 1 - start;
        let mut out = Vec::with_capacity(count);
        let mut cur = if rev {
            self.list.by_rank(self.len() - 1 - start)
        } else {
            self.list.by_rank(start)
        };
        while let Some(idx) = cur {
            if out.len() == count {
                break;
            }
            out.push((self.list.member(idx).clone(), self.list.score(idx)));
            cur = if rev {
                self.list.prev(idx)
            } else {
                self.list.next(idx)
            };
        }
        out
    }

    /// Members with min <= score <= max, skipping `offset`, at most `limit`.
    pub fn range_by_score(
        &self,
        min: ScoreBound,
        max: ScoreBound,
        rev: bool,
        offset: usize,
        limit: Option<usize>,
    ) -> Vec<(Bytes, f64)> {
        let mut out = Vec::new();
        let mut cur = if rev {
            self.list.last_in_range(min, max)
        } else {
            self.list.first_in_range(min, max)
        };
        let mut skipped = 0;
        while let Some(idx) = cur {
            let score = self.list.score(idx);
            let inside = if rev {
                min.allows_as_min(score)
            } else {
                max.allows_as_max(score)
            };
            if !inside || limit.is_some_and(|l| out.len() >= l) {
                break;
            }
            if skipped < offset {
                skipped += 1;
            } else {
                out.push((self.list.member(idx).clone(), score));
            }
            cur = if rev {
                self.list.prev(idx)
            } else {
                self.list.next(idx)
            };
        }
        out
    }

    /// Number of members with min <= score <= max, in O(log n).
    pub fn count_in_range(&self, min: ScoreBound, max: ScoreBound) -> usize {
        let (Some(first), Some(last)) = (
            self.list.first_in_range(min, max),
            self.list.last_in_range(min, max),
        ) else {
            return 0;
        };
        let rank = |idx| self.list.rank(self.list.score(idx), self.list.member(idx));
        match (rank(first), rank(last)) {
            (Some(a), Some(b)) if b >= a => b - a + 1,
            _ => 0,
        }
    }

    /// Remove and return up to `count` lowest (or highest, if `max`) members.
    pub fn pop(&mut self, count: usize, max: bool) -> Vec<(Bytes, f64)> {
        let mut out = Vec::new();
        while out.len() < count {
            let idx = if max {
                self.list.last()
            } else {
                self.list.first()
            };
            let Some(idx) = idx else { break };
            let member = self.list.member(idx).clone();
            let score = self.list.score(idx);
            self.remove(&member);
            out.push((member, score));
        }
        out
    }

    /// All members in ascending score order.
    pub fn iter(&self) -> impl Iterator<Item = (&Bytes, f64)> + '_ {
        self.list.iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    #[test]
    fn insert_update_rank() {
        let mut z = SortedSet::new();
        assert!(z.insert(b("a"), 1.0));
        assert!(z.insert(b("b"), 2.0));
        assert!(z.insert(b("c"), 3.0));
        assert!(!z.insert(b("a"), 10.0)); // update moves "a" to the end
        assert_eq!(z.rank(b"a", false), Some(2));
        assert_eq!(z.rank(b"a", true), Some(0));
        assert_eq!(z.score(b"a"), Some(10.0));
        assert_eq!(
            z.range_by_rank(0, 1, false),
            vec![(b("b"), 2.0), (b("c"), 3.0)]
        );
        assert_eq!(z.range_by_rank(0, 0, true), vec![(b("a"), 10.0)]);
    }

    #[test]
    fn score_queries() {
        let mut z = SortedSet::new();
        for i in 1..=10 {
            z.insert(b(&format!("m{i:02}")), i as f64);
        }
        let min = ScoreBound::inclusive(3.0);
        let max = ScoreBound {
            value: 7.0,
            exclusive: true,
        };
        assert_eq!(z.count_in_range(min, max), 4);
        let got: Vec<f64> = z
            .range_by_score(min, max, false, 1, Some(2))
            .iter()
            .map(|x| x.1)
            .collect();
        assert_eq!(got, vec![4.0, 5.0]);
        let rev: Vec<f64> = z
            .range_by_score(min, max, true, 0, None)
            .iter()
            .map(|x| x.1)
            .collect();
        assert_eq!(rev, vec![6.0, 5.0, 4.0, 3.0]);
        assert_eq!(z.pop(2, true), vec![(b("m10"), 10.0), (b("m09"), 9.0)]);
        assert_eq!(z.len(), 8);
    }
}

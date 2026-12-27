//! Check 26: a right half keeps its majority (SHARD.md §5 and §8).
//!
//! It is asked of every split from its entry's commit until R has committed an entry of its own,
//! which any record of any server may show. Two clauses:
//!
//! 1. **Nobody throws `s` away.** No voter of R that has `s` in its log of P, and has not applied
//!    it, is given a snapshot of P from after `s` or deletes its replica of P.
//! 2. **A majority can make R.** After each moment as many of R's voters as a majority have R, or
//!    `s` in their log. Where a voter lost its store with one of the two in it, one fewer is
//!    enough for as long as that voter has nothing. A store that is lost with neither in it
//!    excuses nothing.
//!
//! What a crash cuts from the trace is not held against anybody. A node that starts again is not
//! judged before it has stated what it holds. A split that nobody has traced is judged from its
//! first trace on, with what was stated, installed, deleted and lost before it.

use super::{FirstCopies, FirstCopy};
use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, RangeCause, TraceEvent};
use ananke_raft::steps::{Map, Set};

/// What went wrong with one right half.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum What {
    /// A voter with the split unapplied in its log was given its parent from after it.
    Installed {
        /// The voter.
        node: u64,
        /// The last entry that the snapshot covers.
        through: u64,
    },
    /// A voter with the split unapplied in its log deleted its replica of the parent.
    Deleted {
        /// The voter.
        node: u64,
    },
    /// Too few voters had the right half, or the split in their log.
    Few {
        /// Those that had.
        having: Vec<u64>,
        /// Those that lost a store with one of the two in it, and have had nothing since.
        lost: Vec<u64>,
        /// All.
        voters: Vec<u64>,
    },
}

/// One violation of check 26.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Wrong {
    /// When.
    pub at: Instant,
    /// The right half.
    pub right: u64,
    /// The range that split.
    pub parent: u64,
    /// The split's index in the parent's log.
    pub index: u64,
    /// What went wrong.
    pub what: What,
}

impl std::fmt::Display for Wrong {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self { at, right, .. } = self;
        let split = format!("the split at {} of range {}", self.index, self.parent);
        write!(f, "a right half keeps its majority: at {at:?} ")?;
        match &self.what {
            What::Installed { node, through } => write!(
                f,
                "node {node} was given range {} through {through} with {split} unapplied in its \
                 log",
                self.parent
            ),
            What::Deleted { node } => write!(
                f,
                "node {node} deleted its replica of range {} with {split} unapplied in its log",
                self.parent
            ),
            What::Few {
                having,
                lost,
                voters,
            } => write!(
                f,
                "of its voters {voters:?} only {having:?} had it, or had {split} in their log, \
                 and {lost:?} had lost a store with one of the two"
            ),
        }?;
        write!(f, ", and range {right} had committed nothing of its own")
    }
}

/// Unapplied entries that an install or a deletion took out of a log.
#[derive(Clone, Debug)]
pub(super) struct Dropped {
    at: Instant,
    range: u64,
    entries: Vec<(u64, u64)>,
    what: What,
}

/// What a lost store had.
#[derive(Clone, Debug)]
pub(super) struct Refused {
    node: u64,
    held: Set<u64>,
    /// The range, the index and the term of each unapplied entry.
    waits: Vec<(u64, u64, u64)>,
}

impl What {
    const fn node(&self) -> u64 {
        match self {
            Self::Installed { node, .. } | Self::Deleted { node } => *node,
            Self::Few { .. } => 0,
        }
    }
}

impl FirstCopy {
    fn has(&self, voter: u64) -> bool {
        self.copies.contains(&voter) || self.waits.contains(&voter)
    }

    /// The second clause as it stands.
    fn few(&self) -> Option<What> {
        let having: Vec<u64> = (self.voters.iter().copied())
            .filter(|one| self.has(*one))
            .collect();
        let lost: Vec<u64> = (self.voters.iter().copied())
            .filter(|one| self.stores.contains(one) && !self.has(*one))
            .collect();
        (having.len() + lost.len() < self.voters.len() / 2 + 1).then(|| What::Few {
            having,
            lost,
            voters: self.voters.clone(),
        })
    }

    fn wrong(&self, at: Instant, right: u64, what: What) -> Wrong {
        Wrong {
            at,
            right,
            parent: self.parent,
            index: self.index,
            what,
        }
    }
}

impl FirstCopies {
    /// What stood wrong first.
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    pub fn verdict(&self) -> Result<(), String> {
        self.wrong
            .first()
            .map_or(Ok(()), |wrong| Err(wrong.to_string()))
    }

    /// [`verdict`](Self::verdict) of a run that ended, the last moment with it.
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    pub fn ended(&self) -> Result<(), String> {
        self.verdict()?;
        let at = self.now.unwrap_or(Instant::from_nanos(0));
        let last = self
            .changed
            .iter()
            .find_map(|right| self.stands(*right, at));
        last.map_or(Ok(()), |wrong| Err(wrong.to_string()))
    }

    /// How many right halves had their voters traced, and how often one of their voters was given
    /// a snapshot of P from after the split, or deleted its P, before R's first commit.
    #[must_use]
    pub const fn judged(&self) -> (usize, usize) {
        (self.halves, self.passes)
    }

    /// Everything that is wrong in `records`, a whole run, in order.
    #[must_use]
    pub fn found(records: &[TraceRecord]) -> Vec<Wrong> {
        let mut fold = Self::default();
        records.iter().for_each(|record| fold.push(record));
        fold.settle();
        fold.wrong.sort();
        fold.wrong
    }

    /// The second clause for `right`, unless it is not to be judged now.
    fn stands(&self, right: u64, at: Instant) -> Option<Wrong> {
        let split = self.splits.get(&right)?;
        if split.committed.is_some() || split.voters.is_empty() || self.waits_for_a_start(split) {
            return None;
        }
        split.few().map(|what| split.wrong(at, right, what))
    }

    /// Whether a voter has started again and has not stated what it holds.
    fn waits_for_a_start(&self, split: &FirstCopy) -> bool {
        split.voters.iter().any(|one| self.starting.contains(one))
    }

    /// Judges the second clause for `right` at a moment that is over.
    pub(super) fn judge_majority(&mut self, right: u64, at: Instant) {
        if (self.splits.get(&right)).is_none_or(|split| self.waits_for_a_start(split)) {
            return;
        }
        let wrong = self.stands(right, at);
        let Some(split) = self.splits.get_mut(&right) else {
            return;
        };
        let kept = split.stores.iter().copied();
        let back: Vec<u64> = kept.filter(|one| split.has(*one)).collect();
        for one in back {
            split.stores.remove(&one);
        }
        let before = std::mem::replace(&mut split.few, wrong.is_some());
        self.wrong.extend(wrong.filter(|_| !before));
    }

    /// An entry of `range` is known to be committed. If it is the first of a right half's own, the
    /// check has nothing more to ask of it.
    fn reached(&mut self, range: u64, index: u64, at: Instant) {
        let top = self.reached.entry(range).or_default();
        *top = index.max(*top);
        let Some(split) = self.splits.get_mut(&range) else {
            return;
        };
        if split.committed.is_some() || split.voters.is_empty() || index <= split.floor {
            return;
        }
        split.committed = Some(at);
        if let Some(short) = split.short.last_mut().filter(|short| short.until.is_none()) {
            short.until = Some(at);
        }
        let parent = split.parent;
        if let Some(open) = self.open.get_mut(&parent) {
            open.retain(|right| *right != range);
        }
    }

    /// The first clause: the log of `range` on `what`'s node loses its entries through `through`.
    fn drops(&mut self, range: u64, through: u64, at: Instant, what: What) {
        let node = what.node();
        let entries: Vec<(u64, u64)> = self.logs.get(&(range, node)).map_or(Vec::new(), |log| {
            let waits = log.waits.iter().map(|(index, term)| (*index, *term));
            waits.filter(|(index, _)| *index <= through).collect()
        });
        for right in self.open.get(&range).cloned().unwrap_or_default() {
            let Some(split) = self.splits.get(&right) else {
                continue;
            };
            if split.index > through || !split.voters.contains(&node) {
                continue;
            }
            self.passes += 1;
            if entries.contains(&(split.index, split.term)) {
                self.wrong.push(split.wrong(at, right, what.clone()));
            }
        }
        if !entries.is_empty() {
            self.dropped.push(Dropped {
                at,
                range,
                entries,
                what,
            });
        }
    }

    /// A split whose first node had its entry from before a crash that cut the append's record: the
    /// entry's term is known from the apply, and with it who else has the entry.
    fn names_the_term(&mut self, range: u64, index: u64, term: u64) {
        for right in self.open.get(&range).cloned().unwrap_or_default() {
            let Some(split) = self.splits.get_mut(&right) else {
                continue;
            };
            if (split.term, split.index) == (0, index) {
                split.term = term;
                let has = self
                    .logs
                    .range((range, 0)..=(range, u64::MAX))
                    .filter(|(_, log)| log.waits.get(&index) == Some(&term));
                split.waits = has.map(|((_, server), _)| *server).collect();
                self.changed.insert(right);
            }
        }
    }

    /// The part of the check that has to see the state before `record` changes it.
    pub(super) fn before(&mut self, record: &TraceRecord, node: Option<u64>) {
        let at = record.at;
        match &record.event {
            TraceEvent::NodeRestarted { node } => {
                self.starting.insert(u64::from(node.get()));
            }
            TraceEvent::RangesRestated { ranges, .. } => {
                let Some(node) = node else { return };
                self.starting.remove(&node);
                self.holds.insert(node, ranges.iter().copied().collect());
            }
            TraceEvent::RangeCreated { range, .. } => {
                let Some(node) = node else { return };
                self.holds.entry(node).or_default().insert(*range);
            }
            TraceEvent::RangeRemoved { range, .. } => {
                let Some(node) = node else { return };
                self.drops(*range, u64::MAX, at, What::Deleted { node });
                self.each(*range, |split| {
                    split.applied.remove(&node);
                });
                self.holds.entry(node).or_default().remove(range);
            }
            TraceEvent::RaftSnapshot {
                server,
                range,
                last_index,
                taken,
                ..
            } => {
                if !*taken {
                    let (node, through) = (*server, *last_index);
                    self.drops(*range, through, at, What::Installed { node, through });
                }
                self.reached(*range, *last_index, at);
            }
            TraceEvent::RaftRefused { server, .. } => {
                self.starting.remove(server);
                let mut waits = Vec::new();
                for ((range, _), log) in self.logs.iter().filter(|((_, one), _)| one == server) {
                    waits.extend(
                        log.waits
                            .iter()
                            .map(|(index, term)| (*range, *index, *term)),
                    );
                }
                for (_, split) in self.splits.iter_mut() {
                    if split.committed.is_none() && split.has(*server) {
                        split.stores.insert(*server);
                    }
                    split.applied.remove(server);
                }
                let held = self.holds.remove(server).unwrap_or_default();
                self.refused.push(Refused {
                    node: *server,
                    held,
                    waits,
                });
            }
            TraceEvent::RaftApply {
                range,
                index,
                entry_term,
                ..
            } => {
                self.names_the_term(*range, *index, *entry_term);
                self.reached(*range, *index, at);
            }
            TraceEvent::RaftCommit { range, index, .. }
            | TraceEvent::RaftRecovered {
                range,
                applied: index,
                ..
            }
            | TraceEvent::RangeSplit { range, index, .. } => self.reached(*range, *index, at),
            _ => {}
        }
    }

    /// The part that has to see the state as `record` left it: a right half whose voters have just
    /// become known is judged for all that was traced before.
    pub(super) fn after(&mut self, record: &TraceRecord) {
        let TraceEvent::RangeCreated {
            range: right,
            cause: RangeCause::Split,
            ..
        } = record.event
        else {
            return;
        };
        let Some(split) = self.splits.get_mut(&right).filter(|one| !one.judged) else {
            return;
        };
        split.judged = true;
        self.halves += 1;
        for (node, held) in self.holds.iter() {
            if held.contains(&right) {
                split.copies.insert(*node);
            }
        }
        let entry = (split.index, split.term);
        for refused in &self.refused {
            let waited = (split.parent, split.index, split.term);
            let had = refused.held.contains(&right) || refused.waits.contains(&waited);
            if had && !split.has(refused.node) {
                split.stores.insert(refused.node);
            }
        }
        let own = self.reached.get(&right).copied().unwrap_or_default();
        if own > split.floor {
            self.reached(right, own, record.at);
            return;
        }
        let split = &*split;
        let before = self.dropped.iter().filter(|dropped| {
            dropped.range == split.parent
                && dropped.entries.contains(&entry)
                && split.voters.contains(&dropped.what.node())
        });
        let wrong = before.map(|dropped| split.wrong(dropped.at, right, dropped.what.clone()));
        let wrong: Vec<Wrong> = wrong.collect();
        self.wrong.extend(wrong);
    }
}

/// The state of a map that the check keeps for ranges nobody has split yet.
pub(super) type Holds = Map<u64, Set<u64>>;

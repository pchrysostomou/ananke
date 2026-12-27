//! How many copies a right half has before its first commit (SHARD.md §5, #406).
//!
//! A range P splits at the entry `s` of its log. A voter of P has the right half R once it has
//! applied `s`, and it can still make R as long as it has `s` in its log. So R is safe from the
//! loss of one store while a majority of R's voters have the one or the other. From the first
//! commit of R's own on, a majority has R itself.
//!
//! [`FirstCopies`] counts that, and [`verdict`] is check 26, which judges it.
// D-NNN

use ananke_env::sim::TraceRecord;
use ananke_env::{ApplyEffect, Instant, RangeCause, TraceEvent};
use ananke_raft::steps::{Map, Set};
use bytes::Bytes;

#[cfg(test)]
mod model;
mod plain;
mod verdict;
pub use plain::found_plainly;
use verdict::{Dropped, Holds, Refused};
pub use verdict::{What, Wrong};

#[cfg(test)]
mod tests;

/// What the trace has said of the log of one replica.
#[derive(Clone, Debug, Default)]
struct Log {
    /// The term of each entry that the replica has and has not applied.
    waits: Map<u64, u64>,
    /// The last entry it applied, or the end of the snapshot that it was given.
    applied: u64,
    /// The term of that entry.
    term: u64,
    /// The last index that its log no longer has.
    cut: u64,
}

/// How a voter that had `s` in its log, and had not applied it, was given a snapshot of P from
/// after `s`: what the leader of P had of `s` then.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Fed {
    /// It had applied `s`, and its log no longer had it.
    TheLogWasCut,
    /// It had applied `s`, and its log still had it.
    TheLogHadIt,
    /// It had never applied `s`: a snapshot from after `s` had taken it past the split too.
    ByOneTakenPastIt,
    /// The trace names no leader of P.
    Unknown,
}

/// A time in which fewer than a majority of R's voters had R, or `s` in P's log.
#[derive(Clone, Copy, Debug)]
pub struct Short {
    /// When it began.
    pub from: Instant,
    /// When it ended, by a copy or by R's first commit; `None` where the trace ends first.
    pub until: Option<Instant>,
    /// The fewest voters that had the one or the other.
    pub fewest: usize,
}

/// One split, and who has had its right half since.
#[derive(Clone, Debug)]
pub struct FirstCopy {
    /// The range that split.
    pub parent: u64,
    /// The split entry's index in the parent's log.
    pub index: u64,
    /// That entry's term.
    pub term: u64,
    /// The voters that the right half began with.
    pub voters: Vec<u64>,
    /// When the first replica applied the split.
    pub split: Instant,
    /// When the right half first committed an entry of its own.
    pub committed: Option<Instant>,
    /// The times at which too few had it.
    pub short: Vec<Short>,
    /// The voters that had `s`, had not applied it, and were given P from after it.
    pub fed: Vec<(u64, Fed)>,
    /// Who cut P's log past `s` before the first commit, and whether it led P.
    pub cut: Vec<(u64, bool)>,
    /// The voters without `s` that were given P from after it before the first commit, and
    /// whether one of them led P after that and before the first commit.
    pub past: Vec<(u64, bool)>,
    /// The only holder lost its store: when, and how many keys of R's span had a committed write.
    pub lost: Option<(Instant, usize)>,
    /// The index that the right half's log begins after.
    floor: u64,
    span: (Bytes, Bytes),
    copies: Set<u64>,
    waits: Set<u64>,
    applied: Set<u64>,
    /// The voters that lost a store with R or `s` in it and have had neither since.
    stores: Set<u64>,
    /// Whether check 26 found too few at the last moment that it judged.
    few: bool,
    /// Whether the voters are known, and all that came before was judged.
    judged: bool,
}

impl FirstCopy {
    /// How many of the voters have R, or `s` where it is not applied yet.
    fn having(&self) -> usize {
        let has = |voter: &&u64| self.copies.contains(*voter) || self.waits.contains(*voter);
        self.voters.iter().filter(has).count()
    }

    /// Judges the state as it stood at `at`, after everything that happened at that moment.
    fn judge(&mut self, at: Instant) {
        let having = self.having();
        let few = having < self.voters.len() / 2 + 1;
        let open = self.short.last_mut().filter(|short| short.until.is_none());
        match open {
            Some(short) if few => short.fewest = short.fewest.min(having),
            Some(short) => short.until = Some(at),
            None if few => self.short.push(Short {
                from: at,
                until: None,
                fewest: having,
            }),
            None => {}
        }
    }
}

/// Counts the copies of every right half until its first commit.
#[derive(Clone, Debug, Default)]
pub struct FirstCopies {
    /// What each server has of each range's log, by range and server: a split asks its own range's.
    logs: Map<(u64, u64), Log>,
    /// The splits, by the right half.
    splits: Map<u64, FirstCopy>,
    /// Of each range, the right halves of its splits that have committed nothing yet.
    open: Map<u64, Vec<u64>>,
    leaders: Map<u64, u64>,
    written: Set<Bytes>,
    /// The right halves whose state changed at the moment `now`.
    changed: Set<u64>,
    now: Option<Instant>,
    /// The ranges that each node has a replica of.
    holds: Holds,
    /// The highest entry of each range that some record shows committed.
    reached: Map<u64, u64>,
    /// The nodes that have started again and have not stated yet what they hold.
    starting: Set<u64>,
    dropped: Vec<Dropped>,
    refused: Vec<Refused>,
    wrong: Vec<Wrong>,
    halves: usize,
    passes: usize,
}

impl FirstCopies {
    /// The splits seen, by the id of the right half.
    pub fn splits(&self) -> impl Iterator<Item = (&u64, &FirstCopy)> {
        self.splits.iter()
    }

    /// Runs `change` on every split of `parent` whose right half has committed nothing.
    fn each(&mut self, parent: u64, mut change: impl FnMut(&mut FirstCopy)) {
        for right in self.open.get(&parent).cloned().unwrap_or_default() {
            if let Some(split) = self.splits.get_mut(&right) {
                change(split);
                self.changed.insert(right);
            }
        }
    }

    /// Judges what changed at the moment that is over.
    pub fn settle(&mut self) {
        let Some(at) = self.now else { return };
        for right in std::mem::take(&mut self.changed).iter() {
            if let Some(split) = self
                .splits
                .get_mut(right)
                .filter(|one| one.committed.is_none())
            {
                split.judge(at);
            }
            self.judge_majority(*right, at);
        }
    }

    /// Feeds the next record of the trace.
    pub fn push(&mut self, record: &TraceRecord) {
        if self.now != Some(record.at) {
            self.settle();
            self.now = Some(record.at);
        }
        let node = record.node.map(|node| u64::from(node.get()));
        self.before(record, node);
        match &record.event {
            TraceEvent::RaftAppend {
                server,
                range,
                index,
                entry_term,
                ..
            } => {
                let log = self.logs.entry((*range, *server)).or_default();
                if *index > log.applied {
                    log.waits.insert(*index, *entry_term);
                }
                self.each(*range, |split| {
                    if (split.index, split.term) == (*index, *entry_term)
                        && !split.applied.contains(server)
                    {
                        split.waits.insert(*server);
                    }
                });
            }
            TraceEvent::RaftTruncate {
                server,
                range,
                from_index,
            } => {
                self.logs
                    .entry((*range, *server))
                    .or_default()
                    .waits
                    .cut_from(from_index);
                self.each(*range, |split| {
                    if split.index >= *from_index {
                        split.waits.remove(server);
                    }
                });
            }
            TraceEvent::RaftApply {
                server,
                range,
                index,
                entry_term,
                key,
                effect,
                ..
            } => {
                let log = self.logs.entry((*range, *server)).or_default();
                (log.applied, log.term) = (*index, *entry_term);
                log.waits.cut_through(index);
                if let (Some(key), ApplyEffect::Applied) = (key, effect) {
                    self.written.insert(key.clone());
                }
                self.each(*range, |split| {
                    if split.index <= *index {
                        split.waits.remove(server);
                    }
                });
            }
            TraceEvent::RangeSplit {
                range,
                right,
                index,
                ..
            } => {
                let Some(node) = node else { return };
                if self.splits.get(right).is_none() {
                    let log = self.logs.entry((*range, node)).or_default();
                    // The split is traced before the apply of its entry, which waits until then.
                    let term = match log.waits.get(index) {
                        Some(term) => *term,
                        None if log.applied == *index => log.term,
                        None => 0,
                    };
                    let has = |((_, server), log): (&(u64, u64), &Log)| {
                        (log.waits.get(index) == Some(&term)).then_some(*server)
                    };
                    let of_the_range = (*range, 0)..=(*range, u64::MAX);
                    let waits = self.logs.range(of_the_range).filter_map(has).collect();
                    self.splits.insert(
                        *right,
                        FirstCopy {
                            parent: *range,
                            index: *index,
                            term,
                            voters: Vec::new(),
                            split: record.at,
                            committed: None,
                            short: Vec::new(),
                            fed: Vec::new(),
                            cut: Vec::new(),
                            past: Vec::new(),
                            lost: None,
                            floor: 0,
                            span: (Bytes::new(), Bytes::new()),
                            copies: Set::default(),
                            waits,
                            applied: Set::default(),
                            stores: Set::default(),
                            few: false,
                            judged: false,
                        },
                    );
                    self.open.entry(*range).or_default().push(*right);
                }
                self.changed.insert(*right);
                if let Some(split) = self.splits.get_mut(right) {
                    split.applied.insert(node);
                    split.waits.remove(&node);
                }
            }
            TraceEvent::RangeCreated {
                range,
                cause,
                voters,
                floor_index,
                start,
                end,
                ..
            } => {
                let (Some(node), Some(split)) = (node, self.splits.get_mut(range)) else {
                    return;
                };
                if *cause == RangeCause::Split && split.voters.is_empty() {
                    split.voters.clone_from(voters);
                    split.floor = *floor_index;
                    split.span = (start.clone(), end.clone());
                }
                split.copies.insert(node);
                self.changed.insert(*range);
            }
            TraceEvent::RaftSnapshot {
                server,
                range,
                last_index,
                last_term,
                taken: false,
            } => {
                let log = self.logs.entry((*range, *server)).or_default();
                if log.waits.get(last_index) == Some(last_term) {
                    log.waits.cut_through(last_index);
                } else {
                    log.waits = Map::default();
                }
                (log.applied, log.term, log.cut) = (*last_index, *last_term, *last_index);
                let leader = self.leaders.get(range).copied();
                let cut = leader
                    .and_then(|leader| self.logs.get(&(*range, leader)))
                    .map(|log| log.cut);
                self.each(*range, |split| {
                    if split.index > *last_index || !split.voters.contains(server) {
                        return;
                    }
                    if split.waits.remove(server) {
                        let how = match (leader, cut) {
                            (Some(_), Some(cut)) if cut <= split.index => Fed::TheLogHadIt,
                            (Some(leader), Some(_)) if split.applied.contains(&leader) => {
                                Fed::TheLogWasCut
                            }
                            (Some(_), Some(_)) => Fed::ByOneTakenPastIt,
                            _ => Fed::Unknown,
                        };
                        split.fed.push((*server, how));
                    } else if !split.copies.contains(server) && !split.applied.contains(server) {
                        split.past.push((*server, false));
                    }
                });
            }
            TraceEvent::RaftCompacted {
                server,
                range,
                through,
            } => {
                self.logs.entry((*range, *server)).or_default().cut = *through;
                let leads = self.leaders.get(range) == Some(server);
                self.each(*range, |split| {
                    if *through > split.index && split.cut.iter().all(|(one, _)| one != server) {
                        split.cut.push((*server, leads));
                    }
                });
            }
            TraceEvent::RaftRecovered {
                server,
                range,
                applied,
                last_index,
                ..
            } => {
                let log = self.logs.entry((*range, *server)).or_default();
                log.applied = *applied;
                log.waits.cut_through(applied);
                log.waits.cut_from(&(*last_index + 1));
                let waits = log.waits.clone();
                self.each(*range, |split| {
                    if waits.get(&split.index) == Some(&split.term) {
                        split.waits.insert(*server);
                    } else {
                        split.waits.remove(server);
                    }
                });
            }
            TraceEvent::RangesRestated { ranges, .. } => {
                let Some(node) = node else { return };
                self.logs
                    .retain(|(range, server), _| *server != node || ranges.contains(range));
                for (right, split) in self
                    .splits
                    .iter_mut()
                    .filter(|(_, one)| one.committed.is_none())
                {
                    if ranges.contains(right) {
                        split.copies.insert(node);
                    } else {
                        split.copies.remove(&node);
                    }
                    if !ranges.contains(&split.parent) {
                        split.waits.remove(&node);
                    }
                    self.changed.insert(*right);
                }
            }
            TraceEvent::RaftRefused { server, .. } => {
                self.logs.retain(|(_, one), _| one != server);
                let written = &self.written;
                for (right, split) in self
                    .splits
                    .iter_mut()
                    .filter(|(_, one)| one.committed.is_none())
                {
                    let had = split.having();
                    split.copies.remove(server);
                    split.waits.remove(server);
                    if had > 0 && split.having() == 0 && split.lost.is_none() {
                        let keys = written
                            .iter()
                            .filter(|key| **key >= split.span.0 && **key < split.span.1);
                        split.lost = Some((record.at, keys.count()));
                    }
                    self.changed.insert(*right);
                }
            }
            TraceEvent::RangeRemoved { range, .. } => {
                let Some(node) = node else { return };
                self.logs.remove(&(*range, node));
                self.each(*range, |split| {
                    split.waits.remove(&node);
                });
                if let Some(split) = self.splits.get_mut(range) {
                    split.copies.remove(&node);
                    self.changed.insert(*range);
                }
            }
            TraceEvent::RaftLeader { server, range, .. } => {
                self.leaders.insert(*range, *server);
                self.each(*range, |split| {
                    for past in split.past.iter_mut().filter(|past| past.0 == *server) {
                        past.1 = true;
                    }
                });
            }
            _ => {}
        }
        self.after(record);
    }
}

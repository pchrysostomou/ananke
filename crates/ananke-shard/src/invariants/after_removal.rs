//! A node serves nothing from a replica that it no longer has: a clause beside check 9 (SHARD.md §8;
//! ananke#433).
//!
//! From the end of its replica of a range until it has one again, a node applies no entry of that range
//! and serves no read of it. Check 9 judges both by the descriptor that the *range* had, and that
//! outlives the replica.
//!
//! **A replica ends** with
//! - its `RangeRemoved`, whatever the cause;
//! - a start of its node that does not name it, unless that start recovers it as one whose store was
//!   given up. A crash can cut the record of a deletion that is durable (D-167). A replica whose store
//!   was given up comes back empty and has no descriptor until its leader has fed it (D-107), so its
//!   start recovers it and does not name it. Any other that a start recovers it names too;
//! - the refusal of its node's store, which ends every replica there.
//!
//! **One begins** with
//! - its `RangeCreated`, at the bootstrap, by a split or by an install, and an install by itself;
//! - its `RaftRecovered` at a start, and a start that names it. A crash can cut the record of its
//!   creation (D-187).
//!
//! A placeholder has no state, so none of its records is a beginning.
//!
//! **When.** A record stands where its event was durable and says when that was decided (D-047). So an
//! apply that was decided before the replica went can stand behind the removal. What counts is whether
//! it was decided after the record of the end and before the decision of the next beginning. At the
//! instant of the end itself the order of the trace says which came first, for an event that was traced
//! as it was decided. Any other at that instant is let go.
//!
//! What a record costs does not grow with the number of ranges. A start and a refusal are as long as
//! the node's own list.
// D-287

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, RecoveredAs, TraceEvent};
use ananke_raft::steps::{Map, Set};

mod plain;
pub use plain::served_plainly;

/// A time in which a node had no replica of a range.
#[derive(Clone, Copy, Debug)]
struct Gap {
    /// When the replica had gone, by the record of its end.
    from: Instant,
    /// What ended it.
    how: &'static str,
    /// When the next one was decided on. `None` while there is none.
    to: Option<Instant>,
}

impl Gap {
    /// Whether what `record` says was decided in it. The record stands behind the end.
    fn holds(&self, record: &TraceRecord) -> bool {
        let as_it_stands = record.decided == record.at;
        let after = record.decided > self.from || (record.decided == self.from && as_it_stands);
        after && self.to.is_none_or(|to| record.decided < to)
    }
}

/// The fold: this module's documentation says what it holds.
#[derive(Clone, Debug, Default)]
pub struct AfterRemoval {
    /// The ranges of which each node has a replica.
    held: Map<u64, Set<u64>>,
    /// Those that each node has recovered since it last crashed or its store was refused, of the ones
    /// whose store was given up.
    recovered: Map<u64, Set<u64>>,
    /// By node and range, each time without a replica since the first one went. An apply can be as old as
    /// an earlier one.
    gaps: Map<(u64, u64), Vec<Gap>>,
    judged: u64,
    gone: u64,
    violation: Option<String>,
}

impl AfterRemoval {
    /// Folds the next record, retaining the earliest violation.
    pub fn push(&mut self, record: &TraceRecord) {
        let node = record.node.map(|node| u64::from(node.get()));
        match &record.event {
            TraceEvent::RangeCreated { range, .. }
            | TraceEvent::RaftSnapshot {
                range,
                taken: false,
                ..
            } => {
                if let Some(node) = node {
                    self.begins(node, *range, record.decided);
                }
            }
            TraceEvent::RaftRecovered { range, state, .. } => {
                let Some(node) = node else { return };
                let recovered = self.recovered.entry(node).or_default();
                match state {
                    RecoveredAs::Neither => recovered.remove(range),
                    _ => recovered.insert(*range),
                };
                self.begins(node, *range, record.decided);
            }
            TraceEvent::NodeCrashed { node } => {
                self.recovered.remove(&u64::from(node.get()));
            }
            TraceEvent::RangesRestated { ranges, .. } => {
                let Some(node) = node else { return };
                let recovered = self.recovered.get(&node);
                let left_out = self.ranges_of(node, |range| {
                    let came = recovered.is_some_and(|recovered| recovered.contains(range));
                    !came && ranges.binary_search(range).is_err()
                });
                for range in left_out {
                    self.ends(node, range, record.at, "a start did not state it");
                }
                for range in ranges {
                    self.begins(node, *range, record.decided);
                }
            }
            TraceEvent::RangeRemoved { range, .. } => {
                if let Some(node) = node {
                    self.ends(node, *range, record.at, "it was removed");
                }
            }
            TraceEvent::RaftRefused { server, .. } => {
                self.recovered.remove(server);
                for range in self.ranges_of(*server, |_| true) {
                    self.ends(*server, range, record.at, "the node's store was refused");
                }
            }
            TraceEvent::RaftApply { server, range, .. } => {
                self.judge(record, (*server, *range), "applied an entry");
            }
            TraceEvent::RaftRead { server, range, .. } => {
                self.judge(record, (*server, *range), "served a read");
            }
            _ => {}
        }
    }

    /// The ranges of which `node` has a replica and that `which` takes.
    fn ranges_of(&self, node: u64, which: impl Fn(&u64) -> bool) -> Vec<u64> {
        let held = self
            .held
            .get(&node)
            .into_iter()
            .flat_map(|held| held.iter());
        held.filter(|range| which(range)).copied().collect()
    }

    fn begins(&mut self, node: u64, range: u64, decided: Instant) {
        self.held.entry(node).or_default().insert(range);
        let gaps = self.gaps.get_mut(&(node, range));
        if let Some(gap) = gaps.and_then(|gaps| gaps.last_mut()) {
            gap.to = Some(gap.to.map_or(decided, |to| to.min(decided)));
        }
    }

    fn ends(&mut self, node: u64, range: u64, from: Instant, how: &'static str) {
        self.held.entry(node).or_default().remove(&range);
        let gaps = self.gaps.entry((node, range)).or_default();
        if gaps.last().is_none_or(|gap| gap.to.is_some()) {
            self.gone += 1;
            gaps.push(Gap {
                from,
                how,
                to: None,
            });
        }
    }

    fn judge(&mut self, record: &TraceRecord, (node, range): (u64, u64), did: &str) {
        self.judged += 1;
        let gaps = self.gaps.get(&(node, range));
        let Some(gap) = gaps.and_then(|gaps| gaps.iter().find(|gap| gap.holds(record))) else {
            return;
        };
        self.violation.get_or_insert_with(|| {
            format!(
                "node {node} {did} of range {range} at {:?}, decided at {:?}, and has had no replica of \
                 it since {:?}: {}",
                record.at, record.decided, gap.from, gap.how
            )
        });
    }

    /// Folds `records` up to the first one that is wrong, and gives back its place, as [`served_plainly`] does.
    pub fn first_wrong(&mut self, records: &[TraceRecord]) -> Option<usize> {
        records.iter().position(|record| {
            self.push(record);
            self.violation.is_some()
        })
    }

    /// How many applies and reads it has judged, and how many replicas had gone.
    #[must_use]
    pub const fn judged(&self) -> (u64, u64) {
        (self.judged, self.gone)
    }

    /// # Errors
    ///
    /// The first apply or read of a node that had no replica of the range.
    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

//! Check 13's clause on a range that has merged: a server becomes a voter only behind the range's last
//! merge (SHARD.md §7, step 2; §8).
//!
//! The left range L of a merge takes its right neighbour in with the entry `Merge` of its own log. A server
//! that joins L later has no right neighbour that the entry could take in, or an old replica of it that no
//! merge may touch. So it stands still at that entry, and as a voter it would be one that votes for nobody
//! and acknowledges nothing. The leader therefore puts a new voter into a configuration only once the
//! server has applied the last merge that the leader has applied, by the entry or by a snapshot from
//! there or later.
//!
//! The leader appends the entry of a joint configuration before anybody else has it, so the first record of
//! one is the leader's. That is where the fold asks.
// D-276

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::steps::{Map, Set};

/// The fold. It says nothing of a range that never merged.
// D-276
#[derive(Clone, Debug, Default)]
pub struct Joins {
    /// How far each node's replica of each range has come since it was made. It never falls, for a server
    /// can lose its store after it has answered the leader, and the leader is not wrong before it hears of
    /// that. A replica that was removed has come nowhere.
    reached: Map<(u64, u64), u64>,
    /// The merges that each range took a neighbour in by.
    merges: Map<u64, Set<u64>>,
    /// The joint configurations that were asked about, by range, index and new voters.
    asked: Set<(u64, u64, Vec<u64>)>,
    judged: usize,
    first: Option<String>,
}

impl Joins {
    /// Folds one record.
    pub(in crate::invariants) fn push(&mut self, record: &TraceRecord) {
        let node = record.node.map(|node| u64::from(node.get()));
        match &record.event {
            TraceEvent::RangeMerged { range, index, .. } => {
                self.merges.entry(*range).or_default().insert(*index);
                self.comes_to(node, *range, *index);
            }
            TraceEvent::RangeDescriptor { range, applied, .. } => {
                self.comes_to(node, *range, *applied);
            }
            TraceEvent::RangeCreated {
                range, floor_index, ..
            } => self.comes_to(node, *range, *floor_index),
            TraceEvent::RaftSnapshot {
                server,
                range,
                last_index,
                taken: false,
                ..
            } => self.comes_to(Some(*server), *range, *last_index),
            TraceEvent::RaftRecovered {
                server,
                range,
                applied: index,
                ..
            }
            | TraceEvent::RaftApply {
                server,
                range,
                index,
                ..
            } => self.comes_to(Some(*server), *range, *index),
            TraceEvent::RangeRemoved { range, .. } => {
                if let Some(node) = node {
                    self.reached.remove(&(node, *range));
                }
            }
            TraceEvent::RaftConfig {
                server,
                range,
                index,
                old,
                new,
                joint: true,
                ..
            } if self.asked.insert((*range, *index, new.clone())) => {
                self.joins((*server, *range, *index), old, new);
            }
            _ => {}
        }
    }

    fn comes_to(&mut self, node: Option<u64>, range: u64, index: u64) {
        if let Some(node) = node {
            let reached = self.reached.entry((node, range)).or_default();
            *reached = (*reached).max(index);
        }
    }

    fn joins(&mut self, (leader, range, index): (u64, u64, u64), old: &[u64], new: &[u64]) {
        let of = |node| (self.reached.get(&(node, range)).copied()).unwrap_or_default();
        let applied = of(leader);
        let merges = self.merges.get(&range).into_iter().flatten();
        let Some(last) = merges.copied().filter(|merge| *merge <= applied).max() else {
            return;
        };
        for server in new.iter().filter(|server| !old.contains(server)) {
            self.judged += 1;
            if of(*server) < last {
                self.first.get_or_insert_with(|| {
                    format!(
                        "server {leader} took server {server} into range {range} by the configuration at {index}. \
                         That server had applied {}, below the range's last merge at {last}",
                        of(*server)
                    )
                });
            }
        }
    }

    /// The new voters that it could ask about: those of a range that had merged.
    #[must_use]
    pub const fn judged(&self) -> usize {
        self.judged
    }

    /// The first new voter that had not come to the last merge.
    ///
    /// # Errors
    ///
    /// The server, the range and how far each had come.
    pub fn verdict(&self) -> Result<(), String> {
        self.first.clone().map_or(Ok(()), Err)
    }
}

#[cfg(test)]
mod tests {
    use ananke_env::{Instant, NodeId, RangeRemovedCause, RecoveredAs};

    use super::*;

    const L: u64 = 2;
    const MERGE: u64 = 7;

    fn record(node: u32, event: TraceEvent) -> TraceRecord {
        TraceRecord {
            at: Instant::from_nanos(0),
            decided: Instant::from_nanos(0),
            node: Some(NodeId::new(node)),
            event,
        }
    }

    fn merged(node: u32) -> TraceRecord {
        let event = TraceEvent::RangeMerged {
            range: L,
            right: 3,
            begun: 3,
            index: MERGE,
            right_index: 5,
            right_generation: 1,
            right_applied: 5,
        };
        record(node, event)
    }

    fn installed(node: u32, last_index: u64) -> TraceRecord {
        let event = TraceEvent::RaftSnapshot {
            server: u64::from(node),
            range: L,
            last_index,
            last_term: 1,
            taken: false,
        };
        record(node, event)
    }

    fn started(node: u32, applied: u64) -> TraceRecord {
        let event = TraceEvent::RaftRecovered {
            server: u64::from(node),
            range: L,
            term: 1,
            applied,
            last_index: applied,
            incarnation: 1,
            state: RecoveredAs::Neither,
        };
        record(node, event)
    }

    fn joint(node: u32) -> TraceRecord {
        let event = TraceEvent::RaftConfig {
            server: u64::from(node),
            range: L,
            index: 12,
            old: vec![1, 2, 3],
            new: vec![1, 2, 4],
            joint: true,
            learners: Vec::new(),
        };
        record(node, event)
    }

    fn left(node: u32) -> TraceRecord {
        let event = TraceEvent::RangeRemoved {
            range: L,
            generation: 1,
            incarnation: 1,
            cause: RangeRemovedCause::Collected,
            kept: None,
        };
        record(node, event)
    }

    /// What the fold says of the records, and how many new voters it asked about.
    fn says(records: &[TraceRecord]) -> (Result<(), String>, usize) {
        let mut fold = Joins::default();
        for record in records {
            fold.push(record);
        }
        (fold.verdict(), fold.judged())
    }

    /// Server 4 joins a range that merged at 7.
    // D-276
    #[test]
    fn a_new_voter_of_a_range_that_merged_has_to_have_come_to_the_merge() {
        // The entry took it there, or a snapshot from there or later. Where a crash cut the record of
        // that, its start says how far it is.
        for past in [
            merged(4),
            installed(4, MERGE),
            installed(4, MERGE + 2),
            started(4, MERGE),
        ] {
            assert_eq!(says(&[merged(1), past, joint(1), joint(2)]), (Ok(()), 1));
        }
        let below = "server 1 took server 4 into range 2 by the configuration at 12. That server had applied \
                     6, below the range's last merge at 7";
        for from_below in [installed(4, MERGE - 1), started(4, MERGE - 1)] {
            let records = [merged(1), from_below, joint(1)];
            assert_eq!(says(&records), (Err(below.to_owned()), 1));
        }
        // It was there once, and its replica left it since.
        let again = [merged(1), merged(4), left(4), joint(1)];
        let (verdict, _) = says(&again);
        assert!(verdict.is_err_and(|fault| fault.contains("had applied 0")));
        // Another leader's merge, which this one has not applied, asks nothing of it. Nor does a range that never merged.
        assert_eq!(says(&[merged(2), joint(1)]), (Ok(()), 0));
        assert_eq!(says(&[installed(1, 9), joint(1)]), (Ok(()), 0));
    }
}

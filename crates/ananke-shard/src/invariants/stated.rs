//! A clause of SHARD.md §8's check 8: a start states every replica its node has.

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;

/// Check 8's start's clause. A start closes with a `RangesRestated` that names every
/// initialised replica its node holds (D-107). It must name each one that the node's own
/// records have shown, unless a `RangeRemoved` of it or a `RaftRefused` of the node came
/// after.
///
/// A replica is shown by its `RangeCreated`, and by any `RangeDescriptor` of its range, one
/// from a start that a crash cut included. Each is traced once the write that it reports is
/// durable, so no crash can take back what they show. A replica that no record has shown yet
/// is owed nothing: a crash cut its creation from the trace, and a start that drops it says
/// nothing either. Where it is a split's right half, that clause of the check sees it.
///
/// `RangeRemoved` is traced after the removal's switch too, and a crash between the two would
/// read as a loss. No node removes a replica yet; D-216 says what the clause needs once one
/// does.
///
/// The clause is asked at a run's end ([`super::Checker::ended`]) and stops no run.
// D-216
#[derive(Clone, Debug, Default)]
pub(super) struct StartStates {
    /// The replicas each node has by its records, by node, with the generation each stated last.
    has: BTreeMap<u64, BTreeMap<u64, u64>>,
    /// The nodes that crashed and have closed no start since.
    crashed: BTreeSet<u64>,
    /// How many starts after a crash were judged.
    pub(super) starts: usize,
    /// How many replicas those starts had to name.
    pub(super) replicas: usize,
    violation: Option<String>,
}

impl StartStates {
    /// Folds one record.
    pub(super) fn push(&mut self, record: &TraceRecord) {
        let Some(node) = record.node.map(|node| u64::from(node.get())) else {
            return;
        };
        match &record.event {
            TraceEvent::RangeCreated {
                range, generation, ..
            }
            | TraceEvent::RangeDescriptor {
                range, generation, ..
            } => {
                self.has
                    .entry(node)
                    .or_default()
                    .insert(*range, *generation);
            }
            TraceEvent::RangeRemoved { range, .. } => {
                self.has.entry(node).or_default().remove(range);
            }
            TraceEvent::RaftRefused { .. } => {
                self.has.remove(&node);
            }
            TraceEvent::NodeCrashed { .. } => {
                self.crashed.insert(node);
            }
            TraceEvent::RangesRestated {
                ranges, departed, ..
            } => {
                let has = self.has.entry(node).or_default();
                // A removal whose `RangeRemoved` a crash cut from the trace: the start names the
                // range among those its node has left (D-211).
                for (range, at) in departed {
                    if !ranges.contains(range) && has.get(range).is_some_and(|stated| stated <= at)
                    {
                        has.remove(range);
                    }
                }
                if self.crashed.remove(&node) {
                    self.starts += 1;
                    self.replicas += has.len();
                }
                let missing: Vec<u64> = has
                    .keys()
                    .copied()
                    .filter(|range| !ranges.contains(range))
                    .collect();
                if !missing.is_empty() {
                    self.violation.get_or_insert_with(|| {
                        format!(
                            "one owner per key: node {node}'s start stated its replicas of \
                             ranges {ranges:?} and not of {missing:?}, which its records had \
                             shown and nothing had taken away"
                        )
                    });
                }
            }
            _ => {}
        }
    }

    /// The first violation, if one was folded.
    ///
    /// # Errors
    ///
    /// The violation, in words naming it.
    pub(super) fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

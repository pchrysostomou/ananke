//! SHARD.md §8's check 21, a removal is durable.

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;

use super::Descriptors;

/// A range, and the node whose replica of it is meant.
type Replica = (u64, u64);

/// Check 21. A removal stays in force across crashes, and the incarnation says of which
/// replica. Every creation of a replica draws a new one (Q26), an install into a replica that is
/// there keeps the one it has (D-042), and a start states the one on its disk.
///
/// A start that states an incarnation its node removed has the removed replica back: the
/// deletion did not last. A start that states another one has a new replica, whether or not
/// the trace has its creation. A crash can come after the switch that made it and before the
/// `RangeCreated` that reports it, and then the start is the first to speak of it (#359).
/// Nothing is asked of the switch.
///
/// A `RangeDescriptor` names no incarnation. One that a start restates of a range whose
/// replica the node removed is a violation while nothing has said that another one is there: no
/// creation and no recovery. Every start traces the recovery first.
// D-216: the incarnation decides.
#[derive(Clone, Debug, Default)]
pub(super) struct RemovalDurability {
    /// The incarnations each node removed of each range, and has not made again.
    removed: BTreeMap<Replica, BTreeSet<u64>>,
    /// The ranges a node removed its replica of, with nothing said of another one since.
    absent: BTreeSet<Replica>,
    /// How many removals were traced.
    pub(super) removals: usize,
    /// How many recoveries were judged: those of a range that the node had removed before.
    pub(super) returns: usize,
    violation: Option<String>,
}

impl RemovalDurability {
    /// Folds one record against check 7's map, which says whether a node is restating.
    pub(super) fn push(&mut self, record: &TraceRecord, descriptors: &Descriptors) {
        let node = record.node.map(|node| u64::from(node.get()));
        match &record.event {
            TraceEvent::RangeRemoved {
                range, incarnation, ..
            } => {
                let Some(node) = node else {
                    return;
                };
                let replica = (*range, node);
                self.removed
                    .entry(replica)
                    .or_default()
                    .insert(*incarnation);
                self.absent.insert(replica);
                self.removals += 1;
            }
            TraceEvent::RangeCreated {
                range, incarnation, ..
            } => {
                let Some(node) = node else {
                    return;
                };
                let replica = (*range, node);
                self.absent.remove(&replica);
                // A creation that repeats a removed incarnation breaks Q26, and the re-add
                // window names it. The replica it makes is no removed one come back.
                if let Some(removed) = self.removed.get_mut(&replica) {
                    removed.remove(incarnation);
                }
            }
            TraceEvent::RaftRecovered {
                server,
                range,
                incarnation,
                ..
            } => {
                let replica = (*range, *server);
                let Some(removed) = self.removed.get(&replica) else {
                    return;
                };
                self.returns += 1;
                if removed.contains(incarnation) {
                    self.violation.get_or_insert_with(|| {
                        format!(
                            "removal durability: node {server} recovered range {range} at \
                             incarnation {incarnation}, which it had removed"
                        )
                    });
                } else {
                    self.absent.remove(&replica);
                }
            }
            TraceEvent::RangeDescriptor { range, applied, .. } => {
                let Some(node) = node else {
                    return;
                };
                if self.absent.contains(&(*range, node))
                    && !descriptors.restated.contains(&node)
                    && descriptors
                        .applied
                        .get(&(node, *range))
                        .is_some_and(|known| applied <= known)
                {
                    self.violation.get_or_insert_with(|| {
                        format!(
                            "removal durability: node {node} restated range {range}, which it \
                             had removed, and nothing says that it has another replica of it"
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

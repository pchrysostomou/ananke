use ananke_raft::steps::{Map as BTreeMap, Set as BTreeSet};

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;

use super::Descriptors;

type Replica = (u64, u64);

#[derive(Clone, Debug, Default)]
pub(super) struct RemovalDurability {
    removed: BTreeMap<Replica, BTreeSet<u64>>,
    absent: BTreeSet<Replica>,
    pub(super) removals: usize,
    pub(super) returns: usize,
    violation: Option<String>,
}

impl RemovalDurability {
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

    pub(super) fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

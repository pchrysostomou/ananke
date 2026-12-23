//! SHARD.md §8's check 15, a move keeps the replication factor (Q32).

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;

use crate::server::BOOTSTRAP_NODES;

type Replica = (u64, u64); // (range, server)

/// The voters a configuration entry names: one set, or two while it is joint.
#[derive(Clone, Copy, Debug)]
struct Size {
    index: u64,
    old: usize,
    new: Option<usize>,
}

/// How many voters a list names, each once: a repeated voter adds no copy.
fn voter_count(ids: &[u64]) -> usize {
    ids.iter().collect::<BTreeSet<_>>().len()
}

impl Size {
    /// Whether every voter set of it holds the replication factor.
    fn full(self) -> bool {
        self.old >= BOOTSTRAP_NODES && self.new.is_none_or(|n| n >= BOOTSTRAP_NODES)
    }
}

/// Check 15, over the configurations in force on a range's leader. A follower can
/// hold one that no leader ever takes, so its own is only remembered, and is judged if
/// it is elected with it. Asked only through [`super::Checker::for_moves`].
// D-168
#[derive(Clone, Debug, Default)]
pub(super) struct ReplicationFactor {
    /// The latest configuration each replica holds.
    local: BTreeMap<Replica, Size>,
    /// The replicas in office.
    leaders: BTreeSet<Replica>,
    /// Whether the last configuration seen in force on a leader of each range was full.
    last_leader_full: BTreeMap<u64, bool>,
    /// The first violation.
    pub(super) error: Option<String>,
}

impl ReplicationFactor {
    /// Judges `size`, in force on the leader `server`, against the configuration before it:
    /// `previous_full` is that leader's own, and the range's last one is remembered here.
    fn observe(&mut self, (range, server): Replica, size: Size, previous_full: bool) {
        let was_full = self
            .last_leader_full
            .insert(range, size.full())
            .unwrap_or(false);
        if (previous_full || was_full) && !size.full() {
            self.error = Some(format!(
                "replication factor: leader {server} of range {range} holds {} voters, new {:?}, \
                 at index {} after a configuration of at least {BOOTSTRAP_NODES}",
                size.old, size.new, size.index
            ));
        }
    }

    /// Folds one record. The first violation is kept, and nothing is judged after it.
    pub(super) fn push(&mut self, record: &TraceRecord) {
        if self.error.is_some() {
            return;
        }
        let node = record.node.map(|node| u64::from(node.get()));
        match &record.event {
            TraceEvent::RangeCreated {
                range,
                floor_index,
                voters,
                ..
            } => {
                if let Some(server) = node {
                    self.local.entry((*range, server)).or_insert(Size {
                        index: *floor_index,
                        old: voter_count(voters),
                        new: None,
                    });
                }
            }
            TraceEvent::RaftConfig {
                range,
                server,
                index,
                old,
                joint,
                new,
                ..
            } => {
                let key = (*range, *server);
                let size = Size {
                    index: *index,
                    old: voter_count(old),
                    new: joint.then(|| voter_count(new)),
                };
                let prior = self.local.insert(key, size);
                if self.leaders.contains(&key) {
                    // A joint entry's old side is the configuration that was in force.
                    self.observe(
                        key,
                        size,
                        prior.is_some_and(Size::full) || (*joint && size.old >= BOOTSTRAP_NODES),
                    );
                }
            }
            TraceEvent::RaftLeader { range, server, .. } => {
                let key = (*range, *server);
                self.leaders.insert(key);
                if let Some(size) = self.local.get(&key).copied() {
                    self.observe(key, size, size.new.is_some() && size.old >= BOOTSTRAP_NODES);
                }
            }
            TraceEvent::RaftTerm {
                range,
                server,
                role,
                ..
            } if *role != "leader" => {
                self.leaders.remove(&(*range, *server));
            }
            TraceEvent::RaftRecovered { range, server, .. } => {
                self.leaders.remove(&(*range, *server));
            }
            TraceEvent::RangeRemoved { range, .. } => {
                if let Some(server) = node {
                    self.local.remove(&(*range, server));
                    self.leaders.remove(&(*range, server));
                }
            }
            TraceEvent::NodeCrashed { node } => self.forget_node(u64::from(node.get())),
            TraceEvent::RaftRefused { server, .. } => self.forget_node(*server),
            _ => {}
        }
    }

    /// A crash or a refused store ends what the node's replicas held; a start states
    /// their configurations again.
    fn forget_node(&mut self, node: u64) {
        self.local.retain(|&(_, server), _| server != node);
        self.leaders.retain(|&(_, server)| server != node);
    }
}

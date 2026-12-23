//! SHARD.md §8, check 15. Only configurations in force on a leader count.

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;

use crate::server::BOOTSTRAP_NODES;

type Replica = (u64, u64); // (range, server)

#[derive(Clone, Copy, Debug)]
struct Size {
    index: u64,
    old: usize,
    new: Option<usize>,
}

fn voter_count(ids: &[u64]) -> usize {
    ids.iter().collect::<BTreeSet<_>>().len()
}

impl Size {
    fn full(self) -> bool {
        self.old >= BOOTSTRAP_NODES && self.new.is_none_or(|n| n >= BOOTSTRAP_NODES)
    }
}

/// A follower can store a configuration without ever leading with it. Keep
/// its latest local size for election and compare only configurations that
/// enter force on leaders. A joint entry must retain the factor on both sides.
#[derive(Clone, Debug, Default)]
pub(super) struct ReplicationFactor {
    local: BTreeMap<Replica, Size>,
    leaders: BTreeSet<Replica>,
    last_leader_full: BTreeMap<u64, bool>,
    pub(super) error: Option<String>,
}

impl ReplicationFactor {
    fn observe(&mut self, (range, server): Replica, size: Size, previous_full: bool) {
        let was_full = self
            .last_leader_full
            .insert(range, size.full())
            .unwrap_or(false);
        if (previous_full || was_full) && !size.full() {
            self.error = Some(format!(
                "replication factor: leader {server} of range {range} holds {} voters, new {:?}, at index {} after a configuration of at least {BOOTSTRAP_NODES}",
                size.old, size.new, size.index
            ));
        }
    }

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

    fn forget_node(&mut self, node: u64) {
        self.local.retain(|&(_, server), _| server != node);
        self.leaders.retain(|&(_, server)| server != node);
    }
}

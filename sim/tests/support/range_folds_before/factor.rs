use ananke_raft::steps::{Map as BTreeMap, Set as BTreeSet};

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;

use ananke_shard::server::BOOTSTRAP_NODES;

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

#[derive(Clone, Debug, Default)]
pub(super) struct ReplicationFactor {
    local: BTreeMap<Replica, Size>,
    leaders: BTreeSet<Replica>,
    last_leader_full: BTreeMap<u64, bool>,
    pub(super) error: Option<String>,
}

impl ReplicationFactor {
    fn observe(&mut self, (range, server): Replica, size: Size) {
        let was_full = self
            .last_leader_full
            .insert(range, size.full())
            .unwrap_or(false);
        let old_side_full = size.new.is_some() && size.old >= BOOTSTRAP_NODES;
        if (was_full || old_side_full) && !size.full() {
            self.error = Some(format!(
                "replication factor: leader {server} of range {range} holds {} voters, new {:?}, \
                 at index {} after a configuration of at least {BOOTSTRAP_NODES}",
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
                self.local.insert(key, size);
                if self.leaders.contains(&key) {
                    self.observe(key, size);
                }
            }
            TraceEvent::RaftLeader { range, server, .. } => {
                let key = (*range, *server);
                self.leaders.insert(key);
                if let Some(size) = self.local.get(&key).copied() {
                    self.observe(key, size);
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

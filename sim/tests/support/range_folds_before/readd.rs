use ananke_raft::steps::{Map as BTreeMap, Set as BTreeSet};

use ananke_env::sim::TraceRecord;
use ananke_env::{RangeRemovedCause, TraceEvent};

type Replica = (u64, u64); // (range, node)

#[derive(Clone, Debug)]
struct Leader {
    term: u64,
    admitted: BTreeSet<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DelayedAnswer {
    pub range: u64,
    pub leader: u64,
    pub term: u64,
    pub follower: u64,
    pub incarnation: u64,
    pub reset: bool,
}

#[derive(Clone, Debug, Default)]
pub struct ReaddWindow {
    retired: BTreeMap<Replica, BTreeSet<u64>>,
    collections: u64,
    drawn_collections: u64,
    configurations: BTreeMap<Replica, BTreeSet<u64>>,
    leaders: BTreeMap<Replica, Leader>,
    first_delayed: Option<DelayedAnswer>,
    violation: Option<String>,
}

impl ReaddWindow {
    pub fn push(&mut self, record: &TraceRecord) {
        let node = record.node.map(|node| u64::from(node.get()));
        match &record.event {
            TraceEvent::RangeRemoved {
                range,
                incarnation,
                cause,
                ..
            } => {
                if let Some(server) = node {
                    let replica = (*range, server);
                    self.leaders.remove(&replica);
                    self.configurations.remove(&replica);
                    if *cause == RangeRemovedCause::Collected {
                        self.collect(replica, *incarnation);
                    }
                }
            }
            TraceEvent::RangeCreated {
                range,
                voters,
                incarnation,
                ..
            } => {
                if let Some(server) = node {
                    let replica = (*range, server);
                    self.configurations
                        .entry(replica)
                        .or_insert_with(|| voters.iter().copied().collect());
                    if self
                        .retired
                        .get(&replica)
                        .is_some_and(|old| old.contains(incarnation))
                    {
                        self.violation.get_or_insert_with(|| format!(
                            "re-add window: range {range} on node {server} was created with collected incarnation {incarnation}"
                        ));
                    }
                }
            }
            TraceEvent::RaftConfig {
                range,
                server,
                old,
                new,
                learners,
                ..
            } => {
                let peers = old.iter().chain(new).chain(learners).copied().collect();
                self.configurations.insert((*range, *server), peers);
            }
            TraceEvent::RaftLeader {
                range,
                server,
                term,
                ..
            } => {
                let replica = (*range, *server);
                let admitted = self
                    .configurations
                    .get(&replica)
                    .into_iter()
                    .flatten()
                    .filter(|&&peer| self.retired.contains_key(&(*range, peer)))
                    .copied()
                    .collect();
                self.leaders.insert(
                    replica,
                    Leader {
                        term: *term,
                        admitted,
                    },
                );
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
            TraceEvent::NodeCrashed { node } => {
                self.leaders
                    .retain(|&(_, server), _| server != u64::from(node.get()));
            }
            TraceEvent::RaftChangeAccepted {
                range,
                voters,
                term,
                ..
            } => {
                if let Some(server) = node
                    && let Some(leader) = self.leaders.get_mut(&(*range, server))
                    && leader.term == *term
                {
                    leader.admitted.extend(
                        voters
                            .iter()
                            .filter(|&&peer| self.retired.contains_key(&(*range, peer))),
                    );
                }
            }
            TraceEvent::RaftChangeGivenUp { range, term, .. } => {
                if let Some(server) = node
                    && let Some(leader) = self.leaders.get_mut(&(*range, server))
                    && leader.term == *term
                {
                    crate::before::spoke(8);
                    let named = self.configurations.get(&(*range, server));
                    leader
                        .admitted
                        .retain(|peer| named.is_some_and(|named| named.contains(peer)));
                }
            }
            TraceEvent::RaftMatchStarted {
                range,
                follower,
                incarnation,
                ..
            } => {
                if let Some(server) = node {
                    self.answer((*range, server), *follower, *incarnation, false);
                }
            }
            TraceEvent::RaftProgressReset {
                range,
                server,
                follower,
                incarnation,
            } => {
                self.answer((*range, *server), *follower, *incarnation, true);
            }
            _ => {}
        }
    }

    fn collect(&mut self, (range, node): Replica, incarnation: u64) {
        self.collections += 1;
        if incarnation > ananke_raft::store::FIRST_INCARNATION {
            self.drawn_collections += 1;
        }
        self.retired
            .entry((range, node))
            .or_default()
            .insert(incarnation);
        for (&(group, _), leader) in &mut self.leaders {
            if group == range {
                leader.admitted.remove(&node);
            }
        }
    }

    fn answer(&mut self, (range, server): Replica, follower: u64, incarnation: u64, reset: bool) {
        let Some(leader) = self.leaders.get(&(range, server)) else {
            return;
        };
        if leader.admitted.contains(&follower)
            && self
                .retired
                .get(&(range, follower))
                .is_some_and(|old| old.contains(&incarnation))
        {
            self.first_delayed.get_or_insert(DelayedAnswer {
                range,
                leader: server,
                term: leader.term,
                follower,
                incarnation,
                reset,
            });
            if !reset {
                self.violation.get_or_insert_with(|| format!(
                    "re-add window: range {range} leader {server} in term {} matched node {follower} on collected incarnation {incarnation}", leader.term
                ));
            }
        }
    }

    #[must_use]
    pub fn first_delayed(&self) -> Option<DelayedAnswer> {
        self.first_delayed
    }

    #[must_use]
    pub fn collections(&self) -> (u64, u64) {
        (self.collections, self.drawn_collections)
    }

    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

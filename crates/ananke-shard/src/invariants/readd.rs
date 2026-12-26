//! The re-add window of SHARD.md §8. An answer can arrive before the first
//! message to the new replica, so the window is opened at the leader.

use ananke_env::sim::TraceRecord;
use ananke_env::{RangeRemovedCause, TraceEvent};
use ananke_raft::steps::{Map, Set};

type Replica = (u64, u64); // (range, node)

#[derive(Clone, Debug)]
struct Leader {
    term: u64,
    admitted: Set<u64>,
}

/// A retired incarnation reached a leader which had opened fresh progress.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DelayedAnswer {
    /// The range.
    pub range: u64,
    /// The leader observing the answer.
    pub leader: u64,
    /// The term in which the leader readmitted the follower.
    pub term: u64,
    /// The re-added follower.
    pub follower: u64,
    /// Its collected store's incarnation.
    pub incarnation: u64,
    /// True for a progress reset. A match with this incarnation violates Q26.
    pub reset: bool,
}

/// The named re-add assertion, and the first delayed answer to pin in a sweep.
#[derive(Clone, Debug, Default)]
pub struct ReaddWindow {
    retired: Map<Replica, Set<u64>>,
    collections: u64,
    drawn_collections: u64,
    configurations: Map<Replica, Set<u64>>,
    leaders: Map<Replica, Leader>,
    first_delayed: Option<DelayedAnswer>,
    violation: Option<String>,
}

impl ReaddWindow {
    /// Fold the next record, retaining the earliest violation.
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
            // The leader follows the servers of its configuration alone from here on. That it
            // takes no answer of the silent one is check 13's (`RaftChangeGivenUp`).
            // D-245: a change whose new server is silent is given up.
            TraceEvent::RaftChangeGivenUp { range, term, .. } => {
                if let Some(server) = node
                    && let Some(leader) = self.leaders.get_mut(&(*range, server))
                    && leader.term == *term
                {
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
        // D-248: the range's own leaders, which stand side by side.
        for (_, leader) in self.leaders.range_mut((range, 0)..=(range, u64::MAX)) {
            leader.admitted.remove(&node);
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

    /// The first delayed match or reset in a readmitting leader's term.
    #[must_use]
    pub fn first_delayed(&self) -> Option<DelayedAnswer> {
        self.first_delayed
    }

    /// All collections and those whose predecessor had a drawn incarnation (D-149).
    #[must_use]
    pub fn collections(&self) -> (u64, u64) {
        (self.collections, self.drawn_collections)
    }

    /// Whether a re-created replica or a readmitting leader reused a collected incarnation.
    ///
    /// # Errors
    ///
    /// The first such creation or match.
    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

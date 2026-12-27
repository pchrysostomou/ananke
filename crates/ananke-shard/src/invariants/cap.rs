//! SHARD.md §7's cap on moves (Q31): a rebalancer has at most so many moves under way at once, read
//! off the trace.
//!
//! The fold counts for each *office*: a node that leads range 0 and moves replicas, for as long as
//! it traces that it does (`RebalancerOffice`). A move counts from its `Began` until its change is
//! out of the range's way. That is, whichever comes first:
//!
//! - the change's last configuration, on any server;
//! - the leader gives the change up (`RaftChangeGivenUp`, D-245);
//! - the leader that took the change is one no more, and its joint entry was in no log that anybody
//!   leads from. With a joint entry in the log the change goes on under the next leader;
//! - no leader has taken it, and the rebalancer says how the move ended.
//!
//! A change that was lost with its leader may be asked for again. The next leader that takes it
//! makes the move count again.
//!
//! **What it does not see.** A move that no office asked for, an operator's, is not counted. A
//! request that a leader takes after the rebalancer gave the move up, because it was long on its
//! way, counts for nobody. And a move is forgotten with its office, though its change goes on: what
//! the next rebalancer does with it is for another check.
//!
//! **What it names though nothing is wrong.** A leader says that no change is in flight and then
//! takes a request that was long on its way, and the rebalancer, whose patience ends in that round,
//! frees the place. Or a leader that was replaced gives that word. The change then counts on beside
//! the next move.
// PROPOSED(D-NNN)

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, RebalancePhase, TraceEvent};
use ananke_raft::steps::Map;

/// Where the change of a move is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Change {
    /// No leader has it: none has taken it yet, or the one that had is gone. In the second case the
    /// range is free, and only the first counts.
    Nowhere {
        /// A leader had taken it.
        lost: bool,
    },
    /// The leader `by` took it, in `term`.
    Taken {
        /// The leader.
        by: u64,
        /// Its term.
        term: u64,
        /// The joint entry is in a log.
        joint: bool,
    },
}

/// A move of an office.
#[derive(Clone, Copy, Debug)]
struct Move {
    /// The node whose rebalancer it is.
    of: u64,
    range: u64,
    from: u64,
    to: u64,
    change: Change,
    /// The rebalancer has said how it ended.
    ended: bool,
}

impl Move {
    fn counts(&self) -> bool {
        self.change != Change::Nowhere { lost: true }
    }

    /// Whether `voters` are those that this move leads to.
    fn leads_to(&self, voters: &[u64]) -> bool {
        voters.contains(&self.to) && !voters.contains(&self.from)
    }
}

/// The fold. See the module's text.
#[derive(Clone, Debug)]
pub struct Cap {
    at_once: usize,
    /// Each node in office, with its term.
    offices: Map<u64, u64>,
    moves: Vec<Move>,
    /// Whether the latest configuration that a server traced for a range is joint.
    joint: Map<(u64, u64), bool>,
    most: usize,
    broken: Option<String>,
}

impl Cap {
    /// A fold for rebalancers that may have `at_once` moves under way.
    #[must_use]
    pub fn new(at_once: usize) -> Self {
        Self {
            at_once,
            offices: Map::new(),
            moves: Vec::new(),
            joint: Map::new(),
            most: 0,
            broken: None,
        }
    }

    /// Takes the trace's next record.
    pub fn push(&mut self, record: &TraceRecord) {
        let node = record.node.map(|node| u64::from(node.get()));
        match &record.event {
            TraceEvent::RebalancerOffice { term, began } => {
                if let Some(node) = node {
                    self.forget(node);
                    if *began {
                        self.offices.insert(node, *term);
                    }
                }
            }
            TraceEvent::NodeCrashed { node } => {
                let node = u64::from(node.get());
                self.forget(node);
                self.leads_no_more(node, None);
            }
            TraceEvent::RebalanceMove {
                range,
                from,
                to,
                phase,
            } => {
                if let Some(node) = node.filter(|node| self.offices.contains_key(node)) {
                    self.said(node, (*range, *from, *to), *phase);
                    self.count(record.at, node);
                }
            }
            TraceEvent::RaftChangeAccepted {
                range,
                voters,
                term,
                ..
            } => {
                if let Some(leader) = node {
                    self.taken(*range, voters, leader, *term);
                    let offices: Vec<u64> = self.offices.keys().copied().collect();
                    for office in offices {
                        self.count(record.at, office);
                    }
                }
            }
            TraceEvent::RaftChangeGivenUp {
                range,
                voters,
                term,
                ..
            } => {
                for open in self.of(*range).filter(|open| open.leads_to(voters)) {
                    if let Change::Taken { by, term: t, .. } = open.change
                        && Some(by) == node
                        && t == *term
                    {
                        open.change = Change::Nowhere { lost: true };
                    }
                }
                self.drop_the_ended();
            }
            TraceEvent::RaftConfig {
                server,
                range,
                old,
                new,
                joint,
                ..
            } => {
                self.joint.insert((*range, *server), *joint);
                if *joint {
                    for open in self.of(*range).filter(|open| open.leads_to(new)) {
                        if let Change::Taken { joint, .. } = &mut open.change {
                            *joint = true;
                        }
                    }
                } else {
                    // The last configuration: nothing counts for the move any more.
                    self.moves
                        .retain(|open| open.range != *range || !open.leads_to(old));
                }
            }
            TraceEvent::RaftTerm {
                server,
                range,
                role,
                ..
            } if *role != "leader" => self.leads_no_more(*server, Some(*range)),
            TraceEvent::RaftRecovered { server, range, .. } => {
                self.leads_no_more(*server, Some(*range));
            }
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } if !self.joint.get(&(*range, *server)).copied().unwrap_or(false) => {
                // A leader without the joint entry: the entry was lost, or there was none.
                for open in self.of(*range) {
                    if matches!(open.change, Change::Taken { term: t, .. } if t < *term) {
                        open.change = Change::Nowhere { lost: true };
                    }
                }
                self.drop_the_ended();
            }
            _ => {}
        }
    }

    /// Takes all of `records`.
    pub fn extend<'a>(&mut self, records: impl IntoIterator<Item = &'a TraceRecord>) {
        for record in records {
            self.push(record);
        }
    }

    /// The most moves that one office has had under way at once.
    #[must_use]
    pub fn most(&self) -> usize {
        self.most
    }

    /// Whether no office had more than it may.
    ///
    /// # Errors
    ///
    /// The first record after which one had, with its moves.
    pub fn verdict(&self) -> Result<(), String> {
        self.broken.clone().map_or(Ok(()), Err)
    }

    fn of(&mut self, range: u64) -> impl Iterator<Item = &mut Move> {
        self.moves
            .iter_mut()
            .filter(move |open| open.range == range)
    }

    /// The rebalancer on `node` says that a move began or how it ended.
    fn said(&mut self, node: u64, (range, from, to): (u64, u64, u64), phase: RebalancePhase) {
        if phase == RebalancePhase::Began {
            self.moves.push(Move {
                of: node,
                range,
                from,
                to,
                change: Change::Nowhere { lost: false },
                ended: false,
            });
            return;
        }
        for open in self.of(range) {
            if (open.of, open.from, open.to) == (node, from, to) {
                open.ended = true;
            }
        }
        self.drop_the_ended();
    }

    /// `leader` has taken the change to `voters`. It says so once more for one that it has already,
    /// also where it has the joint entry from the leader before it.
    fn taken(&mut self, range: u64, voters: &[u64], leader: u64, term: u64) {
        for open in self.of(range).filter(|open| open.leads_to(voters)) {
            let joint = match open.change {
                Change::Taken { term: t, .. } if t >= term => continue,
                Change::Taken { joint, .. } => joint,
                Change::Nowhere { .. } => false,
            };
            open.change = Change::Taken {
                by: leader,
                term,
                joint,
            };
        }
    }

    /// `server` leads `range` no more, or none at all if that is `None`. The changes that it had
    /// taken and that are in no log are lost.
    fn leads_no_more(&mut self, server: u64, range: Option<u64>) {
        for open in &mut self.moves {
            if range.is_none_or(|range| range == open.range)
                && matches!(open.change, Change::Taken { by, joint: false, .. } if by == server)
            {
                open.change = Change::Nowhere { lost: true };
            }
        }
        self.drop_the_ended();
    }

    /// A move that the rebalancer has done with, and whose change no leader has, is over.
    fn drop_the_ended(&mut self) {
        self.moves
            .retain(|open| !open.ended || matches!(open.change, Change::Taken { .. }));
    }

    fn forget(&mut self, node: u64) {
        self.offices.remove(&node);
        self.moves.retain(|open| open.of != node);
    }

    fn count(&mut self, at: Instant, node: u64) {
        let of_it = self.moves.iter().filter(|open| open.of == node);
        let ranges: Vec<u64> = of_it.filter(|o| o.counts()).map(|o| o.range).collect();
        self.most = self.most.max(ranges.len());
        if ranges.len() > self.at_once && self.broken.is_none() {
            let term = self.offices.get(&node).copied().unwrap_or_default();
            self.broken = Some(format!(
                "at {at:?} the rebalancer on node {node} (term {term} of range 0) has {} moves \
                 under way at once, and {} are allowed: ranges {ranges:?}",
                ranges.len(),
                self.at_once,
            ));
        }
    }
}

#[cfg(test)]
mod tests;

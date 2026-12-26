//! Check 14 of SHARD.md §8: a replica goes only on evidence that its range has ended or left
//! its node out, and a range's leader gives a node no such evidence while anything it holds
//! names that node (D-033, D-166).
//!
//! **(a) Per answer.** A leader's answer to a node's collector, a `RangeCollectionAnswered`, is
//! a violation if, by the leader's own records of the range, its latest `RaftConfig` names the
//! asker on either side, or a change it accepted and that is still open does. A change is open
//! from its `RaftChangeAccepted` to the leader's next `RaftConfig` or `RaftTerm` of the range.
//! A `RaftConfig` puts in force the joint entry the change became, or the configuration that
//! ends it, and speaks for itself from there. A `RaftTerm` is a role taken or left, which
//! clears a change in flight and states no configuration. Nothing else ends a change: a leader
//! that comes to give one up must trace that it did. A replica's creation and its removal begin
//! its records afresh, and until its first `RaftConfig` the creation's voters are its
//! configuration: a split's right half traces no other.
//!
//! The correct leader passes. It admits a read only when all it has stepped is traced: a read
//! that finds the core's persist outstanding waits until that step's outputs are carried out
//! (`Node::replay_held`). It refuses one whose asker its configuration or its change names
//! (`collection::refusal`). What it appends after that with nothing asked of it, the joint
//! entry of the change in flight and the configuration that ends one, names nobody the refusal
//! had not read. A change asked of it first takes back every read it still holds. And a core's
//! outputs are carried out in order, so a read confirmed before an entry or a change has its
//! answer traced before either is.
//!
//! **(b) Per collection.** A `RangeRemoved` as collected, of a replica at generation `g`, needs
//! before it both of these, and the first is asked first:
//!
//! - **(i)** a descriptor that leaves the node out: one stated for the range at a later
//!   generation, whoever stated it, or the replica's own as its node last stated it, at `g`.
//!   Check 18 ties the voters of a descriptor to the committed configuration that set them. A
//!   removal by merge needs its `RangeMerged` in this one's place, and nothing more;
//! - **(ii)** a leader's answer to that node's collector which leaves the node out at `g` or
//!   later, traced after the node's latest `RangesRestated` and the replica's creation, to a
//!   read of the run that `RangesRestated` states ([`RemovalEvidence::answer`]).
//!
//! **(c) Per removal by a merge.** A `RangeRemoved` as merged, of a replica of R, comes right
//! behind the `RangeMerged` of its node that names R. And the merge took R as the freeze of its
//! attempt left it (SHARD.md §6): the removal is at the generation that R had at the freeze, the
//! node's replica had applied the freeze, and what the node had said last of R is frozen into that
//! range, for that attempt, at that index. A replica that an install made shows no state until its
//! next descriptor, and is not asked for one.
//!
//! **What it does not see.** It does not hold an answer's descriptor to check 7's value at that
//! generation: check 7 can have that value from a restatement alone (D-192), and then a correct
//! run would fail. A read's number names the run that asked and not the poll. And when a
//! replica last heard its leader is not traced, so a collector that deletes without asking
//! whether it has heard one since it asked passes here: the re-add window's assertion is the
//! one that can see what that does ([`super::ReaddWindow`]).
// D-166
// D-NNN: (c), past the record that has to stand before it.

use std::ops::Bound::{Excluded, Included};

use ananke_env::sim::TraceRecord;
use ananke_env::{RangeCause, RangeRemovedCause, RangeState, TraceEvent};
use ananke_raft::steps::{Map, Set};

use super::Descriptors;

/// A node and a range.
type Replica = (u64, u64);

/// The most reads one run is taken to have asked. None asks as many, and another run of its
/// node draws a nonce within so many of this one's by a chance of one in 2^32.
const READS_OF_A_RUN: u64 = 1 << 32;

/// Whom a replica's records name as its range's voters.
#[derive(Clone, Debug, Default)]
struct Names {
    /// The voters of its configuration in force, of both sides while it is joint.
    in_force: Set<u64>,
    /// The voters of every change it accepted, as a leader, that is still open.
    open: Set<u64>,
}

impl Names {
    /// A replica whose configuration in force names `voters`, with no change open.
    fn of<'a>(voters: impl IntoIterator<Item = &'a u64>) -> Self {
        Self {
            in_force: voters.into_iter().copied().collect(),
            open: Set::new(),
        }
    }
}

/// What a node's `RangeMerged` says of the replica that it takes.
// D-NNN
#[derive(Clone, Copy, Debug)]
struct Taken {
    right: u64,
    into: u64,
    /// The merge attempt's index in the log of `into`.
    begun: u64,
    /// The index of the freeze in the log of `right`, and the generation that it had there.
    frozen_at: u64,
    generation: u64,
    /// How far the node's replica of `right` had applied its log.
    applied: u64,
}

/// Check 14's fold: this module's documentation says what it holds.
#[derive(Clone, Debug, Default)]
pub(super) struct RemovalEvidence {
    names: Map<Replica, Names>,
    /// The generation of each replica's own descriptor, as its node last stated it, where that
    /// descriptor leaves the node out.
    own: Map<Replica, u64>,
    /// The run each node last stated.
    runs: Map<u64, u64>,
    /// The latest generation at which each node was answered that its range leaves it out, in
    /// its present run and about the replica it holds now.
    answered: Map<Replica, u64>,
    /// The merge that is each node's last record, where it is one.
    merged_right: Map<u64, Taken>,
    /// The state of each replica's range, as its node last stated it. None is here for a replica
    /// that an install has made and that has shown no descriptor since.
    // D-NNN
    states: Map<Replica, RangeState>,
    violation: Option<String>,
}

impl RemovalEvidence {
    /// Folds one record.
    pub(super) fn push(&mut self, record: &TraceRecord, descriptors: &Descriptors) {
        let node = record.node.map(|node| u64::from(node.get()));
        // In the merge path the two records are consecutive on this node.
        let preceding_merge = if self.merged_right.is_empty() {
            None
        } else {
            node.and_then(|id| self.merged_right.remove(&id))
        };
        match &record.event {
            TraceEvent::RangeMerged {
                range,
                right,
                begun,
                right_index,
                right_generation,
                right_applied,
                ..
            } => {
                if let Some(node) = node {
                    let taken = Taken {
                        right: *right,
                        into: *range,
                        begun: *begun,
                        frozen_at: *right_index,
                        generation: *right_generation,
                        applied: *right_applied,
                    };
                    self.merged_right.insert(node, taken);
                }
            }
            TraceEvent::RaftConfig {
                server,
                range,
                old,
                new,
                ..
            } => {
                self.names
                    .insert((*server, *range), Names::of(old.iter().chain(new)));
            }
            TraceEvent::RaftTerm { server, range, .. } => {
                if let Some(names) = self.names.get_mut(&(*server, *range)) {
                    names.open.clear();
                }
            }
            TraceEvent::RaftChangeAccepted { range, voters, .. } => {
                if let Some(node) = node {
                    let names = self.names.entry((node, *range)).or_default();
                    names.open.extend(voters);
                }
            }
            TraceEvent::RangeCreated {
                range,
                cause,
                generation,
                voters,
                ..
            } => {
                if let Some(node) = node {
                    let replica = (node, *range);
                    self.names.insert(replica, Names::of(voters));
                    // D-NNN
                    if *cause == RangeCause::Snapshot {
                        self.states.remove(&replica);
                    } else {
                        self.states.insert(replica, RangeState::Live);
                    }
                    self.state(replica, *generation, voters);
                    self.answered.remove(&replica);
                }
            }
            TraceEvent::RangeDescriptor {
                range,
                generation,
                voters,
                state,
                ..
            } => {
                if let Some(node) = node {
                    self.states.insert((node, *range), state.clone());
                    self.state((node, *range), *generation, voters);
                }
            }
            TraceEvent::RangesRestated { run, .. } => {
                if let Some(node) = node {
                    self.runs.insert(node, *run);
                    self.answered.retain(|&(asker, _), _| asker != node);
                }
            }
            TraceEvent::RangeCollectionAnswered {
                server,
                range,
                asker,
                seq,
                generation,
                voters,
                ..
            } => {
                let fault = self.answer((*server, *range), *asker, *seq, *generation, voters);
                self.violation = self.violation.take().or(fault);
            }
            TraceEvent::RangeRemoved {
                range,
                generation,
                cause,
                ..
            } => {
                let fault = match node {
                    None => Some(format!(
                        "removal proof: range {range} removed without a node"
                    )),
                    Some(node) => {
                        let replica = (node, *range);
                        self.names.remove(&replica);
                        let merged = preceding_merge.filter(|taken| taken.right == *range);
                        let state = self.states.remove(&replica);
                        self.removal(replica, *generation, *cause, merged, descriptors)
                            .or_else(|| {
                                let taken = merged.filter(|_| *cause == RangeRemovedCause::Merged);
                                Self::as_the_freeze_left(node, *generation, taken?, state)
                            })
                    }
                };
                self.violation = self.violation.take().or(fault);
            }
            _ => {}
        }
    }

    /// `replica`'s own descriptor, stated by its node.
    fn state(&mut self, replica: Replica, generation: u64, voters: &[u64]) {
        if voters.contains(&replica.0) {
            self.own.remove(&replica);
        } else {
            self.own.insert(replica, generation);
        }
    }

    /// Clause (a), of `leader`'s answer to `asker`'s read `seq`: the fault in it. An answer
    /// without one is kept for clause (b) where it leaves `asker` out and the read is of its
    /// present run, whose reads are numbered from the nonce the run stated, the first with the
    /// number after it.
    fn answer(
        &mut self,
        leader: Replica,
        asker: u64,
        seq: u64,
        generation: Option<u64>,
        voters: &[u64],
    ) -> Option<String> {
        let (server, range) = leader;
        if let Some(names) = self.names.get(&leader) {
            let holds = if names.in_force.contains(&asker) {
                Some("its configuration in force")
            } else if names.open.contains(&asker) {
                Some("its change in flight")
            } else {
                None
            };
            if let Some(holds) = holds {
                return Some(format!(
                    "removal proof: server {server} answered node {asker}'s collector for range \
                     {range} while {holds} names node {asker}"
                ));
            }
        }
        let present = self.runs.get(&asker).is_some_and(|run| {
            let past_the_nonce = seq.wrapping_sub(*run);
            (1..=READS_OF_A_RUN).contains(&past_the_nonce)
        });
        if let Some(generation) = generation
            && present
            && !voters.contains(&asker)
        {
            let latest = self.answered.entry((asker, range)).or_default();
            *latest = (*latest).max(generation);
        }
        None
    }

    /// Clause (b), of the removal of `replica` at `generation`: what it lacks of its evidence.
    /// `merged` is the merge of its range where that is its node's last record.
    fn removal(
        &self,
        replica: Replica,
        generation: u64,
        cause: RangeRemovedCause,
        merged: Option<Taken>,
        descriptors: &Descriptors,
    ) -> Option<String> {
        let (node, range) = replica;
        let evidence = match cause {
            RangeRemovedCause::Collected => {
                let later = (Excluded((range, generation)), Included((range, u64::MAX)));
                self.own.get(&replica) == Some(&generation)
                    || descriptors
                        .stated_voters
                        .range(later)
                        .any(|(_, voters)| !voters.contains(&node))
            }
            RangeRemovedCause::Merged => merged.is_some(),
            _ => false,
        };
        if !evidence {
            return Some(format!(
                "removal proof: node {node} removed range {range} at generation {generation} as {} without its preceding evidence",
                cause.as_str()
            ));
        }
        let answered = self.answered.get(&replica);
        if cause == RangeRemovedCause::Collected && answered.is_none_or(|at| *at < generation) {
            return Some(format!(
                "removal proof: node {node} removed range {range} at generation {generation} as \
                 collected without its leader's answer"
            ));
        }
        None
    }

    /// Clause (c), of the removal at `generation` by the merge `taken`, on `node`, of a replica
    /// whose range the node had stated in `state` last: how it is not what the freeze left.
    // D-NNN
    fn as_the_freeze_left(
        node: u64,
        generation: u64,
        taken: Taken,
        state: Option<RangeState>,
    ) -> Option<String> {
        let frozen = state.as_ref().is_none_or(|state| {
            matches!(state, RangeState::Subsumed { into, begun, index, .. }
                if (*into, *begun, *index) == (taken.into, taken.begun, taken.frozen_at))
        });
        let how = if generation != taken.generation {
            format!("at generation {generation}, and not {}", taken.generation)
        } else if taken.applied < taken.frozen_at {
            format!("applied up to {}", taken.applied)
        } else if !frozen {
            format!("last stated as {state:?}")
        } else {
            return None;
        };
        Some(format!(
            "removal proof: node {node} removed range {} as merged into range {}, by the attempt \
             begun at {} that froze it at {}, and its replica was {how}",
            taken.right, taken.into, taken.begun, taken.frozen_at
        ))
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

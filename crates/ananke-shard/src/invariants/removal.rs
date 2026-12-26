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
//! clears a change in flight and states no configuration. A leader that gives a change up
//! traces that it did (`RaftChangeGivenUp`, D-245), and that ends it too, if it is the change
//! that the leader has open: to give up another one is a violation. From there only the
//! configuration in force is asked. A joint entry that the leader still brings in for the
//! change is check 13's to name. Nothing else ends a change. A replica's creation and its removal begin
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
//! **A replica of a range that has ended.** Three more ways lead a node to delete its R because R
//! is no more. For each of them somebody has to have shown another range that holds R's first
//! key above the generation of the node's R ([`Ended`]). And the node must not still need its R
//! (`merge::second_proof`): where it had said last that R is frozen into L for the attempt that
//! began at `h`, its replica of L has come to `h`, and is not merging in that attempt any more.
//! Else that replica comes to the merge later and finds no R.
//!
//! - **(d)** a `RangeRemoved` as replaced: the switch behind it is an install that names R's Raft
//!   keys. A replica of L that the same install replaces needs nothing any more;
//! - **(e)** a `RangeRemoved` as ended: it names an answer to a read of the node's present run, and
//!   keeps a mark at *never* ([`NEVER`]). The answer was confirmed by a round, it is another
//!   range's, its descriptor leaves the node out, and it is the one that holds R's first key;
//! - **(f)** a start that does not state R and finds a mark of it at *never*. A crash came between
//!   the deletion and its record, and the start does not say which of the four switches it was.
//!   What the node states of L there is what it held at the deletion.
//!
//! **What it does not see.** It does not hold an answer's descriptor to check 7's value at that
//! generation: check 7 can have that value from a restatement alone (D-192), and then a correct
//! run would fail. A read's number names the run that asked and not the poll. And when a
//! replica last heard its leader is not traced, so a collector that deletes without asking
//! whether it has heard one since it asked passes here: the re-add window's assertion is the
//! one that can see what that does ([`super::ReaddWindow`]). No record has the state of a replica
//! that an install has just made. So where only an install has told of the node's R, or of a
//! merging L that still needs it, (d), (e) and (f) pass. And they do not ask whether the installed
//! range is the one that holds R's first key. R has ended all the same, and check 8 has the spans.
// D-166
// D-256: (c), past the record that has to stand before it, and (d) to (f).

use std::ops::Bound::{Excluded, Included};

use ananke_env::sim::TraceRecord;
use ananke_env::{RangeCause, RangeRemovedCause, RangeState, RemovalKept, TraceEvent};
use ananke_raft::steps::{Map, Set};

use super::Descriptors;
use super::ended::Ended;
use super::installed::raft_interval_of;

/// A node and a range.
type Replica = (u64, u64);

/// The most reads one run is taken to have asked. None asks as many, and another run of its
/// node draws a nonce within so many of this one's by a chance of one in 2^32.
const READS_OF_A_RUN: u64 = 1 << 32;

/// The generation of a mark that lets no state of its range in: the range has ended
/// ([`RemovalKept::excluded_at`]).
// D-256
pub(super) const NEVER: u64 = u64::MAX;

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
// D-256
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

/// What a node has shown last of a replica that it had data in.
// D-256
#[derive(Clone, Debug)]
struct Shown {
    generation: u64,
    /// How far it had applied its log.
    applied: u64,
    /// The state of its range. None since an install has made it, until its next descriptor.
    state: Option<RangeState>,
    /// The node lost it with its store, or did not state it at a start.
    gone: bool,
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
    /// What each node has shown last of each of its replicas.
    // D-256
    held: Map<Replica, Shown>,
    // D-256
    ended: Ended,
    /// The answers that a round confirmed and that leave the asker out: the asker and the number
    /// of its read, and the range and the generation that it was answered.
    // D-256
    told: Set<(u64, u64, u64, u64)>,
    /// The ranges whose Raft keys the last switch of each node's engine names, where it was an
    /// install.
    // D-256
    installed: Map<u64, Set<u64>>,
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
            // D-245: a change whose new server is silent is given up.
            TraceEvent::RaftChangeGivenUp { range, voters, .. } => {
                if let Some(node) = node {
                    let names = self.names.entry((node, *range)).or_default();
                    let open = std::mem::take(&mut names.open);
                    if !voters.iter().all(|voter| open.contains(voter)) {
                        self.violation.get_or_insert_with(|| {
                            format!(
                                "removal proof: node {node} gave up a change of range {range} to \
                                 {voters:?} that it had not open"
                            )
                        });
                    }
                }
            }
            TraceEvent::RangeCreated {
                range,
                cause,
                start,
                end,
                generation,
                voters,
                floor_index,
                ..
            } => {
                self.ended.shown(*range, start, end, *generation);
                if let Some(node) = node {
                    let replica = (node, *range);
                    self.names.insert(replica, Names::of(voters));
                    // D-256
                    let shown = Shown {
                        generation: *generation,
                        applied: *floor_index,
                        state: (*cause != RangeCause::Snapshot).then_some(RangeState::Live),
                        gone: false,
                    };
                    self.held.insert(replica, shown);
                    self.state(replica, *generation, voters);
                    self.answered.remove(&replica);
                }
            }
            TraceEvent::RangeDescriptor {
                range,
                applied,
                start,
                end,
                generation,
                voters,
                state,
                ..
            } => {
                self.ended.shown(*range, start, end, *generation);
                if let Some(node) = node {
                    let shown = Shown {
                        generation: *generation,
                        applied: *applied,
                        state: Some(state.clone()),
                        gone: false,
                    };
                    self.held.insert((node, *range), shown);
                    self.state((node, *range), *generation, voters);
                }
            }
            TraceEvent::RangesRestated {
                ranges,
                run,
                departed,
            } => {
                if let Some(node) = node {
                    self.runs.insert(node, *run);
                    self.answered.retain(|&(asker, _), _| asker != node);
                    let fault = self.closes(node, ranges, departed);
                    self.violation = self.violation.take().or(fault);
                }
            }
            // D-256
            TraceEvent::RaftRefused { .. } => {
                if let Some(node) = node {
                    let of_the_node = (node, 0)..=(node, u64::MAX);
                    for (_, shown) in self.held.range_mut(of_the_node) {
                        shown.gone = true;
                    }
                }
            }
            // D-256
            TraceEvent::SpanInstalled {
                spans,
                added,
                repair,
                ..
            } => {
                if let Some(node) = node {
                    let installs = !added.is_empty() || repair.is_some();
                    let named = spans.iter().filter(|_| installs);
                    let named = named.filter_map(raft_interval_of).collect();
                    self.installed.insert(node, named);
                }
            }
            TraceEvent::RangeCollectionAnswered {
                server,
                range,
                asker,
                seq,
                lease,
                generation,
                voters,
                ..
            } => {
                // D-256
                if let Some(at) = generation
                    && !lease
                    && !voters.contains(asker)
                {
                    self.told.insert((*asker, *seq, *range, *at));
                }
                let fault = self.answer((*server, *range), *asker, *seq, *generation, voters);
                self.violation = self.violation.take().or(fault);
            }
            TraceEvent::RangeRemoved {
                range,
                generation,
                cause,
                kept,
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
                        let held = self.held.remove(&replica);
                        match cause {
                            RangeRemovedCause::Replaced => {
                                self.as_replaced(replica, *generation, held.as_ref())
                            }
                            RangeRemovedCause::Ended => {
                                self.as_ended(replica, *generation, held.as_ref(), *kept)
                            }
                            _ => self
                                .removal(replica, *generation, *cause, merged, descriptors)
                                .or_else(|| {
                                    let taken =
                                        merged.filter(|_| *cause == RangeRemovedCause::Merged);
                                    let state = held.and_then(|held| held.state);
                                    Self::as_the_freeze_left(node, *generation, taken?, state)
                                }),
                        }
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
        if let Some(generation) = generation
            && self.is_of_the_present_run(asker, seq)
            && !voters.contains(&asker)
        {
            let latest = self.answered.entry((asker, range)).or_default();
            *latest = (*latest).max(generation);
        }
        None
    }

    /// Whether `asker`'s read `seq` is one of the run that it stated last.
    fn is_of_the_present_run(&self, asker: u64, seq: u64) -> bool {
        self.runs.get(&asker).is_some_and(|run| {
            let past_the_nonce = seq.wrapping_sub(*run);
            (1..=READS_OF_A_RUN).contains(&past_the_nonce)
        })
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
    // D-256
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

    /// What speaks against letting `node`'s replica `own` go, a range at a generation, because the
    /// range has ended. `held` is what the node had shown of it, and `spared` says of a range that
    /// the replica of it needs nothing any more.
    // D-256
    fn against(
        &self,
        node: u64,
        own: (u64, u64),
        held: Option<&Shown>,
        spared: impl Fn(u64) -> bool,
    ) -> Option<String> {
        if !self.ended.above(own) {
            return Some(
                "nobody has shown another range that holds its first key above that".to_owned(),
            );
        }
        let Some(RangeState::Subsumed { into, begun, .. }) = held?.state.as_ref() else {
            return None;
        };
        let left = (self.held.get(&(node, *into))).filter(|left| !left.gone && !spared(*into))?;
        let merging =
            matches!(left.state, Some(RangeState::Merging { begun: h, .. }) if h == *begun);
        (left.applied < *begun || merging).then(|| {
            format!(
                "the node's replica of range {into}, applied up to {}, still needs it for the \
                 merge begun at {begun}",
                left.applied
            )
        })
    }

    /// Clause (d), of the removal of `replica` at `generation` by an install of another range.
    // D-256
    fn as_replaced(
        &self,
        replica: Replica,
        generation: u64,
        held: Option<&Shown>,
    ) -> Option<String> {
        let (node, range) = replica;
        let installed = self.installed.get(&node);
        let named = |range: u64| installed.is_some_and(|named| named.contains(&range));
        let how = if named(range) {
            self.against(node, (range, generation), held, named)?
        } else {
            "the last switch of that node is no install that names its keys".to_owned()
        };
        Some(format!(
            "removal proof: node {node} removed range {range} at generation {generation} as \
             replaced, and {how}"
        ))
    }

    /// Clause (e), of the removal of `replica` at `generation` on the word of another range, of
    /// which the node says that it keeps `kept`.
    // D-256
    fn as_ended(
        &self,
        replica: Replica,
        generation: u64,
        held: Option<&Shown>,
        kept: Option<RemovalKept>,
    ) -> Option<String> {
        let (node, range) = replica;
        let own = (range, generation);
        let how = match kept.filter(|kept| kept.excluded_at == NEVER) {
            None => "keeps no mark of it at never".to_owned(),
            Some(kept) => {
                let seq = kept.seq;
                let of_the_read = (node, seq, 0, 0)..=(node, seq, u64::MAX, u64::MAX);
                let told = self.is_of_the_present_run(node, seq)
                    && (self.told.range(of_the_read))
                        .any(|&(_, _, other, at)| self.ended.shows_the_end((other, at), own));
                if told {
                    self.against(node, own, held, |_| false)?
                } else {
                    format!(
                        "no leader answered its read {seq} that another range, without the node, \
                         holds its first key above that"
                    )
                }
            }
        };
        Some(format!(
            "removal proof: node {node} removed range {range} at generation {generation} as \
             ended, and {how}"
        ))
    }

    /// Clause (f): `node` closes a start with replicas of `ranges` and the marks `departed`.
    /// What it does not state is gone.
    // D-256
    fn closes(&mut self, node: u64, ranges: &[u64], departed: &[(u64, u64)]) -> Option<String> {
        let stated: Set<u64> = ranges.iter().copied().collect();
        let mut unstated = Vec::new();
        for (&(_, range), shown) in self.held.range_mut((node, 0)..=(node, u64::MAX)) {
            if !shown.gone && !stated.contains(&range) {
                shown.gone = true;
                unstated.push((range, shown.generation));
            }
        }
        if unstated.is_empty() {
            return None;
        }
        let at_never = departed.iter().filter(|(_, at)| *at == NEVER);
        let at_never: Set<u64> = at_never.map(|(range, _)| *range).collect();
        unstated.retain(|(range, _)| at_never.contains(range));
        unstated.into_iter().find_map(|own| {
            let (range, generation) = own;
            let held = self.held.get(&(node, range));
            let how = self.against(node, own, held, |_| false)?;
            Some(format!(
                "removal proof: node {node} starts without its replica of range {range}, last at \
                 generation {generation}, with a mark of it at never, and {how}"
            ))
        })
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

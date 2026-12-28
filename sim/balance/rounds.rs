//! What a rebalancer was told in a round that meta did not say yet, and which moves it began in it.
//!
//! In each round a rebalancer reads the voters of the ranges from its own node's replica of meta and
//! asks every node what it holds. A range's leader says at which generation it is, and whether a change
//! is under way. For a moment after each change of voters that is more than meta has. A rebalancer that
//! went by meta alone would then count a replica where it is no more. This says in which rounds it was
//! so, and a run can ask that it came to one.
// D-269

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, RebalancePhase, TraceEvent};
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::Reply;
use ananke_shard::client::{RangedRequest, RangedResponse};
use ananke_shard::summary::NodeSummary;

use super::EVERY;

/// In what a leader was further than the record that the rebalancer had read in meta.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ahead {
    /// No change was under way, and its descriptor was at a later generation.
    Generation,
    /// A change was under way whose last configuration it had committed and not applied.
    Unapplied,
}

/// One round of a rebalancer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Round {
    /// When it asked.
    pub at: Instant,
    /// The rebalancer's node.
    pub by: u64,
    /// The ranges whose leaders were further than meta.
    pub ahead: BTreeMap<u64, Ahead>,
    /// The ranges whose leaders said that no change of voters is under way, by when the rebalancer had
    /// the answer.
    pub quiet: BTreeMap<u64, Instant>,
    /// The ranges of the moves that it began in the round.
    pub began: BTreeSet<u64>,
}

/// What the trace has said of the ranges so far, by node and range.
#[derive(Default)]
struct Known {
    /// The generation of the record that the node's replica of meta has.
    meta: BTreeMap<(u64, u64), u64>,
    /// The index of the latest configuration, unless it is joint.
    last: BTreeMap<(u64, u64), Option<u64>>,
    /// How far the log is committed and applied.
    committed: BTreeMap<(u64, u64), u64>,
    applied: BTreeMap<(u64, u64), u64>,
}

impl Known {
    fn take(&mut self, node: u64, event: &TraceEvent) {
        match event {
            TraceEvent::MetaApplied { descriptors, .. } => {
                let held = descriptors.iter();
                self.meta
                    .extend(held.map(|held| ((node, held.range), held.generation)));
            }
            TraceEvent::RaftConfig {
                range,
                index,
                joint,
                ..
            } => {
                self.last.insert((node, *range), (!joint).then_some(*index));
            }
            TraceEvent::RaftCommit { range, index, .. } => {
                self.committed.insert((node, *range), *index);
            }
            TraceEvent::RaftApply { range, index, .. } => {
                self.applied.insert((node, *range), *index);
            }
            _ => {}
        }
    }

    /// Whether `node` has committed the last configuration of its change of `range` and not applied it.
    fn unapplied(&self, node: u64, range: u64) -> bool {
        let of = (node, range);
        let last = self.last.get(&of).copied().flatten();
        last.is_some_and(|at| {
            self.committed.get(&of) >= Some(&at) && self.applied.get(&of) < Some(&at)
        })
    }
}

impl Round {
    /// All of a trace, in order.
    pub(super) fn of(records: &[TraceRecord]) -> Vec<Self> {
        let mut rounds: Vec<Self> = Vec::new();
        let mut known = Known::default();
        // By the address that a rebalancer asks from: its last round, and what it had read of meta.
        let mut open = BTreeMap::new();
        // By the answer that is on its way: its round, and the ranges that are quiet by it.
        let mut answers: BTreeMap<_, (usize, Vec<u64>)> = BTreeMap::new();
        for record in records {
            let Some(node) = record.node.map(|node| u64::from(node.get())) else {
                continue;
            };
            known.take(node, &record.event);
            match &record.event {
                TraceEvent::RebalanceMove {
                    range,
                    phase: RebalancePhase::Began,
                    ..
                } => {
                    let mut last = rounds.iter_mut().rev();
                    if let Some(round) = last.find(|round| round.by == node) {
                        round.began.insert(*range);
                    }
                }
                TraceEvent::MessageDelivered { id, dup: false, .. } => {
                    if let Some((of, quiet)) = answers.remove(id) {
                        let told: &mut Self = &mut rounds[of];
                        told.quiet
                            .extend(quiet.into_iter().map(|range| (range, record.at)));
                    }
                }
                TraceEvent::MessageSent {
                    id,
                    from,
                    to,
                    payload,
                } => {
                    let asked = RangedRequest::decode(payload.bytes().clone());
                    if asked.is_ok_and(|asked| asked.request.command == Command::NodeSummary) {
                        let last = open.get(from).map(|(at, _): &(usize, _)| rounds[*at].at);
                        if last.is_none_or(|last| record.at >= last + EVERY / 2) {
                            open.insert(*from, (rounds.len(), known.meta.clone()));
                            rounds.push(Self {
                                at: record.at,
                                by: node,
                                ahead: BTreeMap::new(),
                                quiet: BTreeMap::new(),
                                began: BTreeSet::new(),
                            });
                        }
                        continue;
                    }
                    let Some((at, meta)) = open.get(to) else {
                        continue;
                    };
                    let round = &mut rounds[*at];
                    let Some(told) = summary(payload.bytes().clone()) else {
                        continue;
                    };
                    let quiet = told.replicas.iter();
                    let quiet = quiet.filter(|said| said.leads && !said.changing);
                    let quiet = quiet.map(|said| said.range.get()).collect();
                    answers.insert(*id, (*at, quiet));
                    for said in told.replicas.iter().filter(|said| said.leads) {
                        let range = said.range.get();
                        // Meta has no record of the two system ranges.
                        let Some(read) = meta.get(&(round.by, range)) else {
                            continue;
                        };
                        if !said.changing && said.generation > *read {
                            round.ahead.insert(range, Ahead::Generation);
                        } else if said.changing && known.unapplied(node, range) {
                            round.ahead.insert(range, Ahead::Unapplied);
                        }
                    }
                }
                _ => {}
            }
        }
        rounds
    }
}

/// The summary that an answer carries, if it is one.
fn summary(payload: bytes::Bytes) -> Option<NodeSummary> {
    match RangedResponse::decode(payload).ok()?.response.reply {
        Reply::Outcome(Outcome::Value(Some(bytes))) => NodeSummary::decode(bytes).ok(),
        _ => None,
    }
}

use ananke_raft::steps::{Map as BTreeMap, Set as BTreeSet};
use std::ops::Bound::{Excluded, Included};

use ananke_env::sim::TraceRecord;
use ananke_env::{RangeRemovedCause, TraceEvent};

use super::Descriptors;

type Replica = (u64, u64);

const READS_OF_A_RUN: u64 = 1 << 32;

#[derive(Clone, Debug, Default)]
struct Names {
    in_force: BTreeSet<u64>,
    open: BTreeSet<u64>,
}

impl Names {
    fn of<'a>(voters: impl IntoIterator<Item = &'a u64>) -> Self {
        Self {
            in_force: voters.into_iter().copied().collect(),
            open: BTreeSet::new(),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(super) struct RemovalEvidence {
    names: BTreeMap<Replica, Names>,
    own: BTreeMap<Replica, u64>,
    runs: BTreeMap<u64, u64>,
    answered: BTreeMap<Replica, u64>,
    merged_right: BTreeMap<u64, u64>,
    violation: Option<String>,
}

impl RemovalEvidence {
    pub(super) fn push(&mut self, record: &TraceRecord, descriptors: &Descriptors) {
        let node = record.node.map(|node| u64::from(node.get()));
        let preceding_merge = if self.merged_right.is_empty() {
            None
        } else {
            node.and_then(|id| self.merged_right.remove(&id))
        };
        match &record.event {
            TraceEvent::RangeMerged { right, .. } => {
                if let Some(node) = node {
                    self.merged_right.insert(node, *right);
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
            TraceEvent::RaftChangeGivenUp { range, voters, .. } => {
                if let Some(node) = node {
                    let names = self.names.entry((node, *range)).or_default();
                    let open = std::mem::take(&mut names.open);
                    let wrong = !voters.iter().all(|voter| open.contains(voter));
                    crate::before::spoke(6 + usize::from(wrong));
                    if wrong {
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
                generation,
                voters,
                ..
            } => {
                if let Some(node) = node {
                    let replica = (node, *range);
                    self.names.insert(replica, Names::of(voters));
                    self.state(replica, *generation, voters);
                    self.answered.remove(&replica);
                }
            }
            TraceEvent::RangeDescriptor {
                range,
                generation,
                voters,
                ..
            } => {
                if let Some(node) = node {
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
                        let merged = preceding_merge == Some(*range);
                        self.removal(replica, *generation, *cause, merged, descriptors)
                    }
                };
                self.violation = self.violation.take().or(fault);
            }
            _ => {}
        }
    }

    fn state(&mut self, replica: Replica, generation: u64, voters: &[u64]) {
        if voters.contains(&replica.0) {
            self.own.remove(&replica);
        } else {
            self.own.insert(replica, generation);
        }
    }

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

    fn removal(
        &self,
        replica: Replica,
        generation: u64,
        cause: RangeRemovedCause,
        merged: bool,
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
            RangeRemovedCause::Merged => merged,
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

    pub(super) fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

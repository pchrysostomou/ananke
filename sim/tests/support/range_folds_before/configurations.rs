use ananke_raft::steps::Map as BTreeMap;
use std::collections::btree_map::Entry;

use ananke_env::{RangeCause, TraceEvent};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Candidate {
    pub(super) entry: Option<(u64, u64)>,
    pub(super) joint: bool,
    pub(super) voters: Vec<u64>,
    pub(super) incoming: Vec<u64>,
}

impl Candidate {
    pub(super) fn has_voter(&self, node: u64) -> bool {
        self.voters.contains(&node) || self.incoming.contains(&node)
    }
}

#[derive(Clone, Debug, Default)]
pub(super) struct Configurations {
    configs: BTreeMap<u64, BTreeMap<u64, Vec<Candidate>>>,
    appended: BTreeMap<(u64, u64), (u64, u64, u64)>,
    committed: BTreeMap<(u64, u64), (u64, u64)>,
}

impl Configurations {
    pub(super) fn at(&self, range: u64, index: u64) -> Option<&Candidate> {
        (self.configs.get(&range)?.range(..=index).rev()).find_map(|(at, candidates)| {
            let committed = self.committed.get(&(range, *at));
            candidates.iter().find(|candidate| {
                candidate.entry.is_none() || candidate.entry.as_ref() == committed
            })
        })
    }

    pub(super) fn applied_to(&self, range: u64, index: u64) -> bool {
        let Some(history) = self.configs.get(&range) else {
            return true;
        };
        for (at, candidates) in history.range(..=index).rev() {
            if candidates.iter().any(|candidate| candidate.entry.is_none()) {
                return true;
            }
            match self.committed.get(&(range, *at)) {
                None => return false,
                Some(entry) if candidates.iter().any(|c| c.entry.as_ref() == Some(entry)) => {
                    return true;
                }
                Some(_) => {}
            }
        }
        true
    }

    fn hold(&mut self, range: u64, index: u64, candidate: Candidate) {
        let held = self
            .configs
            .entry(range)
            .or_default()
            .entry(index)
            .or_default();
        if !held.contains(&candidate) {
            held.push(candidate);
        }
    }

    pub(super) fn push(&mut self, event: &TraceEvent) -> Option<Candidate> {
        match event {
            TraceEvent::RaftAppend {
                server,
                range,
                index,
                entry_term,
                hash,
            } => {
                self.appended
                    .insert((*range, *server), (*index, *entry_term, *hash));
            }
            TraceEvent::RaftTruncate { server, range, .. }
            | TraceEvent::RaftSnapshot {
                server,
                range,
                taken: false,
                ..
            } => {
                self.appended.remove(&(*range, *server));
            }
            TraceEvent::RaftConfig {
                server,
                range,
                index,
                old,
                new,
                joint,
                ..
            } => {
                if let Some((appended, term, hash)) = self.appended.remove(&(*range, *server))
                    && appended == *index
                {
                    self.hold(
                        *range,
                        *index,
                        Candidate {
                            entry: Some((term, hash)),
                            joint: *joint,
                            voters: old.clone(),
                            incoming: new.clone(),
                        },
                    );
                }
            }
            TraceEvent::RangeCreated {
                range,
                cause: RangeCause::Bootstrap | RangeCause::Split,
                voters,
                floor_index,
                ..
            } => self.hold(
                *range,
                *floor_index,
                Candidate {
                    entry: None,
                    joint: false,
                    voters: voters.clone(),
                    incoming: Vec::new(),
                },
            ),
            TraceEvent::RaftApply {
                range,
                index,
                entry_term,
                hash,
                ..
            } => {
                let candidates = self.configs.get(range)?.get(index)?;
                if let Entry::Vacant(slot) = self.committed.entry((*range, *index)) {
                    let entry = *slot.insert((*entry_term, *hash));
                    let applied = |candidate: &&Candidate| candidate.entry == Some(entry);
                    return candidates.iter().find(applied).cloned();
                }
            }
            _ => {}
        }
        None
    }
}

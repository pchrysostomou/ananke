//! Split applications for D-193. Check 18 retains its own verdict.

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::sim::TraceRecord;
use ananke_env::{ApplyEffect, TraceEvent};
use ananke_raft::apply::Command;

use super::CommittedConfigurations;
use crate::client::{RANGED_REQUEST_TAG, RangedRequest};

/// D-193's apply-time measurement. The request names the command, the proposal
/// names its log entry, and the apply names its effect. A refusal of a different
/// command or of a replacement entry at the same index is not a split refusal.
#[derive(Clone, Debug, Default)]
pub(super) struct SplitApplications {
    requests: BTreeSet<(u64, u64, u64)>, // (range, client, sequence)
    proposed: BTreeSet<(u64, u64, u64)>, // (range, index, term)
    pub(super) refused_under_joint: BTreeSet<(u64, u64, u64)>,
}

impl SplitApplications {
    pub(super) fn push(&mut self, event: &TraceEvent, history: &CommittedConfigurations) {
        match event {
            TraceEvent::MessageSent { payload, .. }
                if payload.first() == Some(&RANGED_REQUEST_TAG) =>
            {
                if let Ok(request) = RangedRequest::decode(payload.clone())
                    && matches!(request.request.command, Command::Split { .. })
                {
                    self.requests.insert((
                        request.range.get(),
                        request.request.client,
                        request.request.seq,
                    ));
                }
            }
            TraceEvent::RaftProposed {
                range,
                client,
                seq,
                index,
                term,
                ..
            } if self.requests.contains(&(*range, *client, *seq)) => {
                self.proposed.insert((*range, *index, *term));
            }
            TraceEvent::RaftApply {
                range,
                index,
                entry_term,
                effect: ApplyEffect::Refused,
                ..
            } if self.proposed.contains(&(*range, *index, *entry_term))
                && history
                    .config_at(*range, *index)
                    .is_some_and(|(joint, _)| joint) =>
            {
                self.refused_under_joint
                    .insert((*range, *index, *entry_term));
            }
            _ => {}
        }
    }

    /// Read the local log at each split apply's decision time. A later joint
    /// entry appended during the apply's I/O does not establish split-first.
    pub(super) fn below_joint(
        &self,
        records: &[TraceRecord],
        history: &CommittedConfigurations,
    ) -> usize {
        let mut applies: Vec<_> = records
            .iter()
            .enumerate()
            .filter_map(|(position, record)| {
                if let TraceEvent::RaftApply {
                    server,
                    range,
                    index,
                    entry_term,
                    ..
                } = record.event
                    && self.proposed.contains(&(range, index, entry_term))
                {
                    Some((record.decided, position, (server, range), index))
                } else {
                    None
                }
            })
            .collect();
        applies.sort_unstable();
        let mut trace = records.iter().enumerate().peekable();
        let mut logs = BTreeMap::<(u64, u64), BTreeSet<u64>>::new();
        let mut hits = 0;
        for (decision, position, replica, split) in applies {
            while let Some((_, record)) = trace.next_if(|(p, r)| (r.at, *p) <= (decision, position))
            {
                match &record.event {
                    TraceEvent::RaftAppend {
                        server,
                        range,
                        index,
                        entry_term,
                        hash,
                    } => {
                        let key = (*server, *range);
                        let joint = history
                            .configs
                            .get(range)
                            .and_then(|h| h.get(index))
                            .is_some_and(|candidates| {
                                candidates
                                    .iter()
                                    .any(|c| c.joint && c.entry == Some((*entry_term, *hash)))
                            });
                        if joint {
                            logs.entry(key).or_default().insert(*index);
                        } else if let Some(log) = logs.get_mut(&key) {
                            log.remove(index);
                        }
                    }
                    TraceEvent::RaftTruncate {
                        server,
                        range,
                        from_index,
                    } => {
                        if let Some(log) = logs.get_mut(&(*server, *range)) {
                            log.retain(|i| i < from_index);
                        }
                    }
                    TraceEvent::RaftSnapshot {
                        server,
                        range,
                        last_index,
                        ..
                    } => {
                        if let Some(log) = logs.get_mut(&(*server, *range)) {
                            log.retain(|i| i > last_index);
                        }
                    }
                    TraceEvent::RaftRecovered {
                        server,
                        range,
                        last_index,
                        ..
                    } => {
                        if let Some(log) = logs.get_mut(&(*server, *range)) {
                            log.retain(|i| i <= last_index);
                        }
                    }
                    TraceEvent::RangeRemoved { range, .. }
                    | TraceEvent::RangeCreated { range, .. } => {
                        if let Some(node) = record.node {
                            logs.remove(&(u64::from(node.get()), *range));
                        }
                    }
                    TraceEvent::NodeCrashed { node } => {
                        logs.retain(|(server, _), _| *server != u64::from(node.get()));
                    }
                    _ => {}
                }
            }
            if logs
                .get(&replica)
                .and_then(BTreeSet::last)
                .is_some_and(|&index| index > split)
            {
                hits += 1;
            }
        }
        hits
    }
}

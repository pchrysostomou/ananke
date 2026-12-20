//! Evidence that a moved learner installed below a split and applied the split itself.

use super::*;
use ananke_env::{ApplyEffect, RebalancePhase, StartOver};
use ananke_raft::store::PURPOSE_META;

/// Work done by a completed non-voter split apply (D-107, #169).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LearnerSplitCost {
    /// Global virtual time from taking the entry through completing its apply.
    pub apply: Duration,
    /// SSTs removed from the manifest by the right-span delete.
    pub removed_tables: usize,
    /// Replacement SSTs written for keys outside the deleted spans.
    pub rewritten_tables: usize,
    /// This node returned Unusable for another range after the apply started.
    /// The trace cannot distinguish an occupied engine from other causes.
    pub possible_other_restart: bool,
}

/// One apply of a parent's split on a learner admitted after the original split.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LearnerSplitReplay {
    /// Parent range.
    pub parent: u64,
    /// New right half.
    pub right: u64,
    /// Node receiving the parent.
    pub learner: u64,
    /// Learner's installed snapshot floor.
    pub floor: u64,
    /// Index of the split replayed above that floor.
    pub index: u64,
    /// A range delete covered exactly the original right span in this apply.
    pub deleted_right: bool,
    /// The learner created the right replica from this split.
    pub created_right: bool,
    /// Present when the learner completed the apply containing the observed delete.
    pub cost: Option<LearnerSplitCost>,
}

struct Original<'a> {
    position: usize,
    start: &'a Bytes,
    end: &'a Bytes,
    voters: &'a [u64],
}

struct RightSpanDelete<'a> {
    position: usize,
    first: &'a Bytes,
    last: &'a Bytes,
    removed: usize,
    rewritten: usize,
    spans: usize,
}

impl RightSpanDelete<'_> {
    fn cost(
        &self,
        records: &[TraceRecord],
        split: usize,
        range: u64,
        index: u64,
    ) -> Option<LearnerSplitCost> {
        let learner = records[split].node?;
        let parent = KeyPrefix::group(range);
        if self.spans != 3
            || self.first != &parent.key(PURPOSE_META, b"applied")
            || self.last != &parent.descriptor_key()
        {
            return None;
        }
        // The split event precedes the RaftApply emitted by the same apply task.
        // A crash before completion leaves the replay visible, with no duration.
        for r in &records[split + 1..] {
            if matches!(r.event, TraceEvent::NodeCrashed { node } if node == learner) {
                return None;
            }
            if r.node != Some(learner) {
                continue;
            }
            match r.event {
                TraceEvent::RangeRemoved { range: removed, .. } if removed == range => return None,
                TraceEvent::RaftApply {
                    range: applied,
                    index: entry,
                    effect,
                    ..
                } => {
                    if (applied, entry, effect) != (range, index, ApplyEffect::Took)
                        || records[self.position].at < r.decided
                    {
                        return None;
                    }
                    // A refusal can be traced after the storage operation releases its slot.
                    // Include all later Unusable replies as an upper bound on competing restarts.
                    let possible_other_restart = records
                        .iter()
                        .rev()
                        .take_while(|e| e.at >= r.decided)
                        .any(|e| {
                            e.node == Some(learner)
                                && matches!(e.event, TraceEvent::RaftSnapshotStartOver {
                                range: other, reason: StartOver::Unusable, ..
                            } if other != range)
                        });
                    return Some(LearnerSplitCost {
                        apply: r.at.duration_since(r.decided),
                        removed_tables: self.removed,
                        rewritten_tables: self.rewritten,
                        possible_other_restart,
                    });
                }
                _ => {}
            }
        }
        None
    }
}

impl Report {
    /// Read the original right span on a voter, the move, the incoming
    /// snapshot and the replayed split in that order. The range delete must
    /// follow the learner's preceding apply and snapshot. A snapshot of the
    /// new descriptor already above the split cannot count.
    #[must_use]
    pub fn learner_split_replays(&self) -> Vec<LearnerSplitReplay> {
        replays_of(self.records())
    }
}

fn replays_of(records: &[TraceRecord]) -> Vec<LearnerSplitReplay> {
    let mut originals = BTreeMap::new();
    let mut creations = BTreeSet::new();
    for (i, r) in records.iter().enumerate() {
        if let Some(node) = r.node.map(|id| u64::from(id.get()))
            && let TraceEvent::RangeCreated {
                range,
                cause: RangeCause::Split,
                parent: Some(parent),
                start,
                end,
                voters,
                floor_index,
                ..
            } = &r.event
        {
            let split = (*parent, *range, *floor_index);
            creations.insert((split, node));
            if voters.contains(&node) {
                originals.entry(split).or_insert(Original {
                    position: i,
                    start,
                    end,
                    voters,
                });
            }
        }
    }
    let mut moves = BTreeMap::new();
    let mut installed = BTreeMap::new();
    let mut applied = BTreeMap::new();
    let mut deletes = BTreeMap::new();
    let mut found = Vec::new();
    for (i, r) in records.iter().enumerate() {
        let Some(node) = r.node.map(|id| u64::from(id.get())) else {
            continue;
        };
        match &r.event {
            TraceEvent::RebalanceMove {
                range,
                to,
                phase: RebalancePhase::Began,
                ..
            } => {
                moves.insert((*range, *to), i);
            }
            TraceEvent::RangeCreated {
                range,
                cause: RangeCause::Snapshot,
                floor_index,
                voters,
                ..
            } if !voters.contains(&node) => {
                if let Some(&began) = moves.get(&(*range, node)) {
                    installed.insert((*range, node), (began, i, *floor_index));
                }
            }
            TraceEvent::RangeCreated { range, .. } | TraceEvent::RangeRemoved { range, .. } => {
                installed.remove(&(*range, node));
            }
            TraceEvent::RaftSnapshot {
                range,
                last_index,
                taken: false,
                ..
            } => {
                if let Some((_, position, floor)) = installed.get_mut(&(*range, node))
                    && *last_index > *floor
                {
                    *position = i;
                    *floor = *last_index;
                }
            }
            TraceEvent::RaftApply { range, .. } => {
                applied.insert((*range, node), i);
            }
            TraceEvent::SpanInstalled {
                spans,
                seq,
                added,
                removed,
                rewritten,
                repair: Some((repair_seq, _, first, last)),
                ..
            } if added.is_empty() && seq.checked_add(1) == Some(*repair_seq) => {
                let singleton = |key: &Bytes| {
                    spans
                        .iter()
                        .any(|(lo, hi)| lo == key && hi.strip_suffix(&[0]) == Some(key.as_ref()))
                };
                if singleton(first) && singleton(last) {
                    for (lo, hi) in spans.iter().filter(|(lo, _)| lo != first && lo != last) {
                        deletes.insert(
                            (node, lo, hi),
                            RightSpanDelete {
                                position: i,
                                first,
                                last,
                                removed: removed.len(),
                                rewritten: rewritten.len(),
                                spans: spans.len(),
                            },
                        );
                    }
                }
            }
            TraceEvent::RangeSplit {
                range,
                right,
                index,
                key,
            } => {
                let replica = (*range, node);
                let split = (*range, *right, *index);
                let Some(&(began, snapshot, floor)) = installed.get(&replica) else {
                    continue;
                };
                let Some(source) = originals.get(&split) else {
                    continue;
                };
                if floor >= *index
                    || source.position >= began
                    || source.start != key
                    || source.voters.contains(&node)
                {
                    continue;
                }
                let since = snapshot.max(applied.get(&replica).copied().unwrap_or(0));
                let prefix = KeyPrefix::group(*range);
                let descriptor = prefix.descriptor_key();
                let group = prefix.span();
                let delete = deletes
                    .get(&(node, source.start, source.end))
                    .filter(|delete| {
                        delete.position > since
                            && group.contains(delete.first)
                            && group.contains(delete.last)
                            && (delete.first == &descriptor || delete.last == &descriptor)
                    });
                found.push(LearnerSplitReplay {
                    parent: *range,
                    right: *right,
                    learner: node,
                    floor,
                    index: *index,
                    deleted_right: delete.is_some(),
                    created_right: creations.contains(&(split, node)),
                    cost: delete.and_then(|delete| delete.cost(records, i, *range, *index)),
                });
            }
            _ => {}
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_replayed_split_owes_the_right_span_delete_and_the_parents_repair_in_one_switch() {
        use ananke_shard::range_variant::RangeVariant;
        let (_, _, mut records) = move_after_split(0, RangeVariants::correct());
        let [replay] = &replays_of(&records)[..] else {
            panic!("one incoming learner replays the split");
        };
        assert!(
            replay.floor < replay.index && replay.deleted_right && !replay.created_right,
            "{replay:?}"
        );
        // Keep both singleton spans and the parent's descriptor in the switch, but
        // replace its applied-index key by another key in the same group's metadata.
        let parent = KeyPrefix::group(replay.parent);
        let switch = records.iter().rposition(|r| {
            r.node.is_some_and(|id| u64::from(id.get()) == replay.learner)
                && matches!(&r.event, TraceEvent::SpanInstalled { repair: Some((_, _, _, last)), .. }
                    if *last == parent.descriptor_key())
        }).unwrap();
        let original = records[switch].event.clone();
        if let TraceEvent::SpanInstalled {
            repair: Some((_, _, first, _)),
            spans,
            ..
        } = &mut records[switch].event
        {
            let singleton = spans.iter_mut().find(|(lo, _)| lo == first).unwrap();
            *first = parent.key(PURPOSE_META, b"hard");
            let mut end = first.to_vec();
            end.push(0);
            *singleton = (first.clone(), end.into());
        }
        assert_eq!(replays_of(&records)[0].cost, None);
        records[switch].event = original;
        for r in &mut records {
            if r.node
                .is_some_and(|id| u64::from(id.get()) == replay.learner)
                && let TraceEvent::SpanInstalled { repair, .. } = &mut r.event
            {
                *repair = None;
            }
        }
        assert_eq!(
            replays_of(&records),
            [LearnerSplitReplay {
                deleted_right: false,
                cost: None,
                ..*replay
            }]
        );
        let (_, _, broken) = move_after_split(
            0,
            RangeVariants::of(&[RangeVariant::SplitCreatesRightOnNonVoter]),
        );
        let [broken] = &replays_of(&broken)[..] else {
            panic!("the faulty learner also replays the split");
        };
        assert!(broken.created_right && !broken.deleted_right);
    }

    #[test]
    fn only_a_completed_split_apply_can_have_a_competing_snapshot_restart() {
        let (_, _, mut records) = move_after_split(0, RangeVariants::correct());
        let [replay] = &replays_of(&records)[..] else {
            panic!("one incoming learner replays the split");
        };
        let cost = replay.cost.expect("the learner completed its split apply");
        assert_eq!((cost.removed_tables, cost.rewritten_tables), (3, 3));
        assert!(!cost.possible_other_restart);
        let learner = NodeId::new(u32::try_from(replay.learner).unwrap());
        let apply = records
            .iter()
            .position(|r| {
                r.node == Some(learner)
                    && matches!(r.event, TraceEvent::RaftApply { range, index, .. }
                    if (range, index) == (replay.parent, replay.index))
            })
            .unwrap();
        assert_eq!(replays_of(&records[..apply])[0].cost, None);
        let mut reply = records[apply].clone();
        reply.at = records.last().unwrap().at;
        reply.decided = reply.at;
        for (server, range, reason, possible) in [
            (replay.learner, replay.parent, StartOver::Unusable, false),
            (replay.learner, replay.right, StartOver::Cap, false),
            (1, replay.right, StartOver::Unusable, false),
            (replay.learner, replay.right, StartOver::Unusable, true),
        ] {
            reply.node = Some(NodeId::new(u32::try_from(server).unwrap()));
            reply.event = TraceEvent::RaftSnapshotStartOver {
                server,
                range,
                from: 1,
                reason,
            };
            records.push(reply.clone());
            assert_eq!(
                replays_of(&records)[0].cost.unwrap().possible_other_restart,
                possible
            );
            records.pop();
        }
        // The last planted reply would qualify on this node and range, but a reply
        // already recorded before the split apply began cannot have raced it.
        reply.at = Instant::ZERO;
        reply.decided = reply.at;
        assert!(reply.at < records[apply].decided);
        records.insert(0, reply);
        assert!(!replays_of(&records)[0].cost.unwrap().possible_other_restart);
    }
}

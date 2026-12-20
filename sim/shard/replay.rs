//! Evidence that a moved learner installed below a split and applied the split itself.

use super::*;
use ananke_env::RebalancePhase;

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
}

struct Original<'a> {
    position: usize,
    start: &'a Bytes,
    end: &'a Bytes,
    voters: &'a [u64],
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
                        deletes.insert((node, lo, hi), (i, first, last));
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
                let deleted_right = deletes.get(&(node, source.start, source.end)).is_some_and(
                    |&(delete, first, last)| {
                        delete > since
                            && group.contains(first)
                            && group.contains(last)
                            && (first == &descriptor || last == &descriptor)
                    },
                );
                found.push(LearnerSplitReplay {
                    parent: *range,
                    right: *right,
                    learner: node,
                    floor,
                    index: *index,
                    deleted_right,
                    created_right: creations.contains(&(split, node)),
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
}

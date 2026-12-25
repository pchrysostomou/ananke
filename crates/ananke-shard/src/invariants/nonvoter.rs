//! Check 8's clause on a node that is no voter of a range where the range splits (SHARD.md §5,
//! §8).

use ananke_env::sim::TraceRecord;
use ananke_env::{RangeCause, TraceEvent};

use super::UNTRACED;
use super::configurations::Configurations;

/// A right half that a split of `parent` at `index` made on `node`.
#[derive(Clone, Copy, Debug)]
struct Made {
    node: u64,
    right: u64,
    parent: u64,
    index: u64,
}

impl Made {
    /// Whether the trace says which configuration the parent had at the split.
    fn parent_is_known(&self, history: &Configurations) -> bool {
        history.applied_to(self.parent, self.index) && history.at(self.parent, self.index).is_some()
    }

    /// What is wrong with it by the configurations traced so far. Where they give the parent
    /// none at the split, they say nothing.
    fn fault(&self, history: &Configurations) -> Option<String> {
        let Self {
            node,
            right,
            parent,
            index,
        } = *self;
        let held = history.at(parent, index)?;
        if held.has_voter(node) {
            return None;
        }
        let voters = if held.joint {
            format!("{:?} joint with {:?}", held.voters, held.incoming)
        } else {
            format!("{:?}", held.voters)
        };
        Some(format!(
            "one owner per key: node {node} made right half {right} at range {parent}'s split at \
             index {index}, where the voters of range {parent} were {voters} (SHARD.md §5, Q23: a \
             replica that is no voter there deletes the right half's keys and makes nothing)"
        ))
    }
}

/// **Only a voter of the parent makes the right half** (check 8, SHARD.md §5, §8): the node of
/// each `RangeCreated { cause: split }` of R is a voter of P's configuration in force at the
/// split's index. The configuration is the committed one that check 18 reads too
/// ([`Configurations`]), at that index and no later one. What the creation itself says of its
/// voters counts for nothing.
///
/// A creation waits where a later configuration at or below the split was appended and no apply
/// of it has been traced, as check 18's changes do, and where the trace has no configuration of
/// P yet. It is judged with the record that brings the last of them. Where a run ends before
/// that, it is a violation if it was one when it began to wait, or is one by what has been
/// traced since ([`NonVoters::ended`]).
// D-NNN
#[derive(Clone, Debug, Default)]
pub(super) struct NonVoters {
    /// The creations that wait, each with the violation that it was when it began to.
    waiting: Vec<(Made, Option<String>)>,
    /// How many have waited.
    pub(super) waited: usize,
    violation: Option<String>,
}

impl NonVoters {
    /// Folds one record against the configurations, which have folded it already.
    pub(super) fn push(&mut self, record: &TraceRecord, history: &Configurations) {
        if self.violation.is_some() {
            return;
        }
        let changed = match &record.event {
            TraceEvent::RangeCreated {
                range,
                cause: RangeCause::Split,
                parent: Some(parent),
                floor_index,
                ..
            } => {
                let node = record.node.map_or(0, |node| u64::from(node.get()));
                let made = Made {
                    node,
                    right: *range,
                    parent: *parent,
                    index: *floor_index,
                };
                if made.parent_is_known(history) {
                    self.violation = made.fault(history);
                } else {
                    self.waiting.push((made, made.fault(history)));
                    self.waited += 1;
                }
                *range
            }
            TraceEvent::RaftApply { range, .. } => *range,
            _ => return,
        };
        self.landed(changed, history);
    }

    /// Judges the creations at splits of `parent` that wait no longer.
    fn landed(&mut self, parent: u64, history: &Configurations) {
        let (landed, waiting): (Vec<_>, _) = std::mem::take(&mut self.waiting)
            .into_iter()
            .partition(|(made, _)| made.parent == parent && made.parent_is_known(history));
        self.waiting = waiting;
        for (made, _) in landed {
            self.violation = self.violation.take().or_else(|| made.fault(history));
        }
    }

    /// [`NonVoters::verdict`] on a whole run, and then what still waits. Never asked of a
    /// prefix (D-192).
    pub(super) fn ended(&self, history: &Configurations) -> Result<(), String> {
        self.verdict()?;
        (self.waiting.iter())
            .find_map(|(made, at_once)| at_once.clone().or_else(|| made.fault(history)))
            .map_or(Ok(()), |fault| Err(format!("{fault}; {UNTRACED}")))
    }

    /// The first violation.
    pub(super) fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

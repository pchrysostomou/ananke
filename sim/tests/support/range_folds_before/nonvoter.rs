use ananke_env::sim::TraceRecord;
use ananke_env::{RangeCause, TraceEvent};

use super::UNTRACED;
use super::configurations::Configurations;

#[derive(Clone, Copy, Debug)]
struct Made {
    node: u64,
    right: u64,
    parent: u64,
    index: u64,
}

impl Made {
    fn parent_is_known(&self, history: &Configurations) -> bool {
        history.applied_to(self.parent, self.index) && history.at(self.parent, self.index).is_some()
    }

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

#[derive(Clone, Debug, Default)]
pub(super) struct NonVoters {
    waiting: Vec<Made>,
    pub(super) waited: usize,
    violation: Option<String>,
}

impl NonVoters {
    pub(super) fn push(&mut self, record: &TraceRecord, history: &Configurations) {
        if self.violation.is_some() {
            return;
        }
        let changed = match &record.event {
            TraceEvent::RangeCreated {
                range,
                cause,
                parent,
                floor_index,
                ..
            } => {
                if let (RangeCause::Split, Some(parent), Some(node)) = (cause, parent, record.node)
                {
                    let made = Made {
                        node: u64::from(node.get()),
                        right: *range,
                        parent: *parent,
                        index: *floor_index,
                    };
                    if made.parent_is_known(history) {
                        self.violation = made.fault(history);
                    } else {
                        self.waiting.push(made);
                        self.waited += 1;
                    }
                }
                *range
            }
            TraceEvent::RaftApply { range, .. } => *range,
            _ => return,
        };
        self.landed(changed, history);
    }

    fn landed(&mut self, parent: u64, history: &Configurations) {
        let (landed, waiting): (Vec<Made>, _) = std::mem::take(&mut self.waiting)
            .into_iter()
            .partition(|made| made.parent == parent && made.parent_is_known(history));
        self.waiting = waiting;
        for made in landed {
            self.violation = self.violation.take().or_else(|| made.fault(history));
        }
    }

    pub(super) fn ended(&self, history: &Configurations) -> Result<(), String> {
        self.verdict()?;
        (self.waiting.iter())
            .find_map(|made| made.fault(history))
            .map_or(Ok(()), |fault| Err(format!("{fault}; {UNTRACED}")))
    }

    pub(super) fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }
}

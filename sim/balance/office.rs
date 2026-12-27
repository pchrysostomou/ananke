//! How the rebalancer's office passes from one node to another while moves are in flight (SHARD.md §7;
//! Q29), read off a trace: which offices there were, what the old one left behind, and when the next
//! one began something.
// PROPOSED(D-NNN)

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, RebalancePhase, TraceEvent};

/// How an office ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    /// Its node learned that it leads range 0 no more, and traced so.
    Aloud(Instant),
    /// Its node crashed.
    Crash(Instant),
}

impl End {
    /// When.
    #[must_use]
    pub const fn at(self) -> Instant {
        match self {
            Self::Aloud(at) | Self::Crash(at) => at,
        }
    }
}

/// One office: a node that led range 0, for as long as its rebalancer traced that it did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Office {
    /// The node.
    pub node: u64,
    /// The term of range 0.
    pub term: u64,
    /// When it began.
    pub began: Instant,
    /// How it ended, if it has.
    pub ended: Option<End>,
    /// When it asked for a move or a hand-over first.
    pub first: Option<Instant>,
}

impl Office {
    /// Whether it lasted at `at`.
    #[must_use]
    pub fn lasts(&self, at: Instant) -> bool {
        self.began <= at && self.ended.is_none_or(|end| end.at() > at)
    }

    /// The offices of `records`, in the order in which they began.
    #[must_use]
    pub fn of(records: &[TraceRecord]) -> Vec<Self> {
        let mut offices: Vec<Self> = Vec::new();
        for record in records {
            let node = record.node.map(|node| u64::from(node.get()));
            let ends = match &record.event {
                TraceEvent::RebalancerOffice { term, began: true } => {
                    offices.extend(node.map(|node| Self {
                        node,
                        term: *term,
                        began: record.at,
                        ended: None,
                        first: None,
                    }));
                    continue;
                }
                TraceEvent::RebalancerOffice { began: false, .. } => {
                    node.map(|node| (node, End::Aloud(record.at)))
                }
                TraceEvent::NodeCrashed { node } => {
                    Some((u64::from(node.get()), End::Crash(record.at)))
                }
                TraceEvent::RebalanceMove {
                    phase: RebalancePhase::Began,
                    ..
                }
                | TraceEvent::LeaderTransferDecided { .. } => {
                    let mut held = offices.iter_mut().rev();
                    if let Some(office) = held.find(|held| Some(held.node) == node) {
                        office.first.get_or_insert(record.at);
                    }
                    continue;
                }
                _ => continue,
            };
            let mut held = offices.iter_mut().rev();
            if let Some((node, end)) = ends
                && let Some(office) = held.find(|held| held.node == node && held.ended.is_none())
            {
                office.ended = Some(end);
            }
        }
        offices
    }
}

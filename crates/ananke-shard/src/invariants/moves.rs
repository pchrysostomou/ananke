//! SHARD.md §8's bound on a move: one that is traced `begun` is traced `done` or `abandoned` within
//! [`MOVE_BOUND`]. An operator that begins another move of a range says first how its last one there
//! ended.
//!
//! The operator learns how a move stands from the range's leader alone. So its time does not run
//! while it could reach none. Whether it could is read off the simulator's records of crashes,
//! pauses and links, and never off a node's word that it leads. A node that said so wrongly would
//! excuse the operator, or blame it. Who can vote is read off the nodes' records of a refused store,
//! of a replica in quarantine and of one removed, as the other checks about time read it.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, NodeId, RebalancePhase, TraceEvent};

use crate::movement::PATIENCE;

/// Ten maximum election timeouts of the default configuration: the time after the last fault in
/// which SHARD.md §8 has a range take a write again. So by then it has a leader that answers.
const LEADER_AGAIN: Duration = Duration::from_secs(2);

/// How long an operator may take to say how its move ended, once nothing keeps the range's leader
/// from it: its own patience, and the time that the range may take to have a leader.
// D-234
pub const MOVE_BOUND: Duration = PATIENCE.saturating_add(LEADER_AGAIN);

/// A move that was begun, and that its operator has not said the end of.
#[derive(Clone, Debug)]
struct Open {
    operator: Option<u64>,
    range: u64,
    from: u64,
    to: u64,
    began: Instant,
    /// The range's voters as it began.
    voters: BTreeSet<u64>,
    /// From when its time runs. `None` while the operator may be unable to reach a leader.
    since: Option<Instant>,
    /// Whether the operator's node has crashed since. What runs there now may not know of the move.
    forgotten: bool,
}

/// The bound, folded over the records.
#[derive(Clone, Debug, Default)]
pub(super) struct MoveBound {
    /// Each range's voters, from its descriptor of the highest generation, which is with them.
    voters: BTreeMap<u64, (u64, BTreeSet<u64>)>,
    crashed: BTreeSet<u64>,
    paused: BTreeSet<u64>,
    blocked: BTreeSet<(u64, u64)>,
    limited: BTreeSet<(u64, u64)>,
    held: BTreeSet<(u64, u64)>,
    /// The groups of a partition of the whole network, while one lasts.
    groups: Vec<BTreeSet<u64>>,
    /// The nodes whose store was refused. A re-seed builds such a node's engine anew.
    refused: BTreeSet<u64>,
    /// The replicas in quarantine, by range and node.
    quarantined: BTreeSet<(u64, u64)>,
    /// The replicas that their nodes made since their store was last refused, and did not remove.
    made: BTreeSet<(u64, u64)>,
    /// The replicas that their nodes removed and do not hold again.
    removed: BTreeSet<(u64, u64)>,
    open: Vec<Open>,
    /// The longest that a move took of its bound, and how many ended.
    pub(super) ended: (Duration, usize),
    /// The first violation.
    pub(super) error: Option<String>,
}

fn id(node: NodeId) -> u64 {
    u64::from(node.get())
}

impl MoveBound {
    /// Folds one record. The first violation is kept, and nothing is judged after it.
    pub(super) fn push(&mut self, record: &TraceRecord) {
        if self.error.is_some() {
            return;
        }
        let late = self.open.iter().find_map(|open| {
            let since = open.since?;
            (record.at > since && record.at.duration_since(since) > MOVE_BOUND)
                .then_some((open, since))
        });
        if let Some((open, since)) = late {
            self.error = Some(format!(
                "move bound: the operator {:?} began to move range {} from node {} to node {} at \
                 {:?}, and {MOVE_BOUND:?} after {since:?}, when nothing kept a leader from it any \
                 more, it has said neither done nor abandoned",
                open.operator, open.range, open.from, open.to, open.began
            ));
            return;
        }
        self.voices(record);
        match &record.event {
            TraceEvent::RangeCreated {
                range,
                generation,
                voters,
                ..
            }
            | TraceEvent::RangeDescriptor {
                range,
                generation,
                voters,
                ..
            } => {
                let known = self.voters.get(range).map(|(at, _)| *at);
                if known.is_none_or(|at| at < *generation) {
                    let voters = voters.iter().copied().collect();
                    self.voters.insert(*range, (*generation, voters));
                }
            }
            TraceEvent::RebalanceMove {
                range,
                from,
                to,
                phase,
            } => self.moved(record, (*range, *from, *to), *phase),
            event => self.fault(record.at, event),
        }
    }

    /// A record that says who can vote. It lets the time of a move stand still, or run again, and
    /// starts none anew that runs.
    fn voices(&mut self, record: &TraceRecord) {
        let here = |range: &u64| record.node.map(|node| (*range, id(node)));
        match &record.event {
            TraceEvent::RaftRefused { server, .. } => {
                self.refused.insert(*server);
                self.made.retain(|(_, node)| node != server);
            }
            TraceEvent::RaftReseeded { server, range } => {
                self.quarantined.insert((*range, *server));
            }
            TraceEvent::RangeCreated { range, .. } => {
                self.made.extend(here(range));
                self.removed.retain(|replica| here(range) != Some(*replica));
            }
            // The node holds it, whatever became of its `RangeCreated`: a crash can cut that record.
            TraceEvent::RaftRecovered { server, range, .. } => {
                self.removed.remove(&(*range, *server));
            }
            TraceEvent::RangeRemoved { range, .. } => {
                self.made.retain(|replica| here(range) != Some(*replica));
                self.quarantined
                    .retain(|replica| here(range) != Some(*replica));
                self.removed.extend(here(range));
            }
            _ => return,
        }
        let mut open = std::mem::take(&mut self.open);
        for one in &mut open {
            let runs = self.reaches(one);
            one.since = runs.then_some(one.since.unwrap_or(record.at));
        }
        self.open = open;
    }

    /// An operator began a move, or said how one ended.
    fn moved(&mut self, record: &TraceRecord, moved: (u64, u64, u64), phase: RebalancePhase) {
        let operator = record.node.map(id);
        if phase == RebalancePhase::Began {
            let (range, from, to) = moved;
            // A range makes one change at a time, so the operator has given its last move there up.
            let unsaid = self
                .open
                .iter()
                .find(|open| open.range == range && open.operator == operator && !open.forgotten);
            if let Some(open) = unsaid {
                self.error = Some(format!(
                    "move bound: the operator {operator:?} began to move range {range} from node \
                     {from} to node {to} at {:?}, and has not said how its move from node {} to \
                     node {} ended, which it began at {:?}",
                    record.at, open.from, open.to, open.began
                ));
                return;
            }
            let voters = self.voters.get(&range).map(|(_, voters)| voters.clone());
            let mut open = Open {
                operator,
                range,
                from,
                to,
                began: record.at,
                voters: voters.unwrap_or_default(),
                since: None,
                forgotten: false,
            };
            open.since = self.reaches(&open).then_some(record.at);
            self.open.push(open);
            return;
        }
        // The word is about the move that was begun last. A new rebalancer may end one that another
        // began (Q29), and says so of each.
        let same = |open: &Open| (open.range, open.from, open.to) == moved;
        let own = |open: &Open| same(open) && open.operator == operator;
        let ended = (self.open.iter().rposition(own)).or_else(|| self.open.iter().rposition(same));
        if let Some(at) = ended {
            let open = self.open.remove(at);
            let took = open.since.map(|since| record.at.duration_since(since));
            self.ended.0 = self.ended.0.max(took.unwrap_or_default());
            self.ended.1 += 1;
        }
    }

    /// A record of the simulator's. A fault that comes or goes at a voter, at the destination or at
    /// the operator starts the time of the move anew.
    fn fault(&mut self, at: Instant, event: &TraceEvent) {
        let touched = match event {
            TraceEvent::NodeCrashed { node } => {
                self.crashed.insert(id(*node));
                self.paused.remove(&id(*node));
                vec![id(*node)]
            }
            TraceEvent::NodeRestarted { node } => {
                self.crashed.remove(&id(*node));
                vec![id(*node)]
            }
            TraceEvent::NodePaused { node } => {
                self.paused.insert(id(*node));
                vec![id(*node)]
            }
            TraceEvent::NodeResumed { node } => {
                self.paused.remove(&id(*node));
                vec![id(*node)]
            }
            TraceEvent::LinkBlocked { from, to } => {
                self.blocked.insert((id(*from), id(*to)));
                vec![id(*from), id(*to)]
            }
            TraceEvent::LinkUnblocked { from, to } => {
                self.blocked.remove(&(id(*from), id(*to)));
                vec![id(*from), id(*to)]
            }
            TraceEvent::LinkLimited { from, to, .. } => {
                self.limited.insert((id(*from), id(*to)));
                vec![id(*from), id(*to)]
            }
            TraceEvent::LinkUnlimited { from, to } => {
                self.limited.remove(&(id(*from), id(*to)));
                vec![id(*from), id(*to)]
            }
            TraceEvent::FramesHeld { from, to, .. } => {
                self.held.insert((id(*from), id(*to)));
                vec![id(*from), id(*to)]
            }
            TraceEvent::FramesReleased { from, to, .. } => {
                self.held.remove(&(id(*from), id(*to)));
                vec![id(*from), id(*to)]
            }
            TraceEvent::PartitionStarted { groups } => {
                let ids = |group: &Vec<NodeId>| group.iter().copied().map(id).collect();
                self.groups = groups.iter().map(ids).collect();
                self.groups.iter().flatten().copied().collect()
            }
            TraceEvent::PartitionHealed { .. } => {
                let groups = std::mem::take(&mut self.groups);
                groups.into_iter().flatten().collect()
            }
            _ => return,
        };
        let mut open = std::mem::take(&mut self.open);
        for one in &mut open {
            if let TraceEvent::NodeCrashed { node } = event {
                one.forgotten |= one.operator == Some(id(*node));
            }
            let party = |node: &u64| {
                one.voters.contains(node) || one.to == *node || one.operator == Some(*node)
            };
            if touched.iter().any(party) {
                one.since = self.reaches(one).then_some(at);
            }
        }
        self.open = open;
    }

    fn up(&self, node: u64) -> bool {
        !self.crashed.contains(&node) && !self.paused.contains(&node)
    }

    /// Whether `node` is up and helps to elect a leader of `range`. A replica in quarantine votes
    /// for nobody as long as it exists (D-042, D-130). On a node whose store was refused that is
    /// every replica, and until it is made anew there is none. Nor is there one that the node has
    /// removed. `Report::electorates` in `sim/raft.rs` reads the same at a run's end, for the other
    /// checks about time.
    fn votes(&self, range: u64, node: u64) -> bool {
        self.up(node)
            && !self.quarantined.contains(&(range, node))
            && !self.removed.contains(&(range, node))
            && (!self.refused.contains(&node) || self.made.contains(&(range, node)))
    }

    /// Whether a leader that answers the operator has to come: the operator is up, a majority of the
    /// voters can elect one, and of the voters that the move ends with, and no link among all of
    /// these has a fault. A voter that is cut off counts as such a fault, since it may be the leader
    /// that the others still follow. One that cannot vote does not lead, and is left out. The
    /// destination may lead too, once the change is made. So its link to the operator counts as long
    /// as a voter that stays is in contact with it. One that is cut off from all of them leads
    /// nobody, and the operator has to say that the move came to nothing (#317).
    fn reaches(&self, open: &Open) -> bool {
        let able = |node: &u64| self.votes(open.range, *node);
        let voters: BTreeSet<u64> = open.voters.iter().copied().filter(able).collect();
        let stay = voters.iter().filter(|node| **node != open.from).count();
        let whole = |core: &BTreeSet<u64>| {
            let mut faults = (self.blocked.iter()).chain(&self.limited).chain(&self.held);
            !faults.any(|(from, to)| core.contains(from) && core.contains(to))
                && (self.groups.iter())
                    .all(|group| core.is_subset(group) || core.is_disjoint(group))
        };
        let with_the_new = |core: &BTreeSet<u64>| {
            let mut more = core.clone();
            more.insert(open.to);
            usize::from(able(&open.to) && whole(&more))
        };
        let pair = |a: u64, b: u64| whole(&BTreeSet::from([a, b]));
        let follows = |node: &u64| *node != open.from && pair(*node, open.to);
        let may_lead = able(&open.to) && voters.iter().any(follows);
        let mut core = voters.clone();
        core.extend(open.operator);
        open.operator.is_none_or(|node| self.up(node))
            && 2 * voters.len() > open.voters.len()
            && 2 * (stay + with_the_new(&core)) > open.voters.len()
            && whole(&core)
            && (!may_lead || open.operator.is_none_or(|node| pair(node, open.to)))
    }
}

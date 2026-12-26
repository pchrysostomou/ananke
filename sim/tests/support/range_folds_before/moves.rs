use ananke_raft::steps::{Map as BTreeMap, Set as BTreeSet};
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, NodeId, RebalancePhase, TraceEvent};

use ananke_shard::movement::PATIENCE;

const LEADER_AGAIN: Duration = Duration::from_secs(2);

pub const MOVE_BOUND: Duration = PATIENCE.saturating_add(LEADER_AGAIN);

#[derive(Clone, Debug)]
struct Open {
    operator: Option<u64>,
    range: u64,
    from: u64,
    to: u64,
    began: Instant,
    voters: BTreeSet<u64>,
    since: Option<Instant>,
    forgotten: bool,
}

#[derive(Clone, Debug, Default)]
pub(super) struct MoveBound {
    voters: BTreeMap<u64, (u64, BTreeSet<u64>)>,
    crashed: BTreeSet<u64>,
    paused: BTreeSet<u64>,
    blocked: BTreeSet<(u64, u64)>,
    limited: BTreeSet<(u64, u64)>,
    held: BTreeSet<(u64, u64)>,
    groups: Vec<BTreeSet<u64>>,
    refused: BTreeSet<u64>,
    quarantined: BTreeSet<(u64, u64)>,
    replicas: BTreeSet<(u64, u64)>,
    removed: BTreeSet<(u64, u64)>,
    counts_placeholders: bool,
    open: Vec<Open>,
    pub(super) ended: (Duration, usize),
    pub(super) error: Option<String>,
}

fn id(node: NodeId) -> u64 {
    u64::from(node.get())
}

pub fn move_bound_counting_placeholders(records: &[TraceRecord]) -> Result<(), String> {
    let mut bound = MoveBound {
        counts_placeholders: true,
        ..MoveBound::default()
    };
    records.iter().for_each(|record| bound.push(record));
    bound.error.map_or(Ok(()), Err)
}

impl MoveBound {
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

    fn voices(&mut self, record: &TraceRecord) {
        let here = |range: &u64| record.node.map(|node| (*range, id(node)));
        match &record.event {
            TraceEvent::RaftRefused { server, .. } => {
                self.refused.insert(*server);
                self.replicas.retain(|(_, node)| node != server);
            }
            TraceEvent::RaftReseeded { server, range } => {
                self.quarantined.insert((*range, *server));
            }
            TraceEvent::RangeCreated { range, .. } => {
                self.replicas.extend(here(range));
                self.removed.retain(|replica| here(range) != Some(*replica));
            }
            TraceEvent::RaftRecovered { server, range, .. } => {
                self.replicas.insert((*range, *server));
                self.removed.remove(&(*range, *server));
            }
            TraceEvent::RangeRemoved { range, .. } => {
                self.replicas
                    .retain(|replica| here(range) != Some(*replica));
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

    fn moved(&mut self, record: &TraceRecord, moved: (u64, u64, u64), phase: RebalancePhase) {
        let operator = record.node.map(id);
        if phase == RebalancePhase::Began {
            let (range, from, to) = moved;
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

    fn votes(&self, range: u64, node: u64) -> bool {
        self.could_vote(range, node)
            && (self.counts_placeholders || self.replicas.contains(&(range, node)))
    }

    fn could_vote(&self, range: u64, node: u64) -> bool {
        self.up(node)
            && !self.quarantined.contains(&(range, node))
            && !self.removed.contains(&(range, node))
            && (!self.refused.contains(&node) || self.replicas.contains(&(range, node)))
    }

    fn reaches(&self, open: &Open) -> bool {
        let able = |node: &u64| self.votes(open.range, *node);
        let comes = self.could_vote(open.range, open.to);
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
            usize::from(comes && whole(&more))
        };
        let pair = |a: u64, b: u64| whole(&BTreeSet::from([a, b]));
        let follows = |node: &u64| *node != open.from && pair(*node, open.to);
        let may_lead = comes && voters.iter().any(follows);
        let mut core = voters.clone();
        core.extend(open.operator);
        open.operator.is_none_or(|node| self.up(node))
            && 2 * voters.len() > open.voters.len()
            && 2 * (stay + with_the_new(&core)) > open.voters.len()
            && whole(&core)
            && (!may_lead || open.operator.is_none_or(|node| pair(node, open.to)))
    }
}

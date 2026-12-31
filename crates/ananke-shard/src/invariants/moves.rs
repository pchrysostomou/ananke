//! SHARD.md §8's bound on a move: one that is traced `begun` is traced `done` or `abandoned` within
//! [`MOVE_BOUND`]. An operator that begins another move of a range says first how its last one there
//! ended.
//!
//! A rebalancer whose node crashes says nothing more, and the next one ends nothing in its name. So
//! from the crash on the move is judged by its *change* of voters, and by the same bound: its last
//! configuration is committed, or its leader gives it up, or it goes with a leader and nothing of it is
//! in a log. [`Cap`] says when. That one server has the last configuration in its log is not enough: it
//! can crash, and the next leader has to end the change. A move that no leader has taken is over with the
//! crash, and one that a leader takes later counts from then on.
//!
//! The operator learns how a move stands from the range's leader alone. So its time does not run
//! while it could reach none. Whether it could is read off the simulator's records of crashes,
//! pauses and links, and never off a node's word that it leads. A node that said so wrongly would
//! excuse the operator, or blame it. Who can vote is read off the nodes' records of a refused store,
//! of a replica in quarantine and of one removed, as the other checks about time read it. In one
//! thing this check differs from them: a voter has to hold a replica. One that has made only a
//! placeholder of the range votes for nobody (check 20). They count it as able all the same (D-113,
//! D-186), and where two of three voters are like that, the range has no leader and no operator is
//! ever told how its move ended (#220).

use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, NodeId, RebalancePhase, TraceEvent};
use ananke_raft::steps::{Map, Set};

use super::cap::Cap;
use crate::movement::PATIENCE;

/// Ten maximum election timeouts of the default configuration: the time after the last fault in
/// which SHARD.md §8 has a range take a write again. So by then it has a leader that answers.
pub(super) const LEADER_AGAIN: Duration = Duration::from_secs(2);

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
    voters: Set<u64>,
    /// From when its time runs. `None` while the operator may be unable to reach a leader.
    since: Option<Instant>,
    /// Whether the operator's node has crashed since. What runs there now may not know of the move.
    forgotten: bool,
    /// Whether the operator is a rebalancer in office. From its crash on nobody is asked for a word,
    /// and the move's change is asked for its end.
    // D-269
    office: bool,
}

impl Open {
    /// Whether its rebalancer crashed: its change alone is judged.
    const fn left_behind(&self) -> bool {
        self.office && self.forgotten
    }
}

/// The bound, folded over the records.
#[derive(Clone, Debug, Default)]
pub(super) struct MoveBound {
    /// Each range's voters, from its descriptor of the highest generation, which is with them.
    voters: Map<u64, (u64, Set<u64>)>,
    crashed: Set<u64>,
    paused: Set<u64>,
    blocked: Set<(u64, u64)>,
    limited: Set<(u64, u64)>,
    held: Set<(u64, u64)>,
    /// The groups of a partition of the whole network, while one lasts.
    groups: Vec<Set<u64>>,
    /// The nodes whose store was refused. A re-seed builds such a node's engine anew.
    refused: Set<u64>,
    /// The replicas in quarantine, by range and node.
    quarantined: Set<(u64, u64)>,
    /// The replicas that have been told that they vote again, by range and node. Only a host whose
    /// rebuilt stores vote again traces such a word.
    // D-316
    told: Set<(u64, u64)>,
    /// The replicas that their nodes hold: from the record that one was made, or was recovered where
    /// a crash cut the first (D-187), until its node removes it or its store is refused.
    // D-239
    replicas: Set<(u64, u64)>,
    /// The replicas that their nodes removed and do not hold again.
    removed: Set<(u64, u64)>,
    /// Whether a voter counts that holds no replica, for [`move_bound_counting_placeholders`].
    // D-239
    counts_placeholders: bool,
    /// Where the changes of the rebalancers' moves stand. `None` until there is a rebalancer.
    // D-269
    offices: Option<Cap>,
    open: Vec<Open>,
    /// The longest that a move took of its bound, and how many ended.
    pub(super) ended: (Duration, usize),
    /// The first violation.
    pub(super) error: Option<String>,
}

fn id(node: NodeId) -> u64 {
    u64::from(node.get())
}

/// What the bound would say of `records` if a voter that holds no replica of its range counted as
/// one that votes. The sweep asks how many moves the bound lets go for that reason alone. No verdict
/// rests on it.
///
/// # Errors
///
/// The first move that would be late then.
// D-239
pub fn move_bound_counting_placeholders(records: &[TraceRecord]) -> Result<(), String> {
    let mut bound = MoveBound {
        counts_placeholders: true,
        ..MoveBound::default()
    };
    records.iter().for_each(|record| bound.push(record));
    bound.error.map_or(Ok(()), Err)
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
            if open.left_behind() {
                self.error = Some(format!(
                    "move bound: the rebalancer on node {:?} began to move range {} from node {} to \
                     node {} at {:?} and crashed, and {MOVE_BOUND:?} after {since:?}, when nothing \
                     kept the range from having a leader any more, the change is still in flight",
                    open.operator, open.range, open.from, open.to, open.began
                ));
                return;
            }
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
        self.changes(record);
    }

    /// Takes in what a record says of the changes of the rebalancers' moves, and ends the moves that
    /// a crash left behind and whose change is over. The time of one runs while its change is in
    /// flight and a leader has to come.
    // D-269
    fn changes(&mut self, record: &TraceRecord) {
        if let TraceEvent::RebalancerOffice { began, .. } = record.event {
            self.offices.get_or_insert_with(|| Cap::new(usize::MAX));
            // An office that ends aloud says how each of its moves ended. One that it left out is
            // asked for a word, also if its node crashes later. What a crash left behind was begun by an
            // earlier office: this one knows nothing of it, and it is judged by its change as before.
            // D-283
            let node = record.node.map(id);
            let own = |one: &&mut Open| one.operator == node && !one.forgotten;
            let left_out = self.open.iter_mut().filter(own);
            left_out.for_each(|one| one.office &= began);
        }
        let Some(mut offices) = self.offices.take() else {
            return;
        };
        offices.push(record);
        let mut open = std::mem::take(&mut self.open);
        open.retain_mut(|one| {
            if !one.left_behind() {
                return true;
            }
            let moved = (one.range, one.from, one.to);
            let under_way = one.operator.map(|node| offices.left_behind(node, moved));
            let Some(under_way) = under_way.flatten() else {
                let took = one.since.map(|since| record.at.duration_since(since));
                self.ended.0 = self.ended.0.max(took.unwrap_or_default());
                self.ended.1 += 1;
                return false;
            };
            let runs = under_way && self.reaches(one);
            one.since = runs.then_some(one.since.unwrap_or(record.at));
            true
        });
        self.open = open;
        self.offices = Some(offices);
    }

    /// A record that says who can vote. It lets the time of a move stand still, or run again, and
    /// starts none anew that runs.
    fn voices(&mut self, record: &TraceRecord) {
        let here = |range: &u64| record.node.map(|node| (*range, id(node)));
        match &record.event {
            TraceEvent::RaftRefused { server, .. } => {
                self.refused.insert(*server);
                self.replicas.retain(|(_, node)| node != server);
                self.told.retain(|(_, node)| node != server);
            }
            // A start says it again of a replica that has been told.
            TraceEvent::RaftReseeded { server, range } => {
                if !self.told.contains(&(*range, *server)) {
                    self.quarantined.insert((*range, *server));
                }
            }
            // D-316
            TraceEvent::RaftVotesAgain { server, range, .. } => {
                self.told.insert((*range, *server));
                self.quarantined.remove(&(*range, *server));
            }
            TraceEvent::RangeCreated { range, .. } => {
                if let Some(replica) = here(range) {
                    self.replicas.insert(replica);
                    self.removed.remove(&replica);
                }
            }
            // The node holds it, whatever became of its `RangeCreated`: a crash can cut that record.
            TraceEvent::RaftRecovered { server, range, .. } => {
                self.replicas.insert((*range, *server));
                self.removed.remove(&(*range, *server));
            }
            TraceEvent::RangeRemoved { range, .. } => {
                if let Some(replica) = here(range) {
                    self.replicas.remove(&replica);
                    self.quarantined.remove(&replica);
                    self.told.remove(&replica);
                    self.removed.insert(replica);
                }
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
                office: (self.offices.as_ref())
                    .zip(operator)
                    .is_some_and(|(offices, node)| offices.in_office(node)),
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

    /// Whether `node`, a voter of `range`, is up and helps to elect a leader of it. It has to hold a
    /// replica: a node with a placeholder of the range, or with nothing of it, votes for nobody until
    /// a split's apply or a snapshot gives it one (check 20, Q22). `Report::electorates_in` in
    /// `sim/raft.rs` reads the same at a run's end, for the rule on a move without an end.
    // D-239
    fn votes(&self, range: u64, node: u64) -> bool {
        self.could_vote(range, node)
            && (self.counts_placeholders || self.replicas.contains(&(range, node)))
    }

    /// Whether `node` is up and nothing keeps a replica of `range` there from voting. A replica in
    /// quarantine votes for nobody as long as it exists (D-042, D-130), or until it is told that it
    /// votes again (D-316). On a node whose store was
    /// refused that is every replica, and until it is made anew there is none. Nor is there one that
    /// the node has removed. The node that a move brings the range to is asked no more than this: it
    /// is a voter only once it has caught up, and until then the voters that the range has are
    /// enough to answer the operator.
    fn could_vote(&self, range: u64, node: u64) -> bool {
        self.up(node)
            && !self.quarantined.contains(&(range, node))
            && !self.removed.contains(&(range, node))
            && (!self.refused.contains(&node) || self.replicas.contains(&(range, node)))
    }

    /// Whether no link among these nodes has a fault.
    fn whole(&self, core: &Set<u64>) -> bool {
        let mut faults = (self.blocked.iter()).chain(&self.limited).chain(&self.held);
        !faults.any(|(from, to)| core.contains(from) && core.contains(to))
            && (self.groups.iter()).all(|group| core.is_subset(group) || core.is_disjoint(group))
    }

    /// Whether the descriptor of `range` names `node` as a voter.
    // D-276
    pub(super) fn names(&self, range: u64, node: u64) -> bool {
        (self.voters.get(&range)).is_some_and(|(_, voters)| voters.contains(&node))
    }

    /// Whether nothing passes between `a` and `b`, in either direction: both ways of their link are cut,
    /// or the network has fallen apart between them.
    // D-276
    fn apart(&self, a: u64, b: u64) -> bool {
        let cut = |from, to| self.blocked.contains(&(from, to));
        let one_of_them = |group: &Set<u64>| group.contains(&a) != group.contains(&b);
        (cut(a, b) && cut(b, a)) || self.groups.iter().any(one_of_them)
    }

    /// Whether a leader of `range` that reaches `server` has to come: `server` is up, a majority of the
    /// voters can elect a leader, and no link among these and `server` has a fault. A voter that cannot
    /// vote is left out. So is one that is cut off, both ways, from `server` and from every other voter
    /// that can vote: it leads nobody. One that is cut off from some of these alone counts as a fault, as
    /// for an operator, since it may be the leader that the others still follow. What is left out counts
    /// as gone: the rest have to be a majority of all the voters.
    // D-276
    pub(super) fn a_leader_reaches(&self, range: u64, server: u64) -> bool {
        let Some((_, voters)) = self.voters.get(&range) else {
            return false;
        };
        let able = |node: &u64| self.votes(range, *node);
        let able: Set<u64> = voters.iter().copied().filter(able).collect();
        let alone = |node: &u64| {
            let mut others = able.iter().chain([&server]).filter(|other| *other != node);
            *node != server && others.all(|other| self.apart(*node, *other))
        };
        let mut core: Set<u64> = able.iter().copied().filter(|node| !alone(node)).collect();
        let majority = 2 * core.len() > voters.len();
        core.insert(server);
        majority && self.up(server) && self.whole(&core)
    }

    /// Whether a leader that answers the operator has to come: the operator is up, a majority of the
    /// voters can elect one, and of the voters that the move ends with, and no link among all of
    /// these has a fault. A voter that is cut off counts as such a fault, since it may be the leader
    /// that the others still follow. One that cannot vote does not lead, and is left out. The
    /// destination may lead too, once the change is made. So its link to the operator counts as long
    /// as a voter that stays is in contact with it. One that is cut off from all of them leads
    /// nobody, and the operator has to say that the move came to nothing (#317). Of a move that a
    /// crash left behind nobody is told anything, so the operator is left out.
    fn reaches(&self, open: &Open) -> bool {
        let operator = open.operator.filter(|_| !open.left_behind());
        let able = |node: &u64| self.votes(open.range, *node);
        let comes = self.could_vote(open.range, open.to);
        let voters: Set<u64> = open.voters.iter().copied().filter(able).collect();
        let stay = voters.iter().filter(|node| **node != open.from).count();
        let whole = |core: &Set<u64>| self.whole(core);
        let with_the_new = |core: &Set<u64>| {
            let mut more = core.clone();
            more.insert(open.to);
            usize::from(comes && whole(&more))
        };
        let pair = |a: u64, b: u64| whole(&Set::from([a, b]));
        let follows = |node: &u64| *node != open.from && pair(*node, open.to);
        let may_lead = comes && voters.iter().any(follows);
        let mut core = voters.clone();
        core.extend(operator);
        operator.is_none_or(|node| self.up(node))
            && 2 * voters.len() > open.voters.len()
            && 2 * (stay + with_the_new(&core)) > open.voters.len()
            && whole(&core)
            && (!may_lead || operator.is_none_or(|node| pair(node, open.to)))
    }
}

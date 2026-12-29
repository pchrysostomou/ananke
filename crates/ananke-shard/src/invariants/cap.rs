//! SHARD.md §7's cap on moves (Q31): a rebalancer has at most so many moves under way at once, and so
//! has the cluster, read off the trace.
//!
//! The fold counts for each *office*: a node that leads range 0 and moves replicas, for as long as
//! it traces that it does (`RebalancerOffice`). And it counts what all of them have under way
//! together. An office that ends leaves its changes behind, and they count for the cluster until they
//! are over. While they go on beside a second office, or while two offices last at once, the cluster
//! may have what two offices may. Otherwise it may have what one may.
//!
//! And an office that lasts *alone* is asked at each move that it begins, as long as it is younger than
//! [`MOVE_BOUND`]: with that move no more may be under way in all than one office may have. It begins
//! nothing before the leader of every range has told it what is under way, or that bound has passed. So
//! until then it knows what an earlier office left behind, and counts it among its own. An older one can
//! have a range whose leader it never heard.
//!
//! If it is told how many moves one node may receive at once ([`Cap::to_each`]), it asks each office for
//! that too. What another office left behind may come on top, and how much that was is a figure
//! ([`Cap::most_to_one`]).
//!
//! A move counts from its `Began` until its change is out of the range's way. That is, whichever
//! comes first:
//!
//! - the change's last configuration, on any server;
//! - the leader gives the change up (`RaftChangeGivenUp`, D-245);
//! - the leader that took the change is one no more, and its joint entry was in no log that anybody
//!   leads from. With a joint entry in the log the change goes on under the next leader;
//! - no leader has taken it, and the rebalancer says how the move ended, or its office is over. If
//!   its node crashed, the request can still be on its way, and counts once a leader takes it.
//!
//! A change that was lost with its leader may be asked for again. The next leader that takes it
//! makes the move count again.
//!
//! The bound on a move ([`MOVE_BOUND`]) asks for more, where a crash left the move behind. A server that has
//! the last configuration in its log can lose it: the leader writes it and crashes, and the next one has the
//! joint entry alone and has to write it anew. So for the bound a change is in flight until its last
//! configuration is committed. That is a mark beside the moves, and nothing that is counted goes by it.
//!
//! **What it does not see.** The policy lets a node take part in two moves, as the one that receives the
//! replica or as the leader that sends it. The leader's part is not asked for here: a leader can change
//! while its range moves. A move that no office asked for, an operator's, is not counted. A
//! request that a leader takes after the rebalancer gave the move up, because it was long on its
//! way, counts for nobody. One office alone that is older than [`MOVE_BOUND`] may have eight under way
//! while a change of an earlier one goes on, though a right one counts that change among its own four
//! (rule 2 of D-269), if it has heard of it.
//!
//! **What it names though nothing is wrong.** A leader says that no change is in flight and then
//! takes a request that was long on its way, and the rebalancer, whose patience ends in that round,
//! frees the place. Or a leader that was replaced gives that word. The change then counts on beside
//! the next move.
// D-265
// D-269: what the cluster has under way, and what an office leaves behind.
// D-283: the commit of a change's last configuration, for the bound on a move.

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, RebalancePhase, TraceEvent};
use ananke_raft::steps::{Map, Set};

use super::MOVE_BOUND;

/// Where the change of a move is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Change {
    /// No leader has it: none has taken it yet, or the one that had is gone. In the second case the
    /// range is free, and only the first counts.
    Nowhere {
        /// A leader had taken it.
        lost: bool,
    },
    /// The leader `by` took it, in `term`.
    Taken {
        /// The leader.
        by: u64,
        /// Its term.
        term: u64,
        /// The joint entry is in a log.
        joint: bool,
    },
}

impl Change {
    /// No leader has taken it yet.
    const NOT_TAKEN: Self = Self::Nowhere { lost: false };
}

/// A move of an office.
#[derive(Clone, Copy, Debug)]
struct Move {
    /// The node whose rebalancer it is, and the term of its office.
    of: (u64, u64),
    range: u64,
    from: u64,
    to: u64,
    change: Change,
    /// The rebalancer has said how it ended, or its office is over.
    ended: bool,
    /// Its rebalancer's node crashed before it said so.
    left_behind: bool,
}

impl Move {
    fn counts(&self) -> bool {
        match self.change {
            Change::Taken { .. } => true,
            Change::Nowhere { lost } => !lost && !self.ended,
        }
    }

    /// Whether `voters` are those that this move leads to.
    fn leads_to(&self, voters: &[u64]) -> bool {
        voters.contains(&self.to) && !voters.contains(&self.from)
    }
}

/// A move whose last configuration is in a log, and not known to be committed.
// D-283
#[derive(Clone, Debug)]
struct Written {
    open: Move,
    /// The servers whose latest configuration of the range is this one, with the index of its entry.
    on: Map<u64, u64>,
}

/// The fold. See the module's text.
#[derive(Clone, Debug)]
pub struct Cap {
    at_once: usize,
    /// How many moves to one node an office may have under way, if that is asked.
    to_each: Option<usize>,
    /// Each node in office, with its term.
    offices: Map<u64, u64>,
    /// When each node last took office.
    since: Map<u64, Instant>,
    moves: Vec<Move>,
    /// The moves that count no more, since a server has their last configuration in its log, until that is
    /// committed or their rebalancer has said how they ended.
    // D-283
    written: Vec<Written>,
    /// Whether the latest configuration that a server traced for a range is joint.
    joint: Map<(u64, u64), bool>,
    most: usize,
    /// The most that the cluster had under way at once.
    most_in_all: usize,
    /// The most moves to one node that one office had under way at once, and that all of them had.
    most_to_one: (usize, usize),
    /// The most moves off one node that all of them had.
    most_off_one: usize,
    broken: Option<String>,
    /// What the question to an office that lasts alone said first, also where another question of this
    /// fold had said something before.
    // D-283
    alone: Option<String>,
}

impl Cap {
    /// A fold for rebalancers that may have `at_once` moves under way.
    #[must_use]
    pub fn new(at_once: usize) -> Self {
        Self {
            at_once,
            to_each: None,
            offices: Map::new(),
            since: Map::new(),
            moves: Vec::new(),
            written: Vec::new(),
            joint: Map::new(),
            most: 0,
            most_in_all: 0,
            most_to_one: (0, 0),
            most_off_one: 0,
            broken: None,
            alone: None,
        }
    }

    /// The same fold, which also asks that no office has more than `moves` moves to one node under way:
    /// the part that a receiver has in the policy's `per_node`.
    // D-283
    #[must_use]
    pub fn to_each(self, moves: usize) -> Self {
        Self {
            to_each: Some(moves),
            ..self
        }
    }

    /// Takes the trace's next record.
    pub fn push(&mut self, record: &TraceRecord) {
        let node = record.node.map(|node| u64::from(node.get()));
        match &record.event {
            TraceEvent::RebalancerOffice { term, began } => {
                if let Some(node) = node {
                    self.leaves_office(node, false);
                    if *began {
                        self.offices.insert(node, *term);
                        self.since.insert(node, record.at);
                    }
                }
            }
            TraceEvent::NodeCrashed { node } => {
                let node = u64::from(node.get());
                self.leaves_office(node, true);
                self.leads_no_more(node, None);
            }
            TraceEvent::RebalanceMove {
                range,
                from,
                to,
                phase,
            } => {
                if let Some(node) = node.filter(|node| self.offices.contains_key(node)) {
                    self.said(node, (*range, *from, *to), *phase);
                    self.count(record.at, node);
                    self.count_all(record.at);
                    if *phase == RebalancePhase::Began {
                        self.count_alone(record.at, node);
                        self.count_ends(record.at, node, [*from, *to]);
                    }
                }
            }
            TraceEvent::RaftChangeAccepted {
                range,
                voters,
                term,
                ..
            } => {
                if let Some(leader) = node {
                    self.taken(*range, voters, leader, *term);
                    let offices: Vec<u64> = self.offices.keys().copied().collect();
                    for office in offices {
                        self.count(record.at, office);
                    }
                    self.count_all(record.at);
                }
            }
            TraceEvent::RaftChangeGivenUp {
                range,
                voters,
                term,
                ..
            } => {
                for open in self.of(*range).filter(|open| open.leads_to(voters)) {
                    if let Change::Taken { by, term: t, .. } = open.change
                        && Some(by) == node
                        && t == *term
                    {
                        open.change = Change::Nowhere { lost: true };
                    }
                }
                self.drop_the_ended();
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
                self.joint.insert((*range, *server), *joint);
                self.holds(
                    *server,
                    *range,
                    (!joint).then_some((*index, old.as_slice())),
                );
                if *joint {
                    for open in self.of(*range).filter(|open| open.leads_to(new)) {
                        if let Change::Taken { joint, .. } = &mut open.change {
                            *joint = true;
                        }
                    }
                } else {
                    // The last configuration: nothing counts for the move any more.
                    let last = |open: &Move| open.range == *range && open.leads_to(old);
                    let these = self.moves.iter().filter(|open| last(open));
                    self.written.extend(these.map(|open| Written {
                        open: *open,
                        on: std::iter::once((*server, *index)).collect(),
                    }));
                    self.moves.retain(|open| !last(open));
                }
            }
            TraceEvent::RaftCommit {
                server,
                range,
                index,
                ..
            } => self.written.retain(|one| {
                one.open.range != *range || one.on.get(server).is_none_or(|last| last > index)
            }),
            TraceEvent::RaftTerm {
                server,
                range,
                role,
                ..
            } if *role != "leader" => self.leads_no_more(*server, Some(*range)),
            TraceEvent::RaftRecovered { server, range, .. } => {
                self.leads_no_more(*server, Some(*range));
            }
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } if !self.joint.get(&(*range, *server)).copied().unwrap_or(false) => {
                // A leader without the joint entry: the entry was lost, or there was none.
                for open in self.of(*range) {
                    if matches!(open.change, Change::Taken { term: t, .. } if t < *term) {
                        open.change = Change::Nowhere { lost: true };
                    }
                }
                self.drop_the_ended();
            }
            _ => {}
        }
    }

    /// Takes all of `records`.
    pub fn extend<'a>(&mut self, records: impl IntoIterator<Item = &'a TraceRecord>) {
        for record in records {
            self.push(record);
        }
    }

    /// The most moves that one office has had under way at once.
    #[must_use]
    pub fn most(&self) -> usize {
        self.most
    }

    /// The most moves that the cluster has had under way at once, whoever began them.
    #[must_use]
    pub fn most_in_all(&self) -> usize {
        self.most_in_all
    }

    /// The most moves to one node that were under way at once: of one office, and of all together.
    // D-283
    #[must_use]
    pub fn most_to_one(&self) -> (usize, usize) {
        self.most_to_one
    }

    /// The most moves off one node that were under way at once, of all offices together. No rule bounds it.
    // D-283
    #[must_use]
    pub fn most_off_one(&self) -> usize {
        self.most_off_one
    }

    /// What the question to an office that lasts alone and is young said first. [`verdict`](Self::verdict)
    /// has the first word of all this fold's questions, so it can be silent about this one.
    // D-283
    #[must_use]
    pub fn alone(&self) -> Option<&str> {
        self.alone.as_deref()
    }

    /// Whether `node` is in office.
    pub(super) fn in_office(&self, node: u64) -> bool {
        self.offices.contains_key(&node)
    }

    /// Whether a change is under way of the move `moved`, a range and two nodes, that the crash of
    /// `node` left behind. `None` if it is over: it came to nothing, or its last configuration is
    /// committed.
    pub(super) fn left_behind(&self, node: u64, moved: (u64, u64, u64)) -> Option<bool> {
        let of_it = |open: &Move| {
            open.left_behind && open.of.0 == node && (open.range, open.from, open.to) == moved
        };
        let written = || self.written.iter().any(|one| of_it(&one.open));
        let open = self.moves.iter().rev().find(|open| of_it(open));
        open.map(Move::counts).or_else(|| written().then_some(true))
    }

    /// Whether no office had more than it may, and the cluster no more than it may.
    ///
    /// # Errors
    ///
    /// The first record after which one had, with its moves.
    pub fn verdict(&self) -> Result<(), String> {
        self.broken.clone().map_or(Ok(()), Err)
    }

    /// The latest configuration of `server` for `range` is the one that the entry at an index left with these
    /// voters, or a joint one if that is `None`.
    // D-283
    fn holds(&mut self, server: u64, range: u64, last: Option<(u64, &[u64])>) {
        for one in self
            .written
            .iter_mut()
            .filter(|one| one.open.range == range)
        {
            match last.filter(|(_, voters)| one.open.leads_to(voters)) {
                Some((index, _)) => one.on.insert(server, index),
                None => one.on.remove(&server),
            };
        }
    }

    fn of(&mut self, range: u64) -> impl Iterator<Item = &mut Move> {
        self.moves
            .iter_mut()
            .filter(move |open| open.range == range)
    }

    /// The rebalancer on `node` says that a move began or how it ended.
    fn said(&mut self, node: u64, (range, from, to): (u64, u64, u64), phase: RebalancePhase) {
        let Some(term) = self.offices.get(&node).copied() else {
            return;
        };
        if phase == RebalancePhase::Began {
            // A request that no leader has taken since its rebalancer crashed is long gone.
            self.moves.retain(|open| {
                open.range != range || !open.left_behind || open.change != Change::NOT_TAKEN
            });
            self.moves.push(Move {
                of: (node, term),
                range,
                from,
                to,
                change: Change::NOT_TAKEN,
                ended: false,
                left_behind: false,
            });
            return;
        }
        for open in self.of(range) {
            if (open.of, open.from, open.to) == ((node, term), from, to) {
                open.ended = true;
            }
        }
        self.written.retain(|Written { open, .. }| {
            (open.of, open.range, open.from, open.to) != ((node, term), range, from, to)
        });
        self.drop_the_ended();
    }

    /// `leader` has taken the change to `voters`. It says so once more for one that it has already,
    /// also where it has the joint entry from the leader before it.
    fn taken(&mut self, range: u64, voters: &[u64], leader: u64, term: u64) {
        for open in self.of(range).filter(|open| open.leads_to(voters)) {
            let joint = match open.change {
                Change::Taken { term: t, .. } if t >= term => continue,
                Change::Taken { joint, .. } => joint,
                Change::Nowhere { .. } => false,
            };
            open.change = Change::Taken {
                by: leader,
                term,
                joint,
            };
        }
    }

    /// `server` leads `range` no more, or none at all if that is `None`. The changes that it had
    /// taken and that are in no log are lost.
    fn leads_no_more(&mut self, server: u64, range: Option<u64>) {
        for open in &mut self.moves {
            if range.is_none_or(|range| range == open.range)
                && matches!(open.change, Change::Taken { by, joint: false, .. } if by == server)
            {
                open.change = Change::Nowhere { lost: true };
            }
        }
        self.drop_the_ended();
    }

    /// A move that the rebalancer has done with, and whose change no leader has, is over. Where its
    /// node crashed, a leader may still get the request.
    fn drop_the_ended(&mut self) {
        self.moves.retain(|open| {
            let late = open.left_behind && open.change == Change::NOT_TAKEN;
            !open.ended || late || matches!(open.change, Change::Taken { .. })
        });
    }

    /// The office of `node` is over, if it has one. What it has under way goes on.
    fn leaves_office(&mut self, node: u64, crashed: bool) {
        let Some(term) = self.offices.remove(&node) else {
            return;
        };
        let of_it = |open: &&mut Move| open.of == (node, term) && !open.ended;
        let written = self.written.iter_mut().map(|one| &mut one.open);
        for open in self.moves.iter_mut().chain(written).filter(of_it) {
            open.ended = true;
            open.left_behind = crashed;
        }
        self.written
            .retain(|Written { open, .. }| !open.ended || open.left_behind);
        self.drop_the_ended();
    }

    /// Asks the office of `node`, which has just begun a move, for what one office may have in all, if it
    /// lasts alone and is young enough to have heard of all that goes on.
    // D-283
    fn count_alone(&mut self, at: Instant, node: u64) {
        let since = self.since.get(&node).copied();
        let Some(since) = since.filter(|since| at.duration_since(*since) < MOVE_BOUND) else {
            return;
        };
        let under_way = self.moves.iter().filter(|open| open.counts());
        let ranges: Set<u64> = under_way.map(|open| open.range).collect();
        if self.offices.len() == 1 && ranges.len() > self.at_once && self.alone.is_none() {
            let said = format!(
                "at {at:?} the rebalancer on node {node}, alone in office since {since:?}, begins a move \
                 with which {} are under way, and {} are allowed: ranges {ranges:?}",
                ranges.len(),
                self.at_once,
            );
            self.broken.get_or_insert_with(|| said.clone());
            self.alone = Some(said);
        }
    }

    /// Counts the moves off the one and to the other of the two nodes between which the office of `node`
    /// has just begun one.
    // D-283
    fn count_ends(&mut self, at: Instant, node: u64, [from, to]: [u64; 2]) {
        let office = self.offices.get(&node).map(|term| (node, *term));
        let under_way = || self.moves.iter().filter(|open| open.counts());
        let ranges = |of: &dyn Fn(&Move) -> bool| -> Set<u64> {
            let these = under_way().filter(|open| of(open));
            these.map(|open| open.range).collect()
        };
        let own = ranges(&|open| open.to == to && Some(open.of) == office);
        let (all, off) = (
            ranges(&|open| open.to == to).len(),
            ranges(&|open| open.from == from).len(),
        );
        let (most_own, most_all) = self.most_to_one;
        self.most_to_one = (most_own.max(own.len()), most_all.max(all));
        self.most_off_one = self.most_off_one.max(off);
        let allowed = self.to_each.unwrap_or(usize::MAX);
        if own.len() > allowed && self.broken.is_none() {
            self.broken = Some(format!(
                "at {at:?} the rebalancer on node {node} has {} moves to node {to} under way at once, and \
                 {allowed} are allowed: ranges {own:?}",
                own.len(),
            ));
        }
    }

    /// Counts what the cluster has under way. A range has one change at a time.
    fn count_all(&mut self, at: Instant) {
        let under_way = || self.moves.iter().filter(|open| open.counts());
        let ranges: Set<u64> = under_way().map(|open| open.range).collect();
        let mut offices: Set<(u64, u64)> = under_way().map(|open| open.of).collect();
        offices.extend(self.offices.iter().map(|(node, term)| (*node, *term)));
        let allowed = self.at_once.saturating_mul(offices.len().min(2));
        self.most_in_all = self.most_in_all.max(ranges.len());
        if ranges.len() > allowed && self.broken.is_none() {
            self.broken = Some(format!(
                "at {at:?} the cluster has {} moves under way at once, of the offices {offices:?}, \
                 and {allowed} are allowed: ranges {ranges:?}",
                ranges.len(),
            ));
        }
    }

    fn count(&mut self, at: Instant, node: u64) {
        let office = self.offices.get(&node).map(|term| (node, *term));
        let of_it = self.moves.iter().filter(|open| Some(open.of) == office);
        let ranges: Vec<u64> = of_it.filter(|o| o.counts()).map(|o| o.range).collect();
        self.most = self.most.max(ranges.len());
        if ranges.len() > self.at_once && self.broken.is_none() {
            let term = self.offices.get(&node).copied().unwrap_or_default();
            self.broken = Some(format!(
                "at {at:?} the rebalancer on node {node} (term {term} of range 0) has {} moves \
                 under way at once, and {} are allowed: ranges {ranges:?}",
                ranges.len(),
                self.at_once,
            ));
        }
    }
}

#[cfg(test)]
mod tests;

//! What the rebalancer does next, as a function of what it knows (SHARD.md §7; Q30, Q42).
//!
//! [`step`] takes a [`View`] of the cluster and says which moves and which leader transfers
//! begin now. It keeps nothing between two calls, reads no clock and draws nothing, so one
//! view has one answer. [`View::of`] makes a view of meta's records and of what the nodes
//! answer. The rebalancer's task on the node that leads range 0 asks for these every round, and
//! asks the ranges' leaders for the hand-overs and the moves that the policy names (D-257, D-265).
//!
//! A step counts what is under way as done. It fills the free move slots in this order: ranges
//! with two quarantined replicas, ranges with one, nodes that are to go, and then replicas from
//! the fullest node to the emptiest. That last kind leaves a range alone which has a replica of the
//! other kinds to give away. After that it evens out the leaders. It rests when no range that it may
//! touch has work of these kinds left.
//!
//! No node takes part in more than [`Settings::per_node`] moves at once, as the one that receives
//! the replica or as the one that leads the range and sends it. A node with that many is full. It
//! holds a move of the balance back while others go on, those among them that were given up and
//! whose leader has not spoken. Once they have ended the policy rests where it would without this.
//! A replica that has to leave its node does not wait for a node that is full with such given-up
//! moves alone: it goes to the next emptiest. While a quarantined replica waits, nothing less urgent
//! begins.
// D-241
// D-265: what one node takes on at once.
// D-277: that nothing which has to go waits for it.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use ananke_env::RangeState;
use ananke_raft::{ServerId, Term};

use crate::descriptor::RangeDescriptor;
use crate::range::RangeId;
use crate::registry::NodeRecord;
use crate::summary::NodeSummary;

#[cfg(test)]
pub(crate) mod model;

/// How far apart two nodes must be before a replica or a leader goes from the one that has more
/// to the one that has fewer. With a difference of one the two would only change places, and
/// the policy would never rest.
const APART: usize = 2;

/// What the rebalancer knows of a node.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NodeView {
    /// Whether an operator asked for its removal. Every replica leaves such a node and none
    /// goes there (Q8).
    pub draining: bool,
    /// Whether a re-seed built its engine, after the node had lost its store. Every replica on
    /// such an engine is quarantined and stays so: it never votes and never leads (D-035). One
    /// that a move brought there would be too. So every replica leaves the node and none goes
    /// there.
    ///
    /// Where such a store votes again ([`Settings::heals`]) the node has a replica that has not been told so yet, or it
    /// lacks one that meta has it as a voter of: that one has not come back since the loss. Nothing goes there until all
    /// are back and told, and nothing has to leave. A range whose replica never comes back keeps the node so.
    // D-316: a rebuilt node is not emptied where its stores vote again.
    pub reseeded: bool,
    /// Whether it did not say what it holds. What it leads, what is left on it and whether its
    /// store was rebuilt are not known then. Nothing goes to such a node, no leader is handed to
    /// it, and nothing is evened out with it. Only a node that is to go is still emptied while
    /// it is silent, since it may be down for good.
    // D-246
    // D-257: the policy leaves a silent node alone.
    pub silent: bool,
}

impl NodeView {
    /// Whether replicas and leaders may go to this node. Loads are evened out over these.
    // D-257: nothing goes to a silent node.
    const fn usable(self) -> bool {
        !self.draining && !self.reseeded && !self.silent
    }
}

/// What is under way for a range. A range has one of these at most.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pending {
    /// Its replica goes from one node to another.
    Move {
        /// The node it leaves.
        from: ServerId,
        /// The node it goes to.
        to: ServerId,
    },
    /// Its leader was asked to hand over.
    Transfer {
        /// The voter that is to lead.
        to: ServerId,
    },
    /// Its leader has a change in flight that is no swap of one voter for another, or whose two ends
    /// the rebalancer does not know. It counts against the cap as a move does, and only for the node
    /// that leads the range.
    Change,
    /// Its leader was asked to hand over, and the rebalancer does not know to whom. The leader
    /// counts where it is. It can stay so for as long as the leader's term lasts, if the
    /// hand-over came to nothing.
    // D-246
    HandOver,
}

/// What the rebalancer knows of a range.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RangeView {
    /// The nodes that vote on it, as meta names them.
    pub voters: BTreeSet<ServerId>,
    /// The nodes that have something of it and are none of its voters: a removed replica that is
    /// not deleted yet, or the learner that a move left behind when it was given up.
    pub leftovers: BTreeSet<ServerId>,
    /// The node that leads it. With `None` the range is left alone, because only a leader can
    /// carry out a move or a transfer.
    pub leader: Option<ServerId>,
    /// Whether it is live. A range that is merging or frozen is left alone (D-208).
    pub live: bool,
    /// What is under way for it. Nothing else begins until that has ended.
    pub pending: Option<Pending>,
}

impl RangeView {
    /// What is under way where a change takes the voter `from` out and brings `to` in. Where these
    /// voters are already the ones after it, both nodes count as they will be.
    // D-269
    pub(crate) fn swapping(&self, from: ServerId, to: ServerId) -> Pending {
        if self.voters.contains(&from) && !self.voters.contains(&to) {
            Pending::Move { from, to }
        } else {
            Pending::Change
        }
    }
}

/// What the rebalancer knows of the cluster.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct View {
    /// Every registered node, those that are to go included.
    pub nodes: BTreeMap<ServerId, NodeView>,
    /// Every range, ranges 0 and 1 included. They count towards their nodes' loads, and they
    /// are never moved and never handed over (Q9).
    pub ranges: BTreeMap<RangeId, RangeView>,
    /// The ranges whose move was given up and whose leader has not said since that no change is in
    /// flight. Such a move has its place still, and nobody knows for how long. A change that the task
    /// found and that takes longer than its patience is one of them.
    // D-277
    pub given_up: BTreeSet<RangeId>,
    /// The ranges that the task leaves alone for some rounds more, after a move or a hand-over of
    /// theirs that came to nothing. Nothing is under way there, and the policy hears of it as of a
    /// [`Pending::HandOver`]. The task counts the rounds, so this has an end.
    // D-277
    pub left_alone: BTreeSet<RangeId>,
}

impl View {
    /// The view that meta's records and the nodes' own answers give: `nodes` is range 0's
    /// register, `ranges` the descriptors of all ranges, and `answers` what each node
    /// that answered said it holds.
    ///
    /// - A registered node with no answer is [silent](NodeView::silent). An answer of a node that
    ///   is not registered counts for nothing.
    /// - A node whose engine a re-seed built says so for as long as it has that engine. Where such stores
    ///   vote again (`heals`, as [`Settings::heals`] has it) it is a node like any other once it names a
    ///   replica of each range that meta has it as a voter of, and none that waits for its word.
    /// - The voters are meta's. A node that has a replica of the range and is none of them has a
    ///   leftover: a learner, or a replica that is not deleted yet.
    /// - The leader is the voter that says it leads, in the latest term if there are two. Where
    ///   that is no voter of meta's, meta is behind the last change, and the range has no known
    ///   leader until it has caught up.
    /// - What is under way, and whether the range is live, is the leader's word alone. A follower
    ///   can be behind, and a change whose range has no leader makes no progress. Where the leader
    ///   names both ends of a change, it counts as a move between them, whoever asked for it.
    /// - A range that meta does not have, as the right half of a split has none at first, is not in
    ///   the view.
    ///
    /// All of it can be old. A move that is asked of a leader on the strength of it names the
    /// generation that it was decided at, and the leader looks again (D-163). For a hand-over nobody
    /// compares the generation: the leader looks whether it leads and whether the other node votes.
    // D-246
    #[must_use]
    pub fn of(
        nodes: &BTreeMap<ServerId, NodeRecord>,
        ranges: &[RangeDescriptor],
        answers: &BTreeMap<ServerId, NodeSummary>,
        heals: bool,
    ) -> Self {
        // D-316: whether a rebuilt node is well again. Its own flag does not say it, since it knows nothing of a
        // replica that has not come back.
        let well = |node: &ServerId, answer: &NodeSummary| {
            let on = ranges.iter().filter(|range| range.voters.contains(node));
            heals && answer.has_all_back(on.map(|range| range.range))
        };
        let mut view = Self::default();
        for (node, record) in nodes {
            let answer = answers.get(node);
            let known = NodeView {
                draining: record.draining,
                reseeded: answer.is_some_and(|answer| answer.reseeded && !well(node, answer)),
                silent: answer.is_none(),
            };
            view.nodes.insert(*node, known);
        }
        for described in ranges {
            let range = RangeView {
                voters: described.voters.iter().copied().collect(),
                leftovers: BTreeSet::new(),
                leader: None,
                live: described.state == RangeState::Live,
                pending: None,
            };
            view.ranges.insert(described.range, range);
        }
        // The term of the leader that each range has so far.
        let mut led: BTreeMap<RangeId, Term> = BTreeMap::new();
        for (node, answer) in answers.iter().filter(|(node, _)| nodes.contains_key(node)) {
            for replica in &answer.replicas {
                let Some(range) = view.ranges.get_mut(&replica.range) else {
                    continue;
                };
                if !range.voters.contains(node) {
                    range.leftovers.insert(*node);
                }
                let before = led.get(&replica.range).copied();
                if !replica.leads || before.is_some_and(|term| term >= replica.term) {
                    continue;
                }
                led.insert(replica.range, replica.term);
                range.leader = range.voters.contains(node).then_some(*node);
                range.live = replica.live;
                range.pending = if replica.changing {
                    let ends = replica.swaps;
                    Some(ends.map_or(Pending::Change, |(from, to)| range.swapping(from, to)))
                } else {
                    replica.handing_over.then_some(Pending::HandOver)
                };
            }
        }
        view
    }

    /// Whether a replica of `range` may go to `node`: it has said in this round that it holds
    /// nothing of the range, and it is not to go itself.
    // D-265
    pub(crate) fn takes(&self, range: RangeId, node: ServerId) -> bool {
        self.nodes.get(&node).is_some_and(|known| known.usable())
            && self
                .ranges
                .get(&range)
                .is_some_and(|seen| !holds(seen, node))
    }
}

/// The policy's parameters (Q42). [`Settings::default`] has the values that Phase 3 starts with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Settings {
    /// How many moves may be in flight at once, across the cluster (Q30).
    pub moves: usize,
    /// How many of them one node may take part in, as the one that receives the replica or as the
    /// one that leads the range and sends it. Either costs the node's one `snapshot` task, which
    /// does one thing after the other, so what is behind the second move there only waits. It is
    /// not one, so that a node takes and sends the next replica while the other end installs.
    // D-265
    pub per_node: usize,
    /// How many leader transfers one step asks for, a hand-over before a move included.
    pub transfers: usize,
    /// Whether leaders are evened out. `false` is SHARD.md §10's `RebalancerIgnoresLeaders`, a
    /// broken policy: it evens out replicas only, and leaders stay where splits put them.
    pub leaders: bool,
    /// Whether what is in flight counts, against `moves` and against `per_node`. `false` is
    /// `RebalancerIgnoresTheCap`, a broken policy: every step fills every slot.
    // D-265
    pub counts: bool,
    /// Whether the policy knows a node that is to go from one that stays. `false` is
    /// `RebalancerIgnoresDrains`, a broken policy.
    // D-277
    pub drains: bool,
    /// Whether it knows a node whose store was lost and built anew from any other. `false` is
    /// `RebalancerIgnoresQuarantine`, a broken policy.
    // D-277
    pub quarantine: bool,
    /// Whether a store that was built after a loss votes again once it holds its committed fence. Then the replicas of
    /// such a node get well by themselves, and none has to leave it. A replica that comes to it stands on a rebuilt
    /// store too, so the node is out of use again until that one is told. A policy that empties a node for it would take
    /// from the node what the balance has just brought there, and never rest.
    // D-316: a rebuilt node is not emptied where its stores vote again.
    pub heals: bool,
}

impl Settings {
    /// What the policy goes by: all of `view`, but for what a broken policy does not know.
    fn seen<'a>(&self, view: &'a View) -> Cow<'a, View> {
        let mut seen = Cow::Borrowed(view);
        if !(self.drains && self.quarantine) {
            for node in seen.to_mut().nodes.values_mut() {
                node.draining &= self.drains;
                node.reseeded &= self.quarantine;
            }
        }
        seen
    }
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            moves: 4,
            per_node: 2,
            transfers: 1,
            leaders: true,
            counts: true,
            drains: true,
            quarantine: true,
            heals: false,
        }
    }
}

/// One thing for the rebalancer to begin.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    /// Ask the range's leader to change the voter `from` for `to`, in one change.
    Move {
        /// The range.
        range: RangeId,
        /// The node its replica leaves. It never leads the range.
        from: ServerId,
        /// The node it goes to.
        to: ServerId,
    },
    /// Ask the range's leader to hand over.
    Transfer {
        /// The range.
        range: RangeId,
        /// The node that leads it.
        from: ServerId,
        /// The voter that is to lead it.
        to: ServerId,
    },
}

/// What to begin now, in the order in which it was chosen. Empty when there is nothing to do, or
/// nothing that can begin before something under way has ended.
#[must_use]
pub fn step(view: &View, settings: &Settings) -> Vec<Action> {
    let view = settings.seen(view);
    let mut plan = Plan::new(&view, settings);
    while plan.slots > 0 && plan.next_move() {}
    while settings.leaders && plan.transfers > 0 && plan.even_leaders() {}
    plan.actions
}

/// A step as it is made.
struct Plan<'a> {
    view: &'a View,
    /// The replicas of each node once everything under way is done, this step's work included.
    replicas: BTreeMap<ServerId, usize>,
    /// The ranges that each node leads, counted in the same way.
    leaders: BTreeMap<ServerId, usize>,
    /// The ranges that this step acts on.
    taken: BTreeSet<RangeId>,
    /// How many more moves may begin.
    slots: usize,
    /// How many moves each node takes part in: those under way, and those that this step chose. A
    /// change whose ends are not known counts for the node that leads the range, and a range
    /// without a known leader for the node that the replica goes to.
    busy: BTreeMap<ServerId, usize>,
    /// How many of these were given up ([`View::given_up`]).
    hung: BTreeMap<ServerId, usize>,
    /// How many each may take part in.
    per_node: usize,
    /// How many more transfers may be asked for.
    transfers: usize,
    /// [`Settings::heals`].
    heals: bool,
    /// Whether a replica moves: a change of voters is under way, or this step begins one or the
    /// hand-over before it. A hand-over that an earlier step asked for does not count, since the
    /// view does not say what it was for.
    moving: bool,
    actions: Vec<Action>,
}

impl<'a> Plan<'a> {
    fn new(view: &'a View, settings: &Settings) -> Self {
        let mut replicas: BTreeMap<_, _> = view.nodes.keys().map(|node| (*node, 0)).collect();
        let mut leaders = replicas.clone();
        let mut in_flight = 0;
        let mut busy = BTreeMap::new();
        let mut hung = BTreeMap::new();
        let mut moving = false;
        for (id, range) in &view.ranges {
            for voter in &range.voters {
                count(&mut replicas, *voter);
            }
            if let Some(Pending::Move { from, to }) = range.pending {
                shift(&mut replicas, from, to);
            }
            let leads = match range.pending {
                Some(Pending::Transfer { to }) => Some(to),
                _ => range.leader,
            };
            if let Some(leader) = leads {
                count(&mut leaders, leader);
            }
            let to = match range.pending {
                Some(Pending::Move { to, .. }) => Some(to),
                Some(Pending::Change) => None,
                _ => continue,
            };
            moving = true;
            if settings.counts {
                in_flight += 1;
                take_part(&mut busy, range.leader, to);
                if view.given_up.contains(id) {
                    take_part(&mut hung, range.leader, to);
                }
            }
        }
        Self {
            view,
            replicas,
            leaders,
            taken: BTreeSet::new(),
            slots: settings.moves.saturating_sub(in_flight),
            busy,
            hung,
            per_node: settings.per_node,
            transfers: settings.transfers,
            heals: settings.heals,
            moving,
            actions: Vec::new(),
        }
    }

    /// The ranges that may be acted on, by id: none of ranges 0 and 1, none that is merging or
    /// frozen, none with something under way, and none whose leader is unknown.
    fn free(&self) -> impl Iterator<Item = (RangeId, &'a RangeView, ServerId)> {
        self.led().filter(|(_, range, _)| range.pending.is_none())
    }

    /// Those, and the ones with something under way that this step did not begin.
    fn led(&self) -> impl Iterator<Item = (RangeId, &'a RangeView, ServerId)> {
        let view = self.view;
        view.ranges.iter().filter_map(|(id, range)| {
            let leader = range.leader?;
            let led = !id.is_system() && range.live && !self.taken.contains(id);
            led.then_some((*id, range, leader))
        })
    }

    /// Begins the next move in the order of the work. `false` if there is none.
    ///
    /// While a quarantined replica waits for a node that is full, nothing less urgent begins, also
    /// where a slot is free. It would take the room that the replica waits for, and a range that
    /// loses its leader while two of its replicas are quarantined has none for good (#44).
    // D-277: that nothing begins in the place of one that waits.
    fn next_move(&mut self) -> bool {
        // D-316: where the stores vote again nothing has to leave such a node.
        let of_a_loss: &[usize] = if self.heals { &[] } else { &[2, 1] };
        for &least in of_a_loss {
            if self.clear(least, |node| node.reseeded) {
                return true;
            }
            if self.quarantined_wait(least) {
                return false;
            }
        }
        self.clear(1, |node| node.draining) || self.even_replicas()
    }

    /// Whether a range with at least `least` quarantined replicas waits for a node that is full and
    /// will have room again, or for the end of the rounds in which the task leaves it alone
    /// ([`View::left_alone`]). A range that no node can take waits for nothing. Neither does one whose
    /// leader [`hangs`](Self::hangs), since that can last for good and would hold back everything, nor
    /// one with a move that was given up and is not known to have ended.
    // D-277
    fn quarantined_wait(&self, least: usize) -> bool {
        let on_one = |node: &&ServerId| self.view.nodes.get(node).is_some_and(|node| node.reseeded);
        let waits = |(id, range, _): &(RangeId, &RangeView, ServerId)| match range.pending {
            None => true,
            Some(Pending::HandOver) => self.view.left_alone.contains(id),
            Some(_) => false,
        };
        self.led().filter(waits).any(|(_, range, leader)| {
            range.voters.iter().filter(on_one).count() >= least
                && !self.hangs(leader)
                && self.emptiest_without(range).is_some()
        })
    }

    /// Takes a replica off a node that `leaves` names, for the first range with at least `least`
    /// replicas on such nodes.
    ///
    /// It goes to the emptiest node. Where that one is full the range waits for it, since another one
    /// would only have to give the replica away again: with a thousand ranges, a node that is to go
    /// cost up to six moves more than it had replicas where nothing waited. The wait has an end,
    /// because each move is done or given up within the task's patience, also one that the task found.
    /// It has none at a node that is full with given-up moves alone, for as long as their leaders do not
    /// speak. That one is passed over ([`Self::hangs`]): the replica cannot come back to the node that it
    /// leaves, and costs one move of the balance more at most.
    // D-277
    fn clear(&mut self, least: usize, leaves: impl Fn(&NodeView) -> bool) -> bool {
        let on_one = |node: &ServerId| self.view.nodes.get(node).is_some_and(&leaves);
        let found = self.free().find_map(|(id, range, leader)| {
            let off: Vec<_> = range.voters.iter().copied().filter(on_one).collect();
            if off.len() < least {
                return None;
            }
            // One that does not lead goes first: it needs no hand-over.
            let from = off
                .into_iter()
                .min_by_key(|node| (*node == leader, *node))?;
            let to = self
                .emptiest_without(range)
                .filter(|to| !self.is_full(*to))?;
            self.can_begin(range, leader, from)
                .then_some((id, range, leader, from, to))
        });
        self.begin(found)
    }

    /// Takes a replica from a fuller node to an emptier one. It takes the two that are furthest
    /// apart. Where they have no range for it, the next two are asked, so a range that is left
    /// alone holds up no other.
    ///
    /// The next two are asked as well where the emptier node is full. But then a node that has its
    /// share gets nothing in the other's place: it would have to give the replica away again.
    ///
    /// A range that [has a replica to give away](Self::has_one_to_go) is left alone.
    // D-277: what is left alone.
    fn even_replicas(&mut self) -> bool {
        let pairs = self.apart(&self.replicas);
        let one_is_full = pairs.iter().any(|(_, to)| self.is_full(*to));
        let share = one_is_full.then(|| self.share());
        let found = pairs
            .into_iter()
            .filter(|(_, to)| !self.is_full(*to))
            .filter(|(_, to)| share.is_none_or(|share| self.replicas.get(to) < Some(&share)))
            .find_map(|(from, to)| {
                self.free()
                    .filter(|(_, range, _)| range.voters.contains(&from) && !holds(range, to))
                    .filter(|(_, range, _)| !self.has_one_to_go(range))
                    .filter(|(_, range, leader)| self.can_begin(range, *leader, from))
                    // One that `from` does not lead goes first: it needs no hand-over.
                    .min_by_key(|(id, _, leader)| (*leader == from, *id))
                    .map(|(id, range, leader)| (id, range, leader, from, to))
            });
        self.begin(found)
    }

    /// Whether `range` has a replica on a node that is to go or whose store was lost. That one goes to
    /// the emptiest node that has nothing of the range, so it evens the nodes out as well. A move for
    /// the balance before it is one too many: where three nodes stay, each of them ends with the range,
    /// and what the balance took from one of them comes back to it.
    // D-277
    fn has_one_to_go(&self, range: &RangeView) -> bool {
        let goes = |node: &NodeView| node.draining || node.reseeded && !self.heals;
        let mut voters = range.voters.iter();
        voters.any(|voter| self.view.nodes.get(voter).is_some_and(goes))
    }

    /// Hands the leadership of one range on, so that a node that leads more and one that leads
    /// fewer come closer to each other. `false` if no hand-over does that.
    ///
    /// The emptier node has to vote on the range. It may vote on none that the fuller one leads.
    /// Then the fuller one hands a range to a third node, which hands one of its own on, and so
    /// forth until the emptier one has one more. The nodes between lead as many as before. Of all
    /// such ways between two nodes that are [`APART`] the shortest is taken, and the step asks for
    /// its first hand-over. Then the shortest way is one hand-over shorter, or the two are even. So
    /// the policy comes to rest, as evenly as the voters allow.
    ///
    /// A way of more than one hand-over is taken only while no replica moves. A move changes who
    /// votes where, so such a way could be gone before its second hand-over, and a straight one may
    /// open by itself.
    // D-265: the ways of more than one hand-over.
    fn even_leaders(&mut self) -> bool {
        let pairs = self.apart(&self.leaders);
        if pairs.is_empty() {
            return false;
        }
        // The hand-over that the way from one node to another begins with: the lowest range that
        // the first could hand over, and the node that it goes to. First the ways of one.
        let mut ways = BTreeMap::new();
        for (id, range, leader) in self.free() {
            for voter in range.voters.iter().filter(|voter| **voter != leader) {
                if self.view.nodes.get(voter).is_some_and(|node| node.usable()) {
                    ways.entry((leader, *voter)).or_insert((id, *voter));
                }
            }
        }
        let hand_overs = ways.clone();
        loop {
            let found = pairs
                .iter()
                .find_map(|pair| Some((pair.0, *ways.get(pair)?)));
            if let Some((from, (range, to))) = found {
                self.transfer(range, from, to);
                return true;
            }
            if self.moving {
                return false;
            }
            // Then those of one more, each time.
            let mut longer = BTreeMap::new();
            for (&(from, next), first) in &hand_overs {
                let onward = ways.range((next, ServerId(0))..);
                for (&(_, to), _) in onward.take_while(|((by, _), _)| *by == next) {
                    if to != from && !ways.contains_key(&(from, to)) {
                        longer.entry((from, to)).or_insert(*first);
                    }
                }
            }
            if longer.is_empty() {
                return false;
            }
            ways.extend(longer);
        }
    }

    /// The usable nodes in pairs, a fuller one and an emptier one at least [`APART`] from it: the
    /// fullest first, with the emptiest. Among equals the lowest id comes first.
    fn apart(&self, loads: &BTreeMap<ServerId, usize>) -> Vec<(ServerId, ServerId)> {
        let mut usable: Vec<(usize, ServerId)> = self
            .view
            .nodes
            .iter()
            .filter(|(_, node)| node.usable())
            .filter_map(|(id, _)| Some((*loads.get(id)?, *id)))
            .collect();
        usable.sort_unstable();
        let mut fullest = usable.clone();
        fullest.sort_unstable_by_key(|(load, id)| (std::cmp::Reverse(*load), *id));
        fullest
            .iter()
            .flat_map(|(more, from)| {
                usable
                    .iter()
                    .take_while(move |(fewer, _)| *more >= fewer + APART)
                    .map(move |(_, to)| (*from, *to))
            })
            .collect()
    }

    /// Whether `node` takes part in as many moves as it may.
    fn is_full(&self, node: ServerId) -> bool {
        self.busy.get(&node).copied().unwrap_or(0) >= self.per_node
    }

    /// How many replicas each usable node has when what they hold is spread evenly, rounded up.
    fn share(&self) -> usize {
        let nodes = self.view.nodes.iter();
        let usable: Vec<_> = nodes
            .filter(|(_, node)| node.usable())
            .filter_map(|(id, _)| self.replicas.get(id))
            .collect();
        let held: usize = usable.iter().copied().sum();
        held.div_ceil(usable.len().max(1))
    }

    /// Whether `node` is full with moves that were given up, and whose leaders have not spoken
    /// since. Nobody knows then when it has room again.
    fn hangs(&self, node: ServerId) -> bool {
        self.hung.get(&node).copied().unwrap_or(0) >= self.per_node
    }

    /// The usable node with the fewest replicas that has nothing of `range`, but for one that
    /// [`hangs`](Self::hangs).
    fn emptiest_without(&self, range: &RangeView) -> Option<ServerId> {
        let nodes = self.view.nodes.iter();
        nodes
            .filter(|(id, node)| node.usable() && !holds(range, **id) && !self.hangs(**id))
            .min_by_key(|(id, _)| (self.replicas.get(id).copied(), **id))
            .map(|(id, _)| *id)
    }

    /// Who leads `range` once `from`, which leads it now, has handed over: the voter that leads the
    /// fewest. A quarantined one cannot lead, and one on a silent node might not. One on a node that
    /// is to go comes last, since it would have to hand the range on again. `from` is to go as well
    /// then: the balance takes no range that [has a replica to give away](Self::has_one_to_go).
    fn heir(&self, range: &RangeView, from: ServerId) -> Option<ServerId> {
        let others = range.voters.iter().filter(|voter| **voter != from);
        others
            .filter_map(|voter| Some((*voter, self.view.nodes.get(voter)?)))
            .filter(|(_, node)| !node.reseeded && !node.silent)
            .min_by_key(|(id, node)| (node.draining, self.leaders.get(id).copied(), *id))
            .map(|(id, _)| id)
    }

    /// Whether `from`'s replica can go: it does not lead, or it can hand over in this step. The
    /// node that leads the range when the move begins is not full.
    fn can_begin(&self, range: &RangeView, leader: ServerId, from: ServerId) -> bool {
        let sends = if leader == from {
            self.heir(range, from).filter(|_| self.transfers > 0)
        } else {
            Some(leader)
        };
        sends.is_some_and(|node| !self.is_full(node))
    }

    /// Begins a move. Where the replica that is to go leads its range, only the hand-over begins:
    /// a leader that leaves would stand down once it is out, and nobody would lead until the
    /// others had elected one. The hand-over takes the slot in this step, and the move's place at
    /// both nodes, and a later step finds the range again.
    fn begin(
        &mut self,
        found: Option<(RangeId, &'a RangeView, ServerId, ServerId, ServerId)>,
    ) -> bool {
        let Some((range, seen, leader, from, to)) = found else {
            return false;
        };
        let sends = if leader == from {
            let heir = self.heir(seen, from);
            if let Some(heir) = heir {
                self.transfer(range, from, heir);
            }
            heir
        } else {
            self.actions.push(Action::Move { range, from, to });
            self.taken.insert(range);
            Some(leader)
        };
        take_part(&mut self.busy, sends, Some(to));
        self.moving = true;
        self.slots = self.slots.saturating_sub(1);
        shift(&mut self.replicas, from, to);
        true
    }

    fn transfer(&mut self, range: RangeId, from: ServerId, to: ServerId) {
        self.actions.push(Action::Transfer { range, from, to });
        self.taken.insert(range);
        self.transfers = self.transfers.saturating_sub(1);
        shift(&mut self.leaders, from, to);
    }
}

/// Whether `node` has anything of `range`: a replica that votes, or one that is left over.
fn holds(range: &RangeView, node: ServerId) -> bool {
    range.voters.contains(&node) || range.leftovers.contains(&node)
}

/// One more for `node`, if it is registered.
fn count(loads: &mut BTreeMap<ServerId, usize>, node: ServerId) {
    if let Some(load) = loads.get_mut(&node) {
        *load += 1;
    }
}

/// One move more for the node that leads the range and sends the replica, and for the one that
/// receives it. Where the two are one node, it is one move.
fn take_part(busy: &mut BTreeMap<ServerId, usize>, leader: Option<ServerId>, to: Option<ServerId>) {
    for node in leader
        .into_iter()
        .chain(to.filter(|to| Some(*to) != leader))
    {
        *busy.entry(node).or_default() += 1;
    }
}

/// One goes from `from` to `to`.
fn shift(loads: &mut BTreeMap<ServerId, usize>, from: ServerId, to: ServerId) {
    if let Some(load) = loads.get_mut(&from) {
        *load = load.saturating_sub(1);
    }
    count(loads, to);
}

#[cfg(test)]
mod tests {
    use super::model::{
        Events, FAULTY, IDEAL, Run, Since, as_splits_leave_it, as_the_nodes_say, checked,
        every_order, loads,
    };
    use super::*;
    use crate::summary::ReplicaSummary;

    const N1: ServerId = ServerId(1);
    const N2: ServerId = ServerId(2);
    const N3: ServerId = ServerId(3);
    const N4: ServerId = ServerId(4);
    const N5: ServerId = ServerId(5);
    const N6: ServerId = ServerId(6);

    fn change(view: &mut View, id: u64, change: impl FnOnce(&mut RangeView)) {
        change(view.ranges.get_mut(&RangeId(id)).expect("a range"));
    }

    fn node(view: &mut View, id: ServerId) -> &mut NodeView {
        view.nodes.get_mut(&id).expect("a node")
    }

    fn moves(range: u64, from: ServerId, to: ServerId) -> Action {
        let range = RangeId(range);
        Action::Move { range, from, to }
    }

    fn hands(range: u64, from: ServerId, to: ServerId) -> Action {
        let range = RangeId(range);
        Action::Transfer { range, from, to }
    }

    /// Each user range on nodes 1 to 3 and led by the node that `leader` gives, on a cluster of
    /// `nodes`.
    fn led(nodes: u64, user: u64, leader: impl Fn(u64) -> ServerId) -> View {
        let mut view = as_splits_leave_it(nodes, user);
        for id in 2..user + 2 {
            change(&mut view, id, |range| range.leader = Some(leader(id)));
        }
        view
    }

    /// The view of a cluster of five nodes of which one is to go, one gave no answer and one had
    /// its store rebuilt, beside the view written out by hand.
    // D-246
    #[test]
    fn the_view_is_what_meta_and_the_nodes_answers_say() {
        let record = |id: ServerId| NodeRecord {
            address: ([127, 0, 0, 1], 7000 + u16::try_from(id.0).unwrap()).into(),
            draining: id == N4,
            changes: 1,
            store: None,
        };
        let nodes = [N1, N2, N3, N4, N5].map(|id| (id, record(id))).into();
        let described = |range, voters: &[ServerId]| RangeDescriptor {
            range: RangeId(range),
            start: bytes::Bytes::new(),
            end: bytes::Bytes::new(),
            generation: 3,
            voters: voters.to_vec(),
            state: RangeState::Live,
            since: 0,
        };
        let on_123 = [N1, N2, N3];
        let meta = [
            described(2, &on_123),
            described(3, &on_123),
            described(4, &on_123),
            described(5, &on_123),
            described(6, &[N1, N2, N5]),
            described(7, &on_123),
            described(9, &on_123),
        ];
        let follows = |range, term| ReplicaSummary {
            range: RangeId(range),
            term,
            generation: 1,
            leads: false,
            quarantined: false,
            changing: false,
            swaps: None,
            handing_over: false,
            live: true,
        };
        let leads = |range, term| ReplicaSummary {
            leads: true,
            ..follows(range, term)
        };
        let changing = |said| ReplicaSummary {
            changing: true,
            ..said
        };
        let answer = |reseeded, replicas: &[ReplicaSummary]| NodeSummary {
            reseeded,
            replicas: replicas.to_vec(),
        };
        // Range 2: node 1 does not know yet that node 2 leads it in a later term. Its word that
        // the range is changing goes with it. Range 3 changes, and node 4 has the learner. Range 4
        // is frozen as its leader has it. Range 5 is led by a node that meta does not name.
        // Range 6 is handing over. Of range 7 nobody says that he leads it. A follower that is
        // behind says that it changes. Meta does not have range 8. Range 9 is range 2 the other way
        // round: the later term is on the lower node. Node 6 is not registered.
        let answers = [
            (
                N1,
                answer(
                    false,
                    &[
                        changing(leads(2, 4)),
                        changing(leads(3, 2)),
                        follows(4, 6),
                        ReplicaSummary {
                            handing_over: true,
                            ..leads(6, 2)
                        },
                        changing(follows(7, 9)),
                        leads(8, 1),
                        leads(9, 5),
                    ],
                ),
            ),
            (
                N2,
                answer(
                    false,
                    &[
                        leads(2, 5),
                        follows(3, 2),
                        ReplicaSummary {
                            live: false,
                            ..leads(4, 6)
                        },
                        changing(leads(9, 4)),
                    ],
                ),
            ),
            (N4, answer(false, &[follows(3, 2), leads(5, 7)])),
            (
                N5,
                answer(
                    true,
                    &[ReplicaSummary {
                        quarantined: true,
                        live: false,
                        ..follows(6, 2)
                    }],
                ),
            ),
            (N6, answer(false, &[leads(2, 99), follows(3, 2)])),
        ]
        .into();
        let node = |draining, reseeded, silent| NodeView {
            draining,
            reseeded,
            silent,
        };
        let range = |voters: &[ServerId], leftovers: &[ServerId], leader| RangeView {
            voters: voters.iter().copied().collect(),
            leftovers: leftovers.iter().copied().collect(),
            leader,
            live: true,
            pending: None,
        };
        let pending = |pending, range| RangeView {
            pending: Some(pending),
            ..range
        };
        let expected = View {
            nodes: [
                (N1, node(false, false, false)),
                (N2, node(false, false, false)),
                (N3, node(false, false, true)),
                (N4, node(true, false, false)),
                (N5, node(false, true, false)),
            ]
            .into(),
            ranges: [
                (RangeId(2), range(&on_123, &[], Some(N2))),
                (
                    RangeId(3),
                    pending(Pending::Change, range(&on_123, &[N4], Some(N1))),
                ),
                (
                    RangeId(4),
                    RangeView {
                        live: false,
                        ..range(&on_123, &[], Some(N2))
                    },
                ),
                (RangeId(5), range(&on_123, &[N4], None)),
                (
                    RangeId(6),
                    pending(Pending::HandOver, range(&[N1, N2, N5], &[], Some(N1))),
                ),
                (RangeId(7), range(&on_123, &[], None)),
                (RangeId(9), range(&on_123, &[], Some(N1))),
            ]
            .into(),
            given_up: BTreeSet::new(),
            left_alone: BTreeSet::new(),
        };
        for heals in [false, true] {
            assert_eq!(View::of(&nodes, &meta, &answers, heals), expected);
        }
    }

    fn next(view: &View) -> Vec<Action> {
        checked(view, &Settings::default())
    }

    #[test]
    fn a_step_fills_the_free_slots_from_the_fullest_node_to_the_emptiest() {
        // Nodes 1 to 3 have the same eight replicas, so node 1 comes first, and then the others in
        // turn. A range that the node leads would need a hand-over: it goes last. No range is
        // moved twice, and the leaders are evened out in the same step.
        let view = led(5, 6, |id| if id < 5 { N1 } else { N2 });
        assert_eq!(
            next(&view),
            [
                moves(5, N1, N4),
                moves(2, N2, N5),
                moves(3, N3, N4),
                moves(6, N1, N5),
                hands(4, N1, N3),
            ]
        );
    }

    #[test]
    fn what_is_in_flight_counts_as_done_and_against_the_cap() {
        let mut view = led(4, 6, |_| N1);
        let under_way = |view: &mut View, id, pending| {
            change(view, id, |range| range.pending = Some(pending));
        };
        under_way(&mut view, 2, Pending::Move { from: N2, to: N4 });
        under_way(&mut view, 3, Pending::Change);
        under_way(&mut view, 4, Pending::Transfer { to: N2 });
        // This is about the cap alone, so one node may take part in all four.
        let next = |view: &View| {
            let settings = Settings {
                per_node: 4,
                ..Settings::default()
            };
            checked(view, &settings)
        };
        // Two slots are free. Node 2 has given one already, so node 1 and node 3 have more.
        // Range 2, 3 and 4 have something under way. Node 1 leads what is left: the hand-over
        // that its move needs takes the step's only transfer, and the slot.
        assert_eq!(next(&view), [hands(5, N1, N3), moves(6, N3, N4)]);
        under_way(&mut view, 5, Pending::Change);
        under_way(&mut view, 6, Pending::Change);
        // Four are in flight, so no move begins. The leaders are evened out all the same.
        assert_eq!(next(&view), [hands(7, N1, N3)]);
    }

    /// Six user ranges, led by nodes 3, 1 and 2 in turn, on a cluster of `nodes`.
    fn in_turn(nodes: u64) -> View {
        led(nodes, 6, |id| [N1, N2, N3][id as usize % 3])
    }

    /// Puts something under way for a range.
    fn under_way(view: &mut View, id: u64, pending: Pending) {
        change(view, id, |range| range.pending = Some(pending));
    }

    /// Node 4 receives two replicas and gets no third, whether both have begun before the step or
    /// in it, although two slots are free. Node 5, if there is one, gets them.
    // D-265
    #[test]
    fn a_node_that_receives_two_replicas_gets_no_third() {
        let lead = hands(6, N1, N2);
        let two = [moves(2, N1, N4), moves(3, N2, N4), lead];
        assert_eq!(next(&in_turn(4)), two);
        let to_4 = |mut view: View| {
            under_way(&mut view, 2, Pending::Move { from: N1, to: N4 });
            under_way(&mut view, 3, Pending::Move { from: N2, to: N4 });
            view
        };
        assert_eq!(next(&to_4(in_turn(4))), [lead]);
        let others = [moves(4, N3, N5), moves(5, N1, N5), lead];
        assert_eq!(next(&to_4(in_turn(5))), others);
    }

    /// Node 2 leads two ranges whose changes an operator asked for: nobody told the rebalancer
    /// where they go. Range 4, which node 2 leads too, is passed over for the next one on node 1.
    // D-265
    #[test]
    fn a_leader_with_two_changes_in_flight_sends_no_third() {
        let mut view = led(5, 6, |id| if id < 5 { N2 } else { N3 });
        under_way(&mut view, 2, Pending::Change);
        let first = |view: &View| next(view).first().copied();
        assert_eq!(first(&view), Some(moves(3, N1, N4)), "with one change");
        under_way(&mut view, 3, Pending::Change);
        assert_eq!(next(&view), [moves(5, N1, N4), moves(6, N2, N5)]);
    }

    /// Node 3 leads every user range and node 4 is the only empty one. After two moves both are
    /// full, and the other two slots stay free. With a fifth node a range that node 3 leaves itself
    /// is handed over, because the node that will send it has a place.
    // D-265
    #[test]
    fn a_full_leader_and_a_full_destination_leave_slots_free() {
        let hand_over = hands(4, N3, N2);
        let four = [moves(2, N1, N4), moves(3, N2, N4), hand_over];
        assert_eq!(next(&led(4, 6, |_| N3)), four);
        let five = [moves(2, N1, N4), moves(3, N2, N5), hand_over];
        assert_eq!(next(&led(5, 6, |_| N3)), five);
    }

    /// Node 3 is to go and leads range 2. Node 1 is the only one that can lead it instead. With two
    /// changes in flight it is not handed the range, which it could not send on. The range waits then:
    /// it is not taken for the balance.
    // D-265
    #[test]
    fn a_full_node_is_not_handed_a_range_that_it_would_send() {
        let mut view = led(4, 3, |id| if id == 2 { N3 } else { N1 });
        node(&mut view, N2).silent = true;
        node(&mut view, N3).draining = true;
        under_way(&mut view, 3, Pending::Change);
        assert_eq!(next(&view), [hands(2, N3, N1)]);
        under_way(&mut view, 4, Pending::Change);
        assert_eq!(next(&view), []);
    }

    /// Nobody is known to lead range 2 while it moves. It counts for node 4 all the same.
    // D-265
    #[test]
    fn a_move_without_a_known_leader_counts_for_its_destination() {
        let mut view = in_turn(4);
        under_way(&mut view, 2, Pending::Move { from: N1, to: N4 });
        change(&mut view, 2, |range| range.leader = None);
        assert_eq!(next(&view), [moves(3, N2, N4), hands(6, N1, N3)]);
    }

    /// Two moves to node 5 were given up, and nobody hears the leaders of ranges 2 and 3, so node 5 is
    /// full for as long as that lasts. Node 3 is to go, or it lost its store. Two slots are free. Range
    /// 7 leaves node 3 for node 4 and does not wait for node 5, which will have one replica fewer.
    ///
    /// It waits while one of the two moves is not given up, since that one ends soon. The balance
    /// waits in any case (`a_node_with_its_share_gets_nothing_in_the_place_of_a_full_one`).
    // D-277
    #[test]
    fn two_moves_that_hang_hold_up_no_replica_that_has_to_go() {
        let off_node_3 = |has_to_go: fn(&mut NodeView), given_up: &[u64]| {
            let mut view = led(5, 6, |_| N1);
            for (id, from) in [(2, N1), (3, N2)] {
                change(&mut view, id, |range| range.leader = None);
                under_way(&mut view, id, Pending::Move { from, to: N5 });
            }
            for id in 4..7 {
                change(&mut view, id, |range| {
                    range.voters = BTreeSet::from([N1, N2, N4]);
                });
            }
            view.given_up = given_up.iter().copied().map(RangeId).collect();
            has_to_go(node(&mut view, N3));
            let mut step = next(&view);
            step.retain(|action| matches!(action, Action::Move { from, .. } if *from == N3));
            step
        };
        for has_to_go in [(|node| node.draining = true) as fn(&mut NodeView), |node| {
            node.reseeded = true
        }] {
            assert_eq!(off_node_3(has_to_go, &[2, 3]), [moves(7, N3, N4)]);
            assert_eq!(off_node_3(has_to_go, &[2]), []);
            assert_eq!(off_node_3(has_to_go, &[]), []);
        }
    }

    /// Node 4 has a new engine and holds nothing. Each replica that comes to it stands on a rebuilt store, so the node
    /// is out of use until that one is told, two steps later. Where such a store votes again the policy brings it its
    /// share, takes none of it back, and rests. A policy that empties a node for what it now says goes back and forth:
    /// it takes away what the balance brought, and does not come to rest.
    // D-316: a rebuilt node is not emptied where its stores vote again.
    #[test]
    fn a_rebuilt_node_gets_its_share_and_keeps_it_where_its_stores_vote_again() {
        let walk = |heals| {
            let settings = Settings {
                heals,
                ..Settings::default()
            };
            let mut view = led(4, 8, |_| N1);
            // The steps until the last of node 4's replicas is told, and what came and went there.
            let (mut untold, mut came, mut left, mut rested) = (0, 0, 0, 0);
            for _ in 0..200 {
                node(&mut view, N4).reseeded = untold > 0;
                untold = usize::saturating_sub(untold, 1);
                let actions = step(&view, &settings);
                rested = if actions.is_empty() { rested + 1 } else { 0 };
                for action in actions {
                    match action {
                        Action::Move { range, from, to } => {
                            came += usize::from(to == N4);
                            left += usize::from(from == N4);
                            untold = if to == N4 { 2 } else { untold };
                            change(&mut view, range.get(), |range| {
                                range.voters.remove(&from);
                                range.voters.insert(to);
                            });
                        }
                        Action::Transfer { range, to, .. } => {
                            change(&mut view, range.get(), |range| range.leader = Some(to));
                        }
                    }
                }
            }
            (came, left, rested > 100)
        };
        let (came, left, rests) = walk(true);
        assert!(
            came > 2 && left == 0 && rests,
            "came {came}, left {left}, rests {rests}"
        );
        let (came, left, rests) = walk(false);
        assert!(
            came > 20 && left > 20 && !rests,
            "came {came}, left {left}, rests {rests}"
        );
    }

    /// A node with a replica that has not been told is given nothing, and no leader, and what it has stays. Once all are
    /// told it is a node like any other.
    // D-316
    #[test]
    fn a_node_with_a_replica_that_is_not_told_is_given_nothing_and_keeps_what_it_has() {
        let settings = Settings {
            heals: true,
            ..Settings::default()
        };
        let mut view = led(4, 6, |_| N1);
        node(&mut view, N3).reseeded = true;
        let to_or_from_3 = |action: &Action| match action {
            Action::Move { from, to, .. } => *from == N3 || *to == N3,
            Action::Transfer { to, .. } => *to == N3,
        };
        let begun = step(&view, &settings);
        assert!(
            !begun.is_empty() && !begun.iter().any(to_or_from_3),
            "{begun:?}"
        );
        let emptied = step(&view, &Settings::default());
        assert!(
            emptied.iter().any(to_or_from_3),
            "without the rule: {emptied:?}"
        );
    }

    /// Node 2 lost its store. By meta's word it votes on six ranges, as nodes 1 and 3 do, and these two vote on six more
    /// with node 4. Node 1 leads them all. Node 2 says that its engine was rebuilt, and names the replicas that are back,
    /// each with whether it waits for its word. It gets no lead and no replica before all six are back and told,
    /// whichever of them is the last one. Then it gets its share of both. The others get theirs in each case.
    // D-316: what a rebuilt node does not name has not come back to it.
    #[test]
    fn a_rebuilt_node_is_given_nothing_before_each_of_its_replicas_is_back_and_told() {
        let settings = Settings {
            heals: true,
            ..Settings::default()
        };
        // How much a step gives to node 2 and to the others: leads where no replica may move, and then replicas, with
        // the hand-over that comes before a leader's own.
        let given = |since: [Since; 6]| {
            let mut view = led(4, 10, |_| N1);
            for id in 6..12 {
                change(&mut view, id, |range| {
                    range.voters = BTreeSet::from([N1, N3, N4]);
                });
            }
            let since = (0..6).map(RangeId).zip(since).collect();
            view.nodes = as_the_nodes_say(&view, &[(N2, since)].into(), settings.heals);
            let of = |settings: Settings| {
                let begun = step(&view, &settings).into_iter();
                let to = begun.map(|action| match action {
                    Action::Move { to, .. } | Action::Transfer { to, .. } => to,
                });
                let (to_2, to_others): (Vec<_>, Vec<_>) = to.partition(|to| *to == N2);
                (to_2.len(), to_others.len())
            };
            let leads = of(Settings {
                moves: 0,
                ..settings
            });
            let replicas = of(Settings {
                leaders: false,
                ..settings
            });
            (leads, replicas)
        };
        let nothing = |what: &str, since: [Since; 6]| {
            let (leads, replicas) = given(since);
            assert!(
                leads.0 == 0 && replicas.0 == 0,
                "{what}, and node 2 is given {} leads and {} replicas",
                leads.0,
                replicas.0
            );
            assert!(leads.1 > 0 && replicas.1 > 0, "{what}, and nobody is given");
        };
        let (gone, waits, told) = (Since::Gone, Since::Waits, Since::Told);
        nothing("it names none", [gone; 6]);
        nothing("some are back", [told, told, waits, waits, gone, gone]);
        for last in 0..6 {
            let but = |state| {
                let mut since = [told; 6];
                since[last] = state;
                since
            };
            nothing("one is not back", but(gone));
            nothing("one is not told", but(waits));
        }
        let (leads, replicas) = given([told; 6]);
        assert!(
            leads.0 > 0 && replicas.0 > 0,
            "all are back and told, and node 2 is given {} leads and {} replicas",
            leads.0,
            replicas.0
        );
    }

    /// Node 3 lost its store, and range 7 waits for node 4, the emptiest of those that can take it,
    /// which is full. Two slots are free and node 5 has room. Nothing is evened out meanwhile. A node
    /// that is to go holds no other range back in the same place.
    ///
    /// Range 7 does not wait, and the balance goes on, where no node can take it, and where its leader
    /// has two moves that were given up.
    // D-277
    #[test]
    fn while_a_quarantined_replica_waits_nothing_less_urgent_begins() {
        let on = |voters: [ServerId; 3]| BTreeSet::from(voters);
        let begun = |view: &View| {
            let mut step = next(view);
            step.retain(|action| matches!(action, Action::Move { .. }));
            step
        };
        let mut view = led(5, 7, |id| if id < 4 { N2 } else { N1 });
        for id in [2, 3] {
            under_way(&mut view, id, Pending::Move { from: N3, to: N4 });
        }
        for id in 4..7 {
            change(&mut view, id, |range| range.voters = on([N1, N2, N5]));
        }
        change(&mut view, 8, |range| range.voters = on([N1, N2, N4]));
        let mut drains = view.clone();
        node(&mut drains, N3).draining = true;
        assert_eq!(begun(&drains), [moves(8, N2, N5)]);
        node(&mut view, N3).reseeded = true;
        assert_eq!(begun(&view), []);
        let mut one_hangs = view.clone();
        one_hangs.given_up = [RangeId(2)].into();
        assert_eq!(begun(&one_hangs), [], "node 4 has room when range 3's ends");
        let mut nowhere = view.clone();
        change(&mut nowhere, 7, |range| {
            range.leftovers = BTreeSet::from([N4, N5])
        });
        assert_eq!(begun(&nowhere), [moves(8, N2, N5)]);
        change(&mut view, 7, |range| range.leader = Some(N2));
        view.given_up = [2, 3].map(RangeId).into();
        assert_eq!(begun(&view), [moves(8, N2, N5)]);
    }

    /// Forty-five replicas on five nodes. Node 5 has the fewest and is full, node 4 has its share
    /// of nine, and nodes 1 to 3 have more. Nothing goes to node 4, which would only have to give
    /// it to node 5 later. With one fewer it gets that one and no other.
    // D-265
    #[test]
    fn a_node_with_its_share_gets_nothing_in_the_place_of_a_full_one() {
        let on_4 = |last: u64| {
            let mut view = led(5, 13, |id| [N2, N3, N1][id as usize % 3]);
            for id in 2..=last {
                change(&mut view, id, |range| {
                    range.voters.remove(&[N1, N2, N3][id as usize % 3]);
                    range.voters.insert(N4);
                });
            }
            for id in [13, 14] {
                under_way(&mut view, id, Pending::Move { from: N2, to: N5 });
            }
            view
        };
        let settings = Settings {
            leaders: false,
            ..Settings::default()
        };
        let view = on_4(10);
        assert_eq!(loads(&view)[&N4].0, 9);
        assert_eq!(checked(&view, &settings), []);
        let view = on_4(9);
        assert_eq!(loads(&view)[&N4].0, 8);
        assert_eq!(checked(&view, &settings), [moves(10, N1, N4)]);
    }

    #[test]
    fn a_leader_hands_over_before_its_own_replica_goes() {
        let mut view = led(5, 1, |_| N3);
        node(&mut view, N3).draining = true;
        assert_eq!(
            next(&view),
            [hands(2, N3, N2)],
            "node 1 leads ranges 0 and 1"
        );
        change(&mut view, 2, |range| range.leader = Some(N2));
        assert_eq!(next(&view), [moves(2, N3, N4)]);
    }

    /// Node 1 leads every range and has the most replicas, node 2 is silent and node 3 is to go. Node 1
    /// is full, so nothing is taken off node 3 now, and the balance is next. It begins no move for
    /// which node 3 would have to lead, and takes the range that node 5 can lead, which has nothing on
    /// node 3.
    ///
    /// Where node 1 has to go itself node 3 may lead. No step asks for that today, since the replica
    /// that does not lead goes first.
    // D-277
    #[test]
    fn a_move_for_the_balance_has_no_node_that_is_to_go_lead() {
        let mut view = led(5, 5, |_| N1);
        node(&mut view, N2).silent = true;
        node(&mut view, N3).draining = true;
        for (id, to) in [(5, N4), (6, N5)] {
            under_way(&mut view, id, Pending::Move { from: N3, to });
        }
        assert_eq!(next(&view), [], "only node 3 could lead, and it is to go");
        change(&mut view, 3, |range| {
            range.voters = BTreeSet::from([N1, N2, N5]);
        });
        assert_eq!(next(&view), [hands(3, N1, N5)]);
        node(&mut view, N1).draining = true;
        let plan = Plan::new(&view, &Settings::default());
        assert_eq!(
            plan.heir(&view.ranges[&RangeId(2)], N1),
            Some(N3),
            "node 1 has to go, and nobody else is awake"
        );
    }

    /// Node 3 has a replica of ranges 2 and 3 to give away, and range 3's cannot go in this step. The
    /// balance does not take another one of that range instead. It takes range 4, which has nothing on
    /// node 3.
    ///
    /// First node 3 is to go. It leads both ranges, and a step asks for one hand-over. Then it lost its
    /// store, and neither can go. The balance begins beside such a replica where the range's leader
    /// hangs: node 2 leads both, and two moves that it sends were given up.
    // D-277
    #[test]
    fn a_range_that_has_a_replica_to_give_away_is_not_taken_for_the_balance() {
        let settings = Settings {
            leaders: false,
            ..Settings::default()
        };
        let mut view = led(5, 3, |id| if id < 4 { N3 } else { N2 });
        change(&mut view, 4, |range| {
            range.voters = BTreeSet::from([N1, N2, N5]);
        });
        node(&mut view, N3).draining = true;
        let step = [hands(2, N3, N2), moves(4, N1, N4)];
        assert_eq!(checked(&view, &settings), step);

        let mut view = led(5, 5, |id| if id == 4 { N1 } else { N2 });
        change(&mut view, 4, |range| {
            range.voters = BTreeSet::from([N1, N2, N4]);
        });
        for id in [5, 6] {
            under_way(&mut view, id, Pending::Move { from: N3, to: N4 });
        }
        view.given_up = [5, 6].map(RangeId).into();
        node(&mut view, N3).reseeded = true;
        assert_eq!(checked(&view, &settings), [moves(4, N2, N5)]);
    }

    #[test]
    fn quarantined_replicas_go_first_then_drains_and_then_the_balance() {
        let mut view = led(6, 8, |_| N1);
        let on = |voters: [ServerId; 3]| BTreeSet::from(voters);
        // Nodes 2 and 5 lost their stores and node 3 is to go. Range 9 has two quarantined
        // replicas, range 8 has one, range 7 is on the node that is to go.
        for id in 2..7 {
            change(&mut view, id, |range| range.voters = on([N1, N4, N6]));
        }
        change(&mut view, 7, |range| range.voters = on([N1, N3, N4]));
        change(&mut view, 8, |range| range.voters = on([N1, N4, N5]));
        change(&mut view, 9, |range| range.voters = on([N1, N2, N5]));
        node(&mut view, N2).reseeded = true;
        node(&mut view, N5).reseeded = true;
        node(&mut view, N3).draining = true;
        // All of them have one leader and one destination, which would be full with two.
        let only = |moves| Settings {
            moves,
            per_node: 3,
            leaders: false,
            ..Settings::default()
        };
        let first = [moves(9, N2, N6), moves(8, N5, N6), moves(7, N3, N6)];
        for most in 0..=3 {
            assert_eq!(checked(&view, &only(most)), first[..most]);
        }
    }

    #[test]
    fn a_range_that_is_left_alone_holds_up_no_other() {
        // Ranges 2 to 5 are on nodes 1 to 3. Only range 5 may be touched: range 2 is frozen, 3 has
        // no leader, 4 has a change in flight, and ranges 0 and 1 stay where they are.
        let mut view = led(4, 4, |_| N1);
        change(&mut view, 2, |range| range.live = false);
        change(&mut view, 3, |range| range.leader = None);
        change(&mut view, 4, |range| range.pending = Some(Pending::Change));
        assert_eq!(next(&view), [hands(5, N1, N2)]);
        // Where no transfer is to be had, the next two nodes have the move.
        let none = Settings {
            transfers: 0,
            ..Settings::default()
        };
        assert_eq!(checked(&view, &none), [moves(5, N2, N4)]);
        change(&mut view, 5, |range| range.pending = Some(Pending::Change));
        assert_eq!(next(&view), [], "nothing is left to touch");
    }

    #[test]
    fn a_range_with_one_voter_holds_up_no_other() {
        // Node 1 is alone on range 2, so nobody can take the lead from it, and that range cannot
        // begin. Range 3 can, and it is next.
        let mut view = led(4, 2, |_| N1);
        change(&mut view, 2, |range| range.voters = [N1].into());
        assert_eq!(next(&view), [hands(3, N1, N2)]);
    }

    #[test]
    fn two_transfers_of_one_step_go_to_two_nodes() {
        // Nodes 2 and 3 lead nothing. The first transfer counts at once, so the second goes to the
        // other one.
        let view = led(3, 8, |_| N1);
        let two = Settings {
            transfers: 2,
            ..Settings::default()
        };
        assert_eq!(checked(&view, &two), [hands(2, N1, N2), hands(3, N1, N3)]);
    }

    #[test]
    fn no_replica_goes_where_the_range_is_or_where_it_cannot_stay() {
        // Node 4 has a leftover of the range, node 5 lost its store and node 6 is to go.
        let mut view = led(6, 1, |_| N2);
        change(&mut view, 2, |range| {
            range.leftovers.insert(N4);
        });
        node(&mut view, N5).reseeded = true;
        node(&mut view, N6).draining = true;
        assert_eq!(next(&view), []);
        node(&mut view, N6).draining = false;
        assert_eq!(next(&view), [moves(2, N1, N6)]);
    }

    /// A node that gives no answer gets no leader and no replica, and nothing is evened out with
    /// it. A node that is to go is emptied although it is silent.
    // D-257
    #[test]
    fn a_silent_node_is_given_nothing_and_only_a_drain_takes_from_it() {
        // Every range is led by node 1: node 2 leads the fewest, then node 3.
        let mut view = led(3, 6, |_| N1);
        node(&mut view, N2).silent = true;
        assert_eq!(next(&view), [hands(2, N1, N3)]);
        node(&mut view, N3).silent = true;
        assert!(next(&view).is_empty());
        // Node 1 is to go: its leaders go to the one node that answers, and to no silent one.
        let mut view = led(4, 6, |_| N1);
        node(&mut view, N1).draining = true;
        node(&mut view, N2).silent = true;
        assert_eq!(next(&view).first(), Some(&hands(2, N1, N3)));
        // A node that is to go and is silent still loses its replicas, and gets none.
        let mut view = led(4, 6, |_| N1);
        node(&mut view, N3).draining = true;
        node(&mut view, N3).silent = true;
        assert!(next(&view).contains(&moves(2, N3, N4)));
        let mut view = led(4, 6, |_| N1);
        node(&mut view, N4).silent = true;
        assert!(
            next(&view)
                .iter()
                .all(|action| !matches!(action, Action::Move { to: N4, .. }))
        );
        // The replicas beside the one on a silent node are evened out all the same. Such a node can
        // be gone for good before an operator takes it out.
        let mut view = led(5, 6, |_| N1);
        node(&mut view, N3).silent = true;
        let to_empty = |action: &Action| matches!(action, Action::Move { to: N4 | N5, .. });
        assert!(next(&view).iter().any(to_empty));
    }

    #[test]
    fn a_difference_of_one_is_rest() {
        // Node 1 leads five ranges, 0 and 1 included, node 2 leads two and node 3 leads three.
        let mut view = led(3, 8, |id| [N1, N2, N3][id as usize % 3]);
        assert_eq!(next(&view), [hands(3, N1, N2)]);
        change(&mut view, 3, |range| range.leader = Some(N2));
        assert_eq!(next(&view), []);
    }

    /// Four nodes that lead three, two, two and one of eight ranges. Node 1 leads the most, 0 and 1
    /// included, and node 4 votes on nothing that node 1 leads. It votes on range 3, which node 2
    /// leads, and on range 7, which it leads itself.
    fn two_apart_with_a_node_between() -> View {
        let leaders = [N1, N2, N2, N3, N3, N4];
        let mut view = led(4, 6, |id| leaders[id as usize - 2]);
        change(&mut view, 3, |range| range.voters = [N1, N2, N4].into());
        change(&mut view, 7, |range| range.voters = [N1, N3, N4].into());
        view
    }

    /// The next step with no move of a replica in it, so that only the leaders are evened out.
    fn next_of_leaders(view: &View) -> Vec<Action> {
        let settings = Settings {
            moves: 0,
            ..Settings::default()
        };
        checked(view, &settings)
    }

    #[test]
    fn a_leader_goes_through_a_node_between_where_no_range_goes_straight() {
        let mut view = two_apart_with_a_node_between();
        assert_eq!(next_of_leaders(&view), [hands(2, N1, N2)]);
        // It counts as done while it is under way, so the next step asks for the rest of the way.
        under_way(&mut view, 2, Pending::Transfer { to: N2 });
        assert_eq!(next_of_leaders(&view), [hands(3, N2, N4)]);
        change(&mut view, 2, |range| {
            range.leader = Some(N2);
            range.pending = None;
        });
        assert_eq!(next_of_leaders(&view), [hands(3, N2, N4)]);
        change(&mut view, 3, |range| range.leader = Some(N4));
        assert_eq!(next_of_leaders(&view), []);
    }

    /// Two nodes stand between node 1, which leads ranges 0 to 2, and node 4, which leads range 9
    /// alone: node 2 and then node 3. The way through node 5 is one hand-over longer.
    #[test]
    fn a_leader_goes_the_shortest_way_through_two_nodes() {
        let leaders = [N1, N2, N2, N3, N3, N5, N5, N4];
        let mut view = led(5, 8, |id| leaders[id as usize - 2]);
        for id in [2, 7, 8] {
            change(&mut view, id, |range| range.voters = [N1, N2, N5].into());
        }
        for id in [6, 9] {
            change(&mut view, id, |range| range.voters = [N1, N3, N4].into());
        }
        for (range, from, to) in [(2, N1, N2), (3, N2, N3), (6, N3, N4)] {
            assert_eq!(next_of_leaders(&view), [hands(range, from, to)]);
            change(&mut view, range, |range| range.leader = Some(to));
        }
        assert_eq!(next_of_leaders(&view), []);
    }

    /// Nothing helps where the emptier node votes on no range but its own, and a node that nothing
    /// may go to is no node between.
    #[test]
    fn a_leader_stays_where_no_way_leads_to_the_emptier_node() {
        let mut view = two_apart_with_a_node_between();
        node(&mut view, N2).silent = true;
        assert_eq!(next_of_leaders(&view), []);
        let mut view = two_apart_with_a_node_between();
        change(&mut view, 3, |range| range.voters = [N1, N2, N3].into());
        assert_eq!(next_of_leaders(&view), []);
    }

    /// A longer way is not taken while a move is under way, or a change whose ends nobody knows,
    /// nor in a step that begins a move. It is once the replicas rest. A straight hand-over waits
    /// for none of that.
    // D-265
    #[test]
    fn a_leader_goes_through_a_node_between_only_while_no_replica_moves() {
        for pending in [Pending::Move { from: N3, to: N4 }, Pending::Change] {
            let mut view = two_apart_with_a_node_between();
            under_way(&mut view, 4, pending);
            assert_eq!(next_of_leaders(&view), [], "{pending:?}");
            let mut straight = view.clone();
            change(&mut straight, 2, |range| {
                range.voters = [N1, N2, N4].into();
            });
            assert_eq!(next_of_leaders(&straight), [hands(2, N1, N4)]);
            change(&mut view, 4, |range| range.pending = None);
            assert_eq!(next_of_leaders(&view), [hands(2, N1, N2)]);
        }
        let begins = next(&two_apart_with_a_node_between());
        assert_eq!(begins, [moves(4, N1, N4), moves(5, N1, N4)]);
    }

    /// Every order of steps, ends, failures, crashes, lost stores, freezes, additions and removals
    /// that the small clusters below allow. Each step keeps every rule, and each run ends.
    #[test]
    fn a_small_cluster_comes_to_rest_whatever_the_order_of_events() {
        let settings = Settings {
            moves: 2,
            ..Settings::default()
        };
        let none = Events::default();
        let cases = [
            (
                "add, crash",
                4,
                2,
                Events {
                    adds: 1,
                    crashes: 1,
                    ..none
                },
            ),
            (
                "add, failure",
                4,
                2,
                Events {
                    adds: 1,
                    failures: 1,
                    ..none
                },
            ),
            (
                "drain, crash",
                5,
                2,
                Events {
                    drains: 1,
                    crashes: 1,
                    ..none
                },
            ),
            (
                "loss, freeze",
                5,
                2,
                Events {
                    losses: 1,
                    freezes: 1,
                    ..none
                },
            ),
            (
                "loss, drain, failure",
                6,
                1,
                Events {
                    losses: 1,
                    drains: 1,
                    failures: 1,
                    ..none
                },
            ),
            ("three ranges, add", 4, 3, Events { adds: 1, ..none }),
        ];
        for (what, nodes, user, events) in cases {
            // With two moves for one node the cap is met first. With one it is the other way round.
            for per_node in [2, 1] {
                let settings = Settings {
                    per_node,
                    ..settings
                };
                let states = every_order(as_splits_leave_it(nodes, user), events, &settings);
                println!("{what}, {per_node} for one node: {states} states");
            }
        }
    }

    /// The same where the stores that are built after a loss vote again: nothing leaves such a node for it, and nothing
    /// goes there before each replica that it had is back and told. Each one that a move brings there keeps it out of
    /// use until that one is told as well. The policy comes to rest all the same.
    // D-316
    #[test]
    fn a_small_cluster_whose_rebuilt_stores_vote_again_comes_to_rest_whatever_the_order_of_events()
    {
        let settings = Settings {
            heals: true,
            ..Settings::default()
        };
        let none = Events::default();
        let events = |losses, adds, drains, failures| Events {
            losses,
            adds,
            drains,
            failures,
            ..none
        };
        let cases = [
            ("two losses", 4, 2, events(2, 0, 0, 0)),
            ("loss, add", 4, 2, events(1, 1, 0, 0)),
            ("loss, drain, failure", 5, 1, events(1, 0, 1, 1)),
        ];
        for (what, nodes, user, events) in cases {
            let states = every_order(as_splits_leave_it(nodes, user), events, &settings);
            println!("{what}, and the stores vote again: {states} states");
        }
    }

    /// The same for leaders that have to go through a node between. First with no replica to move:
    /// a hand-over that fails, a node that crashes, and a range that is frozen on the way. Then
    /// with replicas that move, in every order in which the moves and the hand-overs end.
    // D-265
    #[test]
    fn leaders_that_go_through_a_node_between_come_to_rest_whatever_the_order_of_events() {
        let settings = Settings {
            moves: 0,
            ..Settings::default()
        };
        let events = Events {
            failures: 1,
            crashes: 1,
            freezes: 1,
            ..Events::default()
        };
        let states = every_order(two_apart_with_a_node_between(), events, &settings);
        println!("a node between: {states} states");
        let (none, settings) = (Events::default(), Settings::default());
        let states = every_order(two_apart_with_a_node_between(), none, &settings);
        println!("a node between, and replicas that move: {states} states");
    }

    /// The ten nodes and the thousand ranges of SPEC §4's second exit criterion, with moves that
    /// all go well: what an added and a removed node cost.
    ///
    /// Node 5 has 273 replicas when it is to go. With two moves for a node two moves more are
    /// begun: node 1 gives one replica to node 7 and one to node 9. Both are needed. The last 13
    /// ranges on node 5 vote on nodes 7 and 9 too, so none of them can go there. With the replicas
    /// of node 5 alone, those two would rest with 299 and the other eight with 301.
    ///
    /// Which ranges are the last depends on who leads what when node 5 is to go: those that it leads
    /// wait for a hand-over each, and a step asks for one. So these numbers change with the rule that
    /// evens out leaders. With straight hand-overs alone the ten nodes before it rest with 99 to 101
    /// leaders and not with 100 or 101. Then node 9 alone is two short, and 274 moves are begun.
    /// The cap alone costs a move more as well, where node 8 goes. It is two at most for each of
    /// nodes 4 to 11, with one to four moves for a node.
    #[test]
    fn a_thousand_ranges_with_moves_that_all_go_well() {
        for per_node in 1..=Settings::default().moves {
            let settings = Settings {
                per_node,
                ..Settings::default()
            };
            let mut run = Run::new(as_splits_leave_it(10, 1000), settings, IDEAL, 0);
            let phase = |run: &mut Run, what: &str| {
                let before = run.begun;
                let ticks = run.rest();
                let cost = (run.begun.0 - before.0, run.begun.1 - before.1);
                println!(
                    "{what}, {per_node} for a node: {} moves, {} transfers, {ticks} steps",
                    cost.0, cost.1
                );
                cost
            };
            phase(&mut run, "ten nodes from three");
            run.add();
            assert_eq!(phase(&mut run, "an eleventh node").0, 273);
            for to_go in 4..=11 {
                let mut run = Run::new(run.view.clone(), settings, IDEAL, 0);
                let (held, _) = loads(&run.view)[&ServerId(to_go)];
                run.remove(to_go);
                let cost = phase(&mut run, &format!("node {to_go} is to go"));
                assert!(
                    (held..=held + 2).contains(&cost.0),
                    "node {to_go} had {held} replicas and cost {} moves",
                    cost.0
                );
                assert_eq!(loads(&run.view)[&ServerId(to_go)], (0, 0));
                match (to_go, per_node) {
                    (5, 2) => assert_eq!((held, cost), (273, (275, 155))),
                    // The cap alone.
                    (5, 4) => assert_eq!((held, cost), (273, (273, 146))),
                    (8, 4) => assert_eq!((held, cost.0), (274, 275)),
                    _ => {}
                }
            }
        }
    }

    /// The balance and a drain have work at the same time: a node joins a cluster at rest as another one
    /// is to go, or a node is to go while every range is still on the three that splits left it on. A
    /// range then makes as many moves as it has voters at the end that it had not before. So no replica
    /// goes twice, none comes back, and the nodes come to rest as evenly as ever.
    ///
    /// Where the balance took ranges that had a replica to give away, 35 of these 528 runs made one move
    /// too many. Each came to rest with the same loads as here.
    // D-277
    #[test]
    fn the_balance_beside_a_drain_moves_no_replica_twice() {
        let new = |view| Run::new(view, Settings::default(), IDEAL, 0);
        let costs_what_it_needs = |mut run: Run, go: u64, what: &str| {
            let voters = |run: &Run| {
                let ranges = run.view.ranges.values();
                ranges.map(|range| range.voters.clone()).collect::<Vec<_>>()
            };
            let (before, begun) = (voters(&run), run.begun.0);
            run.remove(go);
            run.rest();
            let after = voters(&run);
            let both = before.iter().zip(&after);
            let needed: usize = both
                .map(|(before, after)| after.difference(before).count())
                .sum();
            let moves = run.begun.0 - begun;
            assert_eq!(moves, needed, "{what}, node {go} is to go");
        };
        for user in 1..=24 {
            for go in 1..=4 {
                let what = format!("{user} ranges after their splits, and an empty node");
                costs_what_it_needs(new(as_splits_leave_it(4, user)), go, &what);
            }
            for nodes in 3..=6 {
                let mut rested = new(as_splits_leave_it(nodes, user));
                rested.rest();
                for go in 1..=nodes {
                    let mut run = new(rested.view.clone());
                    run.add();
                    let what = format!("{user} ranges on {nodes} nodes at rest, and one joins");
                    costs_what_it_needs(run, go, &what);
                }
            }
        }
    }

    /// The same with moves that last, fail and are given up, and a node that crashes on the way:
    /// its leaders go elsewhere and the policy brings them back.
    #[test]
    fn a_thousand_ranges_come_to_rest_under_faults() {
        for seed in 0..4 {
            let mut run = Run::new(
                as_splits_leave_it(10, 1000),
                Settings::default(),
                FAULTY,
                seed,
            );
            run.rest();
            run.add();
            for _ in 0..50 {
                run.go_on();
            }
            run.crash(4, 40);
            let added = run.rest();
            run.remove(5);
            for _ in 0..50 {
                run.go_on();
            }
            run.crash(6, 40);
            println!(
                "seed {seed}: at rest {added} and {} ticks after the crashes",
                run.rest()
            );
            assert_eq!(loads(&run.view)[&N5], (0, 0));
        }
    }
}

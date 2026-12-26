//! What the rebalancer does next, as a function of what it knows (SHARD.md §7; Q30, Q42).
//!
//! [`step`] takes a [`View`] of the cluster and says which moves and which leader transfers
//! begin now. It keeps nothing between two calls, reads no clock and draws nothing, so one
//! view has one answer. The task that builds the view and carries the answer out is a later
//! slice's, and nothing calls this module yet.
//!
//! A step counts what is under way as done. It fills the free move slots in this order: ranges
//! with two quarantined replicas, ranges with one, nodes that are to go, and then replicas from
//! the fullest node to the emptiest. After that it evens out the leaders. It rests when no
//! range that it may touch has work of these kinds left.
// D-NNN

use std::collections::{BTreeMap, BTreeSet};

use ananke_raft::ServerId;

use crate::range::RangeId;

#[cfg(test)]
pub(crate) mod model;
#[cfg(test)]
mod rr1;
#[cfg(test)]
mod rr1b;

pub(crate) static BREAK: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
pub(crate) fn broken(n: u32) -> bool {
    BREAK.load(std::sync::atomic::Ordering::Relaxed) == n
}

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
    pub reseeded: bool,
}

impl NodeView {
    /// Whether replicas and leaders may go to this node. Loads are evened out over these.
    const fn usable(self) -> bool {
        !self.draining && !self.reseeded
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
    /// Its leader has a change in flight whose two ends the rebalancer does not know. It counts
    /// against the cap as a move does.
    Change,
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

/// What the rebalancer knows of the cluster.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct View {
    /// Every registered node, those that are to go included.
    pub nodes: BTreeMap<ServerId, NodeView>,
    /// Every range, ranges 0 and 1 included. They count towards their nodes' loads, and they
    /// are never moved and never handed over (Q9).
    pub ranges: BTreeMap<RangeId, RangeView>,
}

/// The policy's parameters (Q42). [`Settings::default`] has the values that Phase 3 starts with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Settings {
    /// How many moves may be in flight at once, across the cluster (Q30).
    pub moves: usize,
    /// How many leader transfers one step asks for, a hand-over before a move included.
    pub transfers: usize,
    /// Whether leaders are evened out. `false` is SHARD.md §10's `RebalancerIgnoresLeaders`, a
    /// broken policy: it evens out replicas only, and leaders stay where splits put them.
    pub leaders: bool,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            moves: 4,
            transfers: 1,
            leaders: true,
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
    let mut plan = Plan::new(view, settings);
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
    /// How many more transfers may be asked for.
    transfers: usize,
    actions: Vec<Action>,
}

impl<'a> Plan<'a> {
    fn new(view: &'a View, settings: &Settings) -> Self {
        let mut replicas: BTreeMap<_, _> = view.nodes.keys().map(|node| (*node, 0)).collect();
        let mut leaders = replicas.clone();
        let mut in_flight = 0;
        for (id, range) in &view.ranges {
            if broken(9) && id.is_system() {
                continue;
            }
            for voter in &range.voters {
                count(&mut replicas, *voter);
            }
            if let Some(Pending::Move { from, to }) = range.pending {
                shift(&mut replicas, from, to);
            }
            let leads = match range.pending {
                Some(Pending::Transfer { to }) if !broken(1) => Some(to),
                _ => range.leader,
            };
            if let Some(leader) = leads {
                count(&mut leaders, leader);
            }
            in_flight += usize::from(matches!(
                range.pending,
                Some(Pending::Move { .. } | Pending::Change)
            ));
        }
        Self {
            view,
            replicas,
            leaders,
            taken: BTreeSet::new(),
            slots: settings.moves.saturating_sub(in_flight),
            transfers: settings.transfers,
            actions: Vec::new(),
        }
    }

    /// The ranges that may be acted on, by id: none of ranges 0 and 1, none that is merging or
    /// frozen, none with something under way, and none whose leader is unknown.
    fn free(&self) -> impl Iterator<Item = (RangeId, &'a RangeView, ServerId)> {
        let view = self.view;
        view.ranges.iter().filter_map(|(id, range)| {
            let leader = range.leader?;
            let free = !id.is_system()
                && range.live
                && range.pending.is_none()
                && !self.taken.contains(id);
            free.then_some((*id, range, leader))
        })
    }

    /// Begins the next move in the order of the work. `false` if there is none.
    fn next_move(&mut self) -> bool {
        self.clear(2, |node| node.reseeded)
            || (broken(8) && self.clear(1, |node| node.draining))
            || self.clear(1, |node| node.reseeded)
            || self.clear(1, |node| node.draining)
            || self.even_replicas()
    }

    /// Takes a replica off a node that `leaves` names, for the first range with at least `least`
    /// replicas on such nodes.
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
                .min_by_key(|node| (*node == leader && !broken(4), *node))?;
            let to = self.emptiest_without(range)?;
            self.can_begin(range, leader, from)
                .then_some((id, range, leader, from, to))
        });
        self.begin(found)
    }

    /// Takes a replica from a fuller node to an emptier one. It takes the two that are furthest
    /// apart. Where they have no range for it, the next two are asked, so a range that is left
    /// alone holds up no other.
    fn even_replicas(&mut self) -> bool {
        let found = self
            .apart(&self.replicas)
            .into_iter()
            .find_map(|(from, to)| {
                let (id, range, leader) = self
                    .free()
                    .filter(|(_, range, _)| range.voters.contains(&from) && !holds(range, to))
                    .filter(|(_, range, leader)| !broken(100) || self.can_begin(range, *leader, from))
                    // One that `from` does not lead goes first: it needs no hand-over.
                    .min_by_key(|(id, _, leader)| (*leader == from, *id))?;
                self.can_begin(range, leader, from)
                    .then_some((id, range, leader, from, to))
            });
        self.begin(found)
    }

    /// Hands the leadership of one range from a node that leads more to one that leads fewer and
    /// votes on the range. `false` if there is no such range.
    fn even_leaders(&mut self) -> bool {
        let found = self
            .apart(&self.leaders)
            .into_iter()
            .take(if broken(6) { 1 } else { usize::MAX })
            .find_map(|(from, to)| {
                self.free()
                    .find(|(_, range, leader)| *leader == from && range.voters.contains(&to))
                    .map(|(id, ..)| (id, from, to))
            });
        let Some((id, from, to)) = found else {
            return false;
        };
        self.transfer(id, from, to);
        true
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

    /// The usable node with the fewest replicas that has nothing of `range`.
    fn emptiest_without(&self, range: &RangeView) -> Option<ServerId> {
        let nodes = self.view.nodes.iter();
        nodes
            .filter(|(id, node)| node.usable() && !holds(range, **id))
            .min_by_key(|(id, _)| (self.replicas.get(id).copied(), **id))
            .map(|(id, _)| *id)
    }

    /// Who leads `range` once `from`, which leads it now, has handed over: the voter that leads the
    /// fewest. A quarantined one cannot lead, and one on a node that is to go comes last.
    fn heir(&self, range: &RangeView, from: ServerId) -> Option<ServerId> {
        let others = range.voters.iter().filter(|voter| **voter != from);
        others
            .filter_map(|voter| Some((*voter, self.view.nodes.get(voter)?)))
            .filter(|(_, node)| !node.reseeded || broken(3))
            .min_by_key(|(id, node)| (node.draining && !broken(2), self.leaders.get(id).copied(), *id))
            .map(|(id, _)| id)
    }

    /// Whether `from`'s replica can go: it does not lead, or it can hand over in this step.
    fn can_begin(&self, range: &RangeView, leader: ServerId, from: ServerId) -> bool {
        leader != from || (self.transfers > 0 && self.heir(range, from).is_some())
    }

    /// Begins a move. Where the replica that is to go leads its range, only the hand-over begins:
    /// a leader that leaves would stand down once it is out, and nobody would lead until the
    /// others had elected one. The hand-over takes the slot in this step, and a later step finds
    /// the range again.
    fn begin(
        &mut self,
        found: Option<(RangeId, &'a RangeView, ServerId, ServerId, ServerId)>,
    ) -> bool {
        let Some((range, seen, leader, from, to)) = found else {
            return false;
        };
        if leader != from {
            self.actions.push(Action::Move { range, from, to });
            self.taken.insert(range);
        } else if let Some(heir) = self.heir(seen, from) {
            self.transfer(range, from, heir);
        }
        self.slots = self.slots.saturating_sub(usize::from(!(broken(7) && leader == from)));
        shift(&mut self.replicas, from, to);
        true
    }

    fn transfer(&mut self, range: RangeId, from: ServerId, to: ServerId) {
        self.actions.push(Action::Transfer { range, from, to });
        self.taken.insert(range);
        self.transfers = self.transfers.saturating_sub(1);
        if !broken(5) {
            shift(&mut self.leaders, from, to);
        }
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

/// One goes from `from` to `to`.
fn shift(loads: &mut BTreeMap<ServerId, usize>, from: ServerId, to: ServerId) {
    if let Some(load) = loads.get_mut(&from) {
        *load = load.saturating_sub(1);
    }
    count(loads, to);
}

#[cfg(test)]
pub(crate) mod tests {
    use super::model::{
        Events, FAULTY, IDEAL, Run, as_splits_leave_it, checked, every_order, loads,
    };
    use super::*;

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

    fn next(view: &View) -> Vec<Action> {
        checked(view, &Settings::default())
    }

    #[test]
    pub(crate) fn a_step_fills_the_free_slots_from_the_fullest_node_to_the_emptiest() {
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
    pub(crate) fn what_is_in_flight_counts_as_done_and_against_the_cap() {
        let mut view = led(4, 6, |_| N1);
        let under_way = |view: &mut View, id, pending| {
            change(view, id, |range| range.pending = Some(pending));
        };
        under_way(&mut view, 2, Pending::Move { from: N2, to: N4 });
        under_way(&mut view, 3, Pending::Change);
        under_way(&mut view, 4, Pending::Transfer { to: N2 });
        // Two slots are free. Node 2 has given one already, so node 1 and node 3 have more.
        // Range 2, 3 and 4 have something under way. Node 1 leads what is left: the hand-over
        // that its move needs takes the step's only transfer, and the slot.
        assert_eq!(next(&view), [hands(5, N1, N3), moves(6, N3, N4)]);
        under_way(&mut view, 5, Pending::Change);
        under_way(&mut view, 6, Pending::Change);
        // Four are in flight, so no move begins. The leaders are evened out all the same.
        assert_eq!(next(&view), [hands(7, N1, N3)]);
    }

    #[test]
    pub(crate) fn a_leader_hands_over_before_its_own_replica_goes() {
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

    #[test]
    pub(crate) fn quarantined_replicas_go_first_then_drains_and_then_the_balance() {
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
        let only = |moves| Settings {
            moves,
            leaders: false,
            ..Settings::default()
        };
        let first = [moves(9, N2, N6), moves(8, N5, N6), moves(7, N3, N6)];
        for most in 0..=3 {
            assert_eq!(checked(&view, &only(most)), first[..most]);
        }
    }

    #[test]
    pub(crate) fn a_range_that_is_left_alone_holds_up_no_other() {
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
    pub(crate) fn no_replica_goes_where_the_range_is_or_where_it_cannot_stay() {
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

    #[test]
    pub(crate) fn a_difference_of_one_is_rest() {
        // Node 1 leads five ranges, 0 and 1 included, node 2 leads two and node 3 leads three.
        let mut view = led(3, 8, |id| [N1, N2, N3][id as usize % 3]);
        assert_eq!(next(&view), [hands(3, N1, N2)]);
        change(&mut view, 3, |range| range.leader = Some(N2));
        assert_eq!(next(&view), []);
    }

    /// Every order of steps, ends, failures, crashes, lost stores, freezes, additions and removals
    /// that the small clusters below allow. Each step keeps every rule, and each run ends.
    #[test]
    pub(crate) fn a_small_cluster_comes_to_rest_whatever_the_order_of_events() {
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
            let states = every_order(as_splits_leave_it(nodes, user), events, &settings);
            println!("{what}: {states} states");
        }
    }

    /// The ten nodes and the thousand ranges of SPEC §4's second exit criterion, with moves that
    /// all go well: what an added and a removed node cost.
    #[test]
    pub(crate) fn a_thousand_ranges_with_moves_that_all_go_well() {
        let mut run = Run::new(as_splits_leave_it(10, 1000), Settings::default(), IDEAL, 0);
        let phase = |run: &mut Run, what: &str| {
            let before = run.begun;
            let ticks = run.rest();
            let cost = (run.begun.0 - before.0, run.begun.1 - before.1);
            println!(
                "{what}: {} moves, {} transfers, {ticks} steps",
                cost.0, cost.1
            );
            cost
        };
        phase(&mut run, "ten nodes from three");
        run.add();
        assert_eq!(phase(&mut run, "an eleventh node").0, 273);
        run.remove(5);
        assert_eq!(phase(&mut run, "node 5 is to go").0, 273);
        assert_eq!(loads(&run.view)[&N5], (0, 0));
    }

    /// The same with moves that last, fail and are given up, and a node that crashes on the way:
    /// its leaders go elsewhere and the policy brings them back.
    #[test]
    pub(crate) fn a_thousand_ranges_come_to_rest_under_faults() {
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

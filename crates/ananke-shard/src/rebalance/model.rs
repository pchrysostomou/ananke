//! A model of a cluster under the rebalancer's policy: what a move, a hand-over, a crash and a
//! lost store do to the [`View`] that the policy reads. The tests of [`super`] run it in two
//! ways. [`every_order`] takes a small cluster through every order of events. [`Run`] takes a
//! cluster of any size through time, with moves that last, fail and are given up. It writes the
//! records that the nodes of such a cluster would trace, for the check of the balance.
// D-241
// D-242: the trace.

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::sim::{Sim, SimConfig, SimEnv, TraceRecord};
use ananke_env::{
    Environment, Instant, NodeId, RangeCause, RangeRemovedCause, RangeState, Rng, TraceEvent,
};
use ananke_raft::ServerId;
use bytes::Bytes;

use super::{APART, Action, NodeView, Pending, RangeView, Settings, View, step};
use crate::descriptor::RangeDescriptor;
use crate::range::RangeId;
use crate::registry::NodeRecord;
use crate::summary::{NodeSummary, ReplicaSummary};

/// The nodes that ranges 0 and 1 stay on.
pub(crate) const BOOTSTRAP: u64 = 3;

/// How long a tick of a [`Run`] is in its trace.
pub(crate) const TICK: u64 = 1_000_000;

fn node(id: u64) -> ServerId {
    ServerId(id)
}

fn node_id(id: ServerId) -> NodeId {
    NodeId::new(u32::try_from(id.0).expect("few nodes"))
}

/// `nodes` nodes, and `user` ranges beside ranges 0 and 1. All of them are on the three bootstrap
/// nodes, and node 1 leads them all, as splits leave it (Q21).
pub(crate) fn as_splits_leave_it(nodes: u64, user: u64) -> View {
    let range = RangeView {
        voters: (1..=BOOTSTRAP).map(node).collect(),
        leftovers: BTreeSet::new(),
        leader: Some(node(1)),
        live: true,
        pending: None,
    };
    View {
        nodes: (1..=nodes)
            .map(|id| (node(id), NodeView::default()))
            .collect(),
        ranges: (0..user + 2)
            .map(|id| (RangeId(id), range.clone()))
            .collect(),
        given_up: BTreeSet::new(),
        left_alone: BTreeSet::new(),
    }
}

/// How many replicas and how many leaders each node has: its votes, as the policy counts them.
pub(crate) fn loads(view: &View) -> BTreeMap<ServerId, (usize, usize)> {
    let load = |id: &ServerId| {
        let ranges = view.ranges.values();
        let votes = ranges
            .clone()
            .filter(|range| range.voters.contains(id))
            .count();
        let leads = ranges.filter(|range| range.leader == Some(*id)).count();
        (*id, (votes, leads))
    };
    view.nodes.keys().map(load).collect()
}

fn holds(range: &RangeView, id: ServerId) -> bool {
    range.voters.contains(&id) || range.leftovers.contains(&id)
}

/// What has become of a replica since its node lost its store.
// D-316
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Since {
    /// It has not come back, and the node does not name it.
    Gone,
    /// It is back on the rebuilt store, and waits for the word that it votes again.
    Waits,
    /// It has been told.
    Told,
}

/// Of each node whose engine was built after a loss, the replicas that it has or had.
// D-316
pub(crate) type Rebuilt = BTreeMap<ServerId, BTreeMap<RangeId, Since>>;

/// What the policy knows of the nodes of `view`, whose voters are meta's. Each node answers as a real one does. One in
/// `rebuilt` says for good that its engine was rebuilt. It names the replicas that are back, and of each whether it
/// waits. [`View::of`] makes of that what it makes of a real answer, so a fault there is one here.
// D-316
pub(crate) fn as_the_nodes_say(
    view: &View,
    rebuilt: &Rebuilt,
    heals: bool,
) -> BTreeMap<ServerId, NodeView> {
    let record = |node: &NodeView| NodeRecord {
        address: ([127, 0, 0, 1], 7000).into(),
        draining: node.draining,
        changes: 1,
        store: None,
    };
    let described = |(id, range): (&RangeId, &RangeView)| RangeDescriptor {
        range: *id,
        start: Bytes::new(),
        end: Bytes::new(),
        generation: 1,
        voters: range.voters.iter().copied().collect(),
        state: RangeState::Live,
        since: 0,
    };
    let answer = |id: &ServerId| {
        let since = rebuilt.get(id);
        let held = view.ranges.iter().filter(|(_, range)| holds(range, *id));
        let named = held.filter_map(|(range, _)| {
            let since = since.map_or(Since::Told, |since| since[range]);
            (since != Since::Gone).then(|| ReplicaSummary {
                range: *range,
                term: 1,
                generation: 1,
                leads: false,
                quarantined: since == Since::Waits,
                changing: false,
                swaps: None,
                handing_over: false,
                live: true,
            })
        });
        NodeSummary {
            reseeded: since.is_some(),
            replicas: named.collect(),
        }
    };
    let nodes = view.nodes.iter();
    let records = nodes.map(|(id, node)| (*id, record(node))).collect();
    let ranges: Vec<_> = view.ranges.iter().map(described).collect();
    let answers = view.nodes.keys().map(|id| (*id, answer(id))).collect();
    View::of(&records, &ranges, &answers, heals).nodes
}

/// The policy's next step, with every rule that a single step has to keep asked of it.
pub(crate) fn checked(view: &View, settings: &Settings) -> Vec<Action> {
    let actions = step(view, settings);
    for (id, range) in &view.ranges {
        let votes = |leader| range.voters.contains(&leader);
        assert!(
            range.leader.is_none_or(votes),
            "{id}'s leader does not vote"
        );
    }
    let changing =
        |range: &&RangeView| matches!(range.pending, Some(Pending::Move { .. } | Pending::Change));
    let in_flight = view.ranges.values().filter(changing).count();
    // The moves that each node takes part in: it leads the range or gets the replica.
    let mut busy: BTreeMap<ServerId, usize> = BTreeMap::new();
    for range in view.ranges.values().filter(changing) {
        let to = match range.pending {
            Some(Pending::Move { to, .. }) => Some(to),
            _ => None,
        };
        for node in range.leader.into_iter().chain(to).collect::<BTreeSet<_>>() {
            *busy.entry(node).or_default() += 1;
        }
    }
    let mut touched = BTreeSet::new();
    let mut begun = 0;
    let mut transfers = 0;
    for action in &actions {
        let (Action::Move { range: id, .. } | Action::Transfer { range: id, .. }) = *action;
        let range = &view.ranges[&id];
        assert!(touched.insert(id), "{id} is acted on twice in one step");
        assert_eq!(range.pending, None, "{id} has something under way");
        assert!(id.get() > 1, "{id} is a system range");
        assert!(range.live, "{id} is merging or frozen");
        match *action {
            Action::Move { from, to, .. } => {
                begun += 1;
                let target = view.nodes[&to];
                assert!(range.voters.contains(&from), "{from} does not vote on {id}");
                assert!(!holds(range, to), "node {to} already has {id}");
                assert!(!target.reseeded, "node {to} lost its store");
                assert!(!target.draining, "node {to} is to go");
                assert_ne!(range.leader, Some(from), "{id}'s leader is moved");
                assert_ne!(range.leader, None, "{id} has no leader to ask");
                // What leaves a node that stays goes for the balance.
                let goes = |node: &ServerId| {
                    let node = view.nodes.get(node).copied().unwrap_or_default();
                    let of_a_loss = settings.quarantine && node.reseeded && !settings.heals;
                    (settings.drains && node.draining) || of_a_loss
                };
                assert!(
                    goes(&from) || !range.voters.iter().any(goes),
                    "{id} goes from node {from}, which stays, and has a replica to give away"
                );
                for node in range.leader.into_iter().chain([to]) {
                    let has = busy.entry(node).or_default();
                    *has += 1;
                    assert!(
                        *has <= settings.per_node,
                        "node {node} takes part in {has} moves with {id}'s"
                    );
                }
            }
            Action::Transfer { from, to, .. } => {
                transfers += 1;
                assert_eq!(range.leader, Some(from), "{from} does not lead {id}");
                assert!(from != to && range.voters.contains(&to), "{id} to {to}");
                assert!(!view.nodes[&to].reseeded, "node {to} lost its store");
                // Nobody who stays gives the lead to a node that would have to hand it on.
                let [by, heir] = [from, to].map(|node| view.nodes[&node]);
                assert!(
                    !settings.drains
                        || !heir.draining
                        || by.draining
                        || by.reseeded && !settings.heals,
                    "node {to} is to go and gets the lead of {id} from node {from}, which stays"
                );
            }
        }
    }
    // A quarantined replica that waits for room holds back what is less urgent: a range with two of
    // them every other, and a range with one all but those (SHARD.md §7, Q33).
    let mut hung: BTreeMap<ServerId, usize> = BTreeMap::new();
    for (_, range) in view
        .ranges
        .iter()
        .filter(|(id, range)| view.given_up.contains(id) && changing(range))
    {
        let to = match range.pending {
            Some(Pending::Move { to, .. }) => Some(to),
            _ => None,
        };
        for node in range.leader.into_iter().chain(to).collect::<BTreeSet<_>>() {
            *hung.entry(node).or_default() += 1;
        }
    }
    let hangs = |node: &ServerId| hung.get(node).is_some_and(|has| *has >= settings.per_node);
    // D-316: where the rebuilt stores vote again nothing has to leave such a node, so nothing waits.
    let lost = |node: &ServerId| {
        let reseeded = view.nodes.get(node).is_some_and(|node| node.reseeded);
        reseeded && !settings.heals
    };
    let quarantined = |range: &RangeView| range.voters.iter().filter(|node| lost(node)).count();
    let waits = |id: &RangeId, range: &RangeView| {
        let mut nodes = view.nodes.iter();
        let left_alone = range.pending == Some(Pending::HandOver) && view.left_alone.contains(id);
        id.get() > 1
            && range.live
            && (range.pending.is_none() || left_alone)
            && !touched.contains(id)
            && range.leader.is_some_and(|leader| !hangs(&leader))
            && nodes.any(|(to, node)| {
                let stays = !node.reseeded && !node.draining && !node.silent;
                stays && !holds(range, *to) && !hangs(to)
            })
    };
    for action in &actions {
        let Action::Move {
            range: id, from, ..
        } = *action
        else {
            continue;
        };
        let has = if lost(&from) {
            quarantined(&view.ranges[&id])
        } else {
            0
        };
        for (other, range) in &view.ranges {
            assert!(
                quarantined(range) <= has || !waits(other, range),
                "{id} goes from node {from} while {other} waits"
            );
        }
    }
    assert!(
        begun == 0 || in_flight + begun <= settings.moves,
        "{in_flight} moves in flight and {begun} more, over the cap of {}",
        settings.moves
    );
    assert!(transfers <= settings.transfers, "{transfers} transfers");
    actions
}

/// Asserts that a view at which the policy rests has nothing left to do. It looks at each move, if
/// the policy may move anything, and at each transfer that the rules allow, and none may help.
pub(crate) fn assert_nothing_left(view: &View, settings: &Settings) {
    let loads = loads(view);
    if settings.moves > 0 {
        assert_no_replica_left(view, &loads, settings);
    }
    assert_no_leader_left(view, &loads);
}

/// Asserts that no way of hand-overs leads from a node to one that leads two ranges fewer. A range
/// goes from its leader to another of its voters, which may hand one of its own on.
// D-265
fn assert_no_leader_left(view: &View, loads: &BTreeMap<ServerId, (usize, usize)>) {
    let usable = |id: &ServerId| !view.nodes[id].draining && !view.nodes[id].reseeded;
    let ranges = view.ranges.iter();
    let handed: Vec<&RangeView> = ranges
        .filter(|(id, range)| range.live && id.get() > 1)
        .map(|(_, range)| range)
        .collect();
    for from in view.nodes.keys().filter(|id| usable(id)) {
        let mut reached = BTreeSet::from([*from]);
        loop {
            let on: BTreeSet<ServerId> = handed
                .iter()
                .filter(|range| range.leader.is_some_and(|id| reached.contains(&id)))
                .flat_map(|range| range.voters.iter().copied())
                .filter(usable)
                .collect();
            if on.is_subset(&reached) {
                break;
            }
            reached.extend(on);
        }
        for to in &reached {
            assert!(
                loads[from].1 < loads[to].1 + APART,
                "at rest, a leader could go from node {from} to node {to}: {loads:?}"
            );
        }
    }
}

fn assert_no_replica_left(
    view: &View,
    loads: &BTreeMap<ServerId, (usize, usize)>,
    settings: &Settings,
) {
    for (id, range) in &view.ranges {
        let (Some(_), true, true) = (range.leader, range.live, id.get() > 1) else {
            continue;
        };
        for (to, target) in &view.nodes {
            if target.draining || target.reseeded {
                continue;
            }
            for from in &range.voters {
                let source = view.nodes[from];
                if holds(range, *to) {
                    continue;
                }
                assert!(
                    (!source.reseeded || settings.heals) && !source.draining,
                    "at rest, {id} is still on node {from} and could go to node {to}"
                );
                // D-316: a node that waits for the word of a replica gives nothing away for the balance
                // either. The word is one of the events, so the state behind it is judged as well.
                let waits = settings.heals && source.reseeded;
                assert!(
                    waits || loads[from].0 < loads[to].0 + APART,
                    "at rest, {id} could go from node {from} to node {to}: {loads:?}, and node {from} is {source:?}"
                );
            }
        }
    }
}

/// Puts a step's actions under way.
fn put_under_way(view: &mut View, actions: &[Action]) {
    for action in actions {
        let (id, pending) = match *action {
            Action::Move { range, from, to } => (range, Pending::Move { from, to }),
            Action::Transfer { range, to, .. } => (range, Pending::Transfer { to }),
        };
        range_of(view, id).pending = Some(pending);
    }
}

fn range_of(view: &mut View, id: RangeId) -> &mut RangeView {
    view.ranges.get_mut(&id).expect("the range is there")
}

/// Ends what is under way for `id`: `well`, or given up. The replica that a move removed stays
/// on its node until it is deleted. A move that is given up can leave a `learner` behind.
fn end(view: &mut View, id: RangeId, well: bool, learner: bool) {
    // A replica on a store that a re-seed built stands for no election.
    let lost = view.nodes.iter().filter(|(_, node)| node.reseeded);
    let lost: BTreeSet<ServerId> = lost.map(|(id, _)| *id).collect();
    let range = range_of(view, id);
    match range.pending.take() {
        Some(Pending::Move { from, to }) if well => {
            range.voters.remove(&from);
            range.voters.insert(to);
            range.leftovers.insert(from);
            // One that was elected during its move stands down as it ends.
            if range.leader == Some(from) {
                range.leader = range.voters.difference(&lost).next().copied();
            }
        }
        Some(Pending::Move { to, .. }) if learner => {
            range.leftovers.insert(to);
        }
        Some(Pending::Transfer { to }) if well && !lost.contains(&to) => range.leader = Some(to),
        _ => {}
    }
}

/// The voters that can lead `range` when `gone` does not.
fn electable(view: &View, id: RangeId, gone: ServerId) -> Vec<ServerId> {
    let voters = view.ranges[&id].voters.iter().copied();
    voters
        .filter(|voter| *voter != gone && !view.nodes[voter].reseeded)
        .collect()
}

/// The ranges that `gone` leads.
fn led_by(view: &View, gone: ServerId) -> Vec<RangeId> {
    let ranges = view.ranges.iter();
    ranges
        .filter(|(_, range)| range.leader == Some(gone))
        .map(|(id, _)| *id)
        .collect()
}

/// How many more events of each kind the small cluster may meet.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Events {
    /// What is under way fails.
    pub(crate) failures: u8,
    /// A node crashes: other voters lead its ranges. It comes back with its replicas.
    pub(crate) crashes: u8,
    /// One more node is registered.
    pub(crate) adds: u8,
    /// Node 4 is to go.
    pub(crate) drains: u8,
    /// Node 1 or node 4 loses its store. Other voters lead its ranges.
    pub(crate) losses: u8,
    /// Range 2 is frozen for a while, by a merge.
    pub(crate) freezes: u8,
}

#[derive(Clone, Debug)]
struct Small {
    /// The cluster as it is. Of a node it says that its store was rebuilt for as long as one of its replicas is not
    /// back or not told, and for good where no such store votes again. The policy goes by what the nodes say of
    /// themselves ([`Small::seen`]), and is judged by this.
    view: View,
    left: Events,
    /// The nodes whose engine was built after a loss. Where their stores vote again, the replicas come back in the order
    /// of their ranges' numbers, and are told in that order. One that a move brings there is not told at first.
    // D-316
    rebuilt: Rebuilt,
}

impl Small {
    /// The view that the policy gets.
    // D-316
    fn seen(&self, heals: bool) -> View {
        let mut seen = self.view.clone();
        if !self.rebuilt.is_empty() {
            seen.nodes = as_the_nodes_say(&self.view, &self.rebuilt, heals);
        }
        seen
    }

    /// `gone` loses its store. Where such stores vote again none of its replicas is there before its leader brings it
    /// back. Where they do not, all of them count as back, and no word ever comes.
    // D-316
    fn loses(&mut self, gone: ServerId, heals: bool) {
        let mut since = BTreeMap::new();
        for (id, range) in &mut self.view.ranges {
            if heals {
                range.leftovers.remove(&gone);
            }
            if holds(range, gone) {
                since.insert(*id, if heals { Since::Gone } else { Since::Waits });
            }
        }
        self.rebuilt.insert(gone, since);
    }

    /// The move of `id` from one node to another has ended. What it left on a rebuilt node `to` waits for its word. A
    /// replica that had not come back to `from` leaves nothing there.
    // D-316
    fn moved(&mut self, id: RangeId, from: ServerId, to: ServerId) {
        let range = self.view.ranges.get_mut(&id).expect("the range is there");
        if let Some(since) = self.rebuilt.get_mut(&to)
            && holds(range, to)
        {
            since.insert(id, Since::Waits);
        }
        if let Some(since) = self.rebuilt.get_mut(&from)
            && since.get(&id) == Some(&Since::Gone)
            && !range.voters.contains(&from)
        {
            range.leftovers.remove(&from);
            since.remove(&id);
        }
    }

    /// The state in a few bytes.
    fn key(&self) -> Vec<u8> {
        let bits = |nodes: &BTreeSet<ServerId>| nodes.iter().map(|id| 1_u8 << id.0).sum::<u8>();
        let byte = |id: ServerId| u8::try_from(id.0).expect("few nodes");
        let mut key = vec![
            self.left.failures,
            self.left.crashes,
            self.left.adds,
            self.left.drains,
            self.left.losses,
            self.left.freezes,
        ];
        for (id, node) in &self.view.nodes {
            let rebuilt = u8::from(self.rebuilt.contains_key(id));
            key.push(u8::from(node.draining) + 2 * u8::from(node.reseeded) + 4 * rebuilt);
            for range in self.view.ranges.keys().filter(|_| rebuilt == 1) {
                let since = self.rebuilt[id].get(range);
                key.push(since.map_or(3, |since| *since as u8));
            }
        }
        for range in self.view.ranges.values() {
            key.extend([bits(&range.voters), bits(&range.leftovers)]);
            key.push(range.leader.map_or(0, byte) + 16 * u8::from(range.live));
            key.push(match range.pending {
                None => 0,
                Some(Pending::Move { from, to }) => 1 + 2 * (byte(from) + 8 * byte(to)),
                Some(Pending::Transfer { to }) => 128 + byte(to),
                Some(Pending::HandOver) => 254,
                Some(Pending::Change) => 255,
            });
        }
        key
    }

    /// The states after one more event, whatever it is.
    fn next(&self, settings: &Settings) -> Vec<Self> {
        let mut next = Vec::new();
        let mut then = |change: &dyn Fn(&mut Self)| {
            let mut state = self.clone();
            change(&mut state);
            for (id, since) in &state.rebuilt {
                let well = settings.heals && since.values().all(|it| *it == Since::Told);
                state.view.nodes.entry(*id).or_default().reseeded = !well;
            }
            next.push(state);
        };
        let actions = checked(&self.seen(settings.heals), settings);
        // D-316: the policy goes by what the nodes say, and the node that gets something has to be well.
        for action in &actions {
            let (Action::Move { to, .. } | Action::Transfer { to, .. }) = action;
            assert!(
                !self.view.nodes[to].reseeded,
                "node {to} gets something before all of its replicas are back and told: {action:?}, {:?}",
                self.rebuilt.get(to)
            );
        }
        if actions.is_empty() {
            if self
                .view
                .ranges
                .values()
                .all(|range| range.pending.is_none())
            {
                assert_nothing_left(&self.view, settings);
            }
        } else {
            then(&|state| put_under_way(&mut state.view, &actions));
        }
        for (id, range) in &self.view.ranges {
            if range.pending.is_some() {
                then(&|state| {
                    end(&mut state.view, *id, true, false);
                    if let Some(Pending::Move { from, to }) = range.pending {
                        state.moved(*id, from, to);
                    }
                });
                if self.left.failures > 0 {
                    for learner in [false, true] {
                        then(&|state| {
                            state.left.failures -= 1;
                            end(&mut state.view, *id, false, learner);
                            if let Some(Pending::Move { from, to }) = range.pending {
                                state.moved(*id, from, to);
                            }
                        });
                    }
                }
            }
            for left in &range.leftovers {
                then(&|state| {
                    range_of(&mut state.view, *id).leftovers.remove(left);
                    if let Some(since) = state.rebuilt.get_mut(left) {
                        since.remove(id);
                    }
                });
            }
            if !range.live {
                then(&|state| range_of(&mut state.view, *id).live = true);
            }
        }
        // D-316: the leader of a range brings the next replica of a rebuilt node back, or tells the next one. It does
        // neither for a node that is no voter of the range. What such a node has of it goes as it is deleted.
        for (node, since) in self.rebuilt.iter().filter(|_| settings.heals) {
            for (was, is) in [(Since::Gone, Since::Waits), (Since::Waits, Since::Told)] {
                let cared_for = |id: &RangeId| {
                    let range = &self.view.ranges[id];
                    range.leader.is_some() && range.voters.contains(node)
                };
                let mut those = since.iter().filter(|(id, it)| **it == was && cared_for(id));
                if let Some((id, _)) = those.next() {
                    then(&|state| {
                        let since = state.rebuilt.get_mut(node).expect("a rebuilt node");
                        since.insert(*id, is);
                    });
                }
            }
        }
        let fall = |state: &mut Self, gone: ServerId, last: bool| {
            for id in led_by(&state.view, gone) {
                let others = electable(&state.view, id, gone);
                let heir = if last { others.last() } else { others.first() };
                range_of(&mut state.view, id).leader = heir.copied();
            }
        };
        for last in [false, true] {
            if self.left.crashes > 0 {
                for gone in self.view.nodes.keys() {
                    then(&|state| {
                        state.left.crashes -= 1;
                        fall(state, *gone, last);
                    });
                }
            }
            if self.left.losses > 0 {
                for gone in [node(1), node(4)] {
                    then(&|state| {
                        state.left.losses -= 1;
                        state.view.nodes.entry(gone).or_default().reseeded = true;
                        state.loses(gone, settings.heals);
                        fall(state, gone, last);
                    });
                }
            }
        }
        if self.left.adds > 0 {
            then(&|state| {
                state.left.adds -= 1;
                let id = node(state.view.nodes.len() as u64 + 1);
                state.view.nodes.insert(id, NodeView::default());
            });
        }
        if self.left.drains > 0 {
            then(&|state| {
                state.left.drains -= 1;
                state.view.nodes.entry(node(4)).or_default().draining = true;
            });
        }
        if self.left.freezes > 0 {
            then(&|state| {
                state.left.freezes -= 1;
                range_of(&mut state.view, RangeId(2)).live = false;
            });
        }
        next
    }
}

/// Takes `view` through every order in which steps of the policy, ends of what is under way and
/// `events` can come, and says how many states there were. Each step keeps the rules of
/// [`checked`]. Each state in which the policy rests has nothing left to do. And no state comes
/// back: there are finitely many, so every run comes to rest.
pub(crate) fn every_order(view: View, events: Events, settings: &Settings) -> usize {
    // D-316: a node that `view` has as rebuilt has its replicas, and none of them is told.
    let waits = |id: ServerId| {
        let held = view.ranges.iter().filter(|(_, range)| holds(range, id));
        held.map(|(range, _)| (*range, Since::Waits)).collect()
    };
    let lost = view.nodes.iter().filter(|(_, node)| node.reseeded);
    let rebuilt = lost.map(|(id, _)| (*id, waits(*id))).collect();
    let first = Small {
        view,
        left: events,
        rebuilt,
    };
    // Whether a state's successors have all been looked at. One that comes back before that is on
    // the way to itself.
    let mut seen = BTreeMap::from([(first.key(), false)]);
    let mut path = vec![(first.key(), first.next(settings))];
    while let Some((key, next)) = path.last_mut() {
        let Some(state) = next.pop() else {
            seen.insert(std::mem::take(key), true);
            path.pop();
            continue;
        };
        let key = state.key();
        match seen.get(&key) {
            Some(true) => {}
            Some(false) => panic!("the policy never rests: {:?} comes back", state.view),
            None => {
                assert!(seen.len() < 4_000_000, "too many states for a test");
                seen.insert(key.clone(), false);
                let next = state.next(settings);
                path.push((key, next));
            }
        }
    }
    seen.len()
}

/// How a [`Run`]'s moves and transfers go. Times are in ticks, and the policy takes one step a
/// tick.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Pace {
    /// The longest that a move takes. A shorter one is as likely.
    pub(crate) longest: u64,
    /// How many of a hundred moves and transfers fail.
    pub(crate) failing: u64,
}

/// Everything ends well before the next step.
pub(crate) const IDEAL: Pace = Pace {
    longest: 1,
    failing: 0,
};

/// Moves take from one tick to twenty, and one in ten fails.
pub(crate) const FAULTY: Pace = Pace {
    longest: 20,
    failing: 10,
};

/// A cluster going through time under the policy.
pub(crate) struct Run {
    pub(crate) view: View,
    pub(crate) settings: Settings,
    pace: Pace,
    env: SimEnv,
    pub(crate) tick: u64,
    /// When what is under way for a range ends.
    ends: BTreeMap<RangeId, u64>,
    /// The leftovers, each with the tick at which it is deleted.
    deletions: BTreeMap<(RangeId, ServerId), u64>,
    /// The node that is down, and the tick at which it comes back.
    down: Option<(ServerId, u64)>,
    /// How many moves the policy began, and how many transfers it asked for.
    pub(crate) begun: (usize, usize),
    /// The latest term in which each range had a leader.
    terms: BTreeMap<RangeId, u64>,
    /// What the nodes traced, and one record more a tick.
    pub(crate) trace: Vec<TraceRecord>,
}

impl Run {
    pub(crate) fn new(view: View, settings: Settings, pace: Pace, seed: u64) -> Self {
        let mut sim = Sim::new(SimConfig::new(seed));
        let on = sim.add_node();
        let mut run = Self {
            view,
            settings,
            pace,
            env: sim.env(on),
            tick: 0,
            ends: BTreeMap::new(),
            deletions: BTreeMap::new(),
            down: None,
            begun: (0, 0),
            terms: BTreeMap::new(),
            trace: Vec::new(),
        };
        for id in BOOTSTRAP + 1..=run.view.nodes.len() as u64 {
            run.registers(TraceEvent::NodeAdded { node: id });
        }
        for (id, range) in run.view.ranges.clone() {
            for voter in range.voters {
                run.creates(id, voter);
            }
            if let Some(leader) = range.leader {
                run.elect(id, None, leader);
            }
        }
        run
    }

    fn traces(&mut self, on: Option<ServerId>, event: TraceEvent) {
        let at = Instant::from_nanos(self.tick * TICK);
        self.trace.push(TraceRecord {
            at,
            decided: at,
            node: on.map(node_id),
            event,
        });
    }

    /// Every replica of range 0 applies a registration, and each of them traces it.
    fn registers(&mut self, event: TraceEvent) {
        for id in 1..=BOOTSTRAP {
            self.traces(Some(node(id)), event.clone());
        }
    }

    fn creates(&mut self, id: RangeId, on: ServerId) {
        let voters = self.view.ranges[&id].voters.iter();
        let event = TraceEvent::RangeCreated {
            range: id.get(),
            cause: RangeCause::Snapshot,
            parent: None,
            start: Bytes::new(),
            end: Bytes::new(),
            generation: 1,
            voters: voters.map(|voter| voter.0).collect(),
            floor_index: 0,
            floor_term: 0,
            incarnation: 1,
        };
        self.traces(Some(on), event);
    }

    /// A number from 1 to `most`, from the seed.
    fn draw(&self, most: u64) -> u64 {
        1 + self.env.rng().next_u64() % most
    }

    fn is_down(&self, id: ServerId) -> bool {
        self.down.is_some_and(|(down, _)| down == id)
    }

    /// Registers one more node.
    pub(crate) fn add(&mut self) {
        let id = node(self.view.nodes.len() as u64 + 1);
        self.view.nodes.insert(id, NodeView::default());
        self.registers(TraceEvent::NodeAdded { node: id.0 });
    }

    /// An operator asks for `id`'s removal.
    pub(crate) fn remove(&mut self, id: u64) {
        self.view.nodes.entry(node(id)).or_default().draining = true;
        self.registers(TraceEvent::NodeRemoved { node: id });
    }

    /// `id` crashes and is down for `ticks`. For each range that it leads another voter is
    /// elected, whichever comes first.
    pub(crate) fn crash(&mut self, id: u64, ticks: u64) {
        let gone = node(id);
        self.down = Some((gone, self.tick + ticks));
        let crashed = TraceEvent::NodeCrashed {
            node: node_id(gone),
        };
        self.traces(Some(gone), crashed);
        for range in led_by(&self.view, gone) {
            let others = electable(&self.view, range, gone);
            let heir = others[(self.draw(others.len() as u64) - 1) as usize];
            self.elect(range, None, heir);
            // A hand-over that the crashed leader was asked for came to nothing.
            let range = range_of(&mut self.view, range);
            if matches!(range.pending, Some(Pending::Transfer { .. })) {
                range.pending = None;
            }
        }
        let pending = |id: &RangeId| self.view.ranges[id].pending.is_some();
        self.ends.retain(|id, _| pending(id));
    }

    /// `leader` takes office in the range's next term. `before` led it until then and stands
    /// down, or nobody did.
    fn elect(&mut self, id: RangeId, before: Option<ServerId>, leader: ServerId) {
        range_of(&mut self.view, id).leader = Some(leader);
        let term = self.terms.entry(id).or_default();
        *term += 1;
        let (range, term) = (id.get(), *term);
        if let Some(before) = before {
            let event = TraceEvent::RaftTerm {
                server: before.0,
                range,
                term,
                role: "follower",
                received: None,
            };
            self.traces(Some(before), event);
        }
        let event = TraceEvent::RaftLeader {
            server: leader.0,
            range,
            term,
            last_index: term,
        };
        self.traces(Some(leader), event);
    }

    /// The node that was down is back, and states what it holds.
    fn comes_back(&mut self, id: ServerId) {
        self.down = None;
        let restarted = TraceEvent::NodeRestarted { node: node_id(id) };
        self.traces(Some(id), restarted);
        let ranges = self.view.ranges.iter();
        let held = ranges.filter(|(_, range)| holds(range, id));
        let restated = TraceEvent::RangesRestated {
            ranges: held.map(|(range, _)| range.get()).collect(),
            run: 1,
            departed: Vec::new(),
        };
        self.traces(Some(id), restated);
    }

    /// One tick: what is due ends, and the policy takes a step. `false` once nothing is under
    /// way and the policy has nothing to begin.
    pub(crate) fn go_on(&mut self) -> bool {
        self.tick += 1;
        let now = self.tick;
        let to = Instant::from_nanos(now * TICK);
        self.traces(None, TraceEvent::TimeAdvanced { to });
        if let Some((id, back)) = self.down
            && back <= now
        {
            self.comes_back(id);
        }
        let due = self.ends.iter().filter(|(_, at)| **at <= now);
        for id in due.map(|(id, _)| *id).collect::<Vec<_>>() {
            self.ends.remove(&id);
            self.end(id);
        }
        let gone = self.deletions.iter().filter(|(_, at)| **at <= now);
        for (id, node) in gone.map(|(which, _)| *which).collect::<Vec<_>>() {
            self.deletions.remove(&(id, node));
            range_of(&mut self.view, id).leftovers.remove(&node);
            // What falls due while the node is down was done as it crashed, and the crash cut the
            // record of it: only the next start tells.
            if !self.is_down(node) {
                let event = TraceEvent::RangeRemoved {
                    range: id.get(),
                    generation: 1,
                    incarnation: 1,
                    cause: RangeRemovedCause::Collected,
                    kept: None,
                };
                self.traces(Some(node), event);
            }
        }
        let actions = checked(&self.view, &self.settings);
        put_under_way(&mut self.view, &actions);
        for action in &actions {
            let (id, takes) = match *action {
                Action::Move { range, .. } => {
                    self.begun.0 += 1;
                    (range, self.draw(self.pace.longest))
                }
                Action::Transfer { range, .. } => {
                    self.begun.1 += 1;
                    (range, 1)
                }
            };
            self.ends.insert(id, now + takes);
        }
        !(actions.is_empty() && self.ends.is_empty() && self.deletions.is_empty())
            || self.down.is_some()
    }

    /// Ends what is under way for `id`. It fails if its target is down, and otherwise as often as
    /// the pace says. Half of the moves that fail on a live node leave a learner.
    fn end(&mut self, id: RangeId) {
        let Some(pending) = self.view.ranges[&id].pending else {
            return;
        };
        let (Pending::Move { to, .. } | Pending::Transfer { to }) = pending else {
            return;
        };
        let down = self.is_down(to);
        let well = !down && self.draw(100) > self.pace.failing;
        let learner = !down && self.draw(2) == 1;
        let before = self.view.ranges[&id].leader;
        end(&mut self.view, id, well, learner);
        if matches!(pending, Pending::Move { .. }) && holds(&self.view.ranges[&id], to) {
            self.creates(id, to);
        }
        if self.view.ranges[&id].leader != before {
            let heir = match pending {
                Pending::Transfer { to } => to,
                // The one that left had led. A voter that is down does not follow it.
                _ => {
                    let down = self.down.map_or(node(0), |(down, _)| down);
                    electable(&self.view, id, down)[0]
                }
            };
            self.elect(id, before, heir);
        }
        for left in self.view.ranges[&id].leftovers.clone() {
            let at = self.tick + self.draw(self.pace.longest);
            self.deletions.entry((id, left)).or_insert(at);
        }
    }

    /// Goes on until the policy rests, and says how many ticks that took.
    pub(crate) fn rest(&mut self) -> u64 {
        let from = self.tick;
        while self.go_on() {
            assert!(self.tick < from + 100_000, "the policy does not rest");
        }
        assert_nothing_left(&self.view, &self.settings);
        self.tick - from
    }
}

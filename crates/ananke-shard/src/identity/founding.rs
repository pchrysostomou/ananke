//! How three nodes found a cluster, once: what [`State::step`] does about an order, a packet and a
//! second (ananke#43).
//!
//! *First* is the smallest of the three. A node *has the list* when the stores of all three stand in
//! its `NODE` and its engine is whole. Each write is one step, and nothing is said before it has ended.
//!
//! | | Who | When | Writes |
//! |---|---|---|---|
//! | W1 | first | an order, and both others have answered: neither is a member | the cluster's number and its store |
//! | W2 | the others | first has a cluster and no list for it yet | that cluster, with a store of its own |
//! | W3 | first | it knows both stores for this cluster | the list, and then makes its engine |
//! | W3' | the others | first's list has their store | makes the engine, and then the list |
//! | W4 | first | both say that they have this same list | `member`: the cluster is founded |
//! | W4' | the others | one of the others is a member with this same list | `member` |
//!
//! Without the list one of the others may go to another cluster, always with a new store. With it, it
//! leaves only on the word of a first node that the cluster is given up. A first node says that of a
//! cluster that it drew and has left, which it never does once it is a member, and of one that a person
//! has given up ([`Asked::give_up`]). So the three disks of a cluster that has a member stay with it as
//! long as nobody gives it up, however many machines run as one of the three. A member never leaves.
//!
//! A `NODE` that is another node's, or of another `[cluster]` than the file has, waits for a new founding,
//! and until then its node writes nothing. Without a list it is as good as blank to the others, so once
//! the files are right an order is taken. With the list and a whole engine it is held like any other, also
//! where the file names another three by now: the list on the disk says which three it is of.
//!
//! What an answer says stays true, so a late or a doubled one does no harm. It counts only for the
//! question that is open.
// D-309

use std::collections::BTreeMap;

use super::head::Take;
use super::replacing::Waits;
use super::step::{Action, At, State};
use super::{NodeFile, Order, Peer, Run, Standing, Variant};

/// For how many seconds first has to be silent before one of the others goes to another first.
const SILENT: u32 = 10;

/// The most clusters that a node gives up.
const GIVEN_UP: usize = 16;

/// The stores of the three, by their nodes.
pub type List = BTreeMap<u64, u64>;

/// What a person asks a node to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Asked {
    /// What.
    pub order: Order,
    /// A founding whose first node is gone for good, by that person's word.
    pub give_up: Option<u64>,
}

/// What a node says of itself, with what the head of its packet has.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Here {
    /// The node.
    pub node: u64,
    /// Its store, 0 where it has none.
    pub store: u64,
    /// Its cluster, 0 where it has none.
    pub cluster: u64,
    /// Whether it is a member.
    pub member: bool,
    /// The digest of its configuration.
    pub founding: u32,
    /// The list, where its `NODE` has one.
    pub list: Option<List>,
    /// Whether its engine is whole too.
    pub has: bool,
    /// Whether it has given up the cluster that the question names.
    pub given_up: bool,
}

impl Here {
    /// Whether the store that `list` has for this node says that it has this same list.
    fn has_it(&self, list: &List) -> bool {
        let listed = list.get(&self.node) == Some(&self.store);
        listed && self.has && self.list.as_ref() == Some(list)
    }
}

/// What nodes tell each other about who they are.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Packet {
    /// Who are you? With the number of the question and the asker's cluster.
    Ask(u64, u64),
    /// The answer to the question of this number.
    Here(u64, Here),
    /// Ask me.
    Found,
    /// Take this store in the place of my node's last one ([`mod@super::replacing`]).
    // D-319
    Take(Take),
}

/// Where a packet goes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum To {
    /// To this node, wherever it is.
    Node(u64),
    /// To the place that a packet came from.
    Place(String),
}

/// What an order comes to, for the person who gave it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Told {
    /// It is taken, and this is the cluster. Whoever typed `replace` hears by it that this node is at the founding of
    /// that one, and that nothing is replaced.
    Founds(u64),
    /// Only this node takes it.
    NotFirst(u64),
    /// This node is a member of a cluster.
    Member(u64, u64),
    /// This node's configuration has another `[cluster]`.
    OtherFounding(u64),
    /// This node has the list of a cluster from another first node. Who knows that this one is gone
    /// for good names the cluster in the order.
    Held(u64, u64),
    /// The node has given up as many as it can keep.
    TooMany,
    /// This version cannot do it.
    Unknown,
    /// This is that node, and the order is for another one.
    // D-323
    OtherNode(u64),
    /// The founding goes on once these two of the three have done their part; 0 is nobody. It is said
    /// each second.
    Waits(u64, u64),
    /// An order `replace` is under way at this node: whether its new store is drawn and on its disk, and for what it
    /// waits now, if for anything. It is said each second. Where nothing is written and waiting is of no use
    /// ([`Waits::ends`]), the order has ended with it.
    // D-324
    Replaces(bool, Option<Waits>),
    /// This node has its place, and is not settled in so many ranges. `None` is a number that it does not know yet. It
    /// answers the question that stands first, and is no answer to whoever has drawn another one.
    // D-324
    Unsettled(u64, Option<u32>),
}

impl State {
    pub(super) fn first(&self) -> u64 {
        self.is.three.into_iter().min().unwrap_or(self.is.node)
    }

    fn others(&self) -> impl Iterator<Item = u64> + '_ {
        let three = self.is.three.into_iter();
        three.filter(|node| *node != self.is.node)
    }

    /// The list in `node`. Another `[cluster]` can name another three, so there the list says itself which
    /// they are: a node that waits knows three nodes only by a list.
    pub(super) fn list(&self, node: &NodeFile) -> Option<List> {
        if !self.is_of(node) {
            let known = node.peers.iter().map(|(id, peer)| (*id, peer.store));
            return Some(known.collect()).filter(|known: &List| known.len() == 3);
        }
        let of = |id: u64| node.peers.get(&id).map(|peer| (id, peer.store));
        self.is.three.into_iter().map(of).collect()
    }

    /// Whether `node` is of this node, and of the configuration that it has now.
    pub(super) fn is_of(&self, node: &NodeFile) -> bool {
        (node.node, node.founding) == (self.is.node, self.is.founding)
    }

    /// The list that binds this node to its cluster. That of another node, or of another `[cluster]`, does
    /// so only beside a whole engine: before it has that one, no node tells of a list.
    fn bound(&self, node: &NodeFile) -> Option<List> {
        let list = self.list(node);
        list.filter(|_| self.is_of(node) || self.whole)
    }

    /// `NODE` as the others know it, under the number that this node has now. One of another node, or of
    /// another `[cluster]`, counts only with a list that binds.
    pub(super) fn stands(&self) -> Option<NodeFile> {
        let node = self.node.as_ref();
        let node = node.filter(|node| self.is_of(node) || self.bound(node).is_some())?;
        Some(NodeFile {
            node: self.is.node,
            ..node.clone()
        })
    }

    /// What this node says to a question that names `asker`.
    pub(super) fn here(&self, asker: u64) -> Here {
        let node = self.stands();
        let node = node.as_ref();
        let whole = self.whole || self.variant == Variant::MemberFirst;
        let list = node.and_then(|node| self.list(node));
        let gave_up = self.node.as_ref().map(|node| &node.gave_up);
        Here {
            node: self.is.node,
            store: node.map_or(0, |node| node.store),
            cluster: node.map_or(0, |node| node.cluster),
            member: node.is_some_and(|node| node.standing == Standing::Member),
            founding: node.map_or(self.is.founding, |node| node.founding),
            has: list.is_some() && whole,
            list,
            given_up: gave_up.is_some_and(|gave_up| gave_up.contains(&asker)),
        }
    }

    pub(super) fn order(&mut self, asked: Asked, fresh: u64) -> Vec<Action> {
        let member = self
            .node
            .as_ref()
            .filter(|n| n.standing == Standing::Member);
        let told = match member {
            // D-323: nothing is founded beside a `replace` that is under way.
            _ if asked.order != Order::Init => Told::Unknown,
            _ if self.replaces() => self.order_says(),
            Some(node) => Told::Member(node.node, node.cluster),
            None if self.first() != self.is.node => Told::NotFirst(self.first()),
            None => {
                self.order = Some((asked.give_up, fresh));
                self.question = None;
                self.heard.clear();
                return Vec::new();
            }
        };
        vec![Action::Tell(told)]
    }

    /// Each second a node that is not a member asks the others, while it has something to found.
    pub(super) fn second(&mut self, fresh: u64) -> Vec<Action> {
        let first = self.first() == self.is.node;
        // Without an order, first goes on only with a founding of the file that it has now.
        let goes_on = |node: &NodeFile| !first || self.is_of(node);
        if self.order.is_none() && !self.node.as_ref().is_some_and(goes_on) {
            return Vec::new();
        }
        let cluster = self.node.as_ref().map_or(0, |node| node.cluster);
        self.silent = self.silent.saturating_add(1);
        let question = *self.question.get_or_insert(fresh);
        let ask = |node| Action::Send(To::Node(node), Packet::Ask(question, cluster));
        let mut actions: Vec<Action> = self.others().map(ask).collect();
        if first {
            actions.push(Action::Tell(self.waits()));
        }
        actions
    }

    /// For whom first waits: with an order for the answer of each, then for each to join its cluster,
    /// and once it has the list for theirs.
    pub(super) fn waits(&self) -> Told {
        let node = self.node.as_ref().filter(|_| self.order.is_none());
        let list = node.and_then(|node| self.list(node));
        let done = |other: &u64| {
            let here = self.heard.get(other);
            here.is_some_and(|here| match (&list, node) {
                (Some(list), _) => here.has_it(list),
                (None, Some(node)) => here.cluster == node.cluster,
                (None, None) => true,
            })
        };
        let mut silent = self.others().filter(|node| !done(node));
        Told::Waits(silent.next().unwrap_or(0), silent.next().unwrap_or(0))
    }

    /// A packet of `from`, which came from the place `at`.
    pub(super) fn packet(&mut self, at: &str, packet: Packet, fresh: u64) -> Vec<Action> {
        let back = |packet| vec![Action::Send(To::Place(at.to_owned()), packet)];
        match packet {
            Packet::Ask(question, asker) => back(Packet::Here(question, self.here(asker))),
            // D-323: a `replace` asks each second by itself.
            Packet::Found if self.replaces() => Vec::new(),
            Packet::Found if self.at == At::Waiting && self.first() != self.is.node => {
                let question = *self.question.get_or_insert(fresh);
                let cluster = self.node.as_ref().map_or(0, |node| node.cluster);
                back(Packet::Ask(question, cluster))
            }
            Packet::Here(question, here)
                if self.at == At::Waiting && self.question == Some(question) =>
            {
                self.hear(at, here, fresh)
            }
            Packet::Here(..) | Packet::Found | Packet::Take(_) => Vec::new(),
        }
    }

    fn hear(&mut self, at: &str, here: Here, fresh: u64) -> Vec<Action> {
        if !self.others().any(|other| other == here.node) {
            return Vec::new();
        }
        if self.order.is_some() {
            self.heard.insert(here.node, here);
            return self.decide(fresh);
        }
        if here.founding != self.is.founding {
            return Vec::new();
        }
        let Some(node) = self.node.clone() else {
            return self.goes(at, &here, fresh);
        };
        let list = self.bound(&node);
        if self.is.node != self.first() {
            return self.other(at, node, list, &here, fresh);
        }
        if here.cluster != node.cluster || !self.is_of(&node) {
            // The word that it should ask can be lost, so each answer of one that has not come yet gets
            // it again, until the list is written.
            let calls = list.is_none() && self.is_of(&node) && !here.member;
            let found = Action::Send(To::Place(at.to_owned()), Packet::Found);
            return Vec::from_iter(calls.then_some(found));
        }
        self.heard.insert(here.node, here);
        let others: Vec<&Here> = self.others().filter_map(|o| self.heard.get(&o)).collect();
        let Some(list) = list else {
            // W3
            if others.len() < 2 {
                return Vec::new();
            }
            let mut next = node;
            let others: Vec<(u64, u64)> = others.iter().map(|o| (o.node, o.store)).collect();
            for (id, store) in others {
                next.peers.insert(id, peer(store, ""));
            }
            let (store, makes) = (next.store, self.variant != Variant::MemberFirst);
            let mut actions = vec![Action::Write(next.clone())];
            actions.extend(makes.then_some(Action::MakeEngine(store)));
            return self.does(next, makes, actions);
        };
        let all = others.iter().all(|here| here.has_it(&list)) && others.len() == 2;
        if all || self.variant == Variant::MemberBeforeAllHaveTheList {
            return self.founded(node);
        }
        Vec::new()
    }

    /// Both others have answered: whether the order can be taken, and W1.
    fn decide(&mut self, fresh: u64) -> Vec<Action> {
        let Some((give_up, store)) = self.order else {
            return Vec::new();
        };
        if self.heard.len() < 2 {
            return Vec::new();
        }
        self.order = None;
        // These answers were for the order. If it is refused, an older founding goes on, and one that has
        // not joined that one must not stand in its list.
        let heard = std::mem::take(&mut self.heard);
        let mut gave_up = self.node.as_ref().map_or(Vec::new(), |n| n.gave_up.clone());
        gave_up.extend(give_up.filter(|cluster| !gave_up.contains(cluster)));
        let node = self.node.as_ref();
        let node = node.filter(|node| !gave_up.contains(&node.cluster));
        let mut held = None;
        if let Some((node, list)) = node.and_then(|node| Some((node, self.list(node)?))) {
            // It gives up what this disk drew, as the first node of that list. It does so also where a crash
            // has left no engine beside it: the others can have it by then. Any other list is another first's.
            if list.keys().next() == Some(&node.node) {
                gave_up.push(node.cluster);
            } else if self.bound(node).is_some() {
                held = Some(Told::Held(self.is.node, node.cluster));
            }
        }
        // A member comes first: nobody is to be told to give up a cluster that has one.
        let member = heard.values().find(|here| here.member);
        let member = member.map(|here| Told::Member(here.node, here.cluster));
        let refused = heard.values().find_map(|here| match here {
            here if here.founding != self.is.founding && here.list.is_none() => {
                Some(Told::OtherFounding(here.node))
            }
            here if here.list.is_some() && !gave_up.contains(&here.cluster) => {
                Some(Told::Held(here.node, here.cluster))
            }
            _ => None,
        });
        let refused = member.or(refused).or(held);
        let refused = refused.or((gave_up.len() > GIVEN_UP).then_some(Told::TooMany));
        if let Some(why) = refused {
            return vec![Action::Tell(why)];
        }
        let mut actions = self.leaves();
        let mut next = self.anew(fresh, store);
        next.gave_up = gave_up;
        actions.push(Action::Write(next.clone()));
        actions.push(Action::Tell(Told::Founds(fresh)));
        let found = |node| Action::Send(To::Node(node), Packet::Found);
        actions.extend(self.others().map(found));
        self.does(next, false, actions)
    }

    /// One of the two others hears `here`.
    fn other(
        &mut self,
        at: &str,
        node: NodeFile,
        list: Option<List>,
        here: &Here,
        fresh: u64,
    ) -> Vec<Action> {
        let first = here.node == self.first();
        if here.cluster != node.cluster {
            let there = node.peers.get(&self.first()).is_some_and(|p| p.at == at);
            let free = match list {
                None => there || self.silent >= SILENT,
                Some(_) => here.given_up || self.variant == Variant::LeavesWithTheList,
            };
            return if free {
                self.goes(at, here, fresh)
            } else {
                Vec::new()
            };
        }
        if first {
            self.silent = 0;
        }
        match list {
            _ if !self.is_of(&node) => Vec::new(),
            // W4'
            Some(list) if here.member && here.list.as_ref() == Some(&list) => self.founded(node),
            // W3'
            None if first => {
                let told = here.list.iter().flatten().map(|(id, store)| (*id, *store));
                let told: List = told.collect();
                if told.get(&node.node) != Some(&node.store) {
                    return Vec::new();
                }
                let mut next = node;
                for (id, store) in told {
                    next.peers.entry(id).or_insert_with(|| peer(store, ""));
                }
                // A start that was cut off behind its engine has a whole one, and makes no other.
                let makes = self.variant != Variant::MemberFirst && !self.whole;
                let whole = makes || self.whole;
                let mut actions = Vec::new();
                actions.extend(makes.then_some(Action::MakeEngine(next.store)));
                actions.push(Action::Write(next.clone()));
                self.does(next, whole, actions)
            }
            _ => Vec::new(),
        }
    }

    /// W2: to the cluster that first has and has no list for yet.
    fn goes(&mut self, at: &str, here: &Here, fresh: u64) -> Vec<Action> {
        let begun = here.cluster != 0 && here.list.is_none() && !here.member;
        // A node beyond the three founds with nobody, whoever told it to ask.
        let one = self.is.three.contains(&self.is.node) && self.is.node != self.first();
        if !one || here.node != self.first() || !begun {
            return Vec::new();
        }
        let mut actions = self.leaves();
        let mut next = self.anew(here.cluster, fresh);
        next.peers.insert(here.node, peer(here.store, at));
        actions.push(Action::Write(next.clone()));
        self.does(next, false, actions)
    }

    /// W4 and W4'. The engine is whole, and only then `NODE` says `member`.
    fn founded(&mut self, mut node: NodeFile) -> Vec<Action> {
        let late = self.variant == Variant::MemberFirst && !self.whole;
        if !self.whole && !late {
            return Vec::new();
        }
        node.standing = Standing::Member;
        let store = node.store;
        let mut actions = vec![Action::Write(node.clone())];
        actions.extend(late.then_some(Action::MakeEngine(store)));
        actions.push(Action::Run(Some(store)));
        self.does(node, true, actions)
    }

    /// Who leaves a founding takes its engine out first, so none is left whose number `NODE` has not.
    fn leaves(&self) -> Vec<Action> {
        let node = self.node.iter();
        node.map(|node| Action::RemoveEngine(node.store)).collect()
    }

    /// This node with a new store in `cluster`.
    fn anew(&self, cluster: u64, store: u64) -> NodeFile {
        let run = Run {
            count: 1,
            random: self.random,
        };
        let itself = Peer {
            run,
            ..peer(store, "")
        };
        NodeFile {
            node: self.is.node,
            cluster,
            store,
            count: 1,
            run,
            standing: Standing::Joining(Order::Init),
            rebuilt: false,
            founding: self.is.founding,
            peers: BTreeMap::from([(self.is.node, itself)]),
            gave_up: Vec::new(),
        }
    }

    fn does(&mut self, node: NodeFile, whole: bool, actions: Vec<Action>) -> Vec<Action> {
        self.at = At::Doing(node, whole);
        actions
    }
}

/// The first store of a node, at this place. `-` stands for the place that the configuration has.
fn peer(store: u64, at: &str) -> Peer {
    Peer {
        count: 1,
        store,
        run: Run::default(),
        at: if at.is_empty() { "-" } else { at }.to_owned(),
    }
}

#[cfg(test)]
#[path = "model.rs"]
mod model;

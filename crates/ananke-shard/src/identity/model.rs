//! Every order of events of a founding, on [`State::step`] itself: what was ever said can be heard at
//! any later time, a process can end between any two actions of a step, and a disk can be lost.
//!
//! Left out are time (the ten seconds have always gone by) and digests that differ. Where the question
//! is whether something wrong can happen, the numbers of the questions are left out too, so an answer
//! is as old as it likes. Where it is whether a founding ends, an answer is one to the open question
//! ([`Scene::old`]). By an older one a node would go back to a cluster that the first node has left,
//! and that cannot happen.
// D-309

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{DefaultHasher, Hash, Hasher};

use ananke_raft::store::{Marker, MarkerVariant, joining_mark, whole_mark};

use super::super::file::Read;
use super::super::step::{Configured, End, EngineDir, EngineSays, Event, Found, NodeSays};
use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Engine {
    None,
    Cut(u64),
    Whole(u64),
}

/// One machine: its disk, and its process if one runs.
#[derive(Clone, Debug)]
struct Machine {
    disk: Option<NodeFile>,
    engine: Engine,
    up: Option<State>,
    drawn: u64,
    orders: u8,
    ended: Option<End>,
    /// What the others have said since its question can have been opened, where that counts.
    open: BTreeSet<Said>,
}

/// By which machine something was said, what, and what it had given up then.
type Said = (usize, Here, Vec<u64>);

/// The disks, and everything that was ever said.
#[derive(Clone, Debug)]
struct World {
    machines: Vec<Machine>,
    said: BTreeSet<Said>,
    wipes: u8,
    lost: BTreeSet<u64>,
}

/// Which machines there are, by their nodes, and how much may happen.
#[derive(Clone, Copy)]
struct Scene {
    nodes: &'static [u64],
    orders: u8,
    draws: u64,
    wipes: u8,
    variant: Variant,
    /// Whether an order can give up any cluster whose list somebody has, also one whose first node
    /// lives: then a person's word is wrong.
    gives_up: bool,
    /// Whether an answer is as old as it likes. Otherwise it is one to the question that is open, so
    /// it was true at some moment since the hearer's last write, order or start.
    old: bool,
}

/// Who helps a founding that has stopped: nobody, an order, or one that can also give a cluster up.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Help {
    Nobody,
    Init,
    GiveUp,
}

/// What [`explore`] has seen: how many worlds, the first fault, in how many a disk has left a cluster
/// that has a member, how many have no way on, and the disks of the first of those.
#[derive(Debug, Default, PartialEq, Eq)]
struct Seen {
    worlds: usize,
    fault: Option<&'static str>,
    left: usize,
    stuck: usize,
    without: Option<String>,
}

const BLANK: Machine = Machine {
    disk: None,
    engine: Engine::None,
    up: None,
    drawn: 0,
    orders: 0,
    ended: None,
    open: BTreeSet::new(),
};

/// A store's number says which machine drew it, and how many it had before.
fn store(machine: usize, drawn: u64) -> u64 {
    machine as u64 * 1000 + drawn * 2 + 1
}

fn plain(mut node: NodeFile) -> NodeFile {
    node.run = Run::default();
    node.peers.values_mut().for_each(|p| p.run = Run::default());
    node
}

impl World {
    fn new(scene: &Scene) -> Self {
        let mut world = Self {
            machines: vec![BLANK; scene.nodes.len()],
            said: BTreeSet::new(),
            wipes: scene.wipes,
            lost: BTreeSet::new(),
        };
        for at in 0..scene.nodes.len() {
            world = world.starts(scene, at).remove(0);
        }
        world
    }

    fn key(&self) -> u64 {
        let mut hasher = DefaultHasher::new();
        format!("{self:?}").hash(&mut hasher);
        hasher.finish()
    }

    /// The process of the machine `at` begins, with what its disk has.
    fn starts(&self, scene: &Scene, at: usize) -> Vec<World> {
        let machine = &self.machines[at];
        let marker = match machine.engine {
            Engine::None => None,
            Engine::Cut(store) => Some((joining_mark(store), true)),
            Engine::Whole(store) => Some((whole_mark(Some(store), MarkerVariant::Correct), false)),
        };
        let engine = EngineSays {
            newest: marker.as_ref().map(|(m, _)| (0, Marker::of(Some(m)))),
            first: marker.map(|(m, bare)| EngineDir {
                marker: Some(m),
                bare,
            }),
            others: false,
        };
        let node = match &machine.disk {
            None => NodeSays::Missing,
            Some(node) => NodeSays::Read(Read::Whole(node.clone())),
        };
        let is = Configured {
            node: scene.nodes[at],
            founding: 1,
            three: [1, 2, 3],
        };
        let mut world = self.clone();
        world.machines[at].up = Some(State::new(is, 1, scene.variant));
        world.steps(scene, at, Event::Found(Found::There { node, engine }))
    }

    /// `event` at a machine, once with its step done whole and once cut behind each of its writes.
    fn steps(&self, scene: &Scene, at: usize, event: Event) -> Vec<World> {
        let Some(mut state) = self.machines[at].up.clone() else {
            return Vec::new();
        };
        let mut worlds = Vec::new();
        let asks_anew = matches!(event, Event::Order(..) | Event::Found(_));
        let actions = state.step(event);
        let mut next = self.clone();
        for action in &actions {
            let mut cut = |next: &World| {
                let mut down = next.clone();
                down.machines[at].up = None;
                worlds.push(down);
            };
            let machine = &mut next.machines[at];
            match action {
                Action::Write(node) => {
                    if node.store == store(at, machine.drawn) {
                        if machine.drawn >= scene.draws {
                            return Vec::new();
                        }
                        machine.drawn += 1;
                    }
                    machine.disk = Some(plain(node.clone()));
                    cut(&next);
                }
                Action::RemoveEngine(_) => {
                    machine.engine = Engine::None;
                    cut(&next);
                }
                Action::MakeEngine(store) => {
                    machine.engine = Engine::Cut(*store);
                    cut(&next);
                    next.machines[at].engine = Engine::Whole(*store);
                    cut(&next);
                }
                Action::End(why) => {
                    machine.up = None;
                    machine.ended = Some(why.clone());
                    return vec![next];
                }
                _ => {}
            }
        }
        // Only a step that did something ends with this.
        let wrote = matches!(state.at, At::Doing(..));
        if wrote {
            state.step(Event::Done);
        }
        state.node = state.node.map(plain);
        (state.question, state.silent) = (Some(1), SILENT);
        let gave_up = state
            .node
            .as_ref()
            .map_or(Vec::new(), |n| n.gave_up.clone());
        let says = (at, state.here(0), gave_up);
        next.said.insert(says.clone());
        next.machines[at].up = Some(state);
        if !scene.old {
            if wrote || asks_anew {
                next.machines[at].open = next.said_now(at);
            }
            for (_, other) in (next.machines.iter_mut().enumerate()).filter(|(i, _)| *i != at) {
                other.open.insert(says.clone());
            }
        }
        worlds.push(next);
        worlds
    }

    /// What the machines beside `at` say now.
    fn said_now(&self, at: usize) -> BTreeSet<Said> {
        let others = self.machines.iter().enumerate().filter(|(i, _)| *i != at);
        let says = |(i, machine): (usize, &Machine)| {
            let state = machine.up.as_ref()?;
            let gave_up = state.node.as_ref().map(|n| n.gave_up.clone());
            Some((i, state.here(0), gave_up.unwrap_or_default()))
        };
        others.filter_map(says).collect()
    }

    /// Every world that one event makes of this one.
    fn next(&self, scene: &Scene) -> Vec<World> {
        let mut worlds = Vec::new();
        for (at, machine) in self.machines.iter().enumerate() {
            if let (Some(node), 1..) = (&machine.disk, self.wipes) {
                let mut lost = self.clone();
                lost.wipes -= 1;
                lost.lost.insert(node.store);
                let (drawn, orders) = (machine.drawn, machine.orders);
                lost.machines[at] = Machine {
                    drawn,
                    orders,
                    ..BLANK
                };
                worlds.push(lost);
            }
            let Some(state) = &machine.up else {
                if machine.ended.is_none() {
                    worlds.extend(self.starts(scene, at));
                }
                continue;
            };
            if state.at != At::Waiting {
                continue;
            }
            let mine = store(at, machine.drawn);
            if scene.nodes[at] == 1 && machine.orders < scene.orders {
                let mut world = self.clone();
                world.machines[at].orders += 1;
                for give_up in self.words(scene.gives_up) {
                    let order = Order::Init;
                    let asked = Asked { order, give_up };
                    worlds.extend(world.steps(scene, at, Event::Order(asked, mine)));
                }
            }
            let asker = state.node.as_ref().map_or(0, |node| node.cluster);
            let answers = if scene.old { &self.said } else { &machine.open };
            for (from, here, gave_up) in answers {
                if *from != at {
                    let given_up = gave_up.contains(&asker);
                    let here = Packet::Here(
                        1,
                        Here {
                            given_up,
                            ..here.clone()
                        },
                    );
                    let fresh = if scene.nodes[at] == 1 { mine + 1 } else { mine };
                    let event = Event::Packet(format!("machine {from}"), here, fresh);
                    worlds.extend(self.steps(scene, at, event));
                }
            }
        }
        worlds
    }

    /// What an order can say: nothing more, or which cluster is given up, of those with a list.
    fn words(&self, gives_up: bool) -> BTreeSet<Option<u64>> {
        let lists = self.said.iter().filter(|(_, h, _)| h.list.is_some());
        let held = lists.map(|(_, here, _)| Some(here.cluster));
        held.filter(|_| gives_up).chain([None]).collect()
    }

    /// Whether a disk that is not lost has left a cluster that has a member.
    fn left(&self) -> bool {
        let left = |s: &u64| {
            let there = self.machines[(s / 1000) as usize].disk.as_ref();
            !self.lost.contains(s) && there.is_none_or(|node| node.store != *s)
        };
        let members = self.said.iter().filter(|(_, here, _)| here.member);
        let mut lists = members.filter_map(|(_, here, _)| here.list.as_ref());
        lists.any(|list| list.values().any(left))
    }

    fn fault(&self, scene: &Scene) -> Option<&'static str> {
        let is = |m: &Machine| {
            m.disk
                .as_ref()
                .is_some_and(|n| n.standing == Standing::Member)
        };
        for machine in &self.machines {
            let says =
                |up: &State| up.here(0).has && machine.engine != Engine::Whole(up.here(0).store);
            if scene.variant != Variant::MemberFirst && machine.up.as_ref().is_some_and(says) {
                return Some("a node says that it has the list, and its engine is not whole");
            }
            let node = machine.disk.as_ref().filter(|_| is(machine));
            if node.is_some_and(|n| machine.engine != Engine::Whole(n.store))
                && machine.up.is_none()
            {
                return Some("a member without its engine");
            }
        }
        let mut members: BTreeMap<u64, BTreeSet<(u64, &List)>> = BTreeMap::new();
        for (_, here, _) in self.said.iter().filter(|(_, here, _)| here.member) {
            let list = here.list.as_ref().expect("a member has the list");
            members
                .entry(here.cluster)
                .or_default()
                .insert((here.store, list));
        }
        if members.values().filter(|of| of.len() > 1).count() > 1 {
            return Some("two clusters had two members each");
        }
        for of in members.values() {
            let nodes: BTreeSet<u64> = of
                .iter()
                .map(|(s, _)| scene.nodes[(s / 1000) as usize])
                .collect();
            if nodes.len() < of.len() {
                return Some("two stores of one node are members of one cluster");
            }
            if of
                .iter()
                .map(|(_, list)| *list)
                .collect::<BTreeSet<_>>()
                .len()
                > 1
            {
                return Some("one cluster has two lists");
            }
        }
        let wrong = !scene.gives_up && self.left();
        wrong.then_some("a disk has left a cluster that has a member")
    }

    /// Whether two living members of one cluster can come of this, with what the disks say now and
    /// this help.
    fn has_a_way_on(&self, scene: &Scene, help: Help) -> bool {
        let mut world = self.clone();
        (world.wipes, world.said) = (0, BTreeSet::new());
        let scene = Scene {
            draws: scene.draws + 2,
            ..*scene
        };
        for at in 0..scene.nodes.len() {
            world.machines[at].up = None;
            match world.starts(&scene, at).pop() {
                Some(up) => world = up,
                None => return false,
            }
        }
        let mut tried = vec![world.clone()];
        let firsts = (0..scene.nodes.len()).filter(|at| scene.nodes[*at] == 1);
        for at in firsts.filter(|_| help != Help::Nobody) {
            let mine = store(at, world.machines[at].drawn);
            for give_up in world.words(help == Help::GiveUp) {
                let order = Order::Init;
                let asked = Asked { order, give_up };
                tried.extend(world.steps(&scene, at, Event::Order(asked, mine)).pop());
            }
        }
        let mut seen = BTreeSet::new();
        while let Some(world) = tried.pop() {
            let of = |m: &Machine| {
                m.disk
                    .as_ref()
                    .filter(|n| n.standing == Standing::Member)
                    .map(|n| n.cluster)
            };
            let clusters: Vec<u64> = world.machines.iter().filter_map(of).collect();
            if clusters.iter().collect::<BTreeSet<_>>().len() < clusters.len() {
                return true;
            }
            let quiet = Scene { orders: 0, ..scene };
            let whole = world
                .next(&quiet)
                .into_iter()
                .filter(|w| w.machines.iter().all(|m| m.up.is_some()));
            tried.extend(whole.filter(|w| seen.insert(w.key())));
        }
        false
    }
}

/// Every world of `scene`, up to the first fault, and with `help` also whether each has a way on. With
/// nobody's help only a founding whose first node has written the list has to have one.
fn explore(scene: Scene, help: Option<Help>) -> Seen {
    let start = World::new(&scene);
    let (mut known, mut layer) = (BTreeSet::from([start.key()]), vec![start]);
    let (mut seen, mut disks) = (Seen::default(), BTreeSet::new());
    while !layer.is_empty() {
        let mut next = Vec::new();
        for world in layer.iter().flat_map(|world| world.next(&scene)) {
            if !known.insert(world.key()) {
                continue;
            }
            seen.worlds = known.len();
            seen.fault = world.fault(&scene);
            if seen.fault.is_some() {
                return seen;
            }
            seen.left += usize::from(world.left());
            let there: Vec<_> = world.machines.iter().map(|m| (&m.disk, m.engine)).collect();
            let listed = (scene.nodes.iter().zip(&world.machines))
                .any(|(node, m)| *node == 1 && m.disk.as_ref().is_some_and(|n| n.peers.len() == 3));
            if let Some(help) = help
                && (listed || help != Help::Nobody)
                && disks.insert(format!("{there:?}"))
                && !world.has_a_way_on(&scene, help)
            {
                seen.stuck += 1;
                seen.without.get_or_insert_with(|| format!("{there:?}"));
            }
            next.push(world);
        }
        layer = next;
    }
    seen
}

fn scene(nodes: &'static [u64], orders: u8, draws: u64, wipes: u8, variant: Variant) -> Scene {
    Scene {
        nodes,
        orders,
        draws,
        wipes,
        variant,
        gives_up: false,
        old: true,
    }
}

/// The right rules, tried whole: three machines, and one or two numbers with two machines each. A
/// model that stops at its first world would find no fault either, so each scene has a least number.
#[test]
fn no_order_of_events_founds_two_clusters() {
    for (nodes, orders, draws, wipes, least) in [
        (&[1, 2, 3][..], 1, 2, 1, 2_300),
        (&[1, 2, 3], 2, 2, 0, 3_700),
        (&[1, 1, 2, 3], 1, 2, 0, 15_000),
        (&[1, 2, 2, 3], 1, 1, 0, 1_600),
        (&[1, 1, 2, 2, 3], 1, 1, 0, 36_000),
    ] {
        let seen = explore(scene(nodes, orders, draws, wipes, Variant::Correct), None);
        println!("{nodes:?}, {orders} orders, {draws} stores, {wipes} disks lost, whole: {seen:?}");
        assert_eq!((seen.fault, seen.left), (None, 0), "{nodes:?}");
        assert!(seen.worlds >= least, "{nodes:?}: {} worlds", seen.worlds);
    }
}

/// A person gives a cluster up whose first node lives. Then a member can be left alone, and still no
/// two clusters have two members each, since the new founding needs both others of the old one.
#[test]
fn a_wrong_word_leaves_a_member_alone_and_founds_no_two_clusters() {
    let wrong = Scene {
        gives_up: true,
        ..scene(&[1, 1, 2, 3], 1, 2, 0, Variant::Correct)
    };
    let seen = explore(wrong, None);
    println!("a wrong word, whole: {seen:?}");
    assert_eq!(seen.fault, None);
    assert!(seen.left > 0 && seen.worlds > 15_000, "{seen:?}");
}

/// From every state of the disks there is a way to two members: with one more order, and after a lost
/// disk with one that gives a cluster up. Without that word some have none.
#[test]
fn every_founding_has_a_way_on() {
    for (orders, wipes, help, stops) in [
        (2, 0, Help::GiveUp, false),
        (1, 1, Help::GiveUp, false),
        (1, 1, Help::Init, true),
    ] {
        let scene = scene(&[1, 2, 3], orders, 2, wipes, Variant::Correct);
        let seen = explore(scene, Some(help));
        println!("{orders} orders, {wipes} disks lost, {help:?}: {seen:?}");
        assert_eq!((seen.fault, seen.stuck > 0), (None, stops), "{help:?}");
        assert!(seen.worlds > 2_300, "{seen:?}");
    }
}

/// Once the first node has written the list, the founding ends without another word, whatever process
/// ends in the middle of it. The pair makes no engine at a start that finds the list and none.
#[test]
fn a_founding_with_a_list_ends_by_itself() {
    for (variant, stops) in [(Variant::Correct, false), (Variant::ListAlone, true)] {
        let scene = Scene {
            old: false,
            ..scene(&[1, 2, 3], 2, 2, 0, variant)
        };
        let seen = explore(scene, Some(Help::Nobody));
        println!("{variant:?}, by itself: {seen:?}");
        assert_eq!((seen.fault, seen.stuck > 0), (None, stops), "{variant:?}");
        assert!(seen.worlds >= 38_000, "{seen:?}");
    }
}

/// Each rule left out makes a fault of its own.
#[test]
fn each_rule_of_the_founding_is_needed() {
    let left = "a disk has left a cluster that has a member";
    for (variant, nodes, why) in [
        (Variant::MemberBeforeAllHaveTheList, &[1, 1, 2, 3][..], left),
        (Variant::LeavesWithTheList, &[1, 1, 2, 3], left),
        (
            Variant::MemberFirst,
            &[1, 2, 3],
            "a member without its engine",
        ),
    ] {
        let seen = explore(scene(nodes, 1, 2, 0, variant), None);
        println!("{variant:?}: {seen:?}");
        assert_eq!(seen.fault, Some(why), "{variant:?}");
    }
}

/// What the model leaves out: an answer counts only for the open question, nothing is said of a write
/// before it has ended, and "I have the list" counts only for the list that the hearer has.
#[test]
fn an_answer_counts_for_the_open_question_and_a_list_once_it_is_on_the_disk() {
    let waits = |node| {
        let is = Configured {
            node,
            founding: 1,
            three: [1, 2, 3],
        };
        let mut state = State::new(is, 1, Variant::Correct);
        let (node, engine) = (NodeSays::Missing, EngineSays::default());
        state.step(Event::Found(Found::There { node, engine }));
        state
    };
    let quiet: [Action; 0] = [];
    let mut first = waits(1);
    let mut second = waits(2);
    let hear = |state: &mut State, question, here: Here| {
        let packet = Packet::Here(question, here);
        state.step(Event::Packet("there".to_owned(), packet, 40 + question))
    };
    let order = Asked {
        order: Order::Init,
        give_up: None,
    };
    assert_eq!(first.step(Event::Order(order, 11)), quiet);
    let asks = first.step(Event::Second(7));
    assert!(matches!(asks[..2], [Action::Send(..), Action::Send(..)]));
    assert_eq!(asks[2..], [Action::Tell(Told::Waits(2, 3))]);
    assert_eq!(hear(&mut first, 7, second.here(0)), quiet);
    // The third one's answer to a question that is not open.
    assert_eq!(hear(&mut first, 8, waits(3).here(0)), quiet);
    assert_ne!(hear(&mut first, 7, waits(3).here(0)), quiet);
    assert_eq!(first.here(0).cluster, 0, "not on the disk yet");
    first.step(Event::Done);
    let begun = first.here(0);
    assert_eq!((begun.cluster, begun.store, &begun.list), (47, 11, &None));

    second.step(Event::Packet("there".to_owned(), Packet::Found, 9));
    assert_ne!(hear(&mut second, 9, begun.clone()), quiet);
    second.step(Event::Done);
    let (mine, list) = (second.here(0).store, |third| {
        List::from([(1, 11), (2, 49), (3, third)])
    });
    let told = |third| Here {
        list: Some(list(third)),
        has: true,
        ..begun.clone()
    };
    assert_eq!(mine, 49);
    second.step(Event::Second(9));
    assert_eq!(hear(&mut second, 5, told(30)), quiet);
    let actions = hear(&mut second, 9, told(30));
    assert!(matches!(
        actions[..],
        [Action::MakeEngine(49), Action::Write(_)]
    ));
    assert!(!second.here(0).has && second.here(0).list.is_none());
    second.step(Event::Done);
    assert!(second.here(0).has);
    // A member with another list founds nothing here, and one with this list does.
    let member = |third| Here {
        member: true,
        ..told(third)
    };
    second.step(Event::Second(9));
    assert_eq!(hear(&mut second, 9, member(31)), quiet);
    assert!(matches!(
        hear(&mut second, 9, member(30))[..],
        [Action::Write(_), Action::Run(Some(_))]
    ));

    // The first of them compares the list of both others with its own.
    let of = |node, store, third| Here {
        node,
        store,
        ..told(third)
    };
    let both = |state: &mut State, list| {
        state.step(Event::Second(7));
        hear(state, 7, of(2, 49, 30));
        hear(state, 7, of(3, 30, list))
    };
    assert!(matches!(
        both(&mut first, 30)[..],
        [Action::Write(_), Action::MakeEngine(11)]
    ));
    assert!(!first.here(0).has && first.here(0).list.is_none());
    first.step(Event::Done);
    assert_eq!(both(&mut first, 31), quiet);
    assert!(matches!(
        both(&mut first, 30)[..],
        [Action::Write(_), Action::Run(Some(_))]
    ));
}

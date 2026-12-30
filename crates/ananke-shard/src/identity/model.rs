//! Every order of events of a founding, on [`State::step`] itself: what was ever said can be heard at
//! any later time, a process can end between any two actions of a step, a disk can be lost, and a person
//! can change the machines' files.
//!
//! Left out is time: the ten seconds have always gone by. Where the question is whether something wrong
//! can happen, the numbers of the questions are left out too, so an answer is as old as it likes. Where it
//! is whether a founding ends, an answer is one to the open question ([`Scene::old`]). By an older one a
//! node would go back to a cluster that the first node has left, and that cannot happen.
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

/// One machine: its file, its disk, and its process if one runs.
#[derive(Clone, Debug)]
struct Machine {
    /// Which node its file says that it is, and the digest of the `[cluster]` there.
    is: (u64, u32),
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
    swapped: bool,
    /// What a node has written that no node may write.
    wrote: Option<&'static str>,
}

/// Which machines there are, by their nodes, and how much may happen.
#[derive(Clone, Copy)]
struct Scene {
    nodes: &'static [u64],
    orders: u8,
    /// The machine that nobody orders anything.
    spare: Option<usize>,
    draws: u64,
    wipes: u8,
    /// Which two machines can get each other's number. One of these pairs does, once.
    swaps: &'static [(usize, usize)],
    /// Whether a person corrects `[cluster]`, in one file after another.
    corrects: bool,
    /// The three that the files name at first.
    three: [u64; 3],
    /// Which three `[cluster]` names once it is corrected. A machine for none of the first three has that
    /// file from the start.
    other: [u64; 3],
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
    is: (0, 1),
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

/// What the wire carries of an answer: the list only beside a whole engine.
fn wired(here: Here) -> Here {
    Here {
        list: here.list.filter(|_| here.has),
        ..here
    }
}

fn plain(mut node: NodeFile) -> NodeFile {
    node.run = Run::default();
    node.peers.values_mut().for_each(|p| p.run = Run::default());
    node
}

impl Scene {
    /// The three that the `[cluster]` of `machine` names.
    fn three(&self, machine: &Machine) -> [u64; 3] {
        if machine.is.1 == 1 {
            self.three
        } else {
            self.other
        }
    }

    /// Whether `machine` is the first of them.
    fn first(&self, machine: &Machine) -> bool {
        self.three(machine).iter().min() == Some(&machine.is.0)
    }
}

impl World {
    fn new(scene: &Scene) -> Self {
        let blank = |node: &u64| Machine {
            is: (*node, if scene.three.contains(node) { 1 } else { 2 }),
            ..BLANK
        };
        let mut world = Self {
            machines: scene.nodes.iter().map(blank).collect(),
            said: BTreeSet::new(),
            wipes: scene.wipes,
            lost: BTreeSet::new(),
            swapped: false,
            wrote: None,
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
            node: machine.is.0,
            founding: machine.is.1,
            three: scene.three(machine),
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
                    if (node.node, node.founding) != machine.is {
                        next.wrote = Some("a node writes into the NODE of another one");
                    }
                    let last = machine.disk.as_ref();
                    let last = last.filter(|last| last.standing == Standing::Member);
                    if last.is_some_and(|last| last.cluster != node.cluster) {
                        next.wrote = Some("a member goes to another cluster");
                    }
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
                    // `Disk::make_engine` makes none where a whole one stands, and the process ends.
                    if matches!(machine.engine, Engine::Whole(_)) {
                        cut(&next);
                        return worlds;
                    }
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
        let says = (at, wired(state.here(0)), gave_up);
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
            Some((i, wired(state.here(0)), gave_up.unwrap_or_default()))
        };
        others.filter_map(says).collect()
    }

    /// Every world that one event makes of this one.
    fn next(&self, scene: &Scene) -> Vec<World> {
        let mut worlds = self.files(scene);
        for (at, machine) in self.machines.iter().enumerate() {
            if let (Some(node), 1..) = (&machine.disk, self.wipes) {
                let mut lost = self.clone();
                lost.wipes -= 1;
                lost.lost.insert(node.store);
                let (is, drawn, orders) = (machine.is, machine.drawn, machine.orders);
                lost.machines[at] = Machine {
                    is,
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
            let first = scene.first(machine);
            let ordered = first && scene.spare != Some(at);
            if ordered && machine.orders < scene.orders {
                let mut world = self.clone();
                world.machines[at].orders += 1;
                for give_up in self.words(scene.gives_up) {
                    let order = Order::Init;
                    let asked = Asked { order, give_up };
                    worlds.extend(world.steps(scene, at, Event::Order(asked, mine)));
                }
            }
            let asker = state.stands().map_or(0, |node| node.cluster);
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
                    let fresh = if first { mine + 1 } else { mine };
                    let event = Event::Packet(format!("machine {from}"), here, fresh);
                    worlds.extend(self.steps(scene, at, event));
                }
            }
        }
        worlds
    }

    /// A person changes the machines' files: once the `[cluster]` of each, or the numbers of two of them.
    /// Each process of a changed file has to start again.
    fn files(&self, scene: &Scene) -> Vec<World> {
        let mut worlds = Vec::new();
        let runs = |at: usize| self.machines[at].ended.is_none();
        let wrong = |at: &usize| {
            let (node, cluster) = self.machines[*at].is;
            scene.corrects && cluster == 1 && scene.other.contains(&node) && runs(*at)
        };
        for at in (0..self.machines.len()).filter(wrong) {
            let mut world = self.clone();
            world.machines[at].is.1 = 2;
            world.machines[at].up = None;
            worlds.push(world);
        }
        let pairs = scene.swaps.iter().filter(|_| !self.swapped);
        for &(one, other) in pairs.filter(|(one, other)| runs(*one) && runs(*other)) {
            let mut world = self.clone();
            world.swapped = true;
            for (at, with) in [(one, other), (other, one)] {
                world.machines[at].is = self.machines[with].is;
                world.machines[at].up = None;
            }
            worlds.push(world);
        }
        worlds
    }

    /// Whether the files are such that a founding has to end: those of its three have one `[cluster]`, and
    /// where a cluster has a member, each disk is the one of its machine's node.
    fn settled(&self, scene: &Scene) -> bool {
        let three = |m: &&Machine| scene.other.contains(&m.is.0);
        let of = self.machines.iter().find(three).map(|m| m.is.1);
        let one = |m: &Machine| !three(&m) || Some(m.is.1) == of;
        let fits = |m: &Machine| (m.disk.iter()).all(|node| (node.node, node.founding) == m.is);
        let member = |m: &Machine| (m.disk.iter()).any(|n| n.standing == Standing::Member);
        let founded = self.machines.iter().any(member);
        self.machines
            .iter()
            .all(|m| one(m) && (fits(m) || !founded))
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
        if self.wrote.is_some() {
            return self.wrote;
        }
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
            // The node of each member, by its own list.
            let node = |(store, list): &(u64, &List)| {
                let mut of = list.iter().filter(|(_, listed)| *listed == store);
                of.next().map(|(node, _)| *node)
            };
            let nodes: BTreeSet<u64> = of.iter().filter_map(node).collect();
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
            swaps: &[],
            corrects: false,
            // By answers to the open question alone, however old those before were.
            old: false,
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
        let firsts = (0..scene.nodes.len()).filter(|at| scene.first(&self.machines[*at]));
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
            let there = world.machines.iter().map(|m| (m.is, &m.disk, m.engine));
            let there: Vec<_> = there.collect();
            let listed = (world.machines.iter())
                .any(|m| m.is.0 == 1 && m.disk.as_ref().is_some_and(|n| n.peers.len() == 3));
            if let Some(help) = help
                && (listed || help != Help::Nobody)
                && world.settled(&scene)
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
        spare: None,
        draws,
        wipes,
        swaps: &[],
        corrects: false,
        three: [1, 2, 3],
        other: [1, 2, 3],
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
        (&[1, 1, 2, 3], 1, 2, 0, 14_800),
        (&[1, 2, 2, 3], 1, 1, 0, 1_600),
        (&[1, 1, 2, 2, 3], 1, 1, 0, 34_000),
    ] {
        let seen = explore(scene(nodes, orders, draws, wipes, Variant::Correct), None);
        println!("{nodes:?}, {orders} orders, {draws} stores, {wipes} disks lost, whole: {seen:?}");
        assert_eq!((seen.fault, seen.left), (None, 0), "{nodes:?}");
        assert!(seen.worlds >= least, "{nodes:?}: {} worlds", seen.worlds);
    }
}

/// A person gives a cluster up whose first node lives. Then a member can be left alone. Still no member
/// goes, and no two clusters have two members each, since the new founding needs both others of the old one.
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

/// What changes in the files of a scene, and the least number of its worlds.
struct Changes {
    nodes: &'static [u64],
    orders: u8,
    wipes: u8,
    corrects: bool,
    swaps: &'static [(usize, usize)],
    spare: Option<usize>,
    help: Option<Help>,
    least: usize,
}

/// No node writes on the disk of another one, and no cluster with a member loses a disk, but for one that
/// is lost. As long as there is no member, one more order founds a cluster, which may have to give one up.
fn no_member_moves(changes: &[Changes]) {
    for of in changes {
        let scene = Scene {
            spare: of.spare,
            corrects: of.corrects,
            swaps: of.swaps,
            ..scene(of.nodes, of.orders, 2, of.wipes, Variant::Correct)
        };
        let seen = explore(scene, of.help);
        let (nodes, orders, wipes) = (of.nodes, of.orders, of.wipes);
        println!("{nodes:?}, {orders} orders, {wipes} disks lost: {seen:?}");
        let wrong = (seen.fault, seen.left, seen.stuck);
        assert_eq!(wrong, (None, 0, 0), "{seen:?}");
        assert!(seen.worlds > of.least, "{seen:?}");
    }
}

/// A person corrects `[cluster]` in one file after another.
#[test]
fn a_corrected_file_moves_no_member_and_stops_no_founding() {
    let of = |orders, wipes, help, least| Changes {
        nodes: &[1, 2, 3],
        orders,
        wipes,
        corrects: true,
        swaps: &[],
        spare: None,
        help: Some(help),
        least,
    };
    no_member_moves(&[of(2, 0, Help::Init, 48_000), of(1, 1, Help::GiveUp, 24_000)]);
}

const ANY: &[(usize, usize)] = &[(0, 1), (0, 2), (1, 2)];

/// A person gives two machines each other's number, while a disk is lost, or while `[cluster]` is corrected.
#[test]
fn two_exchanged_files_move_no_member_and_stop_no_founding() {
    let of = |wipes, corrects, least| Changes {
        nodes: &[1, 2, 3],
        orders: 1,
        wipes,
        corrects,
        swaps: ANY,
        spare: None,
        help: Some(Help::GiveUp),
        least,
    };
    no_member_moves(&[of(1, false, 69_000), of(0, true, 174_000)]);
}

/// The disk of node 2 comes into a second machine for node 1. The first machine for it can found its
/// cluster meanwhile.
#[test]
fn a_disk_in_a_second_machine_moves_no_member() {
    no_member_moves(&[Changes {
        nodes: &[1, 1, 2, 3],
        orders: 1,
        wipes: 0,
        corrects: false,
        swaps: &[(1, 2)],
        spare: Some(1),
        help: None,
        least: 63_000,
    }]);
}

/// The `[cluster]` that a person writes names another three. A disk with the list of the older cluster stays
/// there, whether it is that of the new first node or of one of the others.
#[test]
fn another_three_take_no_disk_from_a_cluster_that_has_a_member() {
    for (three, other, wipes, least) in [
        ([1, 2, 3], [2, 3, 4], 1, 118_000),
        ([2, 3, 4], [1, 3, 4], 0, 10_000),
    ] {
        let scene = Scene {
            corrects: true,
            three,
            other,
            ..scene(&[1, 2, 3, 4], 1, 2, wipes, Variant::Correct)
        };
        let seen = explore(scene, Some(Help::GiveUp));
        println!("{other:?} in place of {three:?}, {wipes} disks lost: {seen:?}");
        let wrong = (seen.fault, seen.left, seen.stuck);
        assert_eq!(wrong, (None, 0, 0), "{seen:?}");
        assert!(seen.worlds > least, "{seen:?}");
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

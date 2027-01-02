//! Every order of events of a `replace`, on [`Replacing`] and [`asked`] themselves. A `Take` can be heard at
//! any later time and any number of times, also behind the end of who said it. An answer is one that was given
//! since the question was opened, so it can be older than another disk's end or its next write. The code counts it
//! for three seconds only, so the model tries more than the code allows. A process can
//! end behind each write, disks can be lost, orders are given at any moment and on any blank machine, and
//! members tell each other their lists.
//!
//! What is an input: that a store is settled once both others are, by one list. What an old store does once
//! it is told: it ends (D-318). What is left out: *time*, so the ten seconds have always gone by and nobody ever
//! says that it has heard the old store. That is the worst case for what must not happen, and the tests of the
//! steps have the rest. A list goes from one member to another as it stands, and not as it stood. And no disk
//! comes back in an older state (#460).
//!
//! *A member whose replicas are filled again* keeps its disk and its list, and is not settled any more. That
//! can leave two stores of one list that are not settled, and no step of an order may. The model tells the two
//! apart by what was decided first: a `Take` that was said before that mishap is marked with it, and whatever
//! lands by one is the mishap's doing, as is a list that had a new store already. Answers from before it are
//! dropped with it. Whoever goes by one could have done so just before.
// D-319

use std::collections::BTreeSet;
use std::hash::{DefaultHasher, Hash, Hasher};

use ananke_raft::store::{Marker, joining_mark};

use super::super::head::{FORM, Kind, Listed};
use super::super::lists;
use super::super::step::EngineDir;
use super::*;

/// How many stores a number has had, and the last of them, for nodes 1, 2 and 3.
type List = [(u8, u8); 3];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Engine {
    None,
    Lost,
    Whole,
}

/// A machine's disk, and whether its replicas are settled. The store 0 is a blank one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Disk {
    store: u8,
    member: bool,
    settled: bool,
    list: List,
}

/// In one number each: a world has many of them, and is hashed once for each way to it.
impl Hash for Disk {
    fn hash<H: Hasher>(&self, to: &mut H) {
        let [one, two, three] = self.list;
        let is = u8::from(self.member) + 2 * u8::from(self.settled);
        let all = [self.store, is, one.0, one.1, two.0, two.1, three.0, three.1];
        to.write_u64(u64::from_le_bytes(all));
    }
}

const BLANK: Disk = Disk {
    store: 0,
    member: false,
    settled: false,
    list: [(0, 0); 3],
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Does {
    Nothing,
    Asks,
    Takes,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Machine {
    /// Which node its file says that it is.
    node: u8,
    disk: Disk,
    engine: Engine,
    does: Does,
    gone: bool,
    orders: u8,
    drawn: u8,
    /// It has heard that another disk has its place.
    ended: bool,
    /// What can still come as an answer to its open question: by which node, and from which disk.
    open: BTreeSet<(u8, Disk)>,
}

/// A `Take` that was said once.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Taking {
    node: u8,
    store: u8,
    /// The list that it was decided on. The packet has the counts of it.
    list: List,
    gone: bool,
    to: u8,
    /// It was said before a member was filled again.
    before: bool,
}

impl Hash for Taking {
    fn hash<H: Hasher>(&self, to: &mut H) {
        let [one, two, three] = self.list;
        let all = [
            self.store, self.to, one.0, one.1, two.0, two.1, three.0, three.1,
        ];
        to.write_u64(u64::from_le_bytes(all));
        to.write_u8(4 * self.node + 2 * u8::from(self.gone) + u8::from(self.before));
    }
}

/// What the functions under test have said, by what they were asked. None of them has a state, and the same
/// question comes in very many worlds.
#[derive(Default)]
struct Known {
    hears: BTreeMap<u64, (Vec<Action>, bool)>,
    asked: BTreeMap<u64, Answer>,
    brings: BTreeMap<u64, lists::Brings>,
}

fn key(of: &impl Hash) -> u64 {
    let mut hasher = DefaultHasher::new();
    of.hash(&mut hasher);
    hasher.finish()
}

/// What `says` gives for what is `asked`, or gave before.
fn known<'a, T>(
    before: &'a mut BTreeMap<u64, T>,
    asked: &impl Hash,
    says: impl FnOnce() -> T,
) -> &'a T {
    before.entry(key(asked)).or_insert_with(says)
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct World {
    machines: Vec<Machine>,
    takes: BTreeSet<Taking>,
    /// Which stores have ever had a place: the node, the count, the store.
    members: BTreeSet<(u8, u8, u8)>,
    /// Which store has ever written which new one on its list: its own, then as above.
    wrote: BTreeSet<(u8, u8, u8, u8)>,
    wipes: u8,
    refills: u8,
    /// Two stores of one list are not settled since a member was filled again.
    by_mishap: bool,
    fault: Option<&'static str>,
}

/// What happens to which machine.
#[derive(Clone, Copy, Debug)]
#[allow(dead_code, reason = "the trail of a fault shows them")]
enum Happens {
    /// An order, with the person's word or without it.
    Order(usize, bool),
    Loses(usize),
    IsFilledAgain(usize),
    AsksAgain(usize),
    Hears(usize),
    EndsBehindAWrite(usize),
    IsRefused(usize, usize),
    Lands(Taking, usize),
    JoinsTheListOf(usize, usize),
    IsToldBy(usize, usize),
    Settles(usize),
}

/// What there is, and how much may happen.
#[derive(Clone, Copy)]
struct Scene {
    /// The node of each machine. The first three are the members 1, 2 and 3, the others are blank.
    nodes: &'static [u8],
    /// How often a person orders something at one machine.
    orders: u8,
    /// How many disks are lost. The old one of node 3 is there all the time.
    wipes: u8,
    /// How often node 1 or 2 loses what its replicas have and keeps its disk.
    refills: u8,
    /// The highest count. Two machines that go on for ever would raise it for ever.
    counts: u8,
    /// Whether an order can have the word that the lost disk is gone. In this model it never is.
    word: bool,
    /// Whether the check for rounds counts a rise also where two machines have an order for one node.
    any_rise: bool,
    rules: Variant,
}

#[derive(Debug, Default)]
struct Seen {
    worlds: usize,
    /// Whether no world is left that was not tried.
    whole: bool,
    fault: Option<&'static str>,
    /// How the orders go on for ever by themselves.
    round: Option<&'static str>,
    /// How it came to that.
    trail: Vec<Happens>,
    /// In how many worlds nothing more happens and an order waits.
    waits: usize,
}

fn at(node: u8) -> usize {
    usize::from(node) - 1
}

fn small(number: u64) -> u8 {
    u8::try_from(number).expect("the model has small numbers")
}

fn file(node: u8, disk: &Disk) -> NodeFile {
    let peer = |(count, store): (u8, u8)| Peer {
        count: count.into(),
        store: store.into(),
        run: Run::default(),
        at: "-".to_owned(),
    };
    NodeFile {
        node: node.into(),
        cluster: 7,
        store: disk.store.into(),
        count: disk.list[at(node)].0.into(),
        run: Run::default(),
        standing: match disk.member {
            true => Standing::Member,
            false => Standing::Joining(Order::Replace),
        },
        rebuilt: false,
        founding: 1,
        peers: (1..=3).zip(disk.list.map(peer)).collect(),
        gave_up: Vec::new(),
    }
}

fn list(file: &NodeFile) -> List {
    let of = |id: u64| {
        let peer = &file.peers[&id];
        (small(peer.count), small(peer.store))
    };
    [of(1), of(2), of(3)]
}

fn head(node: u8, disk: &Disk) -> Head {
    Head {
        kind: Kind::Here,
        cluster: if disk.store == 0 { 0 } else { 7 },
        node: node.into(),
        store: disk.store.into(),
        run: Run::default(),
        to: 0,
        counts: disk.list.map(|(count, _)| count.into()),
    }
}

fn here(disk: &Disk) -> Here {
    let listed = |node: u8| Listed {
        node: node.into(),
        count: disk.list[at(node)].0.into(),
        store: disk.list[at(node)].1.into(),
        heard: None,
    };
    Here {
        question: 1,
        is: match disk {
            Disk { store: 0, .. } => Is::Blank,
            Disk { member: true, .. } => Is::Stands(Standing::Member),
            _ => Is::Stands(Standing::Joining(Order::Replace)),
        },
        reads: FORM,
        given_up: false,
        founding: 1,
        unsettled: Some(u32::from(!disk.settled)),
        list: [listed(1), listed(2), listed(3)],
        beyond: Some(Vec::new()),
    }
}

/// `steps` hear what `disk` says as `node`. It has listened for the ten seconds by then.
fn hears(steps: &mut Replacing, node: u8, disk: &Disk, fresh: u64) -> Vec<Action> {
    let head = head(node, disk);
    let listens = Listens {
        run: head.run,
        from: 0,
        last: QUIET,
        old: false,
    };
    steps.listens.insert((head.node, head.store), listens);
    steps.hears(&head, &here(disk), fresh)
}

impl Taking {
    /// What the member of `disk` says to it, by the rules of the node.
    fn asks<'a>(&self, said: &'a mut Known, node: u8, disk: &Disk, rules: Variant) -> &'a Answer {
        known(&mut said.asked, &(self, node, disk), || {
            let from = Disk {
                store: self.store,
                list: self.list,
                ..BLANK
            };
            let take = Take {
                question: 1,
                gone: self.gone,
            };
            let head = head(self.node, &from);
            let unsettled = Some(u32::from(!disk.settled));
            let waiting = Places::new();
            asked(
                &file(node, disk),
                [1, 2, 3],
                &waiting,
                unsettled,
                "-",
                (&head, &take),
                rules,
            )
        })
    }
}

impl Machine {
    fn is(&self) -> Configured {
        Configured {
            node: self.node.into(),
            founding: 1,
            three: [1, 2, 3],
        }
    }

    /// Its steps, with nothing heard yet and the ten seconds over.
    fn steps(&self, rules: Variant) -> Replacing {
        let mut steps = Replacing::new(self.is(), 1, self.gone, rules);
        steps.node = (self.disk.store != 0).then(|| file(self.node, &self.disk));
        steps.takes = self.does == Does::Takes;
        (steps.now, steps.question) = (QUIET, Some((1, QUIET)));
        steps
    }

    /// What it says in S3 to the store that it has on file for `node`.
    fn take(&self, node: u8) -> Taking {
        Taking {
            node: self.node,
            store: self.disk.store,
            list: self.disk.list,
            gone: self.gone,
            to: self.disk.list[at(node)].1,
            before: false,
        }
    }

    /// A member whose process runs.
    fn serves(&self) -> bool {
        self.disk.member && !self.ended
    }
}

impl World {
    fn new(scene: &Scene) -> Self {
        let machine = |(at, node): (usize, &u8)| {
            let member = at < 3;
            let whole = Disk {
                store: *node,
                member: true,
                settled: true,
                list: [(1, 1), (1, 2), (1, 3)],
            };
            Machine {
                node: *node,
                disk: if member { whole } else { BLANK },
                engine: if member { Engine::Whole } else { Engine::None },
                does: Does::Nothing,
                gone: false,
                orders: 0,
                drawn: 0,
                ended: false,
                open: BTreeSet::new(),
            }
        };
        Self {
            machines: scene.nodes.iter().enumerate().map(machine).collect(),
            takes: BTreeSet::new(),
            members: BTreeSet::from([(1, 1, 1), (2, 1, 2), (3, 1, 3)]),
            wrote: BTreeSet::new(),
            wipes: scene.wipes,
            refills: scene.refills,
            by_mishap: false,
            fault: None,
        }
    }

    /// What the member at `from` answers now to the open question of the machine `to`.
    fn answer(&self, from: usize, to: usize) -> Option<(u8, Disk)> {
        let (from, to) = (&self.machines[from], &self.machines[to]);
        let says = to.does != Does::Nothing && from.serves() && from.node != to.node;
        says.then_some((from.node, from.disk))
    }

    /// The machine `at` opens a question.
    fn opens(&mut self, at: usize) {
        let answers = (0..self.machines.len()).filter_map(|from| self.answer(from, at));
        self.machines[at].open = answers.collect();
    }

    /// The machine `at` says a `Take` to each of `nodes`.
    fn says(&mut self, at: usize, actions: &[Action]) -> bool {
        let to = actions.iter().filter_map(|action| match action {
            Action::Send(To::Node(node), Packet::Take(_)) => Some(small(*node)),
            _ => None,
        });
        let takes: Vec<Taking> = to.map(|node| self.machines[at].take(node)).collect();
        self.takes.extend(&takes);
        !takes.is_empty()
    }

    /// An answer that lacks the store of who asks, and has nothing newer, changes nothing once a `Take` is out to
    /// both: the next one would be the same packet, and that can be heard at any time. Without this a scene has
    /// several times as many worlds.
    fn forgets(&mut self, rules: Variant) {
        for machine in &mut self.machines {
            let mut others = (1..=3).filter(|node| *node != machine.node);
            let out = others.all(|node| self.takes.contains(&machine.take(node)));
            if machine.does != Does::Takes || !out || rules == Variant::RunsAfterOneAnswer {
                continue;
            }
            let (mine, own) = (machine.disk.list, at(machine.node));
            machine.open.retain(|(_, disk)| {
                let mut both = disk.list.iter().zip(&mine);
                let newer = both.any(|(theirs, mine)| theirs.0 >= mine.0 && theirs != mine);
                newer || disk.list[own] == mine[own]
            });
        }
    }

    /// Two stores of one list have nothing, so a range whose fence needs two settled ones stands still.
    fn stands_still(&self) -> bool {
        let unsettled = |(_, store): &&(u8, u8)| {
            let mut all = self.machines.iter();
            all.any(|it| it.disk.store == *store && !it.disk.settled)
        };
        let two = |it: &Machine| it.disk.list.iter().filter(unsettled).count() > 1;
        self.machines.iter().filter(|it| it.serves()).any(two)
    }

    /// The machine `at` has written `disk`, so it answers otherwise from now on.
    fn writes(&mut self, at: usize, disk: Disk) {
        self.machines[at].disk = disk;
        let node = self.machines[at].node;
        for (other, (count, store)) in (1..=3).zip(disk.list) {
            if other != node && store > 3 {
                self.wrote.insert((disk.store, other, count, store));
            }
        }
        for to in 0..self.machines.len() {
            let answer = self.answer(at, to);
            self.machines[to].open.extend(answer);
        }
    }

    /// The machine `at` does `actions`, whole and cut behind each write.
    fn does(&self, scene: &Scene, at: usize, actions: &[Action]) -> Vec<(Happens, World)> {
        let mut worlds = Vec::new();
        let mut next = self.clone();
        for action in actions {
            match action {
                Action::Write(file) => {
                    let (store, list) = (small(file.store), list(file));
                    if list.iter().any(|(count, _)| *count > scene.counts) {
                        return Vec::new();
                    }
                    let member = file.standing == Standing::Member;
                    let machine = &mut next.machines[at];
                    machine.drawn += u8::from(store != machine.disk.store);
                    machine.does = if member { Does::Nothing } else { Does::Takes };
                    if member {
                        next.gives_the_place(at, store, &list);
                    }
                    let disk = Disk {
                        store,
                        member,
                        settled: false,
                        list,
                    };
                    next.writes(at, disk);
                    next.opens(at);
                }
                // What `Disk::mark_lost` makes by these rules.
                Action::MarkLost(_) if scene.rules == Variant::ReplacedOpensFresh => {
                    next.machines[at].engine = Engine::Whole;
                }
                Action::MarkLost(_) => next.machines[at].engine = Engine::Lost,
                Action::MakeEngine(_) => next.machines[at].engine = Engine::Whole,
                Action::Run(_) | Action::Send(..) => continue,
                _ => panic!("{action:?}"),
            }
            worlds.push((Happens::EndsBehindAWrite(at), next.clone()));
        }
        if next.says(at, actions) {
            next.opens(at);
        }
        worlds.push((Happens::Hears(at), next));
        worlds
    }

    /// The store of the machine `at` becomes a member by `list`.
    fn gives_the_place(&mut self, at: usize, store: u8, list: &List) {
        let node = self.machines[at].node;
        let (count, _) = list[usize::from(node) - 1];
        let mut same = self
            .members
            .iter()
            .filter(|it| (it.0, it.1) == (node, count));
        if same.any(|(_, _, other)| *other != store) {
            self.fault = Some("two stores of one count have had the place");
        }
        self.members.insert((node, count, store));
        let mut others = (1..=3).zip(list).filter(|(other, _)| *other != node);
        if others.any(|(_, (_, by))| !self.wrote.contains(&(*by, node, count, store))) {
            self.fault = Some("a store has its place, and one of the others has not written it");
        }
    }

    /// Everything that can happen next by itself.
    fn next(&self, scene: &Scene, known: &mut Known) -> Vec<(Happens, World)> {
        let mut worlds = Vec::new();
        for (at, machine) in self.machines.iter().enumerate() {
            if machine.does != Does::Nothing {
                self.goes_on(scene, known, at, &mut worlds);
            }
            if machine.serves() {
                self.serves(scene, known, at, &mut worlds);
            }
        }
        worlds
    }

    /// What a person does, and the disks that go.
    fn mishaps(&self, scene: &Scene, worlds: &mut Vec<(Happens, World)>) {
        for (at, machine) in self.machines.iter().enumerate() {
            if self.wipes > 0 && machine.disk.store != 0 && at != 2 {
                let mut lost = self.clone();
                lost.wipes -= 1;
                lost.machines[at] = Machine {
                    disk: BLANK,
                    engine: Engine::None,
                    does: Does::Nothing,
                    gone: false,
                    ended: false,
                    open: BTreeSet::new(),
                    ..machine.clone()
                };
                worlds.push((Happens::Loses(at), lost));
            }
            if self.refills > 0 && machine.serves() && machine.disk.settled && machine.node < 3 {
                worlds.push((Happens::IsFilledAgain(at), self.filled_again(at)));
            }
            let new = machine.does == Does::Nothing && machine.disk.store == 0;
            let again = machine.does != Does::Nothing && scene.word && !machine.gone;
            for gone in [false, true] {
                let can = if gone {
                    scene.word && (new || again)
                } else {
                    new
                };
                if machine.orders < scene.orders && can {
                    let mut world = self.clone();
                    let machine = &mut world.machines[at];
                    (machine.orders, machine.gone) = (machine.orders + 1, gone);
                    if new {
                        machine.does = Does::Asks;
                    }
                    world.opens(at);
                    worlds.push((Happens::Order(at, gone), world));
                }
            }
        }
    }

    /// The replicas of the member `at` begin with nothing, and its disk has its list as before.
    fn filled_again(&self, at: usize) -> World {
        let (mut world, disk) = (self.clone(), self.machines[at].disk);
        world.refills -= 1;
        let before = |take: &Taking| Taking {
            before: true,
            ..*take
        };
        world.takes = self.takes.iter().map(before).collect();
        for machine in &mut world.machines {
            machine.open.retain(|(_, by)| by.store != disk.store);
        }
        let settled = false;
        world.writes(at, Disk { settled, ..disk });
        world.by_mishap |= world.stands_still();
        world
    }

    /// A machine with an order hears answers. It does something only behind the last one that it needs, so
    /// they come together, and the state in between is none of its own.
    fn goes_on(
        &self,
        scene: &Scene,
        said: &mut Known,
        at: usize,
        worlds: &mut Vec<(Happens, World)>,
    ) {
        let machine = &self.machines[at];
        let asks = || {
            let mut asks = self.clone();
            asks.machines[at].does = Does::Asks;
            asks.opens(at);
            asks
        };
        let again = machine.steps(scene.rules).second(1);
        let take = |it: &Action| matches!(it, Action::Send(_, Packet::Take(_)));
        if again.iter().any(take) {
            let mut world = self.clone();
            world.says(at, &again);
            worlds.push((Happens::AsksAgain(at), world));
        }
        // In S3 one answer by a newer list is enough to go back to S1.
        let one = scene.rules == Variant::AsksOne || machine.does == Does::Takes;
        let alone = machine.open.iter().filter(|_| one).map(|it| vec![*it]);
        let pairs = machine.open.iter().flat_map(|it| {
            let others = machine.open.iter().filter(|other| other.0 > it.0);
            others.map(|other| vec![*it, *other])
        });
        let me = (at, machine.node, machine.disk, machine.does);
        let me = (me, machine.gone, machine.drawn);
        for answers in alone.chain(pairs) {
            let (actions, takes) = known(&mut said.hears, &(me, &answers), || {
                let mut steps = machine.steps(scene.rules);
                let fresh = 10 * (at as u64 + 1) + u64::from(machine.drawn);
                let mut says = (Vec::new(), steps.takes);
                for (node, disk) in &answers {
                    if says.0.is_empty() {
                        let actions = hears(&mut steps, *node, disk, fresh);
                        says = (actions, steps.takes);
                    }
                }
                says
            });
            if !actions.is_empty() {
                worlds.extend(self.does(scene, at, actions));
            } else if machine.does == Does::Takes && !takes {
                worlds.push((Happens::Hears(at), asks()));
            }
        }
        for (by, no) in self.refusals(scene, said, at) {
            let mut steps = machine.steps(scene.rules);
            let from = &self.machines[by];
            steps.refused(&head(from.node, &from.disk), &no);
            if !steps.takes {
                worlds.push((Happens::IsRefused(at, by), asks()));
            }
        }
    }

    /// Who says no now to what the machine `at` says in S3.
    fn refusals(&self, scene: &Scene, said: &mut Known, at: usize) -> Vec<(usize, Refused)> {
        let machine = &self.machines[at];
        let mut all = Vec::new();
        for (by, from) in self.machines.iter().enumerate() {
            if machine.does != Does::Takes || from.node == machine.node || !from.serves() {
                continue;
            }
            let take = machine.take(from.node);
            if take.to != from.disk.store {
                continue;
            }
            if let Answer::Refuses(why) = take.asks(said, from.node, &from.disk, scene.rules) {
                let why = *why;
                all.push((by, Refused { question: 1, why }));
            }
        }
        all
    }

    /// A member hears a `Take`, the list of another one, or that its replicas have their word.
    fn serves(
        &self,
        scene: &Scene,
        said: &mut Known,
        at: usize,
        worlds: &mut Vec<(Happens, World)>,
    ) {
        let machine = &self.machines[at];
        let (own, disk) = (usize::from(machine.node) - 1, machine.disk);
        for take in self.takes.iter().filter(|take| take.to == disk.store) {
            if let Answer::Writes(file) = take.asks(said, machine.node, &disk, scene.rules) {
                let mut world = self.clone();
                let list = list(file);
                let place = usize::from(take.node) - 1;
                if (0..3).any(|other| other != place && disk.list[other] != take.list[other]) {
                    world.fault = Some("a Take lands that was decided on an older list");
                }
                world.writes(at, Disk { list, ..disk });
                world.by_mishap |= take.before && world.stands_still();
                worlds.push((Happens::Lands(*take, at), world));
            }
        }
        for (by, other) in self.machines.iter().enumerate() {
            if by == at || !other.serves() {
                continue;
            }
            let asked = (machine.node, disk, other.node, other.disk);
            let brings = known(&mut said.brings, &asked, || {
                lists::brings(
                    machine.node.into(),
                    [1, 2, 3],
                    (&places(&file(machine.node, &disk)), &Places::new()),
                    &mut lists::Given::default(),
                    (&head(other.node, &other.disk), &here(&other.disk)),
                    scene.rules,
                )
            });
            if brings.ends.is_some() {
                let mut world = self.clone();
                world.machines[at].ended = true;
                worlds.push((Happens::IsToldBy(at, by), world));
            }
            if !brings.newer.is_empty() {
                let mut list = disk.list;
                for (node, (count, store)) in &brings.newer {
                    list[usize::try_from(*node).expect("small") - 1] =
                        (small(*count), small(*store));
                }
                let mut world = self.clone();
                world.writes(at, Disk { list, ..disk });
                worlds.push((Happens::JoinsTheListOf(at, by), world));
            }
        }
        let beside = |(node, (_, store)): (usize, &(u8, u8))| {
            let mut all = self.machines.iter().filter(|it| it.serves());
            node == own
                || all.any(|it| {
                    (it.disk.store, it.disk.settled, it.disk.list) == (*store, true, disk.list)
                })
        };
        if !disk.settled && disk.list.iter().enumerate().all(beside) {
            let mut world = self.clone();
            let settled = true;
            world.writes(at, Disk { settled, ..disk });
            worlds.push((Happens::Settles(at), world));
        }
    }

    fn fault(&self, scene: &Scene) -> Option<&'static str> {
        if self.fault.is_some() {
            return self.fault;
        }
        for machine in self.machines.iter().filter(|it| it.disk.store > 3) {
            if machine.engine == Engine::Whole {
                return Some("a new store has an engine that is whole and has nothing");
            }
            if machine.disk.member && machine.engine == Engine::None {
                return Some("a member has no engine");
            }
            if !machine.disk.member && machine.engine == Engine::Lost {
                let mark = joining_mark(machine.disk.store.into());
                let says = EngineSays {
                    newest: Some((0, Marker::of(Some(&mark)))),
                    first: Some(EngineDir {
                        marker: Some(mark),
                        bare: true,
                    }),
                    others: false,
                };
                let node = file(machine.node, &machine.disk);
                if Replacing::goes_on(machine.is(), node, &says, 1, scene.rules).is_err() {
                    return Some("a start does not go on with its order");
                }
            }
        }
        // With the person's word that is what the command says before.
        let ours = !scene.word && !self.by_mishap;
        (ours && self.stands_still()).then_some("two stores of one list are not settled")
    }

    /// Whether both others have the store of `machine` by its own list.
    fn landed(&self, machine: &Machine) -> bool {
        let place = machine.disk.list[at(machine.node)];
        let has = |node: u8| {
            let to = machine.take(node).to;
            let mut all = self.machines.iter().filter(|it| it.serves());
            all.any(|it| it.disk.store == to && it.disk.list[at(machine.node)] == place)
        };
        machine.disk.store != 0 && (1..=3).filter(|it| *it != machine.node).all(has)
    }

    /// Where nothing more happens, each order that waits says for what, and it is so.
    fn waits(&self, scene: &Scene, said: &mut Known) -> Result<usize, &'static str> {
        let mut waiting = 0;
        for (at, machine) in self.machines.iter().enumerate() {
            if machine.does == Does::Nothing {
                continue;
            }
            waiting += 1;
            let mut steps = machine.steps(scene.rules);
            for other in &self.machines {
                if other.ended || other.node == machine.node {
                    continue;
                }
                let actions = hears(&mut steps, other.node, &other.disk, 1);
                // A step beyond the highest count of the scene is one all the same, and then no other order of
                // this world is asked for its reason.
                if actions.iter().any(|it| matches!(it, Action::Write(_))) {
                    return Ok(0);
                }
                if !actions.is_empty() {
                    return Err("an order says `Take` for ever, and nobody takes it");
                }
            }
            if self.landed(machine) {
                return Err("both others have the new store, and it does not get its place");
            }
            for (by, no) in self.refusals(scene, said, at) {
                let from = &self.machines[by];
                steps.refused(&head(from.node, &from.disk), &no);
            }
            if !steps.waits().is_some_and(|why| self.is_so(machine, why)) {
                return Err("an order waits, and says a reason that is not so");
            }
        }
        Ok(waiting)
    }

    /// Whether an order that has a count takes a higher one from here to `next`. Where a second machine has an
    /// order for the same node that is by the design, and it counts only if the scene asks for it.
    fn rises(&self, scene: &Scene, next: &World) -> bool {
        let orders = |node: u8| {
            let all = self.machines.iter().filter(|it| it.does != Does::Nothing);
            all.filter(|it| it.node == node).count()
        };
        let mut both = self.machines.iter().zip(&next.machines);
        both.any(|(now, next)| {
            let count = |it: &Machine| it.disk.list[at(it.node)].0;
            let counts = scene.any_rise || orders(now.node) == 1;
            let has = now.does != Does::Nothing && now.disk.store != 0;
            has && counts && count(next) > count(now)
        })
    }

    fn is_so(&self, machine: &Machine, why: Waits) -> bool {
        let of = |node: u64| {
            let all = self.machines.iter().filter(|it| !it.ended);
            all.filter(move |it| u64::from(it.node) == node)
        };
        let newest = |node: u64| {
            let lists = self.machines.iter().filter(|it| it.serves());
            lists.map(move |it| it.disk.list[at(small(node))]).max()
        };
        match why {
            Waits::Answer(node) => of(node).next().is_none(),
            // The order ends: both others have blank disks.
            Waits::NoCluster => {
                let mut all = self.machines.iter().filter(|it| !it.ended);
                !all.any(|it| it.node != machine.node && it.disk.store != 0)
            }
            Waits::NoMember(node) => !of(node).any(|it| it.disk.member),
            Waits::OldStore(node) => {
                let listed = newest(node).map(|(_, store)| store);
                !of(node).any(|it| it.disk.member && Some(it.disk.store) == listed)
            }
            Waits::Unsettled(node, _) => of(node).any(|it| it.disk.member && !it.disk.settled),
            _ => false,
        }
    }
}

/// The most worlds that a scene may have. One that has more is not tried whole, and its test says so.
const MOST: usize = 400_000;

/// Whether orders go round for ever by their own steps, `steps` being all of them from each world, each with
/// whether the count of an order that has one rises there. No world comes back, and on no way does a count rise
/// twice: something else has to happen before that.
fn goes_round(steps: &BTreeMap<u64, Vec<(u64, bool)>>) -> Option<&'static str> {
    let mut left: BTreeMap<u64, usize> = steps.iter().map(|(at, to)| (*at, to.len())).collect();
    let mut before: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    for (at, to) in steps
        .iter()
        .flat_map(|(at, all)| all.iter().map(move |to| (at, to)))
    {
        before.entry(to.0).or_default().push(*at);
    }
    let mut ends: Vec<u64> = left
        .iter()
        .filter(|it| *it.1 == 0)
        .map(|it| *it.0)
        .collect();
    let mut rises: BTreeMap<u64, u8> = BTreeMap::new();
    while let Some(at) = ends.pop() {
        let most = steps[&at]
            .iter()
            .map(|(to, rise)| rises[to] + u8::from(*rise));
        let most = most.max().unwrap_or(0);
        if most > 1 {
            return Some("a count rises again and again");
        }
        rises.insert(at, most);
        for at in before.remove(&at).unwrap_or_default() {
            let left = left.get_mut(&at).expect("a world");
            *left -= 1;
            if *left == 0 {
                ends.push(at);
            }
        }
    }
    (rises.len() < steps.len()).then_some("an order goes round for ever")
}

/// Every world of `scene`, up to the first fault.
fn explore(scene: &Scene) -> Seen {
    let start = World::new(scene);
    let start = (key(&start), start);
    let mut from: BTreeMap<u64, Option<(u64, Happens)>> = BTreeMap::from([(start.0, None)]);
    let (mut seen, mut layer) = (Seen::default(), vec![start]);
    let mut steps: BTreeMap<u64, Vec<(u64, bool)>> = BTreeMap::new();
    let mut said = Known::default();
    while !layer.is_empty() && from.len() < MOST {
        let mut behind = Vec::new();
        for (at, world) in &layer {
            let at = *at;
            let mut more = world.next(scene, &mut said);
            let alone = more.len();
            world.mishaps(scene, &mut more);
            let more = more.into_iter().map(|(happens, mut next)| {
                next.forgets(scene.rules);
                (key(&next), happens, next)
            });
            let more: Vec<(u64, Happens, World)> = more.collect();
            // What happens by itself and changes something.
            let goes = more[..alone].iter().filter(|it| it.0 != at);
            let mut fault = None;
            if goes.clone().next().is_none() {
                match world.waits(scene, &mut said) {
                    Ok(waiting) => seen.waits += usize::from(waiting > 0),
                    Err(why) => fault = Some((at, why)),
                }
            }
            let own = goes.filter(|it| !matches!(it.1, Happens::EndsBehindAWrite(_)));
            let own = own.map(|(to, _, next)| (*to, world.rises(scene, next)));
            steps.insert(at, own.collect());
            for (to, happens, next) in more {
                if fault.is_some() || from.contains_key(&to) {
                    continue;
                }
                from.insert(to, Some((at, happens)));
                fault = next.fault(scene).map(|why| (to, why));
                behind.push((to, next));
            }
            seen.worlds = from.len();
            if let Some((mut key, why)) = fault {
                seen.fault = Some(why);
                while let Some((before, happens)) = from[&key] {
                    seen.trail.insert(0, happens);
                    key = before;
                }
                return seen;
            }
        }
        layer = behind;
    }
    seen.whole = layer.is_empty();
    if seen.whole {
        seen.round = goes_round(&steps);
    }
    seen
}

const ONE: &[u8] = &[1, 2, 3, 3];
const TWO_MACHINES: &[u8] = &[1, 2, 3, 3, 3];
const TWO_ORDERS: &[u8] = &[1, 2, 3, 3, 2];
const BOTH: &[u8] = &[1, 2, 3, 3, 3, 2];

fn scene(nodes: &'static [u8], orders: u8, wipes: u8, counts: u8) -> Scene {
    Scene {
        nodes,
        orders,
        wipes,
        refills: 0,
        counts,
        word: false,
        any_rise: false,
        rules: Variant::Correct,
    }
}

fn filled(scene: Scene) -> Scene {
    Scene {
        refills: 1,
        ..scene
    }
}

/// The right rules. Each scene is tried whole, by a test of its own, so that they run side by side.
mod no_order_of_events_gives_one_place_to_two_stores {
    use super::*;

    /// A model that stops at its first world would find no fault either, and one that loses a kind of event has
    /// fewer of them. So each scene has a least number of worlds, close below what it had. Two orders with two
    /// lost disks have more than 400,000 worlds and are left out.
    fn tried(scene: &Scene, least: usize) {
        let seen = explore(scene);
        println!("{seen:?}");
        let fault = seen.fault.or(seen.round);
        let whole = seen.whole && seen.worlds >= least;
        assert!(
            fault.is_none() && whole,
            "{least} worlds at least: {seen:?}"
        );
    }

    fn word(scene: Scene) -> Scene {
        Scene {
            word: true,
            ..scene
        }
    }

    #[test]
    fn one_order() {
        tried(&scene(ONE, 1, 0, 2), 16);
    }

    #[test]
    fn a_lost_disk() {
        tried(&scene(ONE, 1, 1, 3), 580);
    }

    #[test]
    fn two_lost_disks() {
        tried(&scene(ONE, 2, 2, 3), 21_900);
    }

    #[test]
    fn typed_again_a_lost_disk() {
        tried(&scene(ONE, 2, 1, 3), 830);
    }

    #[test]
    fn the_word_a_lost_disk() {
        tried(&word(scene(ONE, 2, 1, 3)), 29_300);
    }

    #[test]
    fn two_machines() {
        tried(&scene(TWO_MACHINES, 1, 0, 3), 2_370);
    }

    #[test]
    fn two_machines_a_lost_disk() {
        tried(&scene(TWO_MACHINES, 1, 1, 3), 124_900);
    }

    #[test]
    fn two_orders() {
        tried(&scene(TWO_ORDERS, 1, 0, 3), 570);
    }

    #[test]
    fn two_orders_a_lost_disk() {
        tried(&scene(TWO_ORDERS, 1, 1, 3), 73_600);
    }

    #[test]
    fn two_orders_the_word() {
        tried(&word(scene(TWO_ORDERS, 1, 0, 3)), 2_620);
    }

    #[test]
    fn two_orders_one_at_two_machines() {
        tried(&scene(BOTH, 1, 0, 3), 205_400);
    }

    #[test]
    fn one_order_filled_again() {
        tried(&filled(scene(ONE, 1, 0, 2)), 125);
    }

    #[test]
    fn a_lost_disk_filled_again() {
        tried(&filled(scene(ONE, 1, 1, 3)), 4_390);
    }

    #[test]
    fn two_orders_filled_again() {
        tried(&filled(scene(TWO_ORDERS, 1, 0, 3)), 7_960);
    }
}

/// Two machines that both run as node 3 each take a higher count than the other has given, for ever. That is by
/// the design, where a person stops one of them, and it shows what the check for rounds sees.
#[test]
fn two_machines_with_one_order_raise_the_count_for_ever() {
    let seen = explore(&Scene {
        any_rise: true,
        ..scene(TWO_MACHINES, 1, 0, 4)
    });
    println!("two machines, up to count 4: {seen:?}");
    let round = Some("a count rises again and again");
    assert_eq!((seen.fault, seen.whole, seen.round), (None, true, round));
}

/// Each rule left out makes a fault of its own.
#[test]
fn each_rule_of_a_replace_is_needed() {
    let place = "two stores of one count have had the place";
    let two = "two stores of one list are not settled";
    let whole = "a new store has an engine that is whole and has nothing";
    let older = "a Take lands that was decided on an older list";
    let written = "a store has its place, and one of the others has not written it";
    let gone = "a member has no engine";
    let waits = "both others have the new store, and it does not get its place";
    let mut wrong = Vec::new();
    for (rules, scene, why) in [
        (
            Variant::RunsAfterOneAnswer,
            scene(TWO_MACHINES, 1, 0, 2),
            written,
        ),
        (Variant::OneCountTwice, scene(TWO_MACHINES, 1, 0, 2), place),
        (Variant::ReplacedOpensFresh, scene(ONE, 1, 0, 2), whole),
        (Variant::MemberBeforeLost, scene(ONE, 1, 0, 2), gone),
        (
            Variant::TakeWithoutCompare,
            scene(TWO_ORDERS, 1, 1, 2),
            older,
        ),
        (Variant::UnsettledTakes, scene(ONE, 1, 1, 2), two),
        (Variant::AsksOne, filled(scene(ONE, 1, 0, 2)), two),
        (Variant::OldStoreAnswers, scene(TWO_ORDERS, 1, 0, 3), two),
        (Variant::ListFromAnyStore, scene(TWO_ORDERS, 1, 0, 3), two),
        (Variant::TakesUnasked, filled(scene(ONE, 1, 0, 2)), two),
        (Variant::UnsettledSaysNo, filled(scene(ONE, 1, 0, 2)), waits),
    ] {
        let seen = explore(&Scene { rules, ..scene });
        println!("{rules:?}: {seen:?}");
        if seen.fault != Some(why) {
            wrong.push(format!("{rules:?}, not {why:?}: {seen:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A node beyond the three that hears what they say.
// D-327
#[path = "beyond_model.rs"]
mod beyond;

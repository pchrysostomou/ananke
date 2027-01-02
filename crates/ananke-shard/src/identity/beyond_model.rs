//! A node beyond the three beside each world of a `replace`. It hears whatever one of the three has answered as a member,
//! at any later time, in any order and any number of times, and [`lists::brings`] says what it takes. Its memory can be
//! gone at any moment, as behind a start. A crash before its write is such a start, by the list of before.
//!
//! It brings the three nothing, and each world is asked for that. So the worlds go on as without it, and each one has
//! beside it, as one set, all that the node beyond can have by then.
// D-327

use std::rc::Rc;

use super::*;
use crate::identity::head::Beyond;
use crate::identity::lists::Given;

/// The number of the node beyond, and its store.
const FOUR: (u8, u8) = (4, 9);

/// Each of the three is replaced, and node 3 twice.
const IN_TURN: &[u8] = &[1, 2, 3, 3, 2, 1, 3];

const BACK: &str = "a list of the node beyond goes back";
const SPEAKS: &str = "the node beyond brings one of the three something";
const REFUSED: &str =
    "the node beyond has a store that one of the two others has never had on file";
const APART: &str =
    "the three go by one list, and the node beyond hears two of them and goes by another";
const SILENT: &str = "the node beyond has heard of a newer list and asks for no second voice";
const ASKS_ON: &str = "the node beyond goes by the list of the three and asks on";

/// What one of the three has answered as a member: its number, its store, and its list.
type Said = (u8, u8, List);

/// What the node beyond can have: its list of the three, and what it keeps of their newer ones.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct Has {
    list: List,
    given: Given,
}

/// All that it can have, with the key of that set.
type Can = (u64, Rc<BTreeSet<Has>>);

/// The lines of a `NODE` with `list`, and the one of the node beyond.
fn lines(list: &List) -> Places {
    let own = (1, FOUR.1);
    let all = (1..=3).zip(list).chain([(FOUR.0, &own)]);
    all.map(|(node, (count, store))| (node.into(), ((*count).into(), (*store).into())))
        .collect()
}

/// A member's disk.
fn member(store: u8, list: List) -> Disk {
    Disk {
        store,
        member: true,
        settled: true,
        list,
    }
}

impl Has {
    /// What it has once it has heard `said`.
    fn hears(&self, (node, store, list): &Said, rules: Variant) -> Self {
        let disk = member(*store, *list);
        let mut has = self.clone();
        let brings = lists::brings(
            FOUR.0.into(),
            [1, 2, 3],
            (&lines(&self.list), &Places::new()),
            &mut has.given,
            (&head(*node, &disk), &here(&disk)),
            rules,
        );
        for (node, (count, store)) in brings.newer {
            has.list[at(small(node))] = (small(count), small(store));
        }
        has
    }

    /// Whether its answer brings the member `node` of `disk` anything.
    fn speaks_to(&self, node: u8, disk: &Disk, rules: Variant) -> bool {
        let own = member(FOUR.1, self.list);
        let listed = Listed {
            node: FOUR.0.into(),
            count: 1,
            store: FOUR.1.into(),
            heard: None,
        };
        let says = Here {
            beyond: Some(vec![Beyond { listed, at: None }]),
            ..here(&own)
        };
        let from = Head {
            node: FOUR.0.into(),
            ..head(1, &own)
        };
        let brings = lists::brings(
            node.into(),
            [1, 2, 3],
            (&lines(&disk.list), &Places::new()),
            &mut Given::default(),
            (&from, &says),
            rules,
        );
        brings != lists::Brings::default()
    }

    /// What is wrong once the three go by `list` and each of them can be heard.
    fn beside(&self, list: &List, rules: Variant) -> Option<&'static str> {
        if self.list == *list && self.given.waits() {
            return Some(ASKS_ON);
        }
        let says = |node: u8| (node, list[at(node)].1, *list);
        for one in 1..=3 {
            let first = self.hears(&says(one), rules);
            if first.list != *list && !first.given.waits() {
                return Some(SILENT);
            }
            let mut others = (1..=3).filter(|other| *other != one);
            if others.any(|other| first.hears(&says(other), rules).list != *list) {
                return Some(APART);
            }
        }
        None
    }
}

/// All that it can have once the three have said `said`, where it could have `before`.
fn can(before: &BTreeSet<Has>, said: &BTreeSet<Said>, rules: Variant) -> Result<Can, &'static str> {
    let mut can = before.clone();
    let mut left: Vec<Has> = before.iter().cloned().collect();
    while let Some(has) = left.pop() {
        let starts = Has {
            given: Given::default(),
            ..has.clone()
        };
        let hears = said.iter().map(|said| has.hears(said, rules));
        for next in hears.chain([starts]) {
            let back = |(before, next): (&(u8, u8), &(u8, u8))| {
                next.0 < before.0 || next.0 == before.0 && next != before
            };
            if has.list.iter().zip(&next.list).any(back) {
                return Err(BACK);
            }
            if can.insert(next.clone()) {
                left.push(next);
            }
        }
    }
    Ok((key(&can), Rc::new(can)))
}

/// A world, what the three have said up to it, and all that the node beyond can have by then.
struct Beside {
    world: World,
    said: BTreeSet<Said>,
    can: Can,
}

/// What the members of `world` say.
fn says(world: &World) -> impl Iterator<Item = Said> + '_ {
    let members = world.machines.iter().filter(|it| it.serves());
    members.map(|it| (it.node, it.disk.store, it.disk.list))
}

impl Beside {
    fn key(&self) -> u64 {
        key(&(&self.world, &self.said, self.can.0))
    }

    /// Whether a store of the number `by` has had `place` on file for `node`.
    fn had(&self, scene: &Scene, by: u8, node: u8, place: (u8, u8)) -> bool {
        // A new store has the number of its machine in it.
        let of = |store: u8| match store {
            1..=3 => store,
            _ => scene.nodes[usize::from(store / 10) - 1],
        };
        let mut wrote = self.world.wrote.iter();
        place.1 <= 3 || wrote.any(|it| of(it.0) == by && (it.1, (it.2, it.3)) == (node, place))
    }

    /// `known` is what [`Has::speaks_to`] and [`Has::beside`] have said before.
    fn fault(
        &self,
        scene: &Scene,
        known: &mut BTreeMap<u64, Option<&'static str>>,
    ) -> Option<&'static str> {
        let rules = scene.rules;
        let said: BTreeSet<Said> = says(&self.world).collect();
        let by_all =
            |list: &List| (1..=3).all(|node| said.contains(&(node, list[at(node)].1, *list)));
        let list = said
            .iter()
            .map(|(_, _, list)| list)
            .find(|list| by_all(list));
        let mut lists = BTreeSet::new();
        for has in self.can.1.iter() {
            let beside = list.and_then(|list| {
                let asked = key(&(has, list));
                *known
                    .entry(asked)
                    .or_insert_with(|| has.beside(list, rules))
            });
            if beside.is_some() {
                return beside;
            }
            if !lists.insert(has.list) {
                continue;
            }
            for (node, store, list) in &said {
                let asked = key(&(has.list, node, list));
                let speaks = || {
                    let speaks = has.speaks_to(*node, &member(*store, *list), rules);
                    speaks.then_some(SPEAKS)
                };
                let speaks = *known.entry(asked).or_insert_with(speaks);
                if speaks.is_some() {
                    return speaks;
                }
            }
            for (node, place) in (1..=3).zip(has.list) {
                let mut others = (1..=3).filter(|other| *other != node);
                if others.any(|other| !self.had(scene, other, node, place)) {
                    return Some(REFUSED);
                }
            }
        }
        self.world.fault(scene)
    }
}

#[derive(Debug, Default)]
struct Tried {
    worlds: usize,
    /// Whether no world is left that was not tried.
    whole: bool,
    /// The lists by which the node beyond has gone.
    lists: BTreeSet<List>,
    fault: Option<&'static str>,
    /// How it came to that.
    trail: Vec<Happens>,
}

/// Every world of `scene` with the node beyond beside it, up to the first fault. With `in_turn` a machine gets its order
/// once each one before it is a member.
fn explore(scene: &Scene, in_turn: bool) -> Tried {
    let world = World::new(scene);
    let first = Has {
        list: world.machines[0].disk.list,
        given: Given::default(),
    };
    let first = BTreeSet::from([first]);
    let start = Beside {
        said: says(&world).collect(),
        world,
        can: (key(&first), Rc::new(first)),
    };
    let mut from: BTreeMap<u64, Option<(u64, Happens)>> = BTreeMap::from([(start.key(), None)]);
    let (mut tried, mut layer) = (Tried::default(), vec![start]);
    let (mut said, mut known, mut cans) = (Known::default(), BTreeMap::new(), BTreeMap::new());
    while !layer.is_empty() && from.len() < MOST {
        let mut behind = Vec::new();
        for before in &layer {
            let here = before.key();
            let mut more = before.world.next(scene, &mut said);
            before.world.mishaps(scene, &mut more);
            for (happens, mut world) in more {
                let waits = |at: usize| {
                    before.world.machines[3..at.max(3)]
                        .iter()
                        .any(|it| !it.disk.member)
                };
                if matches!(happens, Happens::Order(at, _) if in_turn && waits(at)) {
                    continue;
                }
                world.forgets(scene.rules);
                let mut all = before.said.clone();
                all.extend(says(&world));
                let asked = (before.can.0, key(&all));
                let now = cans
                    .entry(asked)
                    .or_insert_with(|| can(&before.can.1, &all, scene.rules));
                let (now, back) = match now {
                    Ok(now) => (now.clone(), None),
                    Err(back) => (before.can.clone(), Some(*back)),
                };
                let next = Beside {
                    world,
                    said: all,
                    can: now,
                };
                let mut to = next.key();
                if from.contains_key(&to) && back.is_none() {
                    continue;
                }
                from.entry(to).or_insert(Some((here, happens)));
                tried.lists.extend(next.can.1.iter().map(|has| has.list));
                tried.fault = back.or_else(|| next.fault(scene, &mut known));
                if tried.fault.is_some() {
                    while let Some((before, happens)) = from[&to] {
                        tried.trail.insert(0, happens);
                        to = before;
                    }
                    return tried;
                }
                behind.push(next);
            }
        }
        layer = behind;
    }
    (tried.worlds, tried.whole) = (from.len(), layer.is_empty());
    tried
}

/// The right rules, in each scene as a whole. It has at least so many worlds, and the node beyond has gone by so many
/// lists: both close below what there were.
fn right(scene: &Scene, in_turn: bool, worlds: usize, lists: usize) {
    let tried = explore(scene, in_turn);
    println!("{tried:?}");
    let whole = tried.whole && tried.worlds >= worlds && tried.lists.len() >= lists;
    assert!(
        tried.fault.is_none() && whole,
        "{worlds} worlds and {lists} lists at least: {tried:?}"
    );
}

#[test]
fn two_orders() {
    right(&scene(TWO_ORDERS, 1, 0, 3), false, 570, 4);
}

#[test]
fn each_of_the_three_replaced_in_turn() {
    right(&scene(IN_TURN, 1, 0, 3), true, 100, 5);
}

#[test]
fn two_machines() {
    right(&scene(TWO_MACHINES, 1, 0, 3), false, 2_370, 3);
}

#[test]
fn a_lost_disk() {
    right(&scene(ONE, 1, 1, 3), false, 580, 3);
}

/// Without the first rule the node beyond brings one of the three a store that only another one has. Without the second
/// it has a store itself that is refused.
#[test]
fn both_rules_for_a_node_beyond_are_needed() {
    for (rules, why) in [
        (Variant::BeyondSpeaksForTheThree, SPEAKS),
        (Variant::BeyondGoesByOne, REFUSED),
    ] {
        let scene = Scene {
            rules,
            ..scene(TWO_ORDERS, 1, 0, 3)
        };
        let tried = explore(&scene, false);
        println!("{rules:?}: {tried:?}");
        assert_eq!(tried.fault, Some(why), "{rules:?}: {tried:?}");
    }
}

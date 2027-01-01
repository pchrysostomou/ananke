//! Each row of the table of a start, and the rules beside the right ones that a row notices.

use std::collections::BTreeMap;

use ananke_raft::store::{MarkerVariant, whole_mark};

use super::super::file::Read;
use super::super::founding::{Here, List, Packet, To};
use super::super::{Peer, Run};
use super::*;

const STORE: u64 = 0x91ab_03c2_d4e5_f607;
const OTHER: u64 = 0x77e0_a1b2_c3d4_e5f6;
const CLUSTER: u64 = 0x5f3a_9c0d_11e2_b7a4;
const IS: Configured = Configured {
    node: 3,
    founding: 0x1a2b_3c4d,
    three: [1, 2, 3],
};

fn node(standing: Standing) -> NodeFile {
    let run = Run {
        count: 17,
        random: 0x9c0d_11e2,
    };
    let itself = Peer {
        count: 2,
        store: STORE,
        run,
        at: "10.0.0.3:7101".to_owned(),
    };
    NodeFile {
        node: IS.node,
        cluster: CLUSTER,
        store: STORE,
        count: 2,
        run,
        standing,
        rebuilt: false,
        founding: IS.founding,
        peers: BTreeMap::from([(3, itself)]),
        gave_up: Vec::new(),
    }
}

/// An engine directory of the configured name with this marker, and nothing else beside it.
fn engine(marker: Option<Vec<u8>>, bare: bool) -> EngineSays {
    EngineSays {
        newest: Some((0, Marker::of(marker.as_deref()))),
        first: Some(EngineDir { marker, bare }),
        others: false,
    }
}

fn whole(store: u64) -> EngineSays {
    engine(Some(whole_mark(Some(store), MarkerVariant::Correct)), false)
}

fn there(node: Option<NodeFile>, engine: EngineSays) -> Found {
    let says = |node| NodeSays::Read(Read::Whole(node));
    Found::There {
        node: node.map_or(NodeSays::Missing, says),
        engine,
    }
}

/// What node `node` says while it waits for these.
fn waits_for(node: u64, (one, other): (u64, u64), cluster: u64) -> Action {
    Action::Say(TraceEvent::NodeWaits {
        node,
        first: 1,
        one,
        other,
        cluster,
    })
}

/// The state after a start that found this, and what it does, without what it says. One that waits also
/// says for whom: for the first of the three.
fn start(found: Found, variant: Variant) -> (State, Vec<Action>) {
    let mut state = State::new(IS, 7, variant);
    assert_eq!(state.step(Event::Start), [Action::Look]);
    let mut actions = state.step(Event::Found(found));
    let Action::Say(TraceEvent::NodeIs { does, .. }) = actions.remove(0) else {
        panic!("a start says first what it found");
    };
    let ends = matches!(actions.last(), Some(Action::End(_)));
    assert_eq!(does == "ends", ends, "{does}: {actions:?}");
    if does == "waits" {
        let cluster = state.node().map_or(0, |node| node.cluster);
        assert_eq!(actions.remove(0), waits_for(3, (1, 0), cluster));
    }
    (state, actions)
}

fn does(found: Found) -> Vec<Action> {
    start(found, Variant::Correct).1
}

fn ends(why: End) -> Vec<Action> {
    vec![Action::End(why)]
}

const NOTHING: [Action; 0] = [];

#[test]
fn rows_1_2_and_5_end_with_what_the_system_says() {
    assert_eq!(does(Found::NoDirectory), ends(End::NoDirectory));
    assert_eq!(does(Found::Locked), ends(End::Locked));
    let error = || "error 5".to_owned();
    assert_eq!(does(Found::Unreadable(error())), ends(End::Disk(error())));
}

#[test]
fn row_3_waits_on_a_blank_disk_and_founds_nothing() {
    let blank = || there(None, EngineSays::default());
    let (mut state, actions) = start(blank(), Variant::Correct);
    assert_eq!(actions, NOTHING);
    // Each minute it looks, and says it again.
    assert_eq!(state.step(Event::Minute), [Action::Look]);
    let again = state.step(Event::Found(blank()));
    let says = |actions: &[Action]| match actions {
        [Action::Say(TraceEvent::NodeIs { does: "waits", .. }), waits] => waits.clone(),
        _ => panic!("{actions:?}"),
    };
    assert_eq!(says(&again), waits_for(3, (1, 0), 0));
    // It is not the first of the three, so it takes no order, and it asks nobody by itself.
    let asked = Asked {
        order: Order::Init,
        give_up: None,
    };
    let told = state.step(Event::Order(asked, 5));
    assert_eq!(told, [Action::Tell(Told::NotFirst(1))]);
    assert_eq!(state.step(Event::Second(5)), NOTHING);
    // The disk is there now, whatever is on it.
    for found in [
        there(Some(node(Standing::Member)), whole(STORE)),
        there(None, whole(STORE)),
        Found::NoDirectory,
    ] {
        let mut state = state.clone();
        let actions = state.step(Event::Found(found));
        assert_eq!(actions.last(), Some(&Action::End(End::AnotherDisk)));
        assert_eq!(state.step(Event::Minute), NOTHING);
    }
    let (_, broken) = start(blank(), Variant::BlankFounds);
    assert_eq!(broken, [Action::Run(None)]);
}

#[test]
fn row_4_ends_on_an_engine_without_a_name() {
    let ranges = EngineSays {
        others: true,
        ..EngineSays::default()
    };
    for engine in [whole(STORE), engine(None, true), ranges] {
        assert_eq!(does(there(None, engine)), ends(End::NoName));
    }
}

#[test]
fn row_6_ends_on_a_damaged_file() {
    let found = Found::There {
        node: NodeSays::Read(Read::Damaged),
        engine: whole(STORE),
    };
    assert_eq!(does(found), ends(End::Damaged));
}

#[test]
fn row_6a_ends_on_what_a_later_version_wrote_and_tells_nobody_to_give_it_up() {
    let mark = b"ananke raft store form 2\n".to_vec();
    let later = engine(Some(mark), false);
    let form_2 = Found::There {
        node: NodeSays::Read(Read::Later(2)),
        engine: EngineSays::default(),
    };
    let damaged = Found::There {
        node: NodeSays::Read(Read::Damaged),
        engine: later.clone(),
    };
    let member = there(Some(node(Standing::Member)), later.clone());
    let joining = there(Some(node(Standing::Joining(Order::Init))), later.clone());
    for found in [form_2, damaged, member, joining, there(None, later)] {
        assert_eq!(does(found), ends(End::Later(2)));
    }
    let text = End::Later(2).to_string();
    assert!(text.contains("healthy") && !text.contains("give"), "{text}");
}

#[test]
fn row_7_goes_on_with_its_own_engine_and_ends_on_any_other() {
    let began = node(Standing::Joining(Order::Init));
    let next = began.clone().started(7);
    let written = Action::Write(next.clone());
    let anew = [
        written.clone(),
        Action::RemoveEngine(STORE),
        Action::MakeEngine(STORE),
    ];
    let own = |engine: EngineSays| does(there(Some(began.clone()), engine));
    for engine in [EngineSays::default(), whole(STORE)] {
        assert_eq!(own(engine), std::slice::from_ref(&written));
    }
    assert_eq!(own(engine(None, true)), anew);
    let joining = joining_mark(STORE);
    for cut in 0..=joining.len() {
        let bare = engine(Some(joining[..cut].to_vec()), true);
        assert_eq!(own(bare), anew, "cut {cut}");
    }
    assert_eq!(own(engine(Some(joining.clone()), false)), anew);

    // Each of these is another store's, or nobody can say whose.
    let elsewhere = EngineSays {
        others: true,
        ..whole(STORE)
    };
    let foreign = [
        whole(OTHER),
        engine(Some(whole_mark(None, MarkerVariant::Correct)), false),
        engine(Some(joining_mark(OTHER)), true),
        engine(Some(b"ananke raft store lost\na hole\n".to_vec()), false),
        engine(Some(joining[..20].to_vec()), false),
        engine(None, false),
        elsewhere,
    ];
    for engine in foreign {
        let found = there(Some(began.clone()), engine.clone());
        assert_eq!(does(found.clone()), ends(End::AnotherEngine), "{engine:?}");
        assert_eq!(start(found, Variant::RemovesByPath).1, anew);
    }
    for (engine, broken) in [
        (whole(OTHER), vec![written.clone()]),
        (engine(Some(joining_mark(OTHER)), true), anew.to_vec()),
    ] {
        let found = there(Some(began.clone()), engine);
        assert_eq!(start(found, Variant::EngineNotCompared).1, broken);
    }
    // A cut engine that nobody takes for his own ends every start of the node.
    for cut in [
        engine(None, true),
        engine(Some(joining[..9].to_vec()), true),
    ] {
        let found = there(Some(began.clone()), cut);
        let (_, broken) = start(found, Variant::CutEngineIsForeign);
        assert_eq!(broken, ends(End::AnotherEngine));
    }
}

#[test]
fn row_7_only_waits_where_the_file_is_of_another_node_or_founding() {
    // Any other order ends the start there too: row 8.
    {
        let mut other = node(Standing::Joining(Order::Init));
        other.node = 2;
        let mut corrected = node(Standing::Joining(Order::Init));
        corrected.founding = 5;
        for began in [other, corrected] {
            let found = || there(Some(began.clone()), engine(None, true));
            let (mut state, actions) = start(found(), Variant::Correct);
            assert_eq!(actions, NOTHING);
            assert_eq!(state.node(), Some(&began));
            assert_eq!(state.step(Event::Minute), [Action::Look]);
            // It says for whom it waits, and does nothing.
            let waits = waits_for(3, (1, 0), began.cluster);
            assert_eq!(state.step(Event::Found(found())), [waits]);
        }
    }
}

#[test]
fn row_8_ends_and_removes_no_engine() {
    let found = there(
        Some(node(Standing::Joining(Order::Restore))),
        engine(Some(joining_mark(STORE)), false),
    );
    assert_eq!(does(found), ends(End::CannotRestore));
}

/// A later version has begun an `add` here. A `replace` goes on since D-321 ([`mod@super::super::ordered`]). Whatever is there and whatever the file says, this
/// version makes nothing of it. Before D-318 such a start went on as a founding: with the list it made an engine
/// that had nothing, and a member's word made it a member.
// D-318
#[test]
fn row_8_ends_on_every_order_but_a_founding() {
    for order in [Order::Add] {
        for (listed, engine) in [(true, EngineSays::default()), (false, whole(STORE))] {
            for (node, founding) in [(3, IS.founding), (2, IS.founding), (3, 5)] {
                let mut began = joined(3, listed);
                began.standing = Standing::Joining(order);
                (began.node, began.founding) = (node, founding);
                let says = does(there(Some(began), engine.clone()));
                let ended = says == ends(End::CannotFinish(order, node));
                assert!(
                    ended,
                    "`joining {}` goes on as a founding: {says:?}",
                    order.as_str()
                );
            }
        }
    }
    let mut began = joined(3, true);
    began.standing = Standing::Joining(Order::Replace);
    let found = there(Some(began), EngineSays::default());
    let (mut state, broken) = start(found, Variant::ReplaceFounds);
    let makes = matches!(broken[..], [Action::Write(_), Action::MakeEngine(STORE)]);
    assert!(makes, "the start of before: {broken:?}");
    state.step(Event::Done);
    state.step(Event::Second(8));
    let member = Here {
        member: true,
        ..says(1, true)
    };
    let runs = state.step(answer(member));
    let runs = matches!(&runs[..], [Action::Write(node), Action::Run(Some(STORE))]
        if node.standing == Standing::Member);
    assert!(runs, "a member that has forgotten everything");
}

#[test]
fn rows_9_and_10_end_on_the_directory_of_another_node_or_cluster() {
    let mut other = node(Standing::Member);
    other.node = 2;
    let found = there(Some(other), whole(STORE));
    assert_eq!(does(found), ends(End::AnotherNode(2)));
    let mut elsewhere = node(Standing::Member);
    elsewhere.founding = 5;
    let found = there(Some(elsewhere), whole(STORE));
    assert_eq!(does(found), ends(End::AnotherFounding));
}

#[test]
fn rows_11_and_12_end_where_the_engine_is_gone_or_another_one() {
    let member = |engine| there(Some(node(Standing::Member)), engine);
    let unmarked = engine(None, false);
    for engine in [EngineSays::default(), engine(None, true), unmarked] {
        assert_eq!(does(member(engine)), ends(End::EngineGone));
    }
    let nameless = engine(Some(whole_mark(None, MarkerVariant::Correct)), false);
    for engine in [whole(OTHER), nameless] {
        assert_eq!(does(member(engine.clone())), ends(End::AnotherEngine));
        let (_, broken) = start(member(engine), Variant::EngineNotCompared);
        assert!(matches!(broken.last(), Some(Action::Run(Some(_)))));
    }
}

#[test]
fn rows_13_and_14_run_with_the_start_on_the_disk_first() {
    let later = |marker| EngineSays {
        others: true,
        newest: Some((1, marker)),
        ..engine(Some(b"ananke raft store lost\na hole\n".to_vec()), false)
    };
    let cut_off = later(Marker::Absent);
    let runs = |next: &NodeFile| [Action::Write(next.clone()), Action::Run(Some(next.store))];
    // Each engine but the first is one that was built after a loss, or that this start will build.
    let mut next = node(Standing::Member).started(7);
    for engine in [
        whole(STORE),
        engine(Some(b"ananke raft store lost\na hole\n".to_vec()), false),
        later(Marker::Whole(Some(STORE))),
        later(Marker::Lost("a table is gone".to_owned())),
        cut_off.clone(),
    ] {
        next.rebuilt = engine != whole(STORE);
        let found = there(Some(node(Standing::Member)), engine);
        let (mut state, actions) = start(found, Variant::Correct);
        assert_eq!(actions, runs(&next));
        // The new run counts once it is on the disk.
        assert_eq!(state.node(), Some(&node(Standing::Member)));
        assert_eq!(state.step(Event::Done), NOTHING);
        assert_eq!(state.node(), Some(&next));
        assert_eq!(state.step(Event::Minute), NOTHING);
    }
    // Once written down it stays, wherever the engine stands. The name alone forgets it.
    let mut rebuilt = node(Standing::Member);
    rebuilt.rebuilt = true;
    let found = || there(Some(rebuilt.clone()), whole(STORE));
    assert_eq!(does(found()), runs(&rebuilt.clone().started(7)));
    let (_, broken) = start(found(), Variant::RebuiltByName);
    assert_eq!(broken, runs(&node(Standing::Member).started(7)));
    let found = there(Some(node(Standing::Member)), cut_off);
    let (_, broken) = start(found, Variant::NoMarkerIsGone);
    assert_eq!(broken, ends(End::EngineGone));
}

#[test]
fn a_step_that_fails_ends_the_start() {
    let full = || "no room".to_owned();
    for (failure, why) in [
        (Failure::NotMine, End::AnotherDisk),
        (Failure::NoRoom(full()), End::NoRoom(full())),
        (Failure::Disk(full()), End::Disk(full())),
    ] {
        let found = there(Some(node(Standing::Member)), whole(STORE));
        let (mut state, _) = start(found, Variant::Correct);
        let actions = state.step(Event::Failed(failure));
        assert_eq!(actions.last(), Some(&Action::End(why)));
        // What was not written does not count.
        assert_eq!(state.node(), Some(&node(Standing::Member)));
    }
}

/// What the node `node` with a blank disk does when it is told to ask, and hears an answer to the question
/// `question`, where 8 is the open one: the first of the three has begun a founding.
// D-309
fn hears(node: u64, question: u64) -> [Vec<Action>; 2] {
    let is = Configured { node, ..IS };
    let mut state = State::new(is, 7, Variant::Correct);
    state.step(Event::Start);
    state.step(Event::Found(there(None, EngineSays::default())));
    let begun = Here {
        node: 1,
        store: OTHER,
        cluster: 5,
        member: false,
        founding: IS.founding,
        list: None,
        has: false,
        given_up: false,
    };
    let at = || "10.0.0.1:7000".to_owned();
    let asks = state.step(Event::Packet(at(), Packet::Found, 8));
    let goes = state.step(Event::Packet(at(), Packet::Here(question, begun), 9));
    [asks, goes]
}

// D-309
#[test]
fn an_answer_counts_for_the_open_question_alone() {
    let ask = Action::Send(To::Place("10.0.0.1:7000".to_owned()), Packet::Ask(8, 0));
    let [asks, goes] = hears(3, 8);
    assert_eq!(asks, [ask]);
    let joins = matches!(goes.as_slice(), [Action::Write(node)] if node.cluster == 5);
    assert!(joins, "an answer to the open question: {goes:?}");
    let [_, goes] = hears(3, 7);
    assert_eq!(goes, NOTHING, "an answer to a question that is not open");
}

// D-309
#[test]
fn a_node_beyond_the_three_founds_with_nobody() {
    let [_, goes] = hears(4, 8);
    assert_eq!(goes, NOTHING, "node 4 goes to a founding of the three");
}

/// Node 1, the first of the three.
const FIRST: Configured = Configured { node: 1, ..IS };

fn list() -> List {
    List::from([(1, 11), (2, 12), (3, STORE)])
}

/// The `NODE` of node `id` that joins `CLUSTER`, with the list or without it.
fn joined(id: u64, listed: bool) -> NodeFile {
    let peer = |(of, store): (&u64, &u64)| {
        let peer = Peer {
            count: 1,
            store: *store,
            run: Run::default(),
            at: "-".to_owned(),
        };
        (*of, peer)
    };
    let known = list();
    let known = known.iter().filter(|(of, _)| listed || **of == id);
    NodeFile {
        node: id,
        store: list()[&id],
        peers: known.map(peer).collect(),
        ..node(Standing::Joining(Order::Init))
    }
}

/// The packet in which node `id` of that cluster answers the question 8.
fn says(id: u64, listed: bool) -> Here {
    Here {
        node: id,
        store: list()[&id],
        cluster: CLUSTER,
        member: false,
        founding: IS.founding,
        list: listed.then(list),
        has: listed,
        given_up: false,
    }
}

fn answer(here: Here) -> Event {
    Event::Packet("10.0.0.1:7000".to_owned(), Packet::Here(8, here), 9)
}

/// The node of this configuration on this disk, where it waits and has asked the question 8.
fn waiting(is: Configured, node: NodeFile, engine: EngineSays) -> State {
    let mut state = State::new(is, 7, Variant::Correct);
    state.step(Event::Start);
    state.step(Event::Found(there(Some(node), engine)));
    if matches!(state.at, At::Doing(..)) {
        state.step(Event::Done);
    }
    state.step(Event::Second(8));
    state
}

/// A node that joins says for whom it waits as its wait begins, and at the look of each minute: one behind
/// the first of the three for that one, and first itself for who of the two others has not done its part. A
/// blank first node waits for its order, and with it for the others too.
// D-310
#[test]
fn a_node_that_waits_says_for_whom() {
    for (is, whom) in [(IS, (1, 0)), (FIRST, (2, 3))] {
        let mut state = State::new(is, 7, Variant::Correct);
        state.step(Event::Start);
        let found = there(Some(joined(is.node, false)), EngineSays::default());
        let actions = state.step(Event::Found(found));
        assert!(matches!(actions[1..], [Action::Write(_)]), "{actions:?}");
        let waits = waits_for(is.node, whom, CLUSTER);
        assert_eq!(state.step(Event::Done), std::slice::from_ref(&waits));
        let look = |state: &mut State| {
            assert_eq!(state.step(Event::Minute), [Action::Look]);
            let found = there(state.node().cloned(), EngineSays::default());
            state.step(Event::Found(found))
        };
        assert_eq!(look(&mut state), [waits]);
        if is == FIRST {
            state.step(Event::Second(8));
            assert_eq!(state.step(answer(says(2, false))), NOTHING);
            assert_eq!(look(&mut state), [waits_for(1, (3, 0), CLUSTER)]);
        }
    }
    let blank = || there(None, EngineSays::default());
    let mut state = State::new(FIRST, 7, Variant::Correct);
    state.step(Event::Start);
    let says = |state: &mut State| state.step(Event::Found(blank())).pop();
    assert_eq!(says(&mut state), Some(waits_for(1, (1, 0), 0)));
    let asked = Asked {
        order: Order::Init,
        give_up: None,
    };
    assert_eq!(state.step(Event::Order(asked, 5)), NOTHING);
    assert_eq!(says(&mut state), Some(waits_for(1, (2, 3), 0)));
}

/// A start that was cut off behind the engine and before the list finds the engine whole. The list comes
/// again, and no other engine is made: `Disk::make_engine` makes none over a whole one, and that would end
/// this node at each start.
// D-309
#[test]
fn a_node_that_has_its_engine_takes_the_list_and_makes_no_other() {
    let hears = |engine| {
        let mut state = waiting(IS, joined(3, false), engine);
        let actions = state.step(answer(says(1, true)));
        state.step(Event::Done);
        (actions, state.here(0).has)
    };
    let (makes, has) = hears(EngineSays::default());
    let both = matches!(makes[..], [Action::MakeEngine(STORE), Action::Write(_)]);
    assert!(both && has, "{makes:?}");
    let (writes, has) = hears(whole(STORE));
    let list = matches!(&writes[..], [Action::Write(node)] if node.peers.len() == 3);
    assert!(list && has, "{writes:?}");
}

/// `NODE` is another node's, or of another `[cluster]`. Its node writes nothing and runs nothing, though the
/// list and a member's word would make its own node a member.
// D-309
#[test]
fn a_node_on_the_disk_of_another_one_writes_nothing() {
    let hears = |began: NodeFile| {
        let engine = whole(began.store);
        let member = Here {
            member: true,
            ..says(1, true)
        };
        waiting(IS, began, engine).step(answer(member))
    };
    let mut corrected = joined(3, true);
    corrected.founding = 5;
    for began in [joined(2, true), corrected] {
        assert_eq!(hears(began.clone()), NOTHING, "{began:?}");
    }
    let runs = hears(joined(3, true));
    let runs = matches!(runs[..], [Action::Write(_), Action::Run(Some(STORE))]);
    assert!(runs, "its own disk");
}

/// What a node says of a `NODE` that is another node's, or of another `[cluster]`: nothing of one without a
/// list, or whose engine is not whole, so that an order is taken once all files are right. A list with its
/// engine binds, under the number that the node has now.
// D-309
#[test]
fn a_list_binds_on_the_disk_of_another_node_too() {
    let corrected = Configured { founding: 5, ..IS };
    // The three of the file can be others too by now.
    let moved = Configured {
        three: [3, 4, 5],
        ..corrected
    };
    for (is, began) in [(corrected, 3), (moved, 3), (IS, 2)] {
        let stands = |listed, engine| waiting(is, joined(began, listed), engine).here(0);
        let blank = Here {
            store: 0,
            cluster: 0,
            founding: is.founding,
            ..says(3, false)
        };
        let whole = whole(list()[&began]);
        assert_eq!(stands(false, whole.clone()), blank);
        assert_eq!(stands(false, EngineSays::default()), blank);
        assert_eq!(stands(true, EngineSays::default()), blank);
        let bound = Here {
            store: list()[&began],
            ..says(3, true)
        };
        assert_eq!(stands(true, whole), bound);
    }
}

/// First counts who has its list by the stores that stand on it. The disk of node 2 in the machine of
/// node 3 does not speak for node 3.
// D-309
#[test]
fn a_list_counts_for_the_store_that_stands_on_it() {
    let hears = |third: Here| {
        let mut state = waiting(FIRST, joined(1, true), whole(11));
        assert_eq!(state.step(answer(says(2, true))), NOTHING);
        state.step(answer(third))
    };
    let another = Here {
        node: 3,
        ..says(2, true)
    };
    assert_eq!(hears(another), NOTHING);
    let founded = hears(says(3, true));
    let founded = matches!(founded[..], [Action::Write(_), Action::Run(Some(11))]);
    assert!(founded, "both others have the list");
}

/// An order is refused while an older founding of first's own is without a list. That one goes on as it
/// was: first says for whom it waits, and a node that was heard with the order, in another cluster, does
/// not get into the list.
// D-309
#[test]
fn a_refused_order_leaves_the_older_founding_as_it_was() {
    let mut state = waiting(FIRST, joined(1, false), EngineSays::default());
    let asked = Asked {
        order: Order::Init,
        give_up: None,
    };
    assert_eq!(state.step(Event::Order(asked, 40)), NOTHING);
    let waits = |state: &mut State| state.step(Event::Second(8)).pop();
    assert_eq!(waits(&mut state), Some(Action::Tell(Told::Waits(2, 3))));
    let elsewhere = Here {
        cluster: 5,
        ..says(2, true)
    };
    assert_eq!(state.step(answer(elsewhere)), NOTHING);
    let refused = state.step(answer(says(3, false)));
    assert_eq!(refused, [Action::Tell(Told::Held(2, 5))]);
    assert_eq!(waits(&mut state), Some(Action::Tell(Told::Waits(2, 3))));
    assert_eq!(state.step(answer(says(3, false))), NOTHING);
    assert_eq!(waits(&mut state), Some(Action::Tell(Told::Waits(2, 0))));
    let written = state.step(answer(says(2, false)));
    let listed = |node: &NodeFile| node.peers.len() == 3;
    let list =
        matches!(&written[..], [Action::Write(node), Action::MakeEngine(11)] if listed(node));
    assert!(list, "both have joined: {written:?}");
}

/// The disk of node 1 is lost, node 2 has the list and node 3 is a member already. An order at node 1 hears of
/// the member, and not that the cluster can be given up.
// D-310
#[test]
fn a_member_is_named_before_a_list() {
    let mut state = State::new(FIRST, 7, Variant::Correct);
    state.step(Event::Start);
    state.step(Event::Found(there(None, EngineSays::default())));
    let asked = Asked {
        order: Order::Init,
        give_up: None,
    };
    assert_eq!(state.step(Event::Order(asked, 40)), NOTHING);
    state.step(Event::Second(8));
    assert_eq!(state.step(answer(says(2, true))), NOTHING);
    let member = Here {
        member: true,
        ..says(3, true)
    };
    let refused = state.step(answer(member));
    assert_eq!(refused, [Action::Tell(Told::Member(3, CLUSTER))]);
}

/// An order gives up the founding that this disk drew. The list on the disk of node 2 is another first
/// node's: with that disk in the machine of node 1, only a person's word takes it out of that founding.
/// Without that word it goes on with nothing, and says no more.
// D-309
#[test]
fn an_order_gives_up_what_this_disk_drew_and_nothing_else() {
    let orders = |is: Configured, began: NodeFile, engine, give_up| {
        let mut state = waiting(is, began, engine);
        let asked = Asked {
            order: Order::Init,
            give_up,
        };
        assert_eq!(state.step(Event::Order(asked, 40)), NOTHING);
        state.step(Event::Second(8));
        let blank = |id| Here {
            node: id,
            store: 0,
            cluster: 0,
            founding: is.founding,
            ..says(1, false)
        };
        assert_eq!(state.step(answer(blank(is.three[1]))), NOTHING);
        let does = state.step(answer(blank(is.three[2])));
        if matches!(does[..], [Action::Tell(_)]) {
            assert_eq!(state.step(Event::Second(8)), NOTHING);
        }
        does
    };
    let of = |node: u64| whole(list()[&node]);
    let refused = orders(FIRST, joined(2, true), of(2), None);
    assert_eq!(refused, [Action::Tell(Told::Held(1, CLUSTER))]);
    // Node 2 has the list of node 1, and is the first of another three by now.
    let moved = |node| Configured {
        node,
        founding: 5,
        three: [node, 4, 5],
    };
    let refused = orders(moved(2), joined(2, true), of(2), None);
    assert_eq!(refused, [Action::Tell(Told::Held(2, CLUSTER))]);
    // The others can have a list whose engine first has removed, and then a crash came.
    let older = NodeFile {
        founding: 5,
        ..joined(1, true)
    };
    let (none, given) = (EngineSays::default, Some(CLUSTER));
    for (is, began, engine, give_up, gave_up) in [
        (FIRST, joined(2, true), of(2), given, &[CLUSTER][..]),
        (FIRST, joined(1, true), of(1), None, &[CLUSTER]),
        (FIRST, older.clone(), of(1), None, &[CLUSTER]),
        (FIRST, older, none(), None, &[CLUSTER]),
        (FIRST, joined(2, true), none(), None, &[]),
        (FIRST, joined(1, false), none(), None, &[]),
        (moved(1), joined(1, true), of(1), None, &[CLUSTER]),
        (moved(1), joined(1, true), none(), None, &[CLUSTER]),
        (moved(2), joined(2, true), of(2), given, &[CLUSTER]),
        (moved(2), joined(2, true), none(), None, &[]),
    ] {
        let does = orders(is, began, engine, give_up);
        let [Action::RemoveEngine(_), Action::Write(node), ..] = &does[..] else {
            panic!("{does:?}");
        };
        assert_eq!(
            (node.node, &node.gave_up[..]),
            (is.node, gave_up),
            "{does:?}"
        );
    }
}

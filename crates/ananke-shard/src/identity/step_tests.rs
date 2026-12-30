//! Each row of the table of a start, and the rules beside the right ones that a row notices.

use std::collections::BTreeMap;

use ananke_raft::store::{MarkerVariant, whole_mark};

use super::super::file::Read;
use super::super::founding::{Here, Packet, To};
use super::super::{Peer, Run};
use super::*;

const STORE: u64 = 0x91ab_03c2_d4e5_f607;
const OTHER: u64 = 0x77e0_a1b2_c3d4_e5f6;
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
        cluster: 0x5f3a_9c0d_11e2_b7a4,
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

/// The state after a start that found this, and what it does, without what it says.
fn start(found: Found, variant: Variant) -> (State, Vec<Action>) {
    let mut state = State::new(IS, 7, variant);
    assert_eq!(state.step(Event::Start), [Action::Look]);
    let mut actions = state.step(Event::Found(found));
    let Action::Say(TraceEvent::NodeIs { does, .. }) = actions.remove(0) else {
        panic!("a start says first what it found");
    };
    let ends = matches!(actions.last(), Some(Action::End(_)));
    assert_eq!(does == "ends", ends, "{does}: {actions:?}");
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
    assert!(matches!(again.as_slice(), [Action::Say(_)]), "{again:?}");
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
    for order in [Order::Init, Order::Replace, Order::Add] {
        let mut other = node(Standing::Joining(order));
        other.node = 2;
        let mut corrected = node(Standing::Joining(order));
        corrected.founding = 5;
        for began in [other, corrected] {
            let found = || there(Some(began.clone()), engine(None, true));
            let (mut state, actions) = start(found(), Variant::Correct);
            assert_eq!(actions, NOTHING);
            assert_eq!(state.node(), Some(&began));
            assert_eq!(state.step(Event::Minute), [Action::Look]);
            assert_eq!(state.step(Event::Found(found())), NOTHING);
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

//! The order `replace` at a node, with two others that always answer by the list with the old store (D-323).

use std::collections::VecDeque;

use super::super::founding::{Asked, Packet, To};
use super::super::head::{self, Head, Is, Kind, Listed};
use super::super::step::{Configured, End, Event, Found, NodeSays};
use super::super::{Order, Run, Variant, file};
use super::*;

const IS: Configured = Configured {
    node: 3,
    founding: 4,
    three: [1, 2, 3],
};

/// A start that finds this. It says first what it found, and that is left out.
fn starts(node: Option<NodeFile>) -> (State, Vec<Action>) {
    let mut state = State::new(IS, 7, Variant::Correct);
    state.step(Event::Start);
    let read = |node| NodeSays::Read(file::Read::Whole(node));
    let found = Found::There {
        node: node.map_or(NodeSays::Missing, read),
        engine: EngineSays::default(),
    };
    let actions = state.step(Event::Found(found));
    let does = actions.into_iter();
    let does = does.filter(|action| !matches!(action, Action::Say(_)));
    (state, does.collect())
}

fn order(node: u64) -> Event {
    Event::Replace(Replaces { node, gone: false })
}

/// The answer of `node`, whose process is of a cluster where it is `is`.
fn says(node: u64, question: u64, is: Is, fresh: u64) -> Event {
    let member = is != Is::Blank;
    let head = Head {
        kind: Kind::Here,
        cluster: if member { 9 } else { 0 },
        node,
        store: if member { 100 + node } else { 0 },
        run: Run {
            count: 1,
            random: 1,
        },
        to: 0,
        counts: [u16::from(member); 3],
    };
    let list = IS.three.map(|node| Listed {
        node,
        count: u16::from(member),
        store: if member { 100 + node } else { 0 },
        heard: None,
    });
    let here = head::Here {
        question,
        is,
        reads: head::FORM,
        given_up: false,
        founding: IS.founding,
        unsettled: Some(0),
        list,
        beyond: Some(Vec::new()),
    };
    Event::Answer(head, here, fresh)
}

/// What a node has done: what it has written, for what it waited by its trace, and how many packets it has sent.
#[derive(Debug, Default)]
struct Did {
    written: Vec<NodeFile>,
    waits: Vec<(&'static str, u64)>,
    asks: usize,
    takes: usize,
    /// What whoever typed it has heard, each once, with the packets `Take` that had gone out by then.
    told: Vec<(Told, usize)>,
}

/// Runs `state` from the second `from` on for twenty, with two others that are `is` and answer each question at once.
fn runs(state: &mut State, from: u64, is: Is) -> Did {
    let mut did = Did::default();
    for second in from..from + 20 {
        let fresh = 1000 * second + 1;
        let mut todo = VecDeque::from(state.step(Event::Second(fresh)));
        while let Some(action) = todo.pop_front() {
            match action {
                Action::Say(TraceEvent::NodeReplaceWaits { why, of, .. }) => {
                    did.waits.push((why, of));
                }
                Action::Send(To::Node(node), Packet::Ask(question, _)) => {
                    did.asks += 1;
                    todo.extend(state.step(says(node, question, is, fresh + node)));
                }
                Action::Send(_, Packet::Take(_)) => did.takes += 1,
                Action::Tell(told) if did.told.last().is_none_or(|(last, _)| *last != told) => {
                    did.told.push((told, did.takes));
                }
                Action::Tell(_) => {}
                Action::Write(node) => {
                    did.written.push(node);
                    todo.extend(state.step(Event::Done));
                }
                other => panic!("nobody waits for {other:?}"),
            }
        }
    }
    did
}

const MEMBER: Is = Is::Stands(Standing::Member);

// D-323
#[test]
fn a_replace_is_taken_for_the_nodes_own_number_alone() {
    let (mut state, _) = starts(None);
    let told = state.step(order(2));
    let another = "node 3 takes the order of node 2";
    assert_eq!(told, [Action::Tell(Told::OtherNode(3))], "{another}");
    assert_eq!(runs(&mut state, 1, MEMBER).asks, 0, "{another}");
    assert_eq!(state.step(order(3)), []);
    let did = runs(&mut state, 21, MEMBER);
    let written = did.written.iter().map(|node| (node.count, node.standing));
    let joins = (2, Standing::Joining(Order::Replace));
    assert_eq!(written.collect::<Vec<_>>(), [joins]);
}

/// The two others go on answering by the old list, so the order does not come to its end.
// D-323
#[test]
fn an_order_that_comes_again_goes_on_with_the_store_that_was_drawn() {
    let (mut state, _) = starts(None);
    assert_eq!(state.step(order(3)), []);
    let did = runs(&mut state, 1, MEMBER);
    assert_eq!(did.written.len(), 1);
    assert!(did.takes > 0, "{did:?}");
    assert_eq!(state.step(order(3)), []);
    let again = runs(&mut state, 21, MEMBER);
    assert_eq!(again.written, [], "an order that comes again begins anew");
    assert!(again.takes > 0, "{again:?}");
}

// D-323
#[test]
fn the_trace_says_for_what_an_order_waits_as_it_changes() {
    let (mut state, _) = starts(None);
    state.step(order(3));
    let waits = runs(&mut state, 1, MEMBER).waits;
    // Once it says `Take`, it waits for the answers to that.
    let changes = [("answer", 1), ("quiet", 0), ("answer", 1)];
    assert_eq!(waits, changes, "each change is said once");
}

/// Whoever typed it hears each step: nobody is named before the first question, and that the store is written is said
/// before the first `Take`.
// D-324
#[test]
fn whoever_typed_an_order_hears_for_what_it_waits_and_when_the_old_disk_is_worthless() {
    let (mut state, _) = starts(None);
    state.step(order(3));
    let told = runs(&mut state, 1, MEMBER).told;
    let says = [
        (Told::Replaces(false, None), 0),
        (Told::Replaces(false, Some(Waits::Quiet)), 0),
        (Told::Replaces(true, None), 0),
        (Told::Replaces(true, Some(Waits::Answer(1))), 2),
    ];
    assert_eq!(told, says, "what it hears");
    // An `init` hears the same, since nothing is founded beside it.
    let init = Asked {
        order: Order::Init,
        give_up: None,
    };
    let told = state.step(Event::Order(init, 9));
    let under_way = Told::Replaces(true, Some(Waits::Answer(1)));
    assert_eq!(told, [Action::Tell(under_way)], "beside an `init`");
}

/// A node that has the order to found a cluster on its disk is no blank one, and says which cluster that is.
// D-324
#[test]
fn a_node_at_a_founding_says_so_to_whoever_types_replace() {
    let (mut state, _) = starts(None);
    state.step(order(3));
    let written = runs(&mut state, 1, MEMBER).written;
    let mut founds = written[0].clone();
    (founds.standing, founds.cluster) = (Standing::Joining(Order::Init), 8);
    let (mut state, _) = starts(Some(founds));
    state.step(Event::Done);
    assert_eq!(state.step(order(3)), [Action::Tell(Told::Founds(8))]);
}

/// Two others of no cluster. Whoever typed it waits for an `init`, and the node is as before the order.
// D-323
#[test]
fn an_order_that_waiting_does_not_help_ends() {
    let (mut state, _) = starts(None);
    state.step(order(3));
    let did = runs(&mut state, 1, Is::Blank);
    assert_eq!(did.waits, [("answer", 1), ("no cluster", 0)]);
    assert_eq!(did.asks, 2, "an order goes on that waiting does not help");
    // D-324: it says so to whoever typed it, and nothing behind that.
    let end = Told::Replaces(false, Some(Waits::NoCluster));
    let told: Vec<Told> = did.told.into_iter().map(|(told, _)| told).collect();
    assert_eq!(
        told,
        [Told::Replaces(false, None), end],
        "who typed it hears the end"
    );
}

/// Its store is on the lists of others perhaps, so it asks on, whatever it hears, and gets its place once they have a
/// cluster again. If it stopped, it would stand still until its next start.
// D-323
#[test]
fn an_order_asks_on_behind_its_first_write() {
    let (mut state, _) = starts(None);
    state.step(order(3));
    assert_eq!(runs(&mut state, 1, MEMBER).written.len(), 1);
    let did = runs(&mut state, 21, Is::Blank);
    assert!(did.waits.contains(&("no cluster", 0)), "{did:?}");
    assert_eq!(did.asks, 40, "an order that has written is given up");
    let did = runs(&mut state, 41, MEMBER);
    assert!(did.takes > 0 && did.written.is_empty(), "{did:?}");
}

// D-323
#[test]
fn a_start_goes_on_with_its_own_replace_alone() {
    let (mut state, _) = starts(None);
    state.step(order(3));
    let written = runs(&mut state, 1, MEMBER).written;
    let [began] = &written[..] else {
        panic!("one write");
    };
    let (mut state, does) = starts(Some(began.clone()));
    let next = began.clone().started(7);
    assert_eq!(does, [Action::Write(next)], "a start goes on with it");
    state.step(Event::Done);
    let did = runs(&mut state, 1, MEMBER);
    assert!(did.takes > 0 && did.written.is_empty(), "{did:?}");
    let ends = |change: fn(&mut NodeFile)| {
        let mut another = began.clone();
        change(&mut another);
        starts(Some(another)).1
    };
    let other = ends(|node| node.node = 2);
    assert_eq!(other, [Action::End(End::AnotherNode(2))]);
    let other = ends(|node| node.founding += 1);
    assert_eq!(other, [Action::End(End::AnotherFounding)]);
}

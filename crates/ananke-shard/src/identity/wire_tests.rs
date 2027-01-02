//! The bodies of an order and of its end, and what a node that waits says of itself and to a client.
// D-309

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use ananke_env::sim::{Sim, SimConfig};
use ananke_env::{Network, Socket};
use ananke_raft::apply::{Command, Outcome, SplitRefusal};
use ananke_raft::client::{Reply, Request};

use super::super::head::{Head, Read};
use super::*;
use crate::client::{RangedRequest, RangedResponse};
use crate::descriptor::FIRST_GENERATION;
use crate::range::RangeId;

#[test]
fn an_order_and_what_it_comes_to_are_read_as_they_were_written() {
    for (code, order) in ORDERS.into_iter().enumerate() {
        for give_up in [None, Some(7)] {
            let asked = Asked { order, give_up };
            let mut bytes = asked.encode().to_vec();
            assert_eq!((bytes.len(), usize::from(bytes[0])), (9, code));
            assert_eq!(Asked::decode(&bytes[..8]), None, "cut off");
            bytes.push(9);
            assert_eq!(Asked::decode(&bytes), Some(asked), "with a byte behind it");
        }
    }
    let told = [
        Told::Founds(5),
        Told::NotFirst(1),
        Told::Member(2, 5),
        Told::OtherFounding(3),
        Told::Held(3, 5),
        Told::TooMany,
        Told::Unknown,
        Told::Waits(2, 3),
        Told::OtherNode(3),
    ];
    for (code, told) in told.into_iter().enumerate() {
        let bytes = told.encode();
        assert_eq!((bytes.len(), usize::from(bytes[0])), (17, code));
        assert_eq!(Told::decode(&bytes[..16]), None, "cut off");
        assert_eq!(Told::decode(&bytes), Some(told));
    }
    assert_eq!(Asked::decode(&[4, 0, 0, 0, 0, 0, 0, 0, 0]), None);
    assert_eq!(Told::decode(&[11; 17]), None);
}

/// A version of before reads it as an order that it does not know, and says so.
// D-323
#[test]
fn the_order_replace_is_read_as_it_was_written() {
    for gone in [false, true] {
        let order = Replaces { node: 3, gone };
        let mut bytes = order.encode().to_vec();
        let before = Asked {
            order: Order::Replace,
            give_up: Some(3),
        };
        assert_eq!(Asked::decode(&bytes), Some(before));
        assert_eq!(Replaces::decode(&bytes[..9]), None, "cut off");
        bytes.push(9);
        let read = Replaces::decode(&bytes);
        assert_eq!(read, Some(order), "the person's word comes as it was typed");
    }
    let init = Asked {
        order: Order::Init,
        give_up: Some(3),
    };
    let init = [&init.encode()[..], &[1]].concat();
    assert_eq!(Replaces::decode(&init), None, "an `init` is no `replace`");
}

/// The question stands behind what a version of before reads, so that one takes the order as it was.
// D-324
#[test]
fn a_replace_that_asks_is_the_same_order_with_a_question_behind_it() {
    let order = Replaces {
        node: 3,
        gone: true,
    };
    let bytes = order.asking(u64::MAX - 7);
    assert_eq!(&bytes[..10], &order.encode()[..], "what stood there before");
    assert_eq!(Replaces::decode(&bytes), Some(order));
    assert_eq!(Replaces::question(&bytes), Some(u64::MAX - 7));
    assert_eq!(Replaces::question(&bytes[..17]), None, "cut off");
    assert_eq!(
        Replaces::question(&order.encode()),
        None,
        "one that asks nothing"
    );
    assert_eq!(
        Replaces::question(&order.asking(0)),
        None,
        "0 is no question"
    );
}

/// Each answer to a `replace` comes as it was said. Its codes are 9 and 10, which a version of before does not know and
/// passes over, and so does this one a reason of a later version.
// D-324
#[test]
fn what_a_node_says_to_a_replace_is_read_as_it_was_written() {
    let all = [
        Waits::Beyond,
        Waits::AnotherCluster(2),
        Waits::NoCluster,
        Waits::TwoClusters,
        Waits::Answer(u64::MAX),
        Waits::NoMember(1),
        Waits::OldStore(2),
        Waits::Unsettled(1, None),
        Waits::Unsettled(2, Some(0)),
        Waits::Unsettled(2, Some(u32::MAX)),
        Waits::OldRuns(1),
        Waits::Quiet,
        Waits::AnotherStore(2),
        Waits::Behind(1),
    ];
    let numbers: Vec<u8> = all.iter().map(|waits| waits.number()).collect();
    assert_eq!(numbers, [1, 2, 3, 4, 5, 6, 7, 8, 8, 8, 9, 10, 11, 12]);
    for begun in [false, true] {
        for waits in all.into_iter().map(Some).chain([None]) {
            let told = Told::Replaces(begun, waits);
            let bytes = told.encode();
            assert_eq!((bytes.len(), bytes[0], bytes[10]), (17, 9, u8::from(begun)));
            assert_eq!(bytes[9], waits.map_or(0, Waits::number), "{told:?}");
            assert_eq!(Told::decode(&bytes), Some(told));
        }
    }
    let mut later = Told::Replaces(true, None).encode().to_vec();
    later[9] = 13;
    assert_eq!(Told::decode(&later), None, "a reason of a later version");
    for ranges in [None, Some(0), Some(41), Some(u32::MAX)] {
        let told = Told::Unsettled(u64::MAX - 7, ranges);
        let bytes = told.encode();
        assert_eq!((bytes.len(), bytes[0]), (17, 10));
        assert_eq!(
            Told::decode(&bytes),
            Some(told),
            "the question comes back, and not known is no 0"
        );
    }
}

fn place(id: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 0, id], 7000))
}

/// Node 1, which knows the stores of all three. Its file names `three` by now.
fn identity<E: Environment>(three: [u64; 3], rules: Variant) -> Identity {
    let mut node = Wire::<E>::blank(1, 9);
    (node.cluster, node.store) = (50, 101);
    Identity {
        node,
        three,
        places: BTreeMap::from([(1, place(1)), (2, place(2)), (3, place(3))]),
        listen: place(1),
        rules,
    }
}

/// Node 1, whose engine is whole or not, says to place 9 who it is. Then it hears what comes.
async fn waits<E: Environment>(env: E, whole: bool, three: [u64; 3]) {
    let is = identity::<E>(three, Variant::Correct);
    let socket = env.net().bind(place(1)).await.expect("a socket");
    let named = Named::node(env.clone(), socket, is.clone());
    let mut wire = Wire::new(env, &named, is);
    let says = Here {
        node: 1,
        store: 101,
        cluster: 50,
        member: false,
        founding: 9,
        list: Some(List::from([(1, 101), (2, 102), (3, 103)])),
        has: whole,
        given_up: false,
    };
    let to = To::Place(place(9).to_string());
    wire.send(to, Packet::Here(5, says)).await;
    loop {
        wire.next().await;
    }
}

/// A client at place 9 asks node 1 for a write. What it hears.
async fn asks<E: Environment>(env: E, heard: Arc<Mutex<Vec<(Kind, Bytes)>>>) {
    let request = RangedRequest {
        generation: FIRST_GENERATION,
        range: RangeId(2),
        request: Request {
            client: 7,
            seq: 1,
            command: Command::Put {
                key: Bytes::from_static(b"k"),
                value: Bytes::from_static(b"v"),
            },
        },
    };
    says(env, 9, Kind::Carried, request.encode(), heard).await;
}

/// A program at place `at` sends `body` to node 1. What it hears.
async fn says<E: Environment>(
    env: E,
    at: u8,
    kind: Kind,
    body: Bytes,
    heard: Arc<Mutex<Vec<(Kind, Bytes)>>>,
) {
    let socket = env.net().bind(place(at)).await.expect("a socket");
    let head = Head {
        kind,
        cluster: 0,
        node: 0,
        store: 0,
        run: super::super::Run::default(),
        to: 0,
        counts: [0; 3],
    };
    let packet = head.seal(&body);
    socket.send(place(1), packet).await.expect("sent");
    while let Ok((_, packet)) = socket.recv().await {
        if let Read::Whole(head, body) = Head::read(&packet) {
            heard.lock().expect("no panic").push((head.kind, body));
        }
    }
}

fn heard(whole: bool, three: [u64; 3]) -> Vec<(Kind, Bytes)> {
    let mut sim = Sim::new(SimConfig::new(1));
    let (nine, one) = (sim.add_node(), sim.add_node());
    let heard = Arc::new(Mutex::new(Vec::new()));
    let (first, client) = (sim.env(one), sim.env(nine));
    first.clone().spawn("one", waits(first, whole, three));
    client.clone().spawn("nine", asks(client, heard.clone()));
    sim.run_for(Duration::from_secs(3));
    heard.lock().expect("no panic").clone()
}

#[test]
fn a_list_is_shown_only_where_the_engine_is_whole() {
    let stores = |whole, three| {
        let all = heard(whole, three);
        let here = all.iter().find(|(kind, _)| *kind == Kind::Here);
        let here = head::Here::decode(&here.expect("a Here").1).expect("whole");
        here.list.map(|one| (one.node, one.store))
    };
    let list = [(1, 101), (2, 102), (3, 103)];
    assert_eq!(stores(true, [1, 2, 3]), list, "with a whole engine");
    let own = [(1, 101), (2, 0), (3, 0)];
    assert_eq!(
        stores(false, [1, 2, 3]),
        own,
        "a list without a whole engine"
    );
    let corrected = stores(true, [1, 4, 5]);
    assert_eq!(corrected, list, "the file has another three by now");
}

#[test]
fn a_client_at_a_node_that_waits_is_told_that_nothing_was_done() {
    let all = heard(true, [1, 2, 3]);
    let answer = all.iter().find(|(kind, _)| *kind == Kind::Carried);
    let (_, body) = answer.expect("the client hears nothing");
    let answer = RangedResponse::decode(body.clone()).expect("an answer");
    let refused = Reply::Outcome(Outcome::Refused(SplitRefusal::NoMemberYet));
    assert_eq!(answer.response.reply, refused);
}

/// What node 1 makes of six answers of node 2, one for each state that it can be in: whether it is of a cluster
/// that has members.
// D-318
async fn reads<E: Environment>(env: E, rules: Variant, read: Arc<Mutex<Vec<bool>>>) {
    let is = identity::<E>([1, 2, 3], rules);
    let socket = env.net().bind(place(1)).await.expect("a socket");
    let named = Named::node(env.clone(), socket, is.clone());
    let mut wire = Wire::new(env, &named, is);
    let joining = |order| Is::Stands(Standing::Joining(order));
    let states = [Is::Blank, Is::Stands(Standing::Member)];
    for is in states.into_iter().chain(ORDERS.map(joining)) {
        let here = head::Here {
            question: 1,
            is,
            reads: 1,
            given_up: false,
            founding: 9,
            unsettled: None,
            list: [1, 2, 3].map(|node| Listed {
                node,
                count: 1,
                store: 100 + node,
                heard: None,
            }),
            beyond: Some(Vec::new()),
        };
        let head = Head {
            kind: Kind::Here,
            cluster: 50,
            node: 2,
            store: 102,
            run: super::super::Run::default(),
            to: 101,
            counts: [1; 3],
        };
        let taken = Taken {
            from: place(2),
            at: place(2),
            head: Some(head),
            body: here.encode(),
        };
        let event = wire.event(&taken);
        assert!(event.is_some(), "an answer of a node that is {is:?}");
        let member =
            matches!(event, Some(Event::Packet(_, Packet::Here(_, says), _)) if says.member);
        read.lock().expect("no panic").push(member);
    }
}

/// Who joins by any other order than `init` has its cluster from members. Taken for one that founds, it would draw
/// a blank node into a founding that is none.
// D-318
#[test]
fn only_who_joins_by_init_counts_as_founding() {
    let of = |rules| {
        let mut sim = Sim::new(SimConfig::new(1));
        let one = sim.add_node();
        let (env, read) = (sim.env(one), Arc::new(Mutex::new(Vec::new())));
        env.clone().spawn("one", reads(env, rules, read.clone()));
        sim.run_for(SECOND);
        read.lock().expect("no panic").clone()
    };
    let right = [false, true, false, true, true, true];
    assert_eq!(of(Variant::Correct), right, "blank, member, and the orders");
    let before = [false, true, false, false, false, false];
    assert_eq!(of(Variant::ReplaceFounds), before, "before D-318");
}

/// Node 1 gets an order `replace`. It says twice how far it is, and then that it is a member.
async fn goes_on<E: Environment>(env: E) {
    let is = identity::<E>([1, 2, 3], Variant::Correct);
    let socket = env.net().bind(place(1)).await.expect("a socket");
    let named = Named::node(env.clone(), socket, is.clone());
    let mut wire = Wire::new(env, &named, is);
    while !matches!(wire.next().await, Event::Replace(_)) {}
    let far = [Told::Replaces(false, None), Told::Replaces(true, None)];
    for told in far.into_iter().chain([Told::Member(1, 50)]) {
        wire.tell(told).await;
    }
    loop {
        wire.next().await;
    }
}

/// What the order `body` hears.
fn hears(body: Bytes) -> Vec<Told> {
    let mut sim = Sim::new(SimConfig::new(1));
    let (nine, one) = (sim.add_node(), sim.add_node());
    let heard = Arc::new(Mutex::new(Vec::new()));
    let (first, person) = (sim.env(one), sim.env(nine));
    first.clone().spawn("one", goes_on(first));
    person
        .clone()
        .spawn("nine", says(person, 9, Kind::Order, body, heard.clone()));
    sim.run_for(Duration::from_secs(3));
    told(&heard)
}

/// What a person has been told so far.
fn told(heard: &Mutex<Vec<(Kind, Bytes)>>) -> Vec<Told> {
    let heard = heard.lock().expect("no panic").clone();
    let told = heard.iter().filter(|(kind, _)| *kind == Kind::Told);
    told.map(|(_, body)| Told::decode(body).expect("whole"))
        .collect()
}

/// An order without a question is one of an older command or of the simulator. It hears the end and no progress.
// D-324
#[test]
fn only_an_order_with_a_question_hears_how_far_it_is() {
    let order = super::super::Replaces {
        node: 1,
        gone: false,
    };
    let end = Told::Member(1, 50);
    let all = [
        Told::Replaces(false, None),
        Told::Replaces(true, None),
        end.clone(),
    ];
    assert_eq!(
        hears(order.asking(5)),
        all,
        "an order with a question hears each word"
    );
    assert_eq!(
        hears(order.encode()),
        [end],
        "an order without a question hears its end alone"
    );
}

/// Node 1 gets the order twice, and says how far it is behind each.
async fn is_asked_twice<E: Environment>(env: E) {
    let is = identity::<E>([1, 2, 3], Variant::Correct);
    let socket = env.net().bind(place(1)).await.expect("a socket");
    let named = Named::node(env.clone(), socket, is.clone());
    let mut wire = Wire::new(env, &named, is);
    for told in [Told::Replaces(false, None), Told::Replaces(true, None)] {
        while !matches!(wire.next().await, Event::Replace(_)) {}
        wire.tell(told).await;
    }
    loop {
        wire.next().await;
    }
}

/// The order is typed again at another place while the same process is at it. From then on that one is told, and the
/// first one is not.
// D-324
#[test]
fn who_types_the_order_again_is_the_one_who_is_told() {
    let mut sim = Sim::new(SimConfig::new(1));
    let (one, eight, nine) = (sim.add_node(), sim.add_node(), sim.add_node());
    let node = sim.env(one);
    node.clone().spawn("one", is_asked_twice(node));
    let order = super::super::Replaces {
        node: 1,
        gone: false,
    };
    let [first, again] = [(eight, 8), (nine, 9)].map(|(at, place)| {
        let heard = Arc::new(Mutex::new(Vec::new()));
        let (person, body) = (sim.env(at), order.asking(u64::from(place)));
        person.clone().spawn(
            "person",
            says(person, place, Kind::Order, body, heard.clone()),
        );
        sim.run_for(Duration::from_secs(1));
        heard
    });
    let (first, again) = (told(&first), told(&again));
    assert_eq!(
        again,
        [Told::Replaces(true, None)],
        "who types the order again is told"
    );
    assert_eq!(
        first,
        [Told::Replaces(false, None)],
        "the first one is told no more"
    );
}

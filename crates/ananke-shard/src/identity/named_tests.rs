use ananke_env::sim::{Sim, SimConfig};
use ananke_raft::apply::Command;
use ananke_raft::client::Request;

use super::*;
use crate::identity::head::{No, Take};
use crate::identity::replacing::{self, Answer};
use crate::identity::{NodeFile, Order, Peer, Run};
use crate::range::RangeId;

const CLUSTER: u64 = 50;

fn place(id: u64) -> SocketAddr {
    SocketAddr::from(([10, 0, 0, u8::try_from(id).expect("small")], 7000))
}

/// Node 1 of the three, whose stores are 101, 102 and 103.
fn is(standing: Standing, rules: Variant) -> Identity {
    let peer = |id| Peer {
        count: 1,
        store: 100 + id,
        run: Run::default(),
        at: place(id).to_string(),
    };
    Identity {
        node: NodeFile {
            node: 1,
            cluster: CLUSTER,
            store: 101,
            count: 1,
            run: Run::default(),
            standing,
            rebuilt: false,
            founding: 9,
            peers: (1..=3).map(|id| (id, peer(id))).collect(),
            gave_up: vec![49],
        },
        three: [1, 2, 3],
        places: (1..=3).map(|id| (id, place(id))).collect(),
        listen: place(1),
        rules,
    }
}

fn from(node: u64, kind: Kind, to: u64) -> Head {
    Head {
        kind,
        cluster: CLUSTER,
        node,
        store: 100 + node,
        run: Run::default(),
        to,
        counts: [1; 3],
    }
}

fn client(cluster: u64) -> Head {
    Head {
        cluster,
        store: 0,
        ..from(0, Kind::Carried, 0)
    }
}

fn request(client: u64) -> Bytes {
    let command = Command::Get {
        key: Bytes::from_static(b"k"),
    };
    RangedRequest {
        range: RangeId(2),
        generation: 1,
        request: Request {
            client,
            seq: 4,
            command,
        },
    }
    .encode()
}

fn refused(why: SplitRefusal) -> Verdict {
    let response = Response {
        client: 7,
        seq: 4,
        reply: Reply::Outcome(Outcome::Refused(why)),
    };
    let range = RangeId(2);
    let answer = RangedResponse { range, response };
    Verdict::Answer(Kind::Carried, 0, answer.encode())
}

fn judged(is: Identity, at: SocketAddr, head: Head, body: &Bytes) -> Verdict {
    Book::new(is, 5).judge(at, &head, body, Instant::ZERO)
}

#[test]
fn a_member_goes_by_the_rules() {
    let member = || is(Standing::Member, Variant::Correct);
    // Neither store is on file, so each is asked.
    let unknown = Verdict::Lists(Why::NotOnFile, vec![(Kind::Ask, 0, ask(5))]);
    let (nothing, stranger) = (
        Bytes::new(),
        Head {
            cluster: 51,
            ..from(2, Kind::Carried, 101)
        },
    );
    let cases = [
        (
            "its own",
            from(2, Kind::Carried, 101),
            Verdict::Take(name(ServerId(2))),
        ),
        (
            "a node beyond",
            from(4, Kind::Carried, 101),
            unknown.clone(),
        ),
        (
            "another store of node 2",
            Head {
                store: 999,
                ..from(2, Kind::Carried, 101)
            },
            unknown.clone(),
        ),
        (
            "for another store",
            from(2, Kind::Carried, 103),
            Verdict::Found,
        ),
        (
            "a question for another",
            from(2, Kind::Ask, 103),
            Verdict::Found,
        ),
        (
            "Found for another",
            from(2, Kind::Found, 103),
            Verdict::Drop(Why::ForAnother),
        ),
        (
            "for nobody",
            from(2, Kind::Carried, 0),
            Verdict::Drop(Why::ForNobody),
        ),
        ("a stranger's", stranger, Verdict::Drop(Why::AnotherCluster)),
        (
            "a stranger's for another store",
            Head {
                to: 103,
                ..stranger
            },
            Verdict::Drop(Why::ForAnother),
        ),
        // D-323: a member answers a `Take`, and one without a body is as good as none.
        ("Take", from(2, Kind::Take, 101), Verdict::Drop(Why::NoHead)),
        (
            "Refused",
            from(2, Kind::Refused, 101),
            Verdict::Drop(Why::NotYet),
        ),
        ("Gone", from(2, Kind::Gone, 101), Verdict::Drop(Why::NotYet)),
        (
            "no request of a client",
            client(0),
            Verdict::Drop(Why::NoRequest),
        ),
    ];
    for (what, head, expected) in cases {
        assert_eq!(
            judged(member(), place(9), head, &nothing),
            expected,
            "{what}"
        );
    }
    let asks = [
        (0, request(7), Verdict::Take(place(9))),
        (CLUSTER, request(7), Verdict::Take(place(9))),
        (51, request(7), refused(SplitRefusal::AnotherCluster)),
        (0, request(7 | (1 << 62)), Verdict::Drop(Why::NoRequest)),
    ];
    for (cluster, body, expected) in asks {
        let verdict = judged(member(), place(9), client(cluster), &body);
        assert_eq!(verdict, expected, "a client that names cluster {cluster}");
    }
}

/// An `Ask` is answered whatever cluster it names, and says whether that one was given up.
#[test]
fn a_member_says_who_it_is() {
    for (of, given_up) in [(CLUSTER, false), (0, false), (49, true), (51, false)] {
        let question = Head {
            cluster: of,
            ..from(2, Kind::Ask, 0)
        };
        let member = is(Standing::Member, Variant::Correct);
        // D-314: a node of this cluster gets no answer at a new address before that is on the disk.
        let at = place(if of == CLUSTER { 2 } else { 9 });
        let verdict = judged(member, at, question, &ask(77));
        let Verdict::Answer(Kind::Here, 102, body) = verdict else {
            panic!("no answer to a question about {of}: {verdict:?}");
        };
        let here = Here::decode(&body).expect("an answer");
        assert_eq!((here.question, here.given_up), (77, given_up), "of {of}");
        assert_eq!(here.is, Is::Stands(Standing::Member));
        assert_eq!(here.list.map(|one| one.store), [101, 102, 103]);
    }
}

/// Rule 5, and what a joining node hears of another cluster (rule 1).
#[test]
fn a_joining_node_takes_the_identitys_own_packets_alone() {
    let joins = |rules| is(Standing::Joining(super::super::Order::Init), rules);
    let judge = |rules, head, body: Bytes| judged(joins(rules), place(9), head, &body);
    let right = Variant::Correct;
    let carried = judge(right, from(2, Kind::Carried, 101), Bytes::new());
    assert_eq!(carried, Verdict::Drop(Why::NoMember), "a node's packet");
    let asked = judge(right, client(0), request(7));
    assert_eq!(
        asked,
        refused(SplitRefusal::NoMemberYet),
        "a client's request"
    );
    let broken = judge(Variant::JoiningTakesClients, client(0), request(7));
    assert_eq!(broken, Verdict::Take(place(9)), "the broken node takes it");
    for kind in [Kind::Here, Kind::Found] {
        let head = Head {
            cluster: 51,
            ..from(2, kind, 101)
        };
        let taken = judge(right, head, Bytes::new());
        assert_eq!(
            taken,
            Verdict::Take(place(9)),
            "{kind:?} of another cluster"
        );
    }
}

/// Where a node is moves with what comes from its store on file, and with nothing else.
#[test]
fn a_name_goes_where_the_node_was_last_heard() {
    let mut book = Book::new(is(Standing::Member, Variant::Correct), 5);
    let two = name(ServerId(2));
    assert_eq!(book.whither(two), (place(2), Some(102)));
    let other = Head {
        store: 999,
        ..from(2, Kind::Carried, 101)
    };
    book.judge(place(8), &other, &Bytes::new(), Instant::ZERO);
    assert_eq!(book.whither(two), (place(2), Some(102)), "another store");
    let own = from(2, Kind::Carried, 101);
    book.judge(place(9), &own, &Bytes::new(), Instant::ZERO);
    assert_eq!(book.whither(two), (place(9), Some(102)), "its own store");
    // A late packet of an earlier start comes from where the node was then.
    for (count, at, there) in [(2, 7, 7), (1, 9, 7), (2, 8, 8), (3, 9, 9)] {
        let run = Run { count, random: 0 };
        let packet = Head { run, ..own };
        book.judge(place(at), &packet, &Bytes::new(), Instant::ZERO);
        let now = book.whither(two).0;
        assert_eq!(now, place(there), "after start {count} was heard at {at}");
    }
    assert_eq!(
        book.whither(place(5)),
        (place(5), None),
        "nobody is known there"
    );
    // D-314, D-327: a node beyond the three is asked who it is, and its answer puts it on file, by its name.
    let four = name(ServerId(4));
    let beyond = from(4, Kind::Carried, 101);
    let verdict = book.judge(place(5), &beyond, &Bytes::new(), Instant::ZERO);
    let asked = matches!(verdict, Verdict::Lists(Why::NotOnFile, _));
    assert!(asked, "{verdict:?}");
    assert_eq!(book.whither(four), (four, None), "not on file yet");
    let question = book.asked[&place(5)].number;
    let answer = from(4, Kind::Here, 101);
    book.judge(place(5), &answer, &says_it(4, question), Instant::ZERO);
    assert_eq!(book.whither(four), (four, None), "not on the disk yet");
    let next = book.unwritten().expect("a line for it");
    book.wrote(next);
    assert_eq!(book.whither(four), (place(5), Some(104)));
    assert_eq!(book.whither(place(5)), (place(5), None), "a client's");
}

/// What node `id` beyond the three answers to `question`: the list of node 1, and its own line.
// D-327
fn says_it(id: u64, question: u64) -> Bytes {
    let listed = Listed {
        node: id,
        count: 1,
        store: 100 + id,
        heard: None,
    };
    let one = Book::new(is(Standing::Member, Variant::Correct), 5);
    let here = Here {
        beyond: Some(vec![Beyond { listed, at: None }]),
        ..one.here(question, CLUSTER, Instant::ZERO)
    };
    here.encode()
}

/// Of two nodes that were heard at one address the last one is there, and no packet for the other goes there any more.
/// Each node has a name, so a real address is a client's, and no packet of a node is for anybody there.
// D-308, D-327
#[test]
fn of_two_nodes_at_one_address_the_last_that_was_heard_is_there() {
    let at_last = |rules, at, heard: &[u64]| {
        let mut book = Book::new(is(Standing::Member, rules), 5);
        for id in heard {
            let question = book.asks_at(place(at), Instant::ZERO).expect("asked");
            let here = match id {
                1..=3 => book.here(question, CLUSTER, Instant::ZERO).encode(),
                _ => says_it(*id, question),
            };
            book.judge(place(at), &from(*id, Kind::Here, 101), &here, Instant::ZERO);
            if let Some(next) = book.unwritten() {
                book.wrote(next);
            }
        }
        let goes = |id| {
            let (there, store) = book.whither(name(ServerId(id)));
            store.filter(|_| there == place(at))
        };
        let all: Vec<u64> = (2..=5).filter_map(goes).collect();
        (all, book.whither(place(at)).1)
    };
    let cases: [(&str, u64, &[u64], &[u64]); 5] = [
        ("node 3 where node 4 was", 6, &[4, 3], &[103]),
        ("node 3 where nobody was heard", 6, &[3], &[103]),
        ("node 5 where a file has node 3", 3, &[5], &[105]),
        ("node 5 after node 4", 6, &[4, 5], &[105]),
        ("node 4 after node 5", 6, &[5, 4], &[104]),
    ];
    for (what, at, heard, store) in cases {
        let right = at_last(Variant::Correct, at, heard);
        assert_eq!(right, (store.to_vec(), None), "{what}");
    }
    let broken = at_last(Variant::RealAddressAsFrom, 6, &[3]).1;
    assert_eq!(broken, Some(103), "the broken node knows no names");
}

/// A client names the cluster whose member answered it first. A node of another one refuses it each time, and
/// not the first time alone. Of a cluster that is only being founded it takes no number: that one can still
/// give way to another. Nor does it take one from what a node says of itself.
#[test]
fn a_client_keeps_to_the_cluster_that_answered_first() {
    let mut sim = Sim::new(SimConfig::new(1));
    let (ours, other, joins) = (sim.add_node(), sim.add_node(), sim.add_node());
    let asks = sim.add_node();
    let took = Heard::default();
    let joining = Standing::Joining(Order::Init);
    for (node, id, cluster, standing) in [
        (ours, 1, CLUSTER, Standing::Member),
        (other, 2, 51, Standing::Member),
        (joins, 3, 52, joining),
    ] {
        let (env, took) = (sim.env(node), took.clone());
        env.clone().spawn("node", async move {
            let mut is = is(standing, Variant::Correct);
            (is.node.cluster, is.node.node, is.node.store) = (cluster, id, 100 + id);
            let socket = env.net().bind(place(id)).await.expect("a socket");
            let socket = Named::node(env.clone(), socket, is);
            while let Ok((client, body)) = socket.recv().await {
                lock(&took).push((id, client, body));
                let answer = Bytes::from_static(&[RANGED_RESPONSE_TAG]);
                socket.send(client, answer).await.expect("sent");
            }
        });
    }
    let answered = Heard::default();
    let (env, answers) = (sim.env(asks), answered.clone());
    env.clone().spawn("client", async move {
        let socket = env.net().bind(place(9)).await.expect("a socket");
        let client = Named::client(env.clone(), socket);
        let asked = client.say(place(2), Kind::Ask, 0, &ask(7)).await;
        asked.expect("sent");
        let says = client.next().await.expect("what node 2 says of itself");
        assert_eq!(
            says.head.map(|head| (head.kind, head.cluster)),
            Some((Kind::Here, 51))
        );
        for id in [3, 1, 2, 2, 3, 1] {
            client.send(place(id), request(7)).await.expect("sent");
            let (at, answer) = client.recv().await.expect("an answer");
            lock(&answers).push((id, at, answer));
        }
    });
    sim.run_for(Duration::from_secs(5));
    assert_eq!(lock(&answered).len(), 6, "each request has its answer");
    let took = lock(&took).iter().map(|(id, ..)| *id).collect::<Vec<_>>();
    assert_eq!(
        took,
        [1, 1],
        "the nodes that took a request, of 3, 1, 2, 2, 3 and 1"
    );
}

/// The first state and the digest do not depend on the addresses of a file.
#[test]
fn the_founders_have_no_address() {
    let founders = |rules, port| {
        let mut is = is(Standing::Member, rules);
        is.places.values_mut().for_each(|at| at.set_port(port));
        is.founders()
    };
    let names = [1, 2, 3].map(|id| (ServerId(id), name(ServerId(id))));
    assert_eq!(founders(Variant::Correct, 1), names);
    assert_eq!(founders(Variant::Correct, 2), names);
    let broken = Variant::AddressInTheFirstState;
    assert_ne!(founders(broken, 1), founders(broken, 2), "the broken one");
}

/// What each of the three has taken: the node, the sender, and the packet.
type Heard = std::sync::Arc<Mutex<Vec<(u64, SocketAddr, Bytes)>>>;

/// Node `id` with its socket at `at`. It sends `says` to the node named there every 100 milliseconds,
/// and writes down what it takes.
async fn speaks<E: Environment>(
    env: E,
    (id, at): (u64, SocketAddr),
    rules: Variant,
    says: Option<(u64, &'static [u8])>,
    heard: Heard,
) {
    let mut is = is(Standing::Member, rules);
    (is.node.node, is.node.store) = (id, 100 + id);
    let socket = env.net().bind(at).await.expect("a socket");
    let socket = std::sync::Arc::new(Named::node(env.clone(), socket, is));
    if let Some((to, what)) = says {
        let (socket, clock) = (socket.clone(), env.clone());
        env.spawn("says", async move {
            loop {
                let (to, what) = (name(ServerId(to)), Bytes::from_static(what));
                socket.send(to, what).await.expect("sent");
                clock.clock().sleep(Duration::from_millis(100)).await;
            }
        });
    }
    while let Ok((from, body)) = socket.recv().await {
        lock(&heard).push((id, from, body));
    }
}

/// Node 1 says yes to node 2. While that is under way, nodes 2 and 3 exchange their addresses. What is
/// taken before node 2 has said anything from its new place, and what is taken afterwards.
fn exchanged(rules: Variant) -> [Vec<(u64, SocketAddr, Bytes)>; 2] {
    let mut sim = Sim::new(SimConfig::new(1));
    let nodes = [1, 2, 3].map(|_| sim.add_node());
    let heard = Heard::default();
    let start = |sim: &Sim, id: u64, at, says| {
        let env = sim.env(nodes[id as usize - 1]);
        let node = speaks(env.clone(), (id, place(at)), rules, says, heard.clone());
        env.spawn("node", node);
    };
    start(&sim, 2, 2, None);
    start(&sim, 3, 3, None);
    start(&sim, 1, 1, Some((2, b"yes")));
    let mut under_way = 0;
    while under_way == 0 && sim.now() < Instant::ZERO + Duration::from_secs(5) {
        sim.run_for(Duration::from_micros(10));
        under_way = sim.hold_frames(nodes[0], nodes[1]);
    }
    assert_eq!(under_way, 1, "the yes is under way");
    for node in [nodes[1], nodes[2]] {
        sim.crash(node);
        sim.restart(node);
    }
    start(&sim, 3, 2, None);
    sim.run_for(Duration::from_millis(1));
    sim.release_frames(nodes[0], nodes[1]);
    sim.run_for(Duration::from_secs(3));
    let before = std::mem::take(&mut *lock(&heard));
    start(&sim, 2, 3, Some((1, b"here I am")));
    sim.run_for(Duration::from_secs(3));
    let after = std::mem::take(&mut *lock(&heard));
    [before, after]
}

#[test]
fn a_yes_under_way_counts_for_nobody_else_when_two_nodes_exchange_addresses() {
    let [before, after] = exchanged(Variant::Correct);
    assert_eq!(
        before,
        [],
        "node 3 has the address, and the yes is not for it"
    );
    let yes = (2, name(ServerId(1)), Bytes::from_static(b"yes"));
    assert!(
        after.contains(&yes),
        "node 2 is heard and found at its place"
    );
    assert!(after.iter().all(|(id, ..)| *id != 3), "nothing for node 3");
    let [before, _] = exchanged(Variant::NoReceiver);
    let yes = (3, name(ServerId(1)), Bytes::from_static(b"yes"));
    assert!(
        before.contains(&yes),
        "the broken node takes the yes to another"
    );
}

/// The kinds that node 1, which is `standing`, sends to node 2's place within three seconds: it sends one
/// packet of the server there and one question, and it takes `packet` from there every 10 milliseconds.
fn sent_to_two(standing: Standing, packet: Head) -> Vec<Kind> {
    let mut sim = Sim::new(SimConfig::new(1));
    let (one, two) = (sim.add_node(), sim.add_node());
    let sent = std::sync::Arc::new(Mutex::new(Vec::new()));
    let (env, kinds) = (sim.env(two), sent.clone());
    env.clone().spawn("two", async move {
        let socket = env.net().bind(place(2)).await.expect("a socket");
        let socket = std::sync::Arc::new(socket);
        let (says, clock) = (socket.clone(), env.clone());
        env.spawn("says", async move {
            loop {
                says.send(place(1), packet.seal(b"")).await.expect("sent");
                clock.clock().sleep(Duration::from_millis(10)).await;
            }
        });
        while let Ok((_, packet)) = socket.recv().await {
            let Read::Whole(head, _) = Head::read(&packet) else {
                panic!("no head: {packet:?}");
            };
            lock(&kinds).push(head.kind);
        }
    });
    let env = sim.env(one);
    env.clone().spawn("one", async move {
        let socket = env.net().bind(place(1)).await.expect("a socket");
        let named = Named::node(env.clone(), socket, is(standing, Variant::Correct));
        env.clock().sleep(Duration::from_millis(100)).await;
        let vote = Bytes::from_static(b"a vote");
        named.send(name(ServerId(2)), vote).await.expect("sent");
        let question = ask(5);
        let asked = named.say(place(2), Kind::Ask, 0, &question).await;
        asked.expect("sent");
        while named.next().await.is_ok() {}
    });
    sim.run_for(Duration::from_secs(3));
    std::mem::take(&mut *lock(&sent))
}

/// Rule 5 where a node sends: before it is a member nothing of the server leaves it.
#[test]
fn a_joining_node_sends_the_identitys_own_packets_alone() {
    let quiet = from(2, Kind::Found, 101);
    let member = sent_to_two(Standing::Member, quiet);
    assert_eq!(member, [Kind::Carried, Kind::Ask], "a member sends both");
    let joins = Standing::Joining(super::super::Order::Init);
    let joining = sent_to_two(joins, quiet);
    assert_eq!(
        joining,
        [Kind::Ask],
        "a joining node sent a server's packet"
    );
}

/// Rule 0: a sender that has the wrong node hears `Found`, and not for each packet.
#[test]
fn who_has_the_wrong_node_hears_it_once_a_second() {
    let mut sent = sent_to_two(Standing::Member, from(2, Kind::Carried, 103));
    sent.retain(|kind| *kind == Kind::Found);
    let times = sent.len();
    assert!(times >= 2, "Found was sent {times} times in three seconds");
    assert!(
        times <= 3,
        "Found more than once a second: {times} times in three seconds"
    );
}

/// The plain socket gives and takes the bytes as they are, and a client reads what a node answers.
#[test]
fn a_plain_socket_adds_nothing() {
    let mut sim = Sim::new(SimConfig::new(1));
    let node = sim.add_node();
    let env = sim.env(node);
    let longest = std::sync::Arc::new(AtomicU64::new(0));
    let found = longest.clone();
    env.clone().spawn("plain", async move {
        let bare = env.net().bind(place(1)).await.expect("a socket");
        let plain = env.net().bind(place(2)).await.expect("a socket");
        let plain = Named::plain(env.clone(), plain);
        assert_eq!(
            (plain.local_addr(), plain.largest()),
            (place(2), MAX_FRAME_LEN)
        );
        let packet = Bytes::from(vec![0x60; MAX_FRAME_LEN]);
        plain.send(place(1), packet.clone()).await.expect("sent");
        assert_eq!(
            bare.recv().await.expect("a packet"),
            (place(2), packet.clone())
        );
        bare.send(place(2), packet.clone()).await.expect("sent");
        assert_eq!(plain.recv().await.expect("a packet"), (place(1), packet));
        // The longest packet of a node that knows who it is fits the wire with its head, and no longer.
        let socket = env.net().bind(place(3)).await.expect("a socket");
        let named = Named::node(env.clone(), socket, is(Standing::Member, Variant::Correct));
        let most = named.largest();
        let two = name(ServerId(2));
        named
            .send(two, Bytes::from(vec![1; most]))
            .await
            .expect("it fits");
        let over = named.send(two, Bytes::from(vec![1; most + 1])).await;
        assert!(over.is_err(), "one byte more does not");
        found.store(most as u64, Ordering::Relaxed);
    });
    sim.run_for(Duration::from_secs(60));
    let most = longest.load(Ordering::Relaxed);
    assert_eq!(most, (MAX_FRAME_LEN - HEAD_LEN) as u64, "all of it ran");
}

/// A member takes no order. It says itself where it stands, so whoever typed hears it.
// D-309
#[test]
fn a_member_answers_an_order_by_itself() {
    use super::super::{Asked, Order};
    let asked = Asked {
        order: Order::Init,
        give_up: None,
    };
    let judge = |standing| {
        let head = Head {
            cluster: 0,
            store: 0,
            ..from(0, Kind::Order, 0)
        };
        let is = is(standing, Variant::Correct);
        judged(is, place(9), head, &asked.encode())
    };
    let told = Verdict::Answer(Kind::Told, 0, Told::Member(1, CLUSTER).encode());
    assert_eq!(judge(Standing::Member), told, "a member hears an order");
    let joins = judge(Standing::Joining(Order::Init));
    assert_eq!(joins, Verdict::Take(place(9)), "a joining node takes it");
}

fn started(node: u64, count: u64, kind: Kind, to: u64) -> Head {
    let run = Run { count, random: 0 };
    Head {
        run,
        ..from(node, kind, to)
    }
}

/// The place of each of the others is kept with the start that it was heard in, and a late packet of an
/// earlier start moves neither. Where nothing is new, nothing is to be written.
// D-311
#[test]
fn a_place_is_kept_in_node_and_a_late_packet_does_not_move_it() {
    // Node 2's line after these packets: of which start each is, and where it came from.
    let kept = |rules, heard: &[(u64, u64)]| {
        let mut book = Book::new(is(Standing::Member, rules), 5);
        for (count, at) in heard {
            let packet = started(2, *count, Kind::Carried, 101);
            book.judge(place(*at), &packet, &Bytes::new(), Instant::ZERO);
        }
        let node = book.unwritten()?;
        let two = &node.peers[&2];
        Some((two.at.clone(), two.run.count))
    };
    let right = |heard: &[(u64, u64)]| kept(Variant::Correct, heard);
    assert_eq!(right(&[]), None, "nobody was heard");
    assert_eq!(right(&[(0, 2)]), None, "it is where NODE has it");
    let (nine, eight) = (place(9).to_string(), place(8).to_string());
    let late = [(1, 9), (0, 8)];
    assert_eq!(right(&late), Some((nine, 1)), "its last start");
    let broken = kept(Variant::LatePacketMovesAt, &late);
    assert_eq!(
        broken,
        Some((eight, 0)),
        "the broken node takes the late one"
    );
    let broken = kept(Variant::PlaceNotKept, &late);
    assert_eq!(broken, None, "the broken node keeps no place");
}

/// A start goes by the place in `NODE`, asks there and at the configuration's address, and goes on until
/// each has answered.
// D-311
#[test]
fn a_member_asks_at_both_places_until_each_has_answered() {
    let mut who = is(Standing::Member, Variant::Correct);
    let two = who.node.peers.get_mut(&2).expect("node 2");
    (two.at, two.run.count) = (place(9).to_string(), 3);
    let mut book = Book::new(who, 5);
    let at = |second| Instant::ZERO + Duration::from_secs(second);
    let two = name(ServerId(2));
    book.judge(
        place(8),
        &started(2, 2, Kind::Carried, 101),
        &Bytes::new(),
        at(0),
    );
    assert_eq!(book.whither(two).0, place(9), "NODE knows a later start");
    // And once where the packet of an earlier start came from.
    let all = [(2, 5), (3, 6), (8, 7), (9, 8)].map(|(at, number)| (place(at), number));
    assert_eq!(book.questions(at(0)), all);
    assert_eq!(book.questions(at(0)), [], "once a second");
    let here = book.here(5, CLUSTER, at(0)).encode();
    book.judge(place(2), &started(2, 4, Kind::Here, 101), &here, at(0));
    assert_eq!(book.whither(two).0, place(2), "where it answered");
    let left = [(place(3), 6)];
    assert_eq!(book.questions(at(1)), left, "node 2 has answered");
}

/// Who asks is where its question comes from.
// D-311
#[test]
fn a_question_says_where_its_sender_is() {
    for (rules, there) in [(Variant::Correct, 9), (Variant::AskMovesNothing, 2)] {
        let mut book = Book::new(is(Standing::Member, rules), 5);
        book.judge(place(9), &from(2, Kind::Ask, 0), &ask(7), Instant::ZERO);
        assert_eq!(book.whither(name(ServerId(2))).0, place(there), "{rules:?}");
    }
}

/// Node 3 was last at the address where node 2 is now. Node 2 says `Found`, is asked, and answers.
// D-311
#[test]
fn a_place_is_that_of_the_node_that_answers_there() {
    let at = |second| Instant::ZERO + Duration::from_secs(second);
    let course = |rules, configured| {
        let mut who = is(Standing::Member, rules);
        who.places.insert(3, place(configured));
        who.node.peers.get_mut(&3).expect("node 3").at = place(2).to_string();
        let mut book = Book::new(who, 5);
        let found = book.judge(place(2), &from(2, Kind::Found, 101), &Bytes::new(), at(0));
        let here = book.here(5, CLUSTER, at(0)).encode();
        book.judge(place(2), &from(2, Kind::Here, 101), &here, at(0));
        let three = book.whither(name(ServerId(3))).0;
        let asked = book.questions(at(1)).into_iter().map(|(at, _)| at);
        (found, three, book.elsewhere.clone(), asked.collect())
    };
    let asks = Verdict::Answer(Kind::Ask, 0, ask(5));
    let told = vec![(3, place(2), 2)];
    let right = course(Variant::Correct, 3);
    assert_eq!(
        right,
        (asks.clone(), place(3), told.clone(), vec![place(3)])
    );
    // The configuration names that very place: nothing is sent to node 3, and the node asks there.
    let right = course(Variant::Correct, 2);
    let nowhere = name(ServerId(3));
    assert_eq!(right, (asks, nowhere, told, vec![place(2)]));
    let (found, three, told, _) = course(Variant::WrongOneStays, 3);
    let broken = (found, three, told.len());
    assert_eq!(
        broken,
        (Verdict::Done, place(2), 0),
        "the broken node goes on"
    );
}

/// An answer counts for the question that is open. Node 3 has answered at its place, and a second delivery of
/// that is on its way when node 2 comes to the same address and is asked.
// D-311
#[test]
fn an_answer_to_an_earlier_question_does_not_close_the_next_one() {
    let at = |second| Instant::ZERO + Duration::from_secs(second);
    let mut who = is(Standing::Member, Variant::Correct);
    who.node.peers.get_mut(&3).expect("node 3").at = place(9).to_string();
    let mut book = Book::new(who, 5);
    let here = |book: &Book, question| book.here(question, CLUSTER, at(0)).encode();
    let (_, first) = *book
        .questions(at(0))
        .last()
        .expect("asked at node 3's place");
    let answer = here(&book, first);
    book.judge(place(9), &from(3, Kind::Here, 101), &answer, at(0));

    let found = book.judge(place(9), &from(2, Kind::Found, 101), &Bytes::new(), at(1));
    let Verdict::Answer(Kind::Ask, 0, next) = found else {
        panic!("node 2 is not asked: {found:?}");
    };
    book.judge(place(9), &from(3, Kind::Here, 101), &answer, at(1));
    assert_eq!(book.elsewhere, [], "the late answer closes no question");
    let next = here(&book, asked(&next).expect("a question"));
    book.judge(place(9), &from(2, Kind::Here, 101), &next, at(1));
    assert_eq!(book.elsewhere, [(3, place(9), 2)], "node 2 is there");
    let three = book.whither(name(ServerId(3))).0;
    assert_eq!(three, place(3), "node 3 is where the file has it");
}

/// Node 3 ran at one address with its start 9, by `NODE` or by its packets. Then a packet comes from another
/// address with a start that cannot follow, and whoever is there answers the question that it brings. If that
/// is the start of the packet, node 3 runs on an older copy of its disk. The log says so once, and the node is
/// not looked for there. If it is a start that can follow, the packet was only late.
// D-311
#[test]
fn a_node_on_an_older_copy_of_its_disk_is_told_of() {
    type Start = (u64, u32);
    let at = |second| Instant::ZERO + Duration::from_secs(second);
    let says = |(count, random): Start, kind| Head {
        run: Run { count, random },
        ..from(3, kind, 101)
    };
    let nothing = Bytes::new();
    // Node 3 ran at `last`, and `sends` comes from `there`, where `answers` is. `meanwhile` is a start that is
    // heard while that answer is on its way. Gives what the log says, where node 3 is thought to be, and how
    // often this node has asked `there`.
    let course = |by_node, [last, there]: [u64; 2], sends, answers, meanwhile: Option<Start>| {
        let (last, there) = (place(last), place(there));
        let mut who = is(Standing::Member, Variant::Correct);
        let peer = who.node.peers.get_mut(&3).expect("node 3");
        peer.at = last.to_string();
        if by_node {
            (peer.run.count, peer.run.random) = (9, 1);
        }
        let mut book = Book::new(who, 5);
        if !by_node {
            book.judge(last, &says((9, 1), Kind::Carried), &nothing, at(0));
        }
        let (mut told, mut asked) = (Vec::new(), 0);
        let seconds = if meanwhile.is_some() { 1 } else { 3 };
        for second in 0..seconds {
            let now = at(second);
            book.judge(there, &says(sends, Kind::Carried), &nothing, now);
            let questions = book.questions(now);
            if let Some(start) = meanwhile {
                book.judge(last, &says(start, Kind::Carried), &nothing, now);
            }
            for (_, question) in questions.into_iter().filter(|(to, _)| *to == there) {
                let here = book.here(question, CLUSTER, now).encode();
                book.judge(there, &says(answers, Kind::Here), &here, now);
                asked += 1;
            }
            told.append(&mut book.older);
        }
        let told = told
            .iter()
            .map(|it: &Older| (it.answers, it.at, it.start, it.known));
        let told: Vec<_> = told.collect();
        (told, book.whither(name(ServerId(3))).0, asked)
    };
    // The packet alone brings one question. At the address of its file this node looks for node 3 until it has
    // found it, so there it asks each second.
    for (by_node, places, times) in [
        (true, [3, 9], 1),
        (false, [3, 9], 1),
        (true, [9, 3], 3),
        (false, [9, 3], 3),
    ] {
        let [last, there] = places.map(place);
        let older = |start| (vec![(3, there, start, 9)], last, times);
        let ends = |sends, answers| course(by_node, places, sends, answers, None);
        assert_eq!(ends((6, 7), (6, 7)), older(6), "an earlier start");
        assert_eq!(ends((9, 7), (9, 7)), older(9), "a second start 9");
        assert_eq!(ends((6, 7), (9, 1)).0, [], "late, and start 9 is there");
        assert_eq!(
            ends((6, 7), (10, 7)).0,
            [],
            "late, and a later one is there"
        );
        let since = course(by_node, places, (6, 7), (9, 1), Some((10, 3))).0;
        assert_eq!(since, [], "it started again after it had answered");
    }
}

/// A client that names its cluster does so from its first packet on, and no answer changes it.
// D-311
#[test]
fn a_client_that_names_its_cluster_stays_with_it() {
    let named = |cluster| {
        let mut sim = Sim::new(SimConfig::new(1));
        let (node, asks) = (sim.add_node(), sim.add_node());
        let heard = std::sync::Arc::new(Mutex::new(Vec::new()));
        let (env, out) = (sim.env(node), heard.clone());
        env.clone().spawn("another cluster", async move {
            let socket = env.net().bind(place(1)).await.expect("a socket");
            while let Ok((at, packet)) = socket.recv().await {
                let Read::Whole(head, _) = Head::read(&packet) else {
                    panic!("no head: {packet:?}");
                };
                lock(&out).push(head.cluster);
                let mut answer = from(1, Kind::Carried, 0);
                answer.cluster = 51;
                socket.send(at, answer.seal(b"no")).await.expect("sent");
            }
        });
        let env = sim.env(asks);
        env.clone().spawn("client", async move {
            env.clock().sleep(Duration::from_millis(100)).await;
            let socket = env.net().bind(place(2)).await.expect("a socket");
            let client = Named::client_of(env.clone(), socket, NonZeroU64::new(cluster));
            for _ in 0..2 {
                let asked = client.send(place(1), Bytes::from_static(b"?")).await;
                asked.expect("sent");
                client.next().await.expect("an answer");
            }
        });
        sim.run_for(Duration::from_secs(2));
        std::mem::take(&mut *lock(&heard))
    };
    assert_eq!(named(CLUSTER), [CLUSTER, CLUSTER], "its own");
    assert_eq!(named(0), [0, 51], "without one, that of the first answer");
}

/// Node 1's list with another count and store of node 3.
fn with_three(rules: Variant, count: u64, store: u64) -> Book {
    let mut who = is(Standing::Member, rules);
    let three = who.node.peers.get_mut(&3).expect("node 3");
    (three.count, three.store) = (count, store);
    Book::new(who, 5)
}

/// What `of` answers to `question`: its own list.
fn answers(of: &Book, question: u64) -> Bytes {
    of.here(question, CLUSTER, Instant::ZERO).encode()
}

/// Rules 3 and 4: only who goes by the same list is heard. Whoever has a lower count hears the list, and
/// whoever has a higher one is asked, each once a second.
// D-314
#[test]
fn a_packet_counts_only_under_the_same_list() {
    let second = |second| Instant::ZERO + Duration::from_secs(second);
    let kinds = |rules, counts| {
        let mut book = with_three(rules, 2, 203);
        let packet = Head {
            counts,
            ..from(2, Kind::Carried, 101)
        };
        let mut judged = |now| match book.judge(place(2), &packet, &Bytes::new(), now) {
            Verdict::Lists(why, says) => {
                let kinds = says.into_iter().map(|(kind, ..)| kind);
                (Some(why), kinds.collect::<Vec<Kind>>())
            }
            Verdict::Take(_) => (None, Vec::new()),
            other => panic!("{other:?}"),
        };
        let first = judged(second(0));
        assert_eq!(judged(second(0)).1, [], "once a second");
        assert_eq!(judged(second(1)), first, "and again");
        first
    };
    let mut file = with_three(Variant::Correct, 2, 203);
    file.is.three = [3, 1, 2];
    let counts = file.head(Kind::Carried, 0).counts;
    assert_eq!(counts, [1, 1, 2], "by number, whatever the file has first");
    let other = Some(Why::AnotherList);
    let right = |counts| kinds(Variant::Correct, counts);
    assert_eq!(right([1, 1, 2]), (None, vec![]), "the same list");
    assert_eq!(right([1, 1, 1]), (other, vec![Kind::Here]), "a lower count");
    assert_eq!(right([1, 1, 3]), (other, vec![Kind::Ask]), "a higher one");
    let both = (other, vec![Kind::Here, Kind::Ask]);
    assert_eq!(right([2, 1, 1]), both, "one of each");
    let broken = kinds(Variant::CountsNotCompared, [1, 1, 1]);
    assert_eq!(broken, (None, vec![]), "the broken node takes it");
    // Under the same counts the old store of node 3 is not the one on file. The log says that once.
    let mut book = with_three(Variant::Correct, 2, 203);
    let old = Head {
        counts: [1, 1, 2],
        ..from(3, Kind::Carried, 101)
    };
    for at in 0..3 {
        let verdict = book.judge(place(9), &old, &Bytes::new(), second(at));
        assert!(matches!(verdict, Verdict::Lists(Why::NotOnFile, _)));
    }
    let two = book.two_stores.iter().map(|it| (it.of, it.told, it.keeps));
    assert_eq!(two.collect::<Vec<_>>(), [(3, (2, 103), (2, 203))]);
}

/// The higher count wins with its store. The list is in use once it is written, and it comes from the answer
/// to an open question alone.
// D-314
#[test]
fn a_joined_list_is_used_once_it_is_on_the_disk() {
    // Node 2 answers with its list. Gives what goes into `NODE`, and the counts that node 1 says before.
    let joined = |rules, mine: (u64, u64), told: (u64, u64), asked: bool| {
        let mut book = with_three(rules, mine.0, mine.1);
        let question = match asked {
            true => book.asks_at(place(2), Instant::ZERO).expect("asked"),
            false => 77,
        };
        let list = answers(&with_three(Variant::Correct, told.0, told.1), question);
        let mut head = from(2, Kind::Here, 101);
        head.counts[2] = short(told.0);
        let verdict = book.judge(place(2), &head, &list, Instant::ZERO);
        let next = book.unwritten().map(|node| node.peers[&3].clone());
        let next = next.map(|three| (three.count, three.store));
        (next, book.head(Kind::Carried, 0).counts[2], verdict)
    };
    let right = |mine, told| joined(Variant::Correct, mine, told, true);
    let (old, new) = ((1, 103), (2, 203));
    assert_eq!(
        right(old, new),
        (Some(new), 1, Verdict::Done),
        "not in use yet"
    );
    assert_eq!(right(new, old), (None, 2, Verdict::Done), "a lower count");
    assert_eq!(right(old, (1, 203)).0, None, "two stores under one count");
    let asks = Verdict::Lists(Why::AnotherList, vec![(Kind::Ask, 0, ask(5))]);
    let late = joined(Variant::Correct, old, new, false);
    assert_eq!(late, (None, 1, asks), "nobody asked, so it is asked for");
    let broken = joined(Variant::ListFromAnyHere, old, new, false).0;
    assert_eq!(broken, Some(new), "the broken node takes it");
    let broken = joined(Variant::ListUsedBeforeWritten, old, new, true).1;
    assert_eq!(broken, 2, "the broken node says it before it is written");
    let broken = joined(Variant::LowerCountWins, new, old, true).0;
    assert_eq!(broken, Some(old), "the broken node goes back");
}

/// `NODE` cannot say a store 0, and a node that cannot write it ends. So a list never brings one.
// D-314
#[test]
fn a_store_zero_is_never_joined() {
    let mut book = with_three(Variant::Correct, 1, 103);
    let question = book.asks_at(place(2), Instant::ZERO).expect("asked");
    let list = answers(&with_three(Variant::Correct, 2, 0), question);
    let mut head = from(2, Kind::Here, 101);
    head.counts[2] = 2;
    book.judge(place(2), &head, &list, Instant::ZERO);
    let three = book.unwritten().map(|node| node.peers[&3].store);
    assert!(
        three.is_none_or(|store| store == 103),
        "NODE would get {three:?}"
    );
}

/// Who answers by another list may not have this node's store on file, so it is asked on until it answers by
/// the same one.
// D-314
#[test]
fn an_answer_by_another_list_ends_no_asking() {
    for (rules, on) in [(Variant::Correct, true), (Variant::AnyAnswerEnds, false)] {
        let mut book = with_three(rules, 2, 203);
        let told = [(1, 103), (1, 103), (2, 203), (2, 203)];
        let mut asked = Vec::new();
        for (second, (count, store)) in (1..).zip(told) {
            let now = Instant::ZERO + Duration::from_secs(second);
            let two = |(at, _): &(SocketAddr, u64)| *at == place(2);
            let question = book.questions(now).into_iter().find(two);
            asked.push(question.is_some());
            if let Some((_, question)) = question {
                let list = answers(&with_three(Variant::Correct, count, store), question);
                let mut head = from(2, Kind::Here, 101);
                head.counts[2] = short(count);
                book.judge(place(2), &head, &list, now);
            }
        }
        assert_eq!(
            asked,
            [true, on, on, false],
            "{rules:?}: asked until both have one list"
        );
    }
}

/// Node 2 asks from a new address. An answer would end its asking, and a crash would take back an address that
/// is not on the disk.
// D-314
#[test]
fn who_asks_from_a_new_address_is_answered_once_it_is_on_the_disk() {
    for (rules, early) in [
        (Variant::Correct, false),
        (Variant::AnswersBeforeKept, true),
    ] {
        let mut book = Book::new(is(Standing::Member, rules), 5);
        let answers = |book: &mut Book| {
            let verdict = book.judge(place(9), &from(2, Kind::Ask, 0), &ask(7), Instant::ZERO);
            matches!(verdict, Verdict::Answer(Kind::Here, ..))
        };
        let before = answers(&mut book);
        let node = book.unwritten().expect("the new address");
        book.wrote(node);
        let told = (before, answers(&mut book));
        assert_eq!(
            told,
            (early, true),
            "{rules:?}: an answer before the address is kept"
        );
    }
}

/// Another store has this node's own number under a higher count. That is told once, and nothing is taken.
// D-314
#[test]
fn a_list_with_another_store_for_this_node_is_not_taken() {
    let mut book = with_three(Variant::Correct, 1, 103);
    let mut two = is(Standing::Member, Variant::Correct);
    for (id, store) in [(1, 201), (3, 203)] {
        let peer = two.node.peers.get_mut(&id).expect("on the list");
        (peer.count, peer.store) = (2, store);
    }
    let two = Book::new(two, 5);
    for second in 0..2 {
        let now = Instant::ZERO + Duration::from_secs(second);
        let question = book.asks_at(place(2), now).expect("asked");
        let list = answers(&two, question);
        book.judge(place(2), &from(2, Kind::Here, 101), &list, now);
    }
    assert_eq!(book.unwritten(), None, "not node 3's either");
    let told = book.two_stores.iter().map(|it| (it.of, it.told));
    assert_eq!(told.collect::<Vec<_>>(), [(1, (2, 201))]);
}

/// Another disk has this node's place where one of the two others answers a question, by its store on file, with a
/// list that has another store for this node under a higher count. Nothing else ends it.
// D-318
#[test]
fn a_node_ends_by_a_higher_count_in_an_answer_of_a_store_on_file_alone() {
    let member = Is::Stands(Standing::Member);
    // This node has had `keeps` stores. Node 2 says that it is `state`, and that node `of` has another store.
    let hears_of = |rules, keeps, (of, told): (u64, (u64, u64)), sender, asked: bool, state| {
        let mut one = is(Standing::Member, rules);
        one.node.count = keeps;
        one.node.peers.get_mut(&1).expect("on the list").count = keeps;
        let mut book = Book::new(one, 5);
        let mut two = is(Standing::Member, Variant::Correct);
        let peer = two.node.peers.get_mut(&of).expect("on the list");
        (peer.count, peer.store) = told;
        let question = book.asks_at(place(2), Instant::ZERO).expect("asked");
        let question = if asked { question } else { question + 1 };
        let list = answers(&Book::new(two, 5), question);
        let mut list = Here::decode(&list).expect("an answer");
        list.is = state;
        let list = list.encode();
        let head = Head {
            store: sender,
            ..from(2, Kind::Here, 101)
        };
        book.judge(place(2), &head, &list, Instant::ZERO);
        (book.replaced, book.woken)
    };
    let hears = |rules, told, sender, asked: bool| {
        let (ended, woken) = hears_of(rules, 1, (1, told), sender, asked, member);
        assert_eq!(ended.is_some(), woken, "it wakes who ends it");
        ended
    };
    for (rules, told, sender, asked, ends, what) in [
        (
            Variant::Correct,
            (2, 201),
            102,
            true,
            Some(2),
            "a second store",
        ),
        (
            Variant::Correct,
            (1, 201),
            102,
            true,
            None,
            "an equal count",
        ),
        (
            Variant::Correct,
            (2, 101),
            102,
            true,
            None,
            "the same store",
        ),
        (
            Variant::Correct,
            (2, 201),
            777,
            true,
            None,
            "a stranger's word",
        ),
        (Variant::Correct, (2, 201), 102, false, None, "nobody asked"),
        (
            Variant::OldStoreStays,
            (2, 201),
            102,
            true,
            None,
            "before D-318",
        ),
        (
            Variant::ListFromAnyHere,
            (2, 201),
            102,
            false,
            Some(2),
            "any answer",
        ),
    ] {
        let ended = hears(rules, told, sender, asked);
        assert_eq!(ended, ends, "{rules:?}, {what}: whether the node ends");
    }
    // A node that founds or joins has no list of its own to go by yet.
    let orders = [Order::Init, Order::Replace, Order::Restore, Order::Add];
    let orders = orders.map(|order| Is::Stands(Standing::Joining(order)));
    for state in std::iter::once(Is::Blank).chain(orders) {
        let ended = hears_of(Variant::Correct, 1, (1, (2, 201)), 102, true, state);
        assert_eq!(ended.0, None, "{state:?}: who is no member ends nobody");
    }
    let ended = hears_of(Variant::Correct, 3, (1, (2, 201)), 102, true, member);
    assert_eq!(ended.0, None, "a lower count ends nobody");
    // It has a list to write by that, and goes on.
    let ended = hears_of(Variant::Correct, 1, (3, (2, 201)), 102, true, member);
    assert_eq!(
        ended,
        (None, true),
        "a second store of another node ends nobody"
    );
}

/// The new store of node 3 gets neither the place nor the start of the old one. So its first start is not one
/// of an older copy, and its place moves with it.
// D-314
#[test]
fn a_new_store_has_nothing_of_the_old_one() {
    let mut book = with_three(Variant::Correct, 1, 103);
    let (now, three) = (Instant::ZERO, name(ServerId(3)));
    let old = started(3, 40, Kind::Carried, 101);
    book.judge(place(9), &old, &Bytes::new(), now);
    let question = book.asks_at(place(8), now).expect("asked");
    book.joined.insert(3, (2, 203));
    let next = book.unwritten().expect("a new list");
    let line = &next.peers[&3];
    let expected = (Run::default(), place(3).to_string());
    assert_eq!((line.run, line.at.clone()), expected, "its line in NODE");
    book.wrote(next);
    let there = (place(3), Some(203));
    assert_eq!(book.whither(three), there, "where the file has it");
    // Its first start answers a question from before.
    let mut first = started(3, 1, Kind::Here, 101);
    (first.store, first.counts) = (203, [1, 1, 2]);
    let here = answers(&with_three(Variant::Correct, 2, 203), question);
    book.judge(place(8), &first, &here, now);
    assert_eq!(book.older, [], "no older copy");
    assert_eq!(book.whither(three), (place(8), Some(203)), "it is heard");
    let line = book.unwritten().expect("its place").peers[&3].clone();
    assert_eq!(line.run.count, 1, "its own start");
}

/// The old store of node 3 answers where the file has node 3. So the new one is not there: it is sent nothing
/// until it is heard, and it is asked for on.
// D-314
#[test]
fn an_old_store_at_the_place_of_the_new_one_is_not_taken_for_it() {
    let mut book = with_three(Variant::Correct, 2, 203);
    let (now, three) = (Instant::ZERO, name(ServerId(3)));
    assert_eq!(book.whither(three), (place(3), Some(203)), "by the file");
    let question = book.asks_at(place(3), now).expect("asked");
    let list = answers(&with_three(Variant::Correct, 1, 103), question);
    let old = from(3, Kind::Here, 101);
    assert_eq!(book.judge(place(3), &old, &list, now), Verdict::Done);
    assert_eq!(book.whither(three).0, three, "no place");
    let asked = |book: &mut Book, second| {
        let now = Instant::ZERO + Duration::from_secs(second);
        let asked = book.questions(now).into_iter().map(|(at, _)| at);
        asked.collect::<Vec<_>>().contains(&place(3))
    };
    assert!(asked(&mut book, 1), "asked for on");
    // A late answer that no question waits for is no word of the old store either.
    assert_eq!(book.judge(place(3), &old, &list, now), Verdict::Done);
    assert!(!book.knows(&old), "the old store is not heard");
    let new = Head {
        store: 203,
        counts: [1, 1, 2],
        ..old
    };
    let question = book.asked[&place(3)].number;
    let list = answers(&with_three(Variant::Correct, 2, 203), question);
    assert_eq!(book.judge(place(3), &new, &list, now), Verdict::Done);
    assert_eq!(book.whither(three), (place(3), Some(203)), "it is heard");
    assert!(!asked(&mut book, 2), "and asked for no more");
}

/// What a node says on the wire of whether it is settled is what its server said last, and nothing before that.
// D-320
#[test]
fn a_node_says_in_how_many_ranges_it_is_not_settled() {
    for (rules, unknown) in [
        (Variant::Correct, None),
        (Variant::UnknownIsSettled, Some(0)),
    ] {
        let mut book = Book::new(is(Standing::Member, rules), 5);
        let said = |book: &Book| {
            let here = book.here(5, CLUSTER, Instant::ZERO).encode();
            Here::decode(&here).expect("it reads").unsettled
        };
        assert_eq!(said(&book), None, "nobody has counted");
        for (counted, expected) in [(Some(41), Some(41)), (None, unknown), (Some(0), Some(0))] {
            book.counts(counted.map(|ranges| (ranges, None)), Instant::ZERO);
            assert_eq!(said(&book), expected, "{rules:?}, {counted:?}");
        }
    }
}

/// The log has a line of the first number, then of another one a minute later at the soonest, and of 0 at once, but
/// not twice in a row. The trace has each change.
// D-320
#[test]
fn the_log_says_once_a_minute_in_how_many_ranges_a_node_is_not_settled() {
    let mut book = Book::new(is(Standing::Member, Variant::Correct), 5);
    let quiet = |ranges| Some((ranges, false));
    let loud = |ranges| Some((Some(ranges), true));
    for (second, ranges, expected) in [
        (0, None, None),
        (1, Some(41), loud(41)),
        (2, Some(41), None),
        (3, Some(40), quiet(Some(40))),
        (60, Some(39), quiet(Some(39))),
        (61, Some(39), loud(39)),
        (62, Some(0), loud(0)),
        (63, None, quiet(None)),
        (64, Some(0), quiet(Some(0))),
        (65, Some(2), quiet(Some(2))),
        (66, Some(0), quiet(Some(0))),
        (122, Some(2), loud(2)),
    ] {
        let now = Instant::ZERO + Duration::from_secs(second);
        let counted = ranges.map(|ranges| (ranges, None));
        assert_eq!(book.counts(counted, now), expected, "second {second}");
    }
}

/// Who types `replace` at a member hears in how many ranges it is not settled, by a number that was counted for his
/// question. An order that asks nothing, and one for another node, hears who the member is, as before.
// D-324
#[test]
fn who_types_replace_at_a_member_hears_a_number_that_was_counted_for_him() {
    let now = Instant::ZERO;
    let until = now + Duration::from_secs(60);
    let rests = |round| Some((4, Some(Rests { round, until })));
    let mut book = Book::new(is(Standing::Member, Variant::Correct), 5);
    let head = Head {
        kind: Kind::Order,
        ..client(0)
    };
    let hears = |book: &mut Book, body: Bytes| {
        let answer = book.judge(place(9), &head, &body, now);
        let Verdict::Answer(Kind::Told, 0, told) = answer else {
            panic!("no answer: {answer:?}");
        };
        Told::decode(&told).expect("it reads")
    };
    let order = |node| Replaces { node, gone: false };
    book.round = 2;
    book.counts(rests(2), now);
    let old = hears(&mut book, order(1).asking(7));
    assert_eq!(
        old,
        Told::Unsettled(7, None),
        "a number of before the command"
    );
    book.round = 3;
    book.counts(rests(3), now);
    let new = hears(&mut book, order(1).asking(7));
    assert_eq!(
        new,
        Told::Unsettled(7, Some(4)),
        "a number for its question"
    );
    let next = hears(&mut book, order(1).asking(8));
    assert_eq!(next, Told::Unsettled(8, None), "another command");
    let member = Told::Member(1, CLUSTER);
    assert_eq!(
        hears(&mut book, order(1).encode()),
        member,
        "it asks nothing"
    );
    assert_eq!(
        hears(&mut book, order(2).asking(7)),
        member,
        "node 2 is asked"
    );
}

/// Whoever asks `book` by `question` at `now` hears in how many ranges the node is not settled.
// D-320
fn hears_of(book: &mut Book, question: u64, now: Instant) -> Option<u32> {
    let head = Head {
        kind: Kind::Ask,
        ..client(CLUSTER)
    };
    let answer = book.judge(place(9), &head, &ask(question), now);
    let Verdict::Answer(Kind::Here, _, here) = answer else {
        panic!("no answer: {answer:?}");
    };
    let here = Here::decode(&here).expect("it reads");
    assert_eq!(here.question, question);
    here.unsettled
}

/// A number counts for a question once every answer in it is one to a round that began after that question had come for
/// the first time. A question that was forgotten is a new one, and so is each after a start.
// D-320
#[test]
fn a_number_counts_for_a_question_only_where_the_others_were_asked_after_it() {
    let now = Instant::ZERO;
    let until = now + Duration::from_secs(60);
    let rests = |round| Some((0, Some(Rests { round, until })));
    let mut book = Book::new(is(Standing::Member, Variant::Correct), 5);
    book.round = 2;
    book.counts(rests(2), now);
    assert_eq!(
        hears_of(&mut book, 7, now),
        None,
        "it comes for the first time"
    );
    book.round = 3;
    assert_eq!(
        hears_of(&mut book, 7, now),
        None,
        "the others are asked, and nobody has counted"
    );
    // The answer is a late one to the round before, or the other node's is still that of the round before.
    book.counts(rests(2), now);
    assert_eq!(
        hears_of(&mut book, 7, now),
        None,
        "an answer to the round before"
    );
    book.counts(rests(3), now);
    assert_eq!(
        hears_of(&mut book, 7, now),
        Some(0),
        "all were asked behind it"
    );
    assert_eq!(
        hears_of(&mut book, 8, now),
        None,
        "another question comes behind that round"
    );

    // Eight questions are kept, those that came last.
    let come = |book: &mut Book, others: std::ops::Range<u64>| {
        for other in others {
            assert_eq!(hears_of(book, other, now), None, "question {other}");
        }
    };
    come(&mut book, 11..17);
    assert_eq!(
        hears_of(&mut book, 7, now),
        Some(0),
        "it is kept beside seven others"
    );
    come(&mut book, 21..28);
    assert_eq!(
        hears_of(&mut book, 7, now),
        Some(0),
        "it came again before the last seven"
    );
    come(&mut book, 31..39);
    assert_eq!(
        hears_of(&mut book, 7, now),
        None,
        "it was forgotten, and is a new one"
    );

    // The node starts anew. It knows no question of before, and one that comes before its first round counts from there.
    let mut book = Book::new(is(Standing::Member, Variant::Correct), 5);
    assert_eq!(
        hears_of(&mut book, 7, now),
        None,
        "nobody has counted since the start"
    );
    book.round = 1;
    book.counts(rests(1), now);
    assert_eq!(
        hears_of(&mut book, 7, now),
        Some(0),
        "the first round after the start"
    );

    // A node whose engine was never rebuilt needs no answer. Whoever asks for the first time hears its number at once.
    book.counts(Some((0, None)), now);
    assert_eq!(
        hears_of(&mut book, 9, now),
        Some(0),
        "a number that rests on no answer"
    );
}

/// A number ends with the five seconds of the oldest answer in it, where the server has not counted anew by then too.
// D-320
#[test]
fn a_number_is_not_given_any_more_once_its_oldest_answer_is_too_old() {
    let at = |millis| Instant::ZERO + Duration::from_millis(millis);
    let mut book = Book::new(is(Standing::Member, Variant::Correct), 5);
    assert_eq!(hears_of(&mut book, 7, at(0)), None);
    let rests = Rests {
        round: 1,
        until: at(5_000),
    };
    book.round = 1;
    book.counts(Some((0, Some(rests))), at(100));
    assert_eq!(hears_of(&mut book, 7, at(4_999)), Some(0), "it holds");
    assert_eq!(
        hears_of(&mut book, 7, at(5_000)),
        None,
        "its five seconds are over"
    );
}

/// Node `node` with its store on file, and with `two` and `three` as the places of nodes 2 and 3.
fn listing(node: u64, rules: Variant, two: (u64, u64), three: (u64, u64)) -> Book {
    let mut who = is(Standing::Member, rules);
    for (id, place) in [(2, two), (3, three)] {
        let peer = who.node.peers.get_mut(&id).expect("on the list");
        (peer.count, peer.store) = place;
    }
    let peer = &who.node.peers[&node];
    (who.node.count, who.node.store) = (peer.count, peer.store);
    who.node.node = node;
    Book::new(who, 5)
}

/// The places of nodes 2 and 3 as `node` has them.
fn two_and_three(node: &NodeFile) -> [(u64, u64); 2] {
    [2, 3].map(|id| (node.peers[&id].count, node.peers[&id].store))
}

/// `one` asks where `by` runs, which answers with its list. Gives what goes into `NODE` of `one` by then.
fn told_by(one: &mut Book, by: &Book) -> Option<[(u64, u64); 2]> {
    let at = place(by.is.node.node);
    let question = one.asks_at(at, Instant::ZERO).expect("asked");
    let (head, list) = (by.head(Kind::Here, 101), answers(by, question));
    assert_eq!(one.judge(at, &head, &list, Instant::ZERO), Verdict::Done);
    one.unwritten().map(|node| two_and_three(&node))
}

const OLD_TWO: (u64, u64) = (1, 102);
const NEW_TWO: (u64, u64) = (2, 202);
const OLD_THREE: (u64, u64) = (1, 103);
const NEW_THREE: (u64, u64) = (2, 203);

/// Two orders, and no disk was lost. Node 3 is not heard for a while, and its new store lands at node 2. Then
/// node 2 is not heard, and its own new store lands at node 1, by node 1 and the old node 3. Node 1 refuses the
/// new store of node 3, and the old node 2, which has it, answers a question of node 1. With that list node 1
/// would be alone beside two stores that have nothing.
// D-319
#[test]
fn a_store_that_is_out_does_not_bring_what_the_node_has_refused() {
    let lands = |book: &mut Book, node: u64, (count, store): (u64, u64)| {
        let mut counts = [1; 3];
        counts[usize::try_from(node).expect("small") - 1] = short(count);
        let head = Head {
            store,
            counts,
            ..from(node, Kind::Take, 0)
        };
        let take = Take {
            question: 1,
            gone: false,
        };
        let (file, waiting) = (book.is.node.clone(), book.joined.clone());
        let rules = Variant::Correct;
        let three = [1, 2, 3];
        let answer = replacing::asked(&file, three, &waiting, Some(0), "-", (&head, &take), rules);
        if let Answer::Writes(file) = &answer {
            book.wrote(file.clone());
        }
        answer
    };
    for (rules, brings) in [
        (Variant::Correct, None),
        (Variant::ListFromAnyStore, Some([NEW_TWO, NEW_THREE])),
    ] {
        let mut one = listing(1, rules, OLD_TWO, OLD_THREE);
        let mut two = listing(2, rules, OLD_TWO, OLD_THREE);
        lands(&mut two, 3, NEW_THREE);
        assert_eq!(two_and_three(&two.is.node), [OLD_TWO, NEW_THREE]);
        lands(&mut one, 2, NEW_TWO);
        assert_eq!(two_and_three(&one.is.node), [NEW_TWO, OLD_THREE]);
        let no = Answer::Refuses(No::AnotherList);
        assert_eq!(lands(&mut one, 3, NEW_THREE), no, "it refuses the other");
        assert_eq!(
            told_by(&mut one, &two),
            brings,
            "{rules:?}: what the list of a store that is out brings"
        );
    }
}

/// Of the giver's place the highest count speaks: that on file, one that waits for its write, or the one in the
/// list itself.
// D-319
#[test]
fn a_list_counts_where_its_giver_stands_on_the_joined_one() {
    let old = listing(2, Variant::Correct, OLD_TWO, NEW_THREE);
    // Node 3 has told of the new node 2, and that is not written yet when the old one answers.
    let mut one = listing(1, Variant::Correct, OLD_TWO, OLD_THREE);
    let three = listing(3, Variant::Correct, NEW_TWO, OLD_THREE);
    let waits = Some([NEW_TWO, OLD_THREE]);
    assert_eq!(told_by(&mut one, &three), waits, "node 3 is on file");
    assert_eq!(
        told_by(&mut one, &old),
        waits,
        "the old node 2 is out by what waits for its write"
    );
    // A node with an older list takes the newer one from a store that it did not know.
    let mut one = listing(1, Variant::Correct, OLD_TWO, OLD_THREE);
    let new = listing(2, Variant::Correct, NEW_TWO, NEW_THREE);
    assert_eq!(
        told_by(&mut one, &new),
        Some([NEW_TWO, NEW_THREE]),
        "a new store says itself that it is one"
    );
    // Two stores under one count: the one on file stays, and the log tells of the other.
    let mut one = listing(1, Variant::Correct, NEW_TWO, OLD_THREE);
    let second = listing(2, Variant::Correct, (2, 212), NEW_THREE);
    assert_eq!(told_by(&mut one, &second), None, "not the one on file");
    let told = one.two_stores.iter().map(|it| (it.of, it.told, it.keeps));
    assert_eq!(told.collect::<Vec<_>>(), [(2, (2, 212), NEW_TWO)]);
}

/// A member never asks for a place, so it drops a no. Who is none takes no new store in, and drops a `Take`.
// D-319, D-323
#[test]
fn a_take_is_for_a_member_and_the_no_to_it_for_who_has_asked() {
    let begins = Standing::Joining(Order::Init);
    for (standing, kind) in [(Standing::Member, Kind::Refused), (begins, Kind::Take)] {
        let is = is(standing, Variant::Correct);
        let body = Bytes::from_static(&[1; 13]);
        let verdict = judged(is, place(3), from(3, kind, 101), &body);
        let drops = Verdict::Drop(Why::NotYet);
        assert_eq!(verdict, drops, "{standing:?}, {kind:?}");
    }
}

// D-311, ananke#534
#[path = "named/older_tests.rs"]
mod older;

// D-327
#[path = "named/beyond_tests.rs"]
mod beyond;

// D-323
#[path = "named/taking_tests.rs"]
mod taking;

// D-323
#[path = "named/driver_tests.rs"]
mod driver;

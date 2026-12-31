use ananke_env::sim::{Sim, SimConfig};
use ananke_raft::apply::Command;
use ananke_raft::client::Request;

use super::*;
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
            Verdict::Take(place(9)),
        ),
        // Nothing compares the store that sends with the one on file yet.
        (
            "another store of node 2",
            Head {
                store: 999,
                ..from(2, Kind::Carried, 101)
            },
            Verdict::Take(name(ServerId(2))),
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
        ("Take", from(2, Kind::Take, 101), Verdict::Drop(Why::NotYet)),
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
        let verdict = judged(member, place(9), question, &ask(77));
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
    let beyond = from(4, Kind::Carried, 101);
    book.judge(place(5), &beyond, &Bytes::new(), Instant::ZERO);
    assert_eq!(book.whither(place(5)), (place(5), Some(104)));
}

/// The three have names, so a real address is another node's, whoever of the three is there now. And of
/// two nodes that were heard at one address the last one is there.
#[test]
fn a_real_address_is_the_last_other_node_that_was_heard_there() {
    let store_at = |rules, at, heard: &[u64]| {
        let mut book = Book::new(is(Standing::Member, rules), 5);
        for id in heard {
            let packet = from(*id, Kind::Carried, 101);
            book.judge(place(at), &packet, &Bytes::new(), Instant::ZERO);
        }
        book.whither(place(at)).1
    };
    let cases: [(&str, u64, &[u64], Option<u64>); 5] = [
        ("node 3 where range 0 has node 4", 6, &[4, 3], Some(104)),
        ("node 3 where nobody was heard", 6, &[3], None),
        ("node 5 where a file has node 3", 3, &[5], Some(105)),
        ("node 5 after node 4", 6, &[4, 5], Some(105)),
        ("node 4 after node 5", 6, &[5, 4], Some(104)),
    ];
    for (what, at, heard, store) in cases {
        assert_eq!(store_at(Variant::Correct, at, heard), store, "{what}");
    }
    let broken = store_at(Variant::RealAddressAsFrom, 6, &[3]);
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

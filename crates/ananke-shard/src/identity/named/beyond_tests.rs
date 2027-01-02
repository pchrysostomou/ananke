//! A node beyond the three that founded the cluster (D-327): it counts by the store on its line, as each of the three
//! does, and the lines spread behind the list. Here node 1 meets nodes 4 and 5.

use super::*;

/// How many stores node `id` has had, and the last one. Its second store has 100 more.
fn line(id: u64, count: u64) -> Peer {
    Peer {
        count,
        store: count * 100 + id,
        run: Run::default(),
        at: place(id).to_string(),
    }
}

/// Node `id`, whose file and list have the three, with the lines of `beyond` as well.
fn who(id: u64, beyond: &[(u64, u64)], rules: Variant) -> Identity {
    let mut who = is(Standing::Member, rules);
    let lines = beyond.iter().map(|(id, count)| (*id, line(*id, *count)));
    who.node.peers.extend(lines);
    let own = who.node.peers[&id].clone();
    (who.node.node, who.node.store, who.node.count) = (id, own.store, own.count);
    who.listen = place(id);
    who
}

fn book(id: u64, beyond: &[(u64, u64)], rules: Variant) -> Book {
    Book::new(who(id, beyond, rules), 1000 * id)
}

/// A packet of `of` of this kind, from `at`.
fn sends(one: &mut Book, of: &Book, at: u64, kind: Kind, body: &Bytes, now: Instant) -> Verdict {
    let to = if kind == Kind::Ask {
        0
    } else {
        one.is.node.store
    };
    one.judge(place(at), &of.head(kind, to), body, now)
}

/// Whether `one` hears a packet of the server of `of`, and by its name.
fn hears(one: &mut Book, of: &Book, at: u64, now: Instant) -> bool {
    match sends(one, of, at, Kind::Carried, &Bytes::new(), now) {
        Verdict::Take(from) => {
            assert_eq!(from, name(ServerId(of.is.node.node)), "the sender's name");
            true
        }
        Verdict::Lists(..) => false,
        other => panic!("{other:?}"),
    }
}

/// `one` has a question open at `at`, and `of` answers it from there.
fn answers_it(one: &mut Book, of: &Book, at: u64, now: Instant) {
    let question = one.asked.get(&place(at)).expect("it is asked").number;
    let here = of.here(question, CLUSTER, now).encode();
    let verdict = sends(one, of, at, Kind::Here, &here, now);
    assert!(matches!(verdict, Verdict::Done), "{verdict:?}");
}

/// The task that writes `NODE` has its turn.
fn writes(one: &mut Book) -> Option<NodeFile> {
    let next = one.unwritten()?;
    one.wrote(next.clone());
    Some(next)
}

fn at_second(second: u64) -> Instant {
    Instant::ZERO + Duration::from_secs(second)
}

/// Dropped, asked, answered by a member with its own line, written, heard. And then only that store is.
// D-327
#[test]
fn a_node_beyond_is_heard_by_the_store_on_its_line_alone() {
    let four = book(4, &[(4, 1)], Variant::Correct);
    // A second machine that is node 4, under the same count, and one that has its place by a higher one.
    let mut twin = book(4, &[(4, 1)], Variant::Correct);
    (
        twin.is.node.store,
        twin.is.node.peers.get_mut(&4).expect("its own").store,
    ) = (904, 904);
    let second = book(4, &[(4, 2)], Variant::Correct);

    let mut one = book(1, &[], Variant::Correct);
    assert!(!hears(&mut one, &four, 4, at_second(0)), "no line yet");
    answers_it(&mut one, &four, 4, at_second(0));
    assert!(
        !hears(&mut one, &four, 4, at_second(1)),
        "not on the disk yet"
    );
    let file = writes(&mut one).expect("a line for node 4");
    assert_eq!(file.peers[&4], line(4, 1));
    assert!(hears(&mut one, &four, 4, at_second(1)), "on the disk");
    assert_eq!(one.whither(name(ServerId(4))), (place(4), Some(104)));
    assert_eq!(
        one.whither(place(4)),
        (place(4), None),
        "a client's address"
    );

    assert!(!hears(&mut one, &twin, 6, at_second(2)), "another store");
    answers_it(&mut one, &twin, 6, at_second(2));
    assert_eq!(
        one.two_stores.len(),
        1,
        "the log says two stores under one count"
    );
    assert_eq!(one.unwritten(), None, "the first one stays");
    assert!(
        !hears(&mut one, &twin, 6, at_second(4)),
        "also after its answer"
    );
    assert!(hears(&mut one, &four, 4, at_second(4)), "the first one");

    assert!(
        !hears(&mut one, &second, 7, at_second(5)),
        "no second store yet"
    );
    answers_it(&mut one, &second, 7, at_second(5));
    assert!(
        hears(&mut one, &four, 4, at_second(5)),
        "until the new one is written"
    );
    writes(&mut one).expect("the second store's line");
    assert!(
        hears(&mut one, &second, 7, at_second(6)),
        "the second store"
    );
    assert!(
        !hears(&mut one, &four, 4, at_second(7)),
        "the first one no more"
    );
    answers_it(&mut one, &four, 4, at_second(7));
    assert_eq!(one.unwritten(), None, "a lower count");
    // The old store has heard node 1's lines with that, and asks. By the answer it ends.
    let mut old = book(4, &[(4, 1)], Variant::Correct);
    old.asks.clear();
    let told = one.here(0, 0, at_second(7)).encode();
    let verdict = sends(&mut old, &one, 1, Kind::Here, &told, at_second(7));
    assert!(
        matches!(verdict, Verdict::Lists(..)),
        "it asks: {verdict:?}"
    );
    assert_eq!(old.replaced, None, "nobody asked for that");
    answers_it(&mut old, &one, 1, at_second(7));
    assert_eq!(old.replaced, Some(2));
    assert!(
        !hears(&mut one, &four, 4, at_second(9)),
        "nor after its answer"
    );

    // The node of before hears whoever has answered last.
    let mut broken = book(1, &[], Variant::BeyondByLastAnswer);
    let heard = [&four, &twin, &four, &twin].map(|of| {
        let now = at_second(broken.question);
        assert!(
            !hears(&mut broken, of, 4, now),
            "the other one answered last"
        );
        answers_it(&mut broken, of, 4, now);
        hears(&mut broken, of, 4, now)
    });
    assert_eq!(heard, [true; 4], "both, in turn");
}

/// Nodes 4 and 5 know the three. Node 1 has heard both, and each of them gets the other's line from it: who sends to a
/// name without a line has the three asked, once a second.
// D-327
#[test]
fn whoever_lacks_a_line_gets_it_from_the_three() {
    let now = at_second(3);
    let mut four = book(4, &[(4, 1)], Variant::Correct);
    four.asks.clear();
    assert_eq!(four.questions(now), [], "it has nobody to ask for");
    let five = name(ServerId(5));
    assert_eq!(four.whither(five), (five, None), "no line and no place");
    four.wants = true;
    let asked: Vec<_> = four.questions(now).into_iter().map(|(at, _)| at).collect();
    assert_eq!(asked, [place(1), place(2), place(3)], "each of the three");
    assert_eq!(four.questions(now), [], "once");

    // Node 1 has heard node 5 at another place than its first one.
    let mut one = book(1, &[(4, 1), (5, 2)], Variant::Correct);
    assert!(hears(
        &mut one,
        &book(5, &[(5, 2)], Variant::Correct),
        9,
        now
    ));
    answers_it(&mut four, &one, 1, now);
    let file = writes(&mut four).expect("a line for node 5");
    let there = Peer {
        at: place(9).to_string(),
        ..line(5, 2)
    };
    assert_eq!(file.peers[&5], there);
    assert_eq!(four.whither(five), (place(9), Some(205)));
    let asked: Vec<_> = four.questions(at_second(4)).into_iter().collect();
    assert_eq!(
        asked.iter().map(|(at, _)| *at).collect::<Vec<_>>(),
        [place(9)]
    );

    // A member of before says nothing of them, and nothing is taken from it.
    let mut alone = book(4, &[(4, 1)], Variant::Correct);
    let question = alone.asks_at(place(1), now).expect("asked");
    let old = Here {
        beyond: None,
        ..one.here(question, CLUSTER, now)
    };
    let body = old.encode();
    sends(&mut alone, &one, 1, Kind::Here, &body, now);
    assert_eq!(alone.joined, BTreeMap::new());
    assert!(
        alone.asks.contains(&1),
        "it is asked on: this store may not be on file there"
    );
}

/// Where both have moved, the three know where each is. A member that has not heard a node itself since its start
/// moves no place.
// D-327
#[test]
fn a_member_tells_where_a_node_beyond_is_that_has_not_answered_yet() {
    let now = at_second(1);
    let moved = |one: &mut Book| {
        let five = book(5, &[(4, 1), (5, 1)], Variant::Correct);
        assert!(hears(one, &five, 8, now));
    };
    let place_by = |heard: bool| {
        let lines = [(4, 1), (5, 1)];
        let mut one = book(1, &lines, Variant::Correct);
        one.places.insert(5, place(8));
        if heard {
            moved(&mut one);
        }
        let mut four = book(4, &lines, Variant::Correct);
        four.questions(now);
        answers_it(&mut four, &one, 1, now);
        four.whither(name(ServerId(5))).0
    };
    assert_eq!(place_by(true), place(8), "where node 1 has heard it");
    assert_eq!(place_by(false), place(5), "node 1 has not heard it");
    // Once it has answered, only its own packets say where it is.
    let lines = [(4, 1), (5, 1)];
    let mut four = book(4, &lines, Variant::Correct);
    four.questions(now);
    answers_it(&mut four, &book(5, &lines, Variant::Correct), 5, now);
    assert!(!four.asks.contains(&5), "its own store is on file there");
    let mut one = book(1, &lines, Variant::Correct);
    moved(&mut one);
    answers_it(&mut four, &one, 1, now);
    assert_eq!(four.whither(name(ServerId(5))).0, place(5));
}

/// A node asks everyone on file, and ends where a member on its file has another store for its number. It is asked on
/// until its own store is on file there.
// D-327
#[test]
fn a_node_beyond_starts_by_its_file_and_ends_once_it_is_replaced() {
    let lines = [(4, 1), (5, 1)];
    let mut four = book(4, &lines, Variant::Correct);
    let asked: Vec<_> = four
        .questions(at_second(0))
        .into_iter()
        .map(|(at, _)| at)
        .collect();
    assert_eq!(asked, [1, 2, 3, 5].map(place));
    answers_it(&mut four, &book(1, &[], Variant::Correct), 1, at_second(0));
    answers_it(
        &mut four,
        &book(2, &[(4, 1)], Variant::Correct),
        2,
        at_second(0),
    );
    assert_eq!(
        four.asks,
        BTreeSet::from([1, 3, 5]),
        "node 1 has no line for it"
    );
    assert_eq!(four.replaced, None);
    answers_it(
        &mut four,
        &book(3, &[(4, 2)], Variant::Correct),
        3,
        at_second(0),
    );
    assert_eq!(four.replaced, Some(2));
}

/// Who only asks is asked too where it has no line, and a client never is.
// D-327
#[test]
fn a_question_of_a_node_without_a_line_is_answered_and_asked_back() {
    let now = at_second(0);
    let mut one = book(1, &[], Variant::Correct);
    one.asks.clear();
    let four = book(4, &[(4, 1)], Variant::Correct);
    let verdict = sends(&mut one, &four, 4, Kind::Ask, &ask(7), now);
    assert!(
        matches!(verdict, Verdict::Answer(Kind::Here, 104, _)),
        "{verdict:?}"
    );
    let asked: Vec<_> = one.questions(now).into_iter().map(|(at, _)| at).collect();
    assert_eq!(asked, [place(4)]);
    let asks = Head {
        kind: Kind::Ask,
        ..client(CLUSTER)
    };
    one.judge(place(8), &asks, &ask(8), now);
    let asked = asked_by(&mut one, at_second(1));
    assert_eq!(
        asked,
        [place(4)],
        "node 4, which has not answered, and no client"
    );
}

/// The head of each packet has the counts of the three that founded, also where a node beyond has a number below theirs.
// D-327
#[test]
fn a_head_has_the_counts_of_the_three_that_founded() {
    let mut who = is(Standing::Member, Variant::Correct);
    who.three = [2, 3, 4];
    let lines = [(1, 7), (2, 1), (3, 2), (4, 3), (9, 8)];
    who.node.peers = lines.map(|(id, count)| (id, line(id, count))).into();
    let book = Book::new(who, 5);
    assert_eq!(book.head(Kind::Carried, 1).counts, [1, 2, 3]);
    let here = book.here(1, CLUSTER, Instant::ZERO);
    assert_eq!(here.list.map(|one| one.node), [2, 3, 4]);
    let beyond = here.beyond.expect("it says them");
    let beyond: Vec<_> = beyond.iter().map(|one| one.listed.node).collect();
    assert_eq!(beyond, [1, 9]);
}

/// A new store of node 3 is taken as before where nodes 4 and 5 are on file, and its counts are laid beside those of
/// the three alone. The node of before lays every line beside them and refuses for good.
// D-327
#[test]
fn a_take_goes_by_the_three_with_more_lines_on_file() {
    let says = |rules| {
        let node = who(1, &[(4, 1), (5, 6)], rules).node;
        let head = Head {
            store: 203,
            counts: [1, 1, 2],
            ..from(3, Kind::Take, 101)
        };
        let take = Take {
            question: 5,
            gone: false,
        };
        let none = lists::Places::new();
        // The file can have them in another order.
        replacing::asked(&node, [3, 1, 2], &none, Some(0), "-", (&head, &take), rules)
    };
    let Answer::Writes(next) = says(Variant::Correct) else {
        panic!("{:?}", says(Variant::Correct));
    };
    let counts: Vec<_> = next.peers.values().map(|peer| peer.count).collect();
    assert_eq!(counts, [1, 1, 2, 1, 6]);
    let broken = says(Variant::AllLinesCompared);
    assert_eq!(broken, Answer::Refuses(No::AnotherList));
}

/// A packet to a name without a line has each of the three asked, once a second for as long as the server sends there.
/// Nothing is asked while it sends nothing.
// D-327
#[test]
fn a_packet_to_a_name_without_a_line_has_the_three_asked() {
    let mut sim = Sim::new(SimConfig::new(1));
    let asked = std::sync::Arc::new(Mutex::new(Vec::new()));
    let four = sim.add_node();
    for id in [1, 2, 3] {
        let at = sim.add_node();
        let (env, asked) = (sim.env(at), asked.clone());
        env.clone().spawn("one of the three", async move {
            let socket = env.net().bind(place(id)).await.expect("a socket");
            while let Ok((_, packet)) = socket.recv().await {
                let Read::Whole(head, _) = Head::read(&packet) else {
                    panic!("no head: {packet:?}");
                };
                let since = env.clock().now().duration_since(Instant::ZERO);
                lock(&asked).push((since.as_secs(), id, head.kind));
            }
        });
    }
    let env = sim.env(four);
    env.clone().spawn("node 4", async move {
        let socket = env.net().bind(place(4)).await.expect("a socket");
        let named = Named::node(env.clone(), socket, who(4, &[(4, 1)], Variant::Correct));
        let Speaks::Node(book) = &named.speaks else {
            panic!("it knows who it is");
        };
        // Its start is over: the three have answered.
        lock(book).asks.clear();
        for turn in 0..4 {
            if turn == 1 || turn == 2 {
                let packet = Bytes::from_static(b"an entry");
                let sent = named.send(name(ServerId(5)), packet).await;
                sent.expect("dropped, and no error");
            }
            named.asks().await;
            env.clock().sleep(Duration::from_millis(1100)).await;
        }
    });
    sim.run_for(Duration::from_secs(5));
    let mut asked = std::mem::take(&mut *lock(&asked));
    asked.sort_unstable();
    let each = |second| [1, 2, 3].map(|id| (second, id, Kind::Ask));
    assert_eq!(asked, [each(1), each(2)].concat());
}

/// Node 1 has the second store of node 4 on file. Node 2 still has the first one, and answers it.
// D-327
#[test]
fn a_line_of_a_node_beyond_does_not_go_back() {
    let now = at_second(1);
    let mut one = book(1, &[(4, 2)], Variant::Correct);
    one.questions(now);
    answers_it(&mut one, &book(2, &[(4, 1)], Variant::Correct), 2, now);
    writes(&mut one);
    assert_eq!(one.listed(4), Some((2, 204)), "an earlier store of node 4");
}

/// Node 4 has heard node 5 at its new place, and that one has not answered yet. A member that has it at the old one
/// moves nothing.
// D-327
#[test]
fn a_node_that_was_heard_is_not_moved_by_the_word_of_a_member() {
    let (now, lines) = (at_second(1), [(4, 1), (5, 1)]);
    let five = book(5, &lines, Variant::Correct);
    let mut one = book(1, &lines, Variant::Correct);
    assert!(hears(&mut one, &five, 5, now));
    let mut four = book(4, &lines, Variant::Correct);
    four.questions(now);
    assert!(hears(&mut four, &five, 8, now));
    assert!(four.asks.contains(&5), "it has not answered");
    answers_it(&mut four, &one, 1, now);
    let there = four.whither(name(ServerId(5))).0;
    assert_eq!(there, place(8), "where node 4 has heard it");
}

/// Node 4 has a second store of node 3 on its list. By its word nobody takes that store and node 3 does not end, and its
/// line for node 5 counts.
// D-327
#[test]
fn a_node_beyond_speaks_for_none_of_the_three() {
    let mut four = book(4, &[(4, 1), (5, 1)], Variant::Correct);
    four.is.node.peers.insert(3, line(3, 2));
    let (head, here) = (
        four.head(Kind::Here, 0),
        four.here(0, CLUSTER, at_second(1)),
    );
    for own in [1, 3, 6] {
        let file = lists::places(&who(own, &[(4, 1), (6, 1)], Variant::Correct).node);
        let brings = lists::brings(
            own,
            [1, 2, 3],
            (&file, &lists::Places::new()),
            &mut lists::Given::default(),
            (&head, &here),
            Variant::Correct,
        );
        let only = lists::Brings {
            newer: lists::Places::from([(5, (1, 105))]),
            ..lists::Brings::default()
        };
        assert_eq!(brings, only, "what node 4 brings node {own}");
    }
}

/// Node `id` with the second stores of `new`.
fn with(id: u64, new: &[u64]) -> Book {
    let mut with = book(id, &[(4, 1)], Variant::Correct);
    for of in new {
        with.is.node.peers.insert(*of, line(*of, 2));
    }
    let own = with.is.node.peers[&id].clone();
    (with.is.node.store, with.is.node.count) = (own.store, own.count);
    with
}

/// Whom `one` asks at this time.
fn asked_by(one: &mut Book, now: Instant) -> Vec<SocketAddr> {
    one.questions(now).into_iter().map(|(at, _)| at).collect()
}

/// Node 2 alone has a second store of node 3. Node 4 asks the three from then on, once a second, and has that store on file
/// once node 1 says the same.
// D-327
#[test]
fn a_node_beyond_takes_a_list_of_the_three_that_two_of_them_give() {
    let (mut four, all) = (with(4, &[]), [1, 2, 3].map(place));
    assert_eq!(asked_by(&mut four, at_second(1)), all);
    for id in [1, 2, 3] {
        answers_it(&mut four, &with(id, &[]), id, at_second(1));
    }
    assert!(asked_by(&mut four, at_second(2)).is_empty(), "they agree");
    let two = with(2, &[3]);
    assert!(!hears(&mut four, &two, 2, at_second(3)), "another list");
    answers_it(&mut four, &two, 2, at_second(3));
    for second in [4, 5] {
        writes(&mut four);
        assert_eq!(four.listed(3), Some((1, 103)), "node 2 alone has said it");
        assert_eq!(
            asked_by(&mut four, at_second(second)),
            all,
            "no second voice"
        );
        answers_it(&mut four, &with(1, &[]), 1, at_second(second));
    }
    assert_eq!(asked_by(&mut four, at_second(6)), all);
    answers_it(&mut four, &with(1, &[3]), 1, at_second(6));
    assert_eq!(four.listed(3), Some((1, 103)), "not on the disk yet");
    writes(&mut four);
    assert_eq!(four.listed(3), Some((2, 203)), "two have said it");
    assert!(!four.given.waits(), "nobody is asked for that any more");
    assert!(hears(&mut four, &two, 2, at_second(7)));
}

/// Nodes 2 and 3 have second stores where no file of node 4 has them, and node 1 is away. They only ask node 4. It asks
/// them back there, and goes by their list.
// D-327
#[test]
fn a_new_store_that_asks_a_node_beyond_is_asked_back() {
    let (now, mut four) = (at_second(1), with(4, &[]));
    let new = [(with(2, &[2, 3]), 7), (with(3, &[2, 3]), 8)];
    for (new, at) in &new {
        let verdict = sends(&mut four, new, *at, Kind::Ask, &ask(9), now);
        assert!(matches!(verdict, Verdict::Answer(Kind::Here, ..)));
    }
    let asked = asked_by(&mut four, now);
    for (new, at) in &new {
        assert!(
            asked.contains(&place(*at)),
            "asked where it speaks: {asked:?}"
        );
        answers_it(&mut four, new, *at, now);
    }
    writes(&mut four);
    let has = [2, 3].map(|id| four.listed(id));
    assert_eq!(has, [Some((2, 202)), Some((2, 203))], "both have said it");
}

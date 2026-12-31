use super::super::head::{FORM, Kind, Listed};
use super::super::step::EngineDir;
use super::*;

/// Stores 11 and 12 of the others, 13 on the lost disk, and 23 as the new one.
const LIST: [(u16, u64); 3] = [(1, 11), (1, 12), (1, 13)];
const Z: (u16, u64) = (2, 23);

fn head(node: u64, list: [(u16, u64); 3]) -> Head {
    Head {
        kind: Kind::Here,
        cluster: 7,
        node,
        store: list[index(node)].1,
        run: Run::default(),
        to: 0,
        counts: list.map(|(count, _)| count),
    }
}

/// What a settled member says to the question 5, which has not heard the old store.
fn here(list: [(u16, u64); 3]) -> Here {
    let mut all = [Listed::default(); 3];
    for ((one, node), (count, store)) in all.iter_mut().zip(1..).zip(list) {
        (one.node, one.count, one.store) = (node, count, store);
    }
    Here {
        question: 5,
        is: Is::Stands(Standing::Member),
        reads: FORM,
        given_up: false,
        founding: 1,
        unsettled: Some(0),
        list: all,
    }
}

fn index(node: u64) -> usize {
    usize::try_from(node).expect("small") - 1
}

fn three(node: u64) -> Configured {
    Configured {
        node,
        founding: 1,
        three: [1, 2, 3],
    }
}

fn order() -> Replacing {
    Replacing::new(three(3), 1, false, Variant::Correct)
}

/// A second in which both answer. Gives what the order writes.
fn a_second(order: &mut Replacing, answers: &[(Head, Here)]) -> Vec<Action> {
    let asked = order.second(5);
    assert_eq!(asked.len(), 2, "it asks both");
    let mut wrote = Vec::new();
    for (head, here) in answers {
        wrote.extend(order.hears(head, here, 23));
    }
    wrote
}

/// To whom `actions` say `Take`.
fn to(actions: &[Action]) -> Vec<u64> {
    let to = actions.iter().filter_map(|action| match action {
        Action::Send(To::Node(node), Packet::Take(_)) => Some(*node),
        _ => None,
    });
    to.collect()
}

/// Behind S2, by the list that both others have.
fn in_s3() -> Replacing {
    let both = [1, 2].map(|node| (head(node, LIST), here(LIST)));
    let mut order = order();
    for _ in 0..11 {
        a_second(&mut order, &both);
    }
    order.done();
    assert!(order.takes, "it has written its list");
    order
}

/// An order by `rules` in S1, in S3, or in S3 behind a new start.
fn begins(at: &str, rules: Variant) -> Replacing {
    if at == "S1" {
        return Replacing { rules, ..order() };
    }
    let order = Replacing { rules, ..in_s3() };
    if at == "S3" {
        return order;
    }
    let none = EngineSays {
        newest: None,
        first: None,
        others: false,
    };
    let node = order.node().expect("written").clone();
    let goes = Replacing::goes_on(three(3), node, &none, 2, rules);
    let (mut order, _) = goes.expect("its own disk");
    order.done();
    order
}

/// In which second `order` does something first, to whom it says `Take` then, and for what it has waited. `says`
/// is what a node answers in a second. An order that never does anything has the second 0.
fn first(
    mut order: Replacing,
    says: &dyn Fn(u32, u64) -> Option<Heard>,
) -> (u32, Vec<u64>, Vec<Waits>) {
    let mut waited = Vec::new();
    for second in 1..40 {
        let both: Vec<Heard> = [1, 2].iter().filter_map(|it| says(second, *it)).collect();
        let actions = a_second(&mut order, &both);
        if !actions.is_empty() {
            return (second, to(&actions), waited);
        }
        waited.extend(order.waits());
        waited.dedup();
    }
    (0, Vec::new(), waited)
}

/// Each reason for which an order waits before its first write, or ends.
#[test]
fn an_order_says_for_what_it_waits() {
    let both = || [1, 2].map(|node| (head(node, LIST), here(LIST)));
    let with = |change: &dyn Fn(&mut [Heard; 2])| {
        let mut answers = both();
        change(&mut answers);
        answers.to_vec()
    };
    let mut newer = LIST;
    newer[1] = (2, 22);
    for (answers, why, ends) in [
        (vec![], Waits::Answer(1), false),
        (both()[..1].to_vec(), Waits::Answer(2), false),
        (both().to_vec(), Waits::Quiet, false),
        (
            with(&|all| all.iter_mut().for_each(|it| it.1.is = Is::Blank)),
            Waits::NoCluster,
            true,
        ),
        (
            with(&|all| all[0].1.founding = 2),
            Waits::AnotherCluster(1),
            true,
        ),
        (with(&|all| all[1].0.cluster = 8), Waits::TwoClusters, true),
        (
            with(&|all| all[1].1.is = Is::Stands(Standing::Joining(Order::Init))),
            Waits::NoMember(2),
            false,
        ),
        (
            with(&|all| all[0] = (head(1, newer), here(newer))),
            Waits::OldStore(2),
            false,
        ),
        (
            with(&|all| all[0].1.unsettled = Some(4)),
            Waits::Unsettled(1, Some(4)),
            false,
        ),
        (
            with(&|all| all[1].1.unsettled = None),
            Waits::Unsettled(2, None),
            false,
        ),
    ] {
        let mut order = order();
        assert_eq!(a_second(&mut order, &answers), [], "{why:?}: nothing yet");
        assert_eq!(order.waits(), Some(why));
        assert_eq!(why.ends(), ends, "{why:?}: whether the order ends");
    }
    let beyond = Replacing::new(three(4), 1, false, Variant::Correct);
    assert_eq!(beyond.waits(), Some(Waits::Beyond));
    assert!(Waits::Beyond.ends(), "a fourth node has no place to take");
}

/// Nothing is written before nobody has heard the old store for ten seconds, and they begin again with each
/// word that it was heard.
#[test]
fn the_first_write_comes_ten_seconds_after_the_old_store_was_heard() {
    let both = [1, 2].map(|node| (head(node, LIST), here(LIST)));
    // The second in which node 1 hears the old store, and the one in which the order writes.
    for (heard, writes) in [(None, 11), (Some(6), 16)] {
        let mut order = order();
        let wrote = (1..30).find(|second| {
            let mut answers = both;
            if heard == Some(*second) {
                answers[0].1.list[2].heard = Some(0);
            }
            let wrote = a_second(&mut order, &answers);
            if heard == Some(*second) {
                assert_eq!(order.waits(), Some(Waits::OldRuns(1)));
            }
            !wrote.is_empty()
        });
        assert_eq!(wrote, Some(writes), "heard in second {heard:?}");
    }
}

/// S3: a `Take` goes out behind the answers of both, one to each that lacks the store, and not again before
/// both have answered after it. Whoever says no or is not settled any more stops it.
#[test]
fn a_take_goes_out_only_by_what_both_have_said_since_the_last_one() {
    let taken = {
        let mut list = LIST;
        list[2] = Z;
        list
    };
    let old = |node| (head(node, LIST), here(LIST));
    let new = |node| (head(node, taken), here(taken));
    let mut order = in_s3();
    assert_eq!(to(&order.second(5)), [], "it asks first");
    assert_eq!(
        order.hears(&old(1).0, &old(1).1, 5),
        [],
        "one is not enough"
    );
    let says = order.hears(&old(2).0, &old(2).1, 5);
    assert_eq!(to(&says), [1, 2], "both lack it");
    let again = order.hears(&old(2).0, &old(2).1, 5);
    assert_eq!(again, [], "node 1 has not answered since");
    // Node 1 has it now, and has lost what its replicas had. Node 2 does not have it.
    let mut lost = new(1);
    lost.1.unsettled = Some(3);
    assert_eq!(order.hears(&lost.0, &lost.1, 5), []);
    assert_eq!(order.waits(), Some(Waits::Unsettled(1, Some(3))));
    // Once both have it, nobody has to be settled.
    let place = order.hears(&new(2).0, &new(2).1, 5);
    assert_eq!(place.first(), Some(&Action::MarkLost(23)));
    assert_eq!(place.len(), 3, "the mark, `member`, and the server");
    // What each no comes to.
    for (why, waits, asks) in [
        (No::NoMember, Waits::NoMember(1), false),
        (No::Unsettled(Some(2)), Waits::Unsettled(1, Some(2)), false),
        (No::AnotherList, Waits::Behind(1), false),
        (No::AnotherStore, Waits::Answer(1), true),
    ] {
        let mut order = in_s3();
        order.second(5);
        let question = 5;
        order.refused(&head(1, LIST), &Refused { question, why });
        assert_eq!(order.waits(), Some(waits), "{why:?}");
        assert_eq!(!order.takes, asks, "{why:?}: whether it is back in S1");
    }
}

/// S3: a `Take` goes out only behind ten seconds in which nobody has heard the old store. They go on from S1, begin
/// anew with a start and with each word that it was heard, and nobody waits for them once both have the new one.
#[test]
fn no_take_goes_out_while_somebody_hears_the_old_store() {
    let mut taken = LIST;
    taken[2] = Z;
    // By which lists 1 and 2 answer, in which second node 2 hears the old store, in which one the order does
    // something, to whom it says `Take` then, and for what it has waited.
    let (quiet, runs) = (Waits::Quiet, Waits::OldRuns(2));
    for (name, at, lists, heard, does, takes, waited) in [
        ("behind S2", "S3", [LIST; 2], 0, 1, vec![1, 2], vec![]),
        (
            "a start",
            "a start",
            [LIST; 2],
            0,
            11,
            vec![1, 2],
            vec![quiet],
        ),
        (
            "one has it",
            "S3",
            [taken, LIST],
            1,
            11,
            vec![2],
            vec![runs],
        ),
        (
            "a start, and one has it",
            "a start",
            [taken, LIST],
            6,
            16,
            vec![2],
            vec![quiet, runs],
        ),
        ("both have it", "a start", [taken; 2], 0, 1, vec![], vec![]),
    ] {
        let says = |second, node: u64| {
            let list = lists[index(node)];
            let mut here = here(list);
            if (second, node) == (heard, 2) {
                here.list[2].heard = Some(0);
            }
            Some((head(node, list), here))
        };
        let right = first(begins(at, Variant::Correct), &says);
        assert_eq!(
            right,
            (does, takes.clone(), waited),
            "{name}: the right order"
        );
        let broken = first(begins(at, Variant::TakesBesideTheOld), &says);
        assert_eq!(
            broken,
            (1, takes, vec![]),
            "{name}: the broken one waits for nobody"
        );
    }
}

/// Both are asked each second, so whoever gave an answer that is older than three seconds is silent since. Node 1 is
/// settled late, and node 2 does not answer any more by then.
#[test]
fn an_answer_counts_for_three_seconds() {
    // Where the order stands, the last answer of node 2, since when node 1 is settled, and when the order goes on.
    for (at, last, settled, does) in [
        ("S3", 3, 6, 6),
        ("S3", 3, 7, 0),
        ("a start", 12, 15, 15),
        ("a start", 12, 16, 0),
        ("S1", 12, 15, 15),
        ("S1", 12, 16, 0),
    ] {
        let says = |second, node| {
            let mut here = here(LIST);
            here.unsettled = Some(u32::from(node == 1 && second < settled));
            (node == 1 || second <= last).then(|| (head(node, LIST), here))
        };
        let (second, _, waited) = first(begins(at, Variant::Correct), &says);
        let silent = settled - last;
        assert_eq!(second, does, "{at}: node 2 is silent for {silent} seconds");
        let waits = if does == 0 {
            Waits::Answer(2)
        } else {
            Waits::Unsettled(1, Some(1))
        };
        assert_eq!(
            waited.last(),
            Some(&waits),
            "{at}: for whom it waits at last"
        );
    }
}

/// Whoever was away or has just started says that it has never heard the old store, and has not listened yet.
#[test]
fn the_ten_seconds_begin_anew_with_whoever_was_away_or_has_just_started() {
    // Where the order stands, the first answer of node 2, the first one of its next start, and when the order goes on.
    for (at, from, anew, does) in [
        ("S1", 9, None, 19),
        ("S3", 9, None, 19),
        ("a start", 9, None, 19),
        ("S1", 1, Some(5), 15),
        ("S3", 1, Some(1), 11),
        ("a start", 1, Some(5), 15),
    ] {
        let says = |second, node| {
            let mut head = head(node, LIST);
            if node == 2 && anew.is_some_and(|anew| second >= anew) {
                head.run = Run {
                    count: 2,
                    random: 9,
                };
            }
            (node == 1 || second >= from).then(|| (head, here(LIST)))
        };
        let (second, ..) = first(begins(at, Variant::Correct), &says);
        assert_eq!(
            second, does,
            "{at}: node 2 answers from {from} on, by a new start from {anew:?} on"
        );
    }
}

/// S4: each no, and who is told yes.
#[test]
fn a_member_says_why_it_does_not_take_a_store() {
    let node = NodeFile {
        node: 1,
        cluster: 7,
        store: 11,
        count: 1,
        run: Run::default(),
        standing: Standing::Member,
        rebuilt: false,
        founding: 1,
        peers: BTreeMap::new(),
        gave_up: Vec::new(),
    };
    let file = |list: [(u16, u64); 3]| {
        let peer = |(count, store): (u16, u64)| Peer {
            count: count.into(),
            store,
            run: Run::default(),
            at: "-".to_owned(),
        };
        let mut node = node.clone();
        node.peers = (1..=3).zip(list.map(peer)).collect();
        node
    };
    let with = |place| [LIST[0], LIST[1], place];
    let says = |file: &NodeFile, unsettled, gone, head: Head, rules| {
        let take = Take { question: 5, gone };
        asked(file, unsettled, "here", &head, &take, rules)
    };
    let take = Head {
        store: 23,
        ..head(3, with(Z))
    };
    let right = |file: &NodeFile, unsettled, gone, head| {
        says(file, unsettled, gone, head, Variant::Correct)
    };
    let mine = file(LIST);
    let mut next = file(with(Z));
    next.peers.get_mut(&3).expect("node 3").at = "here".to_owned();
    assert_eq!(
        right(&mine, Some(0), false, take),
        Answer::Writes(next.clone())
    );
    let mut joins = mine.clone();
    joins.standing = Standing::Joining(Order::Init);
    let no = Answer::Refuses(No::NoMember);
    assert_eq!(right(&joins, Some(0), false, take), no, "it founds");
    let other = Head { cluster: 8, ..take };
    assert_eq!(right(&mine, Some(0), false, other), no, "another cluster");
    let own = Head { node: 1, ..take };
    assert_eq!(right(&mine, Some(0), false, own), no, "its own number");
    let no = Answer::Refuses(No::AnotherStore);
    for place in [(2, 33), (3, 33)] {
        let mine = file(with(place));
        assert_eq!(right(&mine, Some(0), false, take), no, "{place:?} is there");
    }
    let mut newer = with(Z);
    newer[1].0 = 2;
    let late = Head {
        counts: newer.map(|(count, _)| count),
        ..take
    };
    let no = Answer::Refuses(No::AnotherList);
    assert_eq!(right(&mine, Some(0), false, late), no, "another node 2");
    for unsettled in [None, Some(4)] {
        let no = Answer::Refuses(No::Unsettled(unsettled));
        assert_eq!(right(&mine, unsettled, false, take), no);
        let yes = right(&mine, unsettled, true, take);
        assert_eq!(yes, Answer::Writes(next.clone()), "the person's word");
        // It has the store already.
        assert_eq!(right(&next, unsettled, false, take), Answer::Has);
        let broken = says(&next, unsettled, false, take, Variant::UnsettledSaysNo);
        assert_eq!(broken, no, "the broken node says no to the store it has");
    }
}

/// A start goes on with its order, or ends with the reason.
#[test]
fn a_start_goes_on_only_with_its_own_disk() {
    let order = in_s3();
    let node = order.node().expect("written").clone();
    let none = EngineSays {
        newest: None,
        first: None,
        others: false,
    };
    let foreign = EngineSays {
        first: Some(EngineDir {
            marker: None,
            bare: false,
        }),
        ..none.clone()
    };
    let goes = |is, node: &NodeFile, engine| {
        let goes = Replacing::goes_on(is, node.clone(), engine, 2, Variant::Correct);
        goes.map(|(mut goes, actions)| {
            goes.done();
            (goes.takes, actions.len())
        })
    };
    assert_eq!(goes(three(3), &node, &none), Ok((true, 1)), "at S3");
    assert_eq!(goes(three(2), &node, &none), Err(End::AnotherNode(3)));
    let mut other = three(3);
    other.founding = 2;
    assert_eq!(goes(other, &node, &none), Err(End::AnotherFounding));
    assert_eq!(goes(three(3), &node, &foreign), Err(End::AnotherEngine));
}

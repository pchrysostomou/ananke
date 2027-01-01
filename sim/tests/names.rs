//! Nodes that know each other by names, and packets that say which store they are for
//! (`ananke_sim::names`; ananke#43). Each course runs with the right node and with a broken one, on the
//! same seeds.
// D-308

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::time::Duration;

use ananke_env::TraceEvent;
use ananke_raft::apply::Outcome;
use ananke_raft::client::Reply;
use ananke_raft::store::{KeyPrefix, PURPOSE_CONFIG, PURPOSE_META};
use ananke_shard::identity::Variant;
use ananke_shard::invariants::all_for_moves;
use ananke_shard::range::RangeId;
use ananke_sim::ranges::FIRST_RANGE;
use ananke_sim::{names, raft, seeds, sweep};
use bytes::Bytes;

/// The most runs of each broken node, at any tier. The right node has a run on every seed.
const BROKEN: u64 = 200;

/// How many of the first `seeds` seeds fail `check`, and what the first of them says.
fn failing(
    seeds: u64,
    check: impl Fn(u64) -> Result<(), String> + Sync + Send,
) -> (usize, usize, String) {
    let runs = sweep(seeds, check);
    let all = runs.len();
    let failed: Vec<String> = runs.into_iter().filter_map(Result::err).collect();
    let first = failed.first().cloned().unwrap_or_default();
    (failed.len(), all, first)
}

/// Two nodes exchange their addresses while a yes to a vote is under way. The node that it reaches is not
/// the one that asked, and it has asked for the same term.
#[test]
fn a_yes_under_way_elects_nobody_else_when_two_nodes_exchange_addresses() {
    let course = |seed, rules| {
        let ran = names::exchanged(seed, rules);
        assert!(ran.late > 0, "seed {seed}: a yes comes a second time");
        ran
    };
    let (failed, all, first) = failing(seeds(), |seed| {
        let ran = course(seed, Variant::Correct);
        if let Some(why) = ran.two_leaders() {
            return Err(format!("seed {seed}: {why}"));
        }
        if !ran.alone.is_empty() {
            let led = &ran.alone;
            return Err(format!(
                "seed {seed}: node 2 leads with nobody else up: {led:?}"
            ));
        }
        if ran.commit != BTreeSet::from([1, 2, 3]) {
            let commit = &ran.commit;
            return Err(format!(
                "seed {seed}: not all three are found again: {commit:?}"
            ));
        }
        Ok(())
    });
    assert_eq!(
        failed, 0,
        "the right node, {failed} of {all} seeds: {first}"
    );
    let (caught, all, first) = failing(seeds().min(BROKEN), |seed| {
        let ran = course(seed, Variant::NoReceiver);
        if let Some(why) = ran.two_leaders() {
            return Err(why);
        }
        // Node 2 asks for the first term, so the yes has to be one for that. Seed 17 is the one of these
        // whose first leader led in a later term.
        let before = &ran.before;
        let later = before.values().all(|term| *term > 1);
        assert!(
            later,
            "seed {seed}: one leader in each term, after {before:?}"
        );
        println!("seed {seed}: one leader in each term, after {before:?}");
        Ok(())
    });
    println!("nobody asks for whom a packet is: two leaders on {caught} of {all} seeds: {first}");
    let most = caught * 10 >= all * 9;
    assert!(
        most,
        "the broken node has two leaders in one term on {caught} of {all} seeds"
    );
}

/// Range 0 begins with the same bytes at each founding and at each re-seed, whatever addresses a file has.
#[test]
fn the_first_state_has_no_address_of_a_file() {
    // A re-seed by the right node is no founding. It draws the `incarnation` of each replica, which is a
    // number (D-042). And it leaves out what the replica's stream brings: each range's configuration, and
    // the descriptor of a users' range. Nothing else may differ, and what is there has to be the same.
    let own = |key: &Bytes, is_there: bool| {
        let range = u64::from_be_bytes(key[8..16].try_into().expect("a tenant and a table"));
        let prefix = KeyPrefix::group(range);
        let config = prefix.key(PURPOSE_CONFIG, b"config");
        let descriptor = !RangeId(range).is_system() && *key == prefix.descriptor_key();
        *key == prefix.key(PURPOSE_META, b"incarnation")
            || !is_there && (*key == config || descriptor)
    };
    // The keys whose values a founding by the other file has otherwise, and a re-seed by it.
    let differing = |seed, rules| {
        let ran = names::first_states(seed, rules);
        let [one, other] = &ran.founded;
        assert!(!one.is_empty(), "seed {seed}: a founding leaves a state");
        assert_eq!(one.len(), other.len(), "seed {seed}: the keys of both");
        let [founding, mut again] = [other, &ran.again].map(|than| {
            let differs = one
                .iter()
                .filter(|(key, value)| than.get(*key) != Some(*value));
            differs.map(|(key, _)| key.clone()).collect::<Vec<_>>()
        });
        again.retain(|key| !own(key, ran.again.contains_key(key)));
        [founding, again]
    };
    let (failed, all, first) = failing(seeds(), |seed| {
        let [founding, again] = differing(seed, Variant::Correct);
        if founding.is_empty() && again.is_empty() {
            return Ok(());
        }
        Err(format!(
            "seed {seed}: a founding differs in {founding:?}, a re-seed in {again:?}"
        ))
    });
    assert_eq!(
        failed, 0,
        "the right node, {failed} of {all} seeds: {first}"
    );
    let (caught, all, first) = failing(seeds().min(BROKEN), |seed| {
        let [founding, again] = differing(seed, Variant::AddressInTheFirstState);
        if founding.is_empty() || again.is_empty() {
            return Ok(());
        }
        Err(format!("in {founding:?}, and at a re-seed in {again:?}"))
    });
    println!("a file's addresses in the first state: on {caught} of {all} seeds {first}");
    assert_eq!(caught, all, "the broken node shows its addresses");
}

/// An answer counts by the name of who gives it, where the question was asked of a name.
#[test]
fn a_collection_and_a_lookup_end_where_nodes_have_names() {
    let (failed, all, first) = failing(seeds(), |seed| {
        let ran = names::to_the_end(seed, Variant::Correct);
        if ran.collected.is_none() || ran.looked_up.is_none() {
            let (one, other) = (ran.collected, ran.looked_up);
            return Err(format!(
                "seed {seed}: collected {one:?}, looked up {other:?}"
            ));
        }
        // Whoever reads the messages of a run by `messages_of` has to find them behind the heads.
        let read = ran.records.iter().any(|record| match &record.event {
            TraceEvent::MessageSent { payload, .. } => !raft::messages_of(payload).is_empty(),
            _ => false,
        });
        if !read {
            return Err(format!("seed {seed}: no packet has a message"));
        }
        all_for_moves(&ran.records).map_err(|why| format!("seed {seed}: {why}"))
    });
    assert_eq!(
        failed, 0,
        "the right node, {failed} of {all} seeds: {first}"
    );
    let (caught, all, first) = failing(seeds().min(BROKEN), |seed| {
        let ran = names::to_the_end(seed, Variant::RealAddressAsFrom);
        let ended = (ran.collected, ran.looked_up);
        assert_eq!(ended, (None, None), "seed {seed}: the broken node ends one");
        Err("neither ends".to_owned())
    });
    println!("a sender by its address: on {caught} of {all} seeds {first}");
    assert_eq!(caught, all, "the broken node ends neither");
}

/// The three get other addresses, with crashes, cut links and a client, and no file has all of them. After a loss
/// of all power each finds the others by what `NODE` kept. A node that leaves one of the rules out is caught.
// D-311
#[test]
fn three_nodes_that_moved_find_each_other_after_a_loss_of_all_power() {
    // What a run shows of the four rules: the place is kept, also against a late packet, a question says where
    // its sender is, and who is not there any more is named, once.
    let course = |seed, rules| {
        let ran = names::moved(seed, rules);
        let rules = [
            ran.heard.len() == 6,
            ran.soon == BTreeSet::from([2, 3]),
            ran.wrong == [(3, 2)],
        ];
        (rules, ran)
    };
    let last = Outcome::Value(Some(Bytes::from_static(b"while")));
    let last = Some(Reply::Outcome(last));
    let (failed, all, first) = failing(seeds(), |seed| {
        let (rules, ran) = course(seed, Variant::Correct);
        if rules == [true; 3] && ran.read == last && ran.older == 0 {
            return Ok(());
        }
        Err(format!("seed {seed}: {ran:?}"))
    });
    assert_eq!(
        failed, 0,
        "the right node, {failed} of {all} seeds: {first}"
    );
    let caught = [
        (Variant::PlaceNotKept, 0),
        (Variant::LatePacketMovesAt, 0),
        (Variant::AskMovesNothing, 1),
        (Variant::WrongOneStays, 2),
    ]
    .map(|(broken, rule)| {
        let (caught, all, first) = failing(seeds().min(BROKEN), |seed| {
            let (rules, ran) = course(seed, broken);
            if rules[rule] {
                return Ok(());
            }
            Err(format!("seed {seed}: {ran:?}"))
        });
        println!("{broken:?}: on {caught} of {all} seeds: {first}");
        (broken, caught, all)
    });
    for (broken, caught, all) in caught {
        assert_eq!(caught, all, "{broken:?} is caught on each seed");
    }
}

/// A node that cannot write its `NODE` while it runs ends with the reason, and says nothing any more, also not to
/// whoever asks it who it is.
// D-311
#[test]
fn a_node_that_cannot_write_its_node_file_ends_and_says_no_more() {
    let (failed, all, first) = failing(seeds(), |seed| {
        let (why, sent) = names::stuck(seed);
        let once = why.len() == 1 && why[0].contains("writing NODE");
        if !once || sent != 0 {
            return Err(format!("seed {seed}: it sent {sent} packets after {why:?}"));
        }
        // D-314: nor can it mark the engine that it builds for a lost store. The words say what was not made.
        let why = names::unmarked(seed);
        let says = "the re-seed's fresh engine: marking it whole: ";
        if why.len() != 1 || !why[0].starts_with(says) {
            return Err(format!("seed {seed}: without a mark it ends with {why:?}"));
        }
        Ok(())
    });
    assert_eq!(
        failed, 0,
        "the right node, {failed} of {all} seeds: {first}"
    );
}

/// Once a leader has settled the loss of a store, all that it sends the new one names it, heartbeats too. The
/// node hears its leader in them as in any other append, and does not ask whether its replica was removed.
// D-312
#[test]
fn a_node_with_a_rebuilt_store_hears_its_leader_in_packets_that_name_the_store() {
    let (failed, all, first) = failing(seeds(), |seed| {
        let ran = names::rebuilt(seed);
        let named = BTreeSet::from(["one that names the store"]);
        let heard = ran.words.get(&FIRST_RANGE);
        if heard != Some(&named) {
            return Err(format!("seed {seed}: the appends to it are {heard:?}"));
        }
        if let Some(question) = ran.asked.first() {
            return Err(format!(
                "seed {seed}: its leaders speak to it, and it asks whether a replica was removed: {question:?}"
            ));
        }
        all_for_moves(&ran.records).map_err(|why| format!("seed {seed}: {why}"))
    });
    assert_eq!(failed, 0, "{failed} of {all} seeds: {first}");
}

/// One of the three has a second store, and the first one runs on. Who has the list with the second one does
/// not work with who has the old list. The two that stay find each other without the third, also over a crash
/// at the write of the list, and what was written by the old list is there.
///
/// The first store ends by the answer of who has the new list, and so does each start of it that a supervisor
/// makes. That moves nothing at the others.
// D-314, D-318
#[test]
fn the_two_that_stay_go_on_by_the_new_list_and_never_hear_the_old_store() {
    /// The question of a start, its answer and one write. A write that waits for the beat takes a second.
    const JOINED: Duration = Duration::from_millis(500);
    /// A few of the longest election timeouts.
    const LED: Duration = Duration::from_secs(5);
    /// The old store asks once a second. The rest is the way of a question and its answer.
    // D-318
    const ENDED: Duration = Duration::from_millis(1500);
    /// A start asks at once. This is the time to the next start.
    // D-318
    const AGAIN: Duration = Duration::from_millis(500);
    /// Half of the fewest that came on 1,000 seeds.
    // D-318
    const LATE: usize = 50;
    let (starts, longest) = (Mutex::new(BTreeMap::new()), Mutex::new([Duration::ZERO; 4]));
    let least = Mutex::new(usize::MAX);
    let (failed, all, first) = failing(seeds(), |seed| {
        let ran = names::replaced(seed, Variant::Correct);
        let fails = |what: String| Err(format!("seed {seed}: {what}"));
        if let Some(against) = ran.against.first() {
            return fails(against.clone());
        }
        if let Some(took) = ran.took.first() {
            return fails(format!("node 1 goes by the old list's word: {took:?}"));
        }
        // D-318
        if let Some(moved) = ran.moved.first() {
            return fails(format!(
                "a start of the old store moves another node: {moved:?}"
            ));
        }
        let (Some(joined), Some(led)) = (ran.joined, ran.led) else {
            return fails(format!("no new list or no leader: {ran:?}"));
        };
        if joined > JOINED || led > LED {
            return fails(format!("the list after {joined:?}, a leader after {led:?}"));
        }
        let value = |value| {
            let value = Some(Bytes::from_static(value));
            Some(Reply::Outcome(Outcome::Value(value)))
        };
        let answers = [&ran.read, &ran.wrote, &ran.last];
        let done = Some(Reply::Outcome(Outcome::Done));
        if answers != [&value(b"while"), &done, &value(b"after")] {
            return fails(format!("a client hears {answers:?}"));
        }
        // Node 1 has heard it before, when it had the list from it.
        if ran.heard != BTreeSet::from([(2, 3), (3, 1), (3, 2)]) || ran.late == 0 {
            let (heard, late) = (&ran.heard, ran.late);
            return fails(format!("the second store: {heard:?}, and {late} came late"));
        }
        // D-318
        let Some(ended) = ran.ended.filter(|ended| *ended <= ENDED) else {
            return fails(format!(
                "the old store runs on: it ended after {:?}",
                ran.ended
            ));
        };
        if ran.keeps != [[1, 1, 1]; 3] {
            return fails(format!(
                "three starts of the old store write {:?}",
                ran.keeps
            ));
        }
        let again = ran.starts.iter().flatten().max().copied();
        let all = ran.starts.len() == 3 && ran.starts.iter().all(Option::is_some);
        let Some(again) = again.filter(|again| all && *again <= AGAIN) else {
            return fails(format!(
                "a start of the old store runs on: {:?}",
                ran.starts
            ));
        };
        if ran.beside == 0 {
            return fails("no old store is left that anybody could hear".to_owned());
        }
        if ran.late_of_old < LATE {
            let late = ran.late_of_old;
            return fails(format!(
                "{late} packets from before the old store's end come later"
            ));
        }
        let mut least = least.lock().unwrap();
        *least = ran.late_of_old.min(*least);
        *starts.lock().unwrap().entry(ran.found).or_insert(0_u64) += 1;
        let mut longest = longest.lock().unwrap();
        let took = [joined, led, ended, again];
        for (longest, took) in longest.iter_mut().zip(took) {
            *longest = took.max(*longest);
        }
        Ok(())
    });
    let (starts, longest) = (starts.into_inner().unwrap(), longest.into_inner().unwrap());
    println!("node 2 started again with {starts:?}");
    let least = least.into_inner().unwrap();
    println!("at least {least} packets of the old store came after its end");
    println!(
        "list, leader, the old store's end and that of a later start took {longest:?} at most"
    );
    assert_eq!(failed, 0, "{failed} of {all} seeds: {first}");
    let both = [vec![1, 1, 1], vec![1, 1, 2]];
    let both = both.iter().all(|counts| starts.contains_key(counts));
    assert!(both || all < 100, "crashes on both sides: {starts:?}");

    let broken = [
        (Variant::CountsNotCompared, "hears another store"),
        (Variant::ListUsedBeforeWritten, "says"),
        (Variant::LowerCountWins, "writes"),
        // D-318
        (Variant::OldStoreStays, "runs on"),
    ];
    for (rules, words) in broken {
        let (caught, all, first) = failing(seeds().min(BROKEN), |seed| {
            let ran = names::replaced(seed, rules);
            if rules == Variant::CountsNotCompared && ran.took.is_empty() {
                return Ok(());
            }
            if rules == Variant::OldStoreStays {
                let stays = ran.ended.is_none() && ran.starts == [None; 3];
                let caught = Err(format!("seed {seed}: the old store {words}"));
                return if stays { caught } else { Ok(()) };
            }
            match ran.against.iter().find(|against| against.contains(words)) {
                Some(against) => Err(format!("seed {seed}: {against}")),
                None => Ok(()),
            }
        });
        println!("{rules:?}: caught in {caught} of {all}: {first}");
        assert_eq!(caught, all, "{rules:?} is caught in {caught} of {all}");
    }
}

/// The second store of a node comes at an address that no other file has, while the others go by the old list.
/// Both hear it there, also the one that crashes about when it writes that address.
// D-314
#[test]
fn both_others_hear_a_second_store_at_an_address_that_only_its_own_file_has() {
    let longest = Mutex::new(Duration::ZERO);
    let course = |rules, seeds| {
        failing(seeds, |seed| {
            let took = names::newcomer(seed, rules)
                .map_err(|node| format!("seed {seed}: node {node} never hears the second store"))?;
            if rules == Variant::Correct {
                let mut longest = longest.lock().unwrap();
                *longest = took.max(*longest);
            }
            Ok(())
        })
    };
    let (failed, all, first) = course(Variant::Correct, seeds());
    println!(
        "the second store is heard after {:?} at most",
        longest.lock().unwrap()
    );
    assert_eq!(failed, 0, "{failed} of {all} seeds: {first}");
    // The second store is a rebuilt one, and both hear it also by its questions for the count (D-320). Without these it is
    // heard all the same, by the questions who is there alone. The two broken nodes below send none of them either.
    let (failed, all, first) = course(Variant::CountAsksNobody, seeds());
    println!("CountAsksNobody: not heard on {failed} of {all}");
    assert_eq!(
        failed, 0,
        "CountAsksNobody: {failed} of {all} seeds: {first}"
    );
    // A crash falls between an early answer and the write on six of the first 100 seeds, and on none of the first
    // 20. The unit test asks for that rule at any number of seeds.
    for (rules, from) in [
        (Variant::AnyAnswerEnds, 1),
        (Variant::AnswersBeforeKept, 100),
    ] {
        let (caught, all, first) = course(rules, seeds().min(BROKEN));
        println!("{rules:?}: caught in {caught} of {all}: {first}");
        assert!(
            caught > 0 || all < from,
            "{rules:?} is caught in {caught} of {all}"
        );
    }
}

/// All power goes, and two nodes beyond the three come back alone, one of them at another address. They hold a majority of
/// a range, and range 0 has none. Each finds the other by the line in its own `NODE`, and the three hear the one that moved.
// D-327
#[test]
fn two_nodes_beyond_the_three_lead_their_range_while_range_0_has_nobody() {
    let before = Reply::Outcome(Outcome::Value(Some(Bytes::from_static(b"before"))));
    let (failed, all, first) = failing(seeds(), |seed| {
        let ran = names::beyond::alone(seed, Variant::Correct);
        match ran.led {
            None => Err(format!(
                "seed {seed}: the range on 3, 4 and 5 finds no leader"
            )),
            Some(_) if ran.read.as_ref() == Some(&before) && ran.heard == [1, 2, 3] => Ok(()),
            Some(_) => Err(format!("seed {seed}: {ran:?}")),
        }
    });
    assert_eq!(
        failed, 0,
        "the right node, {failed} of {all} seeds: {first}"
    );
    let (caught, all, first) = failing(seeds().min(BROKEN), |seed| {
        match names::beyond::alone(seed, Variant::BeyondNotKept).led {
            None => Err("the range on 3, 4 and 5 finds no leader".to_owned()),
            Some(_) => Ok(()),
        }
    });
    println!("lines in memory alone: on {caught} of {all} seeds {first}");
    assert_eq!(caught, all, "the broken nodes do not find each other");
}

/// Two stores have the number of a node beyond the three. Under one count the others hear the first one alone, and under a
/// higher one they go over to the second once, and the first one ends. The broken node hears both, in turn.
// D-327
#[test]
fn of_two_stores_of_a_node_beyond_the_three_one_is_heard() {
    let (old, done) = (names::beyond::first_store(4), Reply::Outcome(Outcome::Done));
    // Whether a node hears the first store again after the second one.
    let in_turn = |ran: &names::beyond::TwoStores| {
        let back = |(node, stores): (&u64, &Vec<u64>)| stores[1..].contains(&old).then_some(*node);
        ran.heard.iter().find_map(back)
    };
    let (failed, all, first) = failing(seeds(), |seed| {
        let twin = names::beyond::two_stores(seed, Variant::Correct, 1);
        let ran = names::beyond::two_stores(seed, Variant::Correct, 2);
        if let Some(node) = in_turn(&twin).or_else(|| in_turn(&ran)) {
            let words = "hears two stores of node 4 in turn";
            return Err(format!("seed {seed}: node {node} {words}"));
        }
        if !twin.heard.is_empty() || twin.ended.is_some() || twin.wrote != done {
            return Err(format!("seed {seed}: under one count: {twin:?}"));
        }
        let over = ran
            .heard
            .values()
            .all(|stores| stores.len() == 1 && *stores != [old]);
        let right = ran.heard.keys().eq(&[1, 2, 3, 5]) && over && ran.ended.is_some();
        if right && ran.wrote == done {
            return Ok(());
        }
        Err(format!("seed {seed}: under a higher count: {ran:?}"))
    });
    assert_eq!(
        failed, 0,
        "the right node, {failed} of {all} seeds: {first}"
    );
    let (caught, all, first) = failing(seeds().min(BROKEN), |seed| {
        let ran = names::beyond::two_stores(seed, Variant::BeyondByLastAnswer, 1);
        in_turn(&ran).map_or(Ok(()), |node| {
            Err(format!("node {node} hears two stores of node 4 in turn"))
        })
    });
    println!("a store by its last answer: on {caught} of {all} seeds {first}");
    assert_eq!(caught, all, "the broken nodes hear both");
}

/// A lost disk of one of the three is replaced as before where the others have a fourth node on file, and the new store
/// has that node's line from the first `NODE` on that says `member`.
// D-327
#[test]
fn one_of_the_three_is_replaced_beside_a_fourth_node() {
    let (failed, all, first) = failing(
        seeds(),
        |seed| match names::beyond::replaced_beside_a_fourth(seed, Variant::Correct) {
            Some((_, known)) if known == [1, 2, 3, 4] => Ok(()),
            Some((after, known)) => Err(format!("seed {seed}: after {after} s it knows {known:?}")),
            None => Err(format!("seed {seed}: node 3 has no place after a minute")),
        },
    );
    assert_eq!(
        failed, 0,
        "the right node, {failed} of {all} seeds: {first}"
    );
    let (caught, all, first) =
        failing(
            seeds().min(BROKEN),
            |seed| match names::beyond::replaced_beside_a_fourth(seed, Variant::AllLinesCompared) {
                None => Err("node 3 has no place after a minute".to_owned()),
                Some(_) => Ok(()),
            },
        );
    println!("every line beside three counts: on {caught} of {all} seeds {first}");
    assert_eq!(caught, all, "the broken nodes refuse for good");
}

/// Node 2 alone has taken a second store of node 3, and has been replaced since. Node 4 hears of that store from it. So
/// nobody else gets it: the old node 3 runs on, and nodes 3 and 4 hear each other. Of the broken nodes the first one
/// carries the store to the others, and the second one keeps it for itself.
// D-327
#[test]
fn a_store_that_the_three_refuse_comes_to_nobody_by_a_node_beyond() {
    let old = names::beyond::first_store;
    let (failed, all, first) = failing(seeds(), |seed| {
        let ran = names::beyond::refused(seed, Variant::Correct);
        if let Some(why) = ran.ended {
            return Err(format!("seed {seed}: the old node 3 ends: {why}"));
        }
        if ran.hears.is_empty() {
            return Err(format!("seed {seed}: node 4 hears nobody"));
        }
        let three = [1, 2, 3].map(|id| ran.hears.get(&id).map(|store| *store == old(id)));
        let done = ran.wrote == Some(Reply::Outcome(Outcome::Done));
        if three == [Some(true), Some(false), Some(true)] && done {
            return Ok(());
        }
        Err(format!("seed {seed}: {ran:?}"))
    });
    assert_eq!(
        failed, 0,
        "the right node, {failed} of {all} seeds: {first}"
    );
    // Both broken nodes show that node 4 is given that store: up to its answer a seed runs as with the right one.
    let (caught, all, first) = failing(seeds().min(BROKEN), |seed| {
        match names::beyond::refused(seed, Variant::BeyondSpeaksForTheThree).ended {
            Some(why) => Err(format!("the old node 3 ends: {why}")),
            None => Ok(()),
        }
    });
    println!("a node beyond speaks for the three: on {caught} of {all} seeds {first}");
    assert_eq!(caught, all, "the old node 3 ends by the word of node 4");
    let (caught, all, first) = failing(seeds().min(BROKEN), |seed| {
        match names::beyond::refused(seed, Variant::BeyondGoesByOne).hears {
            hears if hears.is_empty() => Err("node 4 hears nobody".to_owned()),
            _ => Ok(()),
        }
    });
    println!("a node beyond goes by one of the three: on {caught} of {all} seeds {first}");
    assert_eq!(caught, all, "node 4 has a store that nobody else has");
}

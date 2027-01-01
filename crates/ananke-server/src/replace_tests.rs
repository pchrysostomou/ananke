//! The words of `replace`, each with its exit code (D-324).

use std::pin::pin;

use ananke_env::{Either, Network, RealEnv, Socket, race};
use ananke_shard::identity::Named;
use ananke_shard::identity::head::Kind;

use super::*;
use crate::node::{names_init_last, tells_nobody_to_delete};

/// The command for node 3, as it is before the node has said anything.
fn command() -> Replace {
    let at = |port| SocketAddr::from(([127, 0, 0, 1], port));
    let asks = Asks {
        path: "/etc/node-3.toml".to_owned(),
        data: "/disk/ananke".to_owned(),
        id: 3,
        nodes: vec![(1, at(71)), (2, at(72)), (3, at(73))],
    };
    Replace::new(asks, false, 5)
}

/// Each reason to wait, with what a person has to read there.
const WAITS: [(Waits, [&str; 2]); 13] = [
    (
        Waits::Beyond,
        ["node 3 is none of the three", "one of those alone"],
    ),
    (
        Waits::AnotherCluster(2),
        [
            "the file of node 2 has another part [cluster] than /etc/node-3.toml",
            "The three numbers and the ranges have to be the same in the files of all three, and an address may differ",
        ],
    ),
    (
        Waits::NoCluster,
        [
            "nodes 1 and 2 belong to no cluster",
            "disks may not be mounted: stop both nodes and look there",
        ],
    ),
    (
        Waits::TwoClusters,
        ["nodes 1 and 2 are members of two clusters", "not its own"],
    ),
    (
        Waits::Answer(2),
        ["answer of node 2 at 127.0.0.1:72", "see that it runs"],
    ),
    (
        Waits::NoMember(1),
        ["node 1 is no member now", "no new disk helps: put back"],
    ),
    (
        Waits::OldStore(1),
        ["an old disk of node 1 answers", "Stop that one"],
    ),
    (
        Waits::Unsettled(2, Some(4)),
        [
            "node 2 is not settled in 4 ranges yet",
            "goes on by itself once node 2 is settled",
        ],
    ),
    (
        Waits::Unsettled(2, None),
        [
            "node 2 does not know yet whether it is settled, or runs a version that cannot say it. Wait",
            "goes on by itself once node 2 says that it is settled",
        ],
    ),
    (
        Waits::OldRuns(1),
        [
            "node 1 has heard the old node 3 less than ten seconds ago",
            "stop it",
        ],
    ),
    (
        Waits::Quiet,
        [
            "nodes 1 and 2 have answered",
            "listens for ten seconds whether the old node 3",
        ],
    ),
    (
        Waits::AnotherStore(2),
        [
            "node 2 has another new disk of node 3",
            "Stop one of the two",
        ],
    ),
    (
        Waits::Behind(1),
        ["node 1 goes by an older list", "goes on by itself"],
    ),
];

/// Each reason to wait has its own words, with the node that it is about. Where waiting is of no use the command ends
/// with 1, but only as long as nothing is written: from then on the node asks on, and so does the command.
#[test]
fn each_reason_to_wait_has_its_words_and_the_word_of_a_lost_disk_its_price() {
    for (waits, says) in WAITS {
        for begun in [false, true] {
            let (ends, said) = command().hears(&Told::Replaces(begun, Some(waits)), false);
            let code = (waits.ends() && !begun).then_some(REFUSED);
            assert_eq!(ends, code, "{waits:?}, {begun}: {said}");
            for word in says {
                assert!(said.contains(word), "{waits:?}, {word}: {said}");
            }
            let worthless = said.contains("from here on the old disk of node 3 is worthless");
            assert_eq!(worthless, begun, "{waits:?}: {said}");
            tells_nobody_to_delete(&said);
            if waits == Waits::NoMember(1) {
                let back = if begun {
                    "put back the old disk of node 1. The one of node 3 stays out of every node"
                } else {
                    "put back one of the two old ones"
                };
                assert!(said.contains(back), "{begun}, {back}: {said}");
                let look = "its disk may not be mounted, so look there first";
                assert!(said.contains(look), "{look}: {said}");
            }
            names_init_last(&said);
            let founds = said.contains("ananke-server init");
            assert_eq!(founds, waits == Waits::NoCluster, "{waits:?}: {said}");
            // The one place that names the word, behind what it costs. Without a number it is too early for it.
            let unsettled = matches!(waits, Waits::Unsettled(_, Some(_)));
            let named = said.contains("--disk-is-gone");
            assert_eq!(named, unsettled, "{waits:?}: {said}");
            let word = said.find("replace 3 --config /etc/node-3.toml --disk-is-gone");
            assert_eq!(word.is_some(), unsettled, "{waits:?}: {said}");
            if let Some(word) = word {
                let costs = "node 2 is not settled stand still for good then, and only a backup brings them back";
                let costs = said.find(costs);
                assert!(
                    costs.is_some_and(|costs| costs < word),
                    "the price comes first: {said}"
                );
                let back = said.contains("put it back and wait");
                assert_eq!(back, !begun, "a worthless disk is not put back: {said}");
            }
        }
    }
}

/// What the command says from its first answer to its last, each line once.
#[test]
fn a_replacement_is_said_from_its_first_question_to_the_last_range() {
    let asks =
        "node 3 asks nodes 1 and 2, and listens for ten seconds whether the old node 3 still runs";
    let begins = "from here on the old disk of node 3 is worthless: keep it out of every node. Until node 3 has its \
                  place the cluster runs on nodes 1 and 2, as it has since that disk was lost";
    let placed = "node 3 has its place with a new store, and the others fill it";
    let count = |ranges: u32| format!("node 3 waits for its word in {ranges} ranges");
    let unknown = "node 3 does not know yet in how many ranges it waits for its word";
    let settled = "node 3 is settled: another disk may be replaced now";
    let mut command = command();
    let mut first = true;
    for (told, ends, says) in [
        (Told::Replaces(false, None), None, asks.to_owned()),
        (Told::Replaces(true, None), None, begins.to_owned()),
        (Told::Replaces(true, None), None, String::new()),
        (Told::Member(3, 9), None, placed.to_owned()),
        (Told::Unsettled(5, None), None, unknown.to_owned()),
        (Told::Unsettled(5, Some(41)), None, count(41)),
        (
            Told::Unsettled(5, Some(1)),
            None,
            "node 3 waits for its word in 1 range".to_owned(),
        ),
        (Told::Unsettled(5, Some(0)), Some(DONE), settled.to_owned()),
    ] {
        // Once it has its place it speaks only where it is asked.
        let member = matches!(told, Told::Unsettled(..));
        assert_eq!(command.goes_out(false), member, "{told:?}");
        assert!(command.goes_out(true), "{told:?}");
        assert_eq!(command.hears(&told, first), (ends, says), "{told:?}");
        first = false;
    }
    // The packet that says it once can be lost.
    let mut command = self::command();
    command.hears(&Told::Replaces(true, None), true);
    let (ends, said) = command.hears(&Told::Unsettled(5, Some(0)), false);
    assert_eq!((ends, said), (Some(DONE), format!("{placed}\n{settled}")));
}

/// A node that has lost nothing is settled, and does not know how the others are. So its 0 is the word for the next
/// disk only where this command has seen the node on its way there, and else the command says whose word that is.
#[test]
fn only_a_node_that_was_seen_on_its_way_says_that_another_disk_may_go() {
    let now = "another disk may be replaced now";
    let whose =
        "only once the node that was replaced last says at its own machine that it is settled";
    for (before, on_its_way) in [
        (None, false),
        (Some(Told::Unsettled(5, None)), false),
        (Some(Told::Member(3, 9)), false),
        (Some(Told::Unsettled(5, Some(1))), true),
        (Some(Told::Replaces(false, None)), true),
    ] {
        let mut command = command();
        if let Some(told) = &before {
            command.hears(told, true);
        }
        let (ends, said) = command.hears(&Told::Unsettled(5, Some(0)), before.is_none());
        assert_eq!(ends, Some(DONE), "{said}");
        let says = (said.contains(now), said.contains(whose));
        assert_eq!(says, (on_its_way, !on_its_way), "behind {before:?}: {said}");
        tells_nobody_to_delete(&said);
    }
}

/// A node that has its place already, one that answers in another one's place, and one that cannot do it.
#[test]
fn each_other_answer_has_its_code_and_its_words() {
    for (told, code, says) in [
        (
            Told::Unsettled(5, Some(0)),
            Some(DONE),
            ["this command has changed nothing", "node 3 is settled"],
        ),
        (
            Told::Unsettled(5, Some(4)),
            None,
            ["this command has changed nothing", "in 4 ranges"],
        ),
        (
            Told::Member(3, 9),
            None,
            ["node 3 is a member already", "does not say"],
        ),
        (
            Told::Member(2, 9),
            Some(REFUSED),
            ["node 2 answers at 127.0.0.1:73", "not node 3"],
        ),
        (
            Told::OtherNode(2),
            Some(REFUSED),
            ["node 2 answers at 127.0.0.1:73", "/etc/node-3.toml"],
        ),
        (
            Told::Founds(9),
            Some(REFUSED),
            ["the founding of cluster 9", "no other one's place"],
        ),
        (
            Told::Founds(9),
            Some(REFUSED),
            [
                "their disks may not be mounted: stop them and look there",
                "Else the founding goes on by itself",
            ],
        ),
        (
            Told::Unknown,
            Some(REFUSED),
            ["node 3 runs a version that cannot", "a version that can"],
        ),
        (Told::Waits(1, 2), None, ["", ""]),
    ] {
        let (ends, said) = command().hears(&told, true);
        assert_eq!(ends, code, "{told:?}: {said}");
        for word in says {
            assert!(said.contains(word), "{told:?}, {word}: {said}");
        }
        tells_nobody_to_delete(&said);
    }
}

/// The words where nothing new has come: the last that the node said, and whether it goes on after a new start.
#[test]
fn a_command_that_ends_by_its_patience_says_the_last_word_and_who_goes_on() {
    let minute = Duration::from_secs(60);
    let silent = command().asks.silent(minute, None);
    assert!(
        silent.contains("node 3 at 127.0.0.1:73 has not answered for 60"),
        "{silent}"
    );
    for (told, last, how) in [
        (
            Told::Replaces(false, Some(Waits::Answer(1))),
            "The last was: node 3 waits for an answer of node 1",
            "as long as it runs",
        ),
        (
            Told::Replaces(true, Some(Waits::Answer(1))),
            "The last was: node 3 waits for an answer of node 1",
            "also after a new start",
        ),
        (
            Told::Replaces(true, None),
            "60 seconds. Node 3 goes on",
            "also after a new start",
        ),
        (
            Told::Unsettled(5, Some(4)),
            "The last was: node 3 waits for its word in 4 ranges. Node 3",
            "also after a new start",
        ),
    ] {
        let mut command = command();
        command.hears(&told, false);
        let said = command.waited(&told, minute);
        for word in ["nothing new for 60 seconds", last, how, "typed again"] {
            assert!(said.contains(word), "{word}: {said}");
        }
        tells_nobody_to_delete(&said);
    }
}

/// With the word that the lost disk is gone the price is said where it is paid: as the new store is written, and where
/// nothing new comes behind that.
#[test]
fn the_price_of_a_disk_that_is_gone_is_said_where_it_is_paid() {
    let mut command = command();
    command.gone = true;
    let price = "only a backup brings them back";
    let (_, begins) = command.hears(&Told::Replaces(true, None), false);
    let runs = begins.contains("the cluster runs on");
    assert!(
        begins.contains(price) && !runs,
        "as it is written: {begins}"
    );
    let counts = Told::Unsettled(5, Some(2));
    command.hears(&counts, false);
    let said = command.waited(&counts, Duration::from_secs(60));
    let others = "In the others node 3 goes on by itself";
    assert!(
        said.contains(price) && said.contains(others),
        "at the end: {said}"
    );
    tells_nobody_to_delete(&begins);
    tells_nobody_to_delete(&said);
}

/// The member answers the question of the order that it got, and a command passes over the answer to another one: with
/// the same --bind that of a command of before can come late.
#[test]
fn an_answer_to_another_question_is_passed_over() {
    let (ends, said) = RealEnv::run(|env| async move {
        let any = SocketAddr::from(([127, 0, 0, 1], 0));
        let node = env.net().bind(any).await.expect("a socket");
        let at = node.local_addr();
        let node = Named::client(env.clone(), node);
        let sock = Named::client(env.clone(), env.net().bind(any).await.expect("a socket"));
        let mut command = command();
        command.asks.nodes[2].1 = at;
        let answers = async {
            let order = node.next().await.expect("the order");
            for told in [Told::Unsettled(5, Some(2)), Told::Unsettled(4, Some(0))] {
                let sent = node.say(order.at, Kind::Told, 0, &told.encode()).await;
                sent.expect("sent");
            }
            std::future::pending::<()>().await;
        };
        let gives = order::gives(&env, &sock, &mut command, Duration::from_secs(2));
        match race(&env, pin!(gives), pin!(answers)).await {
            Either::Left(ended) => ended.map_or_else(|ended| ended, |said| (DONE, said)),
            Either::Right(()) => unreachable!("it answers on"),
        }
    });
    assert_eq!(ends, 3, "a 0 for another question ends the command: {said}");
    assert!(said.contains("waits for its word in 2 ranges"), "{said}");
}

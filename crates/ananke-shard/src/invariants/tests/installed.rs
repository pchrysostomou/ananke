//! Check 24 on traces written by hand, and on every short history of takes and installs of one
//! range (D-216).
//!
//! Nodes 1 and 2 take range 6, and node 4 installs it, unless a case is about another one.

use std::collections::{BTreeMap, VecDeque};

use crate::invariants::installed::InstalledStates;

use super::*;

/// What a replica holds: how many user keys, and their digest.
type Keys = (u64, u64);

/// `node` took a snapshot of `range` at `at`.
fn takes(node: u64, range: u64, at: u64) -> TraceRecord {
    let mut record = snapshot_installed(node, range, at);
    if let TraceEvent::RaftSnapshot { taken, .. } = &mut record.event {
        *taken = true;
    }
    record
}

/// `node` read back its replica of `range` for the snapshot at `at`: applied at `applied`, with
/// `keys` user keys of digest `digest`.
fn reads(node: u64, range: u64, at: u64, applied: u64, (keys, digest): Keys) -> TraceRecord {
    record(
        node,
        TraceEvent::RaftSnapshotState {
            server: node,
            range,
            last_index: at,
            last_term: 1,
            applied,
            user_keys: keys,
            user_digest: digest,
            log_keys: 0,
        },
    )
}

/// `node` applied entry `index` of `range`.
fn applies(node: u64, range: u64, index: u64) -> TraceRecord {
    applied(node, range, index, b"b", ApplyEffect::Applied)
}

/// `node`'s take of range 6 at 5, read back as `held` with nothing in between.
fn a_take(node: u64, held: Keys) -> Vec<TraceRecord> {
    vec![takes(node, 6, 5), reads(node, 6, 5, 5, held)]
}

/// The switch of an install of `range` on `node`.
fn switches(node: u64, range: u64) -> TraceRecord {
    switched(node, vec![raft_span(range), keys(b"a", b"m")])
}

/// Node 4's install of range 6's snapshot at 5, applied at `applied` and read back as `held`.
fn an_install(applied: u64, held: Keys) -> Vec<TraceRecord> {
    vec![
        switches(4, 6),
        reads(4, 6, 5, applied, held),
        snapshot_installed(4, 6, 5),
    ]
}

/// The records of each group at one instant, and each group a millisecond after the one
/// before. A last record of another node comes later still, so the last instant is over.
fn in_turn(groups: &[Vec<TraceRecord>]) -> Vec<TraceRecord> {
    let last = vec![crashed(9)];
    (0..)
        .zip(groups.iter().chain([&last]))
        .flat_map(|(ms, group)| group.iter().map(move |record| at_ms(ms, record.clone())))
        .collect()
}

/// Check 24's verdict on `records` and what it had to compare, which are the checker's and
/// [`judged`]'s too.
fn told(records: &[TraceRecord]) -> (Result<(), String>, InstallCounts) {
    let mut fold = InstalledStates::default();
    for record in records {
        fold.push(record);
    }
    let checker = folded(records);
    assert_eq!(fold.verdict(), checker.verdict_of(Fold::InstalledState));
    assert_eq!(fold.counts(), judged(records).installs);
    assert_eq!(fold.counts().compared, installs_compared(records).len());
    (fold.verdict(), fold.counts())
}

/// What [`told`] says of `records`. With a record of another replica put in, at each place, the
/// verdict is the same, and the counts are those of the two by themselves. Whether that record
/// is a take is for its node's crashes and starts to say, so they stay beside it.
fn check_24(records: &[TraceRecord]) -> (Result<(), String>, InstallCounts) {
    let alone = told(records);
    for other in of_other_replicas() {
        for beside in with_another(records, &other) {
            let mut by_itself = beside.clone();
            by_itself.retain(|record| {
                let of_a_node = matches!(
                    record.event,
                    TraceEvent::NodeCrashed { .. } | TraceEvent::RangesRestated { .. }
                );
                of_a_node || (record.node == other.node && record.event == other.event)
            });
            let (verdict, mut counts) = told(&by_itself);
            assert_eq!(verdict, Ok(()), "{by_itself:?}");
            counts += alone.1;
            let both = (alone.0.clone(), counts);
            assert_eq!(told(&beside), both, "with {other:?} in {beside:?}");
        }
    }
    alone
}

/// What other replicas than the cases' trace: node 8's of range 6, with what happens to the
/// whole of node 8, and those of range 8 on nodes 1 to 4. No case is about either, and none
/// has a take of range 6 at index 3.
fn of_other_replicas() -> Vec<TraceRecord> {
    let mut records = vec![crashed(8), refused(8), restated(8, &[6])];
    for (node, range, at) in [(8, 6, 3), (1, 8, 5), (2, 8, 5), (3, 8, 5), (4, 8, 5)] {
        records.push(switches(node, range));
        records.push(takes(node, range, at));
        records.push(reads(node, range, at, at, (9, 99)));
        records.push(snapshot_installed(node, range, at));
        records.push(applies(node, range, 99));
        records.push(removed(node, range));
    }
    records
}

/// An install holds what its take held: as many user keys, with the same digest. So does
/// every take at one index.
#[test]
fn an_install_that_holds_other_than_its_take_is_caught() {
    let differs = |held: &str| {
        format!(
            "installed state: node 4 installed range 6's snapshot at index 5 of term 1 and holds \
             {held}, where node 1's take of it held 3 user keys, digest 0x1e"
        )
    };
    let fails = [
        (
            "it lacks a key",
            vec![a_take(1, (3, 30)), an_install(5, (2, 30))],
            differs("2 user keys, digest 0x1e"),
        ),
        (
            "a value is another one",
            vec![a_take(1, (3, 30)), an_install(5, (3, 31))],
            differs("3 user keys, digest 0x1f"),
        ),
        (
            "one take of two at the index held what it holds",
            vec![
                a_take(1, (3, 30)),
                a_take(2, (3, 31)),
                an_install(5, (3, 31)),
            ],
            "installed state: node 2 took range 6 at index 5 of term 1 and held 3 user keys, \
             digest 0x1f, where node 1's take there held 3 user keys, digest 0x1e"
                .to_owned(),
        ),
        (
            "it is read back between a take of its replica and that take's read",
            vec![
                vec![takes(2, 6, 9), reads(2, 6, 9, 9, (3, 30))],
                vec![
                    switches(4, 6),
                    takes(4, 6, 5),
                    reads(4, 6, 9, 9, (2, 30)),
                    reads(4, 6, 5, 9, (2, 30)),
                ],
            ],
            "installed state: node 4 installed range 6's snapshot at index 9 of term 1 and holds \
             2 user keys, digest 0x1e, where node 2's take of it held 3 user keys, digest 0x1e"
                .to_owned(),
        ),
        (
            "its replica is applied below the snapshot",
            vec![a_take(1, (3, 30)), an_install(4, (3, 30))],
            "installed state: node 4 installed range 6's snapshot at index 5 of term 1 and is \
             applied at 4"
                .to_owned(),
        ),
    ];
    for (name, groups, words) in fails {
        assert_eq!(check_24(&in_turn(&groups)).0, Err(words), "{name}");
    }
    let records = in_turn(&[
        a_take(1, (3, 30)),
        a_take(2, (3, 30)),
        an_install(5, (3, 30)),
    ]);
    let counts = InstallCounts {
        takes: 2,
        compared: 1,
        ..InstallCounts::default()
    };
    assert_eq!(check_24(&records), (Ok(()), counts));
    let install = Installed {
        server: 4,
        range: 6,
        last_index: 5,
        last_term: 1,
        at: Instant::from_nanos(2_000_000),
    };
    assert_eq!(installs_compared(&records), [install]);
}

/// An install is compared with a take of its own range, index and term, and with no other. One
/// that has none in the trace is counted.
#[test]
fn an_install_with_no_take_in_the_trace_is_counted_and_not_judged() {
    let mut of_another_term = a_take(1, (3, 31));
    for record in &mut of_another_term {
        match &mut record.event {
            TraceEvent::RaftSnapshot { last_term, .. }
            | TraceEvent::RaftSnapshotState { last_term, .. } => *last_term = 2,
            _ => {}
        }
    }
    let read_back = InstallCounts {
        takes: 1,
        ..InstallCounts::default()
    };
    let not_read_back = InstallCounts {
        takes_unread: 1,
        ..InstallCounts::default()
    };
    let cases = [
        ("no take", vec![], InstallCounts::default()),
        ("another term's", of_another_term, read_back),
        (
            "another index's",
            vec![takes(1, 6, 6), reads(1, 6, 6, 6, (3, 31))],
            read_back,
        ),
        (
            "another range's",
            vec![takes(1, 7, 5), reads(1, 7, 5, 5, (3, 31))],
            read_back,
        ),
        (
            "a take whose node crashed before it read it back",
            vec![takes(1, 6, 5), crashed(1)],
            not_read_back,
        ),
        (
            "and its start states the take's record again, which is no take",
            vec![
                takes(1, 6, 5),
                crashed(1),
                takes(1, 6, 5),
                recovered(1, 6, 5),
                restated(1, &[6]),
            ],
            not_read_back,
        ),
        (
            "two takes of one node, and nothing read back of either",
            vec![takes(1, 6, 5), takes(1, 6, 5)],
            InstallCounts {
                takes_unread: 2,
                ..InstallCounts::default()
            },
        ),
        (
            "node 4's own, before it crashed and lost its store",
            vec![takes(4, 6, 5), crashed(4), refused(4)],
            not_read_back,
        ),
    ];
    for (name, before, counts) in cases {
        let records = in_turn(&[before, an_install(5, (3, 30))]);
        let counts = InstallCounts {
            untaken: 1,
            ..counts
        };
        assert_eq!(check_24(&records), (Ok(()), counts), "{name}");
    }
}

/// A take's read is a witness only while its replica stands at the snapshot's index and no
/// install of the range is under way on that node: the engine shows the install's keys before
/// the applied index has moved.
#[test]
fn a_take_read_beside_an_install_is_no_witness() {
    let no_witness = [
        (
            "an install is under way",
            vec![switches(1, 6), takes(1, 6, 5), reads(1, 6, 5, 5, (9, 99))],
            1,
        ),
        (
            "the replica has moved on",
            vec![takes(1, 6, 5), reads(1, 6, 5, 7, (9, 99))],
            0,
        ),
    ];
    for (name, before, cut) in no_witness {
        let counts = InstallCounts {
            takes_unread: 1,
            untaken: 1,
            cut,
            ..InstallCounts::default()
        };
        let records = in_turn(&[before, an_install(5, (3, 30))]);
        assert_eq!(check_24(&records), (Ok(()), counts), "{name}");
    }
    // Each of these is a take with nothing beside it, so the install that differs is caught.
    let one_key = |key: Bytes| {
        let mut past = key.to_vec();
        past.push(0);
        (key, Bytes::from(past))
    };
    let applied_key = ananke_raft::store::KeyPrefix::group(6).key(9, b"applied");
    let witnesses = [
        ("another range's install", vec![switches(1, 7)]),
        ("another node's install", vec![switches(2, 6)]),
        (
            "the install is over",
            vec![switches(1, 6), reads(1, 6, 3, 3, (1, 1))],
        ),
        (
            "a crash ended the install",
            vec![switches(1, 6), crashed(1), restated(1, &[6])],
        ),
        (
            "a split's step on a node that is no voter",
            vec![switched(1, vec![one_key(applied_key), keys(b"m", b"z")])],
        ),
        (
            "a removal, and a new replica",
            vec![switches(1, 6), removed(1, 6)],
        ),
    ];
    for (name, before) in witnesses {
        let records = in_turn(&[before, a_take(1, (3, 31)), an_install(5, (3, 30))]);
        assert!(check_24(&records).0.is_err(), "{name}");
    }
}

/// An install that differs is no violation if its replica had applied more: the read says so,
/// or an apply at the instant of the read. One that a crash or the run's end cut says nothing.
/// Each is counted.
#[test]
fn an_install_that_moved_on_or_was_cut_is_counted_and_not_judged() {
    let one_take = |moved_on, cut| InstallCounts {
        takes: 1,
        moved_on,
        cut,
        ..InstallCounts::default()
    };
    let with = |mut install: Vec<TraceRecord>, more: TraceRecord| {
        install.push(more);
        install
    };
    let differs = || an_install(5, (4, 77));
    let cases = [
        (
            "applied further when it was read",
            an_install(6, (4, 77)),
            one_take(1, 0),
        ),
        (
            "an entry's write was seen before its applied index",
            with(differs(), applies(4, 6, 6)),
            one_take(1, 0),
        ),
        (
            "a crash at the instant of the read",
            with(differs(), crashed(4)),
            one_take(0, 1),
        ),
        (
            "a crash before the read",
            vec![switches(4, 6), crashed(4)],
            one_take(0, 1),
        ),
        (
            "an install that read nothing back, and the next one",
            [vec![switches(4, 6)], an_install(6, (4, 77))].concat(),
            one_take(1, 1),
        ),
    ];
    for (name, install, counts) in cases {
        let records = in_turn(&[a_take(1, (3, 30)), install]);
        assert_eq!(check_24(&records), (Ok(()), counts), "{name}");
    }
    // What is under way when the run ends is cut too: a take, a switch, and a read whose
    // instant is not over.
    let mut records = in_turn(&[a_take(1, (3, 30)), vec![takes(2, 6, 6)]]);
    let open = [switches(3, 6), switches(4, 6), reads(4, 6, 5, 5, (4, 77))];
    records.extend(open.map(|record| at_ms(9, record)));
    let counts = InstallCounts {
        takes_unread: 1,
        ..one_take(0, 2)
    };
    assert_eq!(check_24(&records), (Ok(()), counts));
    // None of these explains the difference.
    let explains_nothing = [
        ("the entry the snapshot ends with", applies(4, 6, 5)),
        ("another range's entry", applies(4, 7, 6)),
        ("another node's entry", applies(3, 6, 6)),
        ("another node's crash", crashed(3)),
    ];
    for (name, more) in explains_nothing {
        let records = in_turn(&[a_take(1, (3, 30)), with(differs(), more)]);
        assert!(check_24(&records).0.is_err(), "{name}");
    }
    for (name, after) in [
        ("an entry applied later", applies(4, 6, 6)),
        ("a crash later", crashed(4)),
    ] {
        let records = in_turn(&[a_take(1, (3, 30)), differs(), vec![after]]);
        assert!(check_24(&records).0.is_err(), "{name}");
    }
}

/// Node 4's install of range 6's snapshot at 5, which gave up a part of the range's span, with
/// node 1's `take` of it if there is one. The engine numbered the switch at 20 ms. At 30 ms the
/// node read the installed state, and in the part given up the keys `older`, which the switch
/// left, and `newer`, written since. `others` are the other records of the run, each at its
/// millisecond: one at 30 ms comes after the read.
fn an_install_that_gave_up(
    take: Vec<TraceRecord>,
    (older, newer): (&[&[u8]], &[&[u8]]),
    others: &[(u64, TraceRecord)],
) -> Vec<TraceRecord> {
    let left = TraceEvent::RaftSnapshotLeft {
        server: 4,
        range: 6,
        last_index: 5,
        last_term: 1,
        older: older.iter().map(|key| user_key(key)).collect(),
        newer: newer.iter().map(|key| user_key(key)).collect(),
    };
    let mut left = at_ms(30, record(4, left));
    left.decided = at_ms(20, left.clone()).at;
    let [switch, read, installed] = <[_; 3]>::try_from(an_install(5, (3, 30))).expect("three");
    let take = take.into_iter().map(|record| (0, record));
    let install = [(25, switch), (30, read), (30, installed)];
    let mut records: Vec<TraceRecord> = take
        .chain(install)
        .chain(others.iter().cloned())
        .chain([(99, crashed(9))])
        .map(|(ms, record)| at_ms(ms, record))
        .collect();
    let read = records.iter().position(|record| record.at == left.at);
    records.insert(read.expect("the read"), left);
    records.sort_by_key(|record| record.at);
    records
}

/// Entry 9 of `range` on `node`, which names `key`. A put is traced so, and so are a read and a
/// compare-and-set whose compare fails.
fn names(node: u64, range: u64, key: &[u8]) -> TraceRecord {
    applied(node, range, 9, key, ApplyEffect::Applied)
}

/// A key in the span that an install gave up is a violation if the switch left it, whichever
/// entry has named it since. One written since is a violation too, unless an entry of another
/// range of that node named it and none of the range itself did. A take of the snapshot is not
/// needed for it. The second case is a job of the range that ran inside the switch. The correct
/// node has the third: a parent that its log brought back after a lost store writes there, since
/// it is held to no span.
#[test]
fn a_key_in_the_span_that_an_install_gave_up_is_caught_but_for_another_ranges_entry() {
    const K: &[&[u8]] = &[b"k"];
    const L: &[&[u8]] = &[b"l"];
    const NONE: &[&[u8]] = &[];
    let take = || a_take(1, (3, 30));
    let own = |ms| (ms, names(4, 6, b"k"));
    let another = |ms| (ms, names(4, 7, b"k"));
    let a_third = |ms| (ms, names(4, 8, b"k"));
    let refused = applied(4, 7, 9, b"k", ApplyEffect::OutOfSpan);
    // The keys that the switch left and those written since, the other records, how many keys are
    // named as left, and how many are other ranges'.
    type Case = (
        &'static str,
        (&'static [&'static [u8]], &'static [&'static [u8]]),
        Vec<(u64, TraceRecord)>,
        (usize, usize),
    );
    let cases: [Case; 24] = [
        ("no entry named it", (NONE, K), vec![], (1, 0)),
        (
            "an entry of the range itself",
            (NONE, K),
            vec![own(22)],
            (1, 0),
        ),
        (
            "an entry of another range",
            (NONE, K),
            vec![another(22)],
            (0, 1),
        ),
        (
            "one behind an entry of the range itself from before the numbering",
            (NONE, K),
            vec![own(19), another(22)],
            (0, 1),
        ),
        (
            "one behind an entry of the range itself at the numbering",
            (NONE, K),
            vec![own(20), another(22)],
            (0, 1),
        ),
        (
            "one behind a late entry of the range itself",
            (NONE, K),
            vec![own(21), another(22)],
            (1, 0),
        ),
        (
            "one before a late entry of the range itself",
            (NONE, K),
            vec![another(21), own(22)],
            (1, 0),
        ),
        (
            "two of other ranges behind a late entry of the range itself",
            (NONE, K),
            vec![own(21), another(22), a_third(23)],
            (1, 0),
        ),
        (
            "one that shows before it is traced",
            (NONE, K),
            vec![another(30)],
            (0, 1),
        ),
        ("one at the numbering", (NONE, K), vec![another(20)], (0, 1)),
        (
            "one from before the numbering",
            (NONE, K),
            vec![another(19)],
            (1, 0),
        ),
        (
            "one from after the read",
            (NONE, K),
            vec![another(31)],
            (1, 0),
        ),
        (
            "one that was refused",
            (NONE, K),
            vec![(22, refused)],
            (1, 0),
        ),
        (
            "one on another node",
            (NONE, K),
            vec![(22, names(3, 7, b"k"))],
            (1, 0),
        ),
        (
            "one that names another key",
            (NONE, K),
            vec![(22, names(4, 7, b"l"))],
            (1, 0),
        ),
        (
            "two keys, and an entry for one",
            (NONE, &[b"j", b"k"]),
            vec![(22, names(4, 7, b"j"))],
            (1, 1),
        ),
        ("two keys, and none", (NONE, &[b"k", b"l"]), vec![], (2, 0)),
        (
            "two keys, and an entry for each",
            (NONE, &[b"k", b"l"]),
            vec![another(22), (23, names(4, 8, b"l"))],
            (0, 2),
        ),
        ("a key that the switch left", (K, NONE), vec![], (1, 0)),
        (
            "one that the switch left, and another range's entry",
            (K, NONE),
            vec![another(22)],
            (1, 0),
        ),
        (
            "one that the switch left, and an entry of each range",
            (K, NONE),
            vec![own(22), another(23)],
            (1, 0),
        ),
        (
            "one that the switch left, and another that another range wrote",
            (K, L),
            vec![another(22), (22, names(4, 8, b"l"))],
            (1, 1),
        ),
        (
            "one that the switch left, and another that the range wrote",
            (K, L),
            vec![another(22), (22, names(4, 6, b"l"))],
            (2, 0),
        ),
        (
            "two that the switch left",
            (&[b"k", b"l"], NONE),
            vec![another(22), (23, names(4, 8, b"l"))],
            (2, 0),
        ),
    ];
    let words = |keys: usize, older: usize| {
        format!(
            "installed state: node 4 installed range 6's snapshot at index 5 of term 1 and left \
             {keys} keys in the span that it gave up, {older} of them from before the switch, the \
             first \"k\""
        )
    };
    for (name, found, others, (keys, of_others)) in cases {
        let verdict = match keys {
            0 => Ok(()),
            _ => Err(words(keys, found.0.len())),
        };
        for (take, takes) in [(take(), 1), (Vec::new(), 0)] {
            let counts = InstallCounts {
                takes,
                compared: takes,
                untaken: 1 - takes,
                of_others,
                ..InstallCounts::default()
            };
            let records = an_install_that_gave_up(take, found, &others);
            assert_eq!(check_24(&records), (verdict.clone(), counts), "{name}");
        }
    }
    // The read is judged once its instant is over, and a crash at that instant ends it: the
    // entry that wrote the key could be on its way to the trace.
    for (found, older) in [((NONE, K), 0), ((K, NONE), 1)] {
        let crash = an_install_that_gave_up(take(), found, &[(30, crashed(4))]);
        let mut cut = an_install_that_gave_up(take(), found, &[]);
        cut.pop();
        let counts = InstallCounts {
            takes: 1,
            compared: 1,
            ..InstallCounts::default()
        };
        assert_eq!(check_24(&crash), (Ok(()), counts), "a crash");
        assert_eq!(check_24(&cut), (Ok(()), counts), "the run's end");
        let later = an_install_that_gave_up(take(), found, &[(31, crashed(4))]);
        assert_eq!(check_24(&later).0, Err(words(1, older)), "a crash later");
    }
}

/// The last entry of each range that named the key decides, by its range and by its instant. Every
/// history of up to three entries of range 6 and of two others that name the key: before the switch
/// is numbered, at that instant, before the read, at its instant and after it. None excuses a key
/// that the switch left.
#[test]
fn the_last_entry_of_each_range_that_names_a_key_says_whose_it_is() {
    let whens = [19, 20, 29, 30, 31];
    let entries: Vec<(u64, u64)> = whens
        .iter()
        .flat_map(|at| [6, 7, 8].map(|range| (*at, range)))
        .collect();
    let mut histories = vec![Vec::new()];
    for _ in 0..3 {
        for before in histories.clone() {
            let after = |entry: &&(u64, u64)| {
                before
                    .last()
                    .is_none_or(|last: &(u64, u64)| last.0 <= entry.0)
            };
            histories.extend(
                entries
                    .iter()
                    .filter(after)
                    .map(|entry| [&before[..], &[*entry]].concat()),
            );
        }
    }
    histories.sort();
    histories.dedup();
    let key: &[&[u8]] = &[b"k"];
    let mut failed = [0, 0];
    for history in &histories {
        let others: Vec<(u64, TraceRecord)> = history
            .iter()
            .map(|(ms, range)| (*ms, names(4, *range, b"k")))
            .collect();
        let has = |entry: fn(&(u64, u64)) -> bool| history.iter().any(entry);
        let excused = has(|entry| matches!(entry, (20..=30, 7 | 8)))
            && !has(|entry| matches!(entry, (21..=30, 6)));
        for (kind, found) in [(key, &[][..]), (&[][..], key)].into_iter().enumerate() {
            let sound = kind == 1 && excused;
            let records = an_install_that_gave_up(Vec::new(), found, &others);
            let (verdict, counts) = told(&records);
            assert_eq!(verdict.is_ok(), sound, "{history:?}, {kind}");
            assert_eq!(counts.of_others, usize::from(sound), "{history:?}, {kind}");
            failed[kind] += usize::from(!sound);
        }
    }
    assert_eq!((histories.len(), failed), (1096, [1096, 538]));
}

/// The check is asked at a run's end and stops no run. Every fold that stops one comes before
/// it, check 23 among them.
#[test]
fn check_24_is_asked_at_a_runs_end_and_stops_no_run() {
    let run = |held| {
        in_turn(&[
            vec![created(1, 6, b"a", b"m", 1, &[1, 2, 3])],
            a_take(1, (3, 30)),
            vec![installed_as_created(4, 6, 5, b"a", b"m", 1)],
            an_install(5, held),
            vec![recovered(4, 6, 5)],
        ])
    };
    assert_eq!(all(&run((3, 30))), Ok(()));
    let mut records = run((3, 31));
    let checker = folded(&records);
    let why = checker.verdict_of(Fold::InstalledState).unwrap_err();
    assert!(why.starts_with(Fold::InstalledState.words()), "{why}");
    assert_eq!(checker.verdict(), Ok(()));
    assert_eq!(checker.ended(), Err(why.clone()));
    assert_eq!(all(&records), Err(why));
    for (fold, verdict) in checker.verdicts() {
        if fold != Fold::InstalledState {
            assert_eq!(verdict, Ok(()), "{fold}");
        }
    }
    assert_eq!(
        Fold::InstalledState.to_string(),
        "check 24 (installed state)"
    );
    records.extend([crashed(4), restated(4, &[])].map(|record| at_ms(9, record)));
    let checker = folded(&records);
    let lost = checker.verdict_of(Fold::ReturnAfterRemoval).unwrap_err();
    assert_eq!(checker.ended(), Err(lost));
}

/// How a take's read stood when it was made.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Read {
    /// At the snapshot's index with nothing beside it: the state its log makes there, or
    /// another one.
    Stands { right: bool },
    /// While an install was under way, before the applied index had moved.
    BesideAnInstall,
    /// After an install that ended beside the take had moved the applied index.
    Moved,
    /// Never: the node crashed.
    Crashed,
}

/// What became of an install and its replica.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Then {
    /// It stands at the snapshot's index.
    Stands,
    /// It stands there, and applies one entry more a while after the read.
    AppliesLater,
    /// It is applied below the snapshot's index.
    Below,
    /// It applied one entry more before it was read.
    Moved,
    /// It applied one entry more, whose write the read shows and whose applied index not.
    MovedUnseen,
    /// Its node crashed at the instant of the read.
    Crashed,
    /// Its node crashed before the read.
    Unread,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Take { node: u64, at: u64, read: Read },
    Install { at: u64, right: bool, then: Then },
}

impl Step {
    fn all() -> Vec<Self> {
        let reads = [
            Read::Stands { right: true },
            Read::Stands { right: false },
            Read::BesideAnInstall,
            Read::Moved,
            Read::Crashed,
        ];
        let thens = [
            Then::Stands,
            Then::AppliesLater,
            Then::Below,
            Then::Moved,
            Then::MovedUnseen,
            Then::Crashed,
        ];
        let mut steps = Vec::new();
        for at in [5, 9] {
            for node in [1, 2] {
                steps.extend(reads.map(|read| Self::Take { node, at, read }));
            }
            for right in [true, false] {
                steps.extend(thens.map(|then| Self::Install { at, right, then }));
            }
            let (right, then) = (true, Then::Unread);
            steps.push(Self::Install { at, right, then });
        }
        steps
    }

    /// The records of the step, at `ms` and after it. The state at an index is one key whose
    /// digest is the index, or 100 more where it is another one than the log makes. One entry
    /// more adds 50.
    fn records(self, ms: u64) -> Vec<TraceRecord> {
        let made = |at: u64, right: bool| (1, if right { at } else { 100 + at });
        let mut later = None;
        let records = match self {
            Self::Take { node, at, read } => {
                let took = takes(node, 6, at);
                let read_at = |applied| reads(node, 6, at, applied, (1, 200 + at));
                let install = reads(node, 6, at + 2, at + 2, made(at + 2, true));
                match read {
                    Read::Stands { right } => vec![took, reads(node, 6, at, at, made(at, right))],
                    Read::BesideAnInstall => vec![switches(node, 6), took, read_at(at), install],
                    Read::Moved => vec![switches(node, 6), took, install, read_at(at + 2)],
                    // The start states the take's record again.
                    Read::Crashed => vec![took.clone(), crashed(node), took, restated(node, &[6])],
                }
            }
            Self::Install { at, right, then } => {
                let (keys, digest) = made(at, right);
                let read = |applied, digest| reads(4, 6, at, applied, (keys, digest));
                later = Some(match then {
                    Then::AppliesLater => applies(4, 6, at + 1),
                    _ => recovered(4, 6, at),
                });
                let read = match then {
                    Then::Stands | Then::AppliesLater => vec![read(at, digest)],
                    Then::Below => vec![read(at - 1, digest)],
                    Then::Moved => vec![read(at + 1, digest + 50)],
                    Then::MovedUnseen => vec![read(at, digest + 50), applies(4, 6, at + 1)],
                    Then::Crashed => vec![read(at, digest), crashed(4)],
                    Then::Unread => vec![crashed(4)],
                };
                [vec![switches(4, 6)], read].concat()
            }
        };
        let later = later.map(|record| at_ms(ms + 1, record));
        records
            .into_iter()
            .map(|record| at_ms(ms, record))
            .chain(later)
            .collect()
    }
}

/// Whether check 24 passes a history, and what it had to compare, by what each step is and
/// not by its records. A take read while its replica stood at the snapshot is right or not,
/// and an install is compared with the first of them.
fn judged_by_hand(history: &[Step]) -> (bool, InstallCounts) {
    let (mut sound, mut counts) = (true, InstallCounts::default());
    let mut first: BTreeMap<u64, bool> = BTreeMap::new();
    for step in history {
        match *step {
            Step::Take { at, read, .. } => {
                if let Read::Stands { right } = read {
                    counts.takes += 1;
                    sound &= *first.entry(at).or_insert(right) == right;
                    continue;
                }
                // The install beside it is of an index that no take is at.
                counts.takes_unread += 1;
                counts.untaken += usize::from(read != Read::Crashed);
            }
            Step::Install { at, right, then } => match (then, first.get(&at)) {
                (Then::Unread, _) => counts.cut += 1,
                (Then::Below, _) => sound = false,
                (_, None) => counts.untaken += 1,
                (Then::Moved | Then::MovedUnseen, _) => counts.moved_on += 1,
                (_, Some(taken)) if *taken == right => counts.compared += 1,
                (Then::Crashed, _) => counts.cut += 1,
                (Then::Stands | Then::AppliesLater, _) => sound = false,
            },
        }
    }
    (sound, counts)
}

/// Every history of up to three takes and installs of one range at two indexes, each step at
/// an instant of its own: every take on one of two nodes, and every read and every replica in
/// each way it can stand.
#[test]
fn check_24_fails_exactly_where_an_install_or_a_take_holds_other_than_the_first_take() {
    let steps = Step::all();
    let mut open = VecDeque::from([(InstalledStates::default(), Vec::new())]);
    let (mut histories, mut failed) = (0, 0);
    let mut sum = InstallCounts::default();
    while let Some((fold, before)) = open.pop_front() {
        for step in &steps {
            let history = [before.clone(), vec![*step]].concat();
            let mut fold = fold.clone();
            for record in step.records(2 * before.len() as u64) {
                fold.push(&record);
            }
            let (sound, counts) = judged_by_hand(&history);
            assert_eq!(fold.verdict().is_ok(), sound, "{history:?}");
            histories += 1;
            if !sound {
                failed += 1;
                continue;
            }
            assert_eq!(fold.counts(), counts, "{history:?}");
            sum += counts;
            if history.len() < 3 {
                open.push_back((fold, history));
            }
        }
    }
    assert_eq!((histories, failed), (81_650, 9_564));
    let counts = InstallCounts {
        takes: 36_728,
        takes_unread: 63_372,
        compared: 2_760,
        untaken: 138_668,
        moved_on: 3_680,
        cut: 11_482,
        of_others: 0,
    };
    assert_eq!(sum, counts);
}

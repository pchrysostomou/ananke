//! Check 14 on records written by hand (SHARD.md §8, D-166). Each clause has traces that keep it
//! beside traces that break it, and most differ from another in one record.
//!
//! Range 6 is the range throughout, node 1 the server that leads it, and node 4 the node that
//! asks whether the range dropped its replica, which it holds at generation 4 ([`removed`]).

use ananke_env::RangeRemovedCause;

use super::*;

fn check_14(records: &[TraceRecord]) -> Result<(), String> {
    folded(records).verdict_of(Fold::RemovalProof)
}

/// `server`'s configuration of `range` in force: `old`, joint with `new` where that names
/// anyone.
fn configured(server: u64, range: u64, old: &[u64], new: &[u64]) -> TraceRecord {
    record(
        server,
        TraceEvent::RaftConfig {
            server,
            range,
            index: 8,
            old: old.to_vec(),
            new: new.to_vec(),
            joint: !new.is_empty(),
            learners: Vec::new(),
        },
    )
}

/// `server` accepted, as `range`'s leader, a change to `voters`.
fn accepted(server: u64, range: u64, voters: &[u64]) -> TraceRecord {
    record(
        server,
        TraceEvent::RaftChangeAccepted {
            range,
            voters: voters.to_vec(),
            applied: 8,
            term: 5,
        },
    )
}

/// `server` took `role` for `range`.
fn took(server: u64, range: u64, role: &'static str) -> TraceRecord {
    record(
        server,
        TraceEvent::RaftTerm {
            server,
            range,
            term: 5,
            role,
            received: None,
        },
    )
}

/// Node `node` merged `right` away and removed its replica of it.
fn merged_away(node: u64, right: u64) -> [TraceRecord; 2] {
    [
        TraceEvent::RangeMerged {
            range: 2,
            right,
            begun: 7,
            index: 10,
            right_index: 8,
            right_generation: 4,
            right_applied: 8,
        },
        TraceEvent::RangeRemoved {
            range: right,
            generation: 4,
            incarnation: 9,
            cause: RangeRemovedCause::Merged,
            kept: None,
        },
    ]
    .map(|event| record(node, event))
}

/// Node 1's answer to read `seq` of node `asker`'s collector: `range`'s descriptor at
/// `generation`, with `voters`.
fn answered_with(
    asker: u64,
    range: u64,
    seq: u64,
    generation: Option<u64>,
    voters: &[u64],
) -> TraceRecord {
    record(
        1,
        TraceEvent::RangeCollectionAnswered {
            server: 1,
            range,
            asker,
            seq,
            index: 9,
            lease: false,
            applied: 9,
            generation,
            voters: voters.to_vec(),
        },
    )
}

/// Node 1's answer to the first read of the run [`run_of`] gives node 4: range 6 dropped it at
/// generation 5.
fn answered() -> TraceRecord {
    answered_with(4, 6, run_of(4) + 1, Some(5), &[1, 2, 3])
}

// What node 1 holds that names the asker.
const IN_FORCE: Option<&str> = Some("its configuration in force");
const IN_FLIGHT: Option<&str> = Some("its change in flight");
const NOTHING: Option<&str> = None;

/// Clause (a): node 1 answers node 4 after `before`, while what `names_it` says names node 4.
#[track_caller]
fn answering(what: &str, before: &[TraceRecord], names_it: Option<&str>) {
    let verdict = check_14(&[before, &[answered()]].concat());
    let expected = names_it.map_or(Ok(()), |holds| {
        Err(format!(
            "removal proof: server 1 answered node 4's collector for range 6 while {holds} names \
             node 4"
        ))
    });
    assert_eq!(verdict, expected, "{what}");
}

#[test]
fn a_leader_answers_no_node_its_configuration_in_force_names() {
    let without = || configured(1, 6, &[1, 2, 3], &[]);
    let with = || configured(1, 6, &[1, 2, 4], &[]);
    answering("a plain one without it", &[without()], NOTHING);
    answering("a plain one with it", &[with()], IN_FORCE);
    let old_side = [configured(1, 6, &[1, 2, 4], &[1, 2, 3])];
    answering("a joint one's old side", &old_side, IN_FORCE);
    let new_side = [configured(1, 6, &[1, 2, 3], &[1, 2, 4])];
    answering("a joint one's new side", &new_side, IN_FORCE);
    let neither = [configured(1, 6, &[1, 2, 3], &[1, 2, 5])];
    answering("a joint one without it", &neither, NOTHING);
    answering("the latest names it", &[without(), with()], IN_FORCE);
    answering("only an earlier one did", &[with(), without()], NOTHING);
    // By the answering server's own records, and of the range it answered for.
    let other_server = [without(), configured(2, 6, &[1, 2, 4], &[])];
    answering("another server's names it", &other_server, NOTHING);
    let other_range = [without(), configured(1, 7, &[1, 2, 4], &[])];
    answering("another range's names it", &other_range, NOTHING);
}

#[test]
fn a_leader_answers_no_node_its_open_change_names() {
    let without = || configured(1, 6, &[1, 2, 3], &[]);
    let adds_it = || accepted(1, 6, &[1, 2, 4]);
    let adds_another = || accepted(1, 6, &[1, 2, 5]);
    answering("it adds node 4", &[without(), adds_it()], IN_FLIGHT);
    answering("it adds node 5", &[without(), adds_another()], NOTHING);
    let both = [without(), adds_it(), adds_another()];
    answering("two are open and one adds node 4", &both, IN_FLIGHT);
    let other_server = [without(), accepted(2, 6, &[1, 2, 4])];
    answering("another server's adds node 4", &other_server, NOTHING);
    let other_range = [without(), accepted(1, 7, &[1, 2, 4])];
    answering("another range's adds node 4", &other_range, NOTHING);

    // A configuration traced after the change closes it, and is what names node 4 from there.
    let reverted = [without(), adds_it(), without()];
    answering("a configuration without it follows", &reverted, NOTHING);
    let entered = [
        without(),
        adds_it(),
        configured(1, 6, &[1, 2, 3], &[1, 2, 4]),
    ];
    answering("its own joint entry follows", &entered, IN_FORCE);
}

/// A role taken or left clears a leader's change in flight, and no `RaftConfig` follows: the
/// leader that stepped down and was elected again holds nothing that names node 4.
#[test]
fn a_leaders_change_closes_when_its_term_ends_and_its_configuration_does_not() {
    let without = || configured(1, 6, &[1, 2, 3], &[]);
    let adds_it = || accepted(1, 6, &[1, 2, 4]);
    let elected_again = || [took(1, 6, "follower"), took(1, 6, "leader")];

    answering("in one term", &[without(), adds_it()], IN_FLIGHT);
    let [down, up] = elected_again();
    let across = [without(), adds_it(), down, up];
    answering("accepted before it stepped down", &across, NOTHING);
    let [down, up] = elected_again();
    let since = [without(), down, up, adds_it()];
    answering("accepted since it was elected", &since, IN_FLIGHT);

    let elsewhere = [without(), adds_it(), took(2, 6, "leader")];
    answering("another server's term", &elsewhere, IN_FLIGHT);
    let other_range = [without(), adds_it(), took(1, 7, "follower")];
    answering("another range's term", &other_range, IN_FLIGHT);

    let [down, up] = elected_again();
    let in_force = [configured(1, 6, &[1, 2, 4], &[]), down, up];
    answering("its configuration outlives its term", &in_force, IN_FORCE);
}

#[test]
fn a_replicas_creation_and_its_removal_begin_its_records_afresh() {
    let creation = |node, range, voters: &[u64]| created(node, range, b"a", b"z", 4, voters);
    let with = || configured(1, 6, &[1, 2, 4], &[]);

    // With no `RaftConfig` yet, as a split's right half, the creation's voters are what it has.
    answering("created without it", &[creation(1, 6, &[1, 2, 3])], NOTHING);
    answering("created with it", &[creation(1, 6, &[1, 2, 4])], IN_FORCE);
    let left_since = [
        creation(1, 6, &[1, 2, 4]),
        configured(1, 6, &[1, 2, 3], &[]),
    ];
    answering("a configuration dropped it since", &left_since, NOTHING);

    let again = [with(), creation(1, 6, &[1, 2, 3])];
    answering("created again without it", &again, NOTHING);
    let change = [
        configured(1, 6, &[1, 2, 3], &[]),
        accepted(1, 6, &[1, 2, 4]),
        creation(1, 6, &[1, 2, 3]),
    ];
    answering("the change was the last replica's", &change, NOTHING);
    let elsewhere = [with(), creation(2, 6, &[1, 2, 3])];
    answering("created on another node", &elsewhere, IN_FORCE);
    let other_range = [with(), creation(1, 7, &[1, 2, 3])];
    answering("another range created", &other_range, IN_FORCE);

    let [merge, gone] = merged_away(1, 6);
    answering("removed", &[with(), merge, gone], NOTHING);
    let [merge, gone] = merged_away(1, 7);
    answering("another range removed", &[with(), merge, gone], IN_FORCE);
    let [merge, gone] = merged_away(2, 6);
    answering("removed on another node", &[with(), merge, gone], IN_FORCE);
}

// What a collection of node 4's replica lacks.
const NO_DESCRIPTOR: Option<&str> = Some("its preceding evidence");
const NO_ANSWER: Option<&str> = Some("its leader's answer");

/// Clause (b): node 4 collects its replica of range 6 at generation 4 after `before`, without
/// what `lacks` says.
#[track_caller]
fn collecting(what: &str, before: &[TraceRecord], lacks: Option<&str>) {
    collecting_before(what, before, &[], lacks);
}

/// The same, with `after` traced once the replica is gone.
#[track_caller]
fn collecting_before(
    what: &str,
    before: &[TraceRecord],
    after: &[TraceRecord],
    lacks: Option<&str>,
) {
    let verdict = check_14(&[before, &[removed(4, 6)], after].concat());
    let expected = lacks.map_or(Ok(()), |it| {
        Err(format!(
            "removal proof: node 4 removed range 6 at generation 4 as collected without {it}"
        ))
    });
    assert_eq!(verdict, expected, "{what}");
}

/// Clause (b)(i): a collection follows a descriptor that leaves its node out, of a later
/// generation or its own. Every trace here has the leader's answer too.
#[test]
fn a_collection_follows_a_descriptor_that_leaves_its_node_out() {
    let states = |node, range, generation, voters: &[u64]| {
        stated_with(node, range, 12, (b"a", b"z"), generation, voters)
    };
    let follows = |what: &str, statements: &[TraceRecord], lacks: Option<&str>| {
        let before = [&[restated(4, &[6])][..], statements, &[answered()]].concat();
        collecting(what, &before, lacks);
    };
    follows("none", &[], NO_DESCRIPTOR);

    // Whoever stated it, at a generation later than the replica's.
    follows("later", &[states(1, 6, 5, &[1, 2, 3])], None);
    let not_later = [states(1, 6, 4, &[1, 2, 3])];
    follows("another node's, not later", &not_later, NO_DESCRIPTOR);
    let names_it = [states(1, 6, 5, &[1, 2, 4])];
    follows("later, naming node 4", &names_it, NO_DESCRIPTOR);
    let other_range = [states(1, 7, 5, &[1, 2, 3])];
    follows("later, of another range", &other_range, NO_DESCRIPTOR);
    let creation = [created(1, 6, b"a", b"z", 5, &[1, 2, 3])];
    follows("a creation, which states none", &creation, NO_DESCRIPTOR);

    // The replica's own, at the replica's generation: the removal it applied itself, or the one
    // in the snapshot it was created from.
    follows("its own", &[states(4, 6, 4, &[1, 2, 3])], None);
    let own_creation = [created(4, 6, b"a", b"z", 4, &[1, 2, 3])];
    follows("its own creation's", &own_creation, None);
    let own_names_it = [states(4, 6, 4, &[1, 2, 4])];
    follows("its own, naming node 4", &own_names_it, NO_DESCRIPTOR);
    let own_earlier = [states(4, 6, 3, &[1, 2, 3])];
    follows("its own, earlier", &own_earlier, NO_DESCRIPTOR);
    let own_other_range = [states(4, 7, 4, &[1, 2, 3])];
    follows("its own of another range", &own_other_range, NO_DESCRIPTOR);
    let taken_back = [states(4, 6, 4, &[1, 2, 3]), states(4, 6, 5, &[1, 2, 4])];
    follows("its own, not its latest", &taken_back, NO_DESCRIPTOR);

    // It is asked for before the answer is, and comes before the removal.
    collecting("neither", &[restated(4, &[6])], NO_DESCRIPTOR);
    let before = [restated(4, &[6]), answered()];
    let after = [states(1, 6, 5, &[1, 2, 3])];
    collecting_before("later, once it is gone", &before, &after, NO_DESCRIPTOR);
}

/// Clause (b)(ii): a collection follows its leader's answer, to the replica the node holds and
/// in the node's present run. Every trace here has a later descriptor without node 4 too.
#[test]
fn a_collection_follows_an_answer_to_the_replica_and_the_run_that_asked() {
    let follows = |what: &str, records: &[TraceRecord], lacks: Option<&str>| {
        let dropped = stated(1, 6, 12, b"a", b"z", 5);
        collecting(what, &[&[dropped][..], records].concat(), lacks);
    };
    let start = || restated(4, &[6]);
    let creation = |node, range| created(node, range, b"a", b"z", 4, &[1, 2, 4]);

    follows("none", &[start()], NO_ANSWER);
    follows("one", &[start(), answered()], None);
    let created_since = [start(), answered(), creation(4, 6)];
    follows("the replica created since", &created_since, NO_ANSWER);
    let created_before = [start(), creation(4, 6), answered()];
    follows("the replica created before", &created_before, None);
    let other_node = [start(), answered(), creation(3, 6)];
    follows("another node's replica created since", &other_node, None);
    let other_range = [start(), answered(), creation(4, 7)];
    follows("another range's created since", &other_range, None);
    follows(
        "restarted since",
        &[start(), answered(), start()],
        NO_ANSWER,
    );
    let other_restarted = [start(), answered(), restated(3, &[6])];
    follows("another node restarted since", &other_restarted, None);

    // Whom, about what, at which generation and with which voters.
    let read = run_of(4) + 1;
    let contents: [(&str, TraceRecord, Option<&str>); 7] = [
        (
            "to another node",
            answered_with(3, 6, read, Some(5), &[1, 2, 5]),
            NO_ANSWER,
        ),
        (
            "for another range",
            answered_with(4, 7, read, Some(5), &[1, 2, 3]),
            NO_ANSWER,
        ),
        (
            "naming node 4",
            answered_with(4, 6, read, Some(5), &[1, 2, 4]),
            NO_ANSWER,
        ),
        (
            "at the replica's generation",
            answered_with(4, 6, read, Some(4), &[1, 2, 3]),
            None,
        ),
        (
            "at an earlier one",
            answered_with(4, 6, read, Some(3), &[1, 2, 3]),
            NO_ANSWER,
        ),
        (
            "with no descriptor",
            answered_with(4, 6, read, None, &[]),
            NO_ANSWER,
        ),
        ("at a later one", answered(), None),
    ];
    for (what, answer, lacks) in contents {
        follows(what, &[start(), answer], lacks);
    }
    let earlier = answered_with(4, 6, read + 1, Some(3), &[1, 2, 3]);
    let two = [start(), answered(), earlier];
    follows("one at a later generation, then one earlier", &two, None);

    let before = [stated(1, 6, 12, b"a", b"z", 5), start()];
    let after = [answered()];
    collecting_before("one once it is gone", &before, &after, NO_ANSWER);
}

/// An answer that the node's previous run was sent reaches the trace after the node restarted:
/// its number is not one of the present run's, which are the 2^32 after the run's nonce.
#[test]
fn a_collection_needs_an_answer_to_a_read_of_the_present_run() {
    let run = |nonce| {
        record(
            4,
            TraceEvent::RangesRestated {
                ranges: vec![6],
                run: nonce,
                departed: Vec::new(),
            },
        )
    };
    let follows = |what: &str, starts: &[u64], seq: u64, lacks: Option<&str>| {
        let mut before = vec![stated(1, 6, 12, b"a", b"z", 5)];
        before.extend(starts.iter().copied().map(run));
        before.push(answered_with(4, 6, seq, Some(5), &[1, 2, 3]));
        collecting(what, &before, lacks);
    };
    let (previous, present) = (0x9000_0000_0000_0000, 0x3000_0000_0000_0000);
    let runs = [previous, present];
    follows("the present run's read", &runs, present + 1, None);
    follows("the previous run's", &runs, previous + 1, NO_ANSWER);

    follows("the nonce itself", &[present], present, NO_ANSWER);
    let last = present + (1 << 32);
    follows("the last of a run's reads", &[present], last, None);
    follows("one past it", &[present], last + 1, NO_ANSWER);
    follows("a nonce at the end of the numbers", &[u64::MAX], 0, None);
}

#[test]
fn removal_by_merge_follows_the_merge_of_that_right_range_on_that_node() {
    let [merged, gone] = merged_away(1, 6);
    assert!(check_14(&[merged.clone(), restated(2, &[2]), gone.clone()]).is_ok());
    assert!(check_14(&[merged.clone(), restated(1, &[2]), gone.clone()]).is_err());
    let mut wrong_range = merged;
    if let TraceEvent::RangeMerged { right, .. } = &mut wrong_range.event {
        *right = 7;
    }
    assert!(check_14(&[wrong_range, gone]).is_err());
}

/// Node 1 states range 6 at generation 4 in `state`, at index 8.
fn states_the_right_range(state: RangeState) -> TraceRecord {
    let mut shown = stated(1, 6, 8, b"k", b"z", 4);
    if let TraceEvent::RangeDescriptor { state: of, .. } = &mut shown.event {
        *of = state;
    }
    shown
}

fn frozen_for(into: u64, begun: u64, index: u64) -> TraceRecord {
    states_the_right_range(RangeState::Subsumed {
        into,
        into_start: user_key(b"a"),
        begun,
        index,
    })
}

/// Range 6 on node 1, made by a split or by an install.
fn makes_the_right_range(by: RangeCause) -> TraceRecord {
    let mut made = created(1, 6, b"k", b"z", 4, &[1, 2, 3]);
    if let TraceEvent::RangeCreated { cause, .. } = &mut made.event {
        *cause = by;
    }
    made
}

/// The merge takes range 6 as the freeze of its attempt left it, however node 1 told of that.
#[test]
fn a_merge_takes_a_range_as_its_freeze_left_it() {
    let split = makes_the_right_range(RangeCause::Split);
    let install = makes_the_right_range(RangeCause::Snapshot);
    let frozen = frozen_for(2, 7, 8);
    let start = [crashed(1), frozen.clone(), restated(1, &[6])];
    for (what, before) in [
        ("at the freeze", vec![split.clone(), frozen.clone()]),
        ("at a start", [vec![split.clone()], start.to_vec()].concat()),
        ("not at all, by an install", vec![install.clone()]),
        ("and again by an install", vec![frozen, install]),
    ] {
        let records = [before, merged_away(1, 6).to_vec()].concat();
        assert_eq!(check_14(&records), Ok(()), "{what}");
    }
}

#[test]
fn a_merge_takes_no_range_that_its_freeze_did_not_leave() {
    let live = || states_the_right_range(RangeState::Live);
    let split = makes_the_right_range(RangeCause::Split);
    let install = makes_the_right_range(RangeCause::Snapshot);
    for (what, before) in [
        ("never frozen", vec![split]),
        ("let go again", vec![frozen_for(2, 7, 8), live()]),
        ("installed and live", vec![install, live()]),
        ("frozen into another range", vec![frozen_for(5, 7, 8)]),
        ("frozen for another attempt", vec![frozen_for(2, 6, 8)]),
        ("frozen by another entry", vec![frozen_for(2, 7, 6)]),
    ] {
        let records = [before, merged_away(1, 6).to_vec()].concat();
        let said = check_14(&records).expect_err(what);
        assert!(said.contains("its replica was last stated as"), "{said}");
    }

    let [merged, mut gone] = merged_away(1, 6);
    if let TraceEvent::RangeRemoved { generation, .. } = &mut gone.event {
        *generation = 5;
    }
    let said = check_14(&[frozen_for(2, 7, 8), merged, gone]).expect_err("another generation");
    assert!(said.contains("at generation 5, and not 4"), "{said}");

    let [mut merged, gone] = merged_away(1, 6);
    if let TraceEvent::RangeMerged { right_applied, .. } = &mut merged.event {
        *right_applied = 7;
    }
    let said = check_14(&[frozen_for(2, 7, 8), merged, gone]).expect_err("below the freeze");
    assert!(said.contains("applied up to 7"), "{said}");
}

// Range 2, `[a, k)`, takes range 6, `[k, z)` at generation 4, by the attempt begun at 7, and is
// `[a, z)` at generation 5. It splits at `k` again later, and range 9 is `[k, z)` at generation 6.
const RIGHT: (u64, u64) = (6, u64::MAX);

/// `node` states `range` over `start..z`, or `a..k`, in `state`.
fn shows(
    node: u64,
    range: u64,
    index: u64,
    start: &[u8],
    at: u64,
    state: RangeState,
) -> TraceRecord {
    let end: &[u8] = if at < 4 { b"k" } else { b"z" };
    let mut shown = stated(node, range, index, start, end, at);
    if let TraceEvent::RangeDescriptor { state: of, .. } = &mut shown.event {
        *of = state;
    }
    shown
}

/// Node 4's range 6, frozen for the attempt.
fn waits() -> TraceRecord {
    let state = RangeState::Subsumed {
        into: 2,
        into_start: user_key(b"a"),
        begun: 7,
        index: 8,
    };
    shows(4, 6, 8, b"k", 4, state)
}

/// Node 4's range 2 at `index`, in the attempt begun at `begun`, if one is.
fn left(index: u64, begun: Option<u64>) -> TraceRecord {
    let state = begun.map_or(RangeState::Live, |begun| RangeState::Merging {
        right: 6,
        right_generation: 4,
        begun,
    });
    shows(4, 2, index, b"a", 3, state)
}

fn merged_range() -> TraceRecord {
    shows(1, 2, 10, b"a", 5, RangeState::Live)
}

fn heir() -> TraceRecord {
    shows(1, 9, 5, b"k", 6, RangeState::Live)
}

/// Node 4 removes its range 6 for `cause` and keeps a mark at never, told by its read `seq`.
fn ends(why: RangeRemovedCause, seq: Option<u64>) -> TraceRecord {
    let mut gone = removed(4, 6);
    if let TraceEvent::RangeRemoved { cause, kept, .. } = &mut gone.event {
        *cause = why;
        *kept = seq.map(|seq| ananke_env::RemovalKept {
            seq,
            excluded_at: u64::MAX,
            term: 5,
            vote: None,
        });
    }
    gone
}

/// An install on node 4 that names the Raft keys of `ranges`, and range 6 replaced by it.
fn replaced_by(ranges: &[u64]) -> Vec<TraceRecord> {
    let named = ranges.iter().map(|range| raft_span(*range)).collect();
    vec![repaired(4, named), ends(RangeRemovedCause::Replaced, None)]
}

/// Node 4's read of its present run, answered by `range` at `at` to `voters`, and range 6
/// collected on it.
fn collected_on(range: u64, at: u64, voters: &[u64]) -> Vec<TraceRecord> {
    let seq = run_of(4) + 1;
    let answer = answered_with(4, range, seq, Some(at), voters);
    vec![answer, ends(RangeRemovedCause::Ended, Some(seq))]
}

/// Node 4 crashed inside the deletion, and starts with `stated` and a mark of range 6 at never.
fn cut(stated: &[TraceRecord], ranges: &[u64]) -> Vec<TraceRecord> {
    let start = restated_leaving(4, ranges, &[RIGHT]);
    [&[crashed(4)], stated, &[start]].concat()
}

fn ending(before: &[TraceRecord], deed: Vec<TraceRecord>) -> Result<(), String> {
    let start = [waits(), restated(4, &[6])];
    check_14(&[&start, before, &deed].concat())
}

#[test]
fn a_replica_goes_once_its_range_has_ended_and_its_node_needs_it_no_more() {
    let grown = || shows(4, 2, 10, b"a", 5, RangeState::Live);
    let theirs = || shows(4, 9, 5, b"k", 6, RangeState::Live);
    let both = [merged_range(), heir()];
    for (what, before, deed) in [
        (
            "L's own install",
            vec![left(9, Some(7)), merged_range()],
            replaced_by(&[2, 6]),
        ),
        (
            "cut",
            vec![left(9, Some(7)), merged_range()],
            cut(&[grown()], &[2]),
        ),
        ("an heir's install", both.to_vec(), replaced_by(&[9, 6])),
        ("cut", both.to_vec(), cut(&[theirs()], &[9])),
        (
            "L goes with it",
            [vec![left(6, None)], both.to_vec()].concat(),
            replaced_by(&[9, 2, 6]),
        ),
        (
            "cut",
            [vec![left(6, None)], both.to_vec()].concat(),
            cut(&[theirs()], &[9]),
        ),
        (
            "L is past the attempt",
            [vec![left(9, None)], both.to_vec()].concat(),
            replaced_by(&[9, 6]),
        ),
        (
            "an heir's answer",
            both.to_vec(),
            collected_on(9, 6, &[1, 2, 3]),
        ),
        ("cut", both.to_vec(), cut(&[], &[])),
        (
            "a crash before the deletion",
            Vec::new(),
            cut(&[waits()], &[6]),
        ),
    ] {
        assert_eq!(ending(&before, deed), Ok(()), "{what}");
    }
}

#[test]
fn a_replica_stays_while_its_range_lives_or_its_node_needs_it() {
    let lives = "nobody has shown another range";
    let needs = "still needs it for the merge begun at 7";
    let answer = "no leader answered its read";
    let both = [merged_range(), heir()];
    let with = |left: TraceRecord| [vec![left], both.to_vec()].concat();
    let elsewhere = || shows(1, 9, 5, b"p", 6, RangeState::Live);
    let below = || shows(1, 9, 5, b"k", 4, RangeState::Live);
    let previous = || {
        let seq = run_of(4) - 5;
        vec![
            answered_with(4, 9, seq, Some(6), &[1, 2, 3]),
            ends(RangeRemovedCause::Ended, Some(seq)),
        ]
    };
    let mut leased = collected_on(9, 6, &[1, 2, 3]);
    if let TraceEvent::RangeCollectionAnswered { lease, .. } = &mut leased[0].event {
        *lease = true;
    }
    let markless = vec![ends(RangeRemovedCause::Ended, None)];
    for (what, before, deed, word) in [
        (
            "replaced, it lives",
            vec![elsewhere()],
            replaced_by(&[9, 6]),
            lives,
        ),
        ("cut, it lives", vec![elsewhere()], cut(&[], &[]), lives),
        (
            "replaced, not above",
            vec![below()],
            replaced_by(&[9, 6]),
            lives,
        ),
        ("cut, not above", vec![below()], cut(&[], &[]), lives),
        (
            "ended, not above",
            vec![below()],
            collected_on(9, 4, &[1, 2, 3]),
            answer,
        ),
        (
            "L has not begun",
            with(left(6, None)),
            replaced_by(&[9, 6]),
            needs,
        ),
        (
            "L merges",
            with(left(9, Some(7))),
            replaced_by(&[9, 6]),
            needs,
        ),
        (
            "collected, L has not begun",
            with(left(6, None)),
            collected_on(9, 6, &[1, 2, 3]),
            needs,
        ),
        (
            "collected, L merges",
            with(left(9, Some(7))),
            collected_on(9, 6, &[1, 2, 3]),
            needs,
        ),
        (
            "cut, L has not begun",
            both.to_vec(),
            cut(&[left(6, None)], &[2]),
            needs,
        ),
        (
            "cut, L merges",
            both.to_vec(),
            cut(&[left(9, Some(7))], &[2]),
            needs,
        ),
        (
            "no install",
            both.to_vec(),
            vec![ends(RangeRemovedCause::Replaced, None)],
            "no install",
        ),
        (
            "another's install",
            both.to_vec(),
            replaced_by(&[9]),
            "no install",
        ),
        ("the previous run's read", both.to_vec(), previous(), answer),
        (
            "without its first key",
            vec![merged_range(), elsewhere()],
            collected_on(9, 6, &[1, 2, 3]),
            answer,
        ),
        (
            "it names the node",
            both.to_vec(),
            collected_on(9, 6, &[1, 2, 4]),
            answer,
        ),
        ("by a lease", both.to_vec(), leased, answer),
        (
            "no mark",
            both.to_vec(),
            markless,
            "keeps no mark of it at never",
        ),
    ] {
        let said = ending(&before, deed).expect_err(what);
        assert!(said.contains(word), "{what}: {said}");
    }
}

/// Ends of a range that the lists above leave out.
#[test]
fn revm3bb_ends_of_a_range() {
    let ok = |what: &str, before: &[TraceRecord], deed: Vec<TraceRecord>| {
        assert_eq!(ending(before, deed), Ok(()), "{what}");
    };
    let bad = |what: &str, before: &[TraceRecord], deed: Vec<TraceRecord>| {
        assert!(ending(before, deed).is_err(), "{what}");
    };
    let own = || shows(4, 9, 5, b"k", 6, RangeState::Live);
    let merging = [merged_range(), left(7, Some(7))];
    ok("one switch took both", &merging, cut(&[own()], &[9]));
    bad(
        "the left one stays",
        &merging,
        cut(&[left(7, Some(7)), own()], &[2, 9]),
    );
    let lost = record(
        4,
        TraceEvent::RaftRefused {
            server: 4,
            reason: String::new(),
        },
    );
    let start = restated_leaving(4, &[], &[RIGHT]);
    ok("a lost engine", &[], vec![crashed(4), lost, start]);
    let later = [merged_range(), left(12, Some(12))];
    ok("a later attempt", &later, collected_on(2, 5, &[1, 2, 3]));
    bad(
        "it is a voter",
        &[merged_range()],
        collected_on(2, 5, &[1, 2, 4]),
    );
    let mut low = collected_on(2, 5, &[1, 2, 3]);
    for deed in &mut low {
        if let TraceEvent::RangeRemoved {
            kept: Some(kept), ..
        } = &mut deed.event
        {
            kept.excluded_at = 6;
        }
    }
    bad("a mark below never", &[merged_range()], low);
    let mut deletion = replaced_by(&[6]);
    ok("an install", &[merged_range()], deletion.clone());
    if let TraceEvent::SpanInstalled { added, repair, .. } = &mut deletion[0].event {
        added.clear();
        *repair = None;
    }
    bad("a deletion's switch", &[merged_range()], deletion);
}

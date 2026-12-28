//! §8's bound on a stall, on traces written by hand (D-NNN).
//!
//! Range 6 has the voters 1, 2 and 3, and in two of the tests 4 and 5 as well. In two more it has 1, 2 and 4.
//! Each holds a replica of it. Server 3 stands still with its own at 1 s, before the merge at index 21.

use std::time::Duration;

use ananke_raft::core::RaftConfig;

use super::*;

const MERGE: u64 = 21;

fn node(id: u64) -> NodeId {
    NodeId::new(u32::try_from(id).expect("small"))
}

/// Milliseconds past the stall, as milliseconds of the run.
fn after(ms: u64) -> u64 {
    1_000 + ms
}

/// The bound in milliseconds.
fn bound() -> u64 {
    u64::try_from(STALL_BOUND.as_millis()).expect("small")
}

/// The bound of a server that its range has left out.
fn left_out() -> u64 {
    u64::try_from(LEFT_OUT_BOUND.as_millis()).expect("small")
}

fn stands_still(on: u64) -> (u64, u64, TraceEvent) {
    let event = TraceEvent::RangeMergeStalled {
        range: 6,
        right: 7,
        index: MERGE,
    };
    (after(0), on, event)
}

/// What the bound says of the stall of server 3, one of `voters`, and of what follows, each event at so
/// many milliseconds of the run and on so many a node. The run ends at `end` milliseconds.
fn judged(voters: &[u64], events: &[(u64, u64, TraceEvent)], end: u64) -> Result<(), String> {
    let start = (voters.iter()).map(|on| created(*on, 6, b"a", b"z", 5, voters));
    let nothing = TraceEvent::NodeRestarted { node: node(8) };
    let mut events = [&[stands_still(3)][..], events, &[(end, 8, nothing)]].concat();
    events.sort_by_key(|(ms, _, _)| *ms);
    let events = events.into_iter().map(|(ms, on, event)| {
        let mut record = record(on, event);
        record.at = Instant::from_nanos(ms * 1_000_000);
        record
    });
    let records: Vec<TraceRecord> = start.chain(events).collect();
    let said = folded(&records).verdict_of(Fold::StallBound);
    assert_eq!(
        stall_bound(&records).map(|_| ()),
        said,
        "the two ways to ask"
    );
    said
}

/// Nothing is said up to `ms`, and a millisecond later the bound names server 3.
fn late_among(voters: &[u64], events: &[(u64, u64, TraceEvent)], ms: u64, what: &str) {
    assert_eq!(judged(voters, events, ms), Ok(()), "{what}: not yet");
    let said = judged(voters, events, ms + 1).expect_err(what);
    assert!(
        said.starts_with(
            "stall bound: server 3 stands still with range 6 before the merge at index 21"
        ),
        "{what}: {said}"
    );
}

fn never_late_among(voters: &[u64], events: &[(u64, u64, TraceEvent)], what: &str) {
    assert_eq!(judged(voters, events, after(60_000)), Ok(()), "{what}");
}

fn is_late_after(events: &[(u64, u64, TraceEvent)], ms: u64, what: &str) {
    late_among(&[1, 2, 3], events, ms, what);
}

fn is_never_late(events: &[(u64, u64, TraceEvent)], what: &str) {
    never_late_among(&[1, 2, 3], events, what);
}

fn restated(ms: u64, applied: u64) -> (u64, u64, TraceEvent) {
    let mut record = recovered(3, 6, applied);
    record.at = Instant::from_nanos(ms * 1_000_000);
    (ms, 3, record.event)
}

fn cut(ms: u64, from: u64, to: u64) -> (u64, u64, TraceEvent) {
    let (from, to) = (node(from), node(to));
    (ms, 0, TraceEvent::LinkBlocked { from, to })
}

fn healed(ms: u64, from: u64, to: u64) -> (u64, u64, TraceEvent) {
    let (from, to) = (node(from), node(to));
    (ms, 0, TraceEvent::LinkUnblocked { from, to })
}

/// Leader `on` accepts the change of range 6 to `voters`, in its term 4.
fn accepts(ms: u64, on: u64, voters: &[u64]) -> (u64, u64, TraceEvent) {
    let event = TraceEvent::RaftChangeAccepted {
        range: 6,
        voters: voters.to_vec(),
        applied: 30,
        term: 4,
    };
    (ms, on, event)
}

/// Server `on` takes `role` in `term` of `range`.
fn takes(ms: u64, on: u64, range: u64, term: u64, role: &'static str) -> (u64, u64, TraceEvent) {
    let event = TraceEvent::RaftTerm {
        server: on,
        range,
        term,
        role,
        received: None,
    };
    (ms, on, event)
}

/// Range 6 has `voters` from here on, by the word of node 1.
fn moved(ms: u64, voters: &[u64]) -> (u64, u64, TraceEvent) {
    let mut event = stated(1, 6, 30, b"a", b"z", 6).event;
    if let TraceEvent::RangeDescriptor { voters: has, .. } = &mut event {
        *has = voters.to_vec();
    }
    (ms, 1, event)
}

/// Node `on` deletes its replica of `range`.
fn removes(ms: u64, on: u64, range: u64) -> (u64, u64, TraceEvent) {
    let event = TraceEvent::RangeRemoved {
        range,
        generation: 5,
        incarnation: 1,
        cause: ananke_env::RangeRemovedCause::Collected,
        kept: None,
    };
    (ms, on, event)
}

const FIVE: [u64; 5] = [1, 2, 3, 4, 5];
/// The voters once server 3 has lost its place to server 4.
const OUTSIDE: [u64; 3] = [1, 2, 4];

/// Cuts each of `alone` off from the others of the five, both ways, at `ms`.
fn isolated(ms: u64, alone: &[u64]) -> Vec<(u64, u64, TraceEvent)> {
    let links = |on: &u64| FIVE.map(|other| (*on, other));
    let links = (alone.iter().flat_map(links)).filter(|(on, other)| on != other);
    links
        .flat_map(|(on, other)| [cut(ms, on, other), cut(ms, other, on)])
        .collect()
}

fn crashes(ms: u64, on: u64) -> (u64, u64, TraceEvent) {
    (ms, on, TraceEvent::NodeCrashed { node: node(on) })
}

fn starts(ms: u64, on: u64) -> (u64, u64, TraceEvent) {
    (ms, on, TraceEvent::NodeRestarted { node: node(on) })
}

#[test]
fn a_replica_stands_still_at_a_merge_for_no_longer_than_the_bound() {
    is_late_after(&[], after(bound()), "no snapshot comes");
    let there = [restated(after(bound()), MERGE)];
    is_never_late(&there, "a snapshot at the bound");
    let below = [restated(after(500), MERGE - 1)];
    is_late_after(&below, after(bound()), "a snapshot from below the merge");
    let mut twice = stands_still(3);
    twice.0 = after(700);
    is_late_after(&[twice], after(bound()), "it says so twice");
}

#[test]
fn a_removal_and_a_crash_end_a_stall_and_a_start_begins_a_new_one() {
    is_never_late(&[removes(after(900), 3, 6)], "its removal");
    is_late_after(&[removes(after(900), 2, 6)], after(bound()), "another's");
    let other = [removes(after(900), 3, 7)];
    is_late_after(&other, after(bound()), "another range goes from it");
    let installed = |on, range| [(after(900), on, recovered(on, range, MERGE).event)];
    is_late_after(&installed(3, 7), after(bound()), "another range came to it");
    is_late_after(&installed(2, 6), after(bound()), "a snapshot to another");
    let down = [crashes(after(900), 3)];
    is_never_late(&down, "a crash");
    let mut again = stands_still(3);
    again.0 = after(5_000);
    let back = [crashes(after(900), 3), starts(after(4_000), 3), again];
    is_late_after(
        &back,
        after(5_000 + bound()),
        "it stands still after its start",
    );
}

#[test]
fn the_time_of_a_stall_runs_from_when_a_leader_can_reach_the_server() {
    // The leader may be behind any link among the voters and the server.
    for (from, to) in [(1, 3), (3, 2), (1, 2)] {
        let away = [cut(500, from, to), healed(after(9_000), from, to)];
        is_late_after(
            &away,
            after(9_000 + bound()),
            "a link was cut before the stall",
        );
        let away = [cut(after(300), from, to), healed(after(9_000), from, to)];
        is_late_after(&away, after(9_000 + bound()), "a link was cut in the stall");
    }
    let strangers = [cut(after(300), 3, 9), cut(after(400), 8, 9)];
    is_late_after(&strangers, after(bound()), "a link to no voter");
    // One voter of three is down, and server 3 gives no vote, so the range has no leader. The bound
    // names server 3 all the same: a voter that stands still is no excuse. In a run such a voter has
    // lost its store and counts as unable to vote, and then the time stands still.
    let one = [crashes(after(300), 1)];
    is_late_after(&one, after(300 + bound()), "a voter is down");
    let both = [crashes(after(300), 1), crashes(after(350), 2)];
    is_never_late(&both, "no majority of the voters is up");
    let pause = |ms, event| (ms, 3, event);
    let paused = [
        pause(after(300), TraceEvent::NodePaused { node: node(3) }),
        pause(after(9_000), TraceEvent::NodeResumed { node: node(3) }),
    ];
    is_late_after(&paused, after(9_000 + bound()), "the server was paused");
    let groups = vec![vec![node(1), node(2)], vec![node(3)]];
    let split = [(after(300), 0, TraceEvent::PartitionStarted { groups })];
    is_never_late(&split, "the server is on the other side of a partition");
}

/// One of five is cut off from everybody, and leads nobody. The leader of the four others reaches the
/// server. As long as a single way of one link is left, that voter may lead, and the time stands still.
#[test]
fn a_voter_that_is_cut_off_from_everybody_keeps_no_leader_from_the_server() {
    let before = isolated(500, &[1]);
    late_among(&FIVE, &before, after(bound()), "cut off before the stall");
    let away = isolated(after(300), &[1]);
    late_among(&FIVE, &away, after(300 + bound()), "cut off in the stall");
    let groups = vec![vec![node(1)], [2, 3, 4, 5].map(node).to_vec()];
    let split = [(after(300), 0, TraceEvent::PartitionStarted { groups })];
    late_among(&FIVE, &split, after(300 + bound()), "alone in a partition");
    for left in 0..away.len() {
        let mut away = away.clone();
        let (_, _, way) = away.remove(left);
        never_late_among(&FIVE, &away, &format!("all but one way is cut: {way:?}"));
    }
}

/// Who is cut off from everybody counts as gone. Of five, three have to be left.
#[test]
fn voters_that_are_cut_off_from_everybody_are_missing_in_the_majority() {
    let two = isolated(after(300), &[1, 2]);
    late_among(&FIVE, &two, after(300 + bound()), "three of five are left");
    let three = isolated(after(300), &[1, 2, 4]);
    never_late_among(&FIVE, &three, "two of five are left");
    let back = [(4, 3), (3, 4), (4, 5), (5, 4)].map(|(from, to)| healed(after(9_000), from, to));
    let back = [three, back.to_vec()].concat();
    late_among(&FIVE, &back, after(9_000 + bound()), "one is back");
}

/// Two of three voters stand still. They elect nobody, and no fault of the network's is why.
#[test]
fn a_majority_that_stands_still_is_no_excuse() {
    let mut other = stands_still(1);
    other.0 = after(500);
    is_late_after(&[other], after(bound()), "two of three stand still");
}

/// The range has moved from server 3 to server 4, and nobody takes 3 in again. No snapshot comes, and its
/// node has to find out and to delete the replica. That takes longer, and has a bound of its own.
#[test]
fn a_server_that_its_range_has_left_out_goes_within_a_bound_of_its_own() {
    late_among(&OUTSIDE, &[], after(left_out()), "nobody takes it in");
    let goes = [removes(after(left_out()), 3, 6)];
    never_late_among(&OUTSIDE, &goes, "it goes at the bound");
    let away = [moved(after(1_000), &OUTSIDE)];
    is_late_after(&away, after(1_000 + left_out()), "it is moved out");
    let back = [moved(after(9_000), &[1, 2, 3])];
    late_among(&OUTSIDE, &back, after(9_000 + bound()), "it is moved back");
    // The time runs on and stands still as it does for a voter.
    let away = [cut(after(300), 1, 3), healed(after(9_000), 1, 3)];
    late_among(
        &OUTSIDE,
        &away,
        after(9_000 + left_out()),
        "a link was cut in the stall",
    );
    // It is no voter, and one voter of three makes no majority with it.
    let both = [crashes(after(300), 1), crashes(after(350), 2)];
    never_late_among(&OUTSIDE, &both, "one of the voters is up");
}

/// While a leader has a change open that takes server 3 in, it feeds the server, and the shorter bound holds.
#[test]
fn a_change_that_is_open_has_the_server_fed() {
    let takes_in = |ms| accepts(ms, 1, &[1, 2, 3]);
    let soon = after(bound());
    late_among(&OUTSIDE, &[takes_in(500)], soon, "open before the stall");
    let twice = [takes_in(after(3_000)), takes_in(after(4_000))];
    late_among(
        &OUTSIDE,
        &twice,
        after(3_000 + bound()),
        "opened in the stall, and asked for again",
    );
    let of_others = [accepts(500, 1, &[1, 2, 5])];
    late_among(
        &OUTSIDE,
        &of_others,
        after(left_out()),
        "a change of others",
    );
    let mut elsewhere = takes_in(500);
    if let TraceEvent::RaftChangeAccepted { range, .. } = &mut elsewhere.2 {
        *range = 7;
    }
    late_among(&OUTSIDE, &[elsewhere], after(left_out()), "another range's");

    let gives_up = |on| {
        let event = TraceEvent::RaftChangeGivenUp {
            range: 6,
            voters: vec![1, 2, 3],
            silent: 3,
            term: 4,
        };
        (after(1_000), on, event)
    };
    for (end, what) in [
        (gives_up(1), "its leader gives it up"),
        (crashes(after(1_000), 1), "its leader crashes"),
        (
            takes(after(1_000), 1, 6, 5, "follower"),
            "its leader follows",
        ),
        (takes(after(1_000), 2, 6, 5, "leader"), "a later leader"),
    ] {
        let ended = [takes_in(500), end];
        late_among(&OUTSIDE, &ended, after(1_000 + left_out()), what);
    }
    for (no_end, what) in [
        (gives_up(2), "another server's word"),
        (takes(after(1_000), 2, 6, 5, "candidate"), "a candidate"),
        (takes(after(1_000), 2, 6, 3, "leader"), "an earlier leader"),
        (
            takes(after(1_000), 2, 7, 5, "leader"),
            "another range's leader",
        ),
        (
            takes(after(1_000), 1, 7, 5, "follower"),
            "its leader follows another range's",
        ),
    ] {
        late_among(&OUTSIDE, &[takes_in(500), no_end], soon, what);
    }
}

/// A leader has not heard that another one leads in a later term, and accepts a change. That opens
/// none: it feeds nobody, and what the later leader has open stays open.
#[test]
fn a_leader_whose_term_is_over_opens_no_change() {
    let leads = takes(400, 2, 6, 5, "leader");
    let takes_in = [leads.clone(), accepts(500, 1, &[1, 2, 3])];
    late_among(
        &OUTSIDE,
        &takes_in,
        after(left_out()),
        "it takes the server in",
    );
    let mut has_it = accepts(500, 2, &[1, 2, 3]);
    if let TraceEvent::RaftChangeAccepted { term, .. } = &mut has_it.2 {
        *term = 5;
    }
    let of_others = [leads, has_it, accepts(after(1_000), 1, &[1, 2, 5])];
    late_among(&OUTSIDE, &of_others, after(bound()), "it takes another in");
    // Its votes came late, and it began to lead after the later one.
    let late = [
        takes(300, 2, 6, 5, "leader"),
        takes(400, 1, 6, 4, "leader"),
        accepts(500, 1, &[1, 2, 3]),
    ];
    late_among(&OUTSIDE, &late, after(left_out()), "its votes came late");
    // While nobody has led in a later term, its word counts.
    let first = [takes(400, 1, 6, 4, "leader"), accepts(500, 1, &[1, 2, 3])];
    late_among(&OUTSIDE, &first, after(bound()), "nobody leads later");
}

#[test]
fn each_bound_is_the_time_for_a_leader_and_for_what_only_a_leader_can_do() {
    let raft = RaftConfig::default();
    let timeouts = Duration::from_nanos(raft.tick_nanos * raft.election_ticks.1 * 10);
    assert_eq!(STALL_BOUND, 2 * timeouts);
    assert_eq!(LEFT_OUT_BOUND, 11 * timeouts, "a leader, and ten questions");
}

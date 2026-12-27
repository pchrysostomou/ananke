//! §8's bound on a stall, on traces written by hand (D-NNN).
//!
//! Range 6 has the voters 1, 2 and 3, and in two of the tests 4 and 5 as well. Each holds a replica of it.
//! Server 3 stands still with it at 1 s, before the merge at index 21.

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

const FIVE: [u64; 5] = [1, 2, 3, 4, 5];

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
    let removed = TraceEvent::RangeRemoved {
        range: 6,
        generation: 5,
        incarnation: 1,
        cause: ananke_env::RangeRemovedCause::Collected,
        kept: None,
    };
    is_never_late(&[(after(900), 3, removed.clone())], "its removal");
    is_late_after(&[(after(900), 2, removed)], after(bound()), "another's");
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
    // One voter of three is down. The others elect a leader, and that one reaches the server.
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

#[test]
fn the_bound_is_the_time_for_a_leader_and_the_longest_that_an_install_holds_a_core() {
    let raft = RaftConfig::default();
    let timeouts = Duration::from_nanos(raft.tick_nanos * raft.election_ticks.1 * 10);
    assert_eq!(STALL_BOUND, 2 * timeouts);
}

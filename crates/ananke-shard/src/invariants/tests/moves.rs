//! §8's bound on a move, on traces written by hand (D-234).
//!
//! Range 6 has the voters 1, 2 and 3, and each holds a replica of it if a test does not say
//! otherwise. Node 9 is an operator, and moves the range from node 3 to node 4.

use std::time::Duration;

use ananke_env::RebalancePhase::{self, Abandoned, Began, Done};
use ananke_raft::core::RaftConfig;

use super::*;
use crate::movement::PATIENCE;

const OPERATOR: u64 = 9;

fn node(id: u64) -> NodeId {
    NodeId::new(u32::try_from(id).expect("small"))
}

/// The records of `events`, each at so many milliseconds and on so many a node.
fn run(events: impl IntoIterator<Item = (u64, u64, TraceEvent)>) -> Vec<TraceRecord> {
    run_with(&[1, 2, 3], events)
}

/// [`run`] of a range of which only `holders` hold a replica. Its other voters have a placeholder.
fn run_with(
    holders: &[u64],
    events: impl IntoIterator<Item = (u64, u64, TraceEvent)>,
) -> Vec<TraceRecord> {
    let start = [1, 2, 3].map(|on| {
        if holders.contains(&on) {
            created(on, 6, b"a", b"z", 5, &[1, 2, 3])
        } else {
            record(on, TraceEvent::RangeReplicaCreated { range: 6 })
        }
    });
    let events = events.into_iter().map(|(ms, on, event)| {
        let mut record = record(on, event);
        record.at = Instant::from_nanos(ms * 1_000_000);
        record
    });
    start.into_iter().chain(events).collect()
}

fn moved(phase: RebalancePhase) -> TraceEvent {
    TraceEvent::RebalanceMove {
        range: 6,
        from: 3,
        to: 4,
        phase,
    }
}

/// Something that happens to nobody here, so that the run has a record at that time.
fn tick() -> TraceEvent {
    TraceEvent::NodeRestarted { node: node(8) }
}

fn blocked(from: u64, to: u64) -> TraceEvent {
    TraceEvent::LinkBlocked {
        from: node(from),
        to: node(to),
    }
}

fn healed(from: u64, to: u64) -> TraceEvent {
    TraceEvent::LinkUnblocked {
        from: node(from),
        to: node(to),
    }
}

fn bound(records: &[TraceRecord]) -> Result<(), String> {
    folded(records).verdict_of(Fold::MoveBound)
}

/// When a run of a move that nobody ends is first found out, in milliseconds after `events`, or
/// `None` if it is not in an hour.
fn found_out(events: &[(u64, u64, TraceEvent)]) -> Option<u64> {
    found_out_by(bound, &[1, 2, 3], events)
}

/// [`found_out`] by `verdict`, where only `holders` hold a replica.
fn found_out_by(
    verdict: impl Fn(&[TraceRecord]) -> Result<(), String>,
    holders: &[u64],
    events: &[(u64, u64, TraceEvent)],
) -> Option<u64> {
    let last = events.last().expect("an event").0;
    let at = |ms: u64| {
        let mut events = events.to_vec();
        events.push((last + ms, 8, tick()));
        verdict(&run_with(holders, events)).is_err()
    };
    let ms = u64::try_from(MOVE_BOUND.as_millis()).expect("small");
    if !at(3_600_000) {
        return None;
    }
    (0..=ms + 1).find(|&ms| at(ms))
}

const IN_TIME: Option<u64> = Some(4001);

#[test]
fn the_bound_is_the_operators_patience_and_ten_maximum_election_timeouts() {
    let raft = RaftConfig::default();
    let timeouts = Duration::from_nanos(raft.tick_nanos * raft.election_ticks.1 * 10);
    assert_eq!(MOVE_BOUND, PATIENCE + timeouts);
}

/// A move that is said to have ended, either way, within the bound is right, and one that is not
/// is found at the first record past it. A run that ends before that is not judged.
#[test]
fn a_move_is_said_to_have_ended_within_the_bound() {
    let begun = (10, OPERATOR, moved(Began));
    for phase in [Done, Abandoned] {
        let ends = |ms| bound(&run([begun.clone(), (ms, OPERATOR, moved(phase))]));
        assert_eq!(ends(4010), Ok(()));
        let why = ends(4011).expect_err("a word that comes too late");
        assert!(
            why.starts_with("move bound: the operator Some(9) began"),
            "{why}"
        );
        let (took, ended) =
            folded(&run([begun.clone(), (3000, OPERATOR, moved(phase))])).moves_ended();
        assert_eq!((took, ended), (Duration::from_millis(2990), 1));
    }
    assert_eq!(found_out(std::slice::from_ref(&begun)), IN_TIME);
    assert_eq!(bound(&run([begun.clone(), (4010, 8, tick())])), Ok(()));
    // The checker's verdict names it.
    let records = run([begun, (4011, 8, tick())]);
    assert_eq!(folded(&records).verdict(), bound(&records));
}

/// The end of one move ends no other: each that was begun needs its own word, and one from another
/// node counts where the operator of the move says none (Q29).
#[test]
fn each_move_that_was_begun_needs_a_word_of_its_own() {
    let other = |from, to| TraceEvent::RebalanceMove {
        range: 6,
        from,
        to,
        phase: Done,
    };
    let begun = (10, OPERATOR, moved(Began));
    for (word, found) in [
        ((20, OPERATOR, other(3, 5)), Some(3991)),
        ((20, OPERATOR, other(2, 4)), Some(3991)),
        ((20, 7, moved(Done)), None),
    ] {
        assert_eq!(found_out(&[begun.clone(), word.clone()]), found, "{word:?}");
    }
}

/// An operator that begins a move of a range says first how its last one there ended. If it does
/// not, that is found at once, whatever it says later, and whichever move of the range it begins.
#[test]
fn an_operator_says_how_its_move_ended_before_it_begins_another_of_the_range() {
    let begins = |range, to| TraceEvent::RebalanceMove {
        range,
        from: 3,
        to,
        phase: Began,
    };
    let begun = (10, OPERATOR, moved(Began));
    for to in [4, 5] {
        let events = [begun.clone(), (3000, OPERATOR, begins(6, to))];
        assert_eq!(found_out(&events), Some(0), "to node {to}");
        let ends = (3010, OPERATOR, moved(Done));
        let why = bound(&run(events.into_iter().chain([ends.clone(), ends])));
        let why = why.expect_err("its first move has no end");
        let last = "has not said how its move from node 3 to node 4 ended, which it began at ";
        assert!(
            why.starts_with("move bound: ") && why.contains(last),
            "{why}"
        );
    }
    // One that has said it, one with another range's move, and another operator are right to begin.
    let said = [
        begun.clone(),
        (2100, OPERATOR, moved(Abandoned)),
        (3000, OPERATOR, moved(Began)),
        (3010, OPERATOR, moved(Done)),
    ];
    assert_eq!(found_out(&said), None);
    for (on, range) in [(OPERATOR, 7), (7, 6)] {
        let events = [begun.clone(), (3000, on, begins(range, 4))];
        assert_eq!(
            found_out(&events),
            Some(1011),
            "node {on} and range {range}"
        );
    }
}

/// An end belongs to the move that was begun last, the operator's own before another's. What an
/// operator began before its node crashed stays open under the bound until somebody ends it: what
/// runs there now may begin anew, and does not end the first move by that.
#[test]
fn an_end_belongs_to_the_move_that_was_begun_last() {
    let crash = |ms| {
        let node = node(OPERATOR);
        [
            (ms, OPERATOR, TraceEvent::NodeCrashed { node }),
            (ms + 10, OPERATOR, TraceEvent::NodeRestarted { node }),
        ]
    };
    let begun = |ms, on| (ms, on, moved(Began));
    let done = |ms, on| (ms, on, moved(Done));
    let left_open = |events: &[(u64, u64, TraceEvent)], first: u64| {
        let late = (3_600_000, 8, tick());
        let why = bound(&run(events.iter().cloned().chain([late])));
        let why = why.expect_err("one move has no end");
        let at = format!("at {:?}, and", Instant::from_nanos(first * 1_000_000));
        assert!(why.contains(&at), "{at} in {why}");
    };
    let [down, up] = crash(1000);
    let again = [begun(10, OPERATOR), down, up, begun(1100, OPERATOR)];
    left_open(&again, 10);
    let mut ended = again.to_vec();
    ended.push(done(1200, OPERATOR));
    // The first one's time began anew as the node came back, at 1010 ms.
    assert_eq!(found_out(&ended), Some(3811));
    left_open(&ended, 10);
    ended.push(done(1300, OPERATOR));
    assert_eq!(found_out(&ended), None, "and one more word ends the first");

    // Node 7 has begun the same move: its word ends its own, and the first stays open.
    let both = [begun(10, OPERATOR), begun(20, 7)];
    left_open(&[both[0].clone(), both[1].clone(), done(30, 7)], 10);
    left_open(&[both[0].clone(), both[1].clone(), done(30, OPERATOR)], 20);
    // A third node's ends the later one first.
    let third = [both[0].clone(), both[1].clone(), done(30, 5)];
    left_open(&third, 10);
    let ends = third.into_iter().chain([done(40, 5)]);
    assert_eq!(found_out(&ends.collect::<Vec<_>>()), None);
}

/// The time runs from the last fault that came or went at a voter, at the destination or at the
/// operator. Another node's moves nothing.
#[test]
fn the_time_runs_from_the_last_fault_that_touched_the_move() {
    let begun = (10, OPERATOR, moved(Began));
    let down = |id| TraceEvent::NodeCrashed { node: node(id) };
    let up = |id| TraceEvent::NodeRestarted { node: node(id) };
    for id in [1, 2, 3, 4] {
        assert_eq!(
            found_out(&[begun.clone(), (1000, id, down(id))]),
            IN_TIME,
            "node {id}"
        );
    }
    for (id, found) in [(1, IN_TIME), (OPERATOR, IN_TIME), (5, Some(2011))] {
        let events = [begun.clone(), (1000, id, down(id)), (2000, id, up(id))];
        assert_eq!(found_out(&events), found, "node {id}");
    }
    let cut = [
        begun.clone(),
        (1000, 0, blocked(1, 5)),
        (2000, 0, healed(1, 5)),
    ];
    assert_eq!(found_out(&cut), IN_TIME, "a link of node 1's");
    let cut = [begun, (1000, 0, blocked(5, 7)), (2000, 0, healed(5, 7))];
    assert_eq!(found_out(&cut), Some(2011), "a link of nobody's");
}

/// The time stands still while the operator may be unable to reach a leader, and runs again from
/// the end of that. Each case is a fault, and what ends it.
#[test]
fn the_time_stands_still_while_no_leader_can_answer() {
    let link = |from, to| (node(from), node(to));
    let (from, to) = link(1, 2);
    let limited = TraceEvent::LinkLimited {
        from,
        to,
        max_len: 1024,
    };
    let held = TraceEvent::FramesHeld {
        from,
        to,
        frames: 1,
    };
    let down = |id| TraceEvent::NodeCrashed { node: node(id) };
    let up = |id| TraceEvent::NodeRestarted { node: node(id) };
    let begun = (10, OPERATOR, moved(Began));
    let groups = vec![
        vec![node(1), node(4), node(OPERATOR)],
        vec![node(2), node(3)],
    ];
    let split = TraceEvent::PartitionStarted {
        groups: groups.clone(),
    };
    let cases: [(&[TraceEvent], TraceEvent); 10] = [
        (&[split], TraceEvent::PartitionHealed { groups }),
        (&[down(OPERATOR)], up(OPERATOR)),
        (
            &[TraceEvent::NodePaused {
                node: node(OPERATOR),
            }],
            TraceEvent::NodeResumed {
                node: node(OPERATOR),
            },
        ),
        (&[down(1), down(2)], up(1)),
        // Three voters are up of four, and one of the three that the move ends with.
        (&[down(2), down(4)], up(4)),
        (&[blocked(1, 2)], healed(1, 2)),
        (&[blocked(2, OPERATOR)], healed(2, OPERATOR)),
        (&[blocked(OPERATOR, 3)], healed(OPERATOR, 3)),
        (&[limited], TraceEvent::LinkUnlimited { from, to }),
        (
            &[held],
            TraceEvent::FramesReleased {
                from,
                to,
                frames: 1,
            },
        ),
    ];
    for (faults, end) in cases {
        let mut events = vec![begun.clone()];
        events.extend(faults.iter().map(|fault| (1000, 0, fault.clone())));
        assert_eq!(found_out(&events), None, "{faults:?} stand");
        events.push((9000, 0, end.clone()));
        assert_eq!(found_out(&events), IN_TIME, "{faults:?}, and {end:?}");
    }
    // The destination alone keeps no leader from the operator, nor does a voter that is down.
    for fault in [blocked(1, 4), down(4), down(1)] {
        assert_eq!(
            found_out(&[begun.clone(), (1000, 0, fault.clone())]),
            IN_TIME,
            "{fault:?}"
        );
    }
    // A link to a voter that is down is no fault among those that are up.
    let events = [begun, (1000, 0, down(1)), (1000, 0, blocked(1, 2))];
    assert_eq!(found_out(&events), IN_TIME);
}

/// The time stands still, too, while too few can vote. A node whose store was refused has no replica
/// that votes, and one in quarantine votes for nobody until its node removes it. A record of that
/// starts no time anew: a move begun at 10 ms, with the record at 1000 ms, is found 3011 ms later.
#[test]
fn the_time_stands_still_while_too_few_can_vote() {
    const RUNS_ON: Option<u64> = Some(3011);
    let refused = |server| TraceEvent::RaftRefused {
        server,
        reason: "its log has a hole".to_owned(),
    };
    let in_quarantine = |server, range| TraceEvent::RaftReseeded { server, range };
    let silent = |server| in_quarantine(server, 6);
    let down = |id| TraceEvent::NodeCrashed { node: node(id) };
    let cases: [(&[TraceEvent], Option<u64>); 12] = [
        (&[refused(1)], RUNS_ON),
        (&[silent(1)], RUNS_ON),
        (&[silent(1), silent(2)], None),
        (&[refused(1), refused(2)], None),
        (&[refused(1), silent(2)], None),
        (&[silent(1), down(2)], None),
        (&[in_quarantine(1, 7), in_quarantine(2, 7)], RUNS_ON),
        // The voters that the move ends with are 1, 2 and 4.
        (&[silent(2), refused(4)], None),
        (&[silent(2), silent(4)], None),
        (&[silent(3), refused(4)], RUNS_ON),
        // A voter that cannot vote does not lead, so its links are no fault.
        (&[blocked(1, 3)], None),
        (&[silent(3), blocked(1, 3)], IN_TIME),
    ];
    for (records, found) in cases {
        let mut events = vec![(10, OPERATOR, moved(Began))];
        events.extend(records.iter().map(|event| (1000, 0, event.clone())));
        assert_eq!(found_out(&events), found, "{records:?}");
    }

    // The operator's own node has a voter in quarantine, which is one of those that stay.
    let events = [
        (10, 1, moved(Began)),
        (1000, 0, silent(1)),
        (1000, 0, down(4)),
    ];
    assert_eq!(found_out(&events), None);

    // Nor does a replica vote that its node has removed. The time runs again from when enough can
    // vote: the node holds the replica anew, on a new store or after it had removed the last one.
    let gone = TraceEvent::RangeRemoved {
        range: 6,
        generation: 5,
        incarnation: 1,
        cause: ananke_env::RangeRemovedCause::Collected,
        kept: None,
    };
    let made = created(2, 6, b"a", b"z", 5, &[1, 2, 3]).event;
    let recovered = TraceEvent::RaftRecovered {
        server: 2,
        range: 6,
        term: 1,
        applied: 1,
        last_index: 1,
        incarnation: 1,
        state: ananke_env::RecoveredAs::Neither,
    };
    let cases: [(&[TraceEvent], TraceEvent); 4] = [
        (&[refused(2)], made.clone()),
        (&[silent(2), gone.clone()], made.clone()),
        (std::slice::from_ref(&gone), made),
        (std::slice::from_ref(&gone), recovered),
    ];
    for (faults, end) in cases {
        let mut events = vec![(10, OPERATOR, moved(Began)), (1000, 1, silent(1))];
        events.extend(faults.iter().map(|fault| (1000, 2, fault.clone())));
        assert_eq!(found_out(&events), None, "{faults:?} stand");
        events.push((9000, 2, end.clone()));
        assert_eq!(found_out(&events), IN_TIME, "{faults:?}, and {end:?}");
    }
    // On another node, or of another range, the record says nothing of node 2's replica.
    for (on, range) in [(3, 6), (2, 7)] {
        let mut other = gone.clone();
        if let TraceEvent::RangeRemoved { range: of, .. } = &mut other {
            *of = range;
        }
        let events = [(10, OPERATOR, moved(Began)), (1000, on, other)];
        assert_eq!(found_out(&events), RUNS_ON, "node {on} and range {range}");
    }
}

/// A voter that holds a placeholder of the range, or nothing of it, votes for nobody (check 20). Two
/// such voters of three are #220's wedge: nobody leads, and no operator can hear how its move ended.
/// So the time stands still, and it begins at the record with which a second voter holds a replica.
/// Two holders of three are asked from the start. Each case is also read as if a placeholder voted:
/// that this names the move says that nothing else lets it go.
// D-239
#[test]
fn the_time_stands_still_while_too_few_voters_hold_a_replica() {
    let counted = move_bound_counting_placeholders;
    let begun = (10, OPERATOR, moved(Began));
    let alone = std::slice::from_ref(&begun);
    for holders in [&[1][..], &[2], &[3]] {
        assert_eq!(found_out_by(bound, holders, alone), None, "{holders:?}");
        assert_eq!(found_out_by(counted, holders, alone), IN_TIME);
    }
    for holders in [&[1, 2][..], &[1, 3], &[2, 3]] {
        assert_eq!(found_out_by(bound, holders, alone), IN_TIME, "{holders:?}");
    }
    // Node 1 or 2 is given the range, or its start is the first record that says so (D-187). Another
    // node's replica, or one of another range, helps nobody.
    let made = |on, range| {
        (
            9000,
            on,
            created(on, range, b"a", b"z", 5, &[1, 2, 3]).event,
        )
    };
    let recovered = TraceEvent::RaftRecovered {
        server: 2,
        range: 6,
        term: 1,
        applied: 1,
        last_index: 1,
        incarnation: 1,
        state: ananke_env::RecoveredAs::Neither,
    };
    for (given, found) in [
        (made(1, 6), IN_TIME),
        (made(2, 6), IN_TIME),
        ((9000, 2, recovered), IN_TIME),
        (made(5, 6), None),
        (made(2, 7), None),
    ] {
        let events = [begun.clone(), given.clone()];
        assert_eq!(found_out_by(bound, &[3], &events), found, "{given:?}");
    }
    // Of two holders one loses its store, and has a placeholder at most from there.
    let refused = TraceEvent::RaftRefused {
        server: 1,
        reason: "its log has a hole".to_owned(),
    };
    let events = [begun.clone(), (1000, 1, refused)];
    assert_eq!(found_out_by(bound, &[1, 2], &events), None);
    assert_eq!(found_out_by(counted, &[1, 2], &events), Some(3011));
    // One that holds nothing does not lead, so its links are no fault.
    let events = [begun, (1000, 0, blocked(1, 3))];
    assert_eq!(found_out_by(bound, &[1, 2], &events), IN_TIME);
}

/// The node that a move brings the range to is no voter before it has caught up. That it holds
/// nothing yet keeps no leader from the operator, even where one of the voters that stay is silent.
// D-239
#[test]
fn a_destination_that_holds_nothing_yet_keeps_no_leader_from_the_operator() {
    let silent = TraceEvent::RaftReseeded {
        server: 1,
        range: 6,
    };
    let events = [(10, OPERATOR, moved(Began)), (1000, 1, silent)];
    assert_eq!(found_out(&events), Some(3011));
}

/// Once the change is made the destination may lead, and only its word says how the move stands. So
/// the time stands still while the operator cannot hear it, as long as a voter that stays is in
/// contact with it. That it leads is not asked: no node's word about that counts here.
#[test]
fn the_time_stands_still_while_a_destination_that_may_lead_is_not_heard() {
    let down = TraceEvent::NodeCrashed { node: node(4) };
    let silent = TraceEvent::RaftReseeded {
        server: 4,
        range: 6,
    };
    let unheard = blocked(4, OPERATOR);
    let cases: [(&[TraceEvent], Option<u64>); 8] = [
        (std::slice::from_ref(&unheard), None),
        (&[blocked(OPERATOR, 4)], None),
        (&[unheard.clone(), blocked(1, 4)], None),
        (&[unheard.clone(), blocked(4, 1), blocked(3, 4)], None),
        // Node 3 is the one that the range moves away from, so it is none that would follow node 4.
        (&[unheard.clone(), blocked(1, 4), blocked(4, 2)], IN_TIME),
        (&[unheard.clone(), down], IN_TIME),
        (&[unheard.clone(), silent], IN_TIME),
        (&[blocked(1, 4), blocked(2, 4)], IN_TIME),
    ];
    let change = created(4, 6, b"a", b"z", 6, &[1, 2, 4]).event;
    for (faults, found) in cases {
        let mut events = vec![(10, OPERATOR, moved(Began)), (500, 4, change.clone())];
        events.extend(faults.iter().map(|fault| (1000, 0, fault.clone())));
        assert_eq!(found_out(&events), found, "{faults:?}");
    }
    let events = [
        (10, OPERATOR, moved(Began)),
        (500, 4, change),
        (1000, 0, unheard),
        (9000, 0, healed(4, OPERATOR)),
    ];
    assert_eq!(found_out(&events), IN_TIME, "from when it is heard again");
}

/// The simulator's crash of a node that stands still says no word of the pause's end, so the time
/// runs again once the node has started anew.
#[test]
fn a_crash_ends_a_pause() {
    let on = node(OPERATOR);
    let events = [
        (10, OPERATOR, moved(Began)),
        (500, 0, TraceEvent::NodePaused { node: on }),
        (1000, 0, TraceEvent::NodeCrashed { node: on }),
        (9000, 0, TraceEvent::NodeRestarted { node: on }),
    ];
    assert_eq!(found_out(&events), IN_TIME);
}

/// A node that lags traces an old descriptor late. The voters are those of the highest generation:
/// here 1, 2 and 4, and with two of them down no leader is there to ask.
#[test]
fn a_descriptor_that_is_traced_late_names_no_voter() {
    let begun = TraceEvent::RebalanceMove {
        range: 6,
        from: 4,
        to: 5,
        phase: Began,
    };
    let events = [
        (1, 4, created(4, 6, b"a", b"z", 6, &[1, 2, 4]).event),
        (2, 3, created(3, 6, b"a", b"z", 5, &[1, 2, 3]).event),
        (10, OPERATOR, begun),
        (1000, 4, TraceEvent::NodeCrashed { node: node(4) }),
        (1000, 1, TraceEvent::NodeCrashed { node: node(1) }),
    ];
    assert_eq!(found_out(&events), None);
}

/// The rebalancer on [`OPERATOR`] takes office, or its office ends.
fn office(began: bool) -> TraceEvent {
    TraceEvent::RebalancerOffice { term: 3, began }
}

/// The leader of range 6, node 1, takes the change of the move.
fn taken() -> TraceEvent {
    TraceEvent::RaftChangeAccepted {
        range: 6,
        voters: vec![1, 2, 4],
        applied: 9,
        term: 1,
    }
}

fn configured(server: u64, joint: bool) -> TraceEvent {
    let (old, new) = if joint {
        (vec![1, 2, 3], vec![1, 2, 4])
    } else {
        (vec![1, 2, 4], vec![])
    };
    TraceEvent::RaftConfig {
        server,
        range: 6,
        index: if joint { 10 } else { 11 },
        old,
        new,
        joint,
        learners: Vec::new(),
    }
}

/// The commit index of a server of range 6 comes to `index`. The last configuration is entry 11.
fn committed(server: u64, index: u64) -> TraceEvent {
    TraceEvent::RaftCommit {
        server,
        range: 6,
        term: 1,
        index,
    }
}

fn leads(server: u64, term: u64) -> TraceEvent {
    TraceEvent::RaftLeader {
        server,
        range: 6,
        term,
        last_index: 10,
    }
}

fn crashed(id: u64) -> TraceEvent {
    TraceEvent::NodeCrashed { node: node(id) }
}

/// What is said of a rebalancer's move and `events` once the bound is over.
fn said_of(events: &[(u64, u64, TraceEvent)]) -> String {
    let mut events = events.to_vec();
    events.push((60_000, 8, tick()));
    bound(&run(events)).expect_err("nobody said its end")
}

/// A rebalancer in office begins a move, a leader takes it, and the rebalancer's node crashes.
fn left_behind() -> Vec<(u64, u64, TraceEvent)> {
    vec![
        (0, OPERATOR, office(true)),
        (0, OPERATOR, moved(Began)),
        (0, 1, taken()),
        (0, OPERATOR, crashed(OPERATOR)),
    ]
}

/// Nobody is asked for a word on it, but its change has an end within the bound. A server on which it
/// never ends and that says nothing is named.
// D-269
#[test]
fn a_move_that_a_crash_left_behind_is_judged_by_its_change() {
    assert_eq!(found_out(&left_behind()), IN_TIME);
    let said = said_of(&left_behind());
    assert!(said.contains("the change is still in flight"), "{said}");
    let given_up = TraceEvent::RaftChangeGivenUp {
        range: 6,
        voters: vec![1, 2, 4],
        silent: 4,
        term: 1,
    };
    let gone = vec![(9, 2, leads(2, 2))];
    let done = vec![
        (9, 1, configured(1, true)),
        (9, 1, configured(1, false)),
        (9, 1, committed(1, 11)),
    ];
    for end in [done, vec![(9, 1, given_up)], gone] {
        let mut events = left_behind();
        events.extend(end);
        assert_eq!(found_out(&events), None, "{events:?}");
    }
    // The next leader has the joint entry, so the change goes on under it.
    let mut goes_on = left_behind();
    goes_on.extend([(0, 2, configured(2, true)), (0, 2, leads(2, 2))]);
    assert_eq!(found_out(&goes_on), IN_TIME);
}

/// The last configuration ends the change once it is committed, and not before. A leader writes it and
/// says no more, or crashes, and the next one has the joint entry alone: until that one has ended the
/// change it is in flight. A commit counts from a server that has the last configuration, and up to it.
// D-283
#[test]
fn a_move_that_a_crash_left_behind_is_over_when_its_last_configuration_is_committed() {
    let mut written = left_behind();
    written.extend([(0, 1, configured(1, true)), (0, 1, configured(1, false))]);
    assert_eq!(found_out(&written), IN_TIME);
    let said = said_of(&written);
    assert!(said.contains("the change is still in flight"), "{said}");
    // Node 2 has the joint entry, or lost what it had after it; node 1 has the last one, and its commit
    // index is not there yet.
    let short: [&[TraceEvent]; 4] = [
        &[committed(1, 10)],
        &[committed(2, 11)],
        &[configured(2, true), committed(2, 11)],
        &[configured(2, false), configured(2, true), committed(2, 11)],
    ];
    for short in short {
        let mut events = written.clone();
        events.extend(short.iter().map(|event| (0, 2, event.clone())));
        assert_eq!(found_out(&events), IN_TIME, "{short:?}");
    }
    let next = [
        (0, 1, crashed(1)),
        (0, 1, TraceEvent::NodeRestarted { node: node(1) }),
        (0, 2, configured(2, true)),
        (0, 2, leads(2, 2)),
    ];
    let mut never = written.clone();
    never.extend(next);
    assert_eq!(found_out(&never), IN_TIME);
    // The next leader writes it anew and commits it. So does any server that has it.
    never.extend([(9, 2, configured(2, false)), (9, 2, committed(2, 12))]);
    assert_eq!(found_out(&never), None);
    let follows = [(9, 2, configured(2, false)), (9, 2, committed(2, 11))];
    for over in [&[(9, 1, committed(1, 12))][..], &follows] {
        let mut events = written.clone();
        events.extend_from_slice(over);
        assert_eq!(found_out(&events), None, "{over:?}");
    }
    // The rebalancer crashes after the last configuration was written, and before its commit.
    let mut late = left_behind();
    let crash = late.pop().expect("the crash comes last");
    late.extend([
        (0, 1, configured(1, true)),
        (0, 1, configured(1, false)),
        crash,
    ]);
    assert_eq!(found_out(&late), IN_TIME);
    late.insert(5, (0, 1, committed(1, 11)));
    assert_eq!(found_out(&late), None);
}

/// A request that no leader had taken is over with the crash. If a leader takes it after all, its
/// time runs from then on.
// D-269
#[test]
fn a_request_that_a_crash_left_on_its_way_is_judged_once_it_is_taken() {
    let mut events = left_behind();
    let taken = events.remove(2);
    assert_eq!(found_out(&events), None);
    events.push((7_000, 1, taken.2));
    assert_eq!(found_out(&events), IN_TIME);
}

/// A later office of the same node ends aloud, and is asked for no word on what the crash left behind. A
/// request that no leader took is over, and a change is judged by its own end as before.
// D-283
#[test]
fn a_later_office_of_the_node_is_not_asked_about_what_a_crash_left_behind() {
    let again = [
        TraceEvent::NodeRestarted {
            node: node(OPERATOR),
        },
        office(true),
        office(false),
    ];
    let again = again.map(|event| (0, OPERATOR, event));
    let mut on_its_way = left_behind();
    on_its_way.remove(2);
    on_its_way.extend(again.clone());
    assert_eq!(found_out(&on_its_way), None);
    let mut taken = left_behind();
    taken.extend(again);
    assert_eq!(found_out(&taken), IN_TIME);
    let said = said_of(&taken);
    assert!(said.contains("the change is still in flight"), "{said}");
}

/// An office that ends aloud says how its moves ended. Of one that it leaves out it is asked for a
/// word, also if its node crashes later, and whatever became of the change. So is an operator that is
/// no rebalancer.
// D-269
#[test]
fn an_office_that_ended_aloud_and_an_operator_are_asked_for_a_word() {
    let back = |events: &mut Vec<(u64, u64, TraceEvent)>| {
        let restarted = TraceEvent::NodeRestarted {
            node: node(OPERATOR),
        };
        events.extend([
            (0, 1, configured(1, true)),
            (0, 1, configured(1, false)),
            (0, 1, committed(1, 11)),
            (0, OPERATOR, restarted),
        ]);
    };
    let mut crashes = left_behind();
    back(&mut crashes);
    assert_eq!(found_out(&crashes), None);
    let mut aloud = left_behind();
    aloud.insert(3, (0, OPERATOR, office(false)));
    let mut operator = left_behind();
    operator.remove(0);
    for mut asked in [aloud, operator] {
        back(&mut asked);
        assert_eq!(found_out(&asked), IN_TIME, "{asked:?}");
        let said = said_of(&asked);
        assert!(said.contains("move bound: the operator"), "{said}");
    }
}

/// Two of three voters stand on rebuilt stores, so nobody leads and the operator's time stands still. Once they are told
/// that they vote again a leader has to come, and the bound counts from there, as after each fault. A start that says once
/// more what their stores say does not stop it.
// D-316
#[test]
fn the_time_goes_on_once_the_voters_on_rebuilt_stores_are_told_that_they_vote_again() {
    let says = |server| TraceEvent::RaftReseeded { server, range: 6 };
    let told = |server| TraceEvent::RaftVotesAgain {
        server,
        range: 6,
        term: 2,
        last_index: 9,
        restored: false,
    };
    let mut events = vec![
        (10, OPERATOR, moved(Began)),
        (1000, 1, says(1)),
        (1000, 2, says(2)),
    ];
    assert_eq!(found_out(&events), None);
    events.extend([(1500, 1, told(1)), (1500, 2, told(2))]);
    assert_eq!(found_out(&events), IN_TIME);
    events.extend([(1600, 1, says(1)), (1600, 2, says(2))]);
    assert_eq!(found_out(&events), Some(3901));
}

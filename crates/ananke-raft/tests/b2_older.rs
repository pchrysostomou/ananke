//! Point 7: check 13 as this tree has it, asked with the traces of D-216's tests.

use ananke_env::{RangeCause, RangeRemovedCause, RecoveredAs, TraceEvent};

use ananke_raft::invariants;
use ananke_raft::node::SINGLE_GROUP;
use bytes::Bytes;

const A: u64 = SINGLE_GROUP;
const SERVERS: usize = 3;

fn leader(server: u64, range: u64, term: u64) -> TraceEvent {
    TraceEvent::RaftLeader {
        server,
        range,
        term,
        last_index: 0,
    }
}

fn role(server: u64, range: u64, term: u64, role: &'static str) -> TraceEvent {
    TraceEvent::RaftTerm {
        server,
        range,
        term,
        role,
        received: None,
    }
}

fn append(server: u64, range: u64, index: u64, entry_term: u64, hash: u64) -> TraceEvent {
    TraceEvent::RaftAppend {
        server,
        range,
        index,
        entry_term,
        hash,
    }
}

fn truncate(server: u64, range: u64, from_index: u64) -> TraceEvent {
    TraceEvent::RaftTruncate {
        server,
        range,
        from_index,
    }
}

fn created(range: u64, voters: &[u64], floor_index: u64, floor_term: u64) -> TraceEvent {
    TraceEvent::RangeCreated {
        range,
        cause: RangeCause::Bootstrap,
        parent: None,
        start: Bytes::from_static(b""),
        end: Bytes::from_static(b"\xff"),
        generation: 1,
        voters: voters.to_vec(),
        floor_index,
        floor_term,
        incarnation: 2,
    }
}

fn refused(server: u64) -> TraceEvent {
    TraceEvent::RaftRefused {
        server,
        reason: "a table the manifest names is gone".to_owned(),
    }
}

fn joint(server: u64, range: u64, new: &[u64]) -> TraceEvent {
    TraceEvent::RaftConfig {
        server,
        range,
        index: 8,
        old: vec![1, 2, 3],
        new: new.to_vec(),
        joint: true,
        learners: vec![],
    }
}

fn learner_round(range: u64, learner: u64, ticks: u64, caught_up: bool) -> TraceEvent {
    TraceEvent::RaftLearnerRound {
        range,
        learner,
        from_index: 0,
        to_index: 7,
        ticks,
        caught_up,
    }
}

fn accepted(range: u64, voters: &[u64], term: u64) -> TraceEvent {
    TraceEvent::RaftChangeAccepted {
        range,
        voters: voters.to_vec(),
        applied: 0,
        term,
    }
}

fn recovered(server: u64, range: u64, term: u64) -> TraceEvent {
    TraceEvent::RaftRecovered {
        server,
        range,
        term,
        applied: 0,
        last_index: 0,
        incarnation: 2,
        state: RecoveredAs::Neither,
    }
}

fn crashed(node: u32) -> TraceEvent {
    TraceEvent::NodeCrashed {
        node: ananke_env::NodeId::new(node),
    }
}

fn at_incarnation(which: u64, mut event: TraceEvent) -> TraceEvent {
    if let TraceEvent::RangeCreated { incarnation, .. }
    | TraceEvent::RaftRecovered { incarnation, .. } = &mut event
    {
        *incarnation = which;
    }
    event
}

fn heard(server: u64, range: u64, follower: u64, incarnation: u64) -> TraceEvent {
    TraceEvent::RaftProgressReset {
        server,
        range,
        follower,
        incarnation,
    }
}

fn removed(range: u64) -> TraceEvent {
    TraceEvent::RangeRemoved {
        range,
        generation: 1,
        incarnation: 2,
        cause: RangeRemovedCause::Collected,
    }
}

/// The trace of `joined`, before main's check.
fn older(before: &[TraceEvent], since: &[TraceEvent]) -> Result<(), String> {
    let mut events = vec![(1, leader(1, A, 2))];
    events.extend(before.iter().map(|event| (4, event.clone())));
    events.push((1, accepted(A, &[1, 2, 4], 2)));
    events.extend(since.iter().map(|event| {
        let of_the_leader = matches!(event, TraceEvent::RaftProgressReset { .. });
        (if of_the_leader { 1 } else { 4 }, event.clone())
    }));
    events.push((1, learner_round(A, 4, 1, true)));
    events.push((1, joint(1, A, &[1, 2, 4])));
    let mut checker = invariants::Checker::for_membership(SERVERS, 10);
    checker.extend(
        events
            .iter()
            .map(|(node, e)| invariants::Traced::new(Some(*node), e)),
    );
    let whole = checker.verdict();
    assert_eq!(checker.incoming_voters(), whole);
    whole
}

#[test]
fn check_13_counts_what_a_store_held_until_the_leader_hears_a_later_one() {
    let store = |which| {
        vec![
            at_incarnation(which, created(A, &[1, 2, 3], 0, 0)),
            role(4, A, 2, "follower"),
        ]
    };
    let to = |index| vec![append(4, A, index, 2, 0xa0 + index)];
    let lost = || vec![refused(4)];
    let hears = |which| vec![heard(1, A, 4, which)];
    // A crash cuts the end of a store from the trace, and the next start states this one, empty.
    let stated = |which| {
        vec![
            crashed(4),
            truncate(4, A, 1),
            at_incarnation(which, recovered(4, A, 2)),
            role(4, A, 2, "follower"),
        ]
    };
    let gone_on = || vec![role(4, A, 3, "follower"), truncate(4, A, 7)];
    for (what, passes, since) in [
        (
            "the store that held the target is lost, and the leader has not heard of it",
            true,
            vec![store(1), to(7), lost(), store(2)],
        ),
        (
            "the leader has heard the next store, which is empty",
            false,
            vec![store(1), to(7), lost(), store(2), hears(2)],
        ),
        (
            "the leader has heard that there is no store",
            false,
            vec![store(1), to(7), lost(), hears(0)],
        ),
        (
            "it has heard so last, and there is another store by now, which is empty",
            false,
            vec![store(1), to(7), lost(), hears(0), store(2)],
        ),
        (
            "another store by now, which took the target",
            true,
            vec![store(1), to(7), lost(), hears(0), store(2), to(7)],
        ),
        (
            "the answer that there is no store comes late, behind that of the store that is there",
            true,
            vec![store(1), to(7), hears(0)],
        ),
        // The trace is the same if the store was removed, a crash cut its removal from the trace, and
        // the node came back without it. Then the answer is not late, and the check cannot tell.
        (
            "it comes late, and the node of the store is down",
            true,
            vec![store(1), to(7), vec![crashed(4)], hears(0)],
        ),
        (
            "it comes late, and the store that the leader hears after it is lost by then",
            true,
            vec![store(1), to(7), lost(), hears(0), hears(1)],
        ),
        (
            "it comes between the answers of two stores, and the later one was empty",
            false,
            vec![
                store(1),
                to(7),
                lost(),
                store(2),
                hears(2),
                hears(0),
                hears(1),
            ],
        ),
        (
            "the next store's answer comes behind it, and that store is empty",
            false,
            vec![store(1), to(7), lost(), hears(0), store(2), hears(2)],
        ),
        (
            "the next store held the target when the leader heard it",
            true,
            vec![store(1), to(7), lost(), store(2), to(7), hears(2)],
        ),
        (
            "the next store took the target after that",
            true,
            vec![store(1), to(7), lost(), store(2), hears(2), to(7)],
        ),
        (
            "the next store took the target after that, and went on to a later term",
            true,
            vec![
                store(1),
                to(7),
                lost(),
                store(2),
                hears(2),
                to(7),
                gone_on(),
            ],
        ),
        (
            "an answer of the first store comes behind the next one's",
            false,
            vec![store(1), to(7), lost(), store(2), hears(2), hears(1)],
        ),
        // A number is a random draw, so which store came later is not in it.
        (
            "the later store has the lower number, and it is empty",
            false,
            vec![store(9), to(7), lost(), store(2), hears(2)],
        ),
        (
            "the later store has the lower number, and an answer of the first one comes behind it",
            false,
            vec![store(9), to(7), lost(), store(2), hears(2), hears(9)],
        ),
        (
            "the later store has the lower number, and took the target",
            true,
            vec![store(9), to(7), lost(), store(2), to(7), hears(2)],
        ),
        (
            "the store that the leader has heard held the target, and is lost since",
            true,
            vec![
                store(1),
                lost(),
                store(2),
                to(7),
                lost(),
                store(3),
                hears(2),
            ],
        ),
        (
            "the store that the leader has heard is lost since, and only the one before it held \
             the target",
            false,
            vec![
                store(1),
                to(7),
                lost(),
                store(2),
                lost(),
                store(3),
                hears(2),
            ],
        ),
        (
            "an answer of the first store says nothing against the second",
            true,
            vec![
                store(1),
                lost(),
                store(2),
                to(7),
                lost(),
                store(3),
                hears(1),
            ],
        ),
        (
            "an answer of the first store comes while the node of the second is down",
            true,
            vec![
                store(1),
                lost(),
                store(2),
                to(7),
                vec![crashed(4)],
                hears(1),
            ],
        ),
        (
            "the node refused another store before it had named it, and the first one's answer \
             comes late",
            true,
            vec![store(1), to(7), lost(), lost(), store(2), hears(1)],
        ),
        (
            "a crash cut the loss of the first store from the trace, and the leader has heard the \
             next one",
            false,
            vec![store(1), to(7), stated(2), hears(2)],
        ),
        (
            "a crash cut the loss of the first store from the trace, and its answer comes late",
            true,
            vec![store(1), to(7), stated(2), hears(1)],
        ),
    ] {
        let verdict = older(&[], &since.concat());
        println!(
            "B2 of the 24 | older {} | now {} | {what}",
            if verdict.is_ok() { "passes" } else { "FAILS " },
            if passes { "passes" } else { "FAILS " }
        );
    }
}

#[test]
fn b2_the_older_check_and_the_two_kinds_of_run() {
    let store = |which| {
        vec![
            at_incarnation(which, created(A, &[1, 2, 3], 0, 0)),
            role(4, A, 2, "follower"),
        ]
    };
    let to = |index| vec![append(4, A, index, 2, 0xa0 + index)];
    let lost = || vec![refused(4)];
    let hears = |which| vec![heard(1, A, 4, which)];
    let started = || {
        vec![TraceEvent::RangesRestated {
            ranges: vec![],
            run: 1,
        }]
    };
    let short = "before the learner's log reached its round target 7";
    for (what, passes, before, since) in [
        (
            "control: the store that is there holds the target",
            true,
            vec![],
            vec![store(1), to(7)],
        ),
        (
            "control: the store that is there is empty",
            false,
            vec![],
            vec![store(1)],
        ),
        (
            "control: D-196, the first store went before the change",
            false,
            vec![store(1), to(7), lost()],
            vec![store(2)],
        ),
        (
            "KIND 1: the leader's first answer is the new store's, and then one of the lost store comes",
            false,
            vec![],
            vec![store(1), to(7), lost(), store(2), hears(1)],
        ),
        (
            "KIND 1, a crash cut the loss, and the start states the new store",
            false,
            vec![],
            vec![
                store(1),
                to(7),
                vec![
                    crashed(4),
                    truncate(4, A, 1),
                    at_incarnation(2, recovered(4, A, 2)),
                    role(4, A, 2, "follower"),
                ],
                hears(1),
            ],
        ),
        (
            "KIND 2: a crash cut the removal, and the leader hears that there is no store",
            true,
            vec![],
            vec![store(1), to(7), vec![crashed(4)], hears(0)],
        ),
        (
            "KIND 2, and the node has started without the replica",
            true,
            vec![],
            vec![store(1), to(7), vec![crashed(4)], started(), hears(0)],
        ),
        (
            "KIND 2 without the crash: the trace has the removal",
            true,
            vec![],
            vec![
                store(1),
                to(7),
                vec![at_incarnation(1, removed(A))],
                hears(0),
            ],
        ),
        (
            "KIND 2, and then another store is made, which is empty",
            false,
            vec![],
            vec![
                store(1),
                to(7),
                vec![crashed(4)],
                started(),
                hears(0),
                store(2),
            ],
        ),
    ] {
        let verdict = older(&before.concat(), &since.concat());
        println!(
            "B2 older | {} | {what}",
            if verdict.is_ok() { "passes" } else { "FAILS " }
        );
        match verdict {
            Ok(()) => assert!(passes, "{what}: passed"),
            Err(why) => assert!(!passes && why.ends_with(short), "{what}: {why}"),
        }
    }
}

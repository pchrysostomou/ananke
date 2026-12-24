//! A second verifier's traces for check 13: a leader that ends a round on the answer of a store
//! that was gone before the change began, beside the true answers of a store that went later.

use ananke_env::{NodeId, RangeCause, RangeRemovedCause, RecoveredAs, TraceEvent};
use ananke_raft::invariants::{Checker, Traced};
use ananke_raft::node::SINGLE_GROUP as A;
use bytes::Bytes;

fn term(term: u64) -> (u64, TraceEvent) {
    let event = TraceEvent::RaftTerm {
        server: 4,
        range: A,
        term,
        role: "follower",
        received: None,
    };
    (4, event)
}

fn entry(index: u64) -> (u64, TraceEvent) {
    let event = TraceEvent::RaftAppend {
        server: 4,
        range: A,
        index,
        entry_term: 1,
        hash: 0xa0 + index,
    };
    (4, event)
}

fn cut(from_index: u64) -> (u64, TraceEvent) {
    let event = TraceEvent::RaftTruncate {
        server: 4,
        range: A,
        from_index,
    };
    (4, event)
}

fn crashed(node: u32) -> (u64, TraceEvent) {
    let event = TraceEvent::NodeCrashed {
        node: NodeId::new(node),
    };
    (u64::from(node), event)
}

fn refused(node: u64) -> (u64, TraceEvent) {
    let event = TraceEvent::RaftRefused {
        server: node,
        reason: "a table the manifest names is gone".to_owned(),
    };
    (node, event)
}

fn created(node: u64, floor_index: u64) -> (u64, TraceEvent) {
    let event = TraceEvent::RangeCreated {
        range: A,
        cause: RangeCause::Snapshot,
        parent: None,
        start: Bytes::from_static(b""),
        end: Bytes::from_static(b"\xff"),
        generation: 1,
        voters: vec![1, 2, 3],
        floor_index,
        floor_term: u64::from(floor_index > 0),
        incarnation: 2,
    };
    (node, event)
}

fn recovered(term: u64) -> (u64, TraceEvent) {
    let event = TraceEvent::RaftRecovered {
        server: 4,
        range: A,
        term,
        applied: 0,
        last_index: 0,
        incarnation: 2,
        state: RecoveredAs::Neither,
    };
    (4, event)
}

fn installed(last_index: u64) -> (u64, TraceEvent) {
    let event = TraceEvent::RaftSnapshot {
        server: 4,
        range: A,
        last_index,
        last_term: 1,
        taken: false,
    };
    (4, event)
}

fn removed(node: u64) -> (u64, TraceEvent) {
    let event = TraceEvent::RangeRemoved {
        range: A,
        generation: 1,
        incarnation: 1,
        cause: RangeRemovedCause::Collected,
    };
    (node, event)
}

/// Leader 1 of term 2 takes on the change that adds 4, or is asked for it again.
fn accepted() -> (u64, TraceEvent) {
    let event = TraceEvent::RaftChangeAccepted {
        range: A,
        voters: vec![1, 2, 4],
        applied: 6,
        term: 2,
    };
    (1, event)
}

/// Check 13 on leader 1's joint entry of term 2, after a round of learner 4 to index 7.
fn joined_after(before: &[(u64, TraceEvent)]) -> Result<(), String> {
    let mut events = vec![(
        1,
        TraceEvent::RaftLeader {
            server: 1,
            range: A,
            term: 2,
            last_index: 0,
        },
    )];
    events.extend_from_slice(before);
    events.push((
        1,
        TraceEvent::RaftLearnerRound {
            range: A,
            learner: 4,
            from_index: 0,
            to_index: 7,
            ticks: 1,
            caught_up: true,
        },
    ));
    events.push((
        1,
        TraceEvent::RaftConfig {
            server: 1,
            range: A,
            index: 8,
            old: vec![1, 2, 3],
            new: vec![1, 2, 4],
            joint: true,
            learners: vec![],
        },
    ));
    let mut checker = Checker::for_membership(3, 10);
    checker.extend(events.iter().map(|(on, e)| Traced::new(Some(*on), e)));
    checker.incoming_voters()
}

/// The store that answered was gone before the change began, and the one that is there, if any,
/// is short of the target.
fn untrue() -> Vec<(&'static str, Vec<(u64, TraceEvent)>)> {
    vec![
        (
            "removed before the change, another one empty at the leader's term",
            vec![
                term(2),
                entry(7),
                removed(4),
                accepted(),
                created(4, 0),
                recovered(2),
                term(2),
            ],
        ),
        (
            "removed before the change, another one from a snapshot at 5",
            vec![
                term(2),
                entry(7),
                removed(4),
                accepted(),
                created(4, 5),
                recovered(2),
                term(2),
            ],
        ),
        (
            "removed before the change, another one that no term was traced of",
            vec![term(2), entry(7), removed(4), accepted(), created(4, 0)],
        ),
        (
            "removed and made again before the change",
            vec![
                term(2),
                entry(7),
                removed(4),
                created(4, 0),
                recovered(2),
                term(2),
                accepted(),
            ],
        ),
        (
            "refused before the change, another one empty",
            vec![
                term(2),
                entry(7),
                refused(4),
                accepted(),
                created(4, 0),
                recovered(2),
                term(2),
            ],
        ),
        (
            "a crash cut the removal from the trace, before the change",
            vec![
                term(2),
                entry(7),
                crashed(4),
                accepted(),
                created(4, 0),
                recovered(2),
                term(2),
            ],
        ),
        (
            "removed before the change, and nothing there since",
            vec![term(2), entry(7), removed(4), accepted()],
        ),
    ]
}

/// The store that answered was there after the change began. The leader knows no better.
fn true_answers() -> Vec<(&'static str, Vec<(u64, TraceEvent)>)> {
    vec![
        (
            "removed after its answer, another one empty at a later term",
            vec![
                term(2),
                accepted(),
                entry(7),
                removed(4),
                created(4, 0),
                recovered(3),
                term(3),
            ],
        ),
        (
            "removed after its answer, another one empty at the leader's term",
            vec![
                term(2),
                accepted(),
                entry(7),
                removed(4),
                created(4, 0),
                recovered(2),
                term(2),
            ],
        ),
        (
            "removed after its answer, and the change asked for again",
            vec![
                term(2),
                accepted(),
                entry(7),
                removed(4),
                accepted(),
                created(4, 0),
                recovered(3),
            ],
        ),
        (
            "refused after its answer",
            vec![
                term(2),
                accepted(),
                entry(7),
                refused(4),
                created(4, 0),
                recovered(3),
                term(3),
            ],
        ),
        (
            "a crash cut the removal from the trace, after the answer",
            vec![
                term(2),
                accepted(),
                entry(7),
                crashed(4),
                created(4, 0),
                recovered(3),
                term(3),
            ],
        ),
        (
            "gone on to a later term, and cut there",
            vec![term(2), accepted(), entry(7), term(3), cut(5)],
        ),
        (
            "a snapshot that reached the target, then a later term",
            vec![term(2), accepted(), installed(7), term(3)],
        ),
    ]
}

#[test]
fn an_answer_from_before_the_change_is_named() {
    let mut passed = 0;
    for (what, trace) in untrue() {
        let verdict = joined_after(&trace);
        println!("TRACE untrue, {what}: {verdict:?}");
        passed += usize::from(verdict.is_ok());
    }
    assert_eq!(
        passed, 0,
        "check 13 passes {passed} joint entries on an answer from before"
    );
}

#[test]
fn a_true_answer_is_not_blamed() {
    let mut failed = 0;
    for (what, trace) in true_answers() {
        let verdict = joined_after(&trace);
        println!("TRACE true, {what}: {verdict:?}");
        failed += usize::from(verdict.is_err());
    }
    assert_eq!(
        failed, 0,
        "check 13 blames {failed} joint entries on a true answer"
    );
}

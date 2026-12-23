//! A verifier's traces for the lines of check 13 that say whose crash, whose refusal and whose
//! creation, and for the floor in how far a log reached.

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

#[test]
fn line_another_nodes_crash_is_not_the_learners() {
    let trace = [term(2), entry(6), crashed(3), entry(7), term(3), cut(7)];
    assert_eq!(joined_after(&trace), Ok(()));
}

#[test]
fn line_another_nodes_refusal_is_not_the_learners() {
    let trace = [term(2), entry(6), refused(3), entry(7), term(3), cut(7)];
    assert_eq!(joined_after(&trace), Ok(()));
}

#[test]
fn line_a_snapshots_floor_is_as_far_as_the_log_reached() {
    assert_eq!(joined_after(&[term(2), installed(7), term(3)]), Ok(()));
}

#[test]
fn line_another_nodes_creation_is_not_the_learners() {
    let trace = [term(2), entry(7), created(5, 0), term(3), cut(7)];
    assert_eq!(joined_after(&trace), Ok(()));
}

#[test]
fn line_a_refusal_reads_the_log_of_the_first_crash() {
    let trace = [
        term(2),
        entry(7),
        crashed(4),
        cut(7),
        crashed(4),
        refused(4),
        created(4, 0),
        recovered(3),
        term(3),
    ];
    assert_eq!(joined_after(&trace), Ok(()));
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

/// Learner 4 holds the target under leader 1's term 2 and answers. Its replica is removed, and
/// the leader of term 3 makes another one, whose log begins after `floor`. Then the answer
/// arrives.
fn made_again_from(floor: u64) -> Result<(), String> {
    joined_after(&[
        term(2),
        entry(7),
        removed(4),
        created(4, floor),
        recovered(3),
        term(3),
    ])
}

#[test]
fn line_removed_after_its_answer_and_made_again_past_the_target() {
    assert_eq!(made_again_from(9), Ok(()));
}

#[test]
fn line_removed_after_its_answer_and_made_again_short_of_the_target() {
    assert_eq!(made_again_from(0), Ok(()));
}

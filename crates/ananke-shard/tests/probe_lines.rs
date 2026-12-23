//! A verifier's traces for the lines of checks 21 and 24 that say whose creation, whose
//! recovery and whose removal.

use ananke_env::sim::TraceRecord;
use ananke_env::{
    Instant, NodeId, RangeCause, RangeRemovedCause, RangeState, RecoveredAs, TraceEvent,
};
use ananke_raft::apply::user_key;
use ananke_raft::store::KeyPrefix;
use ananke_shard::invariants::{Fold, folded};

fn on(node: u64, event: TraceEvent) -> TraceRecord {
    TraceRecord {
        at: Instant::from_nanos(1),
        decided: Instant::from_nanos(1),
        node: Some(NodeId::new(u32::try_from(node).expect("small"))),
        event,
    }
}

fn removes(node: u64, range: u64, incarnation: u64) -> TraceRecord {
    let event = TraceEvent::RangeRemoved {
        range,
        generation: 4,
        incarnation,
        cause: RangeRemovedCause::Collected,
    };
    on(node, event)
}

fn creates(node: u64, range: u64, incarnation: u64) -> TraceRecord {
    let event = TraceEvent::RangeCreated {
        range,
        cause: RangeCause::Snapshot,
        parent: None,
        start: user_key(b"a"),
        end: user_key(b"z"),
        generation: 5,
        voters: vec![1, 2, 4],
        floor_index: 0,
        floor_term: 0,
        incarnation,
    };
    on(node, event)
}

fn recovers(node: u64, range: u64, incarnation: u64) -> TraceRecord {
    let event = TraceEvent::RaftRecovered {
        server: node,
        range,
        term: 2,
        applied: 12,
        last_index: 12,
        incarnation,
        state: RecoveredAs::Neither,
    };
    on(node, event)
}

fn states(node: u64, range: u64) -> TraceRecord {
    let event = TraceEvent::RangeDescriptor {
        range,
        index: 12,
        applied: 12,
        start: user_key(b"a"),
        end: user_key(b"z"),
        generation: 5,
        voters: vec![1, 2, 3],
        state: RangeState::Live,
    };
    on(node, event)
}

fn crashed(node: u64) -> TraceRecord {
    let event = TraceEvent::NodeCrashed {
        node: NodeId::new(u32::try_from(node).expect("small")),
    };
    on(node, event)
}

/// Node 4 removes range 6, `between` happens elsewhere, and node 4's next start states the
/// range's descriptor.
fn restated_after(between: TraceRecord) -> Result<(), String> {
    let records = [
        recovers(4, 6, 9),
        removes(4, 6, 9),
        between,
        crashed(4),
        states(4, 6),
    ];
    folded(&records).verdict_of(Fold::RemovalDurability)
}

#[test]
fn line_another_nodes_creation_says_nothing_of_this_ones_replica() {
    assert!(restated_after(creates(3, 6, 10)).is_err());
}

#[test]
fn line_another_ranges_creation_says_nothing_of_this_ones_replica() {
    assert!(restated_after(creates(4, 7, 10)).is_err());
}

#[test]
fn line_another_nodes_recovery_says_nothing_of_this_ones_replica() {
    assert!(restated_after(recovers(3, 6, 10)).is_err());
}

#[test]
fn line_another_nodes_replica_at_the_same_incarnation_ends_no_removal() {
    let records = [
        removes(4, 6, 1),
        creates(3, 6, 1),
        crashed(4),
        recovers(4, 6, 1),
    ];
    let verdict = folded(&records).verdict_of(Fold::RemovalDurability);
    assert!(verdict.is_err());
}

#[test]
fn line_another_nodes_removal_ends_no_install_of_this_one() {
    let span = KeyPrefix::group(6).span();
    let switches = |node| {
        let event = TraceEvent::SpanInstalled {
            manifest: 9,
            spans: vec![(span.start.clone(), span.end.clone())],
            seq: 9,
            removed: Vec::new(),
            rewritten: Vec::new(),
            added: Vec::new(),
            repair: None,
        };
        on(node, event)
    };
    let snapshot = |node, taken| {
        let event = TraceEvent::RaftSnapshot {
            server: node,
            range: 6,
            last_index: 5,
            last_term: 1,
            taken,
        };
        on(node, event)
    };
    let reads = |node, user_keys, user_digest| {
        let event = TraceEvent::RaftSnapshotState {
            server: node,
            range: 6,
            last_index: 5,
            last_term: 1,
            applied: 5,
            user_keys,
            user_digest,
            log_keys: 0,
        };
        on(node, event)
    };
    // Node 1's take is read beside an install on node 1, so it is no witness of what node 4's
    // install has to hold.
    let mut records = vec![
        switches(1),
        removes(2, 6, 1),
        snapshot(1, true),
        reads(1, 9, 99),
        switches(4),
        reads(4, 3, 30),
        snapshot(4, false),
        crashed(8),
    ];
    for (ms, record) in (1..).zip(&mut records) {
        record.at = Instant::from_nanos(ms * 1_000_000);
        record.decided = record.at;
    }
    let verdict = folded(&records).verdict_of(Fold::InstalledState);
    assert_eq!(verdict, Ok(()));
}

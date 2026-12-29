//! The clause on what a node does once its replica has gone (`invariants/after_removal.rs`), on lists
//! written by hand and on drawn ones. Each verdict is compared with that of the plain form.
// D-287

use ananke_env::{RangeRemovedCause, RecoveredAs};

use super::*;

/// The records in this order, one each nanosecond from 1 on, and each decided as it was traced.
fn in_order(records: &[TraceRecord]) -> Vec<TraceRecord> {
    let at = |(at, record): (u64, &TraceRecord)| TraceRecord {
        at: Instant::from_nanos(at),
        decided: Instant::from_nanos(at),
        ..record.clone()
    };
    (1..).zip(records).map(at).collect()
}

/// `record`, decided at `nanos`.
fn decided(record: &TraceRecord, nanos: u64) -> TraceRecord {
    TraceRecord {
        decided: Instant::from_nanos(nanos),
        ..record.clone()
    }
}

/// The clause's verdict on `records`. Its plain form names the same record.
fn verdict(records: &[TraceRecord]) -> Result<(), String> {
    let mut fold = AfterRemoval::default();
    let wrong = fold.first_wrong(records);
    assert_eq!(wrong, served_plainly(records), "{records:#?}");
    fold.verdict()
}

fn installed(node: u64, range: u64, taken: bool) -> TraceRecord {
    let event = TraceEvent::RaftSnapshot {
        server: node,
        range,
        last_index: 4,
        last_term: 1,
        taken,
    };
    record(node, event)
}

fn made(node: u64, range: u64) -> TraceRecord {
    created(node, range, b"a", b"z", 1, &[1, 2, 3])
}

fn gone(node: u64, range: u64, cause: RangeRemovedCause) -> TraceRecord {
    let event = TraceEvent::RangeRemoved {
        range,
        generation: 1,
        incarnation: 9,
        cause,
        kept: None,
    };
    record(node, event)
}

/// An apply of range 5 on node 1, and a read of it there.
fn served() -> [TraceRecord; 2] {
    [
        applied(1, 5, 7, b"k", ApplyEffect::Applied),
        read(1, 5, b"k", 7),
    ]
}

/// Each way out against each way in: what the node does before the one and after the other is right, and what
/// it does in between is not. Neither the replica of another node nor one of another range changes that.
#[test]
fn a_node_does_nothing_for_a_range_between_two_replicas_of_it() {
    use RangeRemovedCause::{Collected, Ended, Merged, Replaced};
    let mut ends = [Merged, Collected, Replaced, Ended]
        .map(|cause| gone(1, 5, cause))
        .to_vec();
    ends.extend([restated(1, &[6]), refused(1)]);
    let begins = [
        made(1, 5),
        installed(1, 5, false),
        recovered(1, 5, 7),
        restated(1, &[5, 6]),
    ];
    for end in &ends {
        for begin in &begins {
            for did in served() {
                let beside = [made(2, 5), made(1, 6)];
                let [other, same] = beside;
                let right = [
                    made(1, 5),
                    did.clone(),
                    end.clone(),
                    begin.clone(),
                    did.clone(),
                ];
                assert_eq!(verdict(&in_order(&right)), Ok(()));
                let wrong = [
                    made(1, 5),
                    end.clone(),
                    other,
                    same,
                    did.clone(),
                    begin.clone(),
                ];
                let said = verdict(&in_order(&wrong)).expect_err("it had none");
                let since = format!("no replica of it since {:?}: ", Instant::from_nanos(2));
                assert!(said.contains(&since), "{said}");
            }
        }
    }
}

/// A replica that a start recovers as `state` says.
fn recovered_as(node: u64, range: u64, state: RecoveredAs) -> TraceRecord {
    let mut record = recovered(node, range, 0);
    if let TraceEvent::RaftRecovered { state: own, .. } = &mut record.event {
        *own = state;
    }
    record
}

fn crashed(node: u64) -> TraceRecord {
    let own = NodeId::new(u32::try_from(node).expect("small"));
    record(node, TraceEvent::NodeCrashed { node: own })
}

/// A start that recovers a replica whose store was given up has it, though it does not name it: that one has no
/// descriptor. What the node recovered before it crashed, or before its store was refused, does not count, nor
/// does what another node recovers, or this one of another range. An ordinary replica does not count either.
#[test]
fn a_start_has_a_replica_given_up_that_it_recovers_and_does_not_name() {
    use RecoveredAs::{Neither, Quarantined, Refused};
    for did in served() {
        for before in [crashed(1), refused(1)] {
            for state in [Refused, Quarantined] {
                let start = [recovered_as(1, 5, state), restated(1, &[6]), did.clone()];
                let right = [&[made(1, 5), before.clone()], &start[..]].concat();
                assert_eq!(verdict(&in_order(&right)), Ok(()));
            }
            for (node, range, state) in [(2, 5, Refused), (1, 6, Refused), (1, 5, Neither)] {
                let wrong = [
                    made(1, 5),
                    recovered_as(1, 5, Refused),
                    before.clone(),
                    recovered_as(node, range, state),
                    restated(1, &[6]),
                    did.clone(),
                ];
                verdict(&in_order(&wrong)).expect_err("this start has none");
            }
        }
    }
}

/// A right start recovers a range once. Of one that recovered it twice, both forms take the last word.
#[test]
fn the_last_recovery_of_a_range_at_a_start_counts() {
    use RecoveredAs::{Neither, Refused};
    for did in served() {
        let start = |first, second| {
            let words = [recovered_as(1, 5, first), recovered_as(1, 5, second)];
            let around = ([made(1, 5), crashed(1)], [restated(1, &[6]), did.clone()]);
            verdict(&in_order(&[around.0, words, around.1].concat()))
        };
        assert_eq!(start(Neither, Refused), Ok(()));
        start(Refused, Neither).expect_err("the start ends it");
    }
}

/// A replica that was removed and is there again after a crash: the start recovers it as an ordinary one, and does
/// not name it. What the node does with it is wrong.
#[test]
fn a_removed_replica_that_a_start_brings_back_serves_nothing() {
    for did in served() {
        let back = [
            made(1, 5),
            removed(1, 5),
            crashed(1),
            recovered(1, 5, 7),
            restated(1, &[6]),
            did.clone(),
        ];
        verdict(&in_order(&back)).expect_err("it had gone");
    }
}

/// A placeholder has no state, and a snapshot that is taken makes none. A crash alone ends no replica.
#[test]
fn nothing_else_begins_or_ends_a_replica() {
    let crash = crashed(1);
    let placeholder = record(1, TraceEvent::RangeReplicaCreated { range: 5 });
    for did in served() {
        for not_one in [placeholder.clone(), installed(1, 5, true), crash.clone()] {
            let lost = [made(1, 5), removed(1, 5), not_one, did.clone()];
            verdict(&in_order(&lost)).expect_err("it had none");
        }
        let there = [made(1, 5), crash.clone(), did.clone()];
        assert_eq!(verdict(&in_order(&there)), Ok(()));
        assert_eq!(verdict(&in_order(std::slice::from_ref(&did))), Ok(()));
    }
}

/// An apply counts by the moment at which it was decided. It can stand behind the removal, or behind the next
/// replica. The replica goes at 3 and at 7, and there is one again from 5 and from 9.
#[test]
fn an_apply_counts_by_the_moment_at_which_it_was_decided() {
    let (own, beside) = (made(1, 5), made(2, 5));
    let life = [own.clone(), own.clone(), removed(1, 5), beside];
    let mut records = [life.clone(), life].concat();
    records.extend([own.clone(), own]);
    records.push(applied(1, 5, 7, b"k", ApplyEffect::Applied));
    let mut records = in_order(&records);
    let last = records.len() - 1;
    for when in 1..=11 {
        records[last] = decided(&records[last], when);
        let right = when != 4 && when != 8;
        assert_eq!(verdict(&records).is_ok(), right, "decided at {when}");
    }
}

/// Lists that are drawn: the fold says of each what the plain form says, and both answers are frequent.
#[test]
fn both_forms_of_the_clause_agree_on_drawn_lists() {
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let mut draw = |below: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % below
    };
    let mut wrong = 0;
    for _ in 0..4_000 {
        let mut records = Vec::new();
        for _ in 0..14 {
            let (node, range) = (1 + draw(2), 5 + draw(2));
            records.push(match draw(10) {
                0 => made(node, range),
                1 => installed(node, range, false),
                2 if draw(2) == 0 => recovered(node, range, 7),
                2 => recovered_as(node, range, RecoveredAs::Refused),
                3 => restated(node, &[range]),
                4 => refused(node),
                5 | 6 => removed(node, range),
                7 => applied(node, range, 7, b"k", ApplyEffect::Applied),
                8 => crashed(node),
                _ => read(node, range, b"k", 7),
            });
        }
        let mut records = in_order(&records);
        for record in &mut records {
            let at = record.at.as_nanos();
            *record = decided(record, at - draw(4).min(at - 1));
        }
        wrong += usize::from(verdict(&records).is_err());
    }
    assert!((800..3_200).contains(&wrong), "{wrong} of 4000 are wrong");
}

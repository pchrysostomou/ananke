//! The clause on what a node does once its replica has gone (`invariants/after_removal.rs`), on lists
//! written by hand and on drawn ones. Each verdict is compared with the sentence read on the whole list.
// D-NNN

use ananke_env::RangeRemovedCause;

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

/// The sentence: the first record that says that a node applied an entry or served a read of a range of which it
/// had no replica when that was decided. It had none if the last word on that before was an end.
fn plain(records: &[TraceRecord]) -> Option<usize> {
    let without = |at: usize| {
        let record = &records[at];
        let (TraceEvent::RaftApply { server, range, .. }
        | TraceEvent::RaftRead { server, range, .. }) = &record.event
        else {
            return false;
        };
        let (mut had, mut has) = (false, true);
        for before in &records[..at] {
            let here = before.node == record.node;
            let begins = match &before.event {
                TraceEvent::RangeCreated { range: of, .. }
                | TraceEvent::RaftSnapshot {
                    range: of,
                    taken: false,
                    ..
                }
                | TraceEvent::RaftRecovered { range: of, .. } => here && of == range,
                TraceEvent::RangesRestated { ranges, .. } => here && ranges.contains(range),
                _ => false,
            };
            let ends = match &before.event {
                TraceEvent::RangeRemoved { range: of, .. } => here && of == range,
                TraceEvent::RangesRestated { ranges, .. } => here && had && !ranges.contains(range),
                TraceEvent::RaftRefused { server: of, .. } => had && of == server,
                _ => false,
            };
            had |= begins;
            let earlier = before.at < record.decided
                || (before.at == record.decided && record.at == record.decided);
            if begins && before.decided <= record.decided {
                has = true;
            } else if ends && earlier {
                has = false;
            }
        }
        !has
    };
    (0..records.len()).find(|&at| without(at))
}

/// The clause's verdict on `records`, which is the sentence's.
fn verdict(records: &[TraceRecord]) -> Result<(), String> {
    let mut fold = AfterRemoval::default();
    let caught = (0..records.len()).find(|&at| {
        fold.push(&records[at]);
        fold.verdict().is_err()
    });
    assert_eq!(caught, plain(records), "{records:#?}");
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

/// A placeholder has no state, and a snapshot that is taken makes none. A crash alone ends no replica.
#[test]
fn nothing_else_begins_or_ends_a_replica() {
    let crash = record(
        1,
        TraceEvent::NodeCrashed {
            node: NodeId::new(1),
        },
    );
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

/// Lists that are drawn: the fold says of each what the sentence says, and both answers are frequent.
#[test]
fn the_clause_agrees_with_the_sentence_on_drawn_lists() {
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
            records.push(match draw(9) {
                0 => made(node, range),
                1 => installed(node, range, false),
                2 => recovered(node, range, 7),
                3 => restated(node, &[range]),
                4 => refused(node),
                5 | 6 => removed(node, range),
                7 => applied(node, range, 7, b"k", ApplyEffect::Applied),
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

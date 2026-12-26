//! The fold sees a right half on one node only, and names how it came to that (#406).

use std::time::Duration;

use ananke_env::{ApplyEffect, Instant, NodeId, RangeCause, TraceEvent};

use super::*;

const P: u64 = 1;
const R: u64 = 2;

/// Feeds `events`, each at a moment of its own, the nth at n ms, and judges the last moment too.
fn fold(events: Vec<(u64, TraceEvent)>) -> FirstCopy {
    let mut fold = FirstCopies::default();
    for (ms, (node, event)) in (1..).zip(events) {
        let at = Instant::from_nanos(Duration::from_millis(ms).as_nanos() as u64);
        fold.push(&TraceRecord {
            at,
            decided: at,
            node: Some(NodeId::new(node as u32)),
            event,
        });
    }
    fold.settle();
    let split = fold.splits().next().map(|(_, split)| split.clone());
    split.expect("a split was fed")
}

fn has(server: u64, index: u64) -> (u64, TraceEvent) {
    (
        server,
        TraceEvent::RaftAppend {
            server,
            range: P,
            index,
            entry_term: 1,
            hash: index,
        },
    )
}

fn applies(server: u64, index: u64) -> (u64, TraceEvent) {
    let (key, effect) = (None, ApplyEffect::None);
    (
        server,
        TraceEvent::RaftApply {
            server,
            range: P,
            index,
            entry_term: 1,
            hash: index,
            key,
            effect,
        },
    )
}

fn installs(server: u64, last_index: u64) -> (u64, TraceEvent) {
    (
        server,
        TraceEvent::RaftSnapshot {
            server,
            range: P,
            last_index,
            last_term: 1,
            taken: false,
        },
    )
}

/// Server 1 leads P, 1 and 2 have the split at 5, and 1 applies it.
fn split() -> Vec<(u64, TraceEvent)> {
    let (start, end) = (Bytes::from_static(b"m"), Bytes::from_static(b"z"));
    vec![
        (
            1,
            TraceEvent::RaftLeader {
                server: 1,
                range: P,
                term: 1,
                last_index: 4,
            },
        ),
        has(1, 5),
        has(2, 5),
        (
            1,
            TraceEvent::RangeSplit {
                range: P,
                right: R,
                key: start.clone(),
                index: 5,
            },
        ),
        (
            1,
            TraceEvent::RangeCreated {
                range: R,
                cause: RangeCause::Split,
                parent: Some(P),
                start,
                end,
                generation: 2,
                voters: vec![1, 2, 3],
                floor_index: 0,
                floor_term: 0,
                incarnation: 1,
            },
        ),
        applies(1, 5),
    ]
}

/// The issue's steps: 1 applies one entry more, cuts P's log past the split, and gives 2 a snapshot.
#[test]
fn a_right_half_on_one_node_is_seen_with_who_cut_and_who_fed() {
    let mut events = split();
    events.extend([has(1, 6), applies(1, 6)]);
    events.push((
        1,
        TraceEvent::RaftCompacted {
            server: 1,
            range: P,
            through: 6,
        },
    ));
    events.push(installs(2, 6));
    let seen = fold(events);
    assert_eq!((seen.term, seen.cut.as_slice()), (1, &[(1, true)][..]));
    assert_eq!(seen.fed, [(2, Fed::TheLogWasCut)]);
    // The split itself is a moment at which 1 has no copy yet: the creation comes a moment later here.
    let last = seen.short.last().expect("it is on one node");
    assert_eq!((last.fewest, last.until), (1, None));
}

/// While 2 has the split in its log there are two copies, one of them still to be made.
#[test]
fn a_right_half_with_a_second_copy_to_come_is_not_short() {
    let seen = fold(split());
    assert!(seen.fed.is_empty() && seen.cut.is_empty());
    assert!(
        seen.short.iter().all(|short| short.until.is_some()),
        "{:?}",
        seen.short
    );
}

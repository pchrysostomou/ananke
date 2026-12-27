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

/// Check 26 in both its forms over `events`, each at a moment of its own: they agree.
fn judged(events: Vec<(u64, TraceEvent)>) -> Vec<What> {
    let records: Vec<TraceRecord> = (1..)
        .zip(events)
        .map(|(ms, (node, event))| {
            let at = Instant::from_nanos(Duration::from_millis(ms).as_nanos() as u64);
            TraceRecord {
                at,
                decided: at,
                node: Some(NodeId::new(node as u32)),
                event,
            }
        })
        .collect();
    let found = FirstCopies::found(&records);
    assert_eq!(found, found_plainly(&records));
    found.into_iter().map(|wrong| wrong.what).collect()
}

/// [`split`], with the entry in the log of 3 too, and without the moment between the split's trace
/// and the creation's.
fn on_three() -> Vec<(u64, TraceEvent)> {
    let mut events = split();
    events.insert(3, has(3, 5));
    events
}

fn restated(node: u64, ranges: &[u64]) -> (u64, TraceEvent) {
    let ranges = ranges.to_vec();
    let event = TraceEvent::RangesRestated {
        ranges,
        run: 1,
        departed: Vec::new(),
    };
    (node, event)
}

fn starts(node: u64) -> (u64, TraceEvent) {
    let of = NodeId::new(node as u32);
    (node, TraceEvent::NodeRestarted { node: of })
}

fn refused(server: u64) -> (u64, TraceEvent) {
    let reason = "lost".to_string();
    (server, TraceEvent::RaftRefused { server, reason })
}

fn recovered(server: u64, applied: u64, last_index: u64) -> (u64, TraceEvent) {
    let event = TraceEvent::RaftRecovered {
        server,
        range: P,
        term: 1,
        applied,
        last_index,
        incarnation: 1,
        state: ananke_env::RecoveredAs::Neither,
    };
    (server, event)
}

fn commits(server: u64, range: u64, index: u64) -> (u64, TraceEvent) {
    let event = TraceEvent::RaftCommit {
        server,
        range,
        term: 1,
        index,
    };
    (server, event)
}

/// The install that takes the entry out of a voter's log is named, and so is what it leaves.
#[test]
fn a_voter_that_is_fed_past_a_split_in_its_log_is_a_violation() {
    let mut events = split();
    events.push(installs(2, 6));
    let few = What::Few {
        having: vec![1],
        lost: vec![],
        voters: vec![1, 2, 3],
    };
    let fed = What::Installed {
        node: 2,
        through: 6,
    };
    assert_eq!(judged(events), [fed, few]);
    // Once it has applied the entry the same install is right, and so it is for one without it.
    let mut events = on_three();
    events.extend([applies(2, 5), installs(2, 6)]);
    let mut without = split();
    without.push(installs(3, 6));
    assert_eq!((judged(events).len(), judged(without).len()), (0, 0));
}

/// The first commit of R ends it, whoever's record shows it: here a follower's alone.
#[test]
fn nothing_is_asked_after_a_followers_record_of_the_first_commit() {
    let mut events = split();
    events.extend([commits(3, R, 1), installs(2, 6)]);
    assert_eq!(judged(events), []);
}

/// A lost store with R in it takes one off the majority, and a second one that had nothing none.
#[test]
fn a_lost_store_excuses_itself_alone() {
    let mut events = split();
    events.extend([starts(1), refused(1), restated(1, &[])]);
    assert_eq!(judged(events.clone()), []);
    events.extend([starts(2), refused(2)]);
    assert_eq!(
        judged(events),
        [],
        "both had one, and both are gone by their stores"
    );
    let mut events = split();
    events.extend([starts(3), refused(3), restated(3, &[]), installs(2, 6)]);
    assert_eq!(judged(events).len(), 2, "the store of 3 had nothing");
}

/// A crash cuts the trace of 2's apply. Its start recovers P past the split first and states R
/// after that, and what lies between the two is held against nobody.
#[test]
fn a_start_is_judged_by_its_statement() {
    let mut events = split();
    events.extend([starts(2), recovered(2, 5, 5)]);
    let mut without = events.clone();
    events.push(restated(2, &[P, R]));
    without.push(restated(2, &[P]));
    assert_eq!((judged(events).len(), judged(without).len()), (0, 1));
}

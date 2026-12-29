//! The fold sees a right half on one node only, and names how it came to that (#406).

use std::time::Duration;

use ananke_env::{ApplyEffect, Instant, NodeId, RangeCause, TraceEvent};

use super::*;
use crate::invariants::{Checker, Fold};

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

/// The trace of `events`, each at a moment of its own.
fn traced(events: Vec<(u64, TraceEvent)>) -> Vec<TraceRecord> {
    (1..)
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
        .collect()
}

/// Check 26 in both its forms over `events`, each at a moment of its own: they agree.
fn judged(events: Vec<(u64, TraceEvent)>) -> Vec<What> {
    let records = traced(events);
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

/// A lost store with the split in it excuses its node for as long as it has neither the split nor R
/// again. Here 2 gets the split again and is then given P from after it. Two wrongs are named: the
/// install, and that 1 alone is left with R.
#[test]
fn a_lost_store_excuses_nothing_once_its_node_has_the_split_again() {
    let mut events = split();
    events.extend([starts(2), refused(2), restated(2, &[])]);
    assert_eq!(judged(events.clone()), [], "the store of 2 had the split");
    events.push(has(2, 5));
    assert_eq!(judged(events.clone()), [], "1 and 2 have it");
    events.push(installs(2, 6));
    let fed = What::Installed {
        node: 2,
        through: 6,
    };
    let few = What::Few {
        having: vec![1],
        lost: vec![],
        voters: vec![1, 2, 3],
    };
    assert_eq!(judged(events), [fed, few]);
}

/// The split is the entry at its index that has its term. A voter with an entry of an older term
/// there never had the split, and an install from after it takes nothing from that voter.
#[test]
fn an_older_entry_at_the_splits_index_is_not_the_split() {
    let mut events = split();
    for (_, event) in &mut events {
        if let TraceEvent::RaftLeader { term, .. }
        | TraceEvent::RaftAppend {
            entry_term: term, ..
        }
        | TraceEvent::RaftApply {
            entry_term: term, ..
        } = event
        {
            *term = 2;
        }
    }
    events.extend([has(3, 5), installs(3, 6)]);
    assert_eq!(judged(events), []);
}

/// `event`, an append, with `term` in place of 1.
fn of_term(term: u64, (node, mut event): (u64, TraceEvent)) -> (u64, TraceEvent) {
    if let TraceEvent::RaftAppend { entry_term, .. } = &mut event {
        *entry_term = term;
    }
    (node, event)
}

/// 1 splits and loses its store before it traces the apply of the split's entry, and nobody applies
/// the entry after that. Then its term stands in 1's log alone. 2 and 3 have the entry, which is a
/// majority. Where both have an entry of an older term there, nobody but 1 ever had the split.
#[test]
fn a_split_whose_apply_nobody_traced_is_known_by_the_log_of_its_node() {
    let after = |logs: Vec<(u64, TraceEvent)>| {
        let mut events = logs;
        events.extend(splits(1, P, R, 5));
        events.extend([starts(1), refused(1), restated(1, &[])]);
        judged(events)
    };
    assert_eq!(after(vec![has(1, 5), has(2, 5), has(3, 5)]), []);
    // 1 had the older entry too, before a leader of term 2 took it out.
    let cut = TraceEvent::RaftTruncate {
        server: 1,
        range: P,
        from_index: 5,
    };
    let older = vec![
        has(2, 5),
        has(1, 5),
        (1, cut),
        of_term(2, has(1, 5)),
        has(3, 5),
    ];
    let few = What::Few {
        having: vec![1],
        lost: vec![],
        voters: vec![1, 2, 3],
    };
    assert_eq!(after(older), [few]);
}

/// What the last record leaves is judged when the run ends, and not before: until then more can
/// happen at the same moment.
#[test]
fn what_a_runs_last_record_leaves_is_judged_at_its_end() {
    let mut events = split();
    events.push(removed(1, R));
    let records = traced(events);
    let found = FirstCopies::found(&records);
    let few = What::Few {
        having: vec![2],
        lost: vec![],
        voters: vec![1, 2, 3],
    };
    assert_eq!((found.len(), &found[0].what), (1, &few));
    let mut checker = Checker::new(true);
    records.iter().for_each(|record| checker.push(record));
    assert_eq!(checker.verdict_of(Fold::RightHalfMajority), Ok(()));
    let ended = checker.ended_of(Fold::RightHalfMajority);
    assert_eq!(ended, Err(found[0].to_string()));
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

/// The first record of a split that `node` applies, and the creation of its replica of the right
/// half `right`, which begins after `floor`.
fn splits(node: u64, parent: u64, right: u64, floor: u64) -> [(u64, TraceEvent); 2] {
    let (start, end) = (Bytes::from_static(b"m"), Bytes::from_static(b"z"));
    let split = TraceEvent::RangeSplit {
        range: parent,
        right,
        key: start.clone(),
        index: floor,
    };
    let created = TraceEvent::RangeCreated {
        range: right,
        cause: RangeCause::Split,
        parent: Some(parent),
        start,
        end,
        generation: 2,
        voters: vec![1, 2, 3],
        floor_index: floor,
        floor_term: 1,
        incarnation: 1,
    };
    [(node, split), (node, created)]
}

fn removed(node: u64, range: u64) -> (u64, TraceEvent) {
    let event = TraceEvent::RangeRemoved {
        range,
        generation: 3,
        incarnation: 1,
        cause: ananke_env::RangeRemovedCause::Collected,
        kept: None,
    };
    (node, event)
}

/// The same record of R's log instead of P's.
fn of_r((node, mut event): (u64, TraceEvent)) -> (u64, TraceEvent) {
    if let TraceEvent::RaftAppend { range, .. }
    | TraceEvent::RaftApply { range, .. }
    | TraceEvent::RaftSnapshot { range, .. }
    | TraceEvent::RaftRecovered { range, .. } = &mut event
    {
        *range = R;
    }
    (node, event)
}

/// Five kinds of record show an entry of R's own that is committed, on any server. Each ends the
/// check alone. One at the index that R begins after shows none.
#[test]
fn each_record_of_the_first_commit_ends_it_and_none_at_the_floor_does() {
    let kinds = |index: u64| {
        let [split, _] = splits(1, R, 3, index);
        [
            commits(3, R, index),
            of_r(applies(3, index)),
            split,
            of_r(installs(3, index)),
            of_r(recovered(3, index, index)),
        ]
    };
    for (own, floor) in kinds(1).into_iter().zip(kinds(0)) {
        for (record, wrong) in [(own, 0), (floor, 2)] {
            let mut events = split();
            events.extend([record.clone(), installs(2, 6)]);
            assert_eq!(judged(events).len(), wrong, "after {record:?}");
        }
    }
}

/// A voter that deletes its replica of P with the entry unapplied is named, and one that has applied
/// it or never had it is not.
#[test]
fn a_voter_that_deletes_its_parent_with_the_split_in_its_log_is_a_violation() {
    let few = What::Few {
        having: vec![1],
        lost: vec![],
        voters: vec![1, 2, 3],
    };
    let mut events = split();
    events.push(removed(2, P));
    assert_eq!(judged(events), [What::Deleted { node: 2 }, few]);
    let mut events = on_three();
    events.extend([applies(2, 5), removed(2, P)]);
    let mut without = split();
    without.push(removed(3, P));
    assert_eq!((judged(events), judged(without)), (vec![], vec![]));
}

/// An entry of R's own is on the way to its first commit when R splits, moves or loses a voter: the
/// apply of R's split shows that it is committed, and so does any commit above R's floor. As long as
/// R's log has the entry and nobody has committed it, the voters that R began with are asked.
#[test]
fn a_right_half_that_splits_or_changes_its_voters_has_committed() {
    let fed = |mut events: Vec<(u64, TraceEvent)>| {
        events.push(installs(2, 6));
        judged(events).len()
    };
    let joint = |server| {
        let event = TraceEvent::RaftConfig {
            server,
            range: R,
            index: 1,
            old: vec![1, 2, 3],
            new: vec![1, 3, 4],
            joint: true,
            learners: vec![],
        };
        (server, event)
    };
    let mut events = split();
    events.extend([of_r(has(1, 1)), joint(1)]);
    assert_eq!(fed(events.clone()), 2, "nobody has committed the change");
    events.push(commits(1, R, 1));
    assert_eq!(fed(events), 0);
    let mut events = split();
    events.extend([of_r(has(1, 1)), of_r(has(3, 1))]);
    events.extend(splits(1, R, 3, 1));
    events.push(of_r(applies(1, 1)));
    assert_eq!(fed(events), 0);
}

/// A voter that deletes its replica of R before R's first commit leaves one copy too few. Behind the
/// first commit that is R's own affair, and its other checks'.
#[test]
fn a_voter_that_deletes_the_right_half_before_its_first_commit_leaves_too_few() {
    let mut events = split();
    events.extend([removed(1, R)]);
    let few = What::Few {
        having: vec![2],
        lost: vec![],
        voters: vec![1, 2, 3],
    };
    assert_eq!(judged(events), [few]);
    let mut events = split();
    events.extend([commits(1, R, 1), removed(1, R)]);
    assert_eq!(judged(events), []);
}

/// 1 applies the split, and a crash cuts that from the trace. Its start states R, and 2 or 3 is the
/// first to trace the split. What was stated, lost, installed and deleted before that counts.
#[test]
fn a_split_that_a_start_states_first_is_judged_from_its_first_trace_on() {
    let stated = || {
        let mut events = vec![has(1, 5), has(2, 5), has(3, 5), starts(1)];
        events.extend([recovered(1, 5, 5), restated(1, &[P, R])]);
        events
    };
    let then = |more: Vec<(u64, TraceEvent)>, node: u64| {
        let mut events = stated();
        events.extend(more);
        events.extend(splits(node, P, R, 5));
        events.push(applies(node, 5));
        judged(events)
    };
    assert_eq!(then(vec![], 3), []);
    let fed = What::Installed {
        node: 2,
        through: 6,
    };
    assert_eq!(then(vec![installs(2, 6)], 3), [fed]);
    assert_eq!(
        then(vec![removed(2, P)], 3),
        [What::Deleted { node: 2 }],
        "1 has stated R and 3 has made it"
    );
    // The store that 1 loses had R in it, by its own statement alone. So one voter that has the
    // split or R is enough, and that 3 threw the split away is a violation all the same.
    let lost = vec![starts(1), refused(1), restated(1, &[])];
    assert_eq!(then(lost.clone(), 2), []);
    let mut nobody = lost;
    nobody.push(installs(3, 6));
    let fed = What::Installed {
        node: 3,
        through: 6,
    };
    assert_eq!(then(nobody, 2), [fed]);
    // R's first commit came before the first trace of the split, which leaves nothing to ask.
    let early = vec![commits(3, R, 6), installs(2, 6)];
    assert_eq!(then(early, 3), []);
}

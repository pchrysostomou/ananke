//! Check 21 on traces written by hand, and on every short history of one replica (D-216).
//!
//! Node 4 is the node throughout and range 6 the range, unless a case is about another one.

use std::collections::VecDeque;

use crate::invariants::durable::RemovalDurability;

use super::*;

/// Check 21's verdict on `records`. It is the same with each record of another replica put in
/// at each place, and so is the number of recoveries that it judged.
fn check_21(records: &[TraceRecord]) -> Result<(), String> {
    let told = |records: &[TraceRecord]| {
        let verdict = folded(records).verdict_of(Fold::RemovalDurability);
        (verdict, judged(records).returns)
    };
    let alone = told(records);
    for other in of_other_replicas() {
        for beside in with_another(records, &other) {
            assert_eq!(told(&beside), alone, "with {other:?} in {beside:?}");
        }
    }
    alone.0
}

/// What other replicas than node 4's of range 6 trace: node 8's of range 6, with what happens
/// to the whole of node 8, and node 4's of range 8. No case below is about either.
fn of_other_replicas() -> Vec<TraceRecord> {
    let mut records = vec![crashed(8), refused(8), restated(8, &[6])];
    for (node, range) in [(8, 6), (4, 8)] {
        for incarnation in [9, 10, 11] {
            records.push(removes(node, range, incarnation));
            records.push(creates(node, range, incarnation));
            records.push(recovers(node, range, incarnation));
        }
        records.push(states(node, range, 12));
    }
    records
}

/// `node` removes its replica of `range`, the one at `incarnation`.
fn removes(node: u64, range: u64, incarnation: u64) -> TraceRecord {
    let mut record = removed(node, range);
    if let TraceEvent::RangeRemoved {
        incarnation: which, ..
    } = &mut record.event
    {
        *which = incarnation;
    }
    record
}

/// `node` creates a replica of `range` at `incarnation`.
fn creates(node: u64, range: u64, incarnation: u64) -> TraceRecord {
    let mut record = created(node, range, b"a", b"z", 5, &[1, 2, 4]);
    if let TraceEvent::RangeCreated {
        incarnation: which, ..
    } = &mut record.event
    {
        *which = incarnation;
    }
    record
}

/// A start of `node` recovers `range` at `incarnation`, applied at 12.
fn recovers(node: u64, range: u64, incarnation: u64) -> TraceRecord {
    let mut record = recovered(node, range, 12);
    if let TraceEvent::RaftRecovered {
        incarnation: which, ..
    } = &mut record.event
    {
        *which = incarnation;
    }
    record
}

/// `node` states `range`'s descriptor at `applied`, as a start does after its recovery.
fn states(node: u64, range: u64, applied: u64) -> TraceRecord {
    stated(node, range, applied, b"a", b"z", 5)
}

/// The incarnation decides: each start with the removed one is a removal that did not last,
/// and no other is.
#[test]
fn a_start_with_the_incarnation_its_node_removed_is_a_removal_that_did_not_last() {
    let gone = || removes(4, 6, 9);
    let back =
        "removal durability: node 4 recovered range 6 at incarnation 9, which it had removed";
    let fails = [
        (
            "the removed replica is back",
            vec![gone(), crashed(4), recovers(4, 6, 9)],
        ),
        (
            "it is back at a later start",
            vec![
                gone(),
                crashed(4),
                restated(4, &[]),
                crashed(4),
                recovers(4, 6, 9),
            ],
        ),
        (
            "a new replica's switch did not last and the removed one is back",
            vec![gone(), creates(4, 6, 10), crashed(4), recovers(4, 6, 9)],
        ),
        (
            "the first of two that were removed is back",
            vec![
                gone(),
                creates(4, 6, 10),
                removes(4, 6, 10),
                crashed(4),
                recovers(4, 6, 9),
            ],
        ),
        (
            "it is back after a start that stated another one",
            vec![
                gone(),
                crashed(4),
                recovers(4, 6, 10),
                restated(4, &[6]),
                crashed(4),
                recovers(4, 6, 9),
            ],
        ),
    ];
    for (name, records) in fails {
        assert_eq!(check_21(&records), Err(back.to_owned()), "{name}");
    }
    let passes = [
        (
            "a crash cut the new replica's creation from the trace (#359)",
            vec![
                gone(),
                crashed(4),
                recovers(4, 6, 10),
                states(4, 6, 12),
                restated(4, &[6]),
            ],
        ),
        (
            "the new replica's creation is traced",
            vec![
                gone(),
                creates(4, 6, 10),
                crashed(4),
                recovers(4, 6, 10),
                states(4, 6, 12),
            ],
        ),
        (
            "another node has one",
            vec![gone(), crashed(3), recovers(3, 6, 9)],
        ),
        (
            "another range has one",
            vec![gone(), crashed(4), recovers(4, 7, 9)],
        ),
        (
            "nothing was removed",
            vec![crashed(4), recovers(4, 6, 9), states(4, 6, 12)],
        ),
    ];
    for (name, records) in passes {
        assert_eq!(check_21(&records), Ok(()), "{name}");
    }
}

/// A creation that repeats the removed incarnation breaks Q26. The re-add window names it, at
/// the creation. The replica it made is a new one, and a later start of it is no removal
/// undone.
#[test]
fn a_repeated_incarnation_is_the_readd_windows_to_name() {
    let records = [
        removes(4, 6, 9),
        creates(4, 6, 9),
        crashed(4),
        recovers(4, 6, 9),
        states(4, 6, 12),
        restated(4, &[6]),
    ];
    assert_eq!(check_21(&records), Ok(()));
    let named = folded(&records).readd_window().verdict().unwrap_err();
    assert!(named.contains("collected incarnation 9"), "{named}");
}

/// A descriptor names no incarnation. One that a start states of a range whose replica went is
/// a removal undone while nothing said that another replica is there.
#[test]
fn a_descriptor_restated_of_a_removed_replica_waits_for_word_of_another() {
    // Check 7 tells a statement from a change by the applied index it knew before the crash.
    let known = || recovers(4, 6, 9);
    let gone = || removes(4, 6, 9);
    let why = check_21(&[known(), gone(), crashed(4), states(4, 6, 12)]).unwrap_err();
    assert_eq!(
        why,
        "removal durability: node 4 restated range 6, which it had removed, and nothing says \
         that it has another replica of it"
    );
    let passes = [
        (
            "a creation says so",
            vec![
                known(),
                gone(),
                creates(4, 6, 10),
                crashed(4),
                states(4, 6, 0),
            ],
        ),
        (
            "a recovery at another incarnation says so",
            vec![
                known(),
                gone(),
                crashed(4),
                recovers(4, 6, 10),
                states(4, 6, 12),
            ],
        ),
        (
            "another node restates",
            vec![known(), gone(), crashed(3), states(3, 6, 12)],
        ),
        (
            "the node's start has closed",
            vec![
                known(),
                gone(),
                crashed(4),
                restated(4, &[]),
                states(4, 6, 12),
            ],
        ),
        (
            "a change is no statement",
            vec![known(), gone(), crashed(4), states(4, 6, 13)],
        ),
    ];
    for (name, records) in passes {
        assert_eq!(check_21(&records), Ok(()), "{name}");
    }
}

/// A node's replica of one range: the one its disk holds, or the one it thinks it has.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Replica {
    incarnation: u64,
    /// Its removal was traced. On the disk, that removal did not last.
    removed: bool,
}

/// One step of the enumeration below. A switch lasts, or it does not though the node goes on
/// as if it had. A record that is not traced was cut by a crash.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Put {
        lasts: bool,
        traced: bool,
    },
    Remove {
        lasts: bool,
        traced: bool,
    },
    Crash,
    /// A start states what the disk holds. A crash can cut it after the recovery.
    Start {
        whole: bool,
    },
}

/// Node 4, with what its disk holds of range 6 and what it thinks it has. It thinks nothing
/// while it is down.
#[derive(Clone, Copy, Debug)]
struct Node {
    up: bool,
    disk: Option<Replica>,
    has: Option<Replica>,
    next: u64,
}

impl Node {
    fn steps(self) -> Vec<Step> {
        if !self.up {
            return [true, false].map(|whole| Step::Start { whole }).to_vec();
        }
        let ways = [(true, true), (true, false), (false, true)];
        let switch = |(lasts, traced)| match self.has {
            None => Step::Put { lasts, traced },
            Some(_) => Step::Remove { lasts, traced },
        };
        ways.map(switch).into_iter().chain([Step::Crash]).collect()
    }

    /// Takes `step`: the node after it and the records it traced.
    fn take(mut self, step: Step) -> (Self, Vec<TraceRecord>) {
        let mut records = Vec::new();
        match step {
            Step::Put { lasts, traced } => {
                let new = Replica {
                    incarnation: self.next,
                    removed: false,
                };
                self.next += 1;
                if lasts {
                    self.disk = Some(new);
                }
                self.has = Some(new);
                self.up = traced;
                if traced {
                    records.push(creates(4, 6, new.incarnation));
                }
            }
            Step::Remove { lasts, traced } => {
                let gone = self.has.take().expect("a replica");
                if lasts {
                    self.disk = None;
                } else if let Some(kept) = &mut self.disk
                    && kept.incarnation == gone.incarnation
                {
                    kept.removed = true;
                }
                self.up = traced;
                if traced {
                    records.push(removes(4, 6, gone.incarnation));
                }
            }
            Step::Crash => self.up = false,
            Step::Start { whole } => {
                if let Some(held) = self.disk {
                    records.push(recovers(4, 6, held.incarnation));
                    records.extend(whole.then(|| states(4, 6, 12)));
                }
                if whole {
                    let ranges: &[u64] = if self.disk.is_some() { &[6] } else { &[] };
                    records.push(restated(4, ranges));
                }
                self.up = whole;
                self.has = self.disk;
            }
        }
        if !self.up {
            self.has = None;
            records.push(crashed(4));
        }
        (self, records)
    }
}

/// Every history of up to seven steps of one node and one range, from a node that has nothing.
/// Check 21 fails exactly where a start stated a replica whose removal was traced. It passes
/// where a start stated a new replica that no record had spoken of since the removal before
/// it, which the check failed until D-216.
#[test]
fn check_21_fails_exactly_where_a_start_states_a_replica_its_node_removed() {
    let start = Node {
        up: true,
        disk: None,
        has: None,
        next: 10,
    };
    let folds = (Descriptors::default(), RemovalDurability::default());
    // The last two: the last word on range 6 was a removal, and a start then stated a replica.
    let mut open = VecDeque::from([(start, folds, Vec::new(), false, false)]);
    let (mut histories, mut failed, mut unspoken) = (0, 0, 0);
    while let Some((node, folds, before, gone, spoken_first)) = open.pop_front() {
        for step in node.steps() {
            let trace = [before.clone(), vec![step]].concat();
            let sound = !(matches!(step, Step::Start { .. })
                && node.disk.is_some_and(|replica| replica.removed));
            let (after, records) = node.take(step);
            let mut folds = folds.clone();
            let (mut gone, mut spoken_first) = (gone, spoken_first);
            for record in &records {
                folds.0.push(record);
                folds.1.push(record, &folds.0);
                match record.event {
                    TraceEvent::RangeRemoved { .. } => gone = true,
                    TraceEvent::RangeCreated { .. } => gone = false,
                    TraceEvent::RaftRecovered { .. } => spoken_first |= gone,
                    _ => {}
                }
            }
            let verdict = folds.1.verdict();
            assert_eq!(verdict.is_ok(), sound, "{trace:?}: {verdict:?}");
            histories += 1;
            failed += usize::from(!sound);
            unspoken += usize::from(sound && spoken_first);
            if sound && trace.len() < 7 {
                open.push_back((after, folds, trace, gone, spoken_first));
            }
        }
    }
    assert_eq!((histories, failed, unspoken), (4_192, 70, 652));
}

/// A run says how often check 21 had something to judge.
#[test]
fn judged_counts_the_removals_and_the_recoveries_after_one() {
    let records = [
        crashed(4),
        recovers(4, 6, 9),
        restated(4, &[6]),
        removes(4, 6, 9),
        crashed(4),
        recovers(4, 6, 10),
        restated(4, &[6]),
        removes(4, 6, 10),
        crashed(3),
        recovers(3, 6, 1),
    ];
    let mut judged = judged(&records);
    assert_eq!((judged.removals, judged.returns), (2, 1));
    judged += judged;
    assert_eq!((judged.removals, judged.returns), (4, 2));
    let said = judged.to_string();
    assert!(
        said.starts_with("check 21 judged 2 recoveries after 4 removals"),
        "{said}"
    );
}

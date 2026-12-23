//! Check 8's start's clause on traces written by hand, and on every short history of one
//! replica (D-216).
//!
//! Node 4 is the node throughout and range 6 the range, unless a case is about another one.

use std::collections::VecDeque;

use crate::invariants::stated::StartStates;

use super::*;

fn creates(node: u64, range: u64) -> TraceRecord {
    created(node, range, b"a", b"m", 1, &[1, 2, 4])
}

fn states(node: u64, range: u64) -> TraceRecord {
    stated(node, range, 12, b"a", b"m", 1)
}

fn starts_state(records: &[TraceRecord]) -> Result<(), String> {
    folded(records).verdict_of(Fold::StartStates)
}

/// A start must state each replica its node's records have shown, and that no removal and no
/// lost store took away.
#[test]
fn a_start_that_leaves_out_a_replica_its_node_had_is_caught() {
    let fails = [
        (
            "its creation was traced",
            vec![creates(4, 6), crashed(4), restated(4, &[])],
            (vec![], vec![6]),
        ),
        (
            "an earlier start stated it",
            vec![
                crashed(4),
                states(4, 6),
                restated(4, &[6]),
                crashed(4),
                restated(4, &[]),
            ],
            (vec![], vec![6]),
        ),
        (
            "a start that a crash cut had stated it",
            vec![crashed(4), states(4, 6), crashed(4), restated(4, &[])],
            (vec![], vec![6]),
        ),
        (
            "the node has another one too, which it states",
            vec![creates(4, 2), creates(4, 6), crashed(4), restated(4, &[2])],
            (vec![2], vec![6]),
        ),
        (
            "it was put back after a removal",
            vec![
                creates(4, 6),
                removed(4, 6),
                creates(4, 6),
                crashed(4),
                restated(4, &[]),
            ],
            (vec![], vec![6]),
        ),
        (
            "it was put there after the store was lost",
            vec![
                creates(4, 6),
                crashed(4),
                refused(4),
                restated(4, &[]),
                creates(4, 6),
                crashed(4),
                restated(4, &[]),
            ],
            (vec![], vec![6]),
        ),
        (
            "another range was removed",
            vec![
                creates(4, 2),
                creates(4, 6),
                removed(4, 2),
                crashed(4),
                restated(4, &[]),
            ],
            (vec![], vec![6]),
        ),
        (
            "another node removed its own",
            vec![
                creates(4, 6),
                creates(3, 6),
                removed(3, 6),
                crashed(4),
                restated(4, &[]),
            ],
            (vec![], vec![6]),
        ),
        (
            "another node lost its store",
            vec![creates(4, 6), refused(3), crashed(4), restated(4, &[])],
            (vec![], vec![6]),
        ),
    ];
    for (name, records, (named, missing)) in fails {
        let words = format!(
            "one owner per key: node 4's start stated its replicas of ranges {named:?} and not \
             of {missing:?}, which its records had shown and nothing had taken away"
        );
        assert_eq!(starts_state(&records), Err(words), "{name}");
    }
    let passes = [
        (
            "the start states both",
            vec![
                creates(4, 2),
                creates(4, 6),
                crashed(4),
                restated(4, &[2, 6]),
            ],
        ),
        (
            "it was removed",
            vec![creates(4, 6), removed(4, 6), crashed(4), restated(4, &[])],
        ),
        (
            "the store was lost",
            vec![creates(4, 6), crashed(4), refused(4), restated(4, &[])],
        ),
        (
            "another node has it",
            vec![creates(3, 6), crashed(4), restated(4, &[])],
        ),
        (
            "a start that a crash cut closed nothing",
            vec![
                creates(4, 6),
                crashed(4),
                crashed(4),
                states(4, 6),
                restated(4, &[6]),
            ],
        ),
        ("no record had shown it", vec![crashed(4), restated(4, &[])]),
    ];
    for (name, records) in passes {
        assert_eq!(starts_state(&records), Ok(()), "{name}");
    }
}

/// The clause is asked at a run's end and stops no run: the checker's verdict does not name
/// it, and the whole run's does, after every fold that stops one.
#[test]
fn the_starts_clause_is_asked_at_a_runs_end_and_stops_no_run() {
    let mut records = vec![creates(4, 6), crashed(4), restated(4, &[])];
    let checker = folded(&records);
    let why = checker.verdict_of(Fold::StartStates).unwrap_err();
    assert!(why.starts_with(Fold::StartStates.words()), "{why}");
    assert_eq!(checker.verdict(), Ok(()));
    assert_eq!(checker.ended(), Err(why.clone()));
    assert_eq!(all(&records), Err(why));
    for (fold, verdict) in checker.verdicts() {
        if fold != Fold::StartStates {
            assert_eq!(verdict, Ok(()), "{fold}");
        }
    }
    // Two spans of one node overlap beside it: that clause stops the run, and is named.
    records.extend([creates(4, 2), creates(4, 7)]);
    let checker = folded(&records);
    assert!(checker.verdict_of(Fold::StartStates).is_err());
    let overlap = checker.verdict_of(Fold::Overlap).unwrap_err();
    assert_eq!(checker.ended(), Err(overlap));
}

/// One step of the enumeration below. A record that is not traced was cut by a crash.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Put {
        traced: bool,
    },
    Remove,
    Crash,
    /// A start that finds what the disk holds. A crash can cut it after its first records.
    Start {
        whole: bool,
    },
    /// A start that leaves out the replica the disk holds: the bug.
    Drop,
    /// A start that finds the store lost and begins with an empty one.
    Refuse {
        whole: bool,
    },
}

/// Node 4's disk: whether it holds a replica of range 6, and whether a record has shown it.
#[derive(Clone, Copy, Debug)]
struct Node {
    up: bool,
    holds: bool,
    shown: bool,
}

impl Node {
    fn steps(self) -> Vec<Step> {
        if self.up {
            let switches = if self.holds {
                vec![Step::Remove]
            } else {
                vec![Step::Put { traced: true }, Step::Put { traced: false }]
            };
            return [switches, vec![Step::Crash]].concat();
        }
        let mut starts = vec![
            Step::Start { whole: true },
            Step::Refuse { whole: true },
            Step::Refuse { whole: false },
        ];
        if self.holds {
            starts.extend([Step::Start { whole: false }, Step::Drop]);
        }
        starts
    }

    /// Takes `step`: the node after it and the records it traced.
    fn take(mut self, step: Step) -> (Self, Vec<TraceRecord>) {
        let mut records = Vec::new();
        match step {
            Step::Put { traced } => {
                (self.up, self.holds, self.shown) = (traced, true, traced);
                records.extend(traced.then(|| creates(4, 6)));
            }
            Step::Remove => {
                (self.holds, self.shown) = (false, false);
                records.push(removed(4, 6));
            }
            Step::Crash => self.up = false,
            Step::Start { whole } => {
                (self.up, self.shown) = (whole, self.holds);
                if self.holds {
                    records.extend([recovered(4, 6, 12), states(4, 6)]);
                }
                let ranges: &[u64] = if self.holds { &[6] } else { &[] };
                records.extend(whole.then(|| restated(4, ranges)));
            }
            Step::Drop => {
                self.up = true;
                records.push(restated(4, &[]));
            }
            Step::Refuse { whole } => {
                (self.up, self.holds, self.shown) = (whole, false, false);
                records.push(refused(4));
                records.extend(whole.then(|| restated(4, &[])));
            }
        }
        if !self.up {
            records.push(crashed(4));
        }
        (self, records)
    }
}

/// Every history of up to seven steps of one node and one range, from a node that has nothing.
/// The clause fails exactly where a start leaves out a replica that a record had shown. A
/// start that leaves out one that no record had shown passes, and is counted: it is what the
/// clause cannot see. No history goes on past a start that left a replica out.
#[test]
fn the_starts_clause_fails_exactly_where_a_start_leaves_out_a_replica_it_was_shown() {
    let start = Node {
        up: true,
        holds: false,
        shown: false,
    };
    let mut open = VecDeque::from([(start, StartStates::default(), Vec::new())]);
    let (mut histories, mut failed, mut unseen) = (0, 0, 0);
    while let Some((node, fold, before)) = open.pop_front() {
        for step in node.steps() {
            let trace = [before.clone(), vec![step]].concat();
            let dropped = step == Step::Drop;
            let (after, records) = node.take(step);
            let mut fold = fold.clone();
            for record in &records {
                fold.push(record);
            }
            let verdict = fold.verdict();
            assert_eq!(
                verdict.is_err(),
                dropped && node.shown,
                "{trace:?}: {verdict:?}"
            );
            histories += 1;
            failed += usize::from(verdict.is_err());
            unseen += usize::from(dropped && !node.shown);
            if !dropped && trace.len() < 7 {
                open.push_back((after, fold, trace));
            }
        }
    }
    assert_eq!((histories, failed, unseen), (3_906, 164, 119));
}

/// A run says how many starts after a crash the clause judged, and how many replicas they had
/// to name. A node's first start is no such start.
#[test]
fn judged_counts_the_starts_after_a_crash_and_the_replicas_they_had_to_name() {
    let records = [
        creates(4, 2),
        restated(4, &[2]),
        creates(4, 6),
        crashed(4),
        states(4, 2),
        crashed(4),
        states(4, 2),
        states(4, 6),
        restated(4, &[2, 6]),
        crashed(4),
        states(4, 2),
        states(4, 6),
        restated(4, &[2, 6]),
        // With no crash before it, this ends no start.
        restated(4, &[2, 6]),
    ];
    let judged = judged(&records);
    assert_eq!((judged.starts, judged.replicas), (2, 4));
}

/// A removal whose `RangeRemoved` a crash cut: the start says that the node left the range, at the
/// generation that the replica stated last or a later one (D-211). At a lower one the mark is of a
/// removal before that replica, which is then lost.
#[test]
fn a_start_that_says_its_node_left_the_range_has_lost_nothing() {
    let had = [
        created(4, 7, b"a", b"m", 5, &[1, 2, 4]),
        stated(4, 7, 12, b"a", b"m", 6),
        crashed(4),
    ];
    for (departed, lost) in [
        (vec![], true),
        (vec![(7, 5)], true),
        (vec![(7, 6)], false),
        (vec![(7, 8)], false),
        (vec![(6, 8)], true),
    ] {
        let mut records = had.to_vec();
        records.push(restated_leaving(4, &[], &departed));
        let verdict = folded(&records).verdict_of(Fold::StartStates);
        assert_eq!(verdict.is_err(), lost, "{departed:?}: {verdict:?}");
    }
}

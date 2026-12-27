//! Check 23's fourth clause, a start states every replica its node has, on traces written by
//! hand, and on every short history of one replica (D-216).
//!
//! Node 4 is the node throughout and range 6 the range, unless a case is about another one. A
//! removal is one by a merge, and a collection where the range comes back after it. What is asked
//! of either is in `returning.rs`.

use std::collections::VecDeque;

use crate::invariants::removal::NEVER;
use crate::invariants::returning::Returning;

use super::*;

fn creates(node: u64, range: u64) -> TraceRecord {
    created(node, range, b"a", b"m", 1, &[1, 2, 4])
}

fn states(node: u64, range: u64) -> TraceRecord {
    stated(node, range, 12, b"a", b"m", 1)
}

/// Node 4 collected its replica of range 6 on node 1's answer at `generation`, which is also the
/// number of the read. The range can come back.
fn collected(generation: u64) -> [TraceRecord; 2] {
    let answer = TraceEvent::RangeCollectionAnswered {
        server: 1,
        range: 6,
        asker: 4,
        seq: generation,
        index: 9,
        lease: false,
        applied: 9,
        generation: Some(generation),
        voters: vec![1, 2, 3],
    };
    let mut removal = removed(4, 6);
    let TraceEvent::RangeRemoved { kept, .. } = &mut removal.event else {
        unreachable!()
    };
    *kept = Some(ananke_env::RemovalKept {
        seq: generation,
        excluded_at: generation,
        term: 2,
        vote: None,
    });
    [record(1, answer), removal]
}

/// `node` removed its replica of `range`, which a merge ended. The range does not come back, and
/// every later start names its mark at never.
fn merged(node: u64, range: u64) -> TraceRecord {
    let mut removal = removed(node, range);
    let TraceEvent::RangeRemoved { cause, .. } = &mut removal.event else {
        unreachable!()
    };
    *cause = ananke_env::RangeRemovedCause::Merged;
    removal
}

/// `records`, with the mark of range 8 in each start of node 4 after its removal of that range.
fn marked(mut records: Vec<TraceRecord>) -> Vec<TraceRecord> {
    let removal = (records.iter())
        .position(|record| matches!(record.event, TraceEvent::RangeRemoved { range: 8, .. }));
    let after = removal.map_or(records.len(), |place| place + 1);
    for record in &mut records[after..] {
        let of_node_4 = record.node.is_some_and(|node| node.get() == 4);
        if let TraceEvent::RangesRestated { departed, .. } = &mut record.event
            && of_node_4
        {
            departed.push((8, NEVER));
        }
    }
    records
}

/// The clause's verdict on `records`. It is the same with each record of node 8 put in at each
/// place, and with node 4's removal of range 8, whose mark its starts then name, and so are its
/// counts. No case below is about that node or that range.
fn starts_state(records: &[TraceRecord]) -> Result<(), String> {
    let told = |records: &[TraceRecord]| {
        let verdict = folded(records).verdict_of(Fold::ReturnAfterRemoval);
        let judged = judged(records);
        (verdict, judged.starts, judged.replicas)
    };
    let alone = told(records);
    let others = [
        creates(8, 6),
        states(8, 6),
        merged(8, 6),
        crashed(8),
        refused(8),
        restated(8, &[]),
        merged(4, 8),
    ];
    for other in others {
        for beside in with_another(records, &other).into_iter().map(marked) {
            assert_eq!(told(&beside), alone, "with {other:?} in {beside:?}");
        }
    }
    alone.0
}

/// A start must state each replica its node's records have shown, and that no removal and no
/// lost store took away.
#[test]
fn a_start_that_leaves_out_a_replica_its_node_had_is_caught() {
    let fails = [
        (
            "its creation was traced",
            vec![creates(4, 6), crashed(4), restated(4, &[])],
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
        ),
        (
            "a start that a crash cut had stated it",
            vec![crashed(4), states(4, 6), crashed(4), restated(4, &[])],
        ),
        (
            "the node has another one too, which it states",
            vec![creates(4, 2), creates(4, 6), crashed(4), restated(4, &[2])],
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
        ),
        (
            "another range was removed",
            vec![
                creates(4, 2),
                creates(4, 6),
                merged(4, 2),
                crashed(4),
                restated_leaving(4, &[], &[(2, NEVER)]),
            ],
        ),
        (
            "another node removed its own",
            vec![
                creates(4, 6),
                creates(3, 6),
                merged(3, 6),
                crashed(4),
                restated(4, &[]),
            ],
        ),
        (
            "another node lost its store",
            vec![creates(4, 6), refused(3), crashed(4), restated(4, &[])],
        ),
    ];
    let words = "return after removal: node 4 had a replica of range 6 at generation 1, and its \
                 start neither holds it nor says that the node left the range then or since";
    for (name, records) in fails {
        assert_eq!(starts_state(&records), Err(words.to_owned()), "{name}");
    }
    // It was put back after a removal, at a generation above its mark.
    let mut again = vec![creates(4, 6)];
    again.extend(collected(1));
    again.extend([
        created(4, 6, b"a", b"m", 2, &[1, 2, 4]),
        crashed(4),
        restated_leaving(4, &[], &[(6, 1)]),
    ]);
    let words = words.replace("generation 1", "generation 2");
    assert_eq!(starts_state(&again), Err(words));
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
            vec![
                creates(4, 6),
                merged(4, 6),
                crashed(4),
                restated_leaving(4, &[], &[(6, NEVER)]),
            ],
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

/// The clause stops a run, as the rest of check 23 does, and no other fold sees such a loss.
/// Where a fold before it in the verdict's order trips beside it, that one is named.
#[test]
fn the_starts_clause_stops_a_run_and_no_other_fold_sees_the_loss() {
    let mut records = vec![creates(4, 6), crashed(4), restated(4, &[])];
    let checker = folded(&records);
    let why = checker.verdict_of(Fold::ReturnAfterRemoval).unwrap_err();
    assert!(why.starts_with(Fold::ReturnAfterRemoval.words()), "{why}");
    assert_eq!(checker.verdict(), Err(why.clone()));
    assert_eq!(checker.ended(), Err(why.clone()));
    assert_eq!(all(&records), Err(why));
    for (fold, verdict) in checker.verdicts() {
        if fold != Fold::ReturnAfterRemoval {
            assert_eq!(verdict, Ok(()), "{fold}");
        }
    }
    // Two spans of one node overlap beside it: that clause comes first, and is named.
    records.extend([creates(4, 2), creates(4, 7)]);
    let checker = folded(&records);
    assert!(checker.verdict_of(Fold::ReturnAfterRemoval).is_err());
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

/// Node 4's disk: whether it holds a replica of range 6, and whether a record has shown it. A
/// collection takes the replica off, and the next one is of a later generation.
#[derive(Clone, Copy, Debug)]
struct Node {
    up: bool,
    holds: bool,
    shown: bool,
    /// How many replicas the node has collected. The next one's generation is one above, and the
    /// mark is the last one's.
    collected: u64,
}

impl Node {
    /// The replica on the disk is made, or stated by a start.
    fn shows(self, made: bool) -> TraceRecord {
        let generation = self.collected + 1;
        if made {
            created(4, 6, b"a", b"m", generation, &[1, 2, 4])
        } else {
            stated(4, 6, 12, b"a", b"m", generation)
        }
    }

    /// A start that holds a replica of `ranges` closes, with the mark that the node has.
    fn closes(self, ranges: &[u64]) -> TraceRecord {
        let mark = (self.collected > 0).then_some((6, self.collected));
        restated_leaving(4, ranges, mark.as_slice())
    }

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
                records.extend(traced.then(|| self.shows(true)));
            }
            Step::Remove => {
                (self.holds, self.shown) = (false, false);
                self.collected += 1;
                records.extend(collected(self.collected));
            }
            Step::Crash => self.up = false,
            Step::Start { whole } => {
                (self.up, self.shown) = (whole, self.holds);
                if self.holds {
                    records.extend([recovered(4, 6, 12), self.shows(false)]);
                }
                let ranges: &[u64] = if self.holds { &[6] } else { &[] };
                records.extend(whole.then(|| self.closes(ranges)));
            }
            Step::Drop => {
                self.up = true;
                records.push(self.closes(&[]));
            }
            Step::Refuse { whole } => {
                (self.up, self.holds, self.shown) = (whole, false, false);
                records.push(refused(4));
                records.extend(whole.then(|| self.closes(&[])));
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
        collected: 0,
    };
    let mut open = VecDeque::from([(start, Returning::default(), Vec::new())]);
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

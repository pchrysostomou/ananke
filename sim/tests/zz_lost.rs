//! Review only, never merged. Every crash of every run of the correct system, followed by a
//! start that lost what its node held: which of the three folds says so.
#![allow(missing_docs, unused, clippy::all, clippy::pedantic)]

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variant;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_shard::{invariants, rev_fix, rev_main};
use ananke_sim::{ranges, raft, seeds, shard};

#[derive(Clone, Default)]
struct Folds {
    new: invariants::OneOwnerPerKey,
    fixed: rev_fix::OneOwnerPerKey,
    main: rev_main::OneOwnerPerKey,
}

impl Folds {
    fn push(&mut self, record: &TraceRecord) {
        self.new.push(record);
        self.fixed.push(record);
        self.main.push(record);
    }

    fn fires(&self) -> [bool; 3] {
        [
            self.new.right_half_verdict().is_err(),
            self.fixed.right_half_verdict().is_err(),
            self.main.right_half_verdict().is_err(),
        ]
    }
}

/// One crash, the start put after it, whether the crash itself cut a start, and who fires.
struct Asked {
    seed: u64,
    node: u64,
    record: usize,
    cut: bool,
    shape: usize,
    fires: [bool; 3],
    said: String,
}

const SHAPES: [&str; 3] = [
    "states nothing",
    "states its first ranges at 0 and nothing else",
    "states what the last start did, but no right half",
];

fn asked(seed: u64, records: &[TraceRecord]) -> Vec<Asked> {
    let of = |record: &TraceRecord| record.node.map(|node| u64::from(node.get()));
    let first: BTreeSet<u64> = records
        .iter()
        .filter_map(|record| match &record.event {
            TraceEvent::RangeCreated { range, cause, .. }
                if *cause == ananke_env::RangeCause::Bootstrap =>
            {
                Some(*range)
            }
            _ => None,
        })
        .collect();
    let rights: BTreeSet<u64> = records
        .iter()
        .filter_map(|record| match &record.event {
            TraceEvent::RangeSplit { right, .. } => Some(*right),
            _ => None,
        })
        .collect();
    // What makes a split known, of every node, by its place in the trace.
    let later: Vec<(usize, &TraceRecord)> = records
        .iter()
        .enumerate()
        .filter(|(_, record)| {
            matches!(
                record.event,
                TraceEvent::RangeCreated { .. }
                    | TraceEvent::RangeSplit { .. }
                    | TraceEvent::RangeDescriptor { .. }
            )
        })
        .collect();
    let mut folds = Folds::default();
    let mut out = Vec::new();
    // Per node, whether its start is open, and what that start or the last one stated.
    let mut open: BTreeMap<u64, bool> = BTreeMap::new();
    let mut stated: BTreeMap<u64, Vec<TraceRecord>> = BTreeMap::new();
    for (n, record) in records.iter().enumerate() {
        folds.push(record);
        let Some(node) = of(record) else { continue };
        match &record.event {
            TraceEvent::RangeDescriptor { .. } if open.get(&node) == Some(&true) => {
                stated.entry(node).or_default().push(record.clone());
            }
            TraceEvent::RangesRestated { .. } => {
                open.insert(node, false);
            }
            TraceEvent::NodeCrashed { .. } => {
                let cut = open.insert(node, true) == Some(true);
                let had = stated.insert(node, Vec::new()).unwrap_or_default();
                for shape in 0..SHAPES.len() {
                    let mut start = Vec::new();
                    for statement in &had {
                        let mut statement = statement.clone();
                        statement.at = record.at;
                        statement.decided = record.at;
                        let TraceEvent::RangeDescriptor { range, applied, index, .. } =
                            &mut statement.event
                        else {
                            unreachable!()
                        };
                        let kept = match shape {
                            0 => false,
                            1 => first.contains(range),
                            _ => !rights.contains(range),
                        };
                        if shape == 1 {
                            *applied = 0;
                            *index = 0;
                        }
                        if kept {
                            start.push(statement);
                        }
                    }
                    let ranges = start
                        .iter()
                        .filter_map(|statement| match &statement.event {
                            TraceEvent::RangeDescriptor { range, .. } => Some(*range),
                            _ => None,
                        })
                        .collect();
                    let mut closes = record.clone();
                    closes.event = TraceEvent::RangesRestated { ranges, run: 0 };
                    start.push(closes);
                    let mut after = folds.clone();
                    for record in &start {
                        after.push(record);
                    }
                    for (at, record) in &later {
                        if *at > n && of(record) != Some(node) {
                            after.push(record);
                        }
                    }
                    let fires = after.fires();
                    let said = if fires[2] && !fires[0] {
                        after.main.right_half_verdict().unwrap_err()
                    } else {
                        String::new()
                    };
                    out.push(Asked { seed, node, record: n, cut, shape, fires, said });
                }
            }
            _ => {}
        }
    }
    assert_eq!(folds.fires(), [false; 3], "seed {seed}");
    out
}

fn swept(name: &str, of: impl Fn(u64) -> Vec<Asked> + Sync + Send) {
    let count = seeds();
    let all: Vec<Asked> = ananke_sim::sweep(count, |seed| of(seed)).into_iter().flatten().collect();
    for (shape, what) in SHAPES.iter().enumerate() {
        for cut in [false, true] {
            let these: Vec<&Asked> = all.iter().filter(|a| a.shape == shape && a.cut == cut).collect();
            let fires = |fold: usize| these.iter().filter(|a| a.fires[fold]).count();
            let missed: Vec<_> = these.iter().filter(|a| a.fires[2] && !a.fires[0]).collect();
            let gained = these.iter().filter(|a| !a.fires[2] && a.fires[0]).count();
            println!(
                "lost {name}, {count} seeds: {} crashes {}, and then a start that {what}: caught by the \
                 branch {}, fixed {}, main {}; main's alone {} on {} seeds, the branch's alone {gained}",
                these.len(),
                if cut { "of a start" } else { "of a node that is up" },
                fires(0),
                fires(1),
                fires(2),
                missed.len(),
                missed.iter().map(|a| a.seed).collect::<BTreeSet<_>>().len(),
            );
            for a in missed.iter().take(6) {
                println!("lost     seed {} node {} record {}: {}", a.seed, a.node, a.record, a.said);
            }
        }
    }
}

#[test]
fn lost_on_the_ranges_sweep() {
    swept("ranges", |seed| {
        let run = ranges::run(seed, Variant::Correct, NodeVariants::correct());
        asked(seed, &run.checked.records)
    });
}

#[test]
fn lost_on_the_node_sweep() {
    swept("node", |seed| {
        let run = raft::run_on_the_node(
            seed,
            Variant::Correct,
            NodeVariants::correct(),
            RangeVariants::correct(),
        );
        asked(seed, &run.records)
    });
}

#[test]
fn lost_on_the_sharded_sweep() {
    swept("shard", |seed| asked(seed, shard::run(seed).records()));
}

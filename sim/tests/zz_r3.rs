//! Review only, never merged: main's fold of check 8 beside the branch's on the sharded sweep
//! with node 1's right halves dropped at its restarts, and what each lost right half was.
#![allow(missing_docs, unused, clippy::all, clippy::pedantic)]

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::sim::TraceRecord;
use ananke_env::{RangeCause, TraceEvent};
use ananke_raft::core::Variant;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::NodeVariants;
use ananke_shard::{invariants, rev_main};
use ananke_sim::{seeds, shard};

/// One right half that a voter of its split had and then did not restate.
#[derive(Clone, Debug)]
struct Lost {
    node: u64,
    right: u64,
    parent: u64,
    index: u64,
    /// The record that closed the start without it.
    at: usize,
    /// Whether some replica had traced the split before that start began.
    split_known: bool,
    /// Whether the node's store was refused before, and it got the right half after.
    after_a_refusal: bool,
    /// What the start states of the parent: its applied index, if it states it.
    parent_stated: Option<u64>,
    /// How the trace says the node's replica of the parent came past the split, by the loss.
    parent_past: &'static str,
}

fn lost(records: &[TraceRecord]) -> Vec<Lost> {
    // Per right half: its parent, the split's index and voters, and the first record of it.
    let mut splits: BTreeMap<u64, (u64, u64, Vec<u64>, usize)> = BTreeMap::new();
    for (i, record) in records.iter().enumerate() {
        match &record.event {
            TraceEvent::RangeCreated {
                range,
                cause: RangeCause::Split,
                parent: Some(parent),
                floor_index,
                voters,
                ..
            } => {
                splits.entry(*range).or_insert((*parent, *floor_index, voters.clone(), i));
            }
            _ => {}
        }
    }
    let mut has: BTreeMap<u64, BTreeSet<u64>> = BTreeMap::new();
    let mut began: BTreeMap<u64, usize> = BTreeMap::new();
    let mut open: BTreeSet<u64> = BTreeSet::new();
    let mut refused: BTreeMap<u64, usize> = BTreeMap::new();
    let mut stated: BTreeMap<(u64, u64), u64> = BTreeMap::new();
    let mut applied: BTreeSet<(u64, u64, u64)> = BTreeSet::new();
    let mut installed: BTreeMap<(u64, u64), u64> = BTreeMap::new();
    let mut lost = Vec::new();
    for (i, record) in records.iter().enumerate() {
        let Some(node) = record.node.map(|node| u64::from(node.get())) else { continue };
        match &record.event {
            TraceEvent::RangeCreated { range, .. } => {
                has.entry(node).or_default().insert(*range);
            }
            TraceEvent::RangeDescriptor { range, applied: at, .. } => {
                has.entry(node).or_default().insert(*range);
                if open.contains(&node) {
                    stated.insert((node, *range), *at);
                }
            }
            TraceEvent::RangeSplit { range, index, .. } => {
                applied.insert((node, *range, *index));
            }
            TraceEvent::RaftSnapshot { range, last_index, taken: false, .. }
                if !open.contains(&node) =>
            {
                let at = installed.entry((node, *range)).or_default();
                *at = (*at).max(*last_index);
            }
            TraceEvent::NodeCrashed { .. } => {
                began.insert(node, i);
                open.insert(node);
                stated.retain(|(of, _), _| *of != node);
            }
            TraceEvent::RaftRefused { .. } => {
                has.entry(node).or_default().clear();
                refused.insert(node, i);
                applied.retain(|(of, ..)| *of != node);
                installed.retain(|(of, _), _| *of != node);
            }
            TraceEvent::RangesRestated { ranges, .. } => {
                let had = has.entry(node).or_default();
                for right in had.iter().filter(|range| !ranges.contains(range)) {
                    let Some((parent, index, voters, first)) = splits.get(right) else { continue };
                    if !voters.contains(&node) {
                        continue;
                    }
                    let parent_stated = stated.get(&(node, *parent)).copied();
                    let parent_past = if applied.contains(&(node, *parent, *index)) {
                        "applied"
                    } else if installed.get(&(node, *parent)).is_some_and(|at| at >= index) {
                        "installed"
                    } else if parent_stated.is_some_and(|at| at >= *index) {
                        "stated"
                    } else {
                        "no"
                    };
                    lost.push(Lost {
                        node,
                        right: *right,
                        parent: *parent,
                        index: *index,
                        at: i,
                        split_known: *first < began.get(&node).copied().unwrap_or(i),
                        after_a_refusal: refused.contains_key(&node),
                        parent_stated,
                        parent_past,
                    });
                }
                *had = ranges.iter().copied().collect();
                open.remove(&node);
            }
            _ => {}
        }
    }
    lost
}

struct Row {
    seed: u64,
    removals: usize,
    lost: Vec<Lost>,
    new: Option<(usize, String)>,
    main: Option<(usize, String)>,
}

#[test]
fn rev358d_sharded_sweep_dropping_right_halves() {
    let all: Vec<Row> = ananke_sim::sweep(seeds(), |seed| {
        let taken = RangeVariants::of(&[RangeVariant::RestartDropsRightHalves]);
        let run = shard::run_to_the_end(seed, Variant::Correct, NodeVariants::correct(), taken);
        let records = run.records();
        let mut new = invariants::OneOwnerPerKey::default();
        let mut main = rev_main::OneOwnerPerKey::default();
        let mut row = Row {
            seed,
            removals: records
                .iter()
                .filter(|record| matches!(record.event, TraceEvent::RangeRemoved { .. }))
                .count(),
            lost: lost(records),
            new: None,
            main: None,
        };
        for (i, record) in records.iter().enumerate() {
            new.push(record);
            main.push(record);
            if row.new.is_none() {
                row.new = new.right_half_verdict().err().map(|why| (i, why));
            }
            if row.main.is_none() {
                row.main = main.right_half_verdict().err().map(|why| (i, why));
            }
        }
        row
    });
    let of = |f: &dyn Fn(&Row) -> bool| all.iter().filter(|r| f(r)).count();
    println!(
        "rev358d dropping: {} seeds, {} removals; a right half lost on {}, this fold fires on {}, \
         main's on {}; this one alone on {}, main's alone on {}; this one earlier on {}",
        all.len(),
        all.iter().map(|r| r.removals).sum::<usize>(),
        of(&|r| !r.lost.is_empty()),
        of(&|r| r.new.is_some()),
        of(&|r| r.main.is_some()),
        of(&|r| r.new.is_some() && r.main.is_none()),
        of(&|r| r.new.is_none() && r.main.is_some()),
        of(&|r| matches!((&r.new, &r.main), (Some((a, _)), Some((b, _))) if a < b)),
    );
    let mut kinds: BTreeMap<(bool, bool, &str, bool), usize> = BTreeMap::new();
    for lost in all.iter().flat_map(|r| &r.lost) {
        *kinds
            .entry((
                lost.split_known,
                lost.after_a_refusal,
                lost.parent_past,
                lost.parent_stated.is_some(),
            ))
            .or_default() += 1;
    }
    for ((known, refused, past, stated), count) in kinds {
        println!(
            "rev358d dropping | {count} right halves lost | the split traced before the start: \
             {known} | after a refusal of the store: {refused} | the parent past the split: {past} \
             | the start states the parent: {stated}"
        );
    }
    for row in all.iter().filter(|r| r.new.is_some() && r.main.is_none()) {
        println!(
            "rev358d dropping | main's silent | seed {}: this fold {:?}; lost {:?}",
            row.seed, row.new, row.lost
        );
    }
    let earlier = all
        .iter()
        .filter(|r| matches!((&r.new, &r.main), (Some((a, _)), Some((b, _))) if a < b));
    for row in earlier.take(8) {
        println!(
            "rev358d dropping | main's later | seed {}: this fold {:?}; main's {:?}",
            row.seed, row.new, row.main
        );
    }
}

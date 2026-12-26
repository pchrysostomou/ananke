//! Temporary, never committed: who answers more than the leader's log holds.
use std::collections::{BTreeMap, BTreeSet};
use std::panic::AssertUnwindSafe;

use ananke_env::TraceEvent;
use ananke_env::sim::{TraceRecord, catch_sim_panic};
use ananke_raft::core::Variants;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::NodeVariants;
use ananke_sim::{raft, shard, sweep};

fn on_the_node(seed: u64, set: RangeVariants) -> Vec<TraceRecord> {
    raft::run_on_the_node(seed, Variants::default(), NodeVariants::correct(), set).records
}

struct Run {
    records: Vec<TraceRecord>,
    said: Vec<String>,
    panic: Option<String>,
}

fn run(seed: u64, body: impl FnOnce(u64) -> Vec<TraceRecord>) -> Run {
    let _ = ananke_raft::zz::take();
    let result = catch_sim_panic(AssertUnwindSafe(|| body(seed)));
    let said = ananke_raft::zz::take();
    match result {
        Ok(records) => Run {
            records,
            said,
            panic: None,
        },
        Err(panic) => {
            let words = panic
                .payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| {
                    panic
                        .payload
                        .downcast_ref::<&'static str>()
                        .map(|text| (*text).to_owned())
                })
                .unwrap_or_else(|| "no text".to_owned());
            Run {
                records: panic
                    .trace
                    .map(|trace| trace.records())
                    .unwrap_or_default(),
                said,
                panic: Some(words),
            }
        }
    }
}

/// The right halves that two splits named: by id, each split's range and index.
fn doubled(records: &[TraceRecord]) -> BTreeMap<u64, BTreeSet<(u64, u64)>> {
    let mut named: BTreeMap<u64, BTreeSet<(u64, u64)>> = BTreeMap::new();
    for record in records {
        if let TraceEvent::RangeSplit {
            range,
            right,
            index,
            ..
        } = &record.event
        {
            named.entry(*right).or_default().insert((*range, *index));
        }
    }
    named.retain(|_, splits| splits.len() > 1);
    named
}

fn names(text: &str, range: u64) -> bool {
    [
        format!("range: {range},"),
        format!("range: {range} "),
        format!("right: {range},"),
        format!("right: {range} "),
    ]
    .iter()
    .any(|name| text.contains(name.as_str()))
}

#[test]
fn seed_six() {
    let found = run(6, |seed| {
        on_the_node(seed, RangeVariants::of(&[RangeVariant::IdBlockResumed]))
    });
    println!("panic {:?}", found.panic);
    for line in &found.said {
        println!("SAID {line}");
    }
    let twice = doubled(&found.records);
    println!("doubled {twice:?}");
    let mut ranges: BTreeSet<u64> = twice.keys().copied().collect();
    for line in &found.said {
        let id: Option<u64> = line.split_whitespace().nth(2).and_then(|id| id.parse().ok());
        ranges.extend(id);
    }
    println!("printed: {ranges:?} of {} records", found.records.len());
    for record in &found.records {
        let text = format!("{:?}", record.event);
        let whole = matches!(
            record.event,
            TraceEvent::RangesRestated { .. } | TraceEvent::NodeCrashed { .. } | TraceEvent::NodeRestarted { .. }
        );
        if whole || ranges.iter().any(|range| names(&text, *range)) {
            println!("R {:?} {:?} {}", record.at, record.node, text);
        }
    }
}

fn count(name: &str, seeds: u64, body: impl Fn(u64) -> Vec<TraceRecord> + Sync + Send) {
    let found = sweep(seeds, |seed| {
        let run = run(seed, &body);
        let twice = doubled(&run.records);
        let ranges: BTreeSet<u64> = run
            .said
            .iter()
            .filter_map(|line| line.split_whitespace().nth(2)?.parse().ok())
            .collect();
        let single: Vec<u64> = ranges
            .iter()
            .copied()
            .filter(|range| !twice.contains_key(range))
            .collect();
        (run.panic, run.said, twice.len(), single)
    });
    let panicked: Vec<(usize, &str)> = found
        .iter()
        .enumerate()
        .filter_map(|(seed, run)| run.0.as_deref().map(|text| (seed, text)))
        .collect();
    let more: Vec<(usize, usize)> = found
        .iter()
        .enumerate()
        .filter(|(_, run)| !run.1.is_empty())
        .map(|(seed, run)| (seed, run.1.len()))
        .collect();
    let single: Vec<(usize, &Vec<u64>)> = found
        .iter()
        .enumerate()
        .filter(|(_, run)| !run.3.is_empty())
        .map(|(seed, run)| (seed, &run.3))
        .collect();
    println!(
        "COUNT {name}: {seeds} seeds; an id doubled on {}; panicked on {}: {panicked:?}; an answer beyond the log on {}: {more:?}; of a range that two splits did not name on {}: {single:?}",
        found.iter().filter(|run| run.2 > 0).count(),
        panicked.len(),
        more.len(),
        single.len()
    );
    for (seed, run) in found.iter().enumerate().filter(|(_, run)| !run.1.is_empty()).take(40) {
        println!("FIRST {name} seed {seed}: {}", run.1[0]);
    }
}

#[test]
fn count_doubled_node() {
    count("node, IdBlockResumed", 1000, |seed| {
        on_the_node(seed, RangeVariants::of(&[RangeVariant::IdBlockResumed]))
    });
}

#[test]
fn count_doubled_node_without_the_rule() {
    count("node, IdBlockResumed and PlaceholderNeverVotes", 1000, |seed| {
        on_the_node(
            seed,
            RangeVariants::of(&[
                RangeVariant::IdBlockResumed,
                RangeVariant::PlaceholderNeverVotes,
            ]),
        )
    });
}

#[test]
fn count_correct_node() {
    count("node, correct", 1000, |seed| {
        on_the_node(seed, RangeVariants::correct())
    });
}

#[test]
fn count_correct_shard() {
    count("shard, correct", 1000, |seed| {
        shard::run(seed).records().to_vec()
    });
}

/// Further seeds without the rule: the same panic in the base.
#[test]
fn further_seeds_without_the_rule() {
    let from: u64 = std::env::var("ZZ_FROM").ok().and_then(|text| text.parse().ok()).unwrap_or(1000);
    count("node, further, IdBlockResumed and PlaceholderNeverVotes", 5000, |seed| {
        on_the_node(
            from + seed,
            RangeVariants::of(&[
                RangeVariant::IdBlockResumed,
                RangeVariant::PlaceholderNeverVotes,
            ]),
        )
    });
}

/// The same further seeds with the rule.
#[test]
fn more_seeds_with_the_rule() {
    count("node, further, IdBlockResumed", 5000, |seed| {
        on_the_node(1000 + seed, RangeVariants::of(&[RangeVariant::IdBlockResumed]))
    });
}

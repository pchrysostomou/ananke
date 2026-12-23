//! Temporary, never committed: check 14 over the sweeps, on the correct node and on the one
//! that answers a collector whomever it names.

use std::collections::BTreeMap;

use ananke_env::sim::TraceRecord;
use ananke_env::{RangeRemovedCause, TraceEvent};
use ananke_raft::core::Variants;
use ananke_shard::invariants::{Fold, folded};
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::{self, Cluster};
use ananke_sim::{membership, shard, sweep};

type Run = (Vec<TraceRecord>, Result<(), String>);

fn membership_on(seed: u64, range: RangeVariants) -> Run {
    let report =
        membership::run_on_node(Cluster::Node, seed, Variants::default(), NodeVariants::correct(), range);
    let verdict = report.check();
    (report.records, verdict)
}

fn node_on(seed: u64, range: RangeVariants) -> Run {
    let report = raft::run_on_the_node(seed, Variants::default(), NodeVariants::correct(), range);
    let verdict = report.check();
    (report.records, verdict)
}

fn shard_on(seed: u64, range: RangeVariants) -> Run {
    let report = shard::run_of(seed, Variants::default(), NodeVariants::correct(), range);
    let verdict = report.checked.check();
    (report.checked.records, verdict)
}

fn short(why: &str) -> String {
    why.chars().take(220).collect()
}

fn tier(name: &str, range: RangeVariants, run: fn(u64, RangeVariants) -> Run) {
    let count: u64 = std::env::var("ANANKE_SEEDS")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(20);
    let seen = sweep(count, |seed| {
        let (records, verdict) = run(seed, range);
        let mut events: BTreeMap<String, u64> = BTreeMap::new();
        for record in &records {
            let what = match &record.event {
                TraceEvent::RangeCollectionAnswered { .. } => "answered".to_owned(),
                TraceEvent::RangeCollectionRefused { cause, .. } => {
                    format!("refused {}", cause.as_str())
                }
                TraceEvent::RangeRemoved {
                    cause: RangeRemovedCause::Collected,
                    ..
                } => "collected".to_owned(),
                _ => continue,
            };
            *events.entry(what).or_default() += 1;
        }
        let proof = folded(&records).verdict_of(Fold::RemovalProof);
        (seed, events, verdict, proof)
    });
    let mut events: BTreeMap<&str, u64> = BTreeMap::new();
    let mut runs: BTreeMap<&str, u64> = BTreeMap::new();
    for (_, one, _, _) in &seen {
        for (what, n) in one {
            *events.entry(what).or_default() += n;
            *runs.entry(what).or_default() += 1;
        }
    }
    println!("TIER {name} {range}: {count} seeds");
    println!("TIER   events {events:?}; runs with each {runs:?}");
    let failed: Vec<_> = seen
        .iter()
        .filter_map(|(seed, _, v, _)| Some((seed, short(v.as_ref().err()?))))
        .collect();
    println!("TIER   {} runs failed", failed.len());
    for (seed, why) in failed.iter().take(30) {
        println!("TIER     {seed}: {why}");
    }
    let tripped: Vec<_> = seen
        .iter()
        .filter_map(|(seed, _, _, p)| Some((*seed, p.clone().err()?)))
        .collect();
    println!("TIER   check 14 tripped on {} runs", tripped.len());
    for (seed, why) in tripped.iter().take(60) {
        println!("TIER     {seed}: {why}");
    }
}

const ANSWERS_NAMED: RangeVariants =
    RangeVariants::of(&[RangeVariant::CollectionAnswersNamedAsker]);

#[test]
fn zz_membership_correct() {
    tier("membership", RangeVariants::correct(), membership_on);
}

#[test]
fn zz_membership_variant() {
    tier("membership", ANSWERS_NAMED, membership_on);
}

#[test]
fn zz_node_correct() {
    tier("node", RangeVariants::correct(), node_on);
}

#[test]
fn zz_node_variant() {
    tier("node", ANSWERS_NAMED, node_on);
}

#[test]
fn zz_shard_correct() {
    tier("shard", RangeVariants::correct(), shard_on);
}

#[test]
fn zz_shard_variant() {
    tier("shard", ANSWERS_NAMED, shard_on);
}

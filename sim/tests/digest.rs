//! Temporary, never committed: a digest of every seed's whole trace, one line a seed, and where
//! the node of the tree parts from the node as found.
use std::collections::hash_map::DefaultHasher;
use std::fmt::Write as _;
use std::hash::Hasher as _;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::Cluster;
use ananke_sim::{raft, shard, split, sweep};

/// Whether each seed runs on both nodes.
const BOTH: bool = true;

fn as_found(on: bool) {
    ananke_shard::server::AS_FOUND.with(|it| it.set(on));
}

fn line(family: &str, seed: u64, records: &[TraceRecord]) -> String {
    let mut hasher = DefaultHasher::new();
    let mut text = String::new();
    for record in records {
        text.clear();
        write!(text, "{record:?}").expect("a string takes it");
        hasher.write(text.as_bytes());
    }
    format!("DIGEST {family} {seed} {:016x} {}", hasher.finish(), records.len())
}

fn cut(text: String) -> String {
    text.chars().take(260).collect()
}

/// Where the two runs part, and what waited or was installed there.
fn parted(family: &str, seed: u64, old: &[TraceRecord], new: &[TraceRecord]) -> String {
    let shared = old.len().min(new.len());
    let at = old.iter().zip(new).position(|(a, b)| a != b).unwrap_or(shared);
    if at == old.len() && at == new.len() {
        return String::new();
    }
    let show = |records: &[TraceRecord]| records.get(at).map_or(String::from("the end"), |r| cut(format!("{r:?}")));
    let time = old.get(at).or(new.get(at)).map(|r| r.at);
    let node = new.get(at).and_then(|r| r.node).or(old.get(at).and_then(|r| r.node));
    let waits: Vec<String> = new
        .iter()
        .filter_map(|r| match r.event {
            TraceEvent::RaftSwitchWaited { server, range, install } => {
                let here = time.is_some_and(|t| r.decided <= t && t <= r.at);
                Some(format!(
                    "{}{server}/{range}/{} {}..{}",
                    if here { "HERE " } else { "" },
                    if install { "install" } else { "job" },
                    r.decided.as_nanos(),
                    r.at.as_nanos()
                ))
            }
            _ => None,
        })
        .take(6)
        .collect();
    let near: Vec<String> = new[..at.min(new.len())]
        .iter()
        .rev()
        .filter(|r| {
            matches!(
                r.event,
                TraceEvent::SpanInstalled { .. }
                    | TraceEvent::RangeCreated { .. }
                    | TraceEvent::RaftSnapshot { .. }
                    | TraceEvent::RaftSnapshotState { .. }
                    | TraceEvent::RangeSplit { .. }
                    | TraceEvent::RangeRemoved { .. }
            ) || matches!(r.event, TraceEvent::TaskSpawned { name: "span-install", .. })
        })
        .take(5)
        .map(|r| cut(format!("{r:?}")))
        .collect();
    let mut out = format!(
        "\nPARTED {family} {seed} at record {at} of {} and {}, node {node:?}, time {time:?}, waits {waits:?}",
        old.len(),
        new.len()
    );
    write!(out, "\n  OLD {}\n  NEW {}", show(old), show(new)).expect("a string takes it");
    for text in near {
        write!(out, "\n  NEAR {text}").expect("a string takes it");
    }
    out
}

fn print(family: &str, count: u64, run: impl Fn(u64) -> Vec<TraceRecord> + Sync + Send) {
    let lines = sweep(count, |seed| {
        as_found(true);
        let old = run(seed);
        let mut out = line(family, seed, &old);
        if BOTH {
            as_found(false);
            let new = run(seed);
            out.push_str(&parted(family, seed, &old, &new));
        }
        out
    });
    println!("{}", lines.join("\n"));
}


use std::time::Duration;

use ananke_shard::range_variant::RangeVariant;
use ananke_shard::variant::NodeVariant;
use ananke_sim::ranges_as_found;

fn these(family: &str, seeds: &[u64], run: impl Fn(u64) -> Vec<TraceRecord> + Sync + Send) {
    for &seed in seeds {
        as_found(true);
        let old = run(seed);
        as_found(false);
        let new = run(seed);
        println!("{}{}", line(family, seed, &old), parted(family, seed, &old, &new));
    }
}

#[test]
fn why_pins_of_the_sharded_sweep() {
    let seeds = [707, 73, 3870, 5303, 9535];
    these("shard", &seeds, |seed| shard::run(seed).records().to_vec());
    these("shaped", &seeds, |seed| {
        shard::run_with(
            seed,
            shard::Schedule::shaped(seed),
            Variants::default(),
            NodeVariants::correct(),
            RangeVariants::correct(),
        )
        .records()
        .to_vec()
    });
}

#[test]
fn why_seed_522() {
    for (name, buggy) in [("522 as found", true), ("522 correct", false)] {
        for quiet in [608_000, 1_500, 12_500] {
            these(&format!("{name} quiet {quiet}us"), &[522], |seed| {
                let mut schedule = raft::Schedule::draw_on_the_node(seed);
                schedule.gaps[3] = Duration::from_micros(quiet);
                let ranges = if buggy {
                    ranges_as_found(RangeVariants::of(&[RangeVariant::SnapshotOverlapsReplica]))
                } else {
                    RangeVariants::correct()
                };
                raft::run_on(
                    Cluster::Node,
                    seed,
                    schedule,
                    Variants::correct(),
                    NodeVariants::correct(),
                    ranges,
                )
                .records
            });
        }
    }
}

#[test]
fn why_the_overlap_shape() {
    let on = RangeVariants::of(&[RangeVariant::SnapshotOverlapsReplica]);
    print("overlap variant", 20, |seed| split::run_overlap(seed, on).records);
}

#[test]
fn why_a_client_that_ignores_a_mismatch() {
    let on = RangeVariants::of(&[RangeVariant::ClientIgnoresMismatch]);
    print("ignores mismatch", 20, |seed| {
        shard::run_to_the_end(seed, Variants::default(), NodeVariants::correct(), on)
            .records()
            .to_vec()
    });
}

#[test]
fn why_a_block_resumed() {
    let on = RangeVariants::of(&[RangeVariant::IdBlockResumed]);
    print("block resumed", 20, |seed| {
        shard::run_with(
            seed,
            shard::Schedule::draw(seed),
            Variants::default(),
            NodeVariants::correct(),
            on,
        )
        .records()
        .to_vec()
    });
}

#[test]
fn why_applies_that_wait_for_every_range() {
    let on = NodeVariants::correct().with(NodeVariant::ApplyWaitsForEveryRange);
    print("waits for every range", 20, |seed| {
        raft::run_on_the_node(seed, Variants::default(), on, RangeVariants::correct()).records
    });
}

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
use ananke_sim::collection::{self, Shape};
use ananke_sim::raft::Cluster;
use ananke_sim::ranges::held::{self, Case};
use ananke_sim::ranges::placeholder::{self, Arm};
use ananke_sim::{install, membership, quorum, r#move, raft, ranges, reseed, shard, split, sweep};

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

#[test]
fn digest_shard() {
    print("shard", 1000, |seed| shard::run(seed).records().to_vec());
}

#[test]
fn digest_node() {
    print("node", 1000, |seed| {
        raft::run_on_the_node(
            seed,
            Variants::default(),
            NodeVariants::correct(),
            RangeVariants::correct(),
        )
        .records
    });
}

#[test]
fn digest_membership() {
    print("membership", 1000, |seed| {
        membership::run_on(Cluster::Node, seed, Variants::default()).records
    });
}

#[test]
fn digest_others() {
    let node = NodeVariants::correct;
    let range = RangeVariants::correct;
    print("ranges", 300, |seed| {
        ranges::run(seed, Variants::default(), node()).records().to_vec()
    });
    print("split", 1000, |seed| split::run(seed, range()).records);
    print("overlap", 300, |seed| split::run_overlap(seed, range()).records);
    print("cut", 300, |seed| split::run_cut_from_the_start(seed).records);
    print("late", 200, |seed| split::run_late_copy(seed, range()).records);
    print("quorum", 100, |seed| {
        quorum::node_run(seed, Variants::default(), node()).records
    });
    print("move", 100, |seed| r#move::crash_stayer(seed, range()).records);
    print("replayed", 100, |seed| collection::run(seed, Shape::Replayed, range()).records);
    print("held", 100, |seed| held::beside(seed, Case::Voter, range()).expect("built").records);
    print("held-part", 100, |seed| held::beside(seed, Case::NonVoterPart, range()).expect("built").records);
    print("placeholder", 100, |seed| placeholder::cut(seed, Arm::Correct).expect("built").records);
}

#[test]
fn digest_reseed() {
    let node = NodeVariants::correct;
    print("reseed", 1000, |seed| reseed::run(seed, Variants::default(), node()).records);
    print("after-split", 300, |seed| reseed::run_after_split(seed).records);
    print("install", 1000, |seed| install::run(seed, Variants::default(), node()).records);
}

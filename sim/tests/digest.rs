//! Temporary, never committed: a digest of every seed's whole trace, one line a seed.
use std::collections::hash_map::DefaultHasher;
use std::fmt::Write as _;
use std::hash::Hasher as _;

use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::Cluster;
use ananke_sim::{install, membership, quorum, r#move, raft, ranges, reseed, shard, split, sweep};

/// The digest of the whole trace, its length, and the digest of its records up to each mark.
const MARKS_MS: [u64; 7] = [90, 100, 110, 150, 200, 300, 500];

fn line(family: &str, seed: u64, records: &[TraceRecord]) -> String {
    let mut hasher = DefaultHasher::new();
    let mut text = String::new();
    let mut marks = Vec::new();
    let mut next = 0;
    for record in records {
        while next < MARKS_MS.len() && record.at.as_nanos() > MARKS_MS[next] * 1_000_000 {
            marks.push(hasher.clone().finish());
            next += 1;
        }
        text.clear();
        write!(text, "{record:?}").expect("a string takes it");
        hasher.write(text.as_bytes());
    }
    while marks.len() < MARKS_MS.len() {
        marks.push(hasher.clone().finish());
    }
    let marks: Vec<String> = marks.iter().map(|mark| format!("{mark:016x}")).collect();
    format!(
        "DIGEST {family} {seed} {:016x} {} {}",
        hasher.finish(),
        records.len(),
        marks.join(" ")
    )
}

fn print(family: &str, count: u64, run: impl Fn(u64) -> Vec<TraceRecord> + Sync + Send) {
    let lines = sweep(count, |seed| line(family, seed, &run(seed)));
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
    print("membership", 300, |seed| {
        membership::run_on(Cluster::Node, seed, Variants::default()).records
    });
}

#[test]
fn digest_others() {
    let node = NodeVariants::correct;
    print("ranges", 300, |seed| {
        ranges::run(seed, Variants::default(), node()).records().to_vec()
    });
    print("split", 200, |seed| split::run(seed, RangeVariants::correct()).records);
    print("overlap", 200, |seed| split::run_overlap(seed, RangeVariants::correct()).records);
    print("cut", 200, |seed| split::run_cut_from_the_start(seed).records);
    print("late", 200, |seed| split::run_late_copy(seed, RangeVariants::correct()).records);
    print("reseed", 200, |seed| reseed::run(seed, Variants::default(), node()).records);
    print("after-split", 100, |seed| reseed::run_after_split(seed).records);
    print("install", 200, |seed| install::run(seed, Variants::default(), node()).records);
    print("quorum", 100, |seed| {
        quorum::node_run(seed, Variants::default(), node()).records
    });
    print("move", 100, |seed| r#move::crash_stayer(seed, RangeVariants::correct()).records);
}

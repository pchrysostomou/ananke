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

#[test]
fn digest_one_group() {
    use ananke_sim::quorum::{Disk, Half};
    print("one-group", 1000, |seed| raft::run(seed, Variants::default()).records);
    print("one-group-membership", 1000, |seed| {
        membership::run(seed, Variants::default()).records
    });
    print("one-group-open", 200, |seed| {
        quorum::run_on(seed, Variants::default(), Half::Open, Disk::Sweep).records
    });
    print("one-group-blocked", 200, |seed| {
        quorum::run_on(seed, Variants::default(), Half::Blocked, Disk::Instant).records
    });
}

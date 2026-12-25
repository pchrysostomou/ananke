//! Temporary, never committed: the hash of every seed's trace, to compare two trees (#320).
use std::collections::hash_map::DefaultHasher;
use std::fmt::Write as _;
use std::hash::Hasher as _;

use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::Cluster;
use ananke_sim::{install, membership, quorum, raft, ranges, reseed, shard, sweep};

fn run(family: &str, seed: u64) -> Vec<TraceRecord> {
    let (v, n, r) = (Variants::default(), NodeVariants::correct(), RangeVariants::correct());
    match family {
        "node" => raft::run_on_the_node(seed, v, n, r).records,
        "shard" => shard::run_of(seed, v, n, r).records().to_vec(),
        "membership" => membership::run_on_node(Cluster::Node, seed, v, n, r).records,
        "install" => install::run(seed, v, n).records,
        "ranges" => ranges::run(seed, v, n).records().to_vec(),
        "reseed" => reseed::run(seed, v, n).records,
        "reseed-again" => reseed::run_restarted_again(seed, v, n).records,
        "after-split" => reseed::run_after_split_under(seed, n).records,
        "split-after-reseed" => reseed::run_split_after_reseed(seed, n).records,
        "quorum-node" => quorum::node_run(seed, v, n).records,
        other => panic!("no family {other}"),
    }
}

fn line(mode: u8, family: &str, seed: u64) -> String {
    let records = run(family, seed);
    let (mut hasher, mut text) = (DefaultHasher::new(), String::new());
    let (mut answers, mut rejections) = (0, 0);
    for record in &records {
        text.clear();
        write!(text, "{record:?}").expect("a string takes it");
        answers += usize::from(text.contains("AnswerReturned"));
        rejections += usize::from(text.contains("PlaceholderRefusalReturned"));
        hasher.write(text.as_bytes());
    }
    let (hash, len) = (hasher.finish(), records.len());
    format!("MOVE {mode} {family} {seed} {len} {hash:016x} {answers} {rejections}")
}

fn moves(families: &[&str]) {
    let seeds: u64 = std::env::var("ANANKE_SEEDS").unwrap().parse().unwrap();
    for mode in MODES {
        set(mode);
        for family in families {
            println!("\n{}", sweep(seeds, |seed| line(mode, family, seed)).join("\n"));
        }
    }
}

#[test]
fn moves_a() {
    moves(&["node"]);
}

#[test]
fn moves_b() {
    moves(&["shard"]);
}

#[test]
fn moves_c() {
    moves(&["membership", "install", "ranges"]);
}

#[test]
fn moves_d() {
    moves(&["reseed", "reseed-again", "after-split", "split-after-reseed", "quorum-node"]);
}

/// 0 the correct node, 1 `UnroutedAnswerDropped` with a rejection in a frame of version 1, as on
/// the base, 2 the same variant as it is.
const MODES: [u8; 3] = [0, 1, 2];
fn set(mode: u8) {
    ananke_shard::range_variant::F3202.store(mode, std::sync::atomic::Ordering::SeqCst);
}

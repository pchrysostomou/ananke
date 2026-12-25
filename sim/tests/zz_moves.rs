//! Temporary, never committed: every seed on the server with the rule and on the one without
//! it, record by record, with the mark of the take cleared from every payload.
use std::collections::hash_map::DefaultHasher;
use std::fmt::Write as _;
use std::hash::Hasher as _;

use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::Cluster;
use ananke_sim::{install, membership, quorum, raft, ranges, reseed, shard, sweep};

/// One run of a family.
fn run(family: &str, seed: u64, v: Variants, n: NodeVariants) -> Vec<TraceRecord> {
    let r = RangeVariants::correct();
    match family {
        "raft" => raft::run(seed, v).records,
        "membership-group" => membership::run_on(Cluster::OneGroup, seed, v).records,
        "membership-node" => membership::run_on_node(Cluster::Node, seed, v, n, r).records,
        "node" => raft::run_on_the_node(seed, v, n, r).records,
        "shard" => shard::run_of(seed, v, n, r).records().to_vec(),
        "reseed" => reseed::run(seed, v, n).records,
        "reseed-again" => reseed::run_restarted_again(seed, v, n).records,
        "after-split" => reseed::run_after_split_under(seed, n).records,
        "split-after-reseed" => reseed::run_split_after_reseed(seed, n).records,
        "replayed-range" => reseed::run_split_of_a_replayed_range(seed, n).records,
        "unconfirmable-reads" => reseed::run_unconfirmable_reads(seed, v).records,
        "quorum-blocked" => quorum::run(seed, v, quorum::Half::Blocked).records,
        "quorum-open" => quorum::run(seed, v, quorum::Half::Open).records,
        "quorum-early" => quorum::run(seed, v, quorum::Half::Early).records,
        "quorum-node" => quorum::node_run(seed, v, n).records,
        "install" => install::run(seed, v, n).records,
        "ranges" => ranges::run(seed, v, n).records().to_vec(),
        other => panic!("no family {other}"),
    }
}

/// Whether a family runs on the node, whose frames carry several messages.
#[allow(dead_code)]
fn on_the_node(family: &str) -> bool {
    !(family == "raft"
        || family == "membership-group"
        || family == "unconfirmable-reads"
        || (family.starts_with("quorum-") && family != "quorum-node"))
}

/// The hash of the whole trace as it stands.
fn raw(family: &str, seed: u64, records: &[TraceRecord]) -> String {
    let mut hasher = DefaultHasher::new();
    let mut text = String::new();
    for record in records {
        text.clear();
        write!(text, "{record:?}").expect("a string takes it");
        hasher.write(text.as_bytes());
    }
    format!(
        "RAW {family} {seed} {:016x} {}",
        hasher.finish(),
        records.len()
    )
}

/// `MOVES` is a list of families with seeds: `raft:0..1000,node:0..500`.
fn each(judge: impl Fn(&str, u64) -> String + Sync + Send) {
    let asked = std::env::var("MOVES").expect("MOVES says what to run");
    for part in asked.split(',') {
        let (family, seeds) = part.split_once(':').expect("FAMILY:FROM..TO");
        let (from, to) = seeds.split_once("..").expect("FROM..TO");
        let from: u64 = from.parse().expect("a number");
        let to: u64 = to.parse().expect("a number");
        let lines = sweep(to - from, |i| judge(family, from + i));
        println!("\n{}", lines.join("\n"));
    }
}

/// Both nodes of this tree: `RAW` is the one as found, `NOW` the one as it stands.
fn judge(family: &str, seed: u64) -> String {
    use ananke_raft::core::Variant;
    use ananke_shard::variant::NodeVariant;
    let now = run(family, seed, Variants::default(), NodeVariants::correct());
    let before = if on_the_node(family) {
        let n = NodeVariants::correct().with(NodeVariant::StreamOfNoTake);
        run(family, seed, Variants::default(), n)
    } else {
        let v = Variants::from(Variant::StreamOfNoTake);
        run(family, seed, v, NodeVariants::correct())
    };
    let now = raw(family, seed, &now).replacen("RAW", "NOW", 1);
    format!("{}\n{now}", raw(family, seed, &before))
}

#[test]
fn moves() {
    each(judge);
}

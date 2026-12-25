//! Trace hashes for each seed, to compare two trees (issue #372). Never committed.

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::raft::Cluster;
use ananke_sim::{membership, raft, shard, split, sweep};

fn line(name: &str, seed: u64, records: &[TraceRecord]) -> String {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for record in records {
        for &byte in format!("{record:?}").as_bytes() {
            hash = (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
        }
    }
    let lost = records
        .iter()
        .filter(|record| matches!(record.event, TraceEvent::RaftRefused { .. }))
        .count();
    format!("{name} {seed} {} {hash:016x} lost {lost}", records.len())
}

#[test]
fn f372_identity() {
    let seeds: u64 = std::env::var("ANANKE_SEEDS").unwrap().parse().unwrap();
    let lines = sweep(seeds, |seed| {
        let (raft_of, node_of, range_of) = (Variants::default(), NodeVariants::correct(), RangeVariants::correct());
        let node = raft::run_on_the_node(seed, raft_of, node_of, range_of);
        let moved = membership::run_on_node(Cluster::Node, seed, raft_of, node_of, range_of);
        vec![
            line("node", seed, &node.records),
            line("membership", seed, &moved.records),
            line("shard", seed, shard::run(seed).records()),
            line("split", seed, &split::run_cut_from_the_start(seed).records),
            line("shard-replay", seed, shard::run_of(seed, raft_of, NodeVariants::of(&[NodeVariant::ReseedMakesUserRanges]), range_of).records()),
        ]
    });
    for line in lines.iter().flatten() {
        println!("IDENTITY {line}");
    }
}

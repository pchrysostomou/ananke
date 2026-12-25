//! Trace hashes for each seed, to compare two trees (issue #320). Never committed.

use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::Cluster;
use ananke_sim::{membership, raft, shard, sweep};

fn fnv(bytes: &[u8], mut hash: u64) -> u64 {
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

fn line(name: &str, seed: u64, records: &[TraceRecord]) -> String {
    let mut hash = 0xcbf2_9ce4_8422_2325;
    for record in records {
        hash = fnv(format!("{record:?}").as_bytes(), hash);
    }
    format!("{name} {seed} {} {hash:016x}", records.len())
}

#[test]
fn f320_identity() {
    let seeds: u64 = std::env::var("ANANKE_SEEDS").unwrap().parse().unwrap();
    let lines = sweep(seeds, |seed| {
        let correct = NodeVariants::correct;
        let ranges = RangeVariants::correct;
        let node = raft::run_on_the_node(seed, Variants::default(), correct(), ranges());
        let moved = membership::run_on_node(Cluster::Node, seed, Variants::default(), correct(), ranges());
        [
            line("node", seed, &node.records),
            line("membership", seed, &moved.records),
            line("shard", seed, shard::run(seed).records()),
        ]
    });
    for line in lines.iter().flatten() {
        println!("IDENTITY {line}");
    }
}

//! Not committed: the trace of every scenario that runs a node, hashed per seed, so that one
//! file run on two trees shows which runs differ. With the collector switched off, the merged
//! tree's runs are to be the joined tree's.

use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::Cluster;
use ananke_sim::{install, membership, raft, ranges, reseed, seeds, shard, sweep};

fn fnv(bytes: &[u8], mut hash: u64) -> u64 {
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

/// The record count, a hash of the whole trace, and how many frames a collector sent.
fn line(name: &str, seed: u64, records: &[TraceRecord]) -> String {
    let mut hash = 0xcbf2_9ce4_8422_2325;
    for record in records {
        hash = fnv(format!("{record:?}").as_bytes(), hash);
    }
    // The collector's own frame: a run that holds none asked for nothing.
    let asked = records
        .iter()
        .filter(|record| {
            matches!(&record.event, ananke_env::TraceEvent::MessageSent { payload, .. }
                if payload.first() == Some(&0x52))
        })
        .count();
    format!("{name} {seed} {} {hash:016x} asks {asked}", records.len())
}

fn show(lines: Vec<Vec<String>>) {
    for l in lines.into_iter().flatten() {
        println!("IDENTITY {l}");
    }
}

#[test]
fn zz_identity_sweeps() {
    let (cores, node, range) = (
        Variants::default(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    );
    show(sweep(seeds(), |seed| {
        vec![
            line("raft", seed, &raft::run(seed, cores).records),
            line("node", seed, &raft::run_on_the_node(seed, cores, node, range).records),
            line("membership-one-group", seed, &membership::run(seed, cores).records),
            line(
                "membership-node",
                seed,
                &membership::run_on_node(Cluster::Node, seed, cores, node, range).records,
            ),
            line("ranges", seed, ranges::run(seed, cores, node).records()),
            line("install", seed, &install::run(seed, cores, node).records),
            line("reseed", seed, &reseed::run(seed, cores, node).records),
        ]
    }));
}

#[test]
fn zz_identity_shard() {
    show(sweep(seeds(), |seed| vec![line("shard", seed, shard::run(seed).records())]));
}

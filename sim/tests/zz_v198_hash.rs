//! A reviewer's probe of D-198, for a trial branch only: the hash of every scenario's trace,
//! run inside a sweep. The same file runs on the change and on its parent.
#![allow(clippy::all, clippy::disallowed_methods, clippy::disallowed_types)]

use ananke_raft::core::{Variant as RaftVariant, Variants};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::Cluster;
use ananke_sim::{
    echo, engine, install, membership, quorum, raft, ranges, reseed, shard, split, sweep, wal,
};
use ananke_storage::Variant as WalVariant;
use moirae_trace::trace_hash;

#[test]
fn hashes() {
    fn cores() -> Variants {
        Variants::default()
    }
    fn node() -> NodeVariants {
        NodeVariants::correct()
    }
    fn range() -> RangeVariants {
        RangeVariants::correct()
    }
    type Run = fn(u64) -> String;
    let scenarios: Vec<(&str, u64, Run)> = vec![
        ("echo", 40, |s| echo::run(s, echo::Variant::NoSyncDir).jsonl),
        ("echo-correct", 40, |s| echo::run(s, echo::Variant::Correct).jsonl),
        ("wal", 40, |s| wal::run(s, WalVariant::Correct).jsonl),
        ("engine", 20, |s| engine::run(s, engine::Variant::Correct).jsonl),
        ("engine-install", 20, |s| {
            engine::run_with(s, engine::Schedule::install(), engine::Variant::Correct).jsonl
        }),
        ("engine-delete", 20, |s| {
            engine::run_with(s, engine::Schedule::range_delete(), engine::Variant::Correct).jsonl
        }),
        ("raft", 20, |s| raft::run(s, RaftVariant::Correct).jsonl()),
        ("raft-node", 20, |s| {
            raft::run_on_the_node(s, cores(), node(), range()).jsonl()
        }),
        ("ranges", 12, |s| ranges::run(s, cores(), node()).checked.jsonl()),
        ("membership", 12, |s| membership::run(s, RaftVariant::Correct).jsonl()),
        ("membership-node", 12, |s| {
            membership::run_on_node(Cluster::Node, s, cores(), node(), range()).jsonl()
        }),
        ("quorum", 12, |s| {
            quorum::run(s, RaftVariant::Correct, quorum::Half::Open).jsonl()
        }),
        ("quorum-node", 12, |s| quorum::node_run(s, cores(), node()).jsonl()),
        ("split", 12, |s| split::run(s, range()).jsonl()),
        ("split-overlap", 12, |s| split::run_overlap(s, range()).jsonl()),
        ("split-resplit", 12, |s| split::run_overlap_resplit(s, node()).jsonl()),
        ("split-cut", 12, |s| split::run_cut_from_the_start(s).jsonl()),
        ("split-late", 12, |s| split::run_late_copy(s, range()).jsonl()),
        ("shard", 12, |s| shard::run(s).jsonl()),
        ("install", 8, |s| format!("{:?}", install::run(s, cores(), node()).records)),
        ("install-joiner", 8, |s| {
            format!("{:?}", install::run_joiner_reseed(s).records)
        }),
        ("reseed", 8, |s| format!("{:?}", reseed::run(s, cores(), node()).records)),
        ("reseed-after-split", 8, |s| {
            format!("{:?}", reseed::run_after_split(s).records)
        }),
        ("reseed-split-after", 8, |s| {
            format!("{:?}", reseed::run_split_after_reseed(s, node()).records)
        }),
        ("reseed-unconfirmable", 8, |s| {
            format!("{:?}", reseed::run_unconfirmable_reads(s, cores()).records)
        }),
    ];
    for (name, seeds, run) in scenarios {
        for (seed, hash) in sweep(seeds, |seed| trace_hash(&run(seed))).iter().enumerate() {
            println!("HASH {name} {seed} {hash}");
        }
    }
}

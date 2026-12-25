//! Probe, never committed: the traces of every run that the scripted client of `sim/split.rs` makes,
//! as hashes, to compare two trees.
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::{seeds, split, sweep};
use moirae_trace::trace_hash;

#[test]
fn late_hashes() {
    let trust = [RangeVariant::TrustStaleDescriptor];
    let both = [RangeVariant::TrustStaleDescriptor, RangeVariant::ApplyIgnoresSpan];
    for (name, range, node) in [
        ("correct", RangeVariants::correct(), NodeVariants::correct()),
        ("trust", RangeVariants::of(&trust), NodeVariants::correct()),
        ("trust and ignore", RangeVariants::of(&both), NodeVariants::correct()),
        (
            "local dropped",
            RangeVariants::correct(),
            NodeVariants::correct().with(NodeVariant::UnheldLocalDropped),
        ),
    ] {
        let hashes = sweep(seeds(), |seed| {
            trace_hash(&split::run_late_copy_with(seed, range, node).jsonl())
        });
        let all = trace_hash(&hashes.join("\n"));
        println!("LATE {name}: {} runs, all {all}, first {:?}", hashes.len(), &hashes[..3]);
    }
}

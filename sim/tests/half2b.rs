//! A review's trial, never merged: the correct node on the seed of check 24's pin.

use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft;

#[test]
fn the_correct_node_on_seed_1684() {
    let report = raft::run_on_the_node(
        1684,
        Variants::default(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    );
    println!("half2b 1684 verdict {:?}", report.check().err());
}

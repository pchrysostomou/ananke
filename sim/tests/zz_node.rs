//! Temporary, never committed: the node's sweep on the leader as found, one hash a run.
use std::collections::hash_map::DefaultHasher;
use std::hash::Hasher as _;

use ananke_raft::core::{Variant, Variants};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::{raft, sweep};

#[test]
fn as_found() {
    let found = Variants::of(&[Variant::TakesWhileItStreams, Variant::WritesDuringAHandOver]);
    let hashes = sweep(1000, |seed| {
        let ran = raft::run_on_the_node(seed, found, NodeVariants::correct(), RangeVariants::correct());
        let mut whole = DefaultHasher::new();
        for record in &ran.records {
            whole.write(format!("{record:?}").as_bytes());
        }
        whole.finish()
    });
    for (i, some) in hashes.chunks(20).enumerate() {
        let line: Vec<String> = some.iter().map(|hash| format!("{hash:016x}")).collect();
        println!("D node {} {}", i * 20, line.join(" "));
    }
}

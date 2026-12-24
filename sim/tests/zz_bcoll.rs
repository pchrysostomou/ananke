//! Temporary, never committed: what the two checks say of the membership runs on the node.
use ananke_raft::core::Variants;
use ananke_sim::raft::{Cluster, Judged};
use ananke_sim::{membership, seeds, sweep};

#[test]
fn zz_judged_membership() {
    let rows = sweep(seeds(), |seed| {
        membership::run_on(Cluster::Node, seed, Variants::default()).judged()
    });
    let mut all = Judged::default();
    for row in &rows {
        match row {
            Ok(judged) => all.add(*judged),
            Err(why) => println!("FACT {why}"),
        }
    }
    println!("FACT {all}");
}

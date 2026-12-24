//! Trial only: check 13 of the checks branch on the walks, with the leader of D-212.
use ananke_sim::returning::{self, JUDGED, Rules};
use ananke_sim::{seeds, sweep};
#[test]
fn walks_with_the_leader_of_the_finished_batch() {
    let all = sweep(seeds(), |seed| {
        (seed * 100..(seed + 1) * 100).filter_map(|at| returning::walk(at, Rules::CORRECT).broken.map(|why| (at, why))).collect::<Vec<_>>()
    });
    let all: Vec<_> = all.into_iter().flatten().collect();
    println!("REV13 walks: {} voters compared, {} walks broken", JUDGED.load(std::sync::atomic::Ordering::Relaxed), all.len());
    for (at, why) in all.iter().take(4) { println!("REV13 walk {at}: {why}"); }
}

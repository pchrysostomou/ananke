//! Trial only: how often the timer check names a node whose deletion is broken.
use ananke_raft::{core::Variants, trial};
use ananke_sim::raft::{Cluster, Report, TimerResets};
use ananke_sim::{membership, seeds, shard, sweep};
fn var(name: &str, or: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| or.to_owned())
}
/// Whether the run was uniform, and if the check names it, the first gap: whether it is the hold's own.
fn named(raft: &Report) -> (bool, Option<bool>) {
    if !raft.uniform() {
        return (false, None);
    }
    let live = raft.ranges_with_a_majority_up();
    let gaps = raft.timer_gaps(TimerResets::ALL);
    (
        true,
        gaps.iter()
            .find(|gap| live.contains(&gap.range))
            .map(|gap| gap.held),
    )
}
#[test]
fn breaks() {
    let what = var("HT_WHAT", "members");
    for plant in var("HT_PLANTS", "0:0").split(',') {
        let (kind, arg) = plant.split_once(':').unwrap();
        trial::set(kind.parse().unwrap(), arg.parse().unwrap());
        let rows = sweep(seeds(), |seed| {
            std::panic::catch_unwind(|| {
                if what == "members" {
                    let run = membership::run_on(Cluster::Node, seed, Variants::correct());
                    named(&Report::over_the_trace(
                        run.seed,
                        run.run.clone(),
                        run.records.clone(),
                    ))
                } else {
                    named(&shard::run(seed).checked)
                }
            })
            .ok()
        });
        let of = |held: bool| -> Vec<usize> {
            rows.iter()
                .enumerate()
                .filter(|(_, r)| matches!(r, Some((_, Some(h))) if *h == held))
                .map(|(n, _)| n)
                .collect()
        };
        let (own, silent) = (of(true), of(false));
        println!(
            "HT|{what}|{plant}|runs {}|uniform {}|stopped {}|acts {}|named {}|by its hold {}|by silence {}",
            rows.len(),
            rows.iter().flatten().filter(|r| r.0).count(),
            rows.iter().filter(|r| r.is_none()).count(),
            trial::acts(),
            own.len() + silent.len(),
            own.len(),
            silent.len()
        );
        println!("HTSEEDS|{what}|{plant}|hold {own:?}|silence {silent:?}");
    }
}

//! Trial only.
use ananke_raft::core::{RaftConfig, Variant};
use ananke_raft::invariants::Checker;
use ananke_sim::raft::Cluster;
use ananke_sim::{membership, sweep, traced};
use std::sync::atomic::Ordering::SeqCst;

fn var(name: &str) -> u64 {
    std::env::var(name).unwrap().parse().unwrap()
}

/// What main's form and the tree's say of `records`, and the verdict of all.
fn says(records: &[ananke_env::sim::TraceRecord]) -> [Option<String>; 3] {
    let voters = usize::try_from(membership::INITIAL_VOTERS).unwrap();
    let mut c = Checker::for_membership(voters, RaftConfig::default().election_ticks.0);
    c.extend(traced(records));
    [c.incoming_voters().err(), c.incoming_voters().err(), c.verdict().err()]
}

fn tell(what: &str, plant: u64, rows: &[[Option<String>; 3]]) {
    let count = |f: &dyn Fn(&[Option<String>; 3]) -> bool| rows.iter().filter(|r| f(r)).count();
    println!(
        "M|{what}|plant {plant}|{} runs|main's form {}|the tree's {}|verdict {}|main's form and not verdict {}|main's form and not the tree's {}",
        rows.len(),
        count(&|r| r[0].is_some()),
        count(&|r| r[1].is_some()),
        count(&|r| r[2].is_some()),
        count(&|r| r[0].is_some() && r[2].is_none()),
        count(&|r| r[0].is_some() && r[1].is_none()),
    );
}

#[test]
fn revs_membership() {
    let n = var("REVS_TO");
    for (name, cluster) in [("one group", Cluster::OneGroup), ("node", Cluster::Node)] {
        for plant in [0, 1, 2, 3, 5] {
            ananke_raft::revs::PLANT.store(plant, SeqCst);
            let rows = sweep(n, |seed| says(&membership::run_on(cluster, seed, Variant::Correct).records));
            tell(name, plant, &rows);
        }
    }
    for plant in [0, 1, 2, 3, 5] {
        ananke_raft::revs::PLANT.store(plant, SeqCst);
        let run = |seed| {
            let correct = ananke_shard::range_variant::RangeVariants::correct();
            std::panic::catch_unwind(|| ananke_sim::r#move::crash_stayer(seed, correct).records).ok()
        };
        let ran = sweep(40, run);
        let rows: Vec<_> = ran.iter().flatten().map(|records| says(records)).collect();
        tell("move", plant, &rows);
    }
}


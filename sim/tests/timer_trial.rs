//! Never committed: what each form of the timer check names, beside the holds of the run.
use ananke_env::TraceEvent as T;
use ananke_raft::{core::Variants, trial};
use ananke_shard::{range_variant::RangeVariants, variant::NodeVariants};
use ananke_sim::raft::{Cluster, HOLD_MS, Report, TimerResets};
use ananke_sim::{membership, shard, sweep};
use std::collections::BTreeMap;

fn var(name: &str, or: &str) -> String { std::env::var(name).unwrap_or_else(|_| or.to_owned()) }
fn plants() -> Vec<(u64, u64)> {
    var("LOOSER_PLANTS", "0:0").split(',').map(|p| { let (k, a) = p.split_once(':').unwrap(); (k.parse().unwrap(), a.parse().unwrap()) }).collect()
}
/// Whether each form names a gap in a range with a majority; the last two: main's form, and the hold's own arm.
/// The holds: how long in ms, and how each ended.
/// Runs with a gap whose range has no majority, and which `check()` passes.
#[test]
fn u_dead_ranges() {
    trial::set(21, 3);
    let seeds: u64 = var("LOOSER_SEEDS", "20").parse().unwrap();
    let rows = sweep(seeds, |seed| {
        let report = shard::run_of(seed, Variants::correct(), NodeVariants::correct(), RangeVariants::correct());
        let raft = &report.checked;
        let (live, gaps) = (raft.ranges_with_a_majority_up(), raft.timer_gaps(TimerResets::ALL));
        let passes = report.check().is_ok();
        let dead = raft.uniform() && !gaps.is_empty() && gaps.iter().all(|gap| !live.contains(&gap.range));
        let mut said = Vec::new();
        if dead && passes {
            let ranges: std::collections::BTreeSet<u64> = gaps.iter().map(|gap| gap.range).collect();
            let impaired = raft.impaired_voters();
            for range in ranges {
                let what: Vec<_> = raft.records.iter().filter_map(|r| match &r.event {
                    T::RaftReplicaRefused { server, range: g } if *g == range => Some(format!("{server} refused")),
                    T::RaftReseeded { server, range: g } if *g == range => Some(format!("{server} reseeded")),
                    T::RaftRefused { server, .. } => Some(format!("node {server} refused")),
                    T::RangeRemoved { range: g, .. } if *g == range => Some(format!("{:?} removed", r.node)),
                    T::RangeCreated { range: g, cause, voters, .. } if *g == range => Some(format!("{:?} created {cause:?} {voters:?}", r.node)),
                    _ => None,
                }).collect();
                said.push(format!("range {range} impaired {:?} gaps {:?} {what:?}", impaired.get(&range), gaps.iter().filter(|g| g.range == range).map(|g| (g.server, g.since, g.at)).collect::<Vec<_>>()));
            }
        }
        (seed, raft.uniform(), !gaps.is_empty(), dead, passes, said)
    });
    let of = |keep: &dyn Fn(&(u64, bool, bool, bool, bool, Vec<String>)) -> bool| rows.iter().filter(|r| keep(r)).map(|r| r.0).collect::<Vec<_>>();
    let excused = of(&|r| r.3 && r.4);
    println!("D|{} uniform, {} of them with a gap, {} with gaps in ranges without a majority alone, {} of these pass: {excused:?}", of(&|r| r.1).len(), of(&|r| r.1 && r.2).len(), of(&|r| r.3).len(), excused.len());
    println!("D|a gap in a range with a majority, and check() passes: {:?}", of(&|r| r.1 && r.2 && !r.3 && r.4));
    for row in rows.iter().filter(|r| !r.5.is_empty()).take(14) { println!("D|{}|{}", row.0, row.5.join(" ; ").chars().take(900).collect::<String>()); }
}

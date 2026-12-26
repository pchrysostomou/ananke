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
/// Trial only: of the runs that HT_SHOW names (sweep:kind:arg:seed), every hold for a deletion of 300 ms and more by its
/// node's clock, and the jobs of other ranges that ended in it.
#[test]
fn shows() {
    use ananke_env::TraceEvent;
    for one in var("HT_SHOW", "").split(',') {
        let part: Vec<&str> = one.split(':').collect();
        let quiet = part.len() > 4;
        trial::set(part[1].parse().unwrap(), part[2].parse().unwrap());
        let seed: u64 = part[3].parse().unwrap();
        let (records, run) = if part[0] == "members" {
            let of = membership::run_on(Cluster::Node, seed, Variants::correct());
            (of.records.clone(), of.run.clone())
        } else {
            let of = shard::run(seed).checked;
            (of.records.clone(), of.run.clone())
        };
        for hold in ananke_sim::raft::deletion_holds(&records, &run) {
            if hold.whole.as_millis() < 300 {
                continue;
            }
            let mut last = "nothing";
            if !quiet { println!("SHOW|{one}|s{} r{} clock {} whole {:?} from its turn {:?} by its clock, ended {}", hold.server, hold.range, hold.clock, hold.whole, hold.from_its_turn, hold.ended); }
            let lasted = hold.whole.div_f64(1.0 + hold.clock as f64 / 1e6);
            for r in &records {
                if r.at < hold.from || r.at.duration_since(hold.from) > lasted {
                    continue;
                }
                let ends = match &r.event {
                    TraceEvent::RaftSnapshot { server, range, taken: false, .. } if r.decided < r.at && *server == hold.server => Some(("an install", *range)),
                    TraceEvent::RangeRemoved { range, .. } if r.node.map(|n| u64::from(n.get())) == Some(hold.server) => Some(("a removal", *range)),
                    _ => None,
                };
                if let Some((what, range)) = ends {
                    if range != hold.range { last = what; }
                    if !quiet { println!("SHOW|{one}|    {what} of range {range} ended {:?} after the hold began", r.at.duration_since(hold.from)); }
                }
            }
            if quiet {
                println!("LOST|{}:{}|{}|turn put off by {last}|from its turn {} 300 ms|own range ends it {}", part[1], part[2], part[3], if hold.from_its_turn.as_nanos() <= 300_000_000 { "within" } else { "past" }, hold.ended);
            }
        }
    }
}

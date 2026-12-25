//! Trial only: which runs each form of the timer check names.
use ananke_env::TraceEvent as T;
use ananke_raft::{core::Variants, trial};
use ananke_shard::range_variant::RangeVariants;
use ananke_sim::raft::{Cluster, RULE, Report, TimerResets};
use ananke_sim::{collection, membership, sweep};
use std::collections::BTreeMap;

fn var(name: &str, or: &str) -> String { std::env::var(name).unwrap_or_else(|_| or.to_owned()) }
struct Row { seed: u64, uniform: bool, forms: Vec<bool>, passes: Option<bool>, longest: u64, holds: usize }
fn row(seed: u64, raft: &Report, passes: Option<bool>) -> Row {
    let live = raft.ranges_with_a_majority_up();
    let named = |resets| raft.timer_gaps(resets).iter().any(|gap| live.contains(&gap.range));
    let uniform = raft.uniform();
    let mut forms = vec![false; 5];
    if uniform {
        forms[0] = named(TimerResets::WITHOUT_COLLECTION_HOLD);
        for rule in 0..4u8 { RULE.set(rule); forms[usize::from(rule) + 1] = named(TimerResets::ALL); }
        RULE.set(0);
    }
    let (mut open, mut longest, mut holds) = (BTreeMap::new(), 0, 0);
    for r in &raft.records {
        let now = r.at.as_nanos();
        let key = match &r.event {
            T::RangeCollectionHeld { server, range } => { open.insert((*server, *range), now); holds += 1; continue }
            T::RangeCollectionReleased { server, range } => (*server, *range),
            T::RangeRemoved { range, .. } => (u64::from(r.node.unwrap().get()), *range),
            _ => continue,
        };
        if let Some(since) = open.remove(&key) { longest = longest.max((now - since) / 1_000_000); }
    }
    Row { seed, uniform, forms, passes, longest, holds }
}
fn tell(what: &str, rows: &[Row]) {
    let of = |keep: &dyn Fn(&Row) -> bool| rows.iter().filter(|r| r.uniform && keep(r)).map(|r| r.seed).collect::<Vec<_>>();
    let count = |i: usize| of(&|r| r.forms[i]).len();
    let alone: Vec<_> = (1..5).map(|i| { let v = of(&|r| r.forms[0] && !r.forms[i]); (v.len(), v.into_iter().take(6).collect::<Vec<_>>()) }).collect();
    let silent = of(&|r| r.forms[0] && !r.forms[1] && r.passes == Some(true)).len();
    println!("F|{what}|{} runs, {} uniform, acts {}|MAIN {} HEAD {} R1 {} R2 {} R3 {}|main alone against head, r1, r2, r3 {alone:?}|of the head's, check() passes {silent}|{} holds, longest ended {} ms",
        rows.len(), of(&|_| true).len(), trial::acts(), count(0), count(1), count(2), count(3), count(4), rows.iter().map(|r| r.holds).sum::<usize>(), rows.iter().map(|r| r.longest).max().unwrap_or(0));
}
#[test]
fn revt_forms() {
    let (from, seeds): (u64, u64) = (var("REVT_FROM", "0").parse().unwrap(), var("REVT_SEEDS", "20").parse().unwrap());
    let what = var("REVT_WHAT", "members");
    for plant in var("REVT_PLANTS", "0:0:0").split(',') {
        let p: Vec<i64> = plant.split(':').map(|n| n.parse().unwrap()).collect();
        trial::set(p[0].unsigned_abs(), p[1].unsigned_abs(), p[2]);
        if what == "members" {
            let rows = sweep(seeds, |i| {
                let r = membership::run_on(Cluster::Node, from + i, Variants::correct());
                row(from + i, &Report::over_the_trace(r.seed, r.run.clone(), r.records.clone()), Some(r.check().is_ok()))
            });
            tell(&format!("members {plant}"), &rows);
            continue;
        }
        let mut total = Vec::new();
        for shape in collection::Shape::ALL {
            let rows: Vec<Row> = sweep(seeds, |i| std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let r = collection::run(from + i, shape, RangeVariants::correct());
                row(from + i, &Report::over_the_trace(r.seed, r.run.clone(), r.records.clone()), None)
            })).ok()).into_iter().flatten().collect();
            total.extend(rows);
        }
        tell(&format!("shapes {plant}"), &total);
    }
}

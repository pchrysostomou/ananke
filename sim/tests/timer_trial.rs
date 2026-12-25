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
const FORMS: [u64; 7] = [u64::MAX, 250, 300, 350, 400, 0, 1];
/// Whether each form names a gap in a range with a majority; the last two: main's form, and the hold's own arm.
fn forms(raft: &Report) -> Vec<bool> {
    let live = raft.ranges_with_a_majority_up();
    let named = |resets| raft.timer_gaps(resets).iter().any(|gap| live.contains(&gap.range));
    FORMS.iter().map(|&ms| match ms {
        0 => named(TimerResets::WITHOUT_COLLECTION_HOLD),
        1 => { HOLD_MS.set(300); raft.timer_gaps(TimerResets::ALL).iter().any(|gap| gap.held && live.contains(&gap.range)) }
        _ => { HOLD_MS.set(ms); named(TimerResets::ALL) }
    }).collect()
}
/// The holds: how long in ms, and how each ended.
fn holds(raft: &Report) -> Vec<(u64, &'static str)> {
    let (mut open, mut done, mut now) = (BTreeMap::new(), Vec::new(), 0);
    for r in &raft.records {
        now = r.at.as_nanos();
        let mut end = |key: (u64, u64), how, open: &mut BTreeMap<(u64, u64), u64>| if let Some(since) = open.remove(&key) { done.push(((now - since) / 1_000_000, how)) };
        match &r.event {
            T::RangeCollectionHeld { server, range } => { open.insert((*server, *range), now); }
            T::RangeCollectionReleased { server, range } => end((*server, *range), "released", &mut open),
            T::RangeRemoved { range, .. } => end((u64::from(r.node.unwrap().get()), *range), "removed", &mut open),
            T::NodeCrashed { node } => { let keys: Vec<_> = open.keys().copied().filter(|k: &(u64, u64)| k.0 == u64::from(node.get())).collect(); for key in keys { end(key, "crash", &mut open) } }
            _ => {}
        }
    }
    done.extend(open.values().map(|since| ((now - since) / 1_000_000, "run's end")));
    done
}
fn tell(what: &str, plant: (u64, u64), rows: Vec<(u64, bool, Vec<bool>, Vec<(u64, &'static str)>)>) {
    let uniform = rows.iter().filter(|r| r.1).count();
    let of = |keep: &dyn Fn(&Vec<bool>) -> bool| -> Vec<u64> { rows.iter().filter(|r| r.1 && keep(&r.2)).map(|r| r.0).collect() };
    let counts: Vec<_> = (0..FORMS.len()).map(|i| of(&|v| v[i]).len()).collect();
    let short = |v: Vec<u64>| (v.len(), v.into_iter().take(8).collect::<Vec<_>>());
    let alone: Vec<_> = (0..5).map(|i| short(of(&|v| v[5] && !v[i]))).collect();
    let mut all: Vec<_> = rows.iter().flat_map(|r| r.3.iter().map(|h| (h.0, r.0, h.1))).collect();
    all.sort_by(|a, b| b.cmp(a));
    let over: Vec<_> = [100, 150, 200, 250, 300].iter().map(|&ms| all.iter().filter(|h| h.0 >= ms).count()).collect();
    println!("F|{what}|{}:{}|{} runs, {uniform} uniform, acts {}|no bound {} b250 {} b300 {} b350 {} b400 {} MAIN {} hold arm {}|main alone against each {alone:?}|main's seeds {:?}|{} holds, >=100/150/200/250/300 ms {over:?}, longest {:?}", plant.0, plant.1, rows.len(), trial::acts(), counts[0], counts[1], counts[2], counts[3], counts[4], counts[5], counts[6], short(of(&|v| v[5])), all.len(), all.iter().take(5).collect::<Vec<_>>());
}
fn row(seed: u64, raft: Report) -> (u64, bool, Vec<bool>, Vec<(u64, &'static str)>) {
    let uniform = raft.uniform();
    (seed, uniform, if uniform { forms(&raft) } else { vec![false; FORMS.len()] }, holds(&raft))
}
#[test]
fn t_forms() {
    use ananke_sim::collection::{self, Shape};
    let (from, seeds): (u64, u64) = (var("LOOSER_FROM", "0").parse().unwrap(), var("LOOSER_SEEDS", "20").parse().unwrap());
    let what = var("LOOSER_WHAT", "members");
    for plant in plants() {
        trial::set(plant.0, plant.1);
        if what == "members" {
            tell(&what, plant, sweep(seeds, |i| { let r = membership::run_on(Cluster::Node, from + i, Variants::correct()); row(from + i, Report::over_the_trace(r.seed, r.run.clone(), r.records.clone())) }));
            continue;
        }
        let (part, of) = what.split_once('/').map_or((0, 1), |(p, of)| (p.parse::<usize>().unwrap(), of.parse::<usize>().unwrap()));
        let mut total = Vec::new();
        for (_, shape) in Shape::ALL.into_iter().enumerate().filter(|(i, _)| i % of == part) {
            let rows: Vec<_> = sweep(seeds, |i| std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| { let r = collection::run(from + i, shape, RangeVariants::correct()); row(from + i, Report::over_the_trace(r.seed, r.run.clone(), r.records.clone())) })).ok()).into_iter().flatten().collect();
            if plant.0 == 0 { tell(&format!("{shape:?}"), plant, rows.clone()); }
            total.extend(rows);
        }
        tell("shapes", plant, total);
    }
}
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

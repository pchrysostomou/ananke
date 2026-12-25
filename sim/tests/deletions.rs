//! Trial only: which runs each form of the timer check names.
use ananke_env::TraceEvent as T;
use ananke_raft::{core::Variants, trial};
use ananke_shard::range_variant::RangeVariants;
use ananke_sim::raft::{Cluster, RULE, Report, SEEN, TimerResets};
use ananke_sim::{collection, membership, sweep};
use std::collections::BTreeMap;

fn var(name: &str, or: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| or.to_owned())
}
struct Row {
    seed: u64,
    uniform: bool,
    forms: Vec<bool>,
    passes: Option<bool>,
    longest: u64,
    holds: usize,
    seen: [u64; 7],
}
fn row(seed: u64, raft: &Report, passes: Option<bool>) -> Row {
    let live = raft.ranges_with_a_majority_up();
    let named = |resets| {
        raft.timer_gaps(resets)
            .iter()
            .any(|gap| live.contains(&gap.range))
    };
    let uniform = raft.uniform();
    let mut forms = vec![false; 3];
    let mut seen = [0; 7];
    if uniform {
        forms[0] = named(TimerResets::WITHOUT_COLLECTION_HOLD);
        SEEN.set([0; 7]);
        forms[1] = named(TimerResets::ALL);
        seen = SEEN.get();
        RULE.set(1);
        forms[2] = named(TimerResets::ALL);
        RULE.set(0);
    }
    let (mut open, mut longest, mut holds) = (BTreeMap::new(), 0, 0);
    for r in &raft.records {
        let now = r.at.as_nanos();
        let key = match &r.event {
            T::RangeCollectionHeld { server, range } => {
                open.insert((*server, *range), now);
                holds += 1;
                continue;
            }
            T::RangeCollectionReleased { server, range } => (*server, *range),
            T::RangeRemoved { range, .. } => (u64::from(r.node.unwrap().get()), *range),
            _ => continue,
        };
        if let Some(since) = open.remove(&key) {
            longest = longest.max((now - since) / 1_000_000);
        }
    }
    Row {
        seed,
        uniform,
        forms,
        passes,
        longest,
        holds,
        seen,
    }
}
fn tell(what: &str, rows: &[Row]) {
    let of = |keep: &dyn Fn(&Row) -> bool| {
        rows.iter()
            .filter(|r| r.uniform && keep(r))
            .map(|r| r.seed)
            .collect::<Vec<_>>()
    };
    let count = |i: usize| of(&|r| r.forms[i]).len();
    let missed = of(&|r| r.forms[0] && !r.forms[1]);
    let alone = of(&|r| r.forms[1] && !r.forms[0]);
    let silent = of(&|r| r.forms[0] && !r.forms[1] && r.passes == Some(true)).len();
    let mine = of(&|r| r.forms[0] && !r.forms[2]);
    let mine_alone = of(&|r| r.forms[2] && !r.forms[0]);
    let all: Vec<u64> = (0..7)
        .map(|i| rows.iter().map(|r| r.seen[i]).sum())
        .collect();
    println!(
        "G|{what}|MAIN {} HEAD {} MINE {}|mine misses {} {:?}, alone {} {:?}|seen [holds, long, endless, second, not up, term in a hold, closes an install's] {all:?}|the head's missed fail another check {}",
        count(0),
        count(1),
        count(2),
        mine.len(),
        mine.iter().take(8).collect::<Vec<_>>(),
        mine_alone.len(),
        mine_alone.iter().take(8).collect::<Vec<_>>(),
        of(&|r| r.forms[0] && !r.forms[1] && r.passes == Some(false)).len()
    );
    println!(
        "F|{what}|{} runs, {} uniform, acts {}|NO EXCUSE {} RULE {}|missed {} {:?}|the rule alone {} {:?}|missed and check() passes {silent}|{} holds, longest ended {} ms",
        rows.len(),
        of(&|_| true).len(),
        trial::acts(),
        count(0),
        count(1),
        missed.len(),
        missed.iter().take(8).collect::<Vec<_>>(),
        alone.len(),
        alone.iter().take(8).collect::<Vec<_>>(),
        rows.iter().map(|r| r.holds).sum::<usize>(),
        rows.iter().map(|r| r.longest).max().unwrap_or(0)
    );
}
/// How long after each release of a collection the replica campaigns, in ms, and how long the hold was.
#[test]
fn waits_after_a_release() {
    trial::set(46, 200, 0);
    let all: Vec<Vec<(u64, u64)>> = sweep(100, |seed| {
        let r = membership::run_on(Cluster::Node, seed, Variants::correct());
        let (mut open, mut free, mut waits) = (BTreeMap::new(), BTreeMap::new(), Vec::new());
        for r in &r.records {
            let now = r.at.as_nanos();
            match &r.event {
                T::RangeCollectionHeld { server, range } => {
                    open.insert((*server, *range), now);
                }
                T::RangeCollectionReleased { server, range } => {
                    if let Some(from) = open.remove(&(*server, *range)) {
                        free.insert((*server, *range), (now, now - from));
                    }
                }
                T::RaftTerm {
                    server,
                    range,
                    role: "pre-candidate",
                    ..
                } => {
                    if let Some((at, held)) = free.remove(&(*server, *range)) {
                        waits.push(((now - at) / 1_000_000, held / 1_000_000));
                    }
                }
                T::NodeCrashed { node } => {
                    let of = u64::from(node.get());
                    free.retain(|k, _| k.0 != of);
                    open.retain(|k, _| k.0 != of);
                }
                _ => {}
            }
        }
        waits
    });
    let all: Vec<(u64, u64)> = all.into_iter().flatten().collect();
    let within = |ms: u64| all.iter().filter(|w| w.0 <= ms).count();
    println!(
        "W|{} releases with a campaign after them, holds of {:?} to {:?} ms|within 1 ms {}, 5 ms {}, 20 ms {}, 100 ms {}, 200 ms {}",
        all.len(),
        all.iter().map(|w| w.1).min(),
        all.iter().map(|w| w.1).max(),
        within(1),
        within(5),
        within(20),
        within(100),
        within(200)
    );
}
#[test]
fn deletions() {
    let (from, seeds): (u64, u64) = (
        var("DEL_FROM", "0").parse().unwrap(),
        var("DEL_SEEDS", "20").parse().unwrap(),
    );
    let what = var("DEL_WHAT", "members");
    for plant in var("DEL_PLANTS", "0:0:0").split(',') {
        let p: Vec<i64> = plant.split(':').map(|n| n.parse().unwrap()).collect();
        trial::set(p[0].unsigned_abs(), p[1].unsigned_abs(), p[2]);
        if what == "members" {
            let rows = sweep(seeds, |i| {
                let r = membership::run_on(Cluster::Node, from + i, Variants::correct());
                row(
                    from + i,
                    &Report::over_the_trace(r.seed, r.run.clone(), r.records.clone()),
                    Some(r.check().is_ok()),
                )
            });
            tell(&format!("members {plant}"), &rows);
            continue;
        }
        let mut total = Vec::new();
        for shape in collection::Shape::ALL {
            let rows: Vec<Row> = sweep(seeds, |i| {
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let r = collection::run(from + i, shape, RangeVariants::correct());
                    row(
                        from + i,
                        &Report::over_the_trace(r.seed, r.run.clone(), r.records.clone()),
                        None,
                    )
                }))
                .ok()
            })
            .into_iter()
            .flatten()
            .collect();
            total.extend(rows);
        }
        tell(&format!("shapes {plant}"), &total);
    }
}

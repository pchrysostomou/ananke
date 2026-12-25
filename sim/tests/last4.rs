//! Trial only: the timer check on whole runs, against a reading of the records of its own.
use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, TraceEvent as T};
use ananke_raft::{core::Variants, trial};
use ananke_shard::range_variant::RangeVariants;
use ananke_sim::raft::{Cluster, LAST, Report, TimerResets};
use ananke_sim::{collection, membership, sweep};
use std::collections::{BTreeMap, BTreeSet};

type Replica = (u64, u64); // range, server
fn var(name: &str, or: &str) -> String { std::env::var(name).unwrap_or_else(|_| or.to_owned()) }
fn ns(t: Instant) -> i128 { i128::from(t.as_nanos()) }

/// A hold, each time in nanoseconds: taken, over, and the time until its end was written down.
#[derive(Clone, Copy, Debug)]
struct Hold { from: i128, until: Option<i128>, lasts: Option<i128> }

/// D-166's words, read forward from every hold: what comes next on that replica says how it went.
fn holds(records: &[TraceRecord]) -> BTreeMap<Replica, Vec<Hold>> {
    // What it is, of which range (a crash: of all), on which server, decided, traced.
    let mut said: BTreeMap<u64, Vec<(char, Option<u64>, i128, i128)>> = BTreeMap::new();
    for r in records {
        let (what, range, server) = match &r.event {
            T::RangeCollectionHeld { server, range } => ('h', Some(*range), *server),
            T::RangeCollectionReleased { server, range } => ('e', Some(*range), *server),
            T::RangeRemoved { range, .. } => ('e', Some(*range), u64::from(r.node.unwrap().get())),
            T::NodeCrashed { node } => ('c', None, u64::from(node.get())),
            _ => continue,
        };
        said.entry(server).or_default().push((what, range, ns(r.decided), ns(r.at)));
    }
    let mut all: BTreeMap<Replica, Vec<Hold>> = BTreeMap::new();
    for (server, said) in said {
        for (i, &(what, range, from, _)) in said.iter().enumerate() {
            if what != 'h' { continue; }
            let next = said[i + 1..].iter().find(|n| n.1.is_none() || n.1 == range);
            let hold = Hold { from, until: next.map(|n| n.2), lasts: next.filter(|n| n.0 == 'e').map(|n| n.3 - from) };
            all.entry((range.unwrap(), server)).or_default().push(hold);
        }
    }
    all
}
#[derive(Default)]
struct Row { seed: u64, main: bool, check: bool, passes: bool, silences: u64, one: u64, two: u64, excused: Vec<(i128, i128, i128)>, wrong: Vec<String>, tight: i128, two_raw: i128, one_raw: i128, longest: i128, holds: u64, kept: u64 }
fn row(seed: u64, raft: &Report, passes: bool) -> Option<Row> {
    if !raft.uniform() { return None; }
    let live = raft.ranges_with_a_majority_up();
    LAST.set(Some(BTreeMap::new()));
    let all = raft.timer_gaps(TimerResets::ALL);
    let last = LAST.replace(Some(BTreeMap::new())).unwrap();
    let without = raft.timer_gaps(TimerResets::WITHOUT_COLLECTION_HOLD);
    let last_without = LAST.replace(None).unwrap();
    let mut row = Row { seed, passes, main: without.iter().any(|g| live.contains(&g.range)), check: all.iter().any(|g| live.contains(&g.range)), ..Row::default() };
    if last != last_without { row.wrong.push("the two forms ask about other silences".into()); }
    let holds = holds(&raft.records);
    let clock = |server: u64, ms: i128| { let ppm = i128::from(raft.schedule.drifts[server as usize - 1]); ms * 1_000_000 * 1_000_000 / (1_000_000 + ppm) };
    let (mut by_main, mut by_check) = (BTreeSet::new(), BTreeSet::new());
    let mut end = 0;
    for (&(range, server, since), &at) in &last {
        let (since_ns, at_ns, bound) = (ns(since), ns(at), clock(server, 400));
        end = end.max(at_ns);
        row.silences += 1;
        let raw = at_ns - since_ns;
        let inside: Vec<&Hold> = holds.get(&(range, server)).into_iter().flatten().filter(|h| h.from <= at_ns && h.until.is_none_or(|u| u > since_ns)).collect();
        let mut less = 0;
        if inside.len() == 1 { row.one += 1; row.one_raw = row.one_raw.max(raw); if let Hold { from, until: Some(until), lasts: Some(lasts) } = *inside[0] { if lasts <= clock(server, 300) { less = (until.min(at_ns) - from.max(since_ns)).max(0); } } }
        if inside.len() > 1 { row.two += 1; row.two_raw = row.two_raw.max(raw); }
        row.tight = row.tight.max((raw - less) * 1_000_000 / bound);
        // The bounds are floats in the check; a silence within a microsecond of its bound is left to it.
        if raw > bound { by_main.insert((range, server, since)); }
        if raw - less > bound { by_check.insert((range, server, since)); }
        if let [one] = inside[..] { if let Some(lasts) = one.lasts { let ppm = raft.schedule.drifts[server as usize - 1]; let theirs = std::time::Duration::from_millis(300).div_f64((1_000_000 + ppm) as f64 / 1_000_000.0).as_nanos() as i128; if (lasts - theirs).abs() <= 5 { println!("L4|seed {seed}|{range}.{server} since {since:?}: the hold lasted {lasts} ns, its bound is {theirs} ns, mine {} ns, silent {raw} ns", clock(server, 300)); } } }
        if raw > bound && raw - less <= bound { row.excused.push((raw / 1000, less / 1000, inside[0].lasts.unwrap() / 1000)); }
    }
    let said = |gaps: &[ananke_sim::raft::TimerGap], held: bool| gaps.iter().filter(|g| g.held == held).map(|g| (g.range, g.server, g.since)).collect::<BTreeSet<_>>();
    if said(&without, false) != by_main { row.wrong.push(format!("without the holds {:?} and I say {by_main:?}", said(&without, false))); }
    if said(&all, false) != by_check { row.wrong.push(format!("the check {:?} and I say {by_check:?}", said(&all, false))); }
    let end = raft.records.iter().map(|r| ns(r.decided)).max().unwrap_or(0).max(end);
    let mut kept = BTreeSet::new();
    for (&(range, server), holds) in &holds {
        for h in holds {
            row.holds += 1;
            row.longest = row.longest.max(h.lasts.unwrap_or(0));
            if h.lasts.is_none() && h.until.unwrap_or(end) - h.from > clock(server, 400) { kept.insert((range, server, Instant::from_nanos(u64::try_from(h.from).unwrap()))); }
        }
    }
    row.kept = kept.len() as u64;
    if said(&all, true) != kept { row.wrong.push(format!("held {:?} and I say {kept:?}", said(&all, true))); }
    Some(row)
}
fn tell(what: &str, rows: &[Row]) {
    let n = |keep: &dyn Fn(&Row) -> bool| rows.iter().filter(|r| keep(r)).count();
    let sum = |of: &dyn Fn(&Row) -> u64| rows.iter().map(|r| of(r)).sum::<u64>();
    let max = |of: &dyn Fn(&Row) -> i128| rows.iter().map(|r| of(r)).max().unwrap_or(0);
    let missed: Vec<u64> = rows.iter().filter(|r| r.main && !r.check).map(|r| r.seed).collect();
    let alone: Vec<u64> = rows.iter().filter(|r| r.check && !r.main).map(|r| r.seed).collect();
    let excused: Vec<_> = rows.iter().flat_map(|r| r.excused.iter().map(move |e| (r.seed, *e))).collect();
    println!("L4|{what}|{} uniform, acts {}|main {} check {}|missed {} (check() passes {}) {:?}|alone {} {:?}|holds {} longest {} us, held gaps {}|silences {}, with one hold {} (longest {} us), with more {} (longest {} us)|tightest {} ppm of the bound|excused {}: least rest {:?} us, longest hold {:?} us, most left out {:?} us|WRONG {}",
        rows.len(), trial::acts(), n(&|r| r.main), n(&|r| r.check), missed.len(), n(&|r| r.main && !r.check && r.passes), missed.iter().take(5).collect::<Vec<_>>(), alone.len(), alone.iter().take(5).collect::<Vec<_>>(),
        sum(&|r| r.holds), max(&|r| r.longest) / 1000, sum(&|r| r.kept), sum(&|r| r.silences), sum(&|r| r.one), max(&|r| r.one_raw) / 1000, sum(&|r| r.two), max(&|r| r.two_raw) / 1000, max(&|r| r.tight),
        excused.len(), excused.iter().map(|e| e.1.0 - e.1.1).min(), excused.iter().map(|e| e.1.2).max(), excused.iter().map(|e| e.1.1).max(), n(&|r| !r.wrong.is_empty()));
    for r in rows.iter().filter(|r| !r.wrong.is_empty()).take(5) { println!("L4|{what}|seed {} WRONG {:?}", r.seed, r.wrong); }
}
#[test]
fn last4() {
    let (from, seeds): (u64, u64) = (var("L4_FROM", "0").parse().unwrap(), var("L4_SEEDS", "20").parse().unwrap());
    let what = var("L4_WHAT", "members");
    for plant in var("L4_PLANTS", "0:0:0").split(',') {
        let p: Vec<i64> = plant.split(':').map(|n| n.parse().unwrap()).collect();
        trial::set(p[0].unsigned_abs(), p[1].unsigned_abs(), p[2]);
        if what == "longest" {
            let found = sweep(seeds, |i| {
                let r = membership::run_on(Cluster::Node, from + i, Variants::correct());
                let policy = Report::over_the_trace(r.seed, r.run.clone(), r.records.clone()).uniform();
                let all: Vec<_> = holds(&r.records).into_iter().flat_map(|(who, holds)| holds.into_iter().filter_map(move |h| h.lasts.map(|l| (l, who, h.from)))).collect();
                (from + i, policy, all)
            });
            let mut long: Vec<_> = found.iter().flat_map(|(seed, uniform, all)| all.iter().map(move |h| (h.0, *seed, *uniform, h.1, h.2))).collect();
            long.sort();
            println!("L4|longest from {from}|{} holds|(ns, seed, uniform, (range, server), taken) {:?}", long.len(), long.iter().rev().take(4).collect::<Vec<_>>());
            continue;
        }
        if what == "members" {
            let rows = sweep(seeds, |i| {
                let r = membership::run_on(Cluster::Node, from + i, Variants::correct());
                row(from + i, &Report::over_the_trace(r.seed, r.run.clone(), r.records.clone()), r.check().is_ok())
            });
            tell(&format!("members {plant} from {from}"), &rows.into_iter().flatten().collect::<Vec<_>>());
            continue;
        }
        let mut total = Vec::new();
        for shape in collection::Shape::ALL {
            total.extend(sweep(seeds, |i| std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let r = collection::run(from + i, shape, RangeVariants::correct());
                row(from + i, &Report::over_the_trace(r.seed, r.run.clone(), r.records.clone()), false)
            })).ok().flatten()).into_iter().flatten());
        }
        tell(&format!("shapes {plant} from {from}"), &total);
    }
}

//! Never committed: which runs fail under which plant, and by what.
use std::collections::BTreeMap;

use ananke_env::sim::TraceRecord;
use ananke_raft::core::{Variant, Variants};
use ananke_raft::invariants::{Checker, Traced};
use ananke_raft::trial;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::Cluster;
use ananke_sim::raft::{self, TimerResets};
use ananke_sim::{membership, shard, sweep};

fn var(name: &str, or: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| or.to_owned())
}

/// The plants asked for: kind:argument, with a comma between two.
fn plants() -> Vec<(u64, u64)> {
    let text = var("LOOSER_PLANTS", "0:0");
    let one = |p: &str| {
        let (kind, arg) = p.split_once(':').expect("kind:argument");
        (kind.parse().unwrap(), arg.parse().unwrap())
    };
    text.split(',').map(one).collect()
}

fn traced(record: &TraceRecord) -> Traced<'_> {
    Traced::new(record.node.map(|node| u64::from(node.get())), &record.event)
}

fn seeds() -> u64 {
    var("LOOSER_SEEDS", "20").parse().unwrap()
}

/// The rules of the batch's core taken out again.
const OLD: &[Variant] = &[
    Variant::LeaseOutlivesHandOver,
    Variant::HandOverMarkKept,
    Variant::PromiseForgottenAtStart,
    Variant::PromiseForgottenAtAnswer,
    Variant::LateTicksAfterMessages,
    Variant::DeposedLeaderStandsAtOnce,
    Variant::LeftOutNeverStands,
    Variant::SilentServerKeepsItsLeader,
    Variant::ReseededCountsAtOnce,
    Variant::ReseededToldAtOnce,
    Variant::AnswerToAnEarlierTermCounts,
];

fn variants() -> Variants {
    named(&var("LOOSER_CORE", "correct"))
}

fn named(core: &str) -> Variants {
    match core {
        "ignores" => Variants::of(&[Variant::IgnoreIncarnation]),
        "ignores-all" => Variants::of(&[Variant::IgnoreIncarnation, Variant::ReseededCountsAtOnce]),
        "before-212" => Variants::of(&[Variant::ReseededCountsAtOnce]),
        "shared-dir" => Variants::of(&[Variant::SharedSnapshotDir]),
        "shared-dir-ignores" => {
            Variants::of(&[Variant::SharedSnapshotDir, Variant::IgnoreIncarnation])
        }
        "shared-dir-old" => Variants::of(&[OLD, &[Variant::SharedSnapshotDir]].concat()),
        "shared-dir-ignores-old" => Variants::of(
            &[
                OLD,
                &[Variant::SharedSnapshotDir, Variant::IgnoreIncarnation],
            ]
            .concat(),
        ),
        "old" => Variants::of(OLD),
        "correct" => Variants::correct(),
        other => panic!("no such core: {other}"),
    }
}

/// A verdict without its numbers.
fn kind(verdict: &str) -> String {
    let text = verdict.split_once(": ").map_or(verdict, |(_, rest)| rest);
    let mut out = String::new();
    for c in text.chars() {
        if c.is_ascii_digit() {
            if !out.ends_with('#') {
                out.push('#');
            }
        } else {
            out.push(c);
        }
    }
    out.chars().take(90).collect()
}

/// One property of the runs: how many have it, which first, and by what.
fn show(plant: (u64, u64), what: &str, runs: usize, rows: &[(u64, String)]) {
    let mut by: BTreeMap<String, u64> = BTreeMap::new();
    for (_, why) in rows {
        *by.entry(kind(why)).or_default() += 1;
    }
    let first: Vec<u64> = rows.iter().map(|r| r.0).take(12).collect();
    println!(
        "L|{}:{}|{what}|{} of {runs}|first {first:?}",
        plant.0,
        plant.1,
        rows.len()
    );
    for (why, count) in by {
        println!("L|{}:{}|{what}|{count} x {why}", plant.0, plant.1);
    }
}

type Rows = Vec<(u64, String)>;

fn split(found: Vec<(u64, Vec<(&'static str, String)>)>) -> (usize, BTreeMap<&'static str, Rows>) {
    let runs = found.len();
    let mut by: BTreeMap<&'static str, Rows> = BTreeMap::new();
    for (seed, facts) in found {
        for (what, why) in facts {
            by.entry(what).or_default().push((seed, why));
        }
    }
    (runs, by)
}

fn tell(plant: (u64, u64), found: Vec<(u64, Vec<(&'static str, String)>)>) {
    let (runs, by) = split(found);
    println!("L|{}:{}|acts|{}", plant.0, plant.1, trial::acts());
    if by.is_empty() {
        println!("L|{}:{}|nothing in {runs} runs", plant.0, plant.1);
    }
    for (what, rows) in by {
        show(plant, what, runs, &rows);
    }
}

#[test]
fn a_sharded() {
    for plant in plants() {
        trial::set(plant.0, plant.1);
        let found = sweep(seeds(), |seed| {
            let report = shard::run_of(
                seed,
                variants(),
                NodeVariants::correct(),
                RangeVariants::correct(),
            );
            let mut facts = Vec::new();
            if let Err(why) = report.check() {
                facts.push(("check", why));
            }
            for (what, lags) in [
                ("lags asked", report.meta_lags_asked()),
                ("lags excused", report.meta_lags_excused()),
            ] {
                if !lags.is_empty() {
                    facts.push((what, format!("x: {what}")));
                }
            }
            let halves = report.right_halves();
            let ids: Vec<_> = halves.keys().copied().collect();
            if seed < 3 {
                println!("L|right halves of seed {seed}: {ids:?}");
            }
            for half in halves.values().filter(|half| half.excused()) {
                if !(&half.others - &half.quarantined).is_empty() {
                    facts.push(("excused by the new readings alone", format!("x: {half:?}")));
                }
            }
            let mut checker = Checker::for_membership(5, 10);
            checker.extend(report.checked.records.iter().map(traced));
            if let Err(why) = checker.incoming_voters() {
                facts.push(("check 13", why));
            }
            if let Err(why) = checker.old_incoming_voters() {
                facts.push(("check 13 of main", why));
            }
            if checker.incoming_judged().voters > 0 {
                facts.push(("voters judged", "x: some".to_owned()));
            }
            for (what, checker) in [
                ("commit check", Checker::new(5)),
                ("commit check of main", Checker::new(5).counting_servers()),
            ] {
                let mut checker = checker;
                checker.extend(report.checked.records.iter().map(traced));
                if let Err(why) = checker.verdict() {
                    facts.push((what, why));
                }
            }
            (seed, facts)
        });
        tell(plant, found);
    }
}

#[test]
fn b_members() {
    for plant in plants() {
        trial::set(plant.0, plant.1);
        let found = sweep(seeds(), |seed| {
            let report = membership::run_on(Cluster::Node, seed, variants());
            let mut facts = Vec::new();
            if let Err(why) = report.check() {
                facts.push(("check", why));
            }
            let raft =
                raft::Report::over_the_trace(seed, report.run.clone(), report.records.clone());
            holds(&raft, &mut facts);
            (seed, facts)
        });
        tell(plant, found);
    }
}

fn holds(raft: &raft::Report, facts: &mut Vec<(&'static str, String)>) {
    if !raft.uniform() {
        return;
    }
    facts.push(("uniform", "x: run".to_owned()));
    if !raft.timer_gaps(TimerResets::ALL).is_empty() {
        facts.push(("timer check", "x: a gap".to_owned()));
    }
    if !raft
        .timer_gaps(TimerResets::WITHOUT_COLLECTION_HOLD)
        .is_empty()
    {
        facts.push(("timer check without the hold", "x: a gap".to_owned()));
    }
    if let Ok(judged) = raft.judged(&std::collections::BTreeSet::new()) {
        if judged.holds > 0 {
            facts.push(("a hold", "x: some".to_owned()));
        }
        if judged.let_go > 0 {
            facts.push(("let go", "x: some".to_owned()));
        }
        if judged.longest_hold > std::time::Duration::from_millis(400) {
            facts.push(("a hold over 400 ms", "x: some".to_owned()));
        }
    }
}

#[test]
fn c_collections() {
    use ananke_sim::collection::{self, Shape};
    for plant in plants() {
        trial::set(plant.0, plant.1);
        let shapes = Shape::ALL.len() as u64;
        let found = sweep(seeds(), |seed| {
            let shape = Shape::ALL[(seed % shapes) as usize];
            let ran = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                collection::run(seed, shape, RangeVariants::correct())
            }));
            let mut facts = Vec::new();
            let Ok(report) = ran else {
                facts.push(("panics", format!("x: {shape:?}")));
                return (seed, facts);
            };
            if let Err(why) = report.check() {
                facts.push(("check", why));
            }
            let raft =
                raft::Report::over_the_trace(seed, report.run.clone(), report.records.clone());
            holds(&raft, &mut facts);
            (seed, facts)
        });
        tell(plant, found);
    }
}

/// The one-group sweep under each core of LOOSER_CORES.
#[test]
fn d_one_group() {
    for core in var("LOOSER_CORES", "shared-dir").split(',') {
        println!("L|core {core}");
        let found = sweep(seeds(), |seed| {
            let mut facts = Vec::new();
            if let Err(why) = raft::run(seed, named(core)).check() {
                facts.push(("check", why));
            }
            (seed, facts)
        });
        tell((0, 0), found);
    }
}

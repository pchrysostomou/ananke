//! NOT FOR MERGE. PROPOSED D-150's measurement probe (#231): the meta convergence bound's
//! lateness read from the last fault's heal (the fix) beside the liveness window's start it read
//! before, on the correct sharded sweep's two schedules and under `MetaOverwritesByArrival`.
//!
//! Run it in release, one test at a time so the lines do not interleave:
//! `ANANKE_SEEDS=<n> cargo test -p ananke-sim --all-features --release --test zz_probe_d150 --
//! --nocapture --exact --test-threads=1 probe_correct_draw probe_correct_plain`. Every line it
//! prints starts with `probe <name>:`; it asserts nothing, so a correct seed that trips the
//! corrected arm is printed, not panicked on.
//!
//! Run it by that command and no other. Its tests are in no row of `scripts/nightly-shards.txt`,
//! so while this file is in `sim/tests`, `scripts/check-nightly-shards.sh` fails, and with it
//! `scripts/gate.sh` and CI's test job; the nightly's `rest` job would run it at 10 000 seeds,
//! its lines interleaved.
//!
//! The bound is asked as `Report::check` asks it: only of a run that was not stopped, whose
//! descriptors would otherwise read as never named. A stopped run fails the verdict line, is
//! printed on a line of its own, and is counted by neither reading of the bound.

use std::collections::BTreeSet;
use std::time::Duration;

use ananke_raft::core::Variants;
use ananke_shard::invariants::{self, Fold};
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::NodeVariants;
use ananke_sim::shard;
use ananke_sim::{seeds, sweep};

/// How close to the bound a lag from the heal is printed one by one: three quarters of it.
const NEAR: Duration = Duration::from_millis(1500);

struct Lag {
    seed: u64,
    range: u64,
    generation: u64,
    new: Option<Duration>,
    old: Option<Duration>,
    owed_after_heal: Duration,
    window: Duration,
}

struct Seen {
    seed: u64,
    uniform: bool,
    verdict: Result<(), String>,
    stopped: Option<String>,
    new_bound: Result<(), String>,
    old_bound: Result<(), String>,
    /// How far past the last fault's heal the liveness window opened: the schedule's steps after
    /// the heal and the driver's drain together, not the drain alone.
    window: Duration,
    lags: Vec<Lag>,
    excused: usize,
}

/// The bound as it read before the fix: the same asked ranges, their lags from `checked.last_heal`.
fn old_bound(report: &shard::Report) -> (Result<(), String>, Vec<shard::MetaLag>) {
    let asked: BTreeSet<u64> = report.meta_lags_asked().iter().map(|l| l.range).collect();
    let old: Vec<shard::MetaLag> = shard::meta_lags_of(report.records(), report.checked.last_heal)
        .into_iter()
        .filter(|l| asked.contains(&l.range))
        .collect();
    let bound = shard::meta_convergence_bound();
    for lag in &old {
        match lag.lag() {
            Some(took) if took <= bound => {}
            Some(took) => {
                return (
                    Err(format!(
                        "seed {}: late: range {} {took:?}",
                        report.seed, lag.range
                    )),
                    old,
                );
            }
            None => {
                return (
                    Err(format!(
                        "seed {}: never named: range {}",
                        report.seed, lag.range
                    )),
                    old,
                );
            }
        }
    }
    (Ok(()), old)
}

fn seen_of(seed: u64, report: &shard::Report) -> Seen {
    let verdict = report
        .check()
        .and_then(|()| report.checked.right_half_held());
    let window = report
        .checked
        .last_heal
        .duration_since(report.last_fault_healed);
    if let Some(why) = &report.checked.stopped {
        // `Report::check` asks the bound only of a run that was not stopped.
        return Seen {
            seed,
            uniform: report.checked.uniform(),
            verdict,
            stopped: Some(why.clone()),
            new_bound: Ok(()),
            old_bound: Ok(()),
            window,
            lags: Vec::new(),
            excused: 0,
        };
    }
    let (old_verdict, old) = old_bound(report);
    let new = report.meta_lags_asked();
    let lags = new
        .iter()
        .map(|lag| {
            let before = old.iter().find(|o| o.range == lag.range).expect("same set");
            Lag {
                seed,
                range: lag.range,
                generation: lag.generation,
                new: lag.lag(),
                old: before.lag(),
                owed_after_heal: lag.due.duration_since(report.last_fault_healed),
                window,
            }
        })
        .collect();
    Seen {
        seed,
        uniform: report.checked.uniform(),
        verdict,
        stopped: None,
        new_bound: report.meta_converges(),
        old_bound: old_verdict,
        window,
        lags,
        excused: report.meta_lags_excused().len(),
    }
}

fn print(name: &str, seen: &[Seen]) {
    let bound = shard::meta_convergence_bound();
    let failed: Vec<&String> = seen
        .iter()
        .filter_map(|s| s.verdict.as_ref().err())
        .collect();
    let new_failed: Vec<&String> = seen
        .iter()
        .filter_map(|s| s.new_bound.as_ref().err())
        .collect();
    let old_failed: Vec<&String> = seen
        .iter()
        .filter_map(|s| s.old_bound.as_ref().err())
        .collect();
    println!(
        "probe {name}: {} seeds, {} uniform; verdict failed on {}: {failed:?}",
        seen.len(),
        seen.iter().filter(|s| s.uniform).count(),
        failed.len()
    );
    let stopped: Vec<(u64, &String)> = seen
        .iter()
        .filter_map(|s| s.stopped.as_ref().map(|why| (s.seed, why)))
        .collect();
    println!(
        "probe {name}: stopped early, so the bound not asked, on {}: {stopped:?}",
        stopped.len()
    );
    println!(
        "probe {name}: the bound from the heal failed {} seeds {:?}: {new_failed:?}; from the \
         window's start failed {}: {old_failed:?}",
        new_failed.len(),
        seen.iter()
            .filter(|s| s.new_bound.is_err())
            .map(|s| s.seed)
            .collect::<Vec<_>>(),
        old_failed.len()
    );
    let lags: Vec<&Lag> = seen.iter().flat_map(|s| &s.lags).collect();
    let unnamed = lags.iter().filter(|l| l.new.is_none()).count();
    let from_heal = lags.iter().filter(|l| l.owed_after_heal.is_zero()).count();
    let mut new: Vec<Duration> = lags.iter().filter_map(|l| l.new).collect();
    let mut old: Vec<Duration> = lags.iter().filter_map(|l| l.old).collect();
    new.sort_unstable();
    old.sort_unstable();
    println!(
        "probe {name}: asked of {} descriptors on {} seeds, {from_heal} owed from the heal and {} \
         from their statement after it, {unnamed} never named; {} excused",
        lags.len(),
        seen.iter().filter(|s| !s.lags.is_empty()).count(),
        lags.len() - from_heal,
        seen.iter().map(|s| s.excused).sum::<usize>(),
    );
    let worst = new.last().copied();
    println!(
        "probe {name}: from the heal: median {:?}, p90 {:?}, p99 {:?}, p99.9 {:?}, worst \
         {worst:?}, over the bound {}; least margin to the bound {:?}",
        new.get(new.len() / 2),
        new.get(new.len() * 9 / 10),
        new.get(new.len() * 99 / 100),
        new.get(new.len() * 999 / 1000),
        new.iter().filter(|l| **l > bound).count(),
        worst.map(|w| bound.checked_sub(w)),
    );
    println!(
        "probe {name}: from the window's start: median {:?}, p99 {:?}, worst {:?}",
        old.get(old.len() / 2),
        old.get(old.len() * 99 / 100),
        old.last(),
    );
    let moved = lags.iter().filter(|l| l.new != l.old).count();
    let nonzero = lags
        .iter()
        .filter(|l| l.new.is_some_and(|d| !d.is_zero()))
        .count();
    let over = |t: u64| {
        lags.iter()
            .filter(|l| l.new.is_some_and(|d| d > Duration::from_millis(t)))
            .count()
    };
    println!(
        "probe {name}: lags the clock moved {moved}; nonzero from the heal {nonzero}; over 500 ms \
         {}, over 1 s {}, over 1.5 s {}",
        over(500),
        over(1000),
        over(1500)
    );
    let near: Vec<(u64, u64, u64, Duration)> = lags
        .iter()
        .filter_map(|l| {
            l.new
                .filter(|d| *d > NEAR)
                .map(|d| (l.seed, l.range, l.generation, d))
        })
        .collect();
    println!(
        "probe {name}: near the bound, over {NEAR:?} from the heal, as (seed, range, generation, \
         lag): {} {near:?}",
        near.len()
    );
    let mut worst: Vec<&&Lag> = lags.iter().filter(|l| l.new.is_some()).collect();
    worst.sort_by_key(|l| std::cmp::Reverse(l.new));
    for l in worst.iter().take(12) {
        println!(
            "probe {name}: worst: seed {} range {} gen {}: from the heal {:?}, from the window's \
             start {:?}, owed {:?} past the heal, window opened {:?} past the heal",
            l.seed, l.range, l.generation, l.new, l.old, l.owed_after_heal, l.window
        );
    }
    let mut windows: Vec<Duration> = seen
        .iter()
        .filter(|s| s.stopped.is_none())
        .map(|s| s.window)
        .collect();
    windows.sort_unstable();
    println!(
        "probe {name}: the window's start past the heal, by the steps after it and the drain, on \
         the runs not stopped: median {:?}, p90 {:?}, worst {:?}; over 0 on {}, over 1 s on {}, \
         over 2 s on {} seeds",
        windows.get(windows.len() / 2),
        windows.get(windows.len() * 9 / 10),
        windows.last(),
        windows.iter().filter(|d| !d.is_zero()).count(),
        windows
            .iter()
            .filter(|d| **d > Duration::from_secs(1))
            .count(),
        windows
            .iter()
            .filter(|d| **d > Duration::from_secs(2))
            .count(),
    );
}

fn correct_on(name: &str, schedule: fn(u64) -> shard::Schedule) {
    let seen = sweep(seeds(), |seed| {
        let report = shard::run_with(
            seed,
            schedule(seed),
            Variants::default(),
            NodeVariants::correct(),
            RangeVariants::correct(),
        );
        seen_of(seed, &report)
    });
    print(name, &seen);
}

#[test]
fn probe_correct_draw() {
    correct_on("draw", shard::Schedule::draw);
}

#[test]
fn probe_correct_plain() {
    correct_on("plain", shard::Schedule::plain);
}

/// `MetaOverwritesByArrival` as its test in `sim/tests/shard.rs` runs it, each run to its end,
/// with the bound read both ways on the same runs: up to the thousand, at every tier.
#[test]
fn probe_meta_overwrites_by_arrival() {
    let run = seeds().min(1000);
    let found = sweep(run, |seed| {
        let report = shard::run_to_the_end(
            seed,
            Variants::default(),
            NodeVariants::correct(),
            RangeVariants::of(&[RangeVariant::MetaOverwritesByArrival]),
        );
        let (old, _) = old_bound(&report);
        (
            invariants::folded(report.records())
                .verdict_of(Fold::MetaNeverGoesBack)
                .is_err(),
            report.meta_converges(),
            old,
            report.meta_reorders().iter().any(|r| r.reordered),
        )
    });
    let arm = |r: &Result<(), String>| match r {
        Ok(()) => "passed",
        Err(e) if e.contains("does not name") || e.contains("never named") => "never named",
        Err(_) => "late",
    };
    let new: Vec<u64> = (0u64..)
        .zip(&found)
        .filter(|(_, f)| f.1.is_err())
        .map(|(s, _)| s)
        .collect();
    let old: Vec<u64> = (0u64..)
        .zip(&found)
        .filter(|(_, f)| f.2.is_err())
        .map(|(s, _)| s)
        .collect();
    let gained: Vec<u64> = new.iter().filter(|s| !old.contains(s)).copied().collect();
    let lost: Vec<u64> = old.iter().filter(|s| !new.contains(s)).copied().collect();
    let late_new = found.iter().filter(|f| arm(&f.1) == "late").count();
    let late_old = found.iter().filter(|f| arm(&f.2) == "late").count();
    println!(
        "probe MOB: {run} seeds; check 16 on {}; reordered {}; the bound from the heal on {} \
         ({} of them by the lateness arm, {} reordered), from the window's start on {} ({} by \
         the lateness arm, {} reordered); gained {gained:?}; lost {lost:?}",
        found.iter().filter(|f| f.0).count(),
        found.iter().filter(|f| f.3).count(),
        new.len(),
        late_new,
        found.iter().filter(|f| f.3 && f.1.is_err()).count(),
        old.len(),
        late_old,
        found.iter().filter(|f| f.3 && f.2.is_err()).count(),
    );
    for (seed, f) in (0u64..).zip(&found) {
        if f.1.is_err() && f.2.is_ok() {
            println!("probe MOB: gained seed {seed}: {:?}", f.1);
        }
    }
}

/// Seed 1137's pin (D-142) on the clock the fix reads: its failure without #220's exception,
/// and range 51's wait read from the last fault's heal and from the window's start.
#[test]
fn probe_seed_1137() {
    let report = shard::run(1137);
    println!(
        "probe 1137: the last fault healed at {:?}, the window opens at {:?}; with the \
         exception {:?}; without it {:?}",
        report.last_fault_healed,
        report.checked.last_heal,
        report.meta_converges(),
        report.meta_converges_without_the_exception(),
    );
    let old = shard::meta_lags_of(report.records(), report.checked.last_heal);
    for lag in report.meta_lags().iter().filter(|lag| lag.range == 51) {
        let before = old
            .iter()
            .find(|o| o.range == 51)
            .expect("range 51 either way");
        println!(
            "probe 1137: range 51 at generation {}: owed from the heal's reading at {:?}, from \
             the window's start at {:?}; named {:?}",
            lag.generation, lag.due, before.due, lag.named
        );
    }
}

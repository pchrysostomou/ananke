//! Large values written to one range at once reach the followers that lack them (`sim/large.rs`; RAFT.md §1).
// D-329

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use ananke_raft::core::{Variant, Variants};
use ananke_sim::large::{BACK, Lack, Large, run};
use ananke_sim::{seeds, sweep, verdict};

/// The most runs of a sweep, at any tier. What it asks holds on every run by itself.
const CAP: u64 = 1_000;
/// The runs of the known-broken server.
const BROKEN: u64 = 50;

fn of(name: &str, seed: u64, lack: Lack, variants: Variants) -> Large {
    let run = run(seed, lack, variants);
    println!(
        "{name} {lack:?} {seed}: written in {:?}, had by all {:?} later, never sent to {:?}: {:?}",
        run.took.0,
        run.took.1,
        run.never_sent,
        run.check()
    );
    run
}

/// Every write is answered, and every server has them all within [`BACK`].
fn holds(lack: Lack) {
    let (written, had) = (AtomicU64::new(0), AtomicU64::new(0));
    let runs = sweep(seeds().min(CAP), |seed| {
        let run = of("correct", seed, lack, Variants::correct());
        let nanos = |took: Duration| u64::try_from(took.as_nanos()).expect("small");
        written.fetch_max(nanos(run.took.0), Ordering::Relaxed);
        had.fetch_max(nanos(run.took.1), Ordering::Relaxed);
        run.check()
    });
    verdict(&runs).expect("large values reach every server, on every seed");
    println!(
        "{lack:?}: the longest of {} runs wrote for {:?} and needed {:?} of {BACK:?} after that",
        runs.len(),
        Duration::from_nanos(written.into_inner()),
        Duration::from_nanos(had.into_inner())
    );
}

/// A server was away while eighty clients wrote large values. It has them all soon after it is back.
#[test]
fn a_server_that_was_away_gets_large_values_that_it_lacks() {
    holds(Lack::One);
}

/// Two hundred clients write large values at the same moment, and both followers lack most of them at
/// once. Every write is answered.
#[test]
fn large_values_that_both_followers_lack_are_committed() {
    holds(Lack::Both);
}

/// A leader that counts entries and not bytes makes an append that fits no frame. Where one server was
/// away, that server gets nothing more. Where both followers lack the values, no write is answered any
/// more. It is caught on each seed where it made such an append, which is nearly every one.
#[test]
fn an_append_cut_by_its_entries_alone_is_caught() {
    for (lack, lacking, words) in [
        (Lack::One, 1, "server 3 lacks what was committed"),
        (Lack::Both, 2, " writes have no answer"),
    ] {
        let mut came_about = 0;
        let runs = seeds().min(BROKEN);
        for seed in 0..runs {
            let run = of("broken", seed, lack, Variant::AppendCutByCount.into());
            if run.never_sent.len() < lacking {
                continue;
            }
            came_about += 1;
            let why = run
                .check()
                .expect_err("an append that fits no frame is never sent");
            assert!(why.ends_with(words), "{lack:?} {seed}: {why}");
            let broken = run.broken.unwrap_or_default();
            assert!(
                broken.starts_with("every message fits a frame: "),
                "{lack:?} {seed}: {broken}"
            );
        }
        println!("{lack:?}: {came_about} of {runs} runs had an append that fits no frame");
        assert!(
            came_about * 10 >= runs * 9,
            "{lack:?}: {came_about} of {runs}"
        );
    }
}

//! A range is copied when a server needs the copy, and not before (`sim/copies.rs`; RAFT.md §1).
// D-301

use std::sync::atomic::{AtomicUsize, Ordering};

use ananke_raft::core::Variant;
use ananke_sim::copies::{Copies, Setup, run};
use ananke_sim::{seeds, sweep, verdict};

/// The most runs of the sweep, at any tier. A run is about twelve simulated seconds, and what it
/// asks holds on every run by itself.
const CAP: u64 = 1_000;
/// The runs of each known-broken setup.
const BROKEN: u64 = 20;

/// The run of `seed`. On every other seed the two servers that stay start again as the third comes
/// back.
fn of(name: &str, seed: u64, setup: Setup) -> Copies {
    let copies = run(seed, setup, seed % 2 == 1);
    println!("{name}: {}", copies.figures());
    copies
}

/// While a server is away, however long, no range is copied. When it is back, each range that it
/// needs is copied then and no other, and it has everything soon, whether the leader stayed or
/// started again with a record alone. A log that is over its bound is cut in time, and while a server
/// is away one that is over four times the bound. A server that crashes in the step in which it cuts a
/// log has the record that stands in for it on its disk.
#[test]
fn a_server_that_is_away_costs_no_copy_and_gets_its_copies_when_it_is_back() {
    let copied = AtomicUsize::new(0);
    let runs = sweep(seeds().min(CAP), |seed| {
        let run = of("correct", seed, Setup::correct());
        copied.fetch_add(run.late.len(), Ordering::Relaxed);
        run.check()
    });
    verdict(&runs).expect("a copy is taken when one has to be sent, on every seed");
    let copied = copied.into_inner();
    assert!(
        copied >= runs.len(),
        "{copied} copies in {} runs",
        runs.len()
    );
}

/// Each of these is caught on every seed: a leader that cuts its log and has nothing to send, one
/// that copies its ranges at each threshold, and one without a bound on the bytes of its logs.
#[test]
fn the_known_broken_ways_to_copy_a_range_are_caught() {
    let nothing = Setup::with(Variant::CutsAndHasNothingToSend);
    let always = Setup {
        on_demand: false,
        ..Setup::correct()
    };
    let unbounded = Setup {
        log_bytes: u64::MAX,
        ..Setup::correct()
    };
    for (name, setup, says) in [
        ("nothing to send", nothing, "server 3 has not all of range"),
        ("at each threshold", always, "for nobody"),
        (
            "no bound on the bytes",
            unbounded,
            "did not cut its log of range",
        ),
    ] {
        let runs = sweep(seeds().min(BROKEN), |seed| {
            let what = of(name, seed, setup).check().err();
            match what.filter(|what| what.contains(says)) {
                Some(_) => Ok(()),
                None => Err(format!("{name}, seed {seed}: not caught by {says:?}")),
            }
        });
        verdict(&runs).expect("caught on every seed");
    }
}

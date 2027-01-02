//! A disk that is slower than the writers, under a node with ranges (`sim/full.rs`; SHARD.md §4).
// D-334

use ananke_sim::full::{Full, Setup, run};
use ananke_sim::{seeds, sweep, verdict};
use ananke_storage::engine::Variant;

/// Every disk is slow, and no server ever has more full memtables than may wait.
#[test]
fn a_slow_disk_makes_the_clients_wait() {
    let runs = sweep(seeds(), |seed| {
        let run = run(seed, Setup::slow([1, 2, 3]));
        println!("{}", run.figures());
        run.bounded().and_then(|()| run.check())
    });
    verdict(&runs).unwrap();
}

/// The known-broken pair: the same servers with an engine that has no bound, as it was.
#[test]
fn without_a_bound_the_full_memtables_grow() {
    let runs = sweep(seeds(), |seed| {
        let mut setup = Setup::slow([1, 2, 3]);
        setup.engine = Variant::QueueHasNoBound;
        let run: Full = run(seed, setup);
        println!("{}", run.figures());
        run.check()?;
        match run.bounded() {
            Ok(()) => Err(format!("no server went past the bound: {}", run.figures())),
            Err(_) => Ok(()),
        }
    });
    verdict(&runs).unwrap();
}

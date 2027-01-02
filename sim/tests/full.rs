//! A disk that is slower than the writers, under a node with ranges (`sim/full.rs`; SHARD.md §4).
// D-334

use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::full::{Full, Setup, Then, run};
use ananke_sim::{seeds, sweep, verdict};
use ananke_storage::engine::Variant;

/// Every disk is slow, and no server ever has more full memtables than may wait.
#[test]
fn a_slow_disk_makes_the_clients_wait() {
    let runs = sweep(seeds(), |seed| {
        let run = run(seed, Setup::slow([1, 2, 3]));
        println!("{}", run.figures());
        if run.waits.len() < 3 {
            return Err(format!("a server let nobody wait: {}", run.figures()));
        }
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

/// The other known-broken pair: a node whose `raft` task waits for the room itself. It answers no heartbeat meanwhile.
#[test]
fn a_node_that_waits_in_its_loop_has_elections() {
    let runs = sweep(seeds(), |seed| {
        let mut setup = Setup::slow([1, 2, 3]);
        setup.node = NodeVariants::of(&[NodeVariant::WaitsInTheLoop]);
        let run = run(seed, setup);
        println!("{}", run.figures());
        run.bounded()?;
        match run.elections {
            (0, 0) => Err(format!("nobody called an election: {}", run.figures())),
            _ => Ok(()),
        }
    });
    verdict(&runs).unwrap();
}

/// The server that leads most ranges is cut off from the others while its clients' writes wait, or loses its power.
/// What waited there is asked for elsewhere, nobody waits for ever, and no answer is one that no order explains.
#[test]
fn writes_that_wait_at_a_leader_that_goes_are_not_lost_and_not_done_twice() {
    let runs = sweep(seeds(), |seed| {
        let mut setup = Setup::slow([1, 2, 3]);
        setup.then = if seed % 2 == 0 {
            Then::CutOff
        } else {
            Then::Crash
        };
        let run = run(seed, setup);
        println!("{:?} {}", run.setup.then, run.figures());
        run.bounded().and_then(|()| run.check())
    });
    verdict(&runs).unwrap();
}

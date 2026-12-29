//! What a rebalancer that crashes leaves in flight, and a broken one that counts nothing of it
//! (`sim/balance/grown.rs`, [`Shape::CrashAndStill`]; SHARD.md §7, Q31).
// D-283

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use ananke_shard::invariants::cap::Cap;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::balance::grown::{self, AT_ONCE, Grown, Moved, Shape};
use ananke_sim::{seeds, sweep, verdict};

/// How long a run goes on once the node that crashed is back. It is away for [`grown::LONG`], and by then the
/// changes that it left are over.
const AFTERWARDS: Duration = Duration::from_secs(1);

/// How many seeds: 20 at the gate, and a fortieth of a larger tier.
fn share() -> u64 {
    (seeds() / 40).max(seeds().min(20))
}

/// The most that was under way as the next rebalancer began a move beside a change that the one that
/// crashed had left in flight: its own moves without an end, that one among them, and those changes.
/// Zero if it began none beside one. This is read off the run's lists of moves and of changes, and not by
/// the check of the cap.
fn beside_what_it_found(report: &Grown) -> usize {
    let struck = report.struck.expect("the office is struck");
    let found = report.changes().in_flight(struck.at);
    let mut own = report.moves();
    own.retain(|moved| moved.by != struck.node && moved.began > struck.at);
    let most = own.iter().map(|began| {
        let at = began.began;
        let goes_on = found
            .values()
            .filter(|over| over.is_none_or(|over| over > at));
        let open =
            |moved: &&Moved| moved.began <= at && moved.ended.is_none_or(|(end, _)| end > at);
        match goes_on.count() {
            0 => 0,
            found => found + own.iter().filter(open).count(),
        }
    });
    most.max().unwrap_or_default()
}

/// `RebalancerIgnoresTheCap` in the run where the changes of a rebalancer that crashed outlast the
/// takeover: the next one begins moves beside them as if they were not there. The check of the cap names
/// it by the question that it asks of an office that is alone and young, and the second reading finds more
/// than four. That question is read by itself: the rebalancer that crashed can have had five moves of its
/// own under way, and then the check's first word is about those. The right one has four at most by the
/// same reading, and on some seeds it does begin a move beside a change that it found.
#[test]
fn a_rebalancer_that_counts_nothing_that_it_finds_is_caught() {
    let beside = AtomicUsize::new(0);
    let runs = sweep(share(), |seed| {
        let ran = |variants| grown::run(seed, Shape::CrashAndStill, variants, AFTERWARDS);
        let right = beside_what_it_found(&ran(RangeVariants::correct()));
        beside.fetch_add(usize::from(right > 0), Ordering::Relaxed);
        let broken = ran(RangeVariants::of(&[RangeVariant::RebalancerIgnoresTheCap]));
        let mut cap = Cap::new(AT_ONCE);
        cap.extend(&broken.records);
        let (most, said) = (beside_what_it_found(&broken), cap.alone());
        println!("F {seed} right {right} broken {most} {said:?}");
        let caught = said.is_some() && most > AT_ONCE && right <= AT_ONCE;
        let why = || format!("seed {seed}: right {right}, broken {most}, {said:?}");
        caught.then_some(()).ok_or_else(why)
    });
    verdict(&runs).expect("the check of the cap names the policy that ignores it");
    let beside = beside.into_inner();
    println!("F beside {beside}");
    assert!(
        beside > 0,
        "the right rebalancer began no move beside a change that it found"
    );
}

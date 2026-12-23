//! Random schedules of one group's real Raft cores (RAFT.md §1; #348, D-212).
//!
//! `ananke_sim::cores` steps the cores by hand. Its directed schedules are tests of the
//! library, one for each step of the rule. This binary draws schedules: which messages arrive
//! and when, who loses its store, who restarts, crashes, hands over or changes the voters.
//! The rule for a re-seeded follower is about two leaders, a lost vote and an entry that
//! arrives late. The sweeps of whole servers meet that order almost never, and these schedules
//! meet it about once in a few hundred.
//!
//! - no schedule commits two entries at one index, serves a read that misses a commit, or
//!   fails a check that every trace is asked;
//! - a leader that counts a re-seeded follower at once ([`Variant::ReseededCountsAtOnce`], the
//!   leader before D-212) is caught, and so is one that tells the follower before its fence is
//!   committed ([`Variant::ReseededToldAtOnce`]);
//! - a group that lost a minority of its stores commits again once its servers hear each
//!   other: the fence leaves no group stuck.

use std::ops::Range;

use ananke_raft::core::{Variant, Variants};
use ananke_sim::cores::schedules::{Ends, Tally, WORLDS, World, ends, kinds, replay, run};
use ananke_sim::{seeds, sweep, verdict};

/// The schedules that one seed draws in each world.
const SCHEDULES: u64 = 300;

/// The most seeds of the correct sweep, at any tier: 300,000 schedules in each world. The
/// leader before D-212 fails on most seeds, so a defect that shows on one seed in three
/// hundred is still found here.
const CORES_CAP: u64 = 1_000;

/// The most seeds of the sweep that asks whether a group goes on. The defect that it looks for
/// is no rare one: a rule that leaves a group stuck does so after most losses.
const ENDS_CAP: u64 = 200;

/// The seeds that each variant runs on, at every tier.
const HIGH_RATE_SHARE: u64 = 20;

fn numbers(seed: u64) -> Range<u64> {
    seed * SCHEDULES..(seed + 1) * SCHEDULES
}

/// What the schedules of these seeds did and what was wrong with them, for each world.
fn swept(seeds: u64, variants: Variants) -> Vec<(World, Tally, Vec<(u64, String)>)> {
    let mut worlds: Vec<_> = WORLDS
        .iter()
        .map(|&world| (world, Tally::default(), Vec::new()))
        .collect();
    let results = sweep(seeds, |seed| {
        WORLDS.map(|world| run(world, variants, numbers(seed)))
    });
    for result in results {
        for ((_, sum, broken), (tally, more)) in worlds.iter_mut().zip(result) {
            sum.add(&tally);
            broken.extend(more);
        }
    }
    for (world, sum, broken) in &worlds {
        println!(
            "{}: {} broken {:?}, first {:?}; {sum:?}",
            world.name,
            broken.len(),
            kinds(broken),
            broken.first()
        );
    }
    worlds
}

/// The correct core breaks on no schedule. What the schedules did is asserted beside it, for a
/// sweep in which nothing happens passes as well: stores were lost, leaders raised fences,
/// stores were told, entries were committed after a loss, voters changed, and reads were
/// served.
#[test]
fn no_schedule_of_the_cores_commits_twice_or_reads_stale() {
    let run = seeds().min(CORES_CAP);
    println!(
        "cores: ANANKE_SEEDS={} ran {run} (CORES_CAP={CORES_CAP}, D-212), {SCHEDULES} schedules \
         each in every world",
        seeds()
    );
    let worlds = swept(run, Variants::default());
    let verdicts: Vec<Result<(), String>> = worlds
        .iter()
        .map(|(world, _, broken)| match broken.first() {
            None => Ok(()),
            Some((number, why)) => {
                println!("{}", replay(*world, Variants::default(), *number));
                Err(format!("{}, schedule {number}: {why}", world.name))
            }
        })
        .collect();
    verdict(&verdicts).expect("no schedule breaks the correct core");
    for (world, sum, _) in &worlds {
        let changes = world.name.ends_with("change");
        let reads = world.name.ends_with("reads");
        assert!(
            sum.losses > sum.schedules / 2
                && sum.fences > sum.schedules / 4
                && sum.words > sum.schedules / 4
                && sum.committed_after_a_loss > sum.schedules
                && (!changes || sum.changes > sum.schedules / 20)
                && (!reads || sum.reads > sum.schedules / 20),
            "{}: the schedules no longer do what they are for: {sum:?}",
            world.name
        );
    }
}

/// The leader that `variant` makes is caught over the worlds together, and with two entries at
/// one index at that. The rate of each world is printed: with five voters it is too low to be
/// asked for on these few seeds.
fn is_caught(variant: Variant) {
    let worlds = swept(HIGH_RATE_SHARE, Variants::of(&[variant]));
    let broken: usize = worlds.iter().map(|(.., broken)| broken.len()).sum();
    let twice: u64 = worlds
        .iter()
        .filter_map(|(.., broken)| kinds(broken).remove("two entries at one index"))
        .sum();
    println!(
        "{variant:?}: caught on {broken} schedules of {}, two entries at one index on {twice}",
        HIGH_RATE_SHARE * SCHEDULES * WORLDS.len() as u64
    );
    assert!(
        broken > 0 && twice > 0,
        "{variant:?} is no longer caught: {broken}, {twice}"
    );
}

/// The leader before D-212 (#348).
#[test]
fn a_leader_that_counts_a_reseeded_follower_at_once_is_caught() {
    is_caught(Variant::ReseededCountsAtOnce);
}

/// The mark goes off a follower while a candidate that holds the vote of its lost store can
/// still win.
#[test]
fn a_leader_that_tells_a_follower_before_its_fence_is_committed_is_caught() {
    is_caught(Variant::ReseededToldAtOnce);
}

/// The fence leaves no group stuck. After each schedule everybody hears everybody again, and a
/// group in which a minority of the voters lost a store commits a new write. The one stop that
/// is left is not the fence's: a change that is not committed leaves out the server with the
/// longest log (#349).
#[test]
fn a_group_that_lost_a_minority_of_its_stores_goes_on() {
    let run = seeds().min(ENDS_CAP);
    println!(
        "cores: ANANKE_SEEDS={} ran {run} (ENDS_CAP={ENDS_CAP}, D-212), {SCHEDULES} schedules \
         each in every world",
        seeds()
    );
    let results = sweep(run, |seed| {
        WORLDS.map(|world| ends(world, Variants::default(), numbers(seed)))
    });
    let mut verdicts = Vec::new();
    for (at, world) in WORLDS.iter().enumerate() {
        let mut sum = Ends::default();
        for result in &results {
            let ends = &result[at];
            sum.went_on += ends.went_on;
            sum.left_out += ends.left_out;
            sum.beyond += ends.beyond;
            sum.wrong.extend(ends.wrong.iter().cloned());
        }
        println!(
            "{}: {} groups that lost a minority of their stores went on and {} stood still for \
             a change that leaves out the longest log; {} lost more; wrong {}, first {:?}",
            world.name,
            sum.went_on,
            sum.left_out,
            sum.beyond,
            sum.wrong.len(),
            sum.wrong.first()
        );
        assert!(
            sum.went_on > sum.beyond && sum.beyond > 0,
            "{}: the schedules no longer lose stores: {sum:?}",
            world.name
        );
        verdicts.push(match sum.wrong.first() {
            None => Ok(()),
            Some((number, why)) => Err(format!("{}, schedule {number}: {why}", world.name)),
        });
    }
    verdict(&verdicts).expect("a group that lost a minority of its stores goes on");
}

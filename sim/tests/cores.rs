//! Random schedules of one group's real Raft cores (RAFT.md §1; #348, D-212).
//!
//! `ananke_sim::cores` steps the cores by hand. Its directed schedules are tests of the
//! library, one for each step of the rule. This binary draws schedules: which messages arrive
//! and when, who loses its store, who restarts, crashes, hands over or changes the voters.
//! The rule for a re-seeded follower is about two leaders, a lost vote and an entry that
//! arrives late. No sweep of whole servers has met that order. Of these schedules about one in
//! seven hundred commits two entries at one index under the leader before D-212.
//!
//! - no schedule commits two entries at one index, serves a read that misses a commit, fails a
//!   check that every trace is asked, or has a joint entry bring in a server whose loss is not
//!   settled, or which has not been told so;
//! - a leader that counts a re-seeded follower at once ([`Variant::ReseededCountsAtOnce`], the
//!   leader before D-212) is caught, and so is one that tells the follower before its fence is
//!   committed ([`Variant::ReseededToldAtOnce`]);
//! - a group that lost a minority of its stores commits again once its servers hear each
//!   other: the fence leaves no group stuck. The changes of voters here keep their number. One
//!   that only takes voters out can stop a group, and has a directed schedule.

use std::ops::Range;

use ananke_raft::core::{Variant, Variants};
use ananke_sim::cores::schedules::{Ends, Runs, TWICE, WORLDS, World, ends, replay, run};
use ananke_sim::{seeds, sweep, verdict};

/// The schedules that one seed draws in each world.
const SCHEDULES: u64 = 300;

/// The most seeds of a sweep of the correct core, at any tier: 540,000 schedules in the six
/// worlds together. The leader before D-212 fails on every seed, and a defect that shows on one
/// schedule in a hundred thousand is missed by so many about once in two hundred times. More
/// numbers each night would be the same numbers each night.
const CORES_CAP: u64 = 300;

/// The seeds that each variant runs on, at every tier.
const HIGH_RATE_SHARE: u64 = 20;

fn numbers(seed: u64) -> Range<u64> {
    seed * SCHEDULES..(seed + 1) * SCHEDULES
}

/// The schedules of these seeds, for each world.
fn swept(seeds: u64, variants: Variants) -> Vec<(World, Runs)> {
    let mut worlds: Vec<_> = WORLDS.map(|world| (world, Runs::default())).into();
    let results = sweep(seeds, |seed| {
        WORLDS.map(|world| run(world, variants, numbers(seed)))
    });
    for result in results {
        for ((_, runs), more) in worlds.iter_mut().zip(result) {
            runs.add(more);
        }
    }
    for (world, runs) in &worlds {
        println!(
            "{}: {} broken {:?}, first {:?}; {:?}",
            world.name,
            runs.broken.len(),
            runs.kinds(),
            runs.broken.first(),
            runs.tally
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
        .map(|(world, runs)| match runs.broken.first() {
            None => Ok(()),
            Some((number, why)) => {
                println!("{}", replay(*world, Variants::default(), *number));
                Err(format!("{}, schedule {number}: {why}", world.name))
            }
        })
        .collect();
    verdict(&verdicts).expect("no schedule breaks the correct core");
    for (world, runs) in &worlds {
        let sum = &runs.tally;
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

/// Whether the leader that `variant` makes is caught in every world. Gives the number of
/// schedules that committed two entries at one index, over the worlds together.
fn is_caught(variant: Variant) -> u64 {
    let worlds = swept(HIGH_RATE_SHARE, Variants::of(&[variant]));
    let broken: usize = worlds.iter().map(|(_, runs)| runs.broken.len()).sum();
    let twice: u64 = worlds
        .iter()
        .filter_map(|(_, runs)| runs.kinds().get(TWICE).copied())
        .sum();
    println!(
        "{variant:?}: caught on {broken} schedules of {}, two entries at one index on {twice}",
        HIGH_RATE_SHARE * SCHEDULES * WORLDS.len() as u64
    );
    for (world, runs) in &worlds {
        assert!(
            !runs.broken.is_empty(),
            "{variant:?} is not caught with {}: {:?}",
            world.name,
            runs.tally
        );
    }
    twice
}

/// The leader before D-212 (#348). The commit check names it on about one schedule in seven,
/// and on some of them it did commit two entries at one index.
#[test]
fn a_leader_that_counts_a_reseeded_follower_at_once_is_caught() {
    assert!(is_caught(Variant::ReseededCountsAtOnce) > 0);
}

/// The mark goes off a follower while a candidate that holds the vote of its lost store can
/// still win. The commit check names it on about one schedule in thirty. It takes a third
/// candidate and a later leader to commit two entries at one index then, and these few seeds
/// hold no such schedule: the directed one is
/// `a_follower_told_before_its_fence_is_committed_is_counted_too_early` in `sim/cores/tests.rs`.
#[test]
fn a_leader_that_tells_a_follower_before_its_fence_is_committed_is_caught() {
    is_caught(Variant::ReseededToldAtOnce);
}

/// The fence leaves no group stuck where a change of voters keeps their number, as each does
/// here. After each schedule everybody hears everybody again, and a group in which a minority of
/// the voters lost a store commits a new write. The one stop that is left is not the fence's: a
/// change that is not committed leaves out the server with the longest log (#349).
#[test]
fn a_group_that_lost_a_minority_of_its_stores_goes_on() {
    let run = seeds().min(CORES_CAP);
    println!(
        "cores: ANANKE_SEEDS={} ran {run} (CORES_CAP={CORES_CAP}, D-212), {SCHEDULES} schedules \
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

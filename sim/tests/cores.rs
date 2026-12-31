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
//!   check that every trace is asked, leaves a confirmed read waiting, or has a joint entry go in
//!   beside an open fence, or bring in a server that has not been told that its loss is settled or
//!   that its leader knows not to have caught up;
//! - a leader that counts a re-seeded follower at once ([`Variant::ReseededCountsAtOnce`], the
//!   leader before D-212) is caught, and so is one that tells the follower before its fence is
//!   committed ([`Variant::ReseededToldAtOnce`]);
//! - a leader that lets a read wait which a rejection has confirmed is caught
//!   ([`Variant::ConfirmedReadWaitsForSuccess`]), and so is one whose joint entry goes in beside
//!   the open fence of a voter that stays ([`Variant::JointEntryBesideAnOpenFence`]);
//! - where reads share their rounds, a leader that lets a read take the round under way is caught
//!   ([`Variant::ReadTakesTheRoundUnderWay`]), in the world whose answers come late ([`LATE`]), and
//!   so is one that takes a heartbeat from before the read for a round, where the clock stood still
//!   in between ([`Variant::HeartbeatAtTheReadsReadingCounts`]);
//! - a group that lost a minority of its stores commits again once its servers hear each
//!   other: the fence leaves no group stuck. The changes of voters here keep their number. One
//!   to fewer voters has a directed schedule.

use std::collections::BTreeSet;
use std::ops::Range;

use ananke_raft::core::{Variant, Variants};
use ananke_sim::cores::schedules::{
    AGAIN, BARE, Ends, LATE, Runs, SHARED, TWICE, WORLDS, World, ends, replay, run,
};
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

/// Whether the leader that `variant` makes is caught for the thing that it does wrong, `what`, on
/// every one of these seeds, in each world whose name ends with `with`. In the other worlds
/// nobody reads, or no voter changes, so the leader has no occasion.
fn is_caught_for(variant: Variant, with: &str, what: &str) {
    let worlds = swept(HIGH_RATE_SHARE, Variants::of(&[variant]));
    let mut asked = 0;
    for (world, runs) in worlds
        .iter()
        .filter(|(world, _)| world.name.ends_with(with))
    {
        let numbers: Vec<u64> = runs
            .broken
            .iter()
            .filter(|(_, why)| why.contains(what))
            .map(|(number, _)| *number)
            .collect();
        let on: BTreeSet<u64> = numbers.iter().map(|number| number / SCHEDULES).collect();
        println!(
            "{variant:?}, {}: caught for \"{what}\" on {} schedules of {}, on {} seeds of \
             {HIGH_RATE_SHARE}",
            world.name,
            numbers.len(),
            HIGH_RATE_SHARE * SCHEDULES,
            on.len()
        );
        assert!(
            on.len() as u64 == HIGH_RATE_SHARE,
            "{variant:?} is not caught for \"{what}\" on each seed with {}, only on {on:?}: {:?}",
            world.name,
            runs.tally
        );
        asked += 1;
    }
    assert_eq!(asked, 2, "two worlds end with {with:?}");
}

/// A leader that counts a rejection for a read and does not serve the read that it has just
/// confirmed (#375). No read is wrong by it, and only the harness's question about a read that
/// waits can see it.
// D-231: a leader serves the reads that a rejection has confirmed.
#[test]
fn a_leader_that_lets_a_confirmed_read_wait_is_caught() {
    is_caught_for(
        Variant::ConfirmedReadWaitsForSuccess,
        "reads",
        "a confirmed read waits",
    );
}

/// A leader whose joint entry waits for the fence of a server that arrives and for no other
/// (#377). The groups here go on all the same, since a change keeps the number of voters. The two
/// schedules in which the group stops are directed ones, in `sim/cores/tests.rs`.
// D-231: the joint entry waits for every open fence.
#[test]
fn a_leader_whose_joint_entry_goes_in_beside_an_open_fence_is_caught() {
    is_caught_for(
        Variant::JointEntryBesideAnOpenFence,
        "change",
        "and its fence behind server",
    );
}

/// The fence leaves no group stuck where a change of voters keeps their number, as each does
/// here. After each schedule everybody hears everybody again, and a group in which a minority of
/// the voters lost a store commits a new write. That holds too where a change that is not
/// committed leaves out the server with the longest log: that server stands (D-213).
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
            sum.beyond += ends.beyond;
            sum.wrong.extend(ends.wrong.iter().cloned());
        }
        println!(
            "{}: {} groups that lost a minority of their stores went on; {} lost more; wrong {}, \
             first {:?}",
            world.name,
            sum.went_on,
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

/// Where no lease answers a read and the reads share their rounds, no schedule serves a read that
/// misses a commit from before it came, and none leaves a read waiting that a majority has
/// confirmed. Servers restart here, hand over and lose their stores, and voters change. In [`LATE`]
/// the answers to a leader's round also come after others have committed an entry without it, and a
/// leader that lets a read take the round under way is caught there for a stale read. So is one that
/// goes by the clock's reading alone, since the clock stands still in some steps.
// D-297: reads share a round.
#[test]
fn a_read_that_takes_the_round_under_way_is_caught() {
    let of = |world: World, variants: Variants, seeds: u64| {
        let mut runs = Runs::default();
        for more in sweep(seeds, |seed| run(world, variants, numbers(seed))) {
            runs.add(more);
        }
        println!(
            "{}, {variants:?}: {} broken {:?}, first {:?}; {:?}",
            world.name,
            runs.broken.len(),
            runs.kinds(),
            runs.broken.first(),
            runs.tally
        );
        runs
    };
    let passes = |world: World| {
        let runs = of(world, Variants::default(), seeds().min(CORES_CAP));
        if let Some((number, why)) = runs.broken.first() {
            println!("{}", replay(world, Variants::default(), *number));
            panic!("{}, schedule {number}: {why}", world.name);
        }
        let sum = runs.tally;
        assert!(sum.reads > sum.schedules / 20, "{}: {sum:?}", world.name);
        sum
    };
    for world in SHARED {
        passes(world);
    }
    // In 90,000 schedules the correct core was asked for a read behind an old answer 63,294 times,
    // and 12,397 times that was the answer to a heartbeat which had left at the read's own reading.
    let late = passes(LATE);
    assert!(
        late.overtaken > late.schedules / 2 && late.at_its_reading > late.schedules / 10,
        "{}: {late:?}",
        LATE.name
    );
    for variant in [
        Variant::ReadTakesTheRoundUnderWay,
        Variant::HeartbeatAtTheReadsReadingCounts,
    ] {
        let runs = of(LATE, Variants::of(&[variant]), HIGH_RATE_SHARE);
        let stale = |(_, why): &&(u64, String)| why.contains("a stale read");
        let stale = runs.broken.iter().filter(stale).count();
        println!(
            "{}, {variant:?}: a stale read on {stale} schedules",
            LATE.name
        );
        // 1,600 of 6,000 schedules for the first of them, and 478 for the second.
        assert!(
            stale as u64 > runs.tally.schedules / 20,
            "{}, {variant:?}: a read is stale on {stale} schedules only",
            LATE.name
        );
    }
}

/// The schedules that one seed draws in each world of [`AGAIN`].
// D-315
const SCHEDULES_AGAIN: u64 = 100;

/// The seeds of [`AGAIN`] at any tier: 500,000 schedules in its five worlds together.
// D-315
const AGAIN_CAP: u64 = 1_000;

/// The schedules of these seeds in each world of [`AGAIN`], with a line for each.
// D-315
fn swept_again(seeds: u64, variants: Variants) -> Vec<(World, Runs)> {
    let results = sweep(seeds, |seed| {
        AGAIN.map(|world| {
            run(
                world,
                variants,
                seed * SCHEDULES_AGAIN..(seed + 1) * SCHEDULES_AGAIN,
            )
        })
    });
    let mut worlds: Vec<_> = AGAIN.map(|world| (world, Runs::default())).into();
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

/// A store that was built after a loss votes again once it holds its own committed fence (D-315), and no schedule breaks a
/// group by it: one leader for a term, nothing committed is lost, no read is stale, such a store is silent before the
/// word, and the word does not come before the store holds its fence. Beside it is asserted that the rule was at work: a
/// leader was elected that had too few votes without those of such stores, one ran on such a store, and a leader heard a
/// late answer of a lost store after it had heard the next one.
// D-315: a store that was built after a loss votes again.
#[test]
fn no_schedule_breaks_a_group_whose_rebuilt_stores_vote_again() {
    let run = seeds().min(AGAIN_CAP);
    println!(
        "cores: ANANKE_SEEDS={} ran {run} (AGAIN_CAP={AGAIN_CAP}, D-315), {SCHEDULES_AGAIN} \
         schedules each in every world",
        seeds()
    );
    let worlds = swept_again(run, Variants::default());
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
    verdict(&verdicts).expect("no schedule breaks a group whose rebuilt stores vote again");
    for (world, runs) in &worlds {
        let sum = &runs.tally;
        assert!(
            sum.losses > sum.schedules
                && sum.votes_again > sum.schedules / 2
                && sum.elected_by_told > sum.schedules / 100
                && sum.told_leaders > sum.schedules / 100
                && sum.overheard > 0
                && (!world.name.contains("change") || sum.changes > sum.schedules / 20)
                && (!world.name.contains("reads") || sum.reads > sum.schedules / 20),
            "{}: the schedules no longer do what they are for: {sum:?}",
            world.name
        );
    }
}

/// Where such stores vote again and never more than a minority of the voters is without a vote, a group goes on after
/// each schedule: everybody hears everybody again, there is a leader, and it commits a new write.
// D-315: a store that was built after a loss votes again.
#[test]
fn a_group_whose_rebuilt_stores_vote_again_goes_on() {
    let run = seeds().min(AGAIN_CAP);
    let results = sweep(run, |seed| {
        let numbers = seed * SCHEDULES_AGAIN..(seed + 1) * SCHEDULES_AGAIN;
        AGAIN.map(|world| ends(world, Variants::default(), numbers.clone()))
    });
    let mut verdicts = Vec::new();
    for (at, world) in AGAIN.iter().enumerate() {
        let went_on: u64 = results.iter().map(|ends| ends[at].went_on).sum();
        let beyond: u64 = results.iter().map(|ends| ends[at].beyond).sum();
        let mut wrong = results.iter().flat_map(|ends| ends[at].wrong.iter());
        let first = wrong.next();
        println!(
            "{}: {went_on} groups went on, {beyond} were without a majority of votes, wrong {}, first {first:?}",
            world.name,
            usize::from(first.is_some()) + wrong.count()
        );
        verdicts.push(match first {
            None if (went_on, beyond) == (run * SCHEDULES_AGAIN, 0) => Ok(()),
            None => Err(format!(
                "{}: {went_on} went on, {beyond} did not",
                world.name
            )),
            Some((number, why)) => Err(format!("{}, schedule {number}: {why}", world.name)),
        });
    }
    verdict(&verdicts).expect("a group whose rebuilt stores vote again goes on");
}

/// Each way to give the vote back that is short of the rule is caught in the worlds of [`AGAIN`]: the word before the
/// commit of the fence, the word before the store holds it, and one fence for all stores of a server.
///
/// The fourth is a store that forgets at its start what it promised ([`Variant::ToldStorePromisesNothing`]). Chance does not
/// show it, on 1,000 seeds either. A read is stale only where a leader's lease holds beside a later leader. On the 100,000
/// schedules of the world with reads a lease held after 240,093 steps, and 878 stores that vote again started while another
/// server had one. After no step was there a later leader beside it. The directed test
/// `a_store_that_votes_again_keeps_its_promise_over_a_restart` of the library brings that about and shows the stale read.
// D-315: a store that was built after a loss votes again.
#[test]
fn each_vote_that_comes_back_too_early_is_caught() {
    let broken = [
        (Variant::ReseededToldAtOnce, "is not committed"),
        (
            Variant::WordBeforeTheStoreHoldsItsFence,
            "does not hold its fence",
        ),
        (
            Variant::OneFenceForAServer,
            "no fence stands behind its loss",
        ),
    ];
    let mut quiet = Vec::new();
    for (variant, words) in broken {
        println!("{variant:?}");
        let worlds = swept_again(HIGH_RATE_SHARE, Variants::of(&[variant]));
        let caught = worlds.iter().flat_map(|(_, runs)| &runs.broken);
        let caught = caught.filter(|(_, why)| why.contains(words)).count();
        println!("{variant:?}: {caught} schedules say \"{words}\"");
        if caught == 0 {
            quiet.push(variant);
        }
    }
    assert!(quiet.is_empty(), "no schedule catches {quiet:?}");
}

/// A server that lost its store answers without one for a while, or a voter is silent for long, and a change takes it out or
/// keeps it (D-317). None of these schedules breaks the group, and after each everybody hears everybody again and the group
/// goes on, also where such a server still has no store. The leader that asks nobody whom a change keeps stops groups for
/// good. Beside it is asserted that changes did meet such servers: joint entries went in that take one out and that keep one,
/// and changes were given up for one that is silent or has no store. The last is asked of the groups of three voters alone:
/// a change to two of them needs both, and with five the others are a majority more often.
// D-317: a change goes in once those that vote have taken an entry newer than it.
#[test]
fn a_change_beside_a_server_without_a_store_never_stops_a_group() {
    let asks_nobody = Variants::of(&[Variant::AsksNobodyWhoStays]);
    for (variants, cap) in [
        (Variants::default(), AGAIN_CAP),
        (asks_nobody, HIGH_RATE_SHARE),
    ] {
        let run = seeds().min(cap);
        println!(
            "cores: ANANKE_SEEDS={} ran {run} (the cap is {cap}, D-317), {SCHEDULES_AGAIN} schedules each in both worlds",
            seeds()
        );
        let results = sweep(run, |seed| {
            let numbers = seed * SCHEDULES_AGAIN..(seed + 1) * SCHEDULES_AGAIN;
            BARE.map(|world| ends(world, variants, numbers.clone()))
        });
        let mut stopped = 0;
        for (at, world) in BARE.iter().enumerate() {
            let (mut runs, mut wrong, mut went_on) = (Runs::default(), Vec::new(), 0);
            for ends in results.iter().map(|worlds| &worlds[at]) {
                runs.add(ends.runs.clone());
                wrong.extend(ends.wrong.iter().cloned());
                went_on += ends.went_on;
            }
            let sum = runs.tally;
            println!(
                "{}, {variants:?}: {went_on} groups went on, {} stood still, {} broken; {sum:?}",
                world.name,
                wrong.len(),
                runs.broken.len()
            );
            stopped += wrong.len();
            if variants != Variants::default() {
                continue;
            }
            if let Some((number, why)) = runs.broken.first().or(wrong.first()) {
                println!("{}", replay(*world, variants, *number));
                panic!("{}, schedule {number}: {why}", world.name);
            }
            assert_eq!(went_on, sum.schedules, "{}", world.name);
            let needs_a_silent_one = at == 0;
            assert!(
                sum.kept_bare > sum.schedules / 100
                    && sum.let_go > sum.schedules / 200
                    && sum.went_past > sum.schedules / 100
                    && (sum.given_up > sum.schedules / 1_000 || !needs_a_silent_one),
                "{}: the schedules no longer do what they are for: {sum:?}",
                world.name
            );
        }
        assert!(
            stopped > 0 || variants == Variants::default(),
            "no group stood still where the leader asks nobody who stays"
        );
    }
}

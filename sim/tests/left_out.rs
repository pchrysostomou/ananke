//! A change of the voters that stops half way (D-213), and a leader that an answer deposes
//! (D-219): `ananke_sim::left_out`.
//!
//! - A random world gets a leader exactly where the majority rule calls it live (D-186), and
//!   breaks no check of Raft's. A server that never stands outside its configuration leaves
//!   some live worlds without a leader. One that counts its own vote there elects two leaders
//!   of one term. One that may not stand and still answers for a leader that it no longer
//!   hears is caught at that on every seed, and makes a few worlds wait for longer than the
//!   bound.
//! - The dead end built on purpose, on both clusters: the change ends without its leader on
//!   every seed, and under `LeftOutNeverStands` on no seed.
//! - A server that is out and starts again, on both clusters: it asks for no vote where it had
//!   applied its removal, and does where it had not, each on every seed.
//! - The lead handed over with the new leader unheard, on both clusters: it stays where it was
//!   handed on every seed, and under `DeposedLeaderStandsAtOnce` on no seed.

use std::sync::Mutex;

use ananke_raft::core::{Variant, Variants};
use ananke_raft::invariants::IncomingJudged;
use ananke_sim::left_out::{
    AWAY, PATIENCE, Removal, Report, UNHEARD, WORLDS, handed_over, started_again, unfinished,
    worlds,
};
use ananke_sim::raft::Cluster;
use ananke_sim::{seeds, sweep, tally, verdict, write_trace};

const CLUSTERS: [Cluster; 2] = [Cluster::OneGroup, Cluster::Node];

/// What the worlds of one seed came to.
#[derive(Default)]
struct Seed {
    live: usize,
    left_out_ahead: usize,
    left_out_led: usize,
    /// The worlds in which a server went on naming a leader that it no longer heard.
    vouched: usize,
    slowest: u64,
    /// The live worlds without a leader.
    dead: Vec<u64>,
    /// The worlds that broke a check.
    broken: Vec<String>,
    /// The first world that is not as it should be.
    wrong: Option<String>,
    /// How often check 13 had an incoming voter to judge.
    // D-216
    incoming: IncomingJudged,
}

fn seed_of(seed: u64, variants: impl Into<Variants>) -> Seed {
    let mut sum = Seed::default();
    for world in worlds(seed, variants) {
        sum.live += usize::from(world.live);
        sum.left_out_ahead += usize::from(world.left_out_ahead);
        sum.left_out_led += usize::from(world.left_out_led > 0);
        sum.vouched += usize::from(world.vouched.is_some());
        sum.slowest = sum.slowest.max(world.settled_in.unwrap_or(0));
        sum.incoming += world.incoming;
        if world.dead() {
            sum.dead.push(world.number);
        }
        if let Err(why) = &world.verdict {
            sum.broken.push(format!("world {}: {why}", world.number));
        }
        if let (None, Err(why)) = (&sum.wrong, world.check()) {
            sum.wrong = Some(format!("seed {seed}: {why}"));
        }
    }
    sum
}

/// Prints what a sweep of worlds saw, at every tier.
fn figures(what: &str, sums: &[Seed]) {
    let total = |of: fn(&Seed) -> usize| sums.iter().map(of).sum::<usize>();
    println!(
        "left out, {what}: {} worlds of {} seeds, {} live, the best log is left out in {}, a \
         left-out server led in {}; live without a leader {} worlds on {} seeds; a check broke \
         in {} worlds on {} seeds; a server named a leader it no longer heard in {} worlds on {} \
         seeds; the slowest leader came after {} ticks of {PATIENCE}",
        sums.len() as u64 * WORLDS,
        sums.len(),
        total(|s| s.live),
        total(|s| s.left_out_ahead),
        total(|s| s.left_out_led),
        total(|s| s.dead.len()),
        sums.iter().filter(|s| !s.dead.is_empty()).count(),
        total(|s| s.broken.len()),
        sums.iter().filter(|s| !s.broken.is_empty()).count(),
        total(|s| s.vouched),
        sums.iter().filter(|s| s.vouched > 0).count(),
        sums.iter().map(|s| s.slowest).max().unwrap_or(0),
    );
    let mut incoming = IncomingJudged::default();
    sums.iter().for_each(|sum| incoming += sum.incoming);
    println!("left out, {what}: {incoming}");
}

/// A world gets a leader exactly where the majority rule calls it live, none breaks a check of
/// Raft's, and no server goes on naming a leader that it no longer hears.
// D-213
#[test]
fn a_world_gets_a_leader_exactly_where_the_majority_rule_calls_it_live() {
    let sums = sweep(seeds(), |seed| seed_of(seed, Variants::default()));
    figures("the correct server", &sums);
    let verdicts: Vec<Result<(), String>> = sums
        .iter()
        .map(|sum| sum.wrong.clone().map_or(Ok(()), Err))
        .collect();
    verdict(&verdicts).expect("a leader where the rule asks for one, and Raft's checks");
    // The worlds reach what they are for: the best log on a server that is left out, and
    // such a server in the lead.
    assert!(sums.iter().any(|sum| sum.left_out_ahead > 0));
    assert!(sums.iter().any(|sum| sum.left_out_led > 0));
}

/// The core as built before D-213 leaves worlds without a leader for good, and breaks no check.
// D-213
#[test]
fn a_left_out_server_that_never_stands_leaves_a_range_without_a_leader() {
    let sums = sweep(seeds(), |seed| seed_of(seed, Variant::LeftOutNeverStands));
    figures("the one that never stands", &sums);
    assert!(sums.iter().any(|sum| !sum.dead.is_empty()));
    assert!(sums.iter().all(|sum| sum.broken.is_empty()));
    assert!(sums.iter().all(|sum| sum.left_out_led == 0));
}

/// A left-out server that counts its own vote wins a term that another server wins too.
// D-213
#[test]
fn a_left_out_server_that_counts_its_own_vote_breaks_election_safety() {
    let sums = sweep(seeds(), |seed| seed_of(seed, Variant::LeftOutCountsItself));
    figures("the one that counts itself", &sums);
    let first: Vec<&String> = sums.iter().filter_map(|sum| sum.broken.first()).collect();
    println!("the first: {:?}", first.first());
    assert!(first.iter().any(|why| why.contains("election safety")));
}

/// A server that may not stand and still answers for the leader that it last heard is caught at
/// that, and it keeps an election waiting that needs its vote. Few worlds need several such
/// votes at once, so a live world without a leader is asserted from 1000 seeds (D-061).
// D-213
#[test]
fn a_silent_server_that_vouches_for_a_dead_leader_makes_an_election_late() {
    let sums = sweep(seeds(), |seed| {
        seed_of(seed, Variant::SilentServerKeepsItsLeader)
    });
    figures("the one that vouches for a dead leader", &sums);
    assert!(sums.iter().all(|sum| sum.broken.is_empty()));
    assert!(sums.iter().any(|sum| sum.vouched > 0));
    let first = sums.iter().find_map(|sum| sum.wrong.as_ref());
    println!("the first: {first:?}");
    if seeds() >= 1000 {
        assert!(sums.iter().any(|sum| !sum.dead.is_empty()));
    }
}

/// Writes the trace of a run that did not do what the test asks, and hands the reason on.
fn kept(name: &str, report: &Report, result: Result<(), String>) -> Result<(), String> {
    if result.is_err() {
        write_trace(&format!("{name}-{}", report.seed), &report.jsonl());
    }
    result
}

/// The verdict on a run of the correct system. What check 13 had to judge in it goes into
/// `incoming`, which the sweep prints.
// D-216
fn summed(
    incoming: &Mutex<IncomingJudged>,
    result: Result<IncomingJudged, String>,
) -> Result<(), String> {
    result.map(|judged| *tally(incoming) += judged)
}

/// The dead end built on purpose: the change ends without its leader on every seed. In the core
/// as built before D-213 the range has no leader for the whole hold, on every seed.
// D-213
#[test]
fn a_change_whose_leader_is_gone_is_finished_by_the_voter_that_leaves() {
    for cluster in CLUSTERS {
        let incoming = Mutex::new(IncomingJudged::default());
        let results = sweep(seeds(), |seed| {
            let report = unfinished(cluster, seed, Variants::default());
            let first = report.stood(report.cast.other).first().copied();
            let waited = first.map(|at| at.duration_since(report.hold.0));
            let correct = summed(&incoming, report.check_unfinished());
            let correct = kept("left-out-unfinished", &report, correct);
            let report = unfinished(cluster, seed, Variant::LeftOutNeverStands);
            let built = kept("left-out-never", &report, report.unfinished_was_built());
            (correct, waited, built, report.led())
        });
        let correct: Vec<_> = results
            .iter()
            .map(|(verdict, ..)| verdict.clone())
            .collect();
        verdict(&correct).unwrap_or_else(|why| panic!("{cluster:?}: {why}"));
        let built: Vec<_> = results.iter().map(|(.., built, _)| built.clone()).collect();
        verdict(&built).unwrap_or_else(|why| panic!("{cluster:?}, never stands: {why}"));
        let caught = results.iter().filter(|(.., led)| led.is_empty()).count();
        println!(
            "unfinished on {cluster:?}: {} seeds, the voter that leaves stood at most {:?} after \
             the crash; under LeftOutNeverStands no leader for {AWAY:?} on {caught}",
            results.len(),
            results.iter().filter_map(|(_, waited, ..)| *waited).max()
        );
        let incoming = incoming.into_inner().unwrap();
        println!("unfinished on {cluster:?}: {incoming}");
        assert_eq!(caught, results.len(), "{cluster:?}: caught on every seed");
    }
}

/// A server that knows that it is out crashes and starts again. Its store keeps its applied
/// index, and both servers give that to the core before the first tick. So it asks for no vote
/// if it had applied its removal. If it had only committed it, it has forgotten that, and
/// stands.
// D-213
#[test]
fn a_server_that_has_applied_its_removal_asks_for_no_vote_after_a_restart() {
    for cluster in CLUSTERS {
        let incoming = Mutex::new(IncomingJudged::default());
        let results = sweep(seeds(), |seed| {
            let run = |name: &str, removal: Removal| {
                let report = started_again(cluster, seed, Variants::default(), removal);
                let result = summed(&incoming, report.check_started_again(removal));
                let result = kept(name, &report, result);
                (report, result)
            };
            let (_, applied) = run("left-out-applied", Removal::Applied);
            let (report, committed) = run("left-out-committed", Removal::Committed);
            let out = report.cast.leader;
            let first = report.stood(out).first().copied();
            let waited = first.map(|at| at.duration_since(report.hold.0));
            let won = report.led().iter().any(|&(server, _)| server == out);
            (applied.and(committed), waited, won)
        });
        let verdicts: Vec<_> = results
            .iter()
            .map(|(verdict, ..)| verdict.clone())
            .collect();
        verdict(&verdicts).unwrap_or_else(|why| panic!("{cluster:?}: {why}"));
        println!(
            "started again on {cluster:?}: {} seeds, no vote asked for where the removal was \
             applied; where it was only committed the server stood at most {:?} after its start \
             and led one term on {}",
            results.len(),
            results.iter().filter_map(|(_, waited, _)| *waited).max(),
            results.iter().filter(|(.., won)| *won).count()
        );
        let incoming = incoming.into_inner().unwrap();
        println!("started again on {cluster:?}: {incoming}");
    }
}

/// The lead handed over with the new leader unheard for a while: it stays there on every seed,
/// and a deposed leader that keeps its timer takes it back on every seed.
// D-219
#[test]
fn a_leader_that_an_answer_deposes_leaves_the_lead_where_it_was_handed() {
    for cluster in CLUSTERS {
        let incoming = Mutex::new(IncomingJudged::default());
        let results = sweep(seeds(), |seed| {
            let report = handed_over(cluster, seed, Variants::default());
            let correct = summed(&incoming, report.check_handed_over());
            let correct = kept("left-out-handed-over", &report, correct);
            let report = handed_over(cluster, seed, Variant::DeposedLeaderStandsAtOnce);
            let built = kept("left-out-at-once", &report, report.handed_over_was_built());
            let back = report
                .led()
                .iter()
                .any(|&(server, term)| server == report.cast.leader && term > report.mark);
            (correct, built, back)
        });
        let correct: Vec<_> = results
            .iter()
            .map(|(verdict, ..)| verdict.clone())
            .collect();
        verdict(&correct).unwrap_or_else(|why| panic!("{cluster:?}: {why}"));
        let built: Vec<_> = results.iter().map(|(_, built, _)| built.clone()).collect();
        verdict(&built).unwrap_or_else(|why| panic!("{cluster:?}, at once: {why}"));
        let caught = results.iter().filter(|(.., back)| *back).count();
        println!(
            "handed over on {cluster:?}, unheard for {UNHEARD:?}: {} seeds; under \
             DeposedLeaderStandsAtOnce the old leader leads again on {caught}",
            results.len()
        );
        let incoming = incoming.into_inner().unwrap();
        println!("handed over on {cluster:?}: {incoming}");
        assert_eq!(caught, results.len(), "{cluster:?}: caught on every seed");
    }
}

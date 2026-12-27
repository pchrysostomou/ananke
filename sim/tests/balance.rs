//! The rebalancer's task on three nodes and sixty ranges (`sim/balance.rs`; SHARD.md §7, Q29, Q31):
//! the leaders spread out from one node, whatever happens to range 0's leader or to another node
//! meanwhile, and then the cluster rests. And on five nodes, two of them empty at first: replicas and
//! leaders spread out to those (Q30).
// D-256

use std::time::Duration;

use ananke_env::RebalancePhase;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::balance::{Report, Shape, five, grown, run};
use ananke_sim::{seeds, sweep, verdict};

/// How long after the rebalancers began, or after the last fault, the leaders are even. Measured on
/// 1,000 seeds of each shape, from there to the last new leader of a range: 4.0 s at most with
/// nothing in the way, which is 39 hand-overs at one in 100 ms, and 3.3 s at most in the other
/// shapes. The bound is half as long again as the longest.
const BOUND: Duration = Duration::from_secs(6);
/// How long a run goes on after that.
const REST: Duration = Duration::from_secs(1);

/// How many seeds each shape runs: a tenth of the tier, and at the gate all twenty. A run is one
/// schedule that its seed moves by milliseconds, and the night's thousand are those that the
/// bounds were measured on.
fn share() -> u64 {
    (seeds() / 10).max(seeds().min(20))
}

/// The figures of one run, for a measurement.
fn figures(report: &Report) -> String {
    format!(
        "B {:?} {} records {} spread {} decided {} had {} nothing {} again {:?} full {} root {}",
        report.shape,
        report.seed,
        report.records.len(),
        report.spread_in().as_millis(),
        report.decisions().len(),
        report.above_the_share(),
        report.came_to_nothing(),
        report.again(),
        report.full,
        report.root,
    )
}

/// Every run of `shape` holds.
fn holds(shape: Shape) {
    let runs = sweep(share(), |seed| {
        let report = run(seed, shape, RangeVariants::correct(), BOUND + REST);
        println!("{}", figures(&report));
        report.check(BOUND)
    });
    verdict(&runs).expect("the leaders spread out and rest");
}

#[test]
fn leaders_spread_out_from_one_node() {
    holds(Shape::Calm);
}

#[test]
fn the_work_goes_on_when_range_0s_leader_crashes() {
    holds(Shape::Crash);
}

#[test]
fn the_work_goes_on_when_range_0s_leader_is_cut_off() {
    holds(Shape::Cut);
}

#[test]
fn a_rebalancer_that_loses_its_office_in_a_round_decides_nothing_more() {
    holds(Shape::HandedOver);
}

#[test]
fn a_silent_node_gets_its_share_once_it_is_back() {
    holds(Shape::Silent);
}

#[test]
fn a_hand_over_that_comes_to_nothing_holds_up_nobody() {
    holds(Shape::Heir);
}

/// SHARD.md §10's `RebalancerIgnoresLeaders`: its task decides nothing, and the balance check says
/// so of the node that has them all.
#[test]
fn a_rebalancer_that_ignores_leaders_leaves_them_on_one_node() {
    let variants = RangeVariants::of(&[RangeVariant::RebalancerIgnoresLeaders]);
    let runs = sweep(share(), |seed| {
        let report = run(seed, Shape::Calm, variants, BOUND + REST);
        let said = report.check(BOUND).err();
        println!("V {said:?}");
        let named = said.as_ref().is_some_and(|said| said.contains("leaders"));
        let still = report.decisions().is_empty();
        let why = || {
            format!(
                "seed {seed}: {} decided, {said:?}",
                report.decisions().len()
            )
        };
        (named && still).then_some(()).ok_or_else(why)
    });
    verdict(&runs).expect("the balance check names the policy that ignores leaders");
}

/// How many seeds the run on five nodes has. It has no faults, and no more is asked of it than that
/// a node which was registered later gets leaders too.
const FIVE_SEEDS: u64 = 20;

/// Two nodes that are no bootstrap nodes vote on every user range, and each gets a leader.
#[test]
fn a_leader_goes_to_a_node_that_was_no_bootstrap_node() {
    let runs = sweep(FIVE_SEEDS, |seed| {
        let report = five::run(seed, BOUND + REST);
        println!(
            "F {seed} leads {:?} decided {:?}",
            report.leads(),
            report.decided()
        );
        report.check(BOUND)
    });
    verdict(&runs).expect("leaders go to nodes that were registered later");
}

/// How long after the rebalancers began a cluster that has grown rests.
const GROWN_BOUND: Duration = Duration::from_secs(30);

/// Two empty nodes join three that hold everything: each of the five ends with 36 replicas and 12
/// leaders, give or take one, and rests.
#[test]
fn replicas_and_leaders_spread_out_to_nodes_that_join() {
    let runs = sweep(share(), |seed| {
        let report = grown::run(
            seed,
            grown::Shape::Calm,
            RangeVariants::correct(),
            GROWN_BOUND + REST,
        );
        println!(
            "G {seed} records {} settled {:?} moves {} given up {}",
            report.records.len(),
            report.settled_in().map(|after| after.as_millis()),
            report.moves().len(),
            report.abandoned(),
        );
        report.check(GROWN_BOUND)
    });
    verdict(&runs).expect("replicas and leaders spread out and rest");
}

/// A run in which a node goes away while replicas move: every check of the calm one holds from the
/// node's return on, and `also` of the move that the shape struck.
fn struck(shape: grown::Shape, also: impl Fn(&grown::Grown) -> bool + Sync) {
    let runs = sweep(share(), |seed| {
        let report = grown::run(seed, shape, RangeVariants::correct(), GROWN_BOUND + REST);
        let (moved, taken) = (report.struck_move(), report.taken());
        println!(
            "S {shape:?} {seed} settled {:?} moves {} given up {} taken in {taken:?} {moved:?}",
            report.settled_in().map(|after| after.as_millis()),
            report.moves().len(),
            report.abandoned(),
        );
        report.check(GROWN_BOUND)?;
        let why = || format!("seed {seed}: {shape:?} struck {moved:?}, taken in {taken:?}");
        also(&report).then_some(()).ok_or_else(why)
    });
    verdict(&runs).expect("the moves end and the cluster rests");
}

/// A leader crashes that has just taken a move, and the change goes with it (D-032). The task asks
/// the range's next leader for the same move, and it is done.
#[test]
fn a_move_that_went_with_its_leader_is_asked_for_again() {
    struck(grown::Shape::Leader, |report| {
        let done = |moved: grown::Moved| matches!(moved.ended, Some((_, RebalancePhase::Done)));
        let taken = report.taken();
        let twice = taken.len() == 2 && taken[0] < taken[1];
        report.struck_move().is_some_and(done) && twice && report.lost() > 0
    });
}

/// The node that a replica goes to crashes while it is fed. The move ends one way or the other.
#[test]
fn a_move_to_a_node_that_crashes_has_an_end() {
    struck(grown::Shape::Destination, |report| {
        report.struck_move().is_some()
    });
}

/// The node that leads range 0 is cut off with moves open. It says that it gives them up, and the
/// next rebalancer goes on.
#[test]
fn an_office_that_ends_leaves_no_move_without_an_end() {
    struck(grown::Shape::Office, |report| {
        report.struck_move().is_some()
    });
}

/// `RebalancerIgnoresTheCap`: nothing in flight counts, so every round fills every slot, and the
/// check of the cap says so, whatever another check says of the same run. Two empty nodes with two moves each are four at once in any case, so
/// a rebalancer that forgot the cap alone, and not what a node takes on, is not seen in this run.
#[test]
fn a_rebalancer_that_counts_nothing_in_flight_is_caught() {
    let variants = RangeVariants::of(&[RangeVariant::RebalancerIgnoresTheCap]);
    let runs = sweep(share(), |seed| {
        let report = grown::run(seed, grown::Shape::Calm, variants, GROWN_BOUND + REST);
        let said = report.capped().err();
        println!("C {seed} {said:?}");
        let named = said
            .as_ref()
            .is_some_and(|said| said.contains("moves under way"));
        let why = || format!("seed {seed}: {said:?}");
        named.then_some(()).ok_or_else(why)
    });
    verdict(&runs).expect("the check of the cap names the policy that ignores it");
}

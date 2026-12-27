//! The rebalancer's task on three nodes and sixty ranges (`sim/balance.rs`; SHARD.md §7, Q29, Q31):
//! the leaders spread out from one node, whatever happens to range 0's leader or to another node
//! meanwhile, and then the cluster rests. And on five nodes, two of them empty at first: replicas and
//! leaders spread out to those (Q30).
// D-256

use std::time::Duration;

use ananke_env::RebalancePhase;
use ananke_shard::movement::PATIENCE;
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

/// How many seeds each run on a cluster that has grown has: a fortieth of the tier, and at the gate
/// all twenty. The night runs 250. One seed takes 3.6 to 6.6 CPU seconds (52111666920), and 0.6 where
/// the run ends early (52128130140), so with a tenth of the tier these six tests would add an eighth
/// to the night. The bounds below were measured on more: on 1,000 seeds of each shape, and where the
/// destination crashes on 945, the first 600 among them (52110530047).
fn grown_share() -> u64 {
    (seeds() / 40).max(seeds().min(20))
}

/// How long after the last thing that was done to it a cluster that has grown rests. Measured up to
/// the end of the last move (52096316403, 52123411539): 21.7 s at most with nothing in the way, 22.1 s
/// where the destination crashes, 19.7 s where a leader crashes and 20.1 s where the office ends. For
/// the last two the bound is half as long again, for the first two 38 and 35 % longer.
///
/// A run takes long if nodes 4 and 5 lead ranges early (52110530047). A move of such a range takes
/// part at both nodes, and each of them takes part in two at most, so fewer than four go at once. In
/// the longest calm run, seed 909, they led the ranges of 25 of its 74 moves, and fewer than four were
/// open for 20.7 of its 21.7 s. In the shortest, seed 378, they led none of them, and it took 11.7 s.
const GROWN_BOUND: Duration = Duration::from_secs(30);

/// How many moves the run without a fault may give up. It was four at most, on one of 1,000 seeds,
/// and none on 538 (52096316403). The bound is half as much again.
const GIVEN_UP: usize = 6;

/// From how many seeds on some move to a node that crashes is done and some other is given up. All
/// were done where the node was away for 1.5 s at most, and none from 1.9 s on, and no more than
/// three seeds in a row had the same end (52096316403, 52110530047).
const BOTH_ENDS: usize = 10;

/// From how many seeds on both others have led the range next where its leader crashes. The move was
/// done on 496 of 1,000 seeds and given up on 504, and no more than nine in a row had the same end
/// (52123411539).
const BOTH_LEAD: usize = 20;

/// How long the run of a rebalancer that never asks again goes on after the node's return. The bound
/// on a move is 4 s (D-234). On each of 1,000 seeds they began to run at the node's return
/// (52123411539), and the trace's next record after them names the move.
const NEVER: Duration = Duration::from_millis(4_100);

/// Two empty nodes join three that hold everything: each of the five ends with 36 replicas and 12
/// leaders, give or take one, and rests.
#[test]
fn replicas_and_leaders_spread_out_to_nodes_that_join() {
    let runs = sweep(grown_share(), |seed| {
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
        report.check(GROWN_BOUND)?;
        let given_up = report.abandoned();
        let why = || format!("seed {seed}: {given_up} moves were given up");
        (given_up <= GIVEN_UP).then_some(()).ok_or_else(why)
    });
    verdict(&runs).expect("replicas and leaders spread out and rest");
}

/// A run in which a node goes away while replicas move: every check of the calm one holds from the
/// node's return on, and `also` of the move that the shape struck. How that move ended, seed by seed.
fn struck(
    shape: grown::Shape,
    also: impl Fn(&grown::Grown) -> bool + Sync,
) -> Vec<Option<RebalancePhase>> {
    let runs = sweep(grown_share(), |seed| {
        let report = grown::run(seed, shape, RangeVariants::correct(), GROWN_BOUND + REST);
        let (moved, taken) = (report.struck_move(), report.taken());
        println!(
            "S {shape:?} {seed} settled {:?} moves {} given up {} taken in {taken:?} left {} {moved:?}",
            report.settled_in().map(|after| after.as_millis()),
            report.moves().len(),
            report.abandoned(),
            moved.is_some_and(|moved| has_left(&report, &moved)),
        );
        let why = || format!("seed {seed}: {shape:?} struck {moved:?}, taken in {taken:?}");
        let struck_as_said = || also(&report).then_some(()).ok_or_else(why);
        let held = report.check(GROWN_BOUND).and_then(|()| struck_as_said());
        let ended = moved.and_then(|moved| moved.ended);
        (held, ended.map(|(_, how)| how))
    });
    let (held, ends): (Vec<_>, Vec<_>) = runs.into_iter().unzip();
    verdict(&held).expect("the moves end and the cluster rests");
    ends
}

/// Whether the replica that `moved` was to take away is gone from its node at the end of the run.
fn has_left(report: &grown::Grown, moved: &grown::Moved) -> bool {
    let voters = report.voters();
    let voters = voters.get(&moved.range);
    voters.is_some_and(|voters| !voters.contains(&moved.from))
}

/// Some of the moves that `shape` struck were done and others were given up, from `enough` seeds on.
fn both_ends(shape: grown::Shape, ends: &[Option<RebalancePhase>], enough: usize) {
    let count = |how| ends.iter().filter(|end| **end == Some(how)).count();
    let done = count(RebalancePhase::Done);
    let given_up = count(RebalancePhase::Abandoned);
    println!("S {shape:?} in all: done {done}, given up {given_up}");
    let both = done > 0 && given_up > 0;
    assert!(
        both || ends.len() < enough,
        "{shape:?}: {done} moves done and {given_up} given up"
    );
}

/// A leader crashes that has just taken a move, and the change goes with it (D-032). One of the two
/// others leads next, and which one decides how the move ends. The voter that stays is asked for the
/// same move, takes it, and it is done. The one whose replica is to go is not asked to take itself
/// out: the move is given up at once, and the range has to be handed over first.
#[test]
fn a_move_that_went_with_its_leader_is_asked_for_again() {
    let ends = struck(grown::Shape::Leader, |report| {
        let Some(moved) = report.struck_move() else {
            return false;
        };
        let taken = report.taken();
        let as_led = match moved.ended {
            Some((_, RebalancePhase::Done)) => taken.len() == 2 && taken[0] < taken[1],
            Some((at, RebalancePhase::Abandoned)) => {
                let at_once = at < moved.began + PATIENCE;
                taken.len() == 1 && at_once && report.led_at_its_end() == Some(moved.from)
            }
            _ => false,
        };
        as_led && report.lost() > 0
    });
    both_ends(grown::Shape::Leader, &ends, BOTH_LEAD);
}

/// SHARD.md §10's `MoveNeverRetried` in the same runs: the rebalancer waits without end for the
/// change that went with its leader, and the bound on a move (D-234) names that move.
#[test]
fn a_rebalancer_that_never_asks_again_is_caught() {
    let variants = RangeVariants::of(&[RangeVariant::MoveNeverRetried]);
    let runs = sweep(grown_share(), |seed| {
        let report = grown::run(seed, grown::Shape::Leader, variants, NEVER);
        let moved = report.struck_move().expect("the shape struck a move");
        let taken = report.taken();
        let said = report.check(GROWN_BOUND).err().unwrap_or_default();
        println!(
            "N {seed} calm {:?} taken in {taken:?} {moved:?}",
            report.calm
        );
        let grown::Moved {
            range, from, to, ..
        } = moved;
        let it = format!("began to move range {range} from node {from} to node {to} at");
        let named = said.contains("move bound: ") && said.contains(&it);
        let waits = taken.len() == 1 && moved.ended.is_none();
        let why = || format!("seed {seed}: taken in {taken:?}, {moved:?}: {said}");
        (named && waits).then_some(()).ok_or_else(why)
    });
    verdict(&runs).expect("the bound on a move names the one that went with its leader");
}

/// The node that a replica goes to crashes while it is fed: it has made the replica, and has no data
/// of the range yet. The move is done if the node is back soon, and given up if it is not, and the
/// runs show both.
#[test]
fn a_move_to_a_node_that_crashes_has_an_end() {
    let ends = struck(grown::Shape::Destination, grown::Grown::was_fed);
    both_ends(grown::Shape::Destination, &ends, BOTH_ENDS);
}

/// The node that leads range 0 is cut off with moves open. It says that its office has ended and that
/// it gives them up, and another node's rebalancer goes on.
#[test]
fn an_office_that_ends_leaves_no_move_without_an_end() {
    struck(grown::Shape::Office, |report| {
        let ended = report.struck_move().and_then(|moved| moved.ended);
        let given_up = matches!(ended, Some((_, RebalancePhase::Abandoned)));
        println!(
            "O {} {:?} {:?}",
            report.seed,
            report.struck,
            report.office_went()
        );
        given_up && report.office_went().is_some()
    });
}

/// An operator takes a node out that has got half of its share, leads ranges and is about to get more.
/// Its replicas go to the four others, the rebalancer says once that it is empty, nothing goes to it
/// from the command on, and the four rest with 45 replicas and 15 leaders each, give or take one.
#[test]
fn a_node_that_is_to_go_is_emptied() {
    drained(grown::Shape::Drain);
}

/// The same, and the leader of a range crashes that has just taken a move.
#[test]
fn a_node_that_is_to_go_is_emptied_although_a_leader_crashes() {
    drained(grown::Shape::DrainAndLeader);
}

/// The runs in which an operator takes a node out.
fn drained(shape: grown::Shape) {
    let runs = sweep(grown_share(), |seed| {
        let report = grown::run(seed, shape, RangeVariants::correct(), GROWN_BOUND + REST);
        let after = |at: ananke_env::Instant| {
            let command = report.gone.map(|gone| gone.at);
            command.map(|command| at.max(command).duration_since(command).as_millis())
        };
        let emptied = report.emptied();
        println!(
            "D {shape:?} {seed} {:?} left after {:?} empty after {:?} settled {:?} moves {} given up {}",
            report.gone,
            report.left_after().map(|after| after.as_millis()),
            emptied.map(|at| at.and_then(after)),
            report.settled_in().map(|after| after.as_millis()),
            report.moves().len(),
            report.abandoned(),
        );
        report.check(GROWN_BOUND)
    });
    verdict(&runs).expect("the node is emptied and the others rest");
}

/// A node loses its store while replicas move, so none of its replicas may vote any more. Each is
/// moved off it before any replica is moved to even the nodes out, and the four others rest.
#[test]
fn what_was_on_a_lost_store_is_replaced_before_anything_is_evened_out() {
    replaced(grown::Shape::Store);
}

/// Two nodes lose their stores one after the other while a third leads every range. The ranges with
/// two replicas that may not vote are moved before those with one, which have the lowest ids, and no
/// replica is moved twice.
#[test]
fn a_range_with_two_replicas_on_lost_stores_goes_before_one_with_one() {
    replaced(grown::Shape::TwoStores);
}

/// The runs in which nodes lose their stores.
fn replaced(shape: grown::Shape) {
    let runs = sweep(grown_share(), |seed| {
        let report = grown::run(seed, shape, RangeVariants::correct(), GROWN_BOUND + REST);
        let took = report.replacing();
        let given_up: Vec<_> = report.given_up_after().collect();
        println!(
            "Q {shape:?} {seed} {:?} off after {:?} each in {:?} {:?} settled {:?} moves {} given up {} {given_up:?}",
            report.lost,
            report
                .replaced()
                .map(|after| after.map(|after| after.as_millis())),
            took.get(took.len() / 2).map(Duration::as_millis),
            took.last().map(Duration::as_millis),
            report.settled_in().map(|after| after.as_millis()),
            report.moves().len(),
            report.abandoned(),
        );
        let once = || match shape {
            grown::Shape::TwoStores => report.replaced_once(),
            _ => Ok(()),
        };
        report.check(GROWN_BOUND).and_then(|()| once())
    });
    verdict(&runs).expect("what may not vote is replaced first and the others rest");
}

/// `RebalancerIgnoresDrains`: the node that an operator takes out gets replicas until it has its share,
/// and the check of the drain says so, whatever another check says of the same run.
#[test]
fn a_rebalancer_that_ignores_drains_is_caught() {
    ignored(
        RangeVariant::RebalancerIgnoresDrains,
        grown::Shape::Drain,
        |report| report.emptied().err(),
        "a move to the node that is to go",
    );
}

/// `RebalancerIgnoresQuarantine`: replicas are evened out while some that may not vote wait, and the
/// check of the order says so, whatever another check says of the same run.
#[test]
fn a_rebalancer_that_ignores_quarantine_is_caught() {
    ignored(
        RangeVariant::RebalancerIgnoresQuarantine,
        grown::Shape::Store,
        |report| report.replaced().err(),
        "and range",
    );
}

/// The runs of `shape` with a policy that ignores something: `check` says `words` of each.
fn ignored(
    variant: RangeVariant,
    shape: grown::Shape,
    check: fn(&grown::Grown) -> Option<String>,
    words: &str,
) {
    let runs = sweep(grown_share(), |seed| {
        let variants = RangeVariants::of(&[variant]);
        let said = check(&grown::run(seed, shape, variants, GROWN_BOUND + REST));
        println!("I {variant:?} {seed} {said:?}");
        let named = said.as_ref().is_some_and(|said| said.contains(words));
        let why = || format!("seed {seed}: {said:?}");
        named.then_some(()).ok_or_else(why)
    });
    verdict(&runs).expect("the check names the policy that ignores it");
}

/// `RebalancerIgnoresTheCap`: nothing in flight counts, so every round fills every slot, and the
/// check of the cap says so, whatever another check says of the same run. Two empty nodes with two
/// moves each are four at once in any case, so a rebalancer that forgot the cap alone, and not what a
/// node takes on, is not seen in this run.
#[test]
fn a_rebalancer_that_counts_nothing_in_flight_is_caught() {
    let variants = RangeVariants::of(&[RangeVariant::RebalancerIgnoresTheCap]);
    let runs = sweep(grown_share(), |seed| {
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

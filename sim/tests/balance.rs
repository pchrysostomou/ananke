//! The rebalancer's task on three nodes and sixty ranges (`sim/balance.rs`; SHARD.md §7, Q29, Q31):
//! the leaders spread out from one node, whatever happens to range 0's leader or to another node
//! meanwhile, and then the cluster rests. And on five nodes, two of them empty at first: replicas and
//! leaders spread out to those (Q30).
// D-257

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use ananke_env::sim::Sim;
use ananke_env::{Instant, RebalancePhase, TraceEvent};
use ananke_shard::movement::PATIENCE;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::balance::rounds::{Ahead, Round};
use ananke_sim::balance::{Report, Shape, cluster, five, grown, run, thousand};
use ananke_sim::lean::lean;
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
/// all twenty. The night runs 250. One seed takes 3.6 to 6.6 CPU seconds (52111666920), 0.6 where the
/// run ends early (52128130140), and 4.5 to 14.7 where another rebalancer takes over (52153206733), so
/// with a tenth of the tier these eight tests would add almost a fifth to the night. The bounds below
/// were measured on more: on 600 seeds of each shape, and with an earlier rebalancer on 1,000 of the
/// first four, or 945 where the destination crashes (52110530047).
fn grown_share() -> u64 {
    (seeds() / 40).max(seeds().min(20))
}

/// How long after the last thing that was done to it a cluster that has grown rests. Measured up to
/// the last end of a move, the last hand-over and the last new leader, on seeds 0 to 599 of each shape
/// (52148916566, 52152832702):
///
/// | what happens | at most | in the mean |
/// |---|---|---|
/// | nothing | 21.3 s | 17.6 s |
/// | a leader crashes that has just taken a move | 19.3 s | 16.1 s |
/// | the node that a replica goes to crashes | 21.6 s | 16.3 s |
/// | the rebalancer's node is cut off | 19.1 s | 15.5 s |
/// | it crashes, and is back after 10 s | 15.3 s | 12.1 s |
/// | it crashes, and is back within half a second | 20.7 s | 16.5 s |
/// | an operator takes a node out | 19.1 s | 12.8 s |
/// | the same, and the leader of a range crashes | 17.8 s | 11.5 s |
/// | the same before the node holds anything, and range 0 is handed over twice | 17.1 s | 16.4 s |
/// | two first nodes lose their stores, with 36 ranges | 21.4 s | 18.3 s |
///
/// The last four were measured on seeds 0 to 999 (52264408705, 52271137372).
///
/// On 1,000 seeds with an earlier rebalancer the first four took 21.7, 19.7, 22.1 and 20.1 s at most
/// (52096316403, 52123411539). The bound is 35 % longer than the longest of all.
///
/// A run takes long if nodes 4 and 5 lead ranges early (52110530047). A move of such a range takes
/// part at both nodes, and each of them takes part in two at most, so fewer than four go at once. In
/// the longest calm run, seed 909, they led the ranges of 25 of its 74 moves, and fewer than four were
/// open for 20.7 of its 21.7 s. In the shortest, seed 378, they led none of them, and it took 11.7 s.
const GROWN_BOUND: Duration = Duration::from_secs(30);

/// The same where a first node loses its store. It took 28.6 s at most and 19.7 s in the mean on 1,000
/// seeds (52271137372), so the bound is a quarter longer than that. Where it takes long, the last ten
/// moves or so are of ranges that nodes 4 and 5 lead: they go two at a time, and slowly, since both nodes
/// install other ranges without a pause (seed 14, 52179346992;
/// [ananke#428](https://github.com/pchrysostomou/ananke/issues/428)).
// D-277
const STORE_BOUND: Duration = Duration::from_secs(36);

/// The same where an operator has taken another node out ten moves earlier, so that two nodes are emptied
/// and three are left. It took 28.8 s at most (seed 361) and 19.0 s in the mean on 1,000 seeds
/// (52256879819), and the bound is more than a third longer than that.
// D-277
const BOTH_BOUND: Duration = Duration::from_secs(39);

/// The bound on the rest of `shape`, which says how long its runs go on too.
const fn bound(shape: grown::Shape) -> Duration {
    match shape {
        grown::Shape::Store => STORE_BOUND,
        grown::Shape::DrainAndStore => BOTH_BOUND,
        _ => GROWN_BOUND,
    }
}

/// How many moves the run without a fault may give up. It was four at most, on one of 1,000 seeds,
/// and none on 538 (52096316403). Since a change is under way until it is applied it is four at most
/// too, on one of 600 seeds, and none on 317 (52148916566). The bound is half as much again.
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

/// Range 0's leader goes with four changes in flight, as `shape` says. Another node's rebalancer takes
/// over: it finds them, counts them, and goes on once they are over. Beside what every run is asked,
/// each change is over within the bound on a move, and the next office begins something. The bound is
/// 4 s (D-234), and the last of the four was over 480 ms after the strike at most, on 600 seeds of each
/// shape (52152832702).
/// And `also` is asked of the run.
fn another_takes_over(shape: grown::Shape, also: impl Fn(&grown::Grown) -> bool + Sync) {
    let runs = sweep(grown_share(), |seed| {
        let report = grown::run(seed, shape, RangeVariants::correct(), GROWN_BOUND + REST);
        let struck = report.struck.expect("the office is struck");
        let in_flight = report.changes().in_flight(struck.at);
        let over = in_flight
            .values()
            .map(|over| over.map(|over| over.duration_since(struck.at).as_millis()));
        println!(
            "O {shape:?} {seed} settled {:?} moves {} given up {} back {:?} struck {} over {:?}",
            report.settled_in().map(|after| after.as_millis()),
            report.moves().len(),
            report.abandoned(),
            report.went_back(),
            struck.at.as_nanos() / 1_000_000,
            over.collect::<Vec<_>>(),
        );
        report.check(GROWN_BOUND)?;
        let said = |what| format!("seed {seed}: {what}");
        report.taken_over().map_err(said)?;
        let (moved, went) = (report.struck_move(), report.office_went());
        let why =
            || format!("seed {seed}: {shape:?} struck {moved:?}, and the office went {went:?}");
        also(&report).then_some(()).ok_or_else(why)
    });
    verdict(&runs).expect("another rebalancer takes over, and the cluster rests");
}

/// It is cut off, and goes on as the old office until it learns that it leads no more. Then it says
/// that its office has ended and that it gives its moves up, the last one that it began among them.
#[test]
fn an_office_that_ends_leaves_no_move_without_an_end() {
    another_takes_over(grown::Shape::Office, |report| {
        let ended = report.struck_move().and_then(|moved| moved.ended);
        let given_up = matches!(ended, Some((_, RebalancePhase::Abandoned)));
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

/// An operator takes a node out that holds nothing yet, while the first moves to it are under way, and
/// range 0 is handed over at once. All that the next rebalancer hears at first says that the node is
/// empty, since the leader of those ranges cannot answer it. It says so only when it has heard of every
/// range, which is after those replicas have come and gone. Range 0 is handed back then, and that
/// office says it once more.
#[test]
fn a_new_office_calls_no_node_empty_while_a_move_to_it_may_be_under_way() {
    drained(grown::Shape::DrainAndOffices);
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
        let offices = match shape {
            grown::Shape::DrainAndOffices => report.unheard_of(),
            _ => Ok(()),
        };
        offices.map_err(|what| format!("seed {seed}: {what}"))?;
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

/// An operator takes a node out, and ten moves later one of the first three loses its store. Some of
/// those moves gave it replicas again that it had handed to the node that goes, and those come back as
/// what may not vote, like all the others there. Both nodes are emptied, and each of the three that are
/// left ends with every user range.
// D-277
#[test]
fn a_store_is_lost_while_a_node_that_is_to_go_is_emptied() {
    replaced(grown::Shape::DrainAndStore);
}

/// The runs in which nodes lose their stores.
fn replaced(shape: grown::Shape) {
    let runs = sweep(grown_share(), |seed| {
        let report = grown::run(seed, shape, RangeVariants::correct(), bound(shape) + REST);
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
        report.check(bound(shape)).and_then(|()| once())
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

/// After the strike: when the node that was struck started again, when the last of the changes was over that
/// were in flight as it went, and when another node's rebalancer had its office.
fn after_the_strike(report: &grown::Grown) -> [Option<Instant>; 3] {
    let struck = report.struck.expect("the office is struck");
    let later = || report.records.iter().filter(|record| record.at > struck.at);
    let back = later().find_map(|record| match record.event {
        TraceEvent::NodeRestarted { node } if u64::from(node.get()) == struck.node => {
            Some(record.at)
        }
        _ => None,
    });
    let next = later().find(|record| {
        let other = record
            .node
            .is_some_and(|node| u64::from(node.get()) != struck.node);
        other
            && matches!(
                record.event,
                TraceEvent::RebalancerOffice { began: true, .. }
            )
    });
    let over = report.changes().in_flight(struck.at);
    let over = over
        .into_values()
        .try_fold(Instant::ZERO, |last, over| Some(last.max(over?)));
    [back, over, next.map(|record| record.at)]
}

/// It crashes and stays away. Nobody says how its moves end. The node has no part in what comes next: it is
/// not back before the changes that it left are over and another rebalancer is at work (D-NNN).
#[test]
fn a_rebalancer_that_crashes_leaves_no_change_without_an_end() {
    another_takes_over(grown::Shape::Crash, |report| {
        let [back, Some(over), Some(next)] = after_the_strike(report) else {
            return false;
        };
        back.is_none_or(|back| back > over.max(next))
    });
}

/// The same, and its changes outlast the takeover, since the nodes that get the replicas stand still. The
/// next rebalancer counts them among its own four, which the cap asks of an office that is alone and
/// young (D-NNN).
#[test]
fn a_rebalancer_counts_the_changes_that_it_finds() {
    another_takes_over(grown::Shape::CrashAndStill, |_| true);
}

/// It crashes and is back within half a second. It knows nothing of its moves then, and may lead range
/// 0 again. On some of the runs it is back before the changes that it left are over, so that the next
/// rebalancer has its answers while it counts them (D-NNN).
#[test]
fn a_rebalancer_that_is_soon_back_leaves_no_change_without_an_end() {
    let amid = AtomicUsize::new(0);
    another_takes_over(grown::Shape::Back, |report| {
        let [back, over, _] = after_the_strike(report);
        let struck = report.struck.expect("the office is struck").at;
        if back.zip(over).is_some_and(|(back, over)| back < over) {
            amid.fetch_add(1, Ordering::Relaxed);
        }
        back.is_some_and(|back| back <= struck + Duration::from_millis(500))
    });
    let amid = amid.into_inner();
    println!("O Back: {amid} runs have the node back before the changes that it left are over");
    assert!(
        amid > 0,
        "no run has the node back amid the changes that it left"
    );
}

/// Whether a round is one that a pinned run is there for.
type Moment<'a> = &'a (dyn Fn(&Round) -> bool + Sync);

/// A seed that is fixed: the right code comes to the moment, and the broken one fails there in these
/// words.
struct Pin<'a> {
    shape: grown::Shape,
    seed: u64,
    moment: Moment<'a>,
    broken: RangeVariant,
    says: &'static str,
}

/// Three runs in which meta is behind a range's leader in the very round in which a rebalancer begins
/// a move. The leader's word is what it goes by, and every check of the shape holds. A share of a tier
/// can miss these moments, so the seeds are fixed. Each comes to its moment in 1, 3 and 15 rounds of its
/// 308 to 385. Where the leader's word is spoiled, each fails for what it is pinned for:
///
/// - on seed 4 of the crash it moves a range whose change is over, and meta has the voters from before
///   that change. If no leader names a generation, it goes by those and asks for a move from a node
///   that has no replica any more;
/// - on seed 5 a leader has committed the last configuration of a change and not applied it yet. The
///   change is still under way then, and only other ranges are moved. If a leader calls it over at the
///   commit, that range is moved too, by the voters of before, as on 25 of 284 seeds (52280202849);
/// - on seed 0 with nothing in the way one replica more is where the leader says and not where meta
///   does. If no leader names a generation, two even nodes look uneven, and a replica goes there and
///   later back, as on 21 of 283 seeds (52280202849).
#[test]
fn a_rebalancer_goes_by_the_leaders_word_where_meta_is_behind() {
    let itself = |round: &Round| {
        let mut ahead = round.ahead.iter();
        ahead.any(|(range, how)| *how == Ahead::Generation && round.began.contains(range))
    };
    let beside = |round: &Round, what: Ahead| {
        let mut ahead = round.ahead.iter();
        let other = ahead.any(|(range, how)| *how == what && !round.began.contains(range));
        other && !round.began.is_empty()
    };
    let pins = [
        Pin {
            shape: grown::Shape::Crash,
            seed: 4,
            moment: &itself,
            broken: RangeVariant::LeaderNamesNoGeneration,
            says: "a move of range 2 began",
        },
        Pin {
            shape: grown::Shape::Crash,
            seed: 5,
            moment: &|round| beside(round, Ahead::Unapplied),
            broken: RangeVariant::ChangeOverAtItsCommit,
            says: "a move of range 2 began",
        },
        Pin {
            shape: grown::Shape::Calm,
            seed: 0,
            moment: &|round| beside(round, Ahead::Generation),
            broken: RangeVariant::LeaderNamesNoGeneration,
            says: "a replica goes back",
        },
    ];
    let of = |pin: u64| &pins[usize::try_from(pin).expect("three pins")];
    let spoiled = sweep(pins.len() as u64, |pin| {
        let Pin {
            shape,
            seed,
            broken,
            says,
            ..
        } = of(pin);
        let variants = RangeVariants::of(&[*broken]);
        let said = grown::run(*seed, *shape, variants, GROWN_BOUND + REST).check(GROWN_BOUND);
        println!("L {shape:?} {seed} with {broken}: {said:?}");
        let named = said.as_ref().is_err_and(|said| said.contains(*says));
        let why = || format!("{shape:?}, seed {seed} with {broken}: {said:?}");
        named.then_some(()).ok_or_else(why)
    });
    verdict(&spoiled)
        .expect("a spoiled word of a leader is caught on the seed that is pinned for it");
    let runs = sweep(pins.len() as u64, |pin| {
        let Pin {
            shape,
            seed,
            moment: comes_to_it,
            ..
        } = of(pin);
        let report = grown::run(*seed, *shape, RangeVariants::correct(), GROWN_BOUND + REST);
        let rounds = report.rounds();
        let there: Vec<_> = rounds.iter().filter(|round| comes_to_it(round)).collect();
        let held = report.check(GROWN_BOUND);
        println!(
            "L {shape:?} {seed} {held:?}, {} of {} rounds: {there:?}",
            there.len(),
            rounds.len()
        );
        held?;
        let why = || format!("{shape:?}, seed {seed}: meta was behind in no round with a move");
        (!there.is_empty()).then_some(()).ok_or_else(why)
    });
    verdict(&runs).expect("the rebalancer goes by the leaders' word");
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

/// How long after the last fault, or after a node was added or taken out, the cluster that gets a node and
/// loses one is balanced. The longest of these two phases took 15.2 s on 200 seeds without faults, and this
/// is a quarter more. The first phase has more to move and a bound of its own ([`cluster::FILLING`]).
const CLUSTER_BOUND: Duration = Duration::from_secs(19);

/// How many seeds a run with 118 ranges has: 2 at the gate, 5 in CI, 100 before a merge and 1,000 in the
/// night. One costs as much as dozens of the other runs here (D-040).
fn cluster_share() -> u64 {
    match seeds() {
        few @ 0..=49 => few.div_ceil(10),
        some @ 50..=999 => some.div_ceil(20),
        many => many / 10,
    }
}

/// The runs of a cluster that gets a node and loses one, with `faults` or without. Each is judged where it
/// was made, and only the verdict is kept: twenty of these traces would fill a machine.
fn gets_a_node_and_loses_one(faults: bool, count: u64) {
    let runs = sweep(count, |seed| {
        let correct = RangeVariants::correct();
        let run = lean(|| cluster::run(seed, faults, correct, CLUSTER_BOUND + REST));
        println!("{}", run.figures());
        // Each check is asked once: they cost as much as a small run.
        let red = |(name, verdict): (_, Result<(), String>)| Some((name, verdict.err()?));
        let mut red: Vec<(&str, String)> = run.verdicts().into_iter().filter_map(red).collect();
        if run.uniform {
            let unbalanced = run.balanced(CLUSTER_BOUND).err();
            red.extend(unbalanced.map(|why| ("balance", why)));
        }
        let differ = run.read_twice(CLUSTER_BOUND).err();
        red.extend(differ.map(|why| ("balance read twice", why)));
        let late = (run.phases.iter()).find(|phase| phase.calm > phase.began + cluster::STRUCK);
        red.extend(late.map(|phase| {
            (
                "faults",
                format!("a phase had them for too long: {phase:?}"),
            )
        }));
        for (name, why) in &red {
            println!(
                "R {seed} {name}: {}",
                why.chars().take(900).collect::<String>()
            );
        }
        if let Some((name, why)) = red.first() {
            return Err(format!("seed {seed}: {name}: {why}"));
        }
        let rests: Vec<_> = (run.phases.iter())
            .map(cluster::Phase::came_to_rest)
            .collect();
        Ok::<_, String>((run.uniform, run.met(), rests))
    });
    let judged = |run: &Result<_, String>| run.as_ref().map(|_| ()).map_err(Clone::clone);
    let judged: Vec<Result<(), String>> = runs.iter().map(judged).collect();
    verdict(&judged).expect("a cluster gets a node, loses one, and is balanced");
    // Only a uniform schedule is asked for balance, so a tier without one would have asked nothing.
    let uniform = runs
        .iter()
        .filter(|run| matches!(run, Ok((true, ..))))
        .count();
    println!("S balance was asked on {uniform} of {count} seeds, those with a uniform schedule");
    assert!(uniform > 0, "no seed of {count} has a uniform schedule");
    let met: Vec<_> = runs.iter().flatten().map(|(_, met, _)| met).collect();
    let crashes = met.first().map_or(&[][..], |met| &met[..]);
    for (index, (which, _)) in crashes.iter().enumerate() {
        let runs = met.iter().filter(|met| met[index].1).count();
        println!(
            "S a crash of {which}, with moves open: in {runs} of {} runs",
            met.len()
        );
        if faults {
            let what = format!("a crash of {which}, with moves open:");
            at_least(CRASHES_MET[index], runs, met.len(), &what);
        }
    }
    if faults {
        let rests: Vec<_> = runs
            .iter()
            .flatten()
            .map(|(.., rests)| &rests[..])
            .collect();
        comes_to_rest(&rests);
    }
}

/// From how many runs on the shares below are asked: before a merge and in the night. Fewer runs say too little
/// of a share (D-061).
const SHARES_FROM: usize = 100;

/// In how many of a hundred runs with faults the replicas of each phase are in place while faults still come, at
/// the least: as five fill, as six fill and as one empties. On the first thousand seeds it was so in every run,
/// with four faults or more in each phase. [`cluster::WITHIN`] ends before [`cluster::STRUCK`] here, so a phase
/// that is not in place under its faults is red already, and what this asks is that the phases have faults.
const UNDER_FAULTS: [usize; 3] = [90, 90, 90];

/// In how many of a hundred runs with faults each crash of [`cluster::Run::met`] strikes while moves are open, at
/// the least, in its order. On the first thousand seeds it did in 98.6, 88.3, 82.9, 87.2 and 85.9 of a hundred,
/// and of their eight parts of 125 the leanest had it in 97.6, 81.6, 77.6, 80.8 and 80.0.
const CRASHES_MET: [usize; 5] = [90, 70, 70, 70, 70];

/// Asks that `what` is so in `floor` of a hundred runs at the least, where there are runs enough to ask.
fn at_least(floor: usize, count: usize, of: usize, what: &str) {
    assert!(
        of < SHARES_FROM || 100 * count >= floor * of,
        "{what} in {count} of {of} runs, and it should be in {floor} of a hundred at the least"
    );
}

/// How the phases of the runs with faults ended. In most runs some phase has its replicas in place while faults
/// still come, so the rebalancer finishes its work under them, and not only once they have stopped. Where there
/// are runs enough that is asked of each phase by itself ([`UNDER_FAULTS`]).
fn comes_to_rest(rests: &[&[Option<(bool, Duration)>]]) {
    for (index, which) in ["five fill", "six fill", "one empties"].iter().enumerate() {
        let of = rests.iter().filter_map(|phases| *phases.get(index)?);
        let (mut under, mut after): (Vec<_>, Vec<_>) = of.partition(|(under, _)| *under);
        for (how, ended) in [
            ("under the faults", &mut under),
            ("after they had stopped", &mut after),
        ] {
            ended.sort_unstable();
            let rest = |at: usize| ended.get(at).map(|(_, rest)| *rest);
            println!(
                "S {which}: in place {how} in {} of {} runs, and at rest {:?} after the last fault in the median, {:?} \
                 at the most",
                ended.len(),
                rests.len(),
                rest(ended.len() / 2),
                ended.last().map(|(_, rest)| *rest),
            );
        }
        let what = format!("{which}: in place under the faults");
        at_least(UNDER_FAULTS[index], under.len(), rests.len(), &what);
    }
    let some =
        |phases: &&&[Option<(bool, Duration)>]| phases.iter().flatten().any(|(under, _)| *under);
    let under = rests.iter().filter(some).count();
    println!(
        "S some phase ended under faults in {under} of {} runs",
        rests.len()
    );
    assert!(
        2 * under > rests.len(),
        "in {under} of {} runs only was a phase over under faults",
        rests.len()
    );
}

/// With nothing in its way.
#[test]
fn a_cluster_gets_a_node_and_loses_one() {
    gets_a_node_and_loses_one(false, seeds().min(1));
}

/// With faults from the first move of each phase until its replicas are in place, or for [`cluster::STRUCK`].
#[test]
fn a_cluster_gets_a_node_and_loses_one_under_faults() {
    gets_a_node_and_loses_one(true, cluster_share());
}

/// The two twins of this run, without faults: a rebalancer that evens out replicas and no leaders, and one
/// that leaves a node that is to go as it is. Neither cluster comes to rest, so the driver stops each run, and
/// on a uniform schedule the balance check has to say what is wrong. `RebalancerIgnoresQuarantine` is none of
/// them, for no node loses its store here: the runs of `sim/balance/grown.rs` in which one does catch it.
#[test]
fn a_rebalancer_that_ignores_leaders_or_drains_leaves_the_cluster_uneven() {
    for variant in [
        RangeVariant::RebalancerIgnoresLeaders,
        RangeVariant::RebalancerIgnoresDrains,
    ] {
        let broken = RangeVariants::of(&[variant]);
        let runs = sweep(cluster_share().div_ceil(10), |seed| {
            let run = lean(|| cluster::run(seed, false, broken, CLUSTER_BOUND + REST));
            let red = |(name, verdict): (_, Result<(), String>)| Some((name, verdict.err()?));
            let mut red: Vec<(&str, String)> = run.verdicts().into_iter().filter_map(red).collect();
            let unbalanced = run.balanced(CLUSTER_BOUND).err().filter(|_| run.uniform);
            red.extend(unbalanced.map(|why| ("balance", why)));
            for (name, why) in &red {
                println!(
                    "B {seed} {variant:?} {name}: {}",
                    why.chars().take(300).collect::<String>()
                );
            }
            let by = |check| red.iter().any(|(name, _)| *name == check);
            // The exit's equivalence test (SHARD.md §12): the fold and its second reading name the same
            // windows and the same first state out of balance on a run that the check is red on.
            if let Err(why) = run.read_twice(CLUSTER_BOUND) {
                return Err(format!("seed {seed}, {variant:?}: {why}"));
            }
            let caught = by("driver") && (by("balance") || !run.uniform);
            let missed = || format!("seed {seed}: {variant:?} is named by {red:?}");
            caught.then_some(()).ok_or_else(missed)
        });
        verdict(&runs).expect("the driver and the balance check name the broken rebalancer");
    }
}

/// How long the thousand ranges are watched once they are at rest.
const QUIET: Duration = Duration::from_secs(10);

/// How many seeds with faults a thousand ranges have: none at the gate, one in CI, two before a merge, and in the
/// night as many as two hours of one machine hold. One takes eight minutes and 9 GB (D-040). A run without faults
/// has one seed wherever there is one with faults.
fn thousand_share() -> u64 {
    match seeds() {
        0..=49 => 0,
        50..=999 => 1,
        1_000..=9_999 => 2,
        _ => 14,
    }
}

/// Ten ranges on three nodes become a thousand on ten, by splits and by the rebalancers' moves, and come to
/// rest there. Each run is judged where it was made, and only its verdict is kept.
#[test]
fn a_thousand_ranges_made_by_splits_come_to_rest_on_ten_nodes() {
    let runs = sweep(thousand_share().min(1), |seed| {
        let run = lean(|| thousand::run(seed, QUIET));
        println!("{}", run.figures());
        run.check()
    });
    verdict(&runs).expect("a thousand ranges come to rest");
}

/// How long after the last fault, or after a node was added or taken out, the replicas of a thousand ranges are
/// even. On two seeds without faults the longest of these phases had them in place after 72.1 s, and this is a
/// quarter more.
const CHANGED_BOUND: Duration = Duration::from_secs(91);

/// A thousand ranges on ten nodes get an eleventh node and lose one that is no bootstrap node (SHARD.md §12),
/// with `faults` or without. Each run is judged where it was made. A trace with faults takes more than half of a
/// machine with 16 GB, so the seeds run one after another.
fn a_thousand_ranges_get_a_node_and_lose_one(faults: bool, count: u64) {
    let judge = |seed| {
        let afterwards = CHANGED_BOUND + REST;
        let told = |part: &str, sim: &Sim| {
            let (records, bytes) = (sim.whole_trace_len(), sim.trace_bytes());
            println!(
                "P {seed} {part}: over at {:?}, {records} records with polls, {bytes} bytes",
                sim.now()
            );
        };
        let changed = lean(|| thousand::run_changed(seed, QUIET, faults, afterwards, told));
        let run = &changed.run;
        println!("{}, longest half {:?}", run.figures(), changed.longest_half);
        let red = |(name, said): (_, Result<(), String>)| Some((name, said.err()?));
        let mut red: Vec<(&str, String)> = changed.verdicts().into_iter().filter_map(red).collect();
        if run.uniform {
            let unbalanced = run.balanced(CHANGED_BOUND).err();
            red.extend(unbalanced.map(|why| ("balance", why)));
        }
        let mut struck = run.faults.iter();
        if struck.any(|fault| fault.kind == cluster::Kind::Crash) != faults {
            red.push(("crashes", format!("faults {faults}: {:?}", run.faults)));
        }
        for (name, why) in &red {
            let why: String = why.chars().take(900).collect();
            println!("R {seed} {name}: {why}");
        }
        let first = red.first();
        first.map_or(Ok(()), |(name, why)| {
            Err(format!("seed {seed}: {name}: {why}"))
        })
    };
    let runs: Vec<Result<(), String>> = (0..count).map(judge).collect();
    verdict(&runs).expect("a thousand ranges get a node, lose one, and are balanced");
}

#[test]
fn a_node_joins_a_thousand_ranges_and_one_goes() {
    a_thousand_ranges_get_a_node_and_lose_one(false, thousand_share().min(1));
}

/// The same with the network's faults and with crashes and cuts in each phase. Every node that crashed starts
/// again. All clocks run at one rate, for the rule on the frames of a tick needs that before the first change,
/// and a slow clock is no fault of the network.
#[test]
fn a_node_joins_a_thousand_ranges_and_one_goes_under_faults() {
    a_thousand_ranges_get_a_node_and_lose_one(true, thousand_share());
}

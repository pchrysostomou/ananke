//! The rebalancer's task on three nodes and sixty ranges (`sim/balance.rs`; SHARD.md §7, Q29, Q31):
//! the leaders spread out from one node, whatever happens to range 0's leader or to another node
//! meanwhile, and then the cluster rests.
// D-256

use std::time::Duration;

use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::balance::{Report, Shape, five, run};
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

// ---- probe, not for the tree ----

fn trial_measure(last_node: u64) {
    use ananke_env::{RebalancePhase, TraceEvent as E};
    let runs = sweep(seeds(), |seed| {
        let report = ananke_sim::balance::grown::run_on(seed, RangeVariants::correct(), last_node);
        let moves = report.moves();
        let ms = |d: Duration| d.as_micros() / 1000;
        let (mut done, mut given, mut open) = (Vec::new(), Vec::new(), 0);
        let (mut low, mut high) = (Vec::new(), Vec::new());
        let mut last = Duration::ZERO;
        for moved in &moves {
            match moved.ended {
                Some((at, phase)) => {
                    last = last.max(at.duration_since(report.began));
                    let took = ms(at.duration_since(moved.began));
                    if phase == RebalancePhase::Done {
                        done.push(took)
                    } else {
                        given.push((moved.range, took))
                    }
                }
                None => open += 1,
            }
            let after = |r: &&ananke_env::sim::TraceRecord| r.at >= moved.began;
            let accepted = report.records.iter().filter(after).find(|r| matches!(&r.event, E::RaftChangeAccepted { range, .. } if *range == moved.range));
            let created = report.records.iter().filter(after).find(|r| {
                r.node.is_some_and(|n| u64::from(n.get()) == moved.to)
                    && matches!(&r.event, E::RangeCreated { range, .. } if *range == moved.range)
            });
            if let (Some(accepted), Some(created)) = (accepted, created) {
                let took = ms(created.at.duration_since(accepted.at));
                if accepted.node.is_some_and(|n| n.get() <= 3) {
                    low.push(took)
                } else {
                    high.push(took)
                }
            }
        }
        println!(
            "Q {seed} moves {} given {given:?} open {open} last {} began {} replicas {:?} leads {:?}\nD {seed} {done:?}\nW {seed} {low:?}\nH {seed} {high:?}",
            moves.len(),
            ms(last),
            ms(report.began.duration_since(ananke_env::Instant::ZERO)),
            report.replicas(),
            report.leads(),
        );
        Ok::<(), String>(())
    });
    verdict(&runs).expect("a probe");
}

#[test]
fn trial_measure_two_empty() {
    trial_measure(5);
}

#[test]
fn trial_measure_one_empty() {
    trial_measure(4);
}

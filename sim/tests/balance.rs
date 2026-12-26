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

/// Trial only: what one seed costs on a cluster that has grown.
#[test]
#[allow(clippy::disallowed_methods, clippy::disallowed_types)]
fn trial_cost_of_a_grown_cluster() {
    let one = |seed: u64, how: &str| {
        let start = std::time::Instant::now();
        let report = ananke_sim::balance::grown::run(seed, RangeVariants::correct(), Duration::ZERO);
        let ran = start.elapsed();
        let checked = report.check();
        let all = start.elapsed();
        let moves = report.moves();
        let done = |moved: &&ananke_sim::balance::grown::Moved| {
            moved.ended.is_some_and(|(_, how)| how == ananke_env::RebalancePhase::Done)
        };
        let mut times: Vec<u128> = moves
            .iter()
            .filter_map(|moved| Some(moved.ended?.0.duration_since(moved.began).as_millis()))
            .collect();
        times.sort_unstable();
        let at_once = moves.iter().map(|one| {
            let open = |other: &&ananke_sim::balance::grown::Moved| {
                other.began <= one.began && other.ended.is_none_or(|(at, _)| at > one.began)
            };
            moves.iter().filter(open).count()
        });
        let last = report.records.last().map(|record| record.at);
        println!(
            "P {how} {seed} ran {} all {} records {} simulated {last:?} moves {} done {} longest {:?} median {:?} at_once {:?} settled {:?} decided {} replicas {:?} leads {:?} checked {checked:?}",
            ran.as_millis(), all.as_millis(), report.records.len(), moves.len(),
            moves.iter().filter(done).count(), times.last(), times.get(times.len() / 2), at_once.max(),
            report.settled_in(), report.decisions().len(), report.replicas(), report.leads(),
        );
    };
    one(0, "alone");
    one(1, "alone");
    let _ = sweep(seeds(), |seed| one(seed, "beside"));
}

/// Trial only: what the ranges look like that hold a grown cluster back.
#[test]
fn trial_why_a_grown_cluster_rests_early() {
    use ananke_env::TraceEvent as E;
    use std::collections::BTreeMap;
    let _ = sweep(seeds(), |seed| {
        let report = ananke_sim::balance::grown::run(seed, RangeVariants::correct(), Duration::ZERO);
        let ms = |at: ananke_env::Instant| at.max(report.began).duration_since(report.began).as_millis();
        let end = report.records.last().map_or(0, |record| ms(record.at));
        let mut real: BTreeMap<u64, (u64, Vec<u64>, u128)> = BTreeMap::new();
        let mut meta: BTreeMap<u64, (u64, Vec<u64>, u128)> = BTreeMap::new();
        let mut led: BTreeMap<u64, (u64, u64)> = BTreeMap::new();
        for record in &report.records {
            match &record.event {
                E::RangeCreated { range, generation, voters, .. } | E::RangeDescriptor { range, generation, voters, .. } => {
                    if real.get(range).is_none_or(|held| held.0 < *generation) {
                        real.insert(*range, (*generation, voters.clone(), ms(record.at)));
                    }
                }
                E::MetaApplied { descriptors, .. } => for one in descriptors {
                    if meta.get(&one.range).is_none_or(|held| held.0 < one.generation) {
                        meta.insert(one.range, (one.generation, one.voters.clone(), ms(record.at)));
                    }
                },
                E::RaftLeader { range, server, term, .. } => {
                    if led.get(range).is_none_or(|held| held.1 < *term) { led.insert(*range, (*server, *term)); }
                }
                _ => {}
            }
        }
        let behind: Vec<String> = real.iter().filter(|(id, _)| **id > 1).filter(|(id, held)| meta.get(id).map(|m| m.0) != Some(held.0))
            .map(|(id, held)| format!("{id}: real {held:?} meta {:?} leader {:?}", meta.get(id), led.get(id))).collect();
        println!("\nD {seed} end {end} spread {:?} {:?} behind {} {:?}", report.replicas().values().collect::<Vec<_>>(), report.leads().values().collect::<Vec<_>>(), behind.len(), behind.iter().take(3).collect::<Vec<_>>());
        for moved in report.moves() {
            if moved.ended.is_some_and(|(_, how)| how == ananke_env::RebalancePhase::Done) { continue; }
            let mut told: Vec<String> = Vec::new();
            let mut leader = 0;
            for record in &report.records {
                if let E::RaftLeader { range, server, .. } = &record.event && *range == moved.range {
                    if record.at < moved.began { leader = *server; } else { told.push(format!("lead {server} +{}", ms(record.at))); }
                }
                if record.at < moved.began { continue; }
                let node = record.node.map_or(0, |node| node.get());
                let word = match &record.event {
                    E::RaftChangeAccepted { range, term, .. } if *range == moved.range => format!("accepted {node} t{term}"),
                    E::RaftChangeGivenUp { range, silent, .. } if *range == moved.range => format!("givenup {node} silent {silent}"),
                    E::RaftLearnerRound { range, ticks, caught_up, .. } if *range == moved.range => format!("round {node} {ticks}t {caught_up}"),
                    E::RaftConfig { range, joint, .. } if *range == moved.range => format!("config {node} joint {joint}"),
                    E::RangeCreated { range, .. } if *range == moved.range => format!("created {node}"),
                    E::RangeRemoved { range, .. } if *range == moved.range => format!("removed {node}"),
                    E::RebalanceMove { range, phase, .. } if *range == moved.range => format!("{phase:?}"),
                    E::LeaderTransferDecided { range, from, to, .. } if *range == moved.range => format!("handover {from}>{to}"),
                    _ => continue,
                };
                told.push(format!("{word} +{}", ms(record.at)));
            }
            let many = told.len();
            told.truncate(16);
            println!("A {seed} r{} {}>{} leader {leader} began +{} ended {:?} of {many}: {}", moved.range, moved.from, moved.to, ms(moved.began), moved.ended.map(|(at, _)| ms(at)), told.join(", "));
        }
    });
}

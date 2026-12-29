//! A thousand ranges on ten nodes ([`ananke_sim::balance::thousand`]; SPEC §4, SHARD.md §12). One of these runs takes
//! more than half of a machine with 16 GB. So they have a binary of their own, which a shard starts after another one
//! has ended, and each test holds [`ALONE`] while it runs, for the tests of one binary start at once.
// D-284

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use ananke_env::sim::Sim;
use ananke_sim::balance::{cluster, thousand};
use ananke_sim::lean::lean;
use ananke_sim::{seeds, sweep, verdict};

/// How long a run goes on after the window of the balance check.
const REST: Duration = Duration::from_secs(1);

/// Held by the test that runs.
static ALONE: Mutex<()> = Mutex::new(());

/// Waits until no other test of this binary runs. One that failed has let the lock go.
fn alone() -> MutexGuard<'static, ()> {
    ALONE.lock().unwrap_or_else(PoisonError::into_inner)
}

/// How long the thousand ranges are watched once they are at rest.
const QUIET: Duration = Duration::from_secs(10);

/// How many seeds with faults a thousand ranges have: none at the gate, one in CI, two before a merge, and in the
/// night as many as fit into 100 minutes of one machine by the slowest of them, 461 s. One takes up to
/// 9.52 GB (D-040). A run without faults has one seed wherever there is one with faults.
fn thousand_share() -> u64 {
    match seeds() {
        0..=49 => 0,
        50..=999 => 1,
        1_000..=9_999 => 2,
        _ => 13,
    }
}

/// Ten ranges on three nodes become a thousand on ten, by splits and by the rebalancers' moves, and come to
/// rest there. Each run is judged where it was made, and only its verdict is kept.
#[test]
fn a_thousand_ranges_made_by_splits_come_to_rest_on_ten_nodes() {
    let _alone = alone();
    let runs = sweep(thousand_share().min(1), |seed| {
        let run = lean(|| thousand::run(seed, QUIET));
        println!("{}", run.figures());
        run.check()
    });
    verdict(&runs).expect("a thousand ranges come to rest");
}

/// How long after the last fault, or after a node was added or taken out, the replicas of a thousand ranges are
/// even. On the seeds that a tier runs the longest of these phases, one without faults, had them in place after
/// 73.1 s, and this is a quarter more.
const CHANGED_BOUND: Duration = Duration::from_secs(92);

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
    let _alone = alone();
    a_thousand_ranges_get_a_node_and_lose_one(false, thousand_share().min(1));
}

/// The same with the network's faults and with crashes and cuts in each phase. Every node that crashed starts
/// again. All clocks run at one rate, for the rule on the frames of a tick needs that before the first change,
/// and a slow clock is no fault of the network.
#[test]
fn a_node_joins_a_thousand_ranges_and_one_goes_under_faults() {
    let _alone = alone();
    a_thousand_ranges_get_a_node_and_lose_one(true, thousand_share());
}

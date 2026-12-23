//! Issue 348 rests on D-035's quarantine: a replica that comes back after its node lost its
//! store votes for nobody and says so in every answer. A crash inside the re-seed must not
//! leave one that does neither (issues #99 and #100).

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{RecoveredAs, TraceEvent};
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::far_behind;
use ananke_sim::reseed_cut_short::{self, CutShort};
use ananke_sim::shard;

fn run(seed: u64, after: Duration) -> CutShort {
    reseed_cut_short::run(seed, after, NodeVariants::correct())
}

fn line(run: &CutShort) -> String {
    let states: Vec<String> = run
        .restated
        .iter()
        .map(|(range, state)| format!("{range}:{}", state.as_str()))
        .collect();
    format!(
        "seed {}, crash {:>5.2} ms after the refusal: {}{}; given nothing in 4 s {:?}; votes without a mark {:?}; ranges whose next leader has one: {:?}; checks: {:?}",
        run.seed,
        run.after.as_secs_f64() * 1e3,
        if run.refused_again { "refused again " } else { "" },
        states.join(" "),
        run.empty,
        run.votes,
        run.elected,
        run.check()
    )
}

/// Every moment of one seed's re-seed.
#[test]
fn no_crash_inside_a_reseed_leaves_a_replica_without_its_mark() {
    let mut bad = Vec::new();
    for step in 0..=40u32 {
        let run = run(3, Duration::from_millis(1) * step);
        println!("{}", line(&run));
        // The control of the count that the sharded sweep's test makes.
        assert!(after_loss(&run.records).cut > 0, "the crash fell inside the re-seed");
        if !run.unmarked().is_empty() {
            bad.push((step, run.unmarked()));
        }
    }
    assert!(bad.is_empty(), "milliseconds and unmarked ranges: {bad:?}");
}

/// Other seeds, each at a few moments.
#[test]
fn no_crash_inside_a_reseed_leaves_a_replica_without_its_mark_on_any_seed() {
    let mut bad: BTreeMap<u64, usize> = BTreeMap::new();
    let mut runs = 0;
    let (mut voted, mut elected, mut starved) = (0, 0, 0);
    for seed in 0..ananke_sim::seeds() {
        for after in [4u64, 8, 12, 16, 20] {
            let run = run(seed, Duration::from_millis(after));
            runs += 1;
            if !run.unmarked().is_empty() {
                *bad.entry(seed).or_insert(0) += 1;
                voted += usize::from(!run.votes.is_empty());
                elected += usize::from(!run.elected.is_empty());
                starved += usize::from(!run.empty.is_empty());
            }
        }
    }
    let with = bad.values().sum::<usize>();
    println!(
        "{runs} runs: {with} leave a replica without its mark, on {} seeds; in {starved} its leader gives it nothing for 4 s, in {voted} it votes, in {elected} its vote elects a leader",
        bad.len()
    );
    assert!(bad.is_empty());
}

/// The same crash, and an operator who clears the refused directory away while the node is
/// down. A start that finds no store in the configured directory must not make a new one
/// there while a re-seed's directory stands beside it.
#[test]
fn a_node_left_with_an_unfinished_directory_alone_is_refused_and_opens_no_fresh_store() {
    let mut fresh = Vec::new();
    for seed in 0..ananke_sim::seeds() {
        let run = reseed_cut_short::run_cleared(
            seed,
            Duration::from_millis(12),
            NodeVariants::correct(),
        );
        run.check().unwrap_or_else(|violation| panic!("{violation}"));
        if !run.refused_again || !run.unmarked().is_empty() {
            fresh.push((seed, run.unmarked().len(), run.votes.values().sum::<usize>()));
        }
    }
    assert!(
        fresh.is_empty(),
        "seed, replicas without a mark, votes they granted: {fresh:?}"
    );
}

/// The pair of the two tests above: a start that opens the newest directory whatever its
/// marker says opens the unfinished one. Issue #99 found that this variant had no case.
#[test]
fn a_start_that_opens_an_unfinished_reseed_is_caught() {
    let bad = NodeVariants::of(&[NodeVariant::OpenNewestEvenIfLost]);
    let (mut caught, mut voted) = (0, 0);
    for seed in 0..ananke_sim::seeds() {
        let run = reseed_cut_short::run(seed, Duration::from_millis(12), bad);
        caught += u64::from(!run.unmarked().is_empty());
        voted += u64::from(!run.votes.is_empty());
    }
    println!(
        "{caught} of {} seeds bring a replica back without its mark, on {voted} it votes",
        ananke_sim::seeds()
    );
    assert!(2 * caught > ananke_sim::seeds());
}

/// How long a range stands still when a node that is far behind returns and the leader, which
/// went on with the re-seeded server, restarts. As built it does not wait for that node.
#[test]
fn a_range_waits_for_no_node_that_is_far_behind() {
    let mut waits = Vec::new();
    let mut never = Vec::new();
    for seed in 0..ananke_sim::seeds() {
        let run = far_behind::run(seed, NodeVariants::correct());
        let said: Vec<String> = run
            .waits
            .iter()
            .map(|(range, wait)| match wait {
                Some(wait) => format!("{range}: {:.0} ms", wait.as_secs_f64() * 1e3),
                None => format!("{range}: never"),
            })
            .collect();
        println!(
            "seed {seed}: server {} restarts, {} was away; {}; checks: {:?}",
            run.stays,
            run.away,
            said.join(", "),
            run.check
        );
        for (&range, wait) in &run.waits {
            match wait {
                Some(wait) => waits.push(*wait),
                None => never.push((seed, range)),
            }
        }
    }
    waits.sort();
    let at = |share: usize| waits.get((waits.len() - 1) * share / 100).copied();
    println!(
        "{} elections: half commit within {:?}, 90 % within {:?}, the slowest within {:?}; never in 8 s: {never:?}",
        waits.len(),
        at(50),
        at(90),
        at(100)
    );
    assert!(never.is_empty());
    assert!(at(90) < Some(Duration::from_millis(100)), "a range waits");
}

/// What one run of the sharded sweep says of its servers after they lost their stores.
#[derive(Default)]
struct AfterLoss {
    refusals: usize,
    /// The re-seeds that a crash cut before every range's mark was durable.
    cut: usize,
    /// Replicas restated without a mark on a server that had lost its store.
    unmarked: usize,
    /// Votes such a server granted, by range and term.
    votes: Vec<(u64, u64, u64)>,
    /// Terms such a server led.
    led: Vec<(u64, u64, u64)>,
}

fn after_loss(records: &[TraceRecord]) -> AfterLoss {
    let mut seen = AfterLoss::default();
    let mut lost: BTreeSet<u64> = BTreeSet::new();
    // The ranges of each server whose mark is still to come.
    let mut waiting: BTreeMap<u64, BTreeSet<u64>> = BTreeMap::new();
    for record in records {
        match &record.event {
            TraceEvent::RaftRefused { server, .. } => {
                seen.refusals += 1;
                lost.insert(*server);
                waiting.insert(*server, BTreeSet::new());
            }
            TraceEvent::RaftReplicaRefused { server, range } => {
                waiting.entry(*server).or_default().insert(*range);
            }
            TraceEvent::RaftReseeded { server, range } => {
                if let Some(ranges) = waiting.get_mut(server) {
                    ranges.remove(range);
                }
            }
            TraceEvent::NodeCrashed { node } => {
                let server = u64::from(node.get());
                if waiting.get(&server).is_some_and(|ranges| !ranges.is_empty()) {
                    seen.cut += 1;
                    waiting.remove(&server);
                }
            }
            TraceEvent::RaftRecovered { server, state, .. } => {
                if lost.contains(server) && *state == RecoveredAs::Neither {
                    seen.unmarked += 1;
                }
            }
            TraceEvent::RaftVote {
                server,
                range,
                term,
                granted: true,
                ..
            } => {
                if lost.contains(server) {
                    seen.votes.push((*server, *range, *term));
                }
            }
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } => {
                if lost.contains(server) {
                    seen.led.push((*server, *range, *term));
                }
            }
            _ => {}
        }
    }
    seen
}

/// The lemma itself, asked of the sharded sweep as it stands: a server that lost its store
/// grants no vote and no pre-vote again, and leads nothing. Beside it, how often the sweep
/// crashes a node inside its re-seed at all.
#[test]
fn the_sharded_sweep_lets_no_server_vote_after_its_loss() {
    let seen = ananke_sim::sweep(ananke_sim::seeds(), |seed| {
        (seed, after_loss(shard::run(seed).records()))
    });
    let refusals: usize = seen.iter().map(|(_, s)| s.refusals).sum();
    let cut: Vec<(u64, usize)> = seen
        .iter()
        .filter(|(_, s)| s.cut > 0)
        .map(|(seed, s)| (*seed, s.cut))
        .collect();
    let unmarked: Vec<(u64, usize)> = seen
        .iter()
        .filter(|(_, s)| s.unmarked > 0)
        .map(|(seed, s)| (*seed, s.unmarked))
        .collect();
    let voted: Vec<_> = seen
        .iter()
        .filter(|(_, s)| !s.votes.is_empty() || !s.led.is_empty())
        .map(|(seed, s)| (*seed, s.votes.clone(), s.led.clone()))
        .collect();
    println!(
        "{} seeds, {refusals} refusals; a crash inside the re-seed on {cut:?}; replicas back without a mark on {unmarked:?}; votes or terms led after a loss on {} seeds: {voted:?}",
        seen.len(),
        voted.len()
    );
    assert!(voted.is_empty());
}

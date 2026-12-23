//! Trial only, never merged: what the rules of #349 and #353 do to transfers, to the time a
//! range has no leader, and to the margins of the liveness bounds, over the sweeps' own runs.

use std::collections::BTreeMap;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, TraceEvent};
use ananke_raft::core::Variant;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::{self, Cluster, TimerResets};
use ananke_sim::{membership, seeds, shard, sweep};

include!("support/left_fold.rs");

/// The five longest of a reading, each with its seed.
fn longest(name: &str, what: &str, bound: Duration, of: &mut Vec<(Duration, u64)>) {
    of.sort_unstable();
    let n = of.len();
    if n == 0 {
        return;
    }
    let at = |part: usize| ms(of[(n * part / 1_000).min(n - 1)].0);
    let top: Vec<String> = of
        .iter()
        .rev()
        .take(5)
        .map(|(long, seed)| format!("{:.1} (seed {seed})", ms(*long)))
        .collect();
    println!(
        "bound {name}: {what}, bound {:.0} ms: {n} readings, half within {:.1}, 99 of 100 within \
         {:.1}, longest {}",
        ms(bound),
        at(500),
        at(990),
        top.join(", ")
    );
}

/// What one run of the Raft sweep's scenario says.
struct Raft {
    told: Told,
    /// The longest a running replica that does not lead went without a reset, by its share of
    /// the timer check's bound.
    stretch: f64,
    by_key: Vec<Duration>,
    by_range: Vec<Duration>,
    failed: Option<String>,
}

fn of_raft(report: &raft::Report, failed: Option<String>) -> Raft {
    let uniform = report.uniform();
    let some = |of: BTreeMap<_, Option<Duration>>| -> Vec<Duration> {
        if uniform {
            of.into_values().flatten().collect()
        } else {
            Vec::new()
        }
    };
    raft::LONGEST_STRETCH.with(|longest| longest.set(0.0));
    let _ = report.timer_gaps(TimerResets::ALL);
    let stretch = raft::LONGEST_STRETCH.with(std::cell::Cell::get);
    let by_range = report.writes_after_heal_by_starting_range();
    let by_range = if uniform {
        by_range.into_values().flatten().collect()
    } else {
        Vec::new()
    };
    Raft {
        told: told(&report.records),
        stretch,
        by_key: some(report.writes_after_heal_by_key()),
        by_range,
        failed,
    }
}

fn tell_raft(name: &str, runs: Vec<Raft>) {
    let bound = raft::election_max() * raft::LIVENESS_TIMEOUTS;
    let mut by_key = Vec::new();
    let mut by_range = Vec::new();
    let mut stretches = Vec::new();
    for (seed, run) in runs.iter().enumerate() {
        by_key.extend(run.by_key.iter().map(|long| (*long, seed as u64)));
        by_range.extend(run.by_range.iter().map(|long| (*long, seed as u64)));
        let timer = raft::election_max() * raft::TIMER_TIMEOUTS;
        stretches.push((timer.mul_f64(run.stretch), seed as u64));
    }
    longest(
        name,
        "the slowest write to a key after the heal",
        bound,
        &mut by_key,
    );
    longest(
        name,
        "a range's first write after the heal",
        bound,
        &mut by_range,
    );
    longest(
        name,
        "a follower's time without contact, a vote or a candidacy",
        raft::election_max() * raft::TIMER_TIMEOUTS,
        &mut stretches,
    );
    let failed: Vec<(usize, &String)> = runs
        .iter()
        .enumerate()
        .filter_map(|(seed, run)| run.failed.as_ref().map(|why| (seed, why)))
        .collect();
    println!("bound {name}: {} runs failed a check", failed.len());
    for (_, why) in failed.iter().take(5) {
        println!("bound {name}: failed: {why}");
    }
    let told: Vec<Told> = runs.into_iter().map(|run| run.told).collect();
    tell(name, &told);
}

/// What happened in the run of `seed` from shortly before `since` to `long` after it.
fn show(seed: u64, since: Instant, long: Duration) {
    let report = raft::run(seed, Variant::Correct);
    println!(
        "show seed {seed}: {:.1} ms without a leader from {since:?}; a majority up at the end: \
         {:?}; impaired: {:?}",
        ms(long),
        report.ranges_with_a_majority_up(),
        report.impaired_voters(),
    );
    let mut shown = 0;
    for record in &report.records {
        let at = record.at;
        if at + Duration::from_millis(400) < since || at > since + long + Duration::from_millis(20)
        {
            continue;
        }
        let kept = match &record.event {
            TraceEvent::NodeCrashed { .. }
            | TraceEvent::NodeRestarted { .. }
            | TraceEvent::PartitionStarted { .. }
            | TraceEvent::PartitionHealed { .. }
            | TraceEvent::LinkBlocked { .. }
            | TraceEvent::LinkUnblocked { .. }
            | TraceEvent::RaftRefused { .. }
            | TraceEvent::RaftReplicaRefused { .. }
            | TraceEvent::RaftReseeded { .. }
            | TraceEvent::RaftLeader { .. }
            | TraceEvent::RaftQuorumLost { .. }
            | TraceEvent::RaftTransfer { .. }
            | TraceEvent::RaftSnapshotGaveUp { .. } => true,
            TraceEvent::RaftTerm { role, .. } => *role != "pre-candidate",
            TraceEvent::RaftVote { pre, granted, .. } => !*pre && !*granted,
            _ => false,
        };
        if kept && shown < 160 {
            shown += 1;
            println!("show seed {seed}: {at:?} {:?}", record.event);
        }
    }
}

#[test]
fn left_timers_one_group() {
    let runs = sweep(seeds(), |seed| {
        let report = raft::run(seed, Variant::Correct);
        let failed = report.check().err();
        of_raft(&report, failed)
    });
    let mut long: Vec<(Duration, u64, Instant)> = runs
        .iter()
        .enumerate()
        .flat_map(|(seed, run)| {
            let of = run.told.stretches.iter();
            of.map(move |one| (one.long, seed as u64, one.since))
        })
        .collect();
    long.sort_by_key(|(long, seed, _)| (std::cmp::Reverse(*long), *seed));
    tell_raft("raft, one group", runs);
    for (long, seed, since) in long.into_iter().take(2) {
        show(seed, since, long);
    }
}

#[test]
fn left_timers_on_the_node() {
    let runs = sweep(seeds(), |seed| {
        let report = raft::run_on_the_node(
            seed,
            Variant::Correct,
            NodeVariants::correct(),
            RangeVariants::correct(),
        );
        let failed = report.check().err();
        of_raft(&report, failed)
    });
    tell_raft("raft, the node", runs);
}

#[test]
fn left_timers_sharded() {
    let runs = sweep(seeds(), |seed| {
        let report = shard::run(seed);
        let failed = report.check().err();
        of_raft(&report.checked, failed)
    });
    tell_raft("sharded", runs);
}

fn membership_of(name: &str, cluster: Cluster) {
    let runs = sweep(seeds(), |seed| {
        let report = membership::run_on(cluster, seed, Variant::Correct);
        let failed = report.check().err();
        let mut read: Vec<(&'static str, Duration)> = Vec::new();
        if report.uniform() {
            let some = |what, long: Option<Duration>| long.map(|long| (what, long));
            read.extend(some("write", report.time_to_write_after_heal()));
            read.extend(some("gap", report.longest_completion_gap()));
            for range in report.ranges() {
                read.extend(some(
                    "range write",
                    report.time_to_write_after_heal_of(range),
                ));
                read.extend(some("range gap", report.longest_completion_gap_of(range)));
            }
        }
        (told(&report.records), read, failed)
    });
    for (what, says, bound) in [
        (
            "write",
            "the first write after the heal",
            raft::election_max() * raft::LIVENESS_TIMEOUTS,
        ),
        (
            "gap",
            "the longest gap in answers",
            membership::availability_bound(),
        ),
        (
            "range write",
            "a range's first write after the heal",
            raft::election_max() * membership::RANGE_LIVENESS_TIMEOUTS,
        ),
        (
            "range gap",
            "a range's longest gap in answers",
            membership::range_availability_bound(),
        ),
    ] {
        let mut of: Vec<(Duration, u64)> = Vec::new();
        for (seed, (_, read, _)) in runs.iter().enumerate() {
            of.extend(
                read.iter()
                    .filter(|(kind, _)| *kind == what)
                    .map(|(_, long)| (*long, seed as u64)),
            );
        }
        longest(name, says, bound, &mut of);
    }
    let failed: Vec<&String> = runs.iter().filter_map(|run| run.2.as_ref()).collect();
    println!("bound {name}: {} runs failed a check", failed.len());
    for why in failed.iter().take(5) {
        println!("bound {name}: failed: {why}");
    }
    let told: Vec<Told> = runs.into_iter().map(|run| run.0).collect();
    tell(name, &told);
}

#[test]
fn left_timers_membership_one_group() {
    membership_of("membership, one group", Cluster::OneGroup);
}

#[test]
fn left_timers_membership_on_the_node() {
    membership_of("membership, the node", Cluster::Node);
}

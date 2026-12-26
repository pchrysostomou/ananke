//! What the checks that read a trace cost for one record, and that the quick ones say what the
//! slow ones said (D-NNN).
//!
//! A check is a fold over the trace of a run. Some of them walked every replica of every range
//! at a record, so a run with a thousand ranges would have spent its time in them. The folds
//! made quick are compared here with what they were (`support/raft_folds_before.rs`), after
//! every record of the sweeps' own runs: each check by itself, in the same words. And a count
//! of steps ([`ananke_raft::steps`]) shows what a record costs at 10, 100 and 1,000 ranges, on
//! runs that a small generator writes ([`legal::Run`]).

use std::collections::BTreeMap;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::{Variant, Variants};
use ananke_raft::invariants::{Checker, Traced};
use ananke_raft::steps::taken;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::raft::Cluster;
use ananke_sim::{membership, raft, seeds, shard, sweep, verdict};

#[path = "support/raft_folds_before.rs"]
mod before;
#[path = "support/legal.rs"]
mod legal;

/// The most seeds of the correct system that each sweep compares, and of a broken variant.
const COMPARED: u64 = 200;
const COMPARED_BROKEN: u64 = 50;

/// The checks in the order of [`Checker::verdicts`].
const CHECKS: [&str; 8] = [
    "election safety",
    "log matching",
    "leader completeness",
    "commit by current term",
    "committed entries stay",
    "state machine safety",
    "commit majority",
    "incoming voters",
];

/// Feeds the records of one run to the Raft checks as they are and as they were, and compares
/// all eight after every record. Gives back which of them were violated.
fn the_same(
    records: &[TraceRecord],
    servers: u64,
    variants: Variants,
) -> Result<Vec<&'static str>, String> {
    // Check 13 asks about the ticks of a round. Both are given the same number.
    let ticks = ananke_raft::RaftConfig::default().election_ticks.0;
    let servers = usize::try_from(servers).expect("small");
    let mut now = ananke_sim::judging(Checker::for_membership(servers, ticks), variants);
    let mut then = before::Checker::for_membership(servers, ticks);
    if variants.contains(Variant::ReseededCountsAtOnce) {
        then = then.counting_servers();
    }
    for (at, record) in records.iter().enumerate() {
        let node = record.node.map(|node| u64::from(node.get()));
        let traced = Traced::new(node, &record.event);
        now.push(traced);
        then.push(traced);
        if now.verdicts() != then.verdicts() {
            return Err(format!(
                "after record {at} of {}, {:?}, the checks say {:?} and said {:?} before",
                records.len(),
                record.event,
                now.verdicts(),
                then.verdicts()
            ));
        }
    }
    let violated = CHECKS.into_iter().zip(now.verdicts());
    Ok(violated
        .filter_map(|(check, why)| why.map(|_| check))
        .collect())
}

/// One arm of a comparison: a name, how many seeds, the cores' variants, and the run.
type Arm = (
    String,
    u64,
    Variants,
    Box<dyn Fn(u64) -> Vec<TraceRecord> + Sync>,
);

/// Compares every arm of a sweep. The first is the correct system, on which no check may be
/// violated. Of the others together every check in `seen` must have been, so that the
/// comparison has had words to compare.
fn compare(sweep_of: &str, servers: u64, arms: &[Arm], seen: &[&str]) {
    let mut found: BTreeMap<&str, u64> = BTreeMap::new();
    for (arm, (name, most, variants, run)) in arms.iter().enumerate() {
        let outcomes = sweep(seeds().min(*most), |seed| {
            the_same(&run(seed), servers, *variants)
                .map_err(|why| format!("seed {seed} of {name} on the {sweep_of} sweep: {why}"))
        });
        let results: Vec<_> = outcomes.iter().map(|o| o.clone().map(|_| ())).collect();
        verdict(&results).unwrap_or_else(|why| panic!("{why}"));
        let mut violated: BTreeMap<&str, u64> = BTreeMap::new();
        for check in outcomes.into_iter().flatten().flatten() {
            *violated.entry(check).or_default() += 1;
        }
        eprintln!(
            "steps: {sweep_of} sweep, {name}: {} seeds, {violated:?}",
            results.len()
        );
        if arm == 0 {
            assert!(
                violated.is_empty(),
                "the correct system on the {sweep_of} sweep: {violated:?}"
            );
        }
        for (check, runs) in violated {
            *found.entry(check).or_default() += runs;
        }
    }
    for check in seen {
        assert!(
            found.contains_key(check),
            "no run of the {sweep_of} sweep violated {check}"
        );
    }
}

/// The arms of one sweep: the correct system first, then the variants of the three layers.
fn arms(
    run: fn(u64, Variants, NodeVariants, RangeVariants) -> Vec<TraceRecord>,
    cores: &[Variant],
    nodes: &[NodeVariant],
    ranges: &[RangeVariant],
) -> Vec<Arm> {
    let arm = |name: String, most, core: Variants, node: NodeVariants, range: RangeVariants| {
        let run = Box::new(move |seed| run(seed, core, node, range));
        (
            name,
            most,
            core,
            run as Box<dyn Fn(u64) -> Vec<TraceRecord> + Sync>,
        )
    };
    let (core, node, range) = (
        Variants::default(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    );
    let mut arms = vec![arm(
        "the correct system".into(),
        COMPARED,
        core,
        node,
        range,
    )];
    for &variant in cores {
        arms.push(arm(
            format!("{variant:?}"),
            COMPARED_BROKEN,
            variant.into(),
            node,
            range,
        ));
    }
    for &variant in nodes {
        arms.push(arm(
            format!("{variant:?}"),
            COMPARED_BROKEN,
            core,
            NodeVariants::of(&[variant]),
            range,
        ));
    }
    for &variant in ranges {
        arms.push(arm(
            format!("{variant:?}"),
            COMPARED_BROKEN,
            core,
            node,
            RangeVariants::of(&[variant]),
        ));
    }
    arms
}

/// The cores' variants that the Raft checks catch on some seed of the raft sweep.
const CORES: [Variant; 6] = [
    Variant::SendBeforePersist,
    Variant::ApplyBeforeCommit,
    Variant::CountOlderTermForCommit,
    Variant::TruncateOnEveryAppend,
    Variant::SnapshotWithoutCurrentLast,
    Variant::AdoptionAsBuilt,
];

#[test]
fn the_raft_checks_say_what_they_said_on_the_raft_sweep() {
    let run = |seed, core, _, _| raft::run(seed, core).records;
    // Each of these is violated on nearly half of the seeds of one variant or on more.
    let seen = [
        "commit majority",
        "commit by current term",
        "committed entries stay",
        "state machine safety",
    ];
    compare("raft", raft::SERVERS, &arms(run, &CORES, &[], &[]), &seen);
}

#[test]
fn the_raft_checks_say_what_they_said_on_the_node_sweep() {
    let run = |seed, core, node, range| raft::run_on_the_node(seed, core, node, range).records;
    compare(
        "node",
        raft::SERVERS,
        &arms(run, &CORES, &[], &[]),
        &["committed entries stay"],
    );
}

#[test]
fn the_raft_checks_say_what_they_said_on_the_sharded_sweep() {
    let run = |seed, core, node, range| shard::run_of(seed, core, node, range).records().to_vec();
    compare(
        "sharded",
        raft::SERVERS,
        &arms(run, &CORES, &[], &[]),
        &["committed entries stay"],
    );
}

#[test]
fn the_raft_checks_say_what_they_said_on_the_membership_sweep() {
    let run = |seed, core, node, range| {
        membership::run_on_node(Cluster::Node, seed, core, node, range).records
    };
    let cores = [CORES.as_slice(), &[Variant::SingleMajorityInJointConsensus]].concat();
    compare(
        "membership",
        raft::SERVERS,
        &arms(run, &cores, &[], &[]),
        &["committed entries stay"],
    );
}

/// The most and the mean of the steps that a record of each kind takes.
fn cost(
    records: &[(Option<u64>, TraceEvent)],
    mut push: impl FnMut(Traced<'_>),
) -> BTreeMap<String, (u64, u64)> {
    let mut costs: BTreeMap<String, (u64, u64, u64)> = BTreeMap::new();
    for (node, event) in records {
        let from = taken();
        push(Traced::new(*node, event));
        let steps = taken() - from;
        let kind = legal::kind(event);
        let (most, sum, count) = costs.entry(kind).or_default();
        (*most, *sum, *count) = (steps.max(*most), *sum + steps, *count + 1);
    }
    let mean = |(kind, (most, sum, count)): (String, (u64, u64, u64))| (kind, (most, sum / count));
    costs.into_iter().map(mean).collect()
}

/// The kinds of record whose cost grows with what they say, and not with the run: a crash and a
/// refusal speak of every replica of a node.
const ABOUT_A_NODE: [&str; 2] = ["NodeCrashed", "RaftRefused"];

/// A record costs the Raft checks the same steps at 10, 100 and 1,000 ranges.
#[test]
fn a_record_costs_the_raft_checks_the_same_at_a_thousand_ranges_as_at_ten() {
    let mut now = Vec::new();
    for ranges in [10, 100, 1000] {
        let records = legal::Run::new(ranges, 8).records();
        let mut checker = Checker::for_membership(3, 10);
        now.push(cost(&records, |record| checker.push(record)));
        assert_eq!(checker.verdict(), Ok(()), "{ranges} ranges");
        let mut checker = before::Checker::for_membership(3, 10);
        let then = cost(&records, |record| checker.push(record));
        for (kind, (most, mean)) in &then {
            let (most_now, mean_now) = now.last().expect("pushed")[kind];
            eprintln!(
                "steps: {ranges} ranges, {kind}: at most {most_now}, before {most}; on average \
                 {mean_now}, before {mean}"
            );
        }
    }
    for (kind, few) in &now[0] {
        if ABOUT_A_NODE.contains(&kind.as_str()) {
            continue;
        }
        for (ranges, many) in [(100, &now[1]), (1000, &now[2])] {
            assert_eq!(many[kind].0, few.0, "{kind} at {ranges} ranges and at 10");
        }
    }
}

/// A commit, an append and a cut cost the same steps in a group with a log of a thousand
/// entries as in one of ten. The first commit of a new leader is another matter: the majority
/// is asked of every entry under it, once for each leader.
#[test]
fn a_record_costs_the_raft_checks_the_same_in_a_long_log_as_in_a_short_one() {
    let mut now = Vec::new();
    for entries in [10, 100, 1000] {
        let records = legal::Run::new(1, entries).records();
        // Where the second leader's term begins.
        let second = |event: &TraceEvent| matches!(event, TraceEvent::RaftTerm { term: 2, .. });
        let at = records.iter().position(|(_, event)| second(event));
        let (first, rest) = records.split_at(at.expect("a second term"));
        let mut checker = Checker::for_membership(3, 10);
        let costs = [first, rest].map(|part| cost(part, |record| checker.push(record)));
        assert_eq!(checker.verdict(), Ok(()), "{entries} entries");
        let mut checker = before::Checker::for_membership(3, 10);
        let then = [first, rest].map(|part| cost(part, |record| checker.push(record)));
        for (part, (costs, then)) in costs.iter().zip(&then).enumerate() {
            for (kind, (most, _)) in then {
                eprintln!(
                    "steps: {entries} entries, leader {}, {kind}: at most {}, before {most}",
                    part + 1,
                    costs[kind].0
                );
            }
        }
        now.push(costs);
    }
    let first = [
        "RaftAppend",
        "RaftCommit",
        "RaftApply",
        "RaftSnapshot taken",
    ];
    let first = first.map(|kind| (0, kind));
    for (part, kind) in first.into_iter().chain([(1, "RaftTruncate")]) {
        let most = |costs: &[BTreeMap<String, (u64, u64)>; 2]| costs[part][kind].0;
        assert_eq!(
            most(&now[1]),
            most(&now[0]),
            "{kind} at 100 entries and at 10"
        );
        assert_eq!(
            most(&now[2]),
            most(&now[0]),
            "{kind} at 1,000 entries and at 10"
        );
    }
}

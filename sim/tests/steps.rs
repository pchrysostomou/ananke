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

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, NodeId, TraceEvent};
use ananke_raft::core::{Variant, Variants};
use ananke_raft::invariants::{Checker, Traced};
use ananke_raft::steps::taken;
use ananke_shard::invariants as range_checks;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::raft::Cluster;
use ananke_sim::{membership, raft, seeds, shard, sweep, verdict};

#[path = "support/raft_folds_before.rs"]
mod before;
#[path = "support/legal.rs"]
mod legal;
#[path = "support/range_folds_before/mod.rs"]
#[allow(dead_code)]
mod range_before;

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

/// `record` in the form that the Raft checks read.
fn traced(record: &TraceRecord) -> Traced<'_> {
    Traced::new(record.node.map(|node| u64::from(node.get())), &record.event)
}

/// [`the_same`], for the checks of the range layer: all 21 after every record, and what each of
/// them says of the end of the run.
fn the_same_of_ranges(records: &[TraceRecord]) -> Result<Vec<String>, String> {
    let mut now = range_checks::Checker::for_moves();
    let mut then = range_before::Checker::for_moves();
    let differ = |at: &str, says: &[Result<(), String>], said: &[Result<(), String>]| {
        let what = format!("the range checks say {says:?} and said {said:?} before");
        (says != said).then(|| format!("{at}, {what}"))
    };
    for (at, record) in records.iter().enumerate() {
        now.push(record);
        then.push(record);
        let says = now.verdicts().map(|(_, verdict)| verdict);
        let said = then.verdicts().map(|(_, verdict)| verdict);
        let at = format!("after record {at}, {:?}", record.event);
        differ(&at, &says, &said).map_or(Ok(()), Err)?;
    }
    let says = now.ends().map(|(_, verdict)| verdict);
    let said = then.ends().map(|(_, verdict)| verdict);
    differ("at the end", &says, &said).map_or(Ok(()), Err)?;
    let violated = now
        .ends()
        .into_iter()
        .filter(|(_, verdict)| verdict.is_err());
    Ok(violated.map(|(fold, _)| format!("{fold:?}")).collect())
}

/// Feeds the records of one run to the Raft checks as they are and as they were, and compares
/// all eight after every record. Gives back which of them were violated.
fn the_same(
    records: &[TraceRecord],
    servers: u64,
    variants: Variants,
) -> Result<Vec<&'static str>, String> {
    the_same_words(records.iter().map(traced), servers, variants)
        .map(|violated| violated.into_iter().map(|(check, _)| check).collect())
}

/// [`the_same`], of records in the form that the checks read. Gives back each violated check
/// with its words.
fn the_same_words<'a>(
    records: impl Iterator<Item = Traced<'a>>,
    servers: u64,
    variants: Variants,
) -> Result<Vec<(&'static str, String)>, String> {
    // Check 13 asks about the ticks of a round. Both are given the same number.
    let ticks = ananke_raft::RaftConfig::default().election_ticks.0;
    let servers = usize::try_from(servers).expect("small");
    let mut now = ananke_sim::judging(Checker::for_membership(servers, ticks), variants);
    let mut then = before::Checker::for_membership(servers, ticks);
    if variants.contains(Variant::ReseededCountsAtOnce) {
        then = then.counting_servers();
    }
    for (at, traced) in records.enumerate() {
        now.push(traced);
        then.push(traced);
        if now.verdicts() != then.verdicts() {
            return Err(format!(
                "after record {at}, {:?}, the checks say {:?} and said {:?} before",
                traced.event,
                now.verdicts(),
                then.verdicts()
            ));
        }
    }
    let violated = CHECKS.into_iter().zip(now.verdicts());
    Ok(violated
        .filter_map(|(check, why)| Some((check, why?.to_owned())))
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
            let records = run(seed);
            let raft = the_same(&records, servers, *variants);
            // The raft sweep has no ranges, and its runs trace none.
            let ranges = match sweep_of {
                "raft" => Ok(Vec::new()),
                _ => the_same_of_ranges(&records),
            };
            raft.and_then(|raft| Ok((raft, ranges?)))
                .map_err(|why| format!("seed {seed} of {name} on the {sweep_of} sweep: {why}"))
        });
        let results: Vec<_> = outcomes.iter().map(|o| o.clone().map(|_| ())).collect();
        verdict(&results).unwrap_or_else(|why| panic!("{why}"));
        let mut violated: BTreeMap<&str, u64> = BTreeMap::new();
        let mut of_ranges: BTreeMap<String, u64> = BTreeMap::new();
        for (raft, ranges) in outcomes.into_iter().flatten() {
            for check in raft {
                *violated.entry(check).or_default() += 1;
            }
            for check in ranges {
                *of_ranges.entry(check).or_default() += 1;
            }
        }
        eprintln!(
            "steps: {sweep_of} sweep, {name}: {} seeds, {violated:?}, ranges {of_ranges:?}",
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

// Each sweep below runs the variants under which some seed of 50 violates a Raft check on it. All
// 137 variants of the three layers were tried on all four sweeps, and the checks said what they
// had said on each (D-NNN). `seen` names the checks that a third of the seeds of one of these
// variants violate, or more.

#[test]
fn the_raft_checks_say_what_they_said_on_the_raft_sweep() {
    let run = |seed, core, _, _| raft::run(seed, core).records;
    let cores = [
        Variant::SendBeforePersist,
        Variant::ApplyBeforeCommit,
        Variant::CountOlderTermForCommit,
        Variant::TruncateOnEveryAppend,
        Variant::SnapshotWithoutCurrentLast,
        Variant::AdoptionAsBuilt,
    ];
    let seen = [
        "commit majority",
        "commit by current term",
        "committed entries stay",
        "state machine safety",
    ];
    compare("raft", raft::SERVERS, &arms(run, &cores, &[], &[]), &seen);
}

#[test]
fn the_raft_checks_say_what_they_said_on_the_node_sweep() {
    let run = |seed, core, node, range| raft::run_on_the_node(seed, core, node, range).records;
    let cores = [
        Variant::SendBeforePersist,
        Variant::ApplyBeforeCommit,
        Variant::CountOlderTermForCommit,
        Variant::TruncateOnEveryAppend,
        Variant::SnapshotWithoutCurrentLast,
    ];
    let nodes = [
        NodeVariant::DeferredFlushedEarly,
        NodeVariant::StepWhilePersisting,
        NodeVariant::InstallWithoutRepair,
        NodeVariant::TakeSkipsTheUserKeys,
    ];
    let ranges = [
        RangeVariant::IdBlockResumed,
        RangeVariant::RestartDropsRightHalves,
        RangeVariant::PlaceholderAcknowledges,
    ];
    let seen = [
        "commit majority",
        "commit by current term",
        "committed entries stay",
        "state machine safety",
    ];
    compare(
        "node",
        raft::SERVERS,
        &arms(run, &cores, &nodes, &ranges),
        &seen,
    );
}

#[test]
fn the_raft_checks_say_what_they_said_on_the_sharded_sweep() {
    let run = |seed, core, node, range| shard::run_of(seed, core, node, range).records().to_vec();
    let cores = [
        Variant::SendBeforePersist,
        Variant::ApplyBeforeCommit,
        Variant::TruncateOnEveryAppend,
    ];
    let nodes = [
        NodeVariant::StepWhilePersisting,
        NodeVariant::RefuseOneRangeOnly,
        NodeVariant::ServeBeforeRefusedMark,
        NodeVariant::TakeSkipsTheUserKeys,
    ];
    let ranges = [
        RangeVariant::IdBlockResumed,
        RangeVariant::AnyFreshNodeBootstraps,
        RangeVariant::RestartDropsRightHalves,
        RangeVariant::PlaceholderAcknowledges,
    ];
    let seen = [
        "commit majority",
        "committed entries stay",
        "state machine safety",
    ];
    compare(
        "sharded",
        raft::SERVERS,
        &arms(run, &cores, &nodes, &ranges),
        &seen,
    );
}

#[test]
fn the_raft_checks_say_what_they_said_on_the_membership_sweep() {
    let run = |seed, core, node, range| {
        membership::run_on_node(Cluster::Node, seed, core, node, range).records
    };
    let cores = [
        Variant::SendBeforePersist,
        Variant::ApplyBeforeCommit,
        Variant::CountOlderTermForCommit,
        Variant::TruncateOnEveryAppend,
        Variant::SingleMajorityInJointConsensus,
        Variant::LeftOutCountsItself,
    ];
    let nodes = [NodeVariant::StepWhilePersisting];
    let ranges = [
        RangeVariant::AnyFreshNodeBootstraps,
        RangeVariant::JointBeforeCaughtUp,
        RangeVariant::PlaceholderAcknowledges,
    ];
    let seen = [
        "commit majority",
        "committed entries stay",
        "state machine safety",
        "election safety",
        "incoming voters",
    ];
    compare(
        "membership",
        raft::SERVERS,
        &arms(run, &cores, &nodes, &ranges),
        &seen,
    );
}

/// Records that no sweep's run holds, each about one of the things that the quick checks
/// remember: a store that is made again below the entries that its log had put down, a replica
/// that shows a snapshot and no log, an entry that was cut, and the last entry under an
/// installed snapshot. All are about range 1 and nodes 1 to 3. Each list ends in the violation
/// named beside it, or in none.
#[test]
fn the_raft_checks_say_what_they_said_where_a_shortcut_could_go_wrong() {
    let start = |floors: &[(u64, (u64, u64))]| {
        let mut run = legal::Run::new(1, 0);
        for &(node, floor) in floors {
            run.created(node, 1, 1, floor);
        }
        run
    };
    let append = |run: &mut legal::Run, nodes: &[u64], entries: &[(u64, u64)]| {
        for &(index, term) in entries {
            for &node in nodes {
                run.append(node, 1, index, term);
            }
        }
    };
    let commit = |run: &mut legal::Run, server, term, index| {
        let commit = TraceEvent::RaftCommit {
            server,
            range: 1,
            term,
            index,
        };
        run.say(server, commit);
    };
    let snapshot = |run: &mut legal::Run, server, last_index, taken| {
        let snapshot = TraceEvent::RaftSnapshot {
            server,
            range: 1,
            last_index,
            last_term: 1,
            taken,
        };
        run.say(server, snapshot);
    };

    // Node 1 leads and commits 6 over a snapshot through 5. It loses that store, is given one
    // through 3, takes 4 to 6 and leads again. Its next commit puts 4 and 5 down as well, which
    // node 2, the leader after it, does not hold.
    let mut again = start(&[(1, (5, 1)), (2, (0, 0)), (3, (5, 1))]);
    again.elected(1, 2, 1, 3, 5);
    append(&mut again, &[1, 3], &[(6, 2)]);
    commit(&mut again, 1, 2, 6);
    let reason = "the store is lost".to_owned();
    again.say(1, TraceEvent::RaftRefused { server: 1, reason });
    again.created(1, 1, 2, (3, 1));
    append(&mut again, &[1], &[(4, 1), (5, 1), (6, 2)]);
    again.elected(1, 3, 1, 3, 6);
    append(&mut again, &[1, 3], &[(7, 3)]);
    commit(&mut again, 1, 3, 7);
    again.elected(1, 4, 2, 3, 0);

    // Node 3 shows nothing but a snapshot that it took. With it, 1 is on two of three.
    let mut no_log = start(&[(1, (0, 0)), (2, (0, 0))]);
    snapshot(&mut no_log, 3, 1, true);
    no_log.elected(1, 1, 1, 2, 0);
    append(&mut no_log, &[1], &[(1, 1)]);
    commit(&mut no_log, 1, 1, 1);

    // Node 2 cuts the entry that the leader then commits.
    let mut cut = start(&[(1, (0, 0)), (2, (0, 0)), (3, (0, 0))]);
    cut.elected(1, 1, 1, 2, 0);
    append(&mut cut, &[1, 2], &[(1, 1), (2, 1)]);
    let truncate = TraceEvent::RaftTruncate {
        server: 2,
        range: 1,
        from_index: 2,
    };
    cut.say(2, truncate);
    commit(&mut cut, 1, 1, 2);

    // The leader is given a snapshot through 2 and commits 3. What it has put down begins at 3.
    let mut given = start(&[(1, (0, 0)), (2, (0, 0)), (3, (0, 0))]);
    given.elected(1, 1, 1, 3, 0);
    append(&mut given, &[1, 3], &[(1, 1), (2, 1)]);
    snapshot(&mut given, 1, 2, false);
    append(&mut given, &[1, 3], &[(3, 1)]);
    commit(&mut given, 1, 1, 3);
    given.elected(1, 2, 2, 3, 0);

    let expected = [
        (again, vec![("leader completeness", "index 4 of group 1")]),
        (no_log, vec![]),
        (cut, vec![("commit majority", "durable on [1] of voters")]),
        (given, vec![("leader completeness", "index 3 of group 1")]),
    ];
    for (at, (run, expected)) in expected.into_iter().enumerate() {
        let records = run.said();
        let traced = records
            .iter()
            .map(|(node, event)| Traced::new(*node, event));
        let words = the_same_words(traced, 3, Variants::default());
        let words = words.unwrap_or_else(|why| panic!("list {at}: {why}"));
        assert_eq!(words.len(), expected.len(), "list {at}: {words:?}");
        for ((check, why), (expected, part)) in words.iter().zip(expected) {
            assert_eq!(*check, expected, "list {at}: {why}");
            assert!(why.contains(part), "list {at}: {why}");
        }
    }
}

/// The most and the mean of the steps that a record of each kind takes.
fn cost<T>(
    records: &[T],
    event: impl Fn(&T) -> &TraceEvent,
    mut push: impl FnMut(&T),
) -> BTreeMap<String, (u64, u64)> {
    let mut costs: BTreeMap<String, (u64, u64, u64)> = BTreeMap::new();
    for record in records {
        let from = taken();
        push(record);
        let steps = taken() - from;
        let (most, sum, count) = costs.entry(legal::kind(event(record))).or_default();
        (*most, *sum, *count) = (steps.max(*most), *sum + steps, *count + 1);
    }
    let mean = |(kind, (most, sum, count)): (String, (u64, u64, u64))| (kind, (most, sum / count));
    costs.into_iter().map(mean).collect()
}

/// [`cost`], for the checks of the Raft layer.
fn cost_of_raft(
    records: &[(Option<u64>, TraceEvent)],
    mut push: impl FnMut(Traced<'_>),
) -> BTreeMap<String, (u64, u64)> {
    let push = |(node, event): &(Option<u64>, TraceEvent)| push(Traced::new(*node, event));
    cost(records, |(_, event)| event, push)
}

/// A legal run in the form that the checks of the range layer read. They are asked nothing
/// about time here, so all of it happens at once.
fn recorded(records: Vec<(Option<u64>, TraceEvent)>) -> Vec<TraceRecord> {
    let at = Instant::from_nanos(1);
    let record = |(node, event): (Option<u64>, TraceEvent)| TraceRecord {
        at,
        decided: at,
        node: node.map(|node| NodeId::new(u32::try_from(node).expect("small"))),
        event,
    };
    records.into_iter().map(record).collect()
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
        now.push(cost_of_raft(&records, |record| checker.push(record)));
        assert_eq!(checker.verdict(), Ok(()), "{ranges} ranges");
        let mut checker = before::Checker::for_membership(3, 10);
        let then = cost_of_raft(&records, |record| checker.push(record));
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

/// The same of the checks of the range layer.
#[test]
fn a_record_costs_the_range_checks_the_same_at_a_thousand_ranges_as_at_ten() {
    let mut now = Vec::new();
    for ranges in [10, 100, 1000] {
        let records = recorded(legal::Run::new(ranges, 8).records());
        let mut checker = range_checks::Checker::new(true);
        now.push(cost(
            &records,
            |record| &record.event,
            |record| {
                checker.push(record);
            },
        ));
        assert_eq!(checker.ended(), Ok(()), "{ranges} ranges");
        let mut checker = range_before::Checker::new(true);
        let then = cost(
            &records,
            |record| &record.event,
            |record| {
                checker.push(record);
            },
        );
        for (kind, (most, mean)) in &now[now.len() - 1] {
            let (before, mean_before) = then[kind];
            eprintln!(
                "steps: range layer, {ranges} ranges, {kind}: at most {most}, before {before}; on \
                 average {mean}, before {mean_before}"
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
        let costs = [first, rest].map(|part| cost_of_raft(part, |record| checker.push(record)));
        assert_eq!(checker.verdict(), Ok(()), "{entries} entries");
        let mut checker = before::Checker::for_membership(3, 10);
        let then = [first, rest].map(|part| cost_of_raft(part, |record| checker.push(record)));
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

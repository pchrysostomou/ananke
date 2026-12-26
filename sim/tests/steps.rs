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
use ananke_env::{ApplyEffect, Instant, NodeId, RangeCause, RangeState, RecoveredAs, TraceEvent};
use ananke_raft::core::{Variant, Variants};
use ananke_raft::invariants::{Checker, Traced};
use ananke_raft::steps::taken;
use ananke_shard::invariants as range_checks;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::raft::Cluster;
use ananke_sim::{membership, raft, seeds, shard, sweep, verdict};
use bytes::Bytes;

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
/// them says of the end of the run. The waits that check 8 measures, and how often a check waited,
/// are the same too.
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
    let (waits, waited) = (then.owners(), then.waited());
    let then = format!(
        "{:?}, {:?}, {}, {}, {waited:?}",
        waits.installed_voters(),
        waits.excused(),
        waits.crash_cut_installs(),
        waits.splits_beside_their_right_half()
    );
    if measured(&now) != then {
        return Err(format!("measured {} and before {then}", measured(&now)));
    }
    let violated = now
        .ends()
        .into_iter()
        .filter(|(_, verdict)| verdict.is_err());
    Ok(violated.map(|(fold, _)| format!("{fold:?}")).collect())
}

/// What the range checks measure and do not judge: the waits of check 8 for a right half, what it
/// excused, how often it did, and how often each check waited.
fn measured(checker: &range_checks::Checker) -> String {
    let (waits, waited) = (checker.owners(), checker.waited());
    format!(
        "{:?}, {:?}, {}, {}, {waited:?}",
        waits.installed_voters(),
        waits.excused(),
        waits.crash_cut_installs(),
        waits.splits_beside_their_right_half()
    )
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

/// Writes records about ranges for the lists below. All of them have the voters 1, 2 and 3, and
/// a key is a letter.
struct List(legal::Run);

impl List {
    fn new() -> Self {
        Self(legal::Run::new(0, 0))
    }

    /// `node` creates `range`: by the split of `from`, a parent and an index, or at the start.
    fn made(&mut self, node: u64, range: u64, span: [&'static str; 2], from: Option<(u64, u64)>) {
        let [start, end] = span.map(Bytes::from);
        let created = TraceEvent::RangeCreated {
            range,
            cause: from.map_or(RangeCause::Bootstrap, |_| RangeCause::Split),
            parent: from.map(|(parent, _)| parent),
            start,
            end,
            generation: 1,
            voters: vec![1, 2, 3],
            floor_index: from.map_or(0, |(_, index)| index),
            floor_term: 1,
            incarnation: 10 * range + node,
        };
        self.0.say(node, created);
    }

    /// `node` has `range` at `index` on its disk and states its descriptor there, which no apply
    /// has traced.
    fn stated(&mut self, node: u64, range: u64, span: [&'static str; 2], index: u64) {
        let recovered = TraceEvent::RaftRecovered {
            server: node,
            range,
            term: 1,
            applied: index,
            last_index: index,
            incarnation: 10 * range + node,
            state: RecoveredAs::Neither,
        };
        self.0.say(node, recovered);
        self.described(node, range, span, index);
    }

    /// `node` changes the descriptor of `range` at `index`.
    fn described(&mut self, node: u64, range: u64, span: [&'static str; 2], index: u64) {
        let [start, end] = span.map(Bytes::from);
        let descriptor = TraceEvent::RangeDescriptor {
            range,
            index,
            applied: index,
            start,
            end,
            generation: index,
            voters: vec![1, 2, 3],
            state: RangeState::Live,
        };
        self.0.say(node, descriptor);
    }

    fn started(&mut self, node: u64, ranges: &[u64], departed: &[(u64, u64)]) {
        let restated = TraceEvent::RangesRestated {
            ranges: ranges.to_vec(),
            run: node,
            departed: departed.to_vec(),
        };
        self.0.say(node, restated);
    }

    fn crashed(&mut self, server: u64) {
        let node = NodeId::new(u32::try_from(server).expect("small"));
        self.0.say(server, TraceEvent::NodeCrashed { node });
    }

    /// `node` applies a command of `range` at `index` that changes the range.
    fn applied(&mut self, node: u64, range: u64, index: u64) {
        let apply = TraceEvent::RaftApply {
            server: node,
            range,
            index,
            entry_term: 1,
            hash: index,
            key: None,
            effect: ApplyEffect::Took,
        };
        self.0.say(node, apply);
    }

    /// `node` applies the split of `range`, whose span is then `span`, at `index`. It makes
    /// `right` over `half`, where there is one.
    fn split(
        &mut self,
        node: u64,
        (range, span): (u64, [&'static str; 2]),
        (right, half): (u64, [&'static str; 2]),
        index: u64,
    ) {
        let key = Bytes::from(half[0]);
        let split = TraceEvent::RangeSplit {
            range,
            right,
            key,
            index,
        };
        self.0.say(node, split);
        self.described(node, range, span, index);
        self.made(node, right, half, Some((range, index)));
        self.applied(node, range, index);
    }

    fn merged(&mut self, range: u64, right: u64, index: u64) {
        let merged = TraceEvent::RangeMerged {
            range,
            right,
            begun: index,
            index,
            right_index: 1,
            right_generation: 1,
            right_applied: 1,
        };
        self.0.say(1, merged);
    }

    /// `server` is given a snapshot of `range` through `last_index`.
    fn given(&mut self, server: u64, range: u64, last_index: u64) {
        let given = TraceEvent::RaftSnapshot {
            server,
            range,
            last_index,
            last_term: 1,
            taken: false,
        };
        self.0.say(server, given);
    }
}

/// A list of records, what it is about, the checks that are asked of it, and a part of what each
/// says, or none where it says nothing.
type Asked = (
    &'static str,
    Vec<(Option<u64>, TraceEvent)>,
    Vec<(&'static str, Option<&'static str>)>,
);

/// Records about ranges that no sweep's run holds, each about a place where a quick check could
/// look at too little.
fn lists_of_ranges() -> Vec<Asked> {
    let mut lists: Vec<Asked> = Vec::new();
    let both = |part8, part19| vec![("Overlap", Some(part8)), ("Tiling", Some(part19))];

    let mut list = List::new();
    list.made(1, 1, ["a", "c"], None);
    list.made(1, 2, ["c", "e"], None);
    list.made(1, 3, ["b", "d"], None);
    let says = both("overlaps its replica of range 1 ", "overlaps range 1's");
    lists.push(("a span over two", list.0.said(), says));

    let mut list = List::new();
    list.made(1, 1, ["m", "n"], None);
    list.made(1, 2, ["a", "c"], None);
    list.started(1, &[1, 2], &[]);
    list.described(1, 1, ["x", "z"], 5);
    list.made(1, 3, ["d", "w"], None);
    list.made(1, 4, ["p", "q"], None);
    let says = both("overlaps its replica of range 3 ", "overlaps range 3's");
    lists.push(("behind a span that has moved", list.0.said(), says));

    let mut list = List::new();
    list.made(1, 1, ["m", "m"], None);
    list.made(1, 2, ["a", "z"], None);
    let says = both("overlaps its replica of range 1 ", "overlaps range 1's");
    lists.push(("around a span that holds no key", list.0.said(), says));

    // The switch removes keys of range 1 only. Range 2, which begins later, ends before them.
    let mut list = List::new();
    list.made(1, 1, ["a", "z"], None);
    list.made(1, 2, ["m", "p"], None);
    let switch = TraceEvent::SpanInstalled {
        manifest: 1,
        spans: vec![(Bytes::from("p"), Bytes::from("q"))],
        seq: 1,
        removed: Vec::new(),
        rewritten: Vec::new(),
        added: Vec::new(),
        repair: None,
    };
    list.0.say(1, switch);
    let says = vec![("InstallSpan", Some("overlaps its replica of range 1 "))];
    lists.push(("a switch where two spans overlap", list.0.said(), says));

    // Node 1 holds two right halves, crashes, and applies the later split before it has stated
    // anything.
    let mut list = List::new();
    list.made(1, 1, ["a", "z"], None);
    list.started(1, &[1], &[]);
    list.split(1, (1, ["a", "m"]), (10, ["m", "z"]), 5);
    list.split(1, (1, ["a", "g"]), (11, ["g", "m"]), 7);
    list.crashed(1);
    list.applied(1, 1, 7);
    let why = "split at index 5, its replica of range 1 has applied it, and at its apply of 7 it \
               holds no replica of the right half 10 ";
    let says = vec![("RightHalf", Some(why))];
    lists.push(("two right halves gone", list.0.said(), says));

    // Node 1 applies a split without its right half, crashes, and says that it has left it.
    let mut list = List::new();
    for node in [1, 2] {
        list.made(node, 1, ["a", "z"], None);
        list.started(node, &[1], &[]);
    }
    list.split(2, (1, ["a", "m"]), (10, ["m", "z"]), 5);
    let split = TraceEvent::RangeSplit {
        range: 1,
        right: 10,
        key: Bytes::from("m"),
        index: 5,
    };
    list.0.say(1, split);
    list.crashed(1);
    list.described(1, 1, ["a", "m"], 5);
    list.started(1, &[1], &[(10, 9)]);
    list.split(1, (1, ["a", "g"]), (11, ["g", "m"]), 7);
    let says = vec![("RightHalf", None)];
    lists.push(("a right half that was left", list.0.said(), says));

    // Range 1 ends within the span of range 2, and node 2 has stated it to end before that. The
    // gap behind range 1 begins once range 2 begins later.
    let mut list = List::new();
    list.made(1, 1, ["a", "p"], None);
    list.started(1, &[1], &[]);
    list.stated(2, 1, ["a", "m"], 5);
    list.made(1, 2, ["m", "z"], None);
    list.described(1, 2, ["q", "z"], 5);
    list.applied(1, 1, 6);
    let says = vec![("Tiling", Some("holds b\"p\"..b\"q\""))];
    lists.push(("a gap at the end of a span within", list.0.said(), says));

    // Range 1 takes the place of range 2 behind a part that the keyspace does not have. An apply
    // finds no gap, and then range 1 gives the place up again.
    let mut list = List::new();
    list.made(1, 1, ["a", "c"], None);
    list.made(1, 2, ["m", "p"], None);
    list.started(1, &[1, 2], &[]);
    list.merged(1, 2, 5);
    list.described(1, 1, ["a", "p"], 5);
    list.applied(1, 1, 5);
    list.described(1, 1, ["a", "c"], 6);
    list.applied(1, 1, 7);
    let says = vec![("Tiling", Some("holds b\"m\"..b\"p\""))];
    lists.push(("a gap where the keyspace begins", list.0.said(), says));

    // Range 2 waits for range 1, stated clear of it. Range 3 has nothing to wait for. It meets
    // range 1 behind range 2, which ends where range 3 begins.
    let mut list = List::new();
    list.made(1, 1, ["a", "z"], None);
    list.started(1, &[1], &[]);
    list.stated(2, 1, ["p", "z"], 5);
    list.made(1, 2, ["m", "p"], None);
    list.made(1, 3, ["p", "q"], None);
    let why = "range 3's latest span b\"p\"..b\"q\", its value at index 0, overlaps range 1's";
    let says = vec![("Tiling", Some(why))];
    lists.push(("a span while an overlap waits", list.0.said(), says));

    // The gap that node 2's statement fills waits, and then grows at its far end.
    let mut list = List::new();
    list.made(1, 1, ["a", "p"], None);
    list.made(1, 3, ["p", "z"], None);
    list.started(1, &[1, 3], &[]);
    list.stated(2, 2, ["m", "p"], 3);
    list.described(1, 1, ["a", "m"], 5);
    list.applied(1, 1, 5);
    list.merged(1, 3, 6);
    list.applied(1, 1, 6);
    let says = vec![("Tiling", Some("holds b\"m\"..b\"z\""))];
    lists.push(("a gap that waits and grows", list.0.said(), says));

    // The leader's block holds the right half's id, and a block granted within it does not.
    let (id, mut records) = (1_000_008, legal::Run::new(1, 1).records());
    let leased =
        |(_, event): &(Option<u64>, TraceEvent)| matches!(event, TraceEvent::RangeIdsLeased { .. });
    let at = records.iter().position(leased).expect("a grant");
    records.retain(|record| !leased(record));
    let grant = |node, first, last, index| TraceEvent::RangeIdsLeased {
        node,
        run: 10 + node,
        first,
        last,
        index,
    };
    records.insert(at, (Some(1), grant(3, id - 4, id + 3, 1)));
    records.insert(at + 1, (Some(1), grant(2, id - 2, id - 1, 2)));
    let shares = Some("shares ids with the block");
    let says = vec![("RangeIds", shares), ("SplitLineage", None)];
    lists.push(("a block within a block", records, says));
    lists
}

/// What the range checks say of the records of [`lists_of_ranges`].
#[test]
fn the_range_checks_say_what_they_said_where_a_shortcut_could_go_wrong() {
    for (about, records, says) in lists_of_ranges() {
        let mut checker = range_checks::Checker::for_moves();
        for record in recorded(records) {
            checker.push(&record);
        }
        let ends = checker
            .ends()
            .map(|(fold, said)| (format!("{fold:?}"), said));
        for (check, part) in says {
            let (_, said) = ends.iter().find(|(fold, _)| fold == check).expect(check);
            match part {
                None => assert_eq!(*said, Ok(()), "{about}: {check}"),
                Some(part) => assert!(
                    said.as_ref().is_err_and(|why| why.contains(part)),
                    "{about}: {check} says {said:?} and not {part}"
                ),
            }
        }
    }
    // A wait for a right half that a refusal ended is opened again by the next install.
    let mut list = List::new();
    list.made(1, 1, ["a", "z"], None);
    list.started(1, &[1], &[]);
    list.split(1, (1, ["a", "m"]), (10, ["m", "z"]), 5);
    list.started(3, &[], &[]);
    list.given(3, 1, 6);
    let reason = "the store is lost".to_owned();
    list.0.say(3, TraceEvent::RaftRefused { server: 3, reason });
    list.given(3, 1, 8);
    let mut checker = range_checks::Checker::for_moves();
    for record in recorded(list.0.said()) {
        checker.push(&record);
    }
    let waits = checker.owners().installed_voters().iter();
    let waits: Vec<_> = waits
        .map(|wait| {
            (
                wait.right,
                wait.installed_at,
                wait.ended.map(|(_, how)| how),
            )
        })
        .collect();
    let refused = Some(range_checks::WaitEnded::Refused);
    assert_eq!(waits, [(10, 6, refused), (10, 8, None)]);
}

/// The same lists, as the range checks were.
#[test]
fn the_range_checks_say_on_the_lists_what_they_said_before() {
    for (about, records, _) in lists_of_ranges() {
        the_same_of_ranges(&recorded(records)).unwrap_or_else(|why| panic!("{about}: {why}"));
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

/// How many ranges the runs have whose records' costs are compared.
const RANGES: [u64; 3] = [10, 100, 1000];

/// Every kind of record that costs something else in the later runs than in the first, in words,
/// with how much `larger` each run is than the first. A kind that is `about` all ranges of a node
/// may cost as much more as the run is larger, and nothing beyond that.
fn what_grows(
    costs: &[BTreeMap<String, (u64, u64)>],
    larger: [u64; 3],
    about: &[&str],
) -> Vec<String> {
    let mut grown = Vec::new();
    for (many, times) in costs.iter().zip(larger).skip(1) {
        assert!(many.keys().eq(costs[0].keys()), "the same kinds of record");
        for (kind, (few, _)) in &costs[0] {
            let most = many[kind].0;
            let same = match about.contains(&kind.as_str()) {
                true => most <= few * times,
                false => most == *few,
            };
            if !same {
                grown.push(format!(
                    "{kind}: {few} steps, and {most} where {times} times as large"
                ));
            }
        }
    }
    grown
}

/// The kinds of record whose cost grows with what they say, and not with the run: a crash and a
/// refusal speak of every replica of a node.
const ABOUT_A_NODE: [&str; 2] = ["NodeCrashed", "RaftRefused"];

/// The records of a run that a test's generator writes.
type Written = fn(legal::Run) -> Vec<(Option<u64>, TraceEvent)>;

/// A record costs the Raft checks the same steps at 10, 100 and 1,000 ranges, of a run in which
/// ranges split and nodes start again.
#[test]
fn a_record_costs_the_raft_checks_the_same_at_a_thousand_ranges_as_at_ten() {
    the_raft_checks_cost_the_same(legal::Run::records);
}

/// The same of a run in which every range moves a replica.
#[test]
fn a_record_of_a_move_costs_the_raft_checks_the_same_at_a_thousand_ranges_as_at_ten() {
    the_raft_checks_cost_the_same(legal::Run::moves);
}

fn the_raft_checks_cost_the_same(run: Written) {
    let mut now = Vec::new();
    for ranges in RANGES {
        let records = run(legal::Run::new(ranges, 8));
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
    let grown = what_grows(&now, RANGES.map(|ranges| ranges / RANGES[0]), &ABOUT_A_NODE);
    assert!(grown.is_empty(), "{grown:#?}");
}

/// The kinds of record at which a check of the range layer goes over what a node holds: a start
/// names every range of its node, and a crash and a refusal are about all of them.
const ABOUT_ITS_RANGES: [&str; 3] = ["NodeCrashed", "RaftRefused", "RangesRestated"];

/// The same of the checks of the range layer.
#[test]
fn a_record_costs_the_range_checks_the_same_at_a_thousand_ranges_as_at_ten() {
    the_range_checks_cost_the_same(legal::Run::records);
}

/// The same of a run in which every range moves a replica.
#[test]
fn a_record_of_a_move_costs_the_range_checks_the_same_at_a_thousand_ranges_as_at_ten() {
    the_range_checks_cost_the_same(legal::Run::moves);
}

fn the_range_checks_cost_the_same(run: Written) {
    let mut now = Vec::new();
    for ranges in RANGES {
        let records = recorded(run(legal::Run::new(ranges, 8)));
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
    let grown = what_grows(
        &now,
        RANGES.map(|ranges| ranges / RANGES[0]),
        &ABOUT_ITS_RANGES,
    );
    assert!(grown.is_empty(), "{grown:#?}");
}

/// What a start of a node costs the records behind it: nothing. A split is asked of the starts
/// before it that said something of it, and of no other.
#[test]
fn a_record_costs_the_checks_the_same_after_a_thousand_starts_as_after_none() {
    let (mut of_ranges, mut of_raft) = (Vec::new(), Vec::new());
    for starts in [1, 100, 1000] {
        let written = legal::Run::new(10, 8).starting(starts).records();
        let mut checker = Checker::for_membership(3, 10);
        of_raft.push(cost_of_raft(&written, |record| checker.push(record)));
        assert_eq!(checker.verdict(), Ok(()), "{starts} starts");
        let mut checker = range_checks::Checker::new(true);
        let push = |record: &TraceRecord| {
            checker.push(record);
        };
        of_ranges.push(cost(&recorded(written), |record| &record.event, push));
        assert_eq!(checker.ended(), Ok(()), "{starts} starts");
        for (layer, costs) in [("raft", &of_raft), ("range", &of_ranges)] {
            for (kind, (most, mean)) in &costs[costs.len() - 1] {
                eprintln!(
                    "steps: {layer} layer, {starts} starts, {kind}: at most {most}, on average {mean}"
                );
            }
        }
    }
    let grown = [of_raft, of_ranges].map(|costs| what_grows(&costs, [1, 1, 1], &[]));
    assert!(grown.concat().is_empty(), "{grown:#?}");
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

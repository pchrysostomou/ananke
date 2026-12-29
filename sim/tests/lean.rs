//! A run with a lean trace (D-264): the same run as with a whole one, the same verdict from
//! every check that takes it, and words from every reader that cannot.

use std::panic::{AssertUnwindSafe, catch_unwind};

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::{Variant, Variants};
use ananke_raft::invariants::IncomingJudged;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::lean::{lean, same_run};
use ananke_sim::resets::Resets;
use ananke_sim::{membership, r#move, raft, ranges, shard};

/// The verdict on a run. That of a move that is right says what check 13 had to judge.
type Verdict = Result<Option<IncomingJudged>, String>;

/// What a scenario's report is asked here.
trait Judged {
    fn judged(&self) -> (&[TraceRecord], Verdict);
}

impl Judged for raft::Report {
    fn judged(&self) -> (&[TraceRecord], Verdict) {
        (&self.records, self.check().map(|()| None))
    }
}

impl Judged for shard::Report {
    fn judged(&self) -> (&[TraceRecord], Verdict) {
        (&self.checked.records, self.check().map(|()| None))
    }
}

impl Judged for membership::Report {
    fn judged(&self) -> (&[TraceRecord], Verdict) {
        (&self.records, self.check().map(|()| None))
    }
}

/// A move of a range to a new node, judged by the Raft checks, of which check 13 is one.
impl Judged for r#move::HeldMove {
    fn judged(&self) -> (&[TraceRecord], Verdict) {
        let checks = self.raft_checks();
        let verdict = checks.verdict().map(|()| Some(checks.incoming_judged()));
        (&self.records, verdict)
    }
}

/// Runs `scenario` with a whole trace and with a lean one, and gives the verdict of both.
fn both_ways<R: Judged>(name: &str, scenario: impl Fn() -> R) -> Verdict {
    let (whole, short) = (scenario(), lean(&scenario));
    let ((records, verdict), (kept, on_lean)) = (whole.judged(), short.judged());
    if let Err(differs) = same_run(records, kept) {
        panic!("{name}: {differs}");
    }
    assert_eq!(verdict, on_lean, "{name}: the verdict on the lean trace");
    let of = |records: &[TraceRecord]| format!("{:?}", Resets::of(records));
    assert_eq!(of(records), of(kept), "{name}: the stores' numbers");
    verdict
}

/// The first eight seeds whose schedule has no fault that a watcher of the messages' bytes aims.
fn seeds_that_run_lean(draw: fn(u64) -> raft::Schedule) -> Vec<u64> {
    let aimed = |fault: &raft::Fault| matches!(fault, raft::Fault::CrashInstalling { .. });
    let runs = (0..).filter(|seed| !draw(*seed).faults.iter().any(aimed));
    runs.take(8).collect()
}

/// The correct system, on a seed of each sweep, and on the move whose staying voter crashes. There
/// check 13 is given answers, and it counts the same ones where it reads them in a summary (D-237).
/// Seed 8 is the lowest of the move with such answers.
// D-282: seed 0 before it.
#[test]
fn a_run_of_each_sweep_is_the_same_with_a_lean_trace() {
    let (node, range) = (NodeVariants::correct(), RangeVariants::correct());
    let correct = Variants::correct;
    let one_group = seeds_that_run_lean(raft::Schedule::draw)[0];
    let on_the_node = seeds_that_run_lean(raft::Schedule::draw_on_the_node)[0];
    let verdicts = [
        both_ways("raft", || raft::run(one_group, correct())),
        both_ways("node", || {
            raft::run_on_the_node(on_the_node, correct(), node, range)
        }),
        both_ways("sharded", || shard::run(0)),
        both_ways("membership", || membership::run(0, correct())),
    ];
    assert_eq!(verdicts, [const { Ok(None) }; 4]);
    let judged = both_ways("move", || r#move::crash_stayer(8, range)).expect("a right run");
    let judged = judged.expect("the move is asked check 13");
    assert!(judged.answers > 0, "no answer to count: {judged}");
}

/// Ten broken variants, one of them on two systems. Each is caught on one of the first seeds, and
/// wherever it is caught or not, the lean trace has the same verdict in the same words. The timer
/// check catches [`Variant::ResetTimerOnAnyRpc`] by what it reads in a summary. Check 13 catches
/// [`RangeVariant::JointBeforeCaughtUp`] by the leader's own records and before it looks at an
/// answer. That it reads the answers in a summary is held by the same move with nothing broken, in
/// the test above, and by the hand-written runs of sim/answers.rs, asked in both forms.
#[test]
fn a_broken_variant_is_caught_the_same_on_a_lean_trace() {
    let (node, range) = (NodeVariants::correct(), RangeVariants::correct());
    let mut missed = Vec::new();
    let mut ask = |name: String, seeds: &[u64], run: &dyn Fn(u64) -> Verdict| {
        let said = |seed: &u64| Some((*seed, run(*seed).err()?));
        let caught: Vec<(u64, String)> = seeds.iter().filter_map(said).collect();
        let first = caught.first().map(|(seed, why)| (seed, why.lines().next()));
        println!(
            "{name}: caught both ways on {} of {}, first {first:?}",
            caught.len(),
            seeds.len()
        );
        if caught.is_empty() {
            missed.push(name);
        }
    };
    let one_group = seeds_that_run_lean(raft::Schedule::draw);
    let on_the_node = seeds_that_run_lean(raft::Schedule::draw_on_the_node);
    for variant in [
        Variant::SendBeforePersist,
        Variant::ApplyBeforeCommit,
        Variant::TruncateOnEveryAppend,
        Variant::ResetTimerOnAnyRpc,
        Variant::CountOlderTermForCommit,
    ] {
        let name = format!("{variant:?}");
        ask(name.clone(), &one_group, &|seed| {
            both_ways(&name, || raft::run(seed, variant))
        });
    }
    let waits = NodeVariants::of(&[NodeVariant::ApplyWaitsForEveryRange]);
    let resets = Variants::from(Variant::ResetTimerOnAnyRpc);
    for (name, raft_variants, node_variants) in [
        ("ApplyWaitsForEveryRange", Variants::correct(), waits),
        ("ResetTimerOnAnyRpc on the node", resets, node),
    ] {
        ask(name.to_owned(), &on_the_node, &|seed| {
            both_ways(name, || {
                raft::run_on_the_node(seed, raft_variants, node_variants, range)
            })
        });
    }
    let early = RangeVariants::of(&[RangeVariant::JointBeforeCaughtUp]);
    ask("JointBeforeCaughtUp".to_owned(), &[0, 1], &|seed| {
        both_ways("JointBeforeCaughtUp", || r#move::crash_stayer(seed, early))
    });
    for variant in [
        RangeVariant::UninitialisedReplicaVotes,
        RangeVariant::SplitLeavesGap,
        RangeVariant::ApplyIgnoresSpan,
    ] {
        let (name, broken) = (format!("{variant:?}"), RangeVariants::of(&[variant]));
        ask(name.clone(), &[0, 1, 2, 3, 4, 5, 6, 7], &|seed| {
            both_ways(&name, || {
                shard::run_of(seed, Variants::correct(), node, broken)
            })
        });
    }
    assert_eq!(missed, Vec::<String>::new(), "caught on no seed");
}

/// What the refusal of a lean run says, for a run that is refused.
fn refused(name: &str, run: impl FnOnce()) -> String {
    let why = catch_unwind(AssertUnwindSafe(run)).expect_err(name);
    why.downcast_ref::<String>().expect("words").clone()
}

/// Two faults wait for a message, and look 2,000 records back for those that are under way when
/// the wait begins. In a lean run that is a longer time, so the runs could part. They are refused
/// where the wait begins, before anything is read.
#[test]
fn a_watcher_that_looks_records_back_refuses_a_lean_run() {
    let installs = |fault: &raft::Fault| matches!(fault, raft::Fault::CrashInstalling { .. });
    let drawn = (0..).map(raft::Schedule::draw);
    let mut drawn = drawn.filter(|schedule| schedule.faults.iter().any(installs));
    for (watcher, schedule) in [
        (
            "The watch for an install's last chunk",
            drawn.next().expect("half the seeds"),
        ),
        (
            "The watch for a message that raises a term",
            raft::Schedule::term_raise_behind_a_step(1),
        ),
    ] {
        let run = || drop(raft::run_with(0, schedule.clone(), Variants::correct()));
        let said = refused(watcher, || lean(run));
        let counts = format!("{watcher} counts the records of a trace, and this trace is lean");
        assert!(said.starts_with(&counts), "{watcher}: {said}");
    }
}

/// Each reader that needs more of a message than its summary is asked once.
#[test]
fn a_reader_that_needs_the_bytes_refuses_a_lean_trace() {
    let (node, range) = (NodeVariants::correct(), RangeVariants::correct());
    let seed = seeds_that_run_lean(raft::Schedule::draw_on_the_node)[0];
    let report = lean(|| raft::run_on_the_node(seed, Variants::correct(), node, range));
    let readers: [(&str, &dyn Fn()); 5] = [
        ("placeholders_of", &|| {
            drop(raft::placeholders_of(&report.records))
        }),
        ("frames_carried", &|| drop(report.frames_carried())),
        ("retakes_under_streams", &|| {
            drop(report.retakes_under_streams())
        }),
        ("reseed_episodes", &|| drop(report.reseed_episodes())),
        ("duplicate_chunk_loop", &|| {
            let _ = report.duplicate_chunk_loop(1, 1, 2, report.last_heal);
        }),
    ];
    for (name, reader) in readers {
        let said = refused(name, reader);
        assert!(
            said.contains("needs the bytes of each message"),
            "{name}: {said}"
        );
        assert!(said.contains("this trace is lean"), "{name}: {said}");
    }

    // The ranges scenario reads each frame's bytes in its own check, so it refuses every lean run.
    let report = lean(|| ranges::run(0, Variants::correct(), node));
    let polled = |record: &TraceRecord| matches!(record.event, TraceEvent::TaskPolled { .. });
    let whole = report.records().iter().any(polled);
    assert!(!whole, "the ranges scenario does not read the switch");
    let refused = report.check().expect_err("it passes over a lean trace");
    let words = "seed 0: the check of the node's frames needs the bytes of each message, and this \
                 trace is lean";
    assert!(refused.starts_with(words), "{refused}");
}

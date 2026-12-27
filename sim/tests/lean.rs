//! A run with a lean trace (D-NNN): the same run as with a whole one, the same verdict from
//! every check that takes it, and words from every reader that cannot.

use std::panic::{AssertUnwindSafe, catch_unwind};

use ananke_env::sim::TraceRecord;
use ananke_raft::core::{Variant, Variants};
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::lean::{lean, same_run};
use ananke_sim::resets::Resets;
use ananke_sim::{membership, raft, shard};

/// What a scenario's report is asked here.
trait Judged {
    fn judged(&self) -> (&[TraceRecord], Result<(), String>);
}

impl Judged for raft::Report {
    fn judged(&self) -> (&[TraceRecord], Result<(), String>) {
        (&self.records, self.check())
    }
}

impl Judged for shard::Report {
    fn judged(&self) -> (&[TraceRecord], Result<(), String>) {
        (&self.checked.records, self.check())
    }
}

impl Judged for membership::Report {
    fn judged(&self) -> (&[TraceRecord], Result<(), String>) {
        (&self.records, self.check())
    }
}

/// Runs `scenario` with a whole trace and with a lean one, and gives the verdict of both.
fn both_ways<R: Judged>(name: &str, scenario: impl Fn() -> R) -> Result<(), String> {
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

/// The correct system, on a seed of each sweep.
#[test]
fn a_run_of_each_sweep_is_the_same_with_a_lean_trace() {
    let (node, range) = (NodeVariants::correct(), RangeVariants::correct());
    let correct = Variants::correct;
    let verdicts = [
        both_ways("raft", || raft::run(0, correct())),
        both_ways("node", || raft::run_on_the_node(0, correct(), node, range)),
        both_ways("sharded", || shard::run(0)),
        both_ways("membership", || membership::run(0, correct())),
    ];
    assert_eq!(verdicts, [const { Ok(()) }; 4]);
}

/// Ten broken variants. Each is caught on one of the first seeds, and wherever it is caught or
/// not, the lean trace has the same verdict in the same words.
#[test]
fn a_broken_variant_is_caught_the_same_on_a_lean_trace() {
    let (node, range) = (NodeVariants::correct(), RangeVariants::correct());
    let mut missed = Vec::new();
    let mut ask = |name: String, run: &dyn Fn(u64) -> Result<(), String>| {
        if (0..8).all(|seed| run(seed).is_ok()) {
            missed.push(name);
        }
    };
    for variant in [
        Variant::SendBeforePersist,
        Variant::ApplyBeforeCommit,
        Variant::TruncateOnEveryAppend,
        Variant::ResetTimerOnAnyRpc,
        Variant::CountOlderTermForCommit,
    ] {
        let name = format!("{variant:?}");
        ask(name.clone(), &|seed| {
            both_ways(&name, || raft::run(seed, variant))
        });
    }
    for variant in [
        NodeVariant::ApplyWaitsForEveryRange,
        NodeVariant::RefuseOneRangeOnly,
    ] {
        let name = format!("{variant:?}");
        ask(name.clone(), &|seed| {
            both_ways(&name, || {
                raft::run_on_the_node(seed, Variants::correct(), variant.into(), range)
            })
        });
    }
    for variant in [
        RangeVariant::UninitialisedReplicaVotes,
        RangeVariant::SplitLeavesGap,
        RangeVariant::ApplyIgnoresSpan,
    ] {
        let name = format!("{variant:?}");
        ask(name.clone(), &|seed| {
            both_ways(&name, || {
                shard::run_of(seed, Variants::correct(), node, variant.into())
            })
        });
    }
    assert_eq!(missed, Vec::<String>::new(), "caught on no seed");
}

/// Each reader that needs more of a message than its summary is asked once.
#[test]
fn a_reader_that_needs_the_bytes_refuses_a_lean_trace() {
    let (node, range) = (NodeVariants::correct(), RangeVariants::correct());
    let report = lean(|| raft::run_on_the_node(0, Variants::correct(), node, range));
    let readers: [(&str, &dyn Fn()); 6] = [
        ("placeholders_of", &|| {
            drop(raft::placeholders_of(&report.records))
        }),
        ("frames_carried", &|| drop(report.frames_carried())),
        ("install_stream_terms", &|| {
            drop(report.install_stream_terms())
        }),
        ("retakes_under_streams", &|| {
            drop(report.retakes_under_streams())
        }),
        ("reseed_episodes", &|| drop(report.reseed_episodes())),
        ("duplicate_chunk_loop", &|| {
            drop(report.duplicate_chunk_loop(1, 1, 2))
        }),
    ];
    for (name, reader) in readers {
        let refused = catch_unwind(AssertUnwindSafe(reader)).expect_err(name);
        let said = refused.downcast_ref::<String>().expect("words");
        assert!(
            said.contains("needs the bytes of each message"),
            "{name}: {said}"
        );
        assert!(said.contains("this trace is lean"), "{name}: {said}");
    }
}

//! Review only, never merged. One line a seed of the trace and of what the three changed
//! checks say of it, to be compared between main's tree and the branch's.
#![allow(missing_docs, unused, clippy::all, clippy::pedantic)]

use std::fmt::Write;

use ananke_env::TraceEvent;
use ananke_raft::core::Variant;
use ananke_shard::invariants::OneOwnerPerKey;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::{self, RecordTime, TimerResets};
use ananke_sim::{ranges, seeds, shard};

struct Fnv(u64);

impl Write for Fnv {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        for byte in text.bytes() {
            self.0 = (self.0 ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
        }
        Ok(())
    }
}

fn hashed(value: &impl std::fmt::Debug) -> u64 {
    let mut hash = Fnv(0xcbf2_9ce4_8422_2325);
    write!(hash, "{value:?}").unwrap();
    hash.0
}

fn line(name: &str, seed: u64, report: &raft::Report) -> String {
    let mut trace = Fnv(0xcbf2_9ce4_8422_2325);
    let mut owners = OneOwnerPerKey::default();
    // Where the fold's verdict or its counts first changed, record by record.
    let mut steps = Fnv(0xcbf2_9ce4_8422_2325);
    let mut starts = 0;
    for (n, record) in report.records.iter().enumerate() {
        write!(trace, "{record:?}").unwrap();
        owners.push(record);
        starts += usize::from(matches!(record.event, TraceEvent::RangesRestated { .. }));
        if let Err(violation) = owners.verdict() {
            write!(steps, "{n} {violation}").unwrap();
        }
    }
    let mut gaps = Vec::new();
    for resets in [TimerResets::ALL, TimerResets::APPEND_ENTRIES_ONLY] {
        for time in [RecordTime::Decided, RecordTime::Durable] {
            gaps.push(report.timer_gaps_by(resets, time));
        }
    }
    let counts: Vec<usize> = gaps.iter().map(Vec::len).collect();
    let rescued = (
        report.timer_gaps_rescued_by_restatement(),
        report.timer_gaps_rescued_by_adoption(),
        report.timer_gaps_held_by_a_live_install(),
    );
    let live = report.ranges_with_a_majority_up();
    let impaired = report.impaired_voters();
    format!(
        "digest {name} {seed}: {} records {:016x}; uniform {}; gaps {counts:?} {:016x} rescued {:016x}; \
         live {live:?} impaired {impaired:?}; check 8 {:?} {:016x} starts {starts} waits {} {:016x} \
         excused {} {:016x} cut {}",
        report.records.len(),
        trace.0,
        report.uniform(),
        hashed(&gaps),
        hashed(&rescued),
        owners.verdict().err(),
        steps.0,
        owners.installed_voters().len(),
        hashed(&owners.installed_voters()),
        owners.excused().len(),
        hashed(&owners.excused()),
        owners.crash_cut_installs(),
    )
}

fn swept(name: &str, of: impl Fn(u64) -> String + Sync + Send) {
    let count = seeds();
    for line in ananke_sim::sweep(count, |seed| of(seed)) {
        println!("{line}");
    }
    println!("digest {name}: {count} seeds");
}

#[test]
fn digest_raft() {
    swept("raft", |seed| line("raft", seed, &raft::run(seed, Variant::Correct)));
}

#[test]
fn digest_ranges() {
    swept("ranges", |seed| {
        let run = ranges::run(seed, Variant::Correct, NodeVariants::correct());
        line("ranges", seed, &run.checked)
    });
}

#[test]
fn digest_node() {
    swept("node", |seed| {
        let run = raft::run_on_the_node(
            seed,
            Variant::Correct,
            NodeVariants::correct(),
            RangeVariants::correct(),
        );
        line("node", seed, &run)
    });
}

#[test]
fn digest_shard() {
    swept("shard", |seed| line("shard", seed, &shard::run(seed).checked));
}

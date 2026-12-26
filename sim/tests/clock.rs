//! What the checks cost of a run, by the clock. For a trial, never committed: a test may not read
//! the clock (clippy.toml), and a figure of one machine says nothing about another.

use std::collections::BTreeSet;
use std::time::{Duration, Instant as Clock};

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, NodeId, TraceEvent};
use ananke_raft::RaftConfig;
use ananke_raft::invariants::{Checker, Traced};
use ananke_shard::invariants as range_checks;
use ananke_shard::invariants::balance::{After, Balance};
use ananke_sim::shard;

#[allow(dead_code)]
#[path = "support/legal.rs"]
mod legal;

type Written = Vec<(Option<u64>, TraceEvent)>;

fn recorded(records: Written) -> Vec<TraceRecord> {
    let at = Instant::from_nanos(1);
    let record = |(node, event): (Option<u64>, TraceEvent)| TraceRecord {
        at,
        decided: at,
        node: node.map(|node| NodeId::new(u32::try_from(node).expect("small"))),
        event,
    };
    records.into_iter().map(record).collect()
}

fn said(what: &str, mut took: Vec<f64>) {
    took.sort_by(f64::total_cmp);
    let sum: f64 = took.iter().sum();
    println!(
        "clock: {what}; {} times: least {:.3} ms, median {:.3} ms, most {:.3} ms, mean {:.3} ms",
        took.len(),
        took[0],
        took[took.len() / 2],
        took[took.len() - 1],
        sum / took.len() as f64
    );
}

fn timed<T>(run: impl FnOnce() -> T) -> (f64, T) {
    let from = Clock::now();
    let out = run();
    (from.elapsed().as_secs_f64() * 1e3, out)
}

fn of_raft(records: &[TraceRecord]) -> Checker {
    let ticks = RaftConfig::default().election_ticks.0;
    let mut checker = Checker::for_membership(3, ticks);
    for record in records {
        let node = record.node.map(|node| u64::from(node.get()));
        checker.push(Traced::new(node, &record.event));
    }
    checker
}

fn of_ranges(records: &[TraceRecord]) -> range_checks::Checker {
    let mut checker = range_checks::Checker::new(true);
    for record in records {
        checker.push(record);
    }
    checker
}

#[test]
fn written_runs() {
    let shapes: [(&str, fn(legal::Run) -> Written); 2] = [
        ("splits and starts", legal::Run::records),
        ("moves", legal::Run::moves),
    ];
    for (shape, run) in shapes {
        for (ranges, times) in [(6, 200), (100, 10), (1000, 3)] {
            let records = recorded(run(legal::Run::new(ranges, 8)));
            let of = format!("{shape}, {ranges} ranges, {} records", records.len());
            let raft = (0..times).map(|_| {
                let (took, checker) = timed(|| of_raft(&records));
                assert_eq!(checker.verdict(), Ok(()), "{of}");
                took
            });
            said(&format!("written, raft, {of}"), raft.collect());
            let of_the_ranges = (0..times).map(|_| {
                let (took, checker) = timed(|| of_ranges(&records));
                assert_eq!(checker.ended(), Ok(()), "{of}");
                took
            });
            said(&format!("written, ranges, {of}"), of_the_ranges.collect());
        }
    }
    for (ranges, times) in [(30, 50), (99, 10), (999, 3)] {
        let records = recorded(legal::Run::new(ranges, 1).balanced());
        let of = format!("balanced, {ranges} ranges, {} records", records.len());
        let balance = (0..times).map(|_| {
            let (took, check) = timed(|| {
                let mut check = Balance::new([1, 2], Duration::ZERO, [After::Added(3)]);
                for record in &records {
                    check.push(record);
                }
                check
            });
            assert_eq!(check.verdict(), Ok(()), "{of}");
            took
        });
        said(&format!("written, balance, {of}"), balance.collect());
    }
}

#[test]
fn real_runs() {
    let seeds = 0..200;
    let (mut ran, mut asked) = (Vec::new(), Vec::new());
    let (mut raft, mut of_the_ranges) = (Vec::new(), Vec::new());
    let (mut records, mut most, mut all) = (0, 0, 0);
    for seed in seeds.clone() {
        let (took, report) = timed(|| shard::run(seed));
        ran.push(took);
        let (took, verdict) = timed(|| report.check());
        assert_eq!(verdict, Ok(()), "seed {seed}");
        asked.push(took);
        let (took, checker) = timed(|| of_raft(report.records()));
        assert_eq!(checker.verdict(), Ok(()), "seed {seed}");
        raft.push(took);
        let (took, checker) = timed(|| of_ranges(report.records()));
        assert_eq!(checker.verdict(), Ok(()), "seed {seed}");
        of_the_ranges.push(took);
        records += report.records().len();
        let ranges: BTreeSet<u64> = report
            .records()
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::RangeDescriptor { range, .. } => Some(*range),
                _ => None,
            })
            .collect();
        most = most.max(ranges.len());
        all += ranges.len();
    }
    let of = format!(
        "real runs of the sharded sweep, {} records and {:.1} ranges on average, {most} ranges at most",
        records / ran.len(),
        all as f64 / ran.len() as f64
    );
    said(&format!("real, the run with its watch, {of}"), ran);
    said(&format!("real, everything asked at the end, {of}"), asked);
    said(&format!("real, raft, {of}"), raft);
    said(&format!("real, ranges, {of}"), of_the_ranges);
}

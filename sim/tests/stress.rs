//! Temporary, never committed: how near the correct node comes to a placeholder's install that is
//! done over a span which an install gave up, before the host has stepped that install.
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, RangeCause, TraceEvent};
use ananke_shard::range_variant::RangeVariants;
use ananke_sim::{membership, shard, split, sweep};

type Span = (Vec<u8>, Vec<u8>);

/// One install of a range on a node: its read-back, and the host's step of it, with the range's
/// span in the trace before and after.
struct Stepped {
    node: u64,
    range: u64,
    read: Instant,
    step: Instant,
    before: Option<Span>,
    after: Option<Span>,
}

/// A replica that a placeholder's install made: when that install began, and when it was made.
struct Made {
    node: u64,
    range: u64,
    began: Instant,
    at: Instant,
    span: Span,
}

fn read(records: &[TraceRecord]) -> (Vec<Stepped>, Vec<Made>) {
    let (mut stepped, mut made) = (Vec::<Stepped>::new(), Vec::new());
    let mut up: BTreeSet<u64> = BTreeSet::new();
    let mut spans: BTreeMap<(u64, u64), Span> = BTreeMap::new();
    let mut open: BTreeMap<(u64, u64), Instant> = BTreeMap::new();
    for record in records {
        let Some(node) = record.node.map(|node| u64::from(node.get())) else {
            continue;
        };
        match &record.event {
            TraceEvent::NodeCrashed { .. } | TraceEvent::RaftRefused { .. } => {
                up.remove(&node);
                open.retain(|(of, _), _| *of != node);
                spans.retain(|(of, _), _| *of != node);
            }
            TraceEvent::RangesRestated { .. } => {
                up.insert(node);
            }
            TraceEvent::RaftSnapshot {
                range,
                taken: false,
                ..
            } if up.contains(&node) => {
                open.insert((node, *range), record.at);
            }
            TraceEvent::RaftRecovered { range, .. } => {
                if let Some(read) = open.remove(&(node, *range)) {
                    let before = spans.get(&(node, *range)).cloned();
                    stepped.push(Stepped {
                        node,
                        range: *range,
                        read,
                        step: record.at,
                        after: before.clone(),
                        before,
                    });
                }
            }
            TraceEvent::RangeCreated {
                range,
                cause,
                start,
                end,
                ..
            } => {
                let span = (start.to_vec(), end.to_vec());
                if *cause == RangeCause::Snapshot && up.contains(&node) {
                    made.push(Made {
                        node,
                        range: *range,
                        began: record.decided,
                        at: record.at,
                        span: span.clone(),
                    });
                }
                spans.insert((node, *range), span);
            }
            TraceEvent::RangeDescriptor {
                range, start, end, ..
            } => {
                let span = (start.to_vec(), end.to_vec());
                let last = stepped
                    .iter_mut()
                    .rev()
                    .find(|one| one.node == node && one.range == *range);
                if let Some(last) = last
                    && last.step == record.at
                {
                    last.after = Some(span.clone());
                }
                spans.insert((node, *range), span);
            }
            TraceEvent::RangeRemoved { range, .. } => {
                spans.remove(&(node, *range));
            }
            _ => {}
        }
    }
    (stepped, made)
}

type Ran = (Vec<TraceRecord>, Result<(), String>);

/// Runs `count` seeds from `from`, and says what their checks say, how many replicas a
/// placeholder's install made over a span that an install had given up, how many of them before the
/// host's step, and how the waits for such a span went.
fn tell(family: &str, from: u64, count: u64, run: impl Fn(u64) -> Ran + Sync + Send) -> usize {
    let all = sweep(count, |seed| {
        let seed = seed + from;
        let (records, said) = run(seed);
        let (stepped, made) = read(&records);
        let (mut narrowed, mut freed, mut early) = (0, 0, 0);
        for one in &stepped {
            narrowed += usize::from(one.before != one.after);
            for new in made
                .iter()
                .filter(|new| new.node == one.node && new.range != one.range && new.at >= one.read)
            {
                let within = |span: &Option<Span>| {
                    span.as_ref()
                        .is_some_and(|(from, to)| *from < new.span.1 && new.span.0 < *to)
                };
                let over = within(&one.before) && !within(&one.after);
                freed += usize::from(over);
                early += usize::from(over && new.at < one.step);
            }
        }
        let failed = said.err().map(|why| format!("seed {seed}: {why}"));
        (stepped.len(), narrowed, freed, early, failed)
    });
    let (mut stepped, mut narrowed, mut freed, mut early) = (0, 0, 0, 0);
    let mut failed = Vec::new();
    for one in all {
        stepped += one.0;
        narrowed += one.1;
        freed += one.2;
        early += one.3;
        failed.extend(one.4);
    }
    let seen: Vec<u64> = ananke_shard::install::SEEN
        .iter()
        .map(|one| one.load(std::sync::atomic::Ordering::Relaxed))
        .collect();
    println!(
        "STRESS {family} {from}..{}, step {} ms late: {stepped} installs stepped, {narrowed} gave a \
         span up or got one, {freed} replicas made over a span given up, {early} of them before the \
         step; {} seeds fail; so far a placeholder's install began to wait {} times, ended {} \
         waits, the longest {} ms, past 3 s {}; a split {} {} {} {}",
        from + count,
        ananke_shard::install::LATE_MS,
        failed.len(),
        seen[0], seen[1], seen[2], seen[3], seen[4], seen[5], seen[6], seen[7]
    );
    for why in failed.iter().take(60) {
        println!("  STRESS-FAIL {family} {}", why.chars().take(150).collect::<String>().replace('\n', " "));
    }
    let _ = (Duration::ZERO, Instant::ZERO);
    failed.len()
}

fn sharded(from: u64) {
    let failed = tell("shard", from, 1000, |seed| {
        let report = shard::run(seed);
        let said = report.check();
        (report.records().to_vec(), said)
    });
    assert_eq!(failed, 0);
}

#[test]
fn stress_shard_0() {
    sharded(0);
}
#[test]
fn stress_shard_1() {
    sharded(1000);
}
#[test]
fn stress_shard_2() {
    sharded(2000);
}
#[test]
fn stress_splits() {
    let range = RangeVariants::correct;
    let mut failed = tell("split", 0, 1000, |seed| {
        let report = split::run(seed, range());
        let said = report.check();
        (report.records, said)
    });
    failed += tell("overlap", 0, 1000, |seed| {
        let report = split::run_overlap(seed, range());
        let said = report.check();
        (report.records, said)
    });
    failed += tell("cut", 0, 500, |seed| {
        let report = split::run_cut_from_the_start(seed);
        let said = report.check();
        (report.records, said)
    });
    assert_eq!(failed, 0);
}
#[test]
fn stress_membership() {
    let failed = tell("membership", 0, 500, |seed| {
        let report = membership::run_on_node(
            ananke_sim::raft::Cluster::Node,
            seed,
            ananke_raft::core::Variants::default(),
            ananke_shard::variant::NodeVariants::correct(),
            RangeVariants::correct(),
        );
        let said = report.check();
        (report.records, said)
    });
    assert_eq!(failed, 0);
}
#[test]
fn stress_seven() {
    let at = |n: usize| ananke_shard::install::SEEN[n].load(std::sync::atomic::Ordering::Relaxed);
    for seed in [249, 252, 309, 685, 921, 964] {
        let was = [at(0), at(1), at(3)];
        let report = shard::run(seed);
        println!(
            "SEVEN seed {seed}, step {} ms late: {} waits for a span given up, {} ended, {} past 3 s; {:?}",
            ananke_shard::install::LATE_MS,
            at(0) - was[0],
            at(1) - was[1],
            at(3) - was[2],
            report.check().map_err(|why| why.chars().take(110).collect::<String>())
        );
    }
}

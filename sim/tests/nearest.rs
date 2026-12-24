//! Temporary, never committed: how near the correct node comes to a placeholder's install that is
//! done over a span which an install gave up, before the host has stepped that install.
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, RangeCause, TraceEvent};
use ananke_shard::range_variant::RangeVariants;
use ananke_sim::{shard, split, sweep};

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

fn tell(family: &str, from: u64, count: u64, run: impl Fn(u64) -> Vec<TraceRecord> + Sync + Send) {
    let all = sweep(count, |seed| {
        let seed = seed + from;
        let (stepped, made) = read(&run(seed));
        let mut near: Vec<(i128, String)> = Vec::new();
        let mut narrowed = 0;
        let mut freed = 0;
        for one in &stepped {
            let gave_up = one.before != one.after;
            narrowed += usize::from(gave_up);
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
                // How long after the host's step the new replica was made: below nothing, the
                // trace has the two on one span at once.
                let nanos =
                    |at: Instant| i128::from(at.duration_since(Instant::ZERO).as_nanos() as u64);
                let gap = nanos(new.at) - nanos(one.step);
                if over || (gave_up && gap < 60_000_000) {
                    near.push((
                        gap,
                        format!(
                            "seed {seed} node {}: {} switched, read back {:?}, stepped {:?}; {} began \
                             {:?}, made {:?}; over the span given up: {over}",
                            one.node, one.range, one.read, one.step, new.range, new.began, new.at
                        ),
                    ));
                }
            }
        }
        (near, stepped.len(), narrowed, freed, made.len())
    });
    let mut near: Vec<(i128, String)> = Vec::new();
    let (mut stepped, mut narrowed, mut freed, mut made) = (0, 0, 0, 0);
    for one in all {
        near.extend(one.0);
        stepped += one.1;
        narrowed += one.2;
        freed += one.3;
        made += one.4;
    }
    near.sort();
    println!(
        "NEAREST {family} {from}..{}: {stepped} installs stepped, {narrowed} gave a span up or got \
         one; {made} replicas made by an install, {freed} of them over a span given up before; the \
         nearest:",
        from + count
    );
    for (gap, line) in near.iter().take(8) {
        println!("  {:.3} ms after the step: {line}", *gap as f64 / 1e6);
    }
    let over: Vec<&(i128, String)> = near
        .iter()
        .filter(|(_, line)| line.ends_with("true"))
        .collect();
    println!(
        "  over the span given up, {} of them, the nearest:",
        over.len()
    );
    for (gap, line) in over.iter().take(8) {
        println!("  {:.3} ms after the step: {line}", *gap as f64 / 1e6);
    }
    let _ = Duration::ZERO;
}

fn sharded(from: u64) {
    tell("shard", from, 2000, |seed| {
        shard::run(seed).records().to_vec()
    });
}

#[test]
fn nearest_shard_0() {
    sharded(0);
}
#[test]
fn nearest_shard_1() {
    sharded(2000);
}
#[test]
fn nearest_shard_2() {
    sharded(4000);
}
#[test]
fn nearest_shard_3() {
    sharded(6000);
}
#[test]
fn nearest_shard_4() {
    sharded(8000);
}
#[test]
fn nearest_splits() {
    let range = RangeVariants::correct;
    tell("split", 0, 2000, |seed| split::run(seed, range()).records);
    tell("overlap", 0, 2000, |seed| {
        split::run_overlap(seed, range()).records
    });
    tell("cut", 0, 500, |seed| {
        split::run_cut_from_the_start(seed).records
    });
}

//! Temporary, never committed: how long the host takes to step a switch that the host's table
//! has already, and what else the node installs meanwhile.
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, RangeCause, TraceEvent};
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::collection::{self, Shape};
use ananke_sim::raft::Cluster;
use ananke_sim::{install, membership, raft, ranges, reseed, shard, split, sweep};

/// The group whose Raft key `key` is.
fn group(key: &[u8]) -> Option<u64> {
    let (tenant, rest) = key.split_first_chunk::<8>()?;
    let (group, _) = rest.split_first_chunk::<8>()?;
    (u64::from_be_bytes(*tenant) == 0).then(|| u64::from_be_bytes(*group))
}

#[derive(Default)]
struct Seen {
    /// Installs of a range whose host stepped them, and of those the ones on a replica that was
    /// there with a wider span than the snapshot's.
    installs: usize,
    narrowed: usize,
    /// From the read-back, right before the answer to the host, to the host's step.
    late: Vec<(Duration, u64)>,
    /// From the switch to the host's step.
    whole: Vec<(Duration, u64)>,
    /// How long a placeholder's install took, from its last chunk to its replica's creation.
    made: Vec<(Duration, u64)>,
    /// What the node did for another range between the read-back and the host's step.
    between: BTreeMap<&'static str, usize>,
    lines: Vec<String>,
}

fn seen(seed: u64, records: &[TraceRecord]) -> Seen {
    let mut out = Seen::default();
    let mut up: BTreeSet<u64> = BTreeSet::new();
    let mut spans: BTreeMap<(u64, u64), (Vec<u8>, Vec<u8>)> = BTreeMap::new();
    // By (node, range): the switch, the read-back, and the index of the record.
    let mut open: BTreeMap<(u64, u64), (Instant, Option<Instant>, usize)> = BTreeMap::new();
    for (index, record) in records.iter().enumerate() {
        let Some(node) = record.node.map(|node| u64::from(node.get())) else {
            continue;
        };
        let others = |open: &BTreeMap<(u64, u64), (Instant, Option<Instant>, usize)>,
                      range: u64| {
            open.iter()
                .filter(|((of, other), (_, read, _))| {
                    *of == node && *other != range && read.is_some()
                })
                .map(|((_, other), _)| *other)
                .collect::<Vec<_>>()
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
            TraceEvent::SpanInstalled { spans, .. } if up.contains(&node) => {
                if let Some(range) = spans.iter().find_map(|(start, _)| group(start)) {
                    for other in others(&open, range) {
                        *out.between.entry("a switch").or_default() += 1;
                        out.lines.push(format!(
                            "BETWEEN seed {seed} node {node}: a switch of {range} at {:?} before the \
                             host stepped {other}'s",
                            record.at
                        ));
                    }
                    open.insert((node, range), (record.at, None, index));
                }
            }
            TraceEvent::RaftSnapshot {
                range,
                taken: false,
                ..
            } if up.contains(&node) => {
                if let Some(entry) = open.get_mut(&(node, *range)) {
                    entry.1 = Some(record.at);
                }
            }
            TraceEvent::RaftRecovered { range, .. } if up.contains(&node) => {
                if let Some((switch, Some(read), _)) = open.remove(&(node, *range)) {
                    out.installs += 1;
                    out.late.push((record.at.duration_since(read), seed));
                    out.whole.push((record.at.duration_since(switch), seed));
                }
            }
            TraceEvent::RangeCreated {
                range,
                cause,
                start,
                end,
                ..
            } => {
                if *cause == RangeCause::Snapshot && record.at > record.decided {
                    out.made
                        .push((record.at.duration_since(record.decided), seed));
                }
                if up.contains(&node) {
                    for other in others(&open, *range) {
                        let shares = spans
                            .get(&(node, other))
                            .is_some_and(|(from, to)| from[..] < end[..] && start[..] < to[..]);
                        *out.between
                            .entry(if shares {
                                "a creation that the trace has overlapping"
                            } else {
                                "a creation"
                            })
                            .or_default() += 1;
                        out.lines.push(format!(
                            "BETWEEN seed {seed} node {node}: {range} created at {:?} before the host \
                             stepped {other}'s switch, sharing a key with its span in the trace: {shares}",
                            record.at
                        ));
                    }
                }
                spans.insert((node, *range), (start.to_vec(), end.to_vec()));
            }
            TraceEvent::RangeDescriptor {
                range, start, end, ..
            } => {
                let now = (start.to_vec(), end.to_vec());
                let before = spans.insert((node, *range), now.clone());
                if up.contains(&node)
                    && before.is_some_and(|before| before != now)
                    && records[..index].iter().rev().take(3).any(|record| {
                        matches!(&record.event, TraceEvent::RaftRecovered { range: r, .. } if r == range)
                    })
                {
                    out.narrowed += 1;
                }
            }
            TraceEvent::RangeRemoved { range, .. } => {
                spans.remove(&(node, *range));
                open.remove(&(node, *range));
            }
            _ => {}
        }
    }
    out
}

fn tell(family: &str, from: u64, count: u64, run: impl Fn(u64) -> Vec<TraceRecord> + Sync + Send) {
    let all = sweep(count, |seed| {
        let seed = seed + from;
        seen(seed, &run(seed))
    });
    let mut sum = Seen::default();
    for one in all {
        sum.installs += one.installs;
        sum.narrowed += one.narrowed;
        sum.late.extend(one.late);
        sum.whole.extend(one.whole);
        sum.made.extend(one.made);
        for (what, times) in one.between {
            *sum.between.entry(what).or_default() += times;
        }
        sum.lines.extend(one.lines);
    }
    for list in [&mut sum.late, &mut sum.whole, &mut sum.made] {
        list.sort_unstable();
    }
    let share = |list: &[(Duration, u64)], of: usize| list.get(list.len() * of / 1000).copied();
    let most = |list: &[(Duration, u64)]| list.iter().rev().take(6).copied().collect::<Vec<_>>();
    println!(
        "WINDOW {family} {from}..{}: {} installs stepped, {} on a replica whose descriptor changed; \
         between: {:?}",
        from + count,
        sum.installs,
        sum.narrowed,
        sum.between
    );
    let zero = sum.late.iter().filter(|(late, _)| late.is_zero()).count();
    println!(
        "  the host's step after the read-back: {zero} of {} at once, median {:?}, 99% {:?}, 99.9% {:?}, most {:?}",
        sum.late.len(),
        share(&sum.late, 500),
        share(&sum.late, 990),
        share(&sum.late, 999),
        most(&sum.late)
    );
    println!(
        "  the host's step after the switch: median {:?}, 99.9% {:?}, most {:?}",
        share(&sum.whole, 500),
        share(&sum.whole, 999),
        most(&sum.whole)
    );
    println!(
        "  a placeholder's install, {} of them: least {:?}, 1% {:?}, median {:?}, most {:?}",
        sum.made.len(),
        sum.made.iter().take(6).collect::<Vec<_>>(),
        share(&sum.made, 10),
        share(&sum.made, 500),
        most(&sum.made)
    );
    for line in sum.lines.iter().take(40) {
        println!("  {line}");
    }
}

fn node(from: u64) {
    tell("node", from, 1000, |seed| {
        raft::run_on_the_node(
            seed,
            Variants::default(),
            NodeVariants::correct(),
            RangeVariants::correct(),
        )
        .records
    });
}

fn sharded(from: u64) {
    tell("shard", from, 1000, |seed| {
        shard::run(seed).records().to_vec()
    });
}

#[test]
fn window_node_a() {
    node(0);
}
#[test]
fn window_node_b() {
    node(1000);
}
#[test]
fn window_shard_a() {
    sharded(0);
}
#[test]
fn window_shard_b() {
    sharded(1000);
}
#[test]
fn window_shard_c() {
    sharded(2000);
}
#[test]
fn window_others() {
    let node = NodeVariants::correct;
    let range = RangeVariants::correct;
    tell("membership", 0, 500, |seed| {
        membership::run_on(Cluster::Node, seed, Variants::default()).records
    });
    tell("ranges", 0, 200, |seed| {
        ranges::run(seed, Variants::default(), node())
            .records()
            .to_vec()
    });
    tell("split", 0, 1000, |seed| split::run(seed, range()).records);
    tell("overlap", 0, 1000, |seed| {
        split::run_overlap(seed, range()).records
    });
    tell("cut", 0, 300, |seed| {
        split::run_cut_from_the_start(seed).records
    });
    tell("replayed", 0, 100, |seed| {
        collection::run(seed, Shape::Replayed, range()).records
    });
    tell("reseed", 0, 500, |seed| {
        reseed::run(seed, Variants::default(), node()).records
    });
    tell("install", 0, 500, |seed| {
        install::run(seed, Variants::default(), node()).records
    });
}

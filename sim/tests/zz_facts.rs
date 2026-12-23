//! Temporary, never committed: what the entry says of the runs, asked of this tree again.
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::sim::{Sim, SimConfig, TraceRecord};
use ananke_env::{Instant, NodeId, RangeCause, RangeRemovedCause, TraceEvent};
use ananke_raft::core::Variants;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::collection::{self, Shape};
use ananke_sim::raft::{self, Cluster, TimerResets};
use ananke_sim::{membership, seeds, shard, sweep};
use bytes::Bytes;
use moirae_sched::Policy;

/// One hold that a node took of its own replica to delete it, and how it ended.
#[derive(Clone, Debug)]
struct Hold {
    server: u64,
    range: u64,
    since: Instant,
    until: Instant,
    how: &'static str,
    /// Whether a leader had answered this node about this range before the hold.
    answered: bool,
    /// The switches of the node's engine inside it.
    spans: usize,
    /// What the replica traced inside it of its own: terms, votes and appends.
    acts: usize,
}

fn node_of(record: &TraceRecord) -> Option<u64> {
    record.node.map(|node| u64::from(node.get()))
}

fn holds(records: &[TraceRecord]) -> Vec<Hold> {
    let mut open: BTreeMap<(u64, u64), Hold> = BTreeMap::new();
    let mut done: Vec<Hold> = Vec::new();
    let mut answered: BTreeSet<(u64, u64)> = BTreeSet::new();
    let mut end = Instant::ZERO;
    let mut close = |hold: Option<Hold>, at: Instant, how: &'static str| {
        if let Some(mut hold) = hold {
            hold.until = at;
            hold.how = how;
            done.push(hold);
        }
    };
    for record in records {
        end = record.at;
        let node = node_of(record);
        match &record.event {
            TraceEvent::RangeCollectionAnswered { asker, range, .. } => {
                answered.insert((*asker, *range));
            }
            TraceEvent::RangeCollectionHeld { server, range } => {
                assert_eq!(node, Some(*server), "a node speaks of its own hold");
                let hold = Hold {
                    server: *server,
                    range: *range,
                    since: record.at,
                    until: record.at,
                    how: "open",
                    answered: answered.contains(&(*server, *range)),
                    spans: 0,
                    acts: 0,
                };
                let before = open.insert((*server, *range), hold);
                close(before, record.at, "held again");
            }
            TraceEvent::RangeCollectionReleased { server, range } => {
                close(open.remove(&(*server, *range)), record.at, "let go");
            }
            TraceEvent::RangeRemoved {
                range,
                cause: RangeRemovedCause::Collected,
                ..
            } => {
                let hold = node.and_then(|node| open.remove(&(node, *range)));
                close(hold, record.at, "removed");
            }
            TraceEvent::SpanInstalled { .. } => {
                for ((server, _), hold) in &mut open {
                    if Some(*server) == node {
                        hold.spans += 1;
                    }
                }
            }
            TraceEvent::RaftTerm { server, range, .. }
            | TraceEvent::RaftVote { server, range, .. }
            | TraceEvent::RaftAppend { server, range, .. } => {
                if let Some(hold) = open.get_mut(&(*server, *range)) {
                    hold.acts += 1;
                }
            }
            TraceEvent::NodeCrashed { node } => {
                let crashed = u64::from(node.get());
                let of: Vec<(u64, u64)> = open
                    .keys()
                    .filter(|(server, _)| *server == crashed)
                    .copied()
                    .collect();
                for key in of {
                    close(open.remove(&key), record.at, "crashed");
                }
            }
            _ => {}
        }
    }
    let rest: Vec<Hold> = open.into_values().collect();
    for hold in rest {
        close(Some(hold), end, "the end of the run");
    }
    done
}

/// How many holds ended in each way, and the longest of each.
fn told(all: &[Hold]) -> String {
    let mut by: BTreeMap<&'static str, (usize, Duration)> = BTreeMap::new();
    for hold in all {
        let entry = by.entry(hold.how).or_default();
        entry.0 += 1;
        entry.1 = entry.1.max(hold.until.duration_since(hold.since));
    }
    let unanswered = all.iter().filter(|hold| !hold.answered).count();
    let acts: usize = all.iter().map(|hold| hold.acts).sum();
    let none = all
        .iter()
        .filter(|hold| hold.how == "removed" && hold.spans == 0)
        .count();
    format!("{by:?}, {unanswered} with no answer before, {acts} acts inside, {none} removed with no switch inside")
}

fn gaps_of(
    seed: u64,
    run: &ananke_env::sim::RunHeader,
    records: &[TraceRecord],
) -> (usize, usize) {
    let report = raft::Report::over_the_trace(seed, run.clone(), records.to_vec());
    (
        report.timer_gaps(TimerResets::ALL).len(),
        report.timer_gaps(TimerResets::WITHOUT_COLLECTION_HOLD).len(),
    )
}

#[test]
fn zz_facts_membership() {
    let rows = sweep(seeds(), |seed| {
        let run = membership::run_on(Cluster::Node, seed, Variants::default());
        let uniform = run.policy == Policy::Uniform;
        let bounds: Vec<f64> = run
            .schedule
            .drifts
            .iter()
            .map(|ppm| 400.0 / ((1_000_000 + ppm) as f64 / 1_000_000.0))
            .collect();
        let judged = run.judged();
        let gaps = gaps_of(seed, &run.run, &run.records);
        let ended = run.records.last().map_or(Instant::ZERO, |last| last.at);
        let mut voted: BTreeSet<(u64, u64)> = BTreeSet::new();
        let mut never = 0usize;
        let mut removed = 0usize;
        for record in &run.records {
            let Some(node) = node_of(record) else {
                continue;
            };
            match &record.event {
                TraceEvent::RangeCreated { range, voters, .. }
                | TraceEvent::RangeDescriptor { range, voters, .. }
                    if voters.contains(&node) =>
                {
                    voted.insert((node, *range));
                }
                TraceEvent::RangeRemoved { range, .. } => {
                    removed += 1;
                    never += usize::from(!voted.remove(&(node, *range)));
                }
                _ => {}
            }
        }
        (
            seed,
            uniform,
            bounds,
            judged,
            gaps,
            ended,
            holds(&run.records),
            (removed, never),
        )
    });
    let mut all = Vec::new();
    let (mut least, mut most) = (f64::MAX, 0.0f64);
    let mut silent = Vec::new();
    let mut differ = Vec::new();
    for (seed, uniform, bounds, judged, gaps, ended, held, _) in &rows {
        for bound in bounds {
            least = least.min(*bound);
            most = most.max(*bound);
        }
        match judged {
            Ok(judged) if judged.silent > 0 => silent.push(*seed),
            Ok(_) => {}
            Err(why) => println!("FACT membership judged: {why}"),
        }
        if gaps.0 != gaps.1 {
            differ.push((*seed, *uniform, *gaps));
        }
        for hold in held {
            if hold.how != "removed" {
                println!(
                    "FACT membership seed {seed} uniform {uniform}, the run ends at {ended:?}: {hold:?}"
                );
            }
        }
        all.extend(held.iter().cloned());
    }
    let first: Vec<(usize, usize)> = rows.iter().take(20).map(|row| row.7).collect();
    println!("FACT membership bounds from {least:.3} to {most:.3} ms");
    println!(
        "FACT membership {} of {} seeds have a silent removed voter: first {:?}; most seeds in a row with none {}",
        silent.len(),
        rows.len(),
        &silent[..silent.len().min(12)],
        silent
            .windows(2)
            .map(|pair| pair[1] - pair[0] - 1)
            .max()
            .unwrap_or(0)
    );
    println!("FACT membership holds: {}", told(&all));
    println!("FACT membership seeds where the two timer checks differ: {differ:?}");
    println!(
        "FACT membership first {} seeds: removed {}, never a voter {}",
        first.len(),
        first.iter().map(|row| row.0).sum::<usize>(),
        first.iter().map(|row| row.1).sum::<usize>()
    );
    println!(
        "FACT membership all: removed {}, never a voter {}",
        rows.iter().map(|row| row.7.0).sum::<usize>(),
        rows.iter().map(|row| row.7.1).sum::<usize>()
    );
}

#[test]
fn zz_facts_shapes() {
    for (what, variants) in [
        ("correct", RangeVariants::correct()),
        (
            "named",
            RangeVariants::of(&[RangeVariant::CollectionAnswersNamedAsker]),
        ),
        (
            "named and leased",
            RangeVariants::of(&[
                RangeVariant::CollectionAnswersNamedAsker,
                RangeVariant::LeaseAnswersACollector,
            ]),
        ),
    ] {
        for shape in Shape::ALL {
            let count = if what == "correct" {
                seeds()
            } else {
                seeds().min(200)
            };
            let rows = sweep(count, |seed| {
                let run = collection::run(seed, shape, variants);
                (
                    seed,
                    gaps_of(seed, &run.run, &run.records),
                    holds(&run.records),
                )
            });
            let all: Vec<Hold> = rows.iter().flat_map(|row| row.2.iter().cloned()).collect();
            let differ: Vec<u64> = rows
                .iter()
                .filter(|row| row.1.0 != row.1.1)
                .map(|row| row.0)
                .collect();
            println!(
                "FACT {} {what}: {} runs, holds {}, the two timer checks differ on {differ:?}",
                shape.name(),
                rows.len(),
                told(&all)
            );
        }
    }
}

#[test]
fn zz_facts_sharded() {
    let rows = sweep(seeds().min(200), |seed| {
        let run = shard::run(seed);
        let mut on: BTreeMap<u64, usize> = BTreeMap::new();
        let mut frames = 0usize;
        for record in run.records() {
            match (&record.event, node_of(record)) {
                (
                    TraceEvent::RangeCreated { .. } | TraceEvent::RangeReplicaCreated { .. },
                    Some(node),
                ) => *on.entry(node).or_default() += 1,
                (TraceEvent::MessageSent { from, to, .. }, _) => {
                    let of = |addr| raft::server_of(addr).is_some_and(|id| id > 3);
                    frames += usize::from(of(*from) || of(*to));
                }
                _ => {}
            }
        }
        (on, frames)
    });
    let mut on: BTreeMap<u64, usize> = BTreeMap::new();
    let mut frames = 0;
    for (mine, sent) in rows {
        frames += sent;
        for (node, times) in mine {
            *on.entry(node).or_default() += times;
        }
    }
    println!("FACT sharded: replicas made by node {on:?}; {frames} packets from or to node 4 or 5");
}

const RANGE: u64 = 2;

fn at(millis: u64, node: Option<u32>, event: TraceEvent) -> TraceRecord {
    let at = Instant::from_nanos(millis * 1_000_000);
    TraceRecord {
        at,
        decided: at,
        node: node.map(NodeId::new),
        event,
    }
}

fn made(node: u32, voters: &[u64], role: &'static str) -> [TraceRecord; 2] {
    let created = TraceEvent::RangeCreated {
        range: RANGE,
        cause: RangeCause::Bootstrap,
        parent: None,
        start: Bytes::from_static(b"a"),
        end: Bytes::from_static(b"z"),
        generation: 1,
        voters: voters.to_vec(),
        floor_index: 0,
        floor_term: 0,
        incarnation: u64::from(node),
    };
    let term = TraceEvent::RaftTerm {
        server: u64::from(node),
        range: RANGE,
        term: 1,
        role,
        received: None,
    };
    [at(0, Some(node), created), at(0, Some(node), term)]
}

/// Three voters, of which node 3 hears nobody from 0 ms on. Its node holds its core at 90 ms, to
/// delete it, and never does anything more: no removal, no release, no crash, for a minute.
/// Beside it: the same silence with no record at all, which is all that an install leaves whose
/// hold never ends.
#[test]
fn zz_a_hold_that_never_ends() {
    let judged = |records: Vec<TraceRecord>| {
        let mut config = SimConfig::new(0);
        config.policy = Some(Policy::Uniform);
        let header = Sim::new(config).run_header();
        raft::Report::over_the_trace(0, header, records).judged(&BTreeSet::new())
    };
    let mut start: Vec<TraceRecord> = Vec::new();
    start.extend(made(1, &[1, 2, 3], "leader"));
    start.extend(made(2, &[1, 2, 3], "leader"));
    start.extend(made(3, &[1, 2, 3], "follower"));
    let quiet = |millis: u64| {
        let to = Instant::from_nanos(millis * 1_000_000);
        at(millis, None, TraceEvent::TimeAdvanced { to })
    };
    let held = at(
        90,
        Some(3),
        TraceEvent::RangeCollectionHeld {
            server: 3,
            range: RANGE,
        },
    );
    let mut collection = start.clone();
    collection.extend([held, quiet(1_000), quiet(60_000)]);
    println!(
        "FACT a collection's hold that never ends: {:?}",
        judged(collection)
    );
    let mut install = start;
    install.extend([quiet(1_000), quiet(60_000)]);
    println!("FACT an install's hold that never ends: {:?}", judged(install));
}

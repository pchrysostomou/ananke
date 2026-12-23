//! A probe, never committed: what became of each proof a leader answered a collector with, in the
//! membership scenario on the node.

use std::collections::BTreeMap;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{RangeRemovedCause, TraceEvent};
use ananke_raft::core::Variants;
use ananke_shard::client::RangedResponse;
use ananke_sim::raft::{self, Cluster};
use ananke_sim::{membership, seeds, sweep};

#[derive(Clone, Debug)]
struct Held {
    generation: u64,
    voters: Vec<u64>,
}

fn node_of(record: &TraceRecord) -> u64 {
    record.node.map(|n| u64::from(n.get())).unwrap_or(0)
}

/// Each answer that proves the asker's removal, by what followed, and an excerpt of the first of
/// each kind.
fn followed(records: &[TraceRecord]) -> Vec<(String, String)> {
    let mut held: BTreeMap<(u64, u64), Held> = BTreeMap::new();
    let mut commit: BTreeMap<(u64, u64), u64> = BTreeMap::new();
    let mut applied: BTreeMap<(u64, u64), u64> = BTreeMap::new();
    let mut out = Vec::new();
    let end = records.last().unwrap().at;
    for (at, record) in records.iter().enumerate() {
        match &record.event {
            TraceEvent::RangeCreated { range, generation, voters, .. }
            | TraceEvent::RangeDescriptor { range, generation, voters, .. } => {
                held.insert((*range, node_of(record)), Held { generation: *generation, voters: voters.clone() });
            }
            TraceEvent::RangeRemoved { range, .. } => {
                held.remove(&(*range, node_of(record)));
                commit.remove(&(*range, node_of(record)));
                applied.remove(&(*range, node_of(record)));
            }
            TraceEvent::RaftCommit { server, range, index, .. } => {
                commit.insert((*range, *server), *index);
            }
            TraceEvent::RaftApply { server, range, index, .. } => {
                applied.insert((*range, *server), *index);
            }
            TraceEvent::RaftSnapshot { server, range, last_index, taken: false, .. } => {
                applied.insert((*range, *server), *last_index);
            }
            TraceEvent::RangeCollectionAnswered { server, range, asker, seq, generation, voters, .. } => {
                let Some(own) = held.get(&(*range, *asker)) else {
                    out.push(("no replica held".to_owned(), String::new()));
                    continue;
                };
                let generation = generation.unwrap_or(0);
                if voters.contains(asker) || generation < own.generation {
                    out.push(("no proof".to_owned(), String::new()));
                    continue;
                }
                // The datagram that carries it, its delivery, and what the asker did then.
                let mut frame = None;
                let mut arrived = None;
                let mut collected = None;
                for (later, next) in records.iter().enumerate().skip(at) {
                    match &next.event {
                        TraceEvent::MessageSent { id, to, payload, .. }
                            if frame.is_none() && *to == raft::server_addr(*asker) && node_of(next) == *server =>
                        {
                            if let Ok(answer) = RangedResponse::decode(payload.clone())
                                && answer.range.get() == *range
                                && answer.response.seq == *seq
                            {
                                frame = Some(*id);
                            }
                        }
                        TraceEvent::MessageDelivered { id, .. } if arrived.is_none() && frame == Some(*id) => {
                            arrived = Some(later);
                        }
                        TraceEvent::RangeRemoved { range: of, cause: RangeRemovedCause::Collected, .. }
                            if of == range && node_of(next) == *asker =>
                        {
                            collected = Some(later);
                            break;
                        }
                        _ => {}
                    }
                    if next.at.duration_since(record.at) > Duration::from_millis(500) {
                        break;
                    }
                }
                let kind = if collected.is_some() {
                    "collected"
                } else if frame.is_none() {
                    "no frame carried it"
                } else if arrived.is_none() {
                    "the frame did not arrive"
                } else if end.duration_since(record.at) < Duration::from_millis(200) {
                    "it arrived, and the run ended under 0.2 s later"
                } else {
                    "it arrived, and nothing was collected in 0.5 s"
                };
                let strict = if generation > own.generation { "strict" } else { "equal" };
                let mut excerpt = String::new();
                if kind.starts_with("it arrived, and nothing") {
                    use std::fmt::Write;
                    let _ = writeln!(
                        excerpt,
                        "  range {range} asker {asker} (own g{} {:?}, commit {:?}, applied {:?}) answered g{generation} {voters:?} by {server} seq {seq} at {:?}, arrived at {:?}, {:?} before the end",
                        own.generation, own.voters, commit.get(&(*range, *asker)), applied.get(&(*range, *asker)),
                        record.at, arrived.map(|a| records[a].at), end.duration_since(record.at),
                    );
                    let from = record.at.checked_sub(Duration::from_millis(60)).unwrap_or(record.at);
                    let start = records.partition_point(|r| r.at < from);
                    for next in records[start..].iter().take_while(|r| r.at.duration_since(record.at) < Duration::from_millis(80)) {
                        let text = format!("{:?}", next.event);
                        if (node_of(next) == *asker || matches!(&next.event, TraceEvent::RangeCollectionAnswered { asker: a, .. } | TraceEvent::RangeCollectionRefused { asker: a, .. } if a == asker))
                            && !text.starts_with("Task") && !text.starts_with("TimeAdvanced") && !text.starts_with("Message")
                            && (text.contains(&format!("range: {range},")) || !text.contains("range:"))
                        {
                            let _ = writeln!(excerpt, "    {:?} {}", next.at, text.chars().take(230).collect::<String>());
                        }
                    }
                }
                out.push((format!("{strict}: {kind}"), excerpt));
            }
            _ => {}
        }
    }
    out
}

#[test]
fn mm_lost_proofs() {
    let all = sweep(seeds(), |seed| {
        let report = membership::run_on(Cluster::Node, seed, Variants::default());
        followed(&report.records)
    });
    let mut counts: BTreeMap<String, (u64, Vec<usize>)> = BTreeMap::new();
    let mut shown = 0;
    for (seed, one) in all.iter().enumerate() {
        for (kind, excerpt) in one {
            let sum = counts.entry(kind.clone()).or_default();
            sum.0 += 1;
            if sum.1.last() != Some(&seed) {
                sum.1.push(seed);
            }
            if !excerpt.is_empty() && shown < 6 {
                shown += 1;
                println!("PROOF seed {seed}:\n{excerpt}");
            }
        }
    }
    for (kind, (n, runs)) in counts {
        println!("PROOF {n} in {} runs: {kind}; first {:?}", runs.len(), runs.iter().take(12).collect::<Vec<_>>());
    }
}

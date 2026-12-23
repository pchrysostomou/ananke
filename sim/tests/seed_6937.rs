//! A probe of the membership scenario's seed 6937 on the node, never committed: what range 4's
//! operations after the last heal did.

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::TraceEvent;
use ananke_raft::core::Variants;
use ananke_shard::client::{RangedRequest, RangedResponse};
use ananke_sim::membership;
use ananke_sim::raft::Cluster;

#[test]
fn what_its_writes_do() {
    let report = membership::run_on(Cluster::Node, 6937, Variants::default());
    let key_range = Cluster::Node.key_range();
    let heal = report.last_heal;
    println!("last heal {heal:?}; records {}; end {:?}", report.records.len(), report.records.last().map(|r| r.at));
    println!("check: {:?}", report.check());
    for range in Cluster::Node.ranges() {
        println!(
            "range {range}: operations after the heal {:?}, a write asked {}, first write completed after {:?}",
            report.operations_after_heal_of(range), report.write_asked_after_heal_of(range), report.time_to_write_after_heal_of(range)
        );
    }
    follow(&report.records, heal, key_range);
    let mut mine: BTreeSet<(u64, u64)> = BTreeSet::new();
    let mut messages: BTreeMap<u64, String> = BTreeMap::new();
    for (at, record) in report.records.iter().enumerate() {
        let node = record.node.map(|n| n.get()).unwrap_or(0);
        let ms = record.at.as_nanos() as f64 / 1e6;
        match &record.event {
            TraceEvent::RangeRemoved { .. } | TraceEvent::RangeUnheldAnswered { .. } | TraceEvent::NodeCrashed { .. } | TraceEvent::NodeRestarted { .. } => {
                println!("#{at} {ms:.3} n{node} {:?}", record.event);
            }
            TraceEvent::RaftLeader { range: 4, .. } | TraceEvent::RaftChangeAccepted { range: 4, .. } => {
                println!("#{at} {ms:.3} n{node} {:?}", record.event);
            }
            TraceEvent::ClientInvoke { client, seq, op } if record.at >= heal && key_range(op.key()) == 4 && op.is_write() => {
                mine.insert((*client, *seq));
                println!("#{at} {ms:.3} n{node} INVOKE client {client} seq {seq} {op:?}");
            }
            TraceEvent::ClientReturn { client, seq, .. } if mine.contains(&(*client, *seq)) => {
                println!("#{at} {ms:.3} n{node} RETURN {:?}", record.event);
            }
            TraceEvent::MessageSent { id, from, to, payload } if record.at >= heal => {
                let text = if let Ok(request) = RangedRequest::decode(payload.clone()) {
                    let write = request.request.command.key().is_some_and(|k| key_range(k) == 4)
                        && !matches!(request.request.command, ananke_raft::apply::Command::Get { .. });
                    (write && from.to_string().starts_with("10.0.1.")).then(|| format!("{from}->{to} {request:?}"))
                } else if let Ok(answer) = RangedResponse::decode(payload.clone()) {
                    (answer.range.get() == 4 && to.to_string().starts_with("10.0.1.")).then(|| format!("{from}->{to} {answer:?}"))
                } else {
                    None
                };
                if let Some(text) = text {
                    println!("#{at} {ms:.3} n{node} SENT {} {text}", id.get());
                    messages.insert(id.get(), text);
                }
            }
            TraceEvent::MessageDelivered { id, .. } if messages.contains_key(&id.get()) => {
                println!("#{at} {ms:.3} n{node} DELIVERED {}", id.get());
            }
            TraceEvent::MessageDropped { id, reason, .. } if messages.contains_key(&id.get()) => {
                println!("#{at} {ms:.3} n{node} DROPPED {} {reason:?}: {}", id.get(), messages[&id.get()]);
            }
            _ => {}
        }
    }
}

/// Range 4's operations after the heal: what became of each write, and of each request that a
/// node without its replica refused.
fn follow(records: &[ananke_env::sim::TraceRecord], heal: ananke_env::Instant, key_range: fn(&bytes::Bytes) -> u64) {
    let ms = |record: &ananke_env::sim::TraceRecord| record.at.as_nanos() as f64 / 1e6;
    let mut ops: BTreeMap<(u64, u64), (f64, String, bool)> = BTreeMap::new();
    let mut returned: BTreeMap<(u64, u64), (f64, String)> = BTreeMap::new();
    let mut refused: Vec<(f64, u64, (u64, u64))> = Vec::new();
    let mut sends: BTreeMap<(u64, u64), Vec<(f64, String)>> = BTreeMap::new();
    for record in records.iter().filter(|record| record.at >= heal) {
        match &record.event {
            TraceEvent::ClientInvoke { client, seq, op } if key_range(op.key()) == 4 => {
                ops.insert((*client, *seq), (ms(record), format!("{op:?}"), op.is_write()));
            }
            TraceEvent::ClientReturn { client, seq, result } => {
                returned.insert((*client, *seq), (ms(record), format!("{result:?}")));
            }
            TraceEvent::RangeUnheldAnswered { range: 4, client, seq, creating, descriptors } => {
                refused.push((ms(record), record.node.map(|n| u64::from(n.get())).unwrap_or(0), (*client, *seq)));
                assert!(!creating && descriptors.is_empty(), "{:?}", record.event);
            }
            TraceEvent::MessageSent { from, to, payload, .. } if from.to_string().starts_with("10.0.1.") => {
                if let Ok(request) = RangedRequest::decode(payload.clone()) {
                    sends
                        .entry((request.request.client, request.request.seq))
                        .or_default()
                        .push((ms(record), format!("range {} to {to}", request.range.get())));
                }
            }
            _ => {}
        }
    }
    let writes: Vec<_> = ops.iter().filter(|(_, op)| op.2).collect();
    println!(
        "FOLLOW range 4 after the heal: {} operations, {} returned; {} writes, {} returned",
        ops.len(),
        ops.keys().filter(|id| returned.contains_key(id)).count(),
        writes.len(),
        writes.iter().filter(|(id, _)| returned.contains_key(id)).count()
    );
    for (id, (at, op, _)) in writes {
        println!("FOLLOW write {id:?} at {at:.3} {op}: {:?}", returned.get(id));
    }
    for (at, node, id) in refused {
        println!(
            "FOLLOW refused at {at:.3} by node {node}: {id:?} {:?}, sent {:?}, returned {:?}",
            ops.get(&id),
            sends.get(&id),
            returned.get(&id)
        );
    }
}

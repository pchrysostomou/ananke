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

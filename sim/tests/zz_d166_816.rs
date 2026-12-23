//! A probe, never committed: what reached node 5 about range 3 around the answer of seed 816 of the
//! membership scenario on the node, and what node 5 did.

use std::collections::BTreeMap;

use ananke_env::TraceEvent;
use ananke_raft::core::Variants;
use ananke_raft::message::Message;
use ananke_sim::membership;
use ananke_sim::raft::{self, Cluster};

#[test]
fn seed_816() {
    let report = membership::run_on(Cluster::Node, 816, Variants::default());
    println!("SEED check {:?}", report.check());
    let (asker, range) = (5_u64, 3_u64);
    let mut frames: BTreeMap<u64, String> = BTreeMap::new();
    for record in &report.records {
        let at = record.at.duration_since(ananke_env::Instant::ZERO).as_secs_f64();
        let node = record.node.map(|n| u64::from(n.get())).unwrap_or(0);
        if let TraceEvent::MessageSent { id, to, payload, .. } = &record.event
            && *to == raft::server_addr(asker)
            && !ananke_shard::client::is_ranged(payload)
        {
            let of: Vec<String> = raft::messages_of(payload)
                .into_iter()
                .filter(|(of, _)| *of == range)
                .map(|(_, message)| match message {
                    Message::AppendEntries { term, entries, commit, .. } => {
                        format!("AppendEntries(term {term:?}, {} entries, commit {commit})", entries.len())
                    }
                    Message::InstallSnapshot { term, last_index, .. } => format!("InstallSnapshot(term {term:?}, last {last_index})"),
                    other => format!("{other:?}").chars().take(40).collect(),
                })
                .collect();
            if !of.is_empty() {
                frames.insert(id.get(), format!("from {node}: {}", of.join(", ")));
            }
        }
        if !(3.60..4.40).contains(&at) {
            if let TraceEvent::RangeRemoved { range: of, .. } = &record.event && *of == range && node == asker {
                println!("SEED {at:.6} {:?}", record.event);
            }
            if let TraceEvent::RaftChangeAccepted { range: of, .. } = &record.event && *of == range {
                println!("SEED {at:.6} node {node} {:?}", record.event);
            }
            continue;
        }
        match &record.event {
            TraceEvent::MessageDelivered { id, .. } => {
                if let Some(what) = frames.get(&id.get()) {
                    println!("SEED {at:.6} delivered to node 5 {what}");
                }
            }
            other => {
                let text = format!("{other:?}");
                let ours = node == asker
                    && !text.starts_with("Task") && !text.starts_with("Message") && !text.starts_with("TimeAdvanced")
                    && (text.contains(&format!("range: {range},")) || text.contains(&format!("range: {range} ")) || !text.contains("range: "));
                let theirs = matches!(other,
                    TraceEvent::RaftChangeAccepted { range: of, .. } | TraceEvent::RangeCollectionAnswered { range: of, .. }
                    | TraceEvent::RangeCollectionRefused { range: of, .. } | TraceEvent::RaftLearnerRound { range: of, .. }
                    | TraceEvent::RaftLeader { range: of, .. } if *of == range);
                if ours || theirs {
                    println!("SEED {at:.6} node {node} {}", text.chars().take(240).collect::<String>());
                }
            }
        }
    }
}

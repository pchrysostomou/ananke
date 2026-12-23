//! Temporary, never committed: the collectors' traffic of a pinned seed, to compare two trees.
use std::hash::{DefaultHasher, Hash, Hasher};

use ananke_env::TraceEvent;
use ananke_raft::core::Variant;
use ananke_raft::types::ServerId;
use ananke_shard::client::RangedResponse;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::meta_client;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft;

#[test]
fn zz_collectors() {
    for seed in [8, 204] {
        let report = raft::run_on_the_node(
            seed,
            Variant::SharedSnapshotDir,
            NodeVariants::correct(),
            RangeVariants::correct(),
        );
        println!("seed {seed}: {} records, heal {:?}", report.records.len(), report.last_heal);
        let mut hash = DefaultHasher::new();
        let mut shown = 0;
        for (at, record) in report.records.iter().enumerate() {
            let line = match &record.event {
                TraceEvent::MessageSent { to, payload, .. } if payload.first() == Some(&0x52) => {
                    Some(format!("collector's read to {to}, {} bytes", payload.len()))
                }
                TraceEvent::MessageSent { to, payload, .. } => {
                    RangedResponse::decode(payload.clone()).ok().and_then(|answered| {
                        (1..=5)
                            .any(|n| {
                                answered.response.client == meta_client(ServerId(n)) ^ (1 << 61)
                            })
                            .then(|| {
                                let mut said = format!("{:?}", answered.response.reply);
                                said.truncate(60);
                                format!("answer for range {:?} to {to}: {said}", answered.range)
                            })
                    })
                }
                TraceEvent::RangeDescriptorRead { server, range, .. } => {
                    Some(format!("server {server} reads range {range}'s descriptor"))
                }
                TraceEvent::RangeRemoved { range, .. } => Some(format!("range {range} removed")),
                _ => None,
            };
            let before = hash.finish();
            format!("{record:?}").hash(&mut hash);
            if let Some(line) = line
                && shown < 40
            {
                shown += 1;
                println!(
                    "  {at} {:?} node {:?}: {line}; the trace before it {before:016x}",
                    record.at,
                    record.node.map(|n| n.get())
                );
            }
        }
        println!("  whole trace {:016x}", hash.finish());
    }
}

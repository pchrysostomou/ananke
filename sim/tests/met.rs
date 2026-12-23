//! Temporary, never committed: what the job behind a split does whose right half has its parent's
//! own id, on seed 18 of the sharded sweep under `IdBlockResumed`.
use ananke_env::TraceEvent;
use ananke_raft::core::Variants;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::shard;

#[test]
fn seed_18_with_a_block_resumed() {
    let on = RangeVariants::of(&[RangeVariant::IdBlockResumed]);
    for (name, node) in [
        ("correct", NodeVariants::correct()),
        ("as before D-220", NodeVariants::of(&[NodeVariant::JobsRunInsideTheSwitch])),
    ] {
        let report = shard::run_with(18, shard::Schedule::draw(18), Variants::default(), node, on);
        println!("RUN {name}: {} records; check: {:?}", report.records().len(), report.check().err().map(|e| format!("{e:?}").chars().take(900).collect::<String>()));
        for record in report.records() {
            let ms = |at: ananke_env::Instant| at.as_nanos() as f64 / 1e6;
            let at = ms(record.at);
            if !(6_700.0..7_100.0).contains(&at) {
                continue;
            }
            let shown = match &record.event {
                TraceEvent::RaftApply { range: 27, .. }
                | TraceEvent::RangeSplit { range: 27, .. }
                | TraceEvent::RangeCreated { range: 27, .. }
                | TraceEvent::RaftCommit { range: 27, .. }
                | TraceEvent::RaftServerFailed { .. }
                | TraceEvent::RaftSwitchWaited { .. }
                | TraceEvent::RaftSnapshot { range: 27, .. } => true,
                _ => false,
            };
            if shown {
                println!("  {name} node {:?} {:.3} {at:.3} {}", record.node.map(|n| n.get()), ms(record.decided), format!("{:?}", record.event).chars().take(230).collect::<String>());
            }
        }
    }
}

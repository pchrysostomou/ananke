//! Temporary, never committed: what leader 1 and server 2 of seed 680 do around the takes of index
//! 117, under a shared snapshot directory, on the tree as it stands.
use ananke_env::{Instant, TraceEvent};
use ananke_raft::core::Variant;
use ananke_sim::raft;

#[test]
fn a_680() {
    let report = raft::run(680, Variant::SharedSnapshotDir);
    println!("G retakes {:?}", report.retakes_under_streams());
    for take in report.snapshot_takes() {
        if (110..=125).contains(&take.index) {
            println!("G take {take:?}");
        }
    }
    let (from, until) = (Instant::from_nanos(5_850_000_000), Instant::from_nanos(6_130_000_000));
    let mut last = String::new();
    for r in report.records.iter().filter(|r| r.at >= from && r.at <= until) {
        let line = match &r.event {
            TraceEvent::MessageSent { from, to, payload, .. } if payload.len() > 60 && !format!("{from}{to}").contains("10.0.1.") => {
                format!("sent {from} {to} kind {} len {}", payload[0], payload.len())
            }
            event => {
                let text = format!("{event:?}");
                if text.contains("Snap") || text.contains("snap-") || text.contains("Refused") || text.contains("Quorum") {
                    text.chars().take(190).collect()
                } else {
                    continue;
                }
            }
        };
        if line != last {
            println!("G {:?} {:?} {line}", r.at, r.node);
            last = line;
        }
    }
}

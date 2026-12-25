//! Never committed: MARK-revQ: how evenly the re-seed runs from the cut to its last install.
use std::collections::{BTreeMap, BTreeSet};

use ananke_env::{Instant, TraceEvent};
use ananke_raft::core::Variant;
use ananke_raft::message::{Frame, Message, SnapshotStatus};
mod trial { pub fn starts() {} }
use ananke_sim::quorum::{self, Disk, HOLD, Half};
use ananke_sim::raft::server_of;

fn ms(at: Instant, from: Instant) -> f64 { (at.as_nanos() as f64 - from.as_nanos() as f64) / 1e6 }

/// Old fails, new fails, milliseconds a chunk, the longest silence between two answers of the stream, chunks.
fn row(seed: u64) -> (bool, bool, f64, f64, usize, u64) {
    trial::starts();
    let mut report = quorum::run_on(seed, Variant::Correct, Half::Open, Disk::Instant);
    let new = report.check().is_err();
    let (cut, heal) = report.cut.expect("cut");
    let cast = report.cast.expect("cast");
    report.cut = Some((cut, cut + HOLD));
    let h = report.hold().expect("hold");
    let old = h.commit_after_install.is_none() || h.quorum_lost.as_ref().is_some_and(|(at, _)| h.commit_after_install.is_none_or(|c| *at < c));
    report.cut = Some((cut, heal));
    let hold = report.hold().expect("hold");
    let end = hold.commit_after_install.unwrap_or(heal);
    let (mut sent, mut seen, mut last, mut gap, mut n) = (BTreeMap::new(), BTreeSet::new(), cut, 0f64, 0usize);
    for r in &report.records {
        match &r.event {
            TraceEvent::MessageSent { id, from, to, payload } if server_of(*from) == Some(cast.refused) && server_of(*to) == Some(cast.leader) => {
                if let Ok(frame) = Frame::decode(payload.clone())
                    && let Message::InstallSnapshotResponse { status, last_index, file, offset, .. } = frame.message
                    && matches!(status, SnapshotStatus::More | SnapshotStatus::Installed) {
                    sent.insert(*id, (last_index, file, offset, status == SnapshotStatus::Installed));
                }
            }
            TraceEvent::MessageDelivered { id, .. } if r.at > cut && r.at <= end => {
                if let Some(key) = sent.get(id) && seen.insert(key.clone()) {
                    gap = gap.max(ms(r.at, last)); last = r.at; n += 1;
                }
            }
            _ => {}
        }
    }
    (old, new, if n == 0 { 9999.0 } else { ms(last, cut) / n as f64 }, gap, n, seed)
}

#[test]
fn slowest() {
    for seed in [38_787, 17_786, 28_948, 19_979, 2_306, 0] {
        let r = row(seed);
        println!("H|{seed}|old {}|new {}|a chunk {:.2} ms|silence {:.1} ms|{} answers", r.0, r.1, r.2, r.3, r.4);
    }
}

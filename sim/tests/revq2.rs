//! Never committed: MARK-revQ: how evenly the re-seed runs from the cut to its last install.
use std::collections::{BTreeMap, BTreeSet};

use ananke_env::{Instant, TraceEvent};
use ananke_raft::core::Variant;
use ananke_raft::message::{Frame, Message, SnapshotStatus};
use ananke_raft::trial;
use ananke_sim::quorum::{self, Disk, HOLD, Half};
use ananke_sim::raft::server_of;
use ananke_sim::sweep;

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
fn even() {
    let mut worst = (0f64, 0f64);
    for (plant, count) in [((0, 0), 10_000), ((21, 200), 1_000), ((21, 300), 1_000), ((21, 500), 1_000), ((22, 50), 1_000), ((22, 80), 1_000), ((23, 5), 1_000), ((23, 10), 1_000), ((24, 1), 1_000), ((24, 2), 1_000), ((25, 60), 1_000), ((26, 60), 1_000)] {
        trial::set(plant.0, plant.1);
        let rows = sweep(count, row);
        let show = |f: &dyn Fn(&(bool, bool, f64, f64, usize, u64)) -> f64| {
            let mut v: Vec<f64> = rows.iter().map(f).collect(); v.sort_by(f64::total_cmp);
            format!("{:.1} {:.1} {:.1} {:.1}", v[v.len() / 2], v[v.len() * 99 / 100], v[v.len() * 999 / 1000], v[v.len() - 1])
        };
        if plant.0 == 0 { worst = rows.iter().fold(worst, |w, r| (w.0.max(r.2), w.1.max(r.3))); }
        let n = |f: &dyn Fn(&(bool, bool, f64, f64, usize, u64)) -> bool| rows.iter().filter(|r| f(r)).count();
        println!("G|{}:{}|{count}|old {}|new {}|a chunk: {}|silence: {}|chunks: {}|over the correct server's worst: a chunk {}, silence {}, either or new {}", plant.0, plant.1,
            n(&|r| r.0), n(&|r| r.1), show(&|r| r.2), show(&|r| r.3), show(&|r| r.4 as f64),
            n(&|r| r.2 > worst.0), n(&|r| r.3 > worst.1), n(&|r| r.1 || r.2 > worst.0 || r.3 > worst.1));
    }
}

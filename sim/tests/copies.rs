//! Never committed: how many chunk frames the correct leader sends for how many chunks.
use std::collections::{BTreeMap, BTreeSet};
use ananke_env::TraceEvent;
use ananke_raft::core::Variant;
use ananke_raft::message::{Frame, Message, SnapshotStatus};
use ananke_raft::trial;
use ananke_sim::quorum::{self, Disk, Half};
use ananke_sim::raft::server_of;
use ananke_sim::sweep;

#[test]
fn copies() {
    let rows = sweep(100, |seed| {
        trial::starts();
        let report = quorum::run_on(seed, Variant::Correct, Half::Open, Disk::Instant);
        let cast = report.cast.expect("cast");
        // by snapshot: frames sent, different chunks, answers sent; and the most frames sent for one chunk
        let mut by: BTreeMap<u64, (u64, BTreeMap<(Vec<u8>, u64), u64>, u64)> = BTreeMap::new();
        let mut all = 0u64;
        for r in &report.records {
            if let TraceEvent::MessageSent { from, to, payload, .. } = &r.event {
                all += 1;
                if (server_of(*from), server_of(*to)) != (Some(cast.leader), Some(cast.refused)) && (server_of(*from), server_of(*to)) != (Some(cast.refused), Some(cast.leader)) { continue; }
                match Frame::decode(payload.clone()).map(|f| f.message) {
                    Ok(Message::InstallSnapshot { last_index, file, offset, .. }) => {
                        let e = by.entry(last_index).or_default();
                        e.0 += 1;
                        *e.1.entry((file.to_vec(), offset)).or_default() += 1;
                    }
                    Ok(Message::InstallSnapshotResponse { last_index, status: SnapshotStatus::More, .. }) => by.entry(last_index).or_default().2 += 1,
                    _ => {}
                }
            }
        }
        (seed, all, by.into_iter().map(|(i, (n, d, a))| (i, n, d.len() as u64, d.values().copied().max().unwrap_or(0), a)).collect::<Vec<_>>())
    });
    let mut done = BTreeSet::new();
    let (mut sent, mut need, mut all) = (0, 0, 0);
    for (seed, messages, by) in &rows {
        all += messages;
        for (index, n, d, most, answers) in by {
            sent += n; need += d;
            if done.len() < 6 { println!("K|seed {seed}|snapshot at {index}|{n} frames for {d} chunks|most for one chunk {most}|{answers} answers"); }
            done.insert((*seed, *index));
        }
    }
    let mut ratio: Vec<(f64, u64, u64)> = rows.iter().flat_map(|(s, _, by)| by.iter().filter(|b| b.2 > 20).map(|b| (b.1 as f64 / b.2 as f64, *s, b.0))).collect();
    ratio.sort_by(|a, b| a.0.total_cmp(&b.0));
    println!("T|{} runs|{} snapshots|{sent} frames for {need} chunks|{all} messages of any kind|frames for a chunk: median {:.1}, largest {:?}", rows.len(), done.len(), ratio[ratio.len() / 2].0, &ratio[ratio.len() - 3..]);
}

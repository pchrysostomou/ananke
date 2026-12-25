//! Never committed: the reviewer's scenarios. Node 3 has lost its store and gets four ranges of
//! some size back, a few at once. `flap` cuts it off from node 1, which leads two of them, over and over.
use std::time::Duration;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::apply::Command;
use ananke_raft::message::{Message, SnapshotStatus};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use bytes::Bytes;

use super::placeholder::{DISK, Run};
use super::{FIRST_RANGE, NODES, RANGES};
use crate::raft::{messages_of, server_addr};

const FED: u64 = 3;

#[derive(Clone, Copy, Debug)]
pub struct Shape {
    pub cap: usize,
    pub chunk: usize,
    pub keys: usize,
    pub value: usize,
    pub sst: u64,
    pub disk: (u64, u64),
    /// For so long the way to node 1 is there, and for so long it is not.
    pub flap: Option<(u64, u64)>,
    pub watched: u64,
}

/// What node 3 was sent and said, and when its ranges were back.
#[derive(Default)]
struct Seen {
    back: Vec<(u64, u128)>,
    passed: usize,
    gave_up: usize,
    restarts: usize,
    waits: usize,
    chunks: usize,
    bytes: usize,
    silence: u128,
    last: Option<ananke_env::Instant>,
}

impl Seen {
    fn read(&mut self, records: &[TraceRecord], began: ananke_env::Instant) {
        for record in records {
            match &record.event {
                TraceEvent::RaftSnapshot { server: FED, range, taken: false, .. } => {
                    if *range >= FIRST_RANGE && self.back.iter().all(|(of, _)| of != range) {
                        let after = record.at.duration_since(began).as_millis();
                        self.back.push((*range, after));
                    }
                }
                TraceEvent::RaftSnapshotSlotPassed { server: FED, .. } => self.passed += 1,
                TraceEvent::RaftSnapshotGaveUp { to: FED, .. } => self.gave_up += 1,
                TraceEvent::MessageSent { from, to, payload, .. } => {
                    if *to == server_addr(FED) {
                        for (_, message) in messages_of(payload) {
                            if let Message::InstallSnapshot { data, .. } = message {
                                self.chunks += 1;
                                self.bytes += data.len();
                            }
                        }
                    } else if *from == server_addr(FED) {
                        for (_, message) in messages_of(payload) {
                            let Message::InstallSnapshotResponse { status, .. } = message else {
                                continue;
                            };
                            self.restarts += usize::from(status == SnapshotStatus::Restart);
                            self.waits += usize::from(status == SnapshotStatus::Waiting);
                            if let Some(last) = self.last {
                                let quiet = record.at.duration_since(last).as_millis();
                                self.silence = self.silence.max(quiet);
                            }
                            self.last = Some(record.at);
                        }
                    }
                }
                _ => {}
            }
        }
    }
}

pub fn recover(seed: u64, node: NodeVariants, shape: &Shape) -> Result<String, String> {
    DISK.set(Some(shape.disk));
    let run = Run::of(seed, NODES, |config| {
        config.range_variants = RangeVariants::correct();
        config.raft.snapshot_chunk = shape.chunk;
        config.engine.sst_bytes = shape.sst;
    });
    DISK.set(None);
    let mut run = run?;
    let users: Vec<u64> = (FIRST_RANGE..FIRST_RANGE + RANGES).collect();
    for (i, &range) in users.iter().enumerate() {
        run.write(range, 2)?;
        for k in 0..shape.keys {
            let key = Bytes::from(format!("k{}-{k:03}", i * 2));
            let letter = b'a' + u8::try_from(k % 23).expect("small");
            let value = Bytes::from(vec![letter; shape.value]);
            run.done(range, Command::Put { key, value })?;
        }
        run.lead(range, if i < 2 { 1 } else { 2 }, [1, 2, 3])?;
    }
    run.crash(FED);
    let (one, two, fed) = (run.node(1), run.node(2), run.node(FED));
    run.sim().run_for(Duration::from_millis(300));
    let mut read = run.restart(FED, true, |config| {
        config.node = node;
        config.snapshot_cap = shape.cap;
    });
    let began = run.sim().now();
    let mut seen = Seen::default();
    if shape.flap.is_some() {
        // Node 1's two streams have the slots first.
        run.sim().partition(&[fed], &[two]);
        run.sim().run_for(Duration::from_millis(400));
        run.sim().heal();
    }
    let slice = Duration::from_millis(50);
    while run.sim().now().duration_since(began) < Duration::from_millis(shape.watched) {
        if let Some((up, down)) = shape.flap {
            run.sim().run_for(Duration::from_millis(up));
            run.sim().partition(&[fed], &[one]);
            run.sim().run_for(Duration::from_millis(down));
            run.sim().heal();
        } else {
            run.sim().run_for(slice);
        }
        let records = run.sim().trace_from(read);
        read += records.len();
        seen.read(&records, began);
        if seen.back.len() == users.len() {
            break;
        }
    }
    let back: Vec<String> = seen.back.iter().map(|(range, at)| format!("{}:{at}", range - FIRST_RANGE)).collect();
    Ok(format!(
        "back [{}] passed {} gave_up {} restarts {} waits {} chunks {} bytes {} silence {}",
        back.join(" "),
        seen.passed,
        seen.gave_up,
        seen.restarts,
        seen.waits,
        seen.chunks,
        seen.bytes,
        seen.silence,
    ))
}

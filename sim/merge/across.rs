//! **Cut off across the merge** (SHARD.md §6, Q27). The server that leads neither range has applied the
//! freeze of the right one, and is cut off as the left one's leader proposes the merge. The two others apply
//! it, take writes on both halves, and cut the left range's log behind it. So that server gets a snapshot of
//! the merged range when it is back. It holds its own replica of the right range still, which no log ever
//! takes in: the snapshot ends it. Then the server gets the lead and is asked for a key of each half that was
//! written while it was away.
// D-NNN

use std::collections::BTreeSet;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{ClientOp, ClientResult, MergeEnd, RangeRemovedCause, RangeState, TraceEvent};
use ananke_raft::apply::user_key;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::ServerConfig;
use bytes::Bytes;

use super::coordinated::WAIT;
use super::{FAULTS, LEFT, Pair, RIGHT, Report};
use crate::raft::Scripted;
use crate::ranges::{NODES, fixture};

/// A key of each half, which one client writes while the server is away, and nobody else at any time.
pub const KEYS: [&str; 2] = ["k0-across", "k2-across"];
/// Their value.
pub const VALUE: &str = "behind the merge";
/// The first of the clients that write them, and the first of those that read them. Each key has ten, a
/// step of ten apart, and an address has room for 255.
const WRITER: u64 = 8;
const READER: u64 = 108;
/// A leader takes a snapshot, and cuts its log there, once it has outgrown the last one by so many entries.
const THRESHOLD: u64 = 16;

/// What a run left.
pub struct Across {
    /// The run.
    pub run: Report,
    /// The server that was cut off.
    pub server: u64,
    /// Whether it held the right range frozen, and not merged, when it was back.
    pub held_frozen: bool,
    /// Why the right range left it, each time that it did.
    pub causes: Vec<RangeRemovedCause>,
    /// How long it took from the end of the cut until the right range had left it.
    pub took: Duration,
    /// What the readers got of [`KEYS`]. `None` where there was no answer.
    pub read: [Option<Option<Bytes>>; 2],
    /// Whether the server that was cut off answered each.
    pub answered: [bool; 2],
}

/// One run on nodes with `variants`.
#[must_use]
pub fn across(seed: u64, variants: RangeVariants) -> Across {
    let config = |node| {
        let mut config = ServerConfig {
            merge_wait: Some(WAIT),
            range_variants: variants,
            ..fixture::config(node)
        };
        config.raft.snapshot_threshold = THRESHOLD;
        config
    };
    let mut pair = Pair::of(seed, FAULTS, 1..=NODES, config);
    pair.clients_work();
    pair.run_for(Duration::from_millis(300));
    // An attempt can be given up, where the network loses too much. Then the operator asks again.
    loop {
        let from = pair.cluster.sim.trace_len();
        pair.asks();
        let end = pair.until(from, "the end of the attempt", |record| {
            match record.event {
                TraceEvent::RangeMergeProposed {
                    range: LEFT, end, ..
                } => Some(end),
                _ => None,
            }
        });
        if end == MergeEnd::Merge {
            break;
        }
        pair.run_for(Duration::from_secs(1));
    }
    let server = pair.one_is_down();
    let node = Some(pair.cluster.node(server).0);
    let merge = pair.until(0, "the merge", |record| match record.event {
        TraceEvent::RangeMerged {
            range: LEFT, index, ..
        } => Some(index),
        _ => None,
    });
    let key = |key: &str| Bytes::copy_from_slice(key.as_bytes());
    // The writer knows the ranges as they were before the merge. A write that a server without the right
    // range refuses is given up (SHARD.md §3), and a read goes on to the range that has the key. So the
    // writer reads first.
    for (n, one) in (WRITER..).zip(KEYS) {
        let read = Scripted::op(ClientOp::Get { key: key(one) });
        let write = Scripted::op(ClientOp::Put {
            key: key(one),
            value: Bytes::from_static(VALUE.as_bytes()),
        });
        pair.scripted(n, &[read, write]);
    }
    // Each of the two cuts its log behind the entry and the next one, so that none leads the server to the
    // merge, whoever leads when it is back.
    let mut whole: BTreeSet<u64> = (1..=NODES).filter(|other| *other != server).collect();
    pair.until(0, "the cut of both logs behind the merge", |record| {
        if let TraceEvent::RaftCompacted {
            server,
            range: LEFT,
            through,
        } = record.event
            && through > merge + 1
        {
            whole.remove(&server);
        }
        whole.is_empty().then_some(())
    });
    let own = |record: &TraceRecord| record.node == node;
    let left = |record: &TraceRecord| match record.event {
        TraceEvent::RangeRemoved {
            range: RIGHT,
            cause,
            ..
        } if own(record) => Some(cause),
        _ => None,
    };
    let records = pair.cluster.sim.trace_from(0);
    let mut stated = records.iter().rev().filter(|record| own(record));
    let stated = stated.find_map(|record| match &record.event {
        TraceEvent::RangeDescriptor {
            range: RIGHT,
            state,
            ..
        } => Some(state.clone()),
        _ => None,
    });
    let gone = records.iter().any(|record| left(record).is_some());
    let held_frozen = !gone && matches!(stated, Some(RangeState::Subsumed { .. }));
    let from = pair.cluster.sim.trace_len();
    let back = pair.cluster.sim.now();
    pair.cluster.sim.heal();
    pair.until(
        from,
        "the end of the right range on the server that was away",
        left,
    );
    let took = pair.cluster.sim.now() - back;
    pair.leads_next(server);
    let (mut read, mut answered) = ([None, None], [false, false]);
    for (at, one) in KEYS.into_iter().enumerate() {
        let get = Scripted {
            op: ClientOp::Get { key: key(one) },
            first: Some(server),
        };
        let from = pair.cluster.sim.trace_len();
        let reader = pair.scripted(READER + at as u64, &[get]);
        let answers = pair.cluster.sim.trace_from(from);
        read[at] = answers.iter().find_map(|record| match &record.event {
            TraceEvent::ClientReturn {
                client,
                result: ClientResult::Value(value),
                ..
            } if client >> 32 == reader => Some(value.clone()),
            _ => None,
        });
        answered[at] = answers.iter().any(|record| {
            matches!(&record.event, TraceEvent::RaftRead { server: by, range: LEFT, key: read, .. }
                if *by == server && (*read == key(one) || *read == user_key(one.as_bytes())))
        });
    }
    let run = pair.end();
    let causes = run.records.iter().filter_map(left).collect();
    Across {
        run,
        server,
        held_frozen,
        causes,
        took,
        read,
        answered,
    }
}

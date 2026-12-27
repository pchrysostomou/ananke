//! **Shape (c) of SHARD.md §10: the right range's leader does not hear that the left one has taken it in.** The
//! coordinator leads the left range on node 1, and node 2 leads the right one. As soon as node 1 has
//! committed the `Merge`, nothing comes from node 1 to node 2 any more. So node 2 keeps its frozen replica of the
//! right range, and its lease for as long as that one lasts: once node 3 has applied the `Merge` it has none of
//! that range either, and nobody renews the lease. Meanwhile the left range serves the right one's keys.
//!
//! From the freeze on four clients that know only the right range read one key of it from node 2, one read after
//! the other. Once node 1 has taken the range in, a fifth writes that key through the left range. A client that is
//! refused waits and turns to another server, so those four hardly ever ask node 2 again by then. So four more
//! begin once the first write has returned, and they know only the right range too. A replica that serves although
//! it is frozen answers them, and with a value that the left range has overwritten.
// D-271

use std::ops::Range;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{ClientOp, ClientResult, MergeEnd, TraceEvent};
use ananke_shard::client::Cache;
use ananke_shard::range_variant::RangeVariants;
use bytes::Bytes;

use super::coordinated::{At, STUCK, WAIT, takes};
use super::placed::OWNER;
use super::{FINE, LEFT, Pair, RIGHT, Report};
use crate::raft::{self, Scripted};
use crate::split::watch;

/// The key of the right range that all nine use, which the run's own clients use too.
const KEY: &str = "k2";
/// The four that read it from the right range's leader from the freeze on, the one that writes it through the left
/// range, and the four that read it from the right range's leader once that range has it.
const READERS: Range<u64> = 11..15;
const WRITER: u64 = 21;
const LATER: Range<u64> = 31..35;
/// How many operations each has at most.
const OPERATIONS: usize = 60;
/// How long node 2 hears nothing from node 1: longer than a lease.
const HOLD: Duration = Duration::from_millis(300);

/// What a run left.
pub struct Unaware {
    /// The run.
    pub run: Report,
    /// How many requests for the key node 2 refused with its frozen replica of the right range, of those that
    /// began after the first write through the left range had returned.
    pub refused: usize,
    /// How many reads of that range node 2 answered after node 1 had merged.
    pub answered: usize,
    /// How many of these after the first write through the left range had returned.
    pub late: usize,
}

/// The clients `numbers` begin to read [`KEY`]. They know the ranges as they were at the start, and ask the right
/// range's leader first.
fn begin_to_read(pair: &mut Pair, numbers: Range<u64>) {
    let get = Scripted {
        op: ClientOp::Get {
            key: Bytes::from_static(KEY.as_bytes()),
        },
        first: Some(OWNER),
    };
    for n in numbers {
        let at = pair.cluster.sim.add_node();
        let cache = Cache::seeded(&raft::node_descriptors());
        pair.client(at, n, cache, Some(vec![get.clone(); OPERATIONS]));
    }
}

/// Whether `event` says that a write of [`WRITER`] took effect and has returned.
fn has_written(event: &TraceEvent) -> bool {
    matches!(event, TraceEvent::ClientReturn { client, result: ClientResult::Done, .. } if client >> 32 == WRITER)
}

/// One run on nodes with `variants`.
#[must_use]
pub fn unaware(seed: u64, variants: RangeVariants) -> Unaware {
    let mut pair = Pair::placed(seed, variants, 1, |_| WAIT);
    let [one, two, _] = pair.three();
    // A leader has no lease before it trusts the others' clocks. A frozen one that answers all the same needs the
    // lease once node 1 has merged, since it asks the others in vain then.
    let placed = pair.cluster.sim.trace_len();
    pair.until(placed, "a read by the right range's lease", |record| {
        matches!(
            record.event,
            TraceEvent::RaftRead {
                server: OWNER,
                range: RIGHT,
                lease: true,
                ..
            }
        )
        .then_some(())
    });
    let from = pair.cluster.sim.trace_len();
    let begun = pair.asks();
    pair.until(from, "the freeze at the right range's leader", |record| {
        (record.node == Some(two) && takes(At::Frozen, &record.event, begun)).then_some(())
    });
    begin_to_read(&mut pair, READERS);
    let entry = pair.until(from, "the proposal of the merge", |record| {
        match record.event {
            TraceEvent::RangeMergeProposed {
                begun: of,
                end: MergeEnd::Merge,
                index,
                ..
            } if of == begun => Some(index),
            _ => None,
        }
    });
    let committed = watch(&mut pair.cluster.sim, from, STUCK, FINE, |record| {
        matches!(record.event, TraceEvent::RaftCommit { range: LEFT, index, .. }
            if record.node == Some(one) && index >= entry)
        .then_some(())
    });
    if committed.is_none() {
        pair.give_up("the coordinator did not commit the merge");
    }
    pair.cluster.sim.block(one, two);
    let merges = |record: &TraceRecord| {
        record.node == Some(one) && matches!(record.event, TraceEvent::RangeMerged { .. })
    };
    pair.until(from, "the merge on the coordinator's node", |record| {
        merges(record).then_some(())
    });
    let puts = (0..OPERATIONS).map(|n| Scripted {
        op: ClientOp::Put {
            key: Bytes::from_static(KEY.as_bytes()),
            value: Bytes::from(format!("through the left range {n}")),
        },
        first: Some(1),
    });
    let cache = Cache::seeded(&[pair.descriptor(LEFT)]);
    let at = pair.cluster.sim.add_node();
    pair.client(at, WRITER, cache, Some(puts.collect()));
    pair.until(from, "the first write through the left range", |record| {
        has_written(&record.event).then_some(())
    });
    begin_to_read(&mut pair, LATER);
    pair.run_for(HOLD);
    pair.cluster.sim.heal();
    pair.freed(from, begun, 3);
    pair.run_for(Duration::from_secs(1));
    let run = pair.end();
    let (mut merged, mut written) = (false, false);
    let (mut refused, mut answered, mut late) = (0, 0, 0);
    for record in &run.records {
        merged |= merges(record);
        written |= has_written(&record.event);
        if record.node != Some(two) {
            continue;
        }
        match record.event {
            // Only a node that has a replica of the range refuses in this way.
            TraceEvent::RangeMismatchSent {
                range: RIGHT,
                client,
                ..
            } => refused += usize::from(LATER.contains(&(client >> 32))),
            TraceEvent::RaftRead { range: RIGHT, .. } => {
                answered += usize::from(merged);
                late += usize::from(written);
            }
            _ => {}
        }
    }
    Unaware {
        run,
        refused,
        answered,
        late,
    }
}

//! **Shape (c) of SHARD.md §10: the right range's leader does not hear that the left one has taken it in.** The
//! coordinator leads the left range on node 1, and node 2 leads the right one. As soon as node 1 has
//! committed the `Merge`, nothing comes from node 1 to node 2 any more. So node 2 keeps its frozen replica of the
//! right range, and its lease for as long as that one lasts: once node 3 has applied the `Merge` it has none of
//! that range either, and nobody renews the lease. Meanwhile the left range serves the right one's keys.
//!
//! From the freeze on four clients that know only the right range read one key of it from node 2, one read after
//! the other. Once node 1 has taken the range in, a fifth writes that key through the left range. A replica that
//! serves although it is frozen answers those reads, and with a value that the left range has overwritten.
// D-NNN

use std::time::Duration;

use ananke_env::{ClientOp, ClientResult, MergeEnd, TraceEvent};
use ananke_shard::client::Cache;
use ananke_shard::range_variant::RangeVariants;
use bytes::Bytes;

use super::coordinated::{At, STUCK, WAIT, takes};
use super::placed::OWNER;
use super::{FINE, LEFT, Pair, RIGHT, Report};
use crate::raft::{self, Scripted};
use crate::split::watch;

/// The key of the right range that all five use, which the run's own clients use too.
const KEY: &str = "k2";
/// The four that read it from the right range's leader, and the one that writes it through the left range.
const READERS: std::ops::Range<u64> = 11..15;
const WRITER: u64 = 21;
/// How many operations each has at most.
const OPERATIONS: usize = 60;
/// How long node 2 hears nothing from node 1: longer than a lease.
const HOLD: Duration = Duration::from_millis(300);

/// What a run left.
pub struct Unaware {
    /// The run.
    pub run: Report,
    /// How many requests of the readers node 2 refused while its replica of the right range was frozen.
    pub refused: usize,
    /// How many reads of that range node 2 answered after the first write through the left range had returned.
    pub late: usize,
}

/// One run on nodes with `variants`.
#[must_use]
pub fn unaware(seed: u64, variants: RangeVariants) -> Unaware {
    let mut pair = Pair::placed(seed, variants, 1, |_| WAIT);
    let [one, two, _] = pair.three();
    let from = pair.cluster.sim.trace_len();
    let begun = pair.asks();
    pair.until(from, "the freeze at the right range's leader", |record| {
        (record.node == Some(two) && takes(At::Frozen, &record.event, begun)).then_some(())
    });
    let key = || Bytes::from_static(KEY.as_bytes());
    let get = Scripted {
        op: ClientOp::Get { key: key() },
        first: Some(OWNER),
    };
    for n in READERS {
        let at = pair.cluster.sim.add_node();
        let cache = Cache::seeded(&raft::node_descriptors());
        pair.client(at, n, cache, Some(vec![get.clone(); OPERATIONS]));
    }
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
    pair.until(from, "the merge on the coordinator's node", |record| {
        (record.node == Some(one) && matches!(record.event, TraceEvent::RangeMerged { .. }))
            .then_some(())
    });
    let puts = (0..OPERATIONS).map(|n| Scripted {
        op: ClientOp::Put {
            key: key(),
            value: Bytes::from(format!("through the left range {n}")),
        },
        first: Some(1),
    });
    let cache = Cache::seeded(&[pair.descriptor(LEFT)]);
    let at = pair.cluster.sim.add_node();
    pair.client(at, WRITER, cache, Some(puts.collect()));
    pair.run_for(HOLD);
    pair.cluster.sim.heal();
    pair.freed(from, begun, 3);
    pair.run_for(Duration::from_secs(1));
    let run = pair.end();
    let (mut frozen, mut written, mut refused, mut late) = (false, false, 0, 0);
    for record in &run.records {
        match &record.event {
            TraceEvent::RangeSubsumed { range: RIGHT, .. } if record.node == Some(two) => {
                frozen = true;
            }
            TraceEvent::RangeRemoved { range: RIGHT, .. } if record.node == Some(two) => {
                frozen = false;
            }
            TraceEvent::RangeMismatchSent {
                range: RIGHT,
                client,
                ..
            } if record.node == Some(two) && READERS.contains(&(client >> 32)) => {
                refused += usize::from(frozen);
            }
            TraceEvent::ClientReturn { client, result, .. }
                if client >> 32 == WRITER && matches!(result, ClientResult::Done) =>
            {
                written = true;
            }
            TraceEvent::RaftRead { range: RIGHT, .. } if record.node == Some(two) => {
                late += usize::from(written);
            }
            _ => {}
        }
    }
    Unaware { run, refused, late }
}

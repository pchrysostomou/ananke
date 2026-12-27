//! A copy of a write that comes after its range was split and merged back (SHARD.md §3), in the
//! cluster of [`super`], whose nodes carry the merge out themselves.
//!
//! 1. A split takes the key out of [`LEFT`]. The writer still goes by the range as it was, so its put is
//!    refused there, and the network keeps a second copy of the request.
//! 2. The writer takes a new number and writes in the right half.
//! 3. An operator has [`LEFT`] take that half in again. A second client reads the key and puts a value
//!    of its own.
//! 4. The kept copy arrives, and a third client reads the key.
//!
//! The range holds the key then, and no record of the first request, which was refused at its receipt.
//! What keeps the write from a second effect is the fence alone
//! ([`ananke_shard::once::is_from_before`]). The network has no other fault.
// D-NNN

use std::collections::BTreeSet;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{ApplyEffect, ClientOp, Instant, TraceEvent};
use ananke_raft::apply::Command;
use ananke_shard::client::Cache;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::ServerConfig;
use bytes::Bytes;

use super::coordinated::WAIT;
use super::{AGAIN, FINE, LEFT, Pair, Report, SLICE, STEP, WRITER, WRITER_DRIFT};
use crate::raft::{self, Scripted};
use crate::ranges::fixture;
use crate::split::watch;

/// The key of the write, and of the split: the second one of [`LEFT`].
const MOVED: &str = "k1";

/// What the late copy did.
pub struct Late {
    /// The run.
    pub run: Report,
    /// How many entries of the writer's took effect, in any range.
    pub effects: usize,
    /// How many times the writer's first number was refused: before the copy arrived, and from then on.
    pub refused: (usize, usize),
    /// How long after the last node had taken the right half in the copy arrived.
    pub after: Duration,
    /// The generation that the copy names, and the one that the merge gave the range.
    pub generations: (u64, u64),
}

/// One run, on nodes with `variants`.
#[must_use]
pub fn late_copy(seed: u64, variants: RangeVariants) -> Late {
    let mut pair = Pair::on(seed, 0.0, |node| ServerConfig {
        merge_wait: Some(WAIT),
        range_variants: variants,
        ..fixture::config(node)
    });
    let leader = raft::leader_of_range(&pair.cluster.sim, LEFT);
    let server = pair.cluster.node(leader).0;
    let key = || Bytes::from_static(MOVED.as_bytes());
    let split = Command::Split {
        key: key(),
        right: 0,
    };
    let from = pair.cluster.sim.trace_len();
    let half = pair.takes_effect(LEFT, &split, |event| match event {
        TraceEvent::RangeSplit {
            range: LEFT, right, ..
        } => Some(*right),
        _ => None,
    });

    let leads = |record: &TraceRecord| {
        matches!(record.event, TraceEvent::RaftLeader { range, .. } if range == half).then_some(())
    };
    watch(&mut pair.cluster.sim, from, STEP, SLICE, leads).expect("the right half elects");

    // A client waits 60 ms on its clock for a write, and each of these needs more round trips than
    // that has room for.
    let writer = pair.cluster.sim.add_node_with_clock(0, WRITER_DRIFT);
    let others = pair.cluster.sim.add_node_with_clock(0, WRITER_DRIFT);
    let put = |value: &'static str| Scripted {
        op: ClientOp::Put {
            key: key(),
            value: Bytes::from_static(value.as_bytes()),
        },
        first: Some(leader),
    };
    let get = || Scripted::op(ClientOp::Get { key: key() });
    // The ranges as they were before the split.
    let cache = || Cache::seeded(&raft::node_descriptors());
    let from = pair.cluster.sim.trace_len();
    pair.client(writer, WRITER, cache(), Some(vec![put("w")]));
    let sim = &mut pair.cluster.sim;
    let sent = |record: &TraceRecord| {
        matches!(&record.event, TraceEvent::MessageSent { from, to, .. }
            if *from == raft::client_addr(WRITER) && *to == raft::server_addr(leader))
        .then_some(())
    };
    watch(sim, from, AGAIN, FINE, sent).expect("the writer sends its put");
    sim.run_for(FINE);
    assert_eq!(sim.copy_frames(writer, server), 1, "seed {seed}: no copy");
    pair.returns(1);

    let merge = Command::RequestMerge { right: half };
    pair.takes_effect(LEFT, &merge, |event| match event {
        TraceEvent::RangeMerged {
            range: LEFT, right, ..
        } if *right == half => Some(()),
        _ => None,
    });
    pair.client(others, 2, cache(), Some(vec![get(), put("v")]));
    pair.returns(3);
    assert_eq!(
        raft::leader_of_range(&pair.cluster.sim, LEFT),
        leader,
        "seed {seed}: the copy comes to a server that leads no more"
    );
    let from = pair.cluster.sim.trace_len();
    let released = pair.cluster.sim.release_frames(writer, server);
    assert_eq!(released, 1, "seed {seed}: no copy was kept");
    let arrived = |record: &TraceRecord| match &record.event {
        TraceEvent::MessageDelivered { from, to, .. }
            if *from == raft::client_addr(WRITER) && *to == raft::server_addr(leader) =>
        {
            Some(record.at)
        }
        _ => None,
    };
    let arrived = watch(&mut pair.cluster.sim, from, STEP, SLICE, arrived);
    let arrived = arrived.expect("the copy reaches the server");
    pair.run_for(Duration::from_millis(500));
    pair.client(others, 3, cache(), Some(vec![get()]));
    pair.returns(4);
    looked_at(pair.end(), arrived)
}

/// Reads the run, in which the copy reached the server at `arrived`.
fn looked_at(run: Report, arrived: Instant) -> Late {
    let mut first = None;
    let mut entries = BTreeSet::new();
    let mut effects = BTreeSet::new();
    let mut refused = (0, 0);
    let mut merged = None;
    let mut gave = None;
    for record in &run.records {
        match &record.event {
            TraceEvent::ClientSend {
                client,
                seq,
                generation,
                ..
            } if client >> 32 == WRITER => {
                first.get_or_insert((*client, *seq, *generation));
            }
            TraceEvent::RaftProposed {
                range,
                client,
                index,
                term,
                ..
            } if client >> 32 == WRITER => {
                entries.insert((*range, *index, *term));
            }
            TraceEvent::RaftApply {
                range,
                index,
                entry_term,
                effect: ApplyEffect::Applied,
                ..
            } if entries.contains(&(*range, *index, *entry_term)) => {
                effects.insert((*range, *index));
            }
            TraceEvent::RangeMismatchSent { client, seq, .. }
                if first.is_some_and(|(by, number, _)| (by, number) == (*client, *seq)) =>
            {
                if record.at < arrived {
                    refused.0 += 1;
                } else {
                    refused.1 += 1;
                }
            }
            TraceEvent::RangeMerged {
                range: LEFT, index, ..
            } => merged = Some((record.at, *index)),
            TraceEvent::RangeDescriptor {
                range: LEFT,
                applied,
                generation,
                ..
            } if merged.is_some_and(|(_, index)| index == *applied) => gave = Some(*generation),
            _ => {}
        }
    }
    let (_, _, named) = first.expect("the writer sent its put");
    let (merged, _) = merged.expect("the range took the right half in");
    Late {
        effects: effects.len(),
        refused,
        after: (arrived.checked_duration_since(merged)).expect("the copy came after the merge"),
        generations: (named, gave.expect("the merged range states its descriptor")),
        run,
    }
}

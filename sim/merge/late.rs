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
//!
//! [`late_copy_of_an_entry`] is the other half: the split is in the leader's log and not yet committed when the
//! first request comes, so its write gets an entry behind the split and is refused where that applies. The
//! leader remembers a write that it has proposed for as long as the entry stands in its log (D-249), and
//! answers no copy of it. Here either of the two keeps the write from a second effect, the record or the fence. A
//! leader that has failed since has no record any more.
// D-267, D-271

use std::collections::BTreeSet;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{ApplyEffect, ClientOp, Instant, NodeId, TraceEvent};
use ananke_raft::apply::Command;
use ananke_shard::client::Cache;
use ananke_shard::descriptor::RangeDescriptor;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::ServerConfig;
use bytes::Bytes;

use super::coordinated::{WAIT, leads};
use super::{AGAIN, FINE, LEFT, Pair, RIGHT, Report, SLICE, STEP, WRITER, WRITER_DRIFT};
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
    /// How many entries of the left range carried the first number before the copy arrived.
    pub proposed: usize,
}

/// The nodes of a run, with `variants` and without a client.
fn nodes(seed: u64, variants: RangeVariants) -> Pair {
    Pair::on(seed, 0.0, |node| ServerConfig {
        merge_wait: Some(WAIT),
        range_variants: variants,
        ..fixture::config(node)
    })
}

/// The split at [`MOVED`].
fn split() -> Command {
    Command::Split {
        key: Bytes::from_static(MOVED.as_bytes()),
        right: 0,
    }
}

/// One run, on nodes with `variants`.
#[must_use]
pub fn late_copy(seed: u64, variants: RangeVariants) -> Late {
    let mut pair = nodes(seed, variants);
    let leader = raft::leader_of_range(&pair.cluster.sim, LEFT);
    let split = split();
    let from = pair.cluster.sim.trace_len();
    let half = pair.takes_effect(LEFT, &split, |event| match event {
        TraceEvent::RangeSplit {
            range: LEFT, right, ..
        } => Some(*right),
        _ => None,
    });

    let elected = |record: &TraceRecord| leads(record, half);
    watch(&mut pair.cluster.sim, from, STEP, SLICE, elected).expect("the right half elects");
    let writer = pair.writes_once(leader);
    pair.copy_comes_back(writer, leader, half, false)
}

/// One run, on nodes with `variants`, in which the first request gets an entry behind the split's. If the leader is
/// to have `forgotten` it, it fails once the right half is back and leads again before the copy arrives.
#[must_use]
pub fn late_copy_of_an_entry(seed: u64, variants: RangeVariants, forgotten: bool) -> Late {
    let mut pair = nodes(seed, variants);
    let leader = raft::leader_of_range(&pair.cluster.sim, LEFT);
    let server = pair.cluster.node(leader).0;
    let from = pair.cluster.sim.trace_len();
    pair.send(LEFT, split());
    let proposed = |by_the_writer: bool| {
        move |record: &TraceRecord| {
            matches!(record.event, TraceEvent::RaftProposed { range: LEFT, client, .. }
                if (client >> 32 == WRITER) == by_the_writer)
            .then_some(())
        }
    };
    pair.finely(from, "the split's entry", proposed(false));
    // Nothing commits until the write has its entry too.
    for (other, _) in pair.cluster.nodes.clone() {
        if other != server {
            pair.cluster.sim.block(other, server);
        }
    }
    let writer = pair.writes_once(leader);
    pair.finely(from, "the write's entry", proposed(true));
    pair.cluster.sim.heal();
    let half = pair.until(from, "the split", |record| match record.event {
        TraceEvent::RangeSplit {
            range: LEFT, right, ..
        } => Some(right),
        _ => None,
    });
    pair.copy_comes_back(writer, leader, half, forgotten)
}

impl Pair {
    /// A client puts `w` at [`MOVED`]. It goes to the server `leader` and by the ranges as they were before the
    /// split, and the network keeps a copy of its first request. Returns the client's node.
    fn writes_once(&mut self, leader: u64) -> NodeId {
        let server = self.cluster.node(leader).0;
        // A client waits 60 ms on its clock for a write, and each of these needs more round trips than
        // that has room for.
        let writer = self.cluster.sim.add_node_with_clock(0, WRITER_DRIFT);
        let from = self.cluster.sim.trace_len();
        self.client(writer, WRITER, cache(), Some(vec![put("w", leader)]));
        let sent = |record: &TraceRecord| {
            matches!(&record.event, TraceEvent::MessageSent { from, to, .. }
                if *from == raft::client_addr(WRITER) && *to == raft::server_addr(leader))
            .then_some(())
        };
        let sim = &mut self.cluster.sim;
        watch(sim, from, AGAIN, FINE, sent).expect("the writer sends its put");
        sim.run_for(FINE);
        assert_eq!(sim.copy_frames(writer, server), 1, "no copy");
        writer
    }

    /// The writer ends in the right half, [`LEFT`] takes that in again, a second client writes, and the copy that
    /// `writer`'s node sent arrives at `leader`. Then a third client reads.
    fn copy_comes_back(mut self, writer: NodeId, leader: u64, half: u64, forgotten: bool) -> Late {
        let seed = self.cluster.sim.seed();
        let server = self.cluster.node(leader).0;
        self.returns(1);

        let merge = Command::RequestMerge { right: half };
        self.takes_effect(LEFT, &merge, |event| match event {
            TraceEvent::RangeMerged {
                range: LEFT, right, ..
            } if *right == half => Some(()),
            _ => None,
        });
        let others = self.cluster.sim.add_node_with_clock(0, WRITER_DRIFT);
        // These know of the merge. So a check that names a write from before it names the copy.
        let now: Vec<RangeDescriptor> = [LEFT, RIGHT].map(|range| self.descriptor(range)).to_vec();
        let known = || Cache::seeded(&now);
        self.client(others, 2, known(), Some(vec![get(), put("v", leader)]));
        self.returns(3);
        if forgotten {
            let crashed = self.cluster.sim.trace_len();
            self.cluster.sim.crash(server);
            self.until(crashed, "the left range's next leader", |record| {
                leads(record, LEFT)
            });
            self.start_again(leader);
            self.give_the_lead(LEFT, leader);
        }
        assert_eq!(
            raft::leader_of_range(&self.cluster.sim, LEFT),
            leader,
            "seed {seed}: the copy comes to a server that leads no more"
        );
        let from = self.cluster.sim.trace_len();
        let released = self.cluster.sim.release_frames(writer, server);
        assert_eq!(released, 1, "seed {seed}: no copy was kept");
        let arrived = |record: &TraceRecord| match &record.event {
            TraceEvent::MessageDelivered { from, to, .. }
                if *from == raft::client_addr(WRITER) && *to == raft::server_addr(leader) =>
            {
                Some(record.at)
            }
            _ => None,
        };
        let arrived = watch(&mut self.cluster.sim, from, STEP, SLICE, arrived);
        let arrived = arrived.expect("the copy reaches the server");
        self.run_for(Duration::from_millis(500));
        self.client(others, 3, known(), Some(vec![get()]));
        self.returns(4);
        looked_at(self.end(), arrived)
    }
}

/// A client's descriptors of the ranges as they were before the split.
fn cache() -> Cache {
    Cache::seeded(&raft::node_descriptors())
}

/// A client's put of `value` at [`MOVED`], which goes to the server `leader` first.
fn put(value: &'static str, leader: u64) -> Scripted {
    Scripted {
        op: ClientOp::Put {
            key: Bytes::from_static(MOVED.as_bytes()),
            value: Bytes::from_static(value.as_bytes()),
        },
        first: Some(leader),
    }
}

/// A client's read of it.
fn get() -> Scripted {
    Scripted::op(ClientOp::Get {
        key: Bytes::from_static(MOVED.as_bytes()),
    })
}

/// Reads the run, in which the copy reached the server at `arrived`.
fn looked_at(run: Report, arrived: Instant) -> Late {
    let mut first = None;
    let mut entries = BTreeSet::new();
    let mut effects = BTreeSet::new();
    let mut refused = (0, 0);
    let mut proposed = 0;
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
                seq,
                index,
                term,
                ..
            } if client >> 32 == WRITER => {
                entries.insert((*range, *index, *term));
                let of_the_first =
                    first.is_some_and(|(by, number, _)| (by, number) == (*client, *seq));
                proposed += usize::from(of_the_first && *range == LEFT && record.at < arrived);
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
        proposed,
        run,
    }
}

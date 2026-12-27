//! After a merge: a node that crashes at the entry `Merge`, and every node that starts again
//! (SHARD.md §6).
//!
//! The right range is one that the configuration names. A start makes such a range where the disk has
//! none, unless the node knows that it has left it.
//!
//! The coordinator proposes the entry, and nobody else can. So the crash is placed as in
//! [`crash`](super::crash), by a run of the same seed without one, but its steps count from the
//! begin of the attempt.
// D-267

use std::collections::BTreeSet;
use std::time::Duration;

use ananke_env::{ClientOp, NodeId, TraceEvent};

use super::crash::{Crash, Entry, Moment, Place};
use super::{LEFT, Pair, RIGHT, Report};
use crate::raft::leader_of_range;
use crate::ranges::NODES;
use crate::shard::meta_convergence_bound;

/// What a run left.
pub struct After {
    /// The run.
    pub run: Report,
    /// The node that crashed at the entry, and when. `None` where every node started again.
    pub crash: Option<(NodeId, Moment)>,
    /// How many records the trace had when the first node started again.
    pub again: usize,
}

/// A pair in which every key has an acknowledged write and an attempt has begun. The trace's length at
/// the request, and the attempt.
fn begun(seed: u64) -> (Pair, usize, u64) {
    let mut pair = Pair::merging(seed);
    pair.every_key(0, |op| matches!(op, ClientOp::Put { .. }));
    let from = pair.cluster.sim.trace_len();
    let begun = pair.asks();
    (pair, from, begun)
}

/// The scheduler's steps from here to `node`'s commit of the `Merge`, and to its record of it.
fn steps(pair: &mut Pair, node: NodeId) -> [u64; 2] {
    let limit = pair.cluster.sim.now() + super::STEP;
    let mut seen = pair.cluster.sim.trace_len();
    let (mut steps, mut commits) = (0, Vec::new());
    while pair.cluster.sim.now() < limit {
        pair.cluster.sim.run_steps(1);
        steps += 1;
        let fresh = pair.cluster.sim.trace_from(seen);
        seen += fresh.len();
        for record in fresh.iter().filter(|record| record.node == Some(node)) {
            match record.event {
                TraceEvent::RaftCommit {
                    range: LEFT, index, ..
                } => commits.push((index, steps)),
                TraceEvent::RangeMerged {
                    range: LEFT, index, ..
                } => {
                    let committed = commits.iter().find(|(up_to, _)| *up_to >= index);
                    let (_, committed) = committed.expect("a replica applies what it committed");
                    return [*committed, steps];
                }
                _ => {}
            }
        }
    }
    pair.give_up("the node took nothing in")
}

/// **A crash at the merge.** A node crashes once it has committed the entry, once the entry's batch is on
/// its disk and the trace has nothing of it, or once the trace has it. It starts again, and when every
/// node has the merged range it leads that range until every key was read.
///
/// # Panics
///
/// If one of these steps takes longer than an attempt may.
#[must_use]
pub fn crash_at_the_merge(seed: u64) -> After {
    // The draws of a crash at any entry: nine seeds have each moment at each place.
    let drawn = Crash::drawn(seed, Entry::Begin);
    let victim = |pair: &Pair| {
        let leads = [LEFT, RIGHT].map(|range| leader_of_range(&pair.cluster.sim, range));
        match drawn.place {
            Place::LeadsLeft => leads[0],
            Place::LeadsRight => leads[1],
            Place::Follows => (1..=NODES)
                .find(|id| !leads.contains(id))
                .expect("two leaders at most"),
        }
    };
    let (mut without, ..) = begun(seed);
    let node = without.cluster.node(victim(&without)).0;
    let [committed, recorded] = steps(&mut without, node);
    let crashes = match drawn.moment {
        Moment::Committed => committed,
        Moment::Synced => recorded - 1,
        Moment::Traced => recorded,
    };
    let (mut pair, from, _) = begun(seed);
    let victim = victim(&pair);
    let end = pair.descriptor(RIGHT).end;
    for _ in 0..crashes {
        pair.cluster.sim.run_steps(1);
    }
    pair.cluster.sim.crash(node);
    let crashed = pair.cluster.sim.now();
    pair.run_for(drawn.down);
    let again = pair.cluster.sim.trace_len();
    pair.start_again(victim);
    let mut merged = BTreeSet::new();
    pair.until(from, "the merged range on every node", |record| {
        if let TraceEvent::RangeDescriptor {
            range: LEFT,
            end: to,
            ..
        } = &record.event
            && *to == end
            && (record.node != Some(node) || record.at > crashed)
        {
            merged.insert(record.node);
        }
        (merged.len() as u64 == NODES).then_some(())
    });
    pair.give_the_lead(LEFT, victim);
    let led = pair.cluster.sim.trace_len();
    pair.every_key(led, |op| matches!(op, ClientOp::Get { .. }));
    // The leader that would have told the meta range can be the node that crashed.
    pair.run_for(meta_convergence_bound());
    After {
        run: pair.end(),
        crash: Some((node, drawn.moment)),
        again,
    }
}

/// **Every node starts again** once all of them have taken the right range in, one after the other. The
/// run goes on until every key was read.
#[must_use]
pub fn all_start_again(seed: u64) -> After {
    let (mut pair, from, begun) = begun(seed);
    pair.freed(from, begun, pair.cluster.nodes.len());
    let again = pair.cluster.sim.trace_len();
    pair.each_starts_again();
    let up = pair.cluster.sim.trace_len();
    pair.every_key(up, |op| matches!(op, ClientOp::Get { .. }));
    pair.run_for(Duration::from_secs(1));
    After {
        run: pair.end(),
        crash: None,
        again,
    }
}

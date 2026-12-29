//! **Shape (a) of SHARD.md §10: two neighbours whose voters are apart.** Four nodes. An operator moves the
//! right range's replica from node 3 to node 4 and asks for the merge. The two ranges have different voters
//! then, so the left one's leader refuses and says how both stand. The operator moves the replica back.
//! That leaves the right range two generations above the left one, for each move gives one. He asks again,
//! and the merge is completed.
//!
//! The network loses nothing here: the run is about who holds what, and the moves are the operator's own.
//! The clients work all the while.
// D-267

use std::time::Duration;

use ananke_env::{RangeState, RebalancePhase, TraceEvent};
use ananke_raft::apply::Command;
use ananke_raft::client::Reply;
use ananke_shard::descriptor::RangeDescriptor;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::ServerConfig;

use super::coordinated::{STUCK, WAIT};
use super::{AGAIN, LEFT, Pair, RIGHT, Report, SLICE};
use crate::raft;
use crate::ranges::fixture::{self, MoveResult};
use crate::ranges::{NODES, ROOT_RANGE};
use crate::shard::meta_convergence_bound;
use crate::split::watch;

/// The node that the right range's replica leaves and comes back to.
pub(super) const HOME: u64 = 3;
/// The node that holds it in between, and is no bootstrap node. In [`moved`](super::moved) it is the one that
/// takes a server's place.
pub(super) const AWAY: u64 = 4;

/// What a run left.
pub struct Apart {
    /// The run.
    pub run: Report,
    /// The left range and the right one as the refusal of the first request had them. `None` where that request
    /// began an attempt, which only a broken node lets it do.
    pub refused: Option<(RangeDescriptor, RangeDescriptor)>,
    /// The two generations when the merge was asked for the last time.
    pub generations: (u64, u64),
}

/// The two ranges on nodes with `variants`, the fourth among them, and the clients at work.
pub(super) fn on_four_nodes(seed: u64, variants: RangeVariants) -> Pair {
    let config = |node| ServerConfig {
        merge_wait: Some(WAIT),
        range_variants: variants,
        ..fixture::config(node)
    };
    let mut pair = Pair::of(seed, 0.0, 1..=AWAY, config);
    let address = raft::server_addr(AWAY);
    pair.cluster.call(ROOT_RANGE, fixture::add(AWAY, address));
    pair.clients_work();
    pair.run_for(Duration::from_millis(300));
    pair
}

/// One run on correct nodes in which the two ranges become one, and then a replica of that one moves away.
///
/// The leader takes a change of voters only from an asker who names the generation at which the range last
/// gained keys, or a later one (SHARD.md §6). So the operator is told that generation. Under the one that the
/// range had before the merge he would be answered `Changed` for ever, and the run would give up.
// D-280
#[must_use]
pub fn moved_after_the_merge(seed: u64) -> Report {
    let mut pair = on_four_nodes(seed, RangeVariants::correct());
    pair.merges_at_last();
    pair.moves(LEFT, HOME, AWAY);
    // Long enough for the meta range to name where the range is, and for the clients to write on it.
    pair.run_for(meta_convergence_bound() + Duration::from_millis(500));
    pair.end()
}

/// One run on nodes with `variants`.
#[must_use]
pub fn apart(seed: u64, variants: RangeVariants) -> Apart {
    let mut pair = on_four_nodes(seed, variants);
    pair.moves(RIGHT, HOME, AWAY);
    let from = pair.cluster.sim.trace_len();
    let refused = pair.asks_until_told(from);
    let mut generations = pair.generations();
    if refused.is_some() {
        pair.moves(RIGHT, AWAY, HOME);
        generations = pair.generations();
        pair.merges_at_last();
    } else {
        pair.until(from, "the first server that merges", |record| {
            matches!(record.event, TraceEvent::RangeMerged { .. }).then_some(())
        });
    }
    // Long enough for the meta range to name what the merge left, and for the clients to write on it.
    pair.run_for(meta_convergence_bound() + Duration::from_millis(500));
    Apart {
        run: pair.end(),
        refused,
        generations,
    }
}

impl Pair {
    fn generations(&self) -> (u64, u64) {
        (
            self.descriptor(LEFT).generation,
            self.descriptor(RIGHT).generation,
        )
    }

    /// The operator moves `range`'s replica from `from` to `to`. A replica that leads is not moved, so its
    /// range gets another leader first. While `to` still holds what an earlier move left there the
    /// operator is told so, and tries again, as he does where nobody answers him.
    pub(super) fn moves(&mut self, range: u64, from: u64, to: u64) {
        let limit = self.cluster.sim.now() + STUCK;
        while self.cluster.sim.now() < limit {
            if raft::leader_of_range(&self.cluster.sim, range) == from {
                self.send(range, Command::Transfer { to: 1 });
                self.run_for(AGAIN);
                continue;
            }
            let initial = self.descriptor(range);
            let ended = fixture::ask_for_move(&mut self.cluster, initial, from, to);
            let result = loop {
                if let Some(result) = *ended.lock().unwrap() {
                    break result;
                }
                self.run_for(SLICE);
            };
            if result == MoveResult::Finished(RebalancePhase::Done) {
                // The other replicas apply the move, and the leader's table has it.
                self.run_for(AGAIN);
                return;
            }
            self.run_for(AGAIN);
        }
        self.give_up(&format!(
            "the move of range {range} from {from} to {to} did not end"
        ))
    }

    /// The operator asks for the merge until he is told how the two ranges stand, or an attempt has begun.
    fn asks_until_told(&mut self, from: usize) -> Option<(RangeDescriptor, RangeDescriptor)> {
        let limit = self.cluster.sim.now() + STUCK;
        let asked = self.requests.len();
        while self.cluster.sim.now() < limit {
            self.send(LEFT, Command::RequestMerge { right: RIGHT });
            let begun = watch(&mut self.cluster.sim, from, AGAIN, SLICE, |record| {
                matches!(
                    record.event,
                    TraceEvent::RangeDescriptor {
                        range: LEFT,
                        state: RangeState::Merging { .. },
                        ..
                    }
                )
                .then_some(())
            });
            if begun.is_some() {
                return None;
            }
            // An answer can take longer than the operator waits before he asks again.
            for answer in &self.requests[asked..] {
                if let Some(Reply::RangeMismatch { descriptors }) = &*answer.lock().unwrap()
                    && let [left, right] = &descriptors[..]
                {
                    let decoded = |bytes: &bytes::Bytes| {
                        RangeDescriptor::decode(bytes.clone()).expect("a descriptor")
                    };
                    return Some((decoded(left), decoded(right)));
                }
            }
        }
        self.give_up("the operator heard nothing of the merge")
    }

    /// The operator asks until the left range has taken the right one in on every server that has it. An
    /// attempt that its wait ended is asked for once more.
    pub(super) fn merges_at_last(&mut self) {
        for _ in 0..3 {
            let from = self.cluster.sim.trace_len();
            let begun = self.asks();
            self.freed(from, begun, usize::try_from(NODES).expect("small"));
            let merged = self.cluster.sim.trace_from(from).iter().any(|record| {
                matches!(record.event, TraceEvent::RangeMerged { begun: of, .. } if of == begun)
            });
            if merged {
                return;
            }
        }
        self.give_up("no attempt was completed")
    }
}

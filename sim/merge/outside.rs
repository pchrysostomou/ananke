//! **Moved out with a frozen right range** (SHARD.md §6, §7, Q27). Four nodes, with the two ranges on the
//! first three. The server that leads neither range has applied the freeze of the right one, and is cut off as
//! the left one's leader proposes the merge, as in [`across`]. The merge applies without it, and an operator
//! gives its place in the merged range to the fourth node. Then both halves are written, until each other node
//! has cut the left range's log behind the merge. So no log leads the server to it, and nobody will ever feed
//! the server.
//!
//! When the cut ends, it holds a left range that has not come to the merge and a frozen right one. The merged
//! range's leader can tell it that both have to go. But as far as the node knows, its own left range may still
//! take the frozen one in. So the right one waits until the left one has gone.
// D-272

use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{RangeRemovedCause, RangeState, TraceEvent};
use ananke_raft::apply::Command;
use ananke_shard::range_variant::RangeVariants;

use super::apart::AWAY;
use super::coordinated::STUCK;
use super::moved::Restated;
use super::{FAULTS, LEFT, Pair, RIGHT, Report, SLICE, across};
use crate::split::watch;

/// How long a run looks for the end of either range on the server.
pub const WAITS: Duration = Duration::from_secs(60);

/// What a run left.
pub struct Outside {
    /// The run.
    pub run: Report,
    /// Whether the server held the right range frozen, and not merged, when it was back.
    pub held_frozen: bool,
    /// Why the left range left it and why the right one did, each with the time since the end of the cut.
    pub gone: [(RangeRemovedCause, Duration); 2],
    /// Whether the left range had gone when the right one went.
    pub in_order: bool,
    /// What its next start states.
    pub restated: Restated,
}

/// A run until the cut is to end, and the server that was cut off and moved out.
pub(super) fn away(seed: u64, variants: RangeVariants) -> (Pair, u64) {
    let mut pair = Pair::of(seed, FAULTS, 1..=AWAY, across::config(variants));
    pair.registers(AWAY);
    pair.clients_work();
    pair.run_for(Duration::from_millis(300));
    pair.asks_until_the_merge_is_proposed();
    let server = pair.one_is_down();
    pair.until(0, "the merge", |record| {
        matches!(record.event, TraceEvent::RangeMerged { range: LEFT, .. }).then_some(())
    });
    pair.gives_the_place_of(server);
    pair.goes_on_without(server);
    (pair, server)
}

/// One run on nodes with `variants`.
#[must_use]
pub fn outside(seed: u64, variants: RangeVariants) -> Outside {
    let (mut pair, server) = away(seed, variants);
    let node = Some(pair.cluster.node(server).0);
    let held_frozen = matches!(pair.holds_right(server), Some(RangeState::Subsumed { .. }));
    let from = pair.cluster.sim.trace_len();
    let back = pair.cluster.sim.now();
    pair.cluster.sim.heal();
    let leaves = |of: u64| {
        move |record: &TraceRecord| match record.event {
            TraceEvent::RangeRemoved { range, cause, .. } if record.node == node && range == of => {
                Some((cause, record.at))
            }
            _ => None,
        }
    };
    let gone = [LEFT, RIGHT].map(|range| {
        let what = format!("the end of range {range} on the server that was moved out");
        pair.until_within(WAITS, from, &what, leaves(range))
    });
    let in_order = gone[0].1 <= gone[1].1;
    let restated = pair.starts_again(server);
    // The checks read what the node does after that start too.
    pair.run_for(Duration::from_secs(1));
    Outside {
        run: pair.end(),
        held_frozen,
        gone: gone.map(|(cause, at)| (cause, at - back)),
        in_order,
        restated,
    }
}

impl Pair {
    /// The operator gives the place of `server`, which is cut off, in the merged range to [`AWAY`]. He asks the
    /// range's leader for the voters themselves, and again until a server has applied the change. The driver of a
    /// move would ask the server first, and hear nothing.
    fn gives_the_place_of(&mut self, server: u64) {
        let after: Vec<u64> = (1..=AWAY).filter(|one| *one != server).collect();
        let from = self.cluster.sim.trace_len();
        let limit = self.cluster.sim.now() + STUCK;
        while self.cluster.sim.now() < limit {
            let voters = after.clone();
            self.send(LEFT, Command::Change { voters });
            let long = Duration::from_millis(500);
            let ended = watch(&mut self.cluster.sim, from, long, SLICE, |record| {
                matches!(&record.event, TraceEvent::RangeDescriptor { range: LEFT, voters, .. }
                    if *voters == after)
                .then_some(())
            });
            if ended.is_some() {
                return;
            }
        }
        self.give_up("the merged range did not take the fourth node in")
    }
}

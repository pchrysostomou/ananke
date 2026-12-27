//! **Shape (d) of SHARD.md §10: a coordinator gives its attempt up, and nobody hears it.** The coordinator leads
//! the left range on node 1, and node 2 leads the right one. Node 3 is cut off from node 2 before the merge is
//! asked for, so its replica of the right range stays below the freeze and the coordinator waits in vain. Just
//! before its wait is over that cut heals, and node 1 and node 3 are cut off from each other. The coordinator gives
//! the attempt up. Once node 2 has the abort in its log nothing comes from there to node 1 any more, so the abort
//! cannot commit. The coordinator hears from neither other replica of the left range now, but it leads until its
//! check of the quorum says that it does not.
//!
//! With node 2 blocked from the first change of the links on, the abort took effect nowhere on 17 of 1,000 seeds.
//! It was only cut off: it stood in node 1's log alone, never on a majority, and the next leader, whose log ended
//! below it, completed the attempt. So the block waits until node 2 has the abort.
//!
//! The right range goes on with nodes 2 and 3. Node 2 leads the left one after node 1, and commits the abort. A
//! coordinator that frees the right range with the abort's proposal, and does not wait for its effect, has
//! it free while the attempt is still open.
// D-NNN

use std::time::Duration;

use ananke_env::{MergeEnd, TraceEvent};
use ananke_shard::range_variant::RangeVariants;

use super::coordinated::{STUCK, WAIT, begins};
use super::{FINE, LEFT, Pair, Report};
use crate::split::watch;

/// A coordinator's wait.
const WAITS: Duration = Duration::from_millis(10 * WAIT.get());
/// How long before its end the links change: one heartbeat.
const BEFORE: Duration = Duration::from_millis(20);
/// How long node 1 hears from nobody: its office ends in the meantime, and node 2 takes the next one.
const HOLD: Duration = Duration::from_secs(1);

/// What a run left.
pub struct Unheard {
    /// The run.
    pub run: Report,
    /// The attempt.
    pub begun: u64,
}

/// One run on nodes with `variants`.
#[must_use]
pub fn unheard(seed: u64, variants: RangeVariants) -> Unheard {
    let mut pair = Pair::placed(seed, variants, 1, |_| WAIT);
    let [one, two, three] = pair.three();
    pair.cluster.sim.partition(&[two], &[three]);
    let from = pair.cluster.sim.trace_len();
    let begun = pair.asks();
    let since = pair.until(from, "the begin on the coordinator's node", |record| {
        (record.node == Some(one) && begins(record) == Some(begun)).then_some(record.at)
    });
    let waited = pair.cluster.sim.now().duration_since(since);
    pair.run_for(WAITS - BEFORE - waited);
    pair.cluster.sim.heal();
    pair.cluster.sim.partition(&[one], &[three]);
    let mut abort = None;
    let has_it = watch(
        &mut pair.cluster.sim,
        from,
        STUCK,
        FINE,
        |record| match record.event {
            TraceEvent::RangeMergeProposed {
                begun: of,
                end: MergeEnd::Abort,
                index,
                ..
            } if of == begun => {
                abort = Some(index);
                None
            }
            TraceEvent::RaftAppend {
                range: LEFT, index, ..
            } if record.node == Some(two) && abort == Some(index) => Some(()),
            _ => None,
        },
    );
    if has_it.is_none() {
        pair.give_up("node 2 did not get the abort");
    }
    pair.cluster.sim.block(two, one);
    pair.run_for(HOLD);
    pair.cluster.sim.heal();
    pair.freed(from, begun, 3);
    pair.run_for(Duration::from_secs(1));
    Unheard {
        run: pair.end(),
        begun,
    }
}

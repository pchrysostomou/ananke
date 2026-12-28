//! **Shape (f) of SHARD.md §10: a new leader finds an attempt that it did not begin.** The coordinator leads
//! the left range on node 1, and node 2 leads the right one. Node 3 is cut off from node 2 before the merge is
//! asked for, so its replica of the right range stays below the freeze, and the coordinator can propose no end of
//! the attempt before its wait is over. As soon as the right range's leader has frozen it node 1 crashes, and
//! the cut heals. One of the two others leads the left range next. It finds it merging, with nothing about the
//! attempt in the log after its begin. Node 1 is back 300 ms later.
// D-271

use std::time::Duration;

use ananke_shard::range_variant::RangeVariants;

use super::coordinated::{At, WAIT, leads, takes};
use super::{LEFT, Pair, Report};

/// The longest that the right range may stay frozen after the last heal, and the time that the run goes on.
pub const FREEZE_BOUND: Duration = Duration::from_secs(4);

/// What a run left.
pub struct Found {
    /// The run.
    pub run: Report,
    /// The attempt.
    pub begun: u64,
    /// The left range's next leader.
    pub next: u64,
    /// How many records the trace had when node 1 crashed.
    pub crashed: usize,
}

/// One run on nodes with `variants`.
#[must_use]
pub fn found(seed: u64, variants: RangeVariants) -> Found {
    let mut pair = Pair::placed(seed, variants, 1, |_| WAIT);
    let [one, two, three] = pair.three();
    pair.cluster.sim.partition(&[two], &[three]);
    let from = pair.cluster.sim.trace_len();
    let begun = pair.asks();
    pair.until(from, "the freeze at the right range's leader", |record| {
        (record.node == Some(two) && takes(At::Frozen, &record.event, begun)).then_some(())
    });
    pair.cluster.sim.crash(one);
    pair.cluster.sim.heal();
    let crashed = pair.cluster.sim.trace_len();
    let next = pair.until(crashed, "the left range's next leader", |record| {
        leads(record, LEFT)
    });
    pair.run_for(Duration::from_millis(300));
    pair.start_again(1);
    // A broken node ends the attempt never, so every run goes on for as long as a freeze may last.
    pair.run_for(FREEZE_BOUND + Duration::from_millis(500));
    Found {
        run: pair.end(),
        begun,
        next,
        crashed,
    }
}

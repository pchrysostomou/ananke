//! **An operator asks for a change of voters during an attempt** (SHARD.md §6). Node 1 leads the left range and
//! carries the attempt out, and node 2 leads the right one. Node 3 is cut off from node 2, so the attempt stays
//! open until the coordinator's wait is over. He asks the left range's leader once that range merges, or
//! the right one's once that range is frozen there. Both leaders refuse, and say which state the range is in.
//!
//! What he asks for is to leave out node 3, so a leader that takes the change can carry it out in the cut.
// D-NNN

use std::time::Duration;

use ananke_raft::client::Reply;
use ananke_shard::range_variant::RangeVariants;

use super::coordinated::{At, WAIT, takes};
use super::placed::OWNER;
use super::{AGAIN, LEFT, Pair, Report};

/// What a run left.
pub struct Changed {
    /// The run.
    pub run: Report,
    /// What the leader said, if it said anything within 100 ms.
    pub answer: Option<Reply>,
}

/// One run on nodes with `variants`, in which the operator asks the leader of `range`.
#[must_use]
pub fn changed(seed: u64, variants: RangeVariants, range: u64) -> Changed {
    let mut pair = Pair::placed(seed, variants, 1, |_| WAIT);
    let [one, two, three] = pair.three();
    pair.cluster.sim.partition(&[two], &[three]);
    let from = pair.cluster.sim.trace_len();
    let begun = pair.asks();
    let (node, at) = if range == LEFT {
        (one, At::Begun)
    } else {
        (pair.cluster.node(OWNER).0, At::Frozen)
    };
    pair.until(from, "the entry at the range's leader", |record| {
        (record.node == Some(node) && takes(at, &record.event, begun)).then_some(())
    });
    let answer = pair.ask_for_a_change(range);
    pair.run_for(AGAIN);
    let answer = answer.lock().unwrap().clone();
    // The coordinator's wait, and what follows it.
    pair.run_for(Duration::from_secs(1));
    pair.cluster.sim.heal();
    pair.run_for(Duration::from_secs(2));
    Changed {
        run: pair.end(),
        answer,
    }
}

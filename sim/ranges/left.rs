//! A split that a node's log brings it once the node has left the right half (SHARD.md §5;
//! D-211).
//!
//! It begins as the runs of [`super::held`] do. A node loses its store. P's leader is cut off from
//! it meanwhile. The leader of P's right half R reaches it first and has it install R. Here R then
//! leaves the node, which deletes its replica and keeps a mark of R. Only now does P come back,
//! and P's log brings the split ([`Back`]).
//!
//! The node has made that mark since it started, in its `snapshot` task, and the split's apply
//! runs in another. It has to see the mark all the same, and makes no R. R's range then takes the
//! node in again, and its leader feeds it. Where the node starts between the removal and the
//! split, it reads the mark back first: `Back::SplitAgain` of [`crate::collection`] has that.
//!
//! No message is lost at random, as in `super::held`.
// D-211

use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{RangeCause, TraceEvent};
use ananke_raft::apply::Command;
use ananke_shard::invariants::{self, Fold};
use ananke_shard::range_variant::RangeVariants;
use bytes::Bytes;

use super::held::PARENT;
use super::placeholder::{Run, on, sound};
use super::{FIRST_RANGE, NODES};
use crate::raft;

/// The key P splits at, which is the right half's first.
const SPLIT_KEY: &str = "k1";
/// The key that is written in the right half once it is back on the node.
const AFTER: &str = "k11";
/// The node that joins, and has the place in the right half that the node leaves.
const JOINER: u64 = NODES + 1;
/// How long the run goes on once the split is applied, and once [`AFTER`] is answered.
const SETTLE: Duration = Duration::from_millis(500);
/// How long a range that holds no key of the operator's has to change its leader, and how often
/// it is asked to.
const TRANSFER: Duration = Duration::from_millis(100);
const TRANSFERS: u64 = 40;

/// How often P's leader takes a snapshot in [`Back::Snapshot`]'s runs. Once before the split, and
/// after it P's log grows by less than this.
// D-NNN
const TAKEN_AT: u64 = 16;

/// How P comes back to the node.
// D-NNN
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Back {
    /// The correct node: by a snapshot that P's leader took before the split. P's log goes on
    /// from there.
    Snapshot,
    /// The node before D-NNN, as in [`super::held`]: by its log from the first entry.
    Log,
}

/// One run of [`split_after`].
#[derive(Clone, Debug)]
pub struct Left {
    /// The seed.
    pub seed: u64,
    /// The run's trace.
    pub records: Vec<TraceRecord>,
    /// The node that lost its store.
    pub node: u64,
    /// The leader of the right half.
    pub leader: u64,
    /// The right half's id.
    pub right: u64,
    /// Where the node deleted its replica of the right half.
    pub removed: usize,
    /// Where it applied the split.
    pub applied: usize,
    /// Where it made its next replica of the right half. The run ends there if the split made it.
    pub made: usize,
}

/// The split after its right half was left, for `seed`, every node under `range`, where P comes
/// back as `back` says.
///
/// P's leader is cut off from the node from its loss until the node has deleted the right half.
/// Another node leads all that the node needs meanwhile: the right half, and the root and the
/// meta range, which its collector reads. Node 4 takes the node's place in the right half, and
/// gives it back at the end.
///
/// # Errors
///
/// What of this did not come about, with the seed.
pub fn split_after(seed: u64, range: RangeVariants, back: Back) -> Result<Left, String> {
    let mut run = Run::of(seed, JOINER, |config| {
        config.range_variants = range;
        match back {
            Back::Snapshot => config.raft.snapshot_threshold = TAKEN_AT,
            Back::Log => config.node = super::held::replays(),
        }
    })?;
    let first = raft::leader_of_range(&run.cluster.sim, PARENT);
    if back == Back::Snapshot {
        takes_a_snapshot(&mut run, first)?;
    }
    let second = first % NODES + 1;
    let node = (1..=NODES).sum::<u64>() - first - second;
    let configured = [1, 2, 3];
    let (right, split) = run.split(PARENT, SPLIT_KEY, configured)?;
    run.lead(right, second, configured)?;
    run.lead(PARENT, first, configured)?;
    leads_the_system(&mut run, second)?;

    run.crash(node);
    let (lost, parents_leader) = (run.node(node), run.node(first));
    run.sim().partition(&[lost], &[parents_leader]);
    let from = run.restart(node, true, |_| {});
    let installed = run.until(from, "the node was not fed the right half", |record| {
        on(record, node)
            && matches!(record.event, TraceEvent::RangeCreated {
                range: of, cause: RangeCause::Snapshot, ..
            } if of == right)
    })?;
    // The creation is traced at the switch. The replica runs once its store is open.
    run.until(installed, "the range did not start there", |record| {
        on(record, node)
            && matches!(record.event, TraceEvent::RaftRecovered { range: of, .. } if of == right)
    })?;
    run.change(right, [first, second, JOINER])?;
    let removed = run.until(installed, "the node kept the right half", |record| {
        on(record, node)
            && matches!(record.event, TraceEvent::RangeRemoved { range: of, .. } if of == right)
    })?;
    run.sim().heal();
    let what = "the parent's log did not bring the split";
    let applied = run.until(removed, what, |record| {
        on(record, node)
            && matches!(record.event, TraceEvent::RangeSplit { range: PARENT, index, .. }
                if index == split)
    })?;
    run.sim().run_for(SETTLE);
    let is_made = |record: &TraceRecord| {
        on(record, node)
            && matches!(record.event, TraceEvent::RangeCreated { range: of, .. } if of == right)
    };
    let by_the_split = run.sim().trace_from(applied).iter().position(is_made);
    let made = match by_the_split {
        Some(at) => applied + at,
        None => {
            run.change(right, [first, second, node])?;
            let what = "the right half did not come back";
            let made = run.until(applied, what, is_made)?;
            let (key, value) = (Bytes::from(AFTER), Bytes::from(AFTER));
            run.done(right, Command::Put { key, value })?;
            run.sim().run_for(SETTLE);
            made
        }
    };
    Ok(Left {
        seed,
        records: run.sim().trace(),
        node,
        leader: second,
        right,
        removed,
        applied,
        made,
    })
}

/// Writes to P until `leader` has taken a snapshot of it.
// D-NNN
fn takes_a_snapshot(run: &mut Run, leader: u64) -> Result<(), String> {
    let taken = |record: &TraceRecord| {
        on(record, leader)
            && matches!(
                record.event,
                TraceEvent::RaftSnapshot {
                    range: PARENT,
                    taken: true,
                    ..
                }
            )
    };
    for _ in 0..2 * TAKEN_AT {
        if run.sim().trace_from(0).iter().any(taken) {
            return Ok(());
        }
        let (key, value) = (Bytes::from("k0"), Bytes::from("k0"));
        run.done(PARENT, Command::Put { key, value })?;
    }
    run.not_built("the parent's leader took no snapshot before the split")
}

/// Has `server` lead the root range and the meta range. They hold no key that [`Run::lead`]
/// could write.
fn leads_the_system(run: &mut Run, server: u64) -> Result<(), String> {
    for range in 0..FIRST_RANGE {
        let mut asked = 0;
        loop {
            let leader = raft::leader_of_range(&run.cluster.sim, range);
            if leader == server {
                break;
            }
            if asked == TRANSFERS {
                return run.not_built(format!("server {leader} leads range {range}, not {server}"));
            }
            asked += 1;
            let transfer = Command::Transfer { to: server };
            let _ = run
                .cluster
                .send_at(range, transfer, raft::server_addr(leader));
            run.sim().run_for(TRANSFER);
        }
    }
    Ok(())
}

impl Left {
    /// The correct node's verdict: how long after the removal the split came. The run is sound,
    /// so check 23 has no replica from below its node's removal, and check 8 none that the split
    /// owed. The node's next right half is its leader's snapshot, and it has applied all that its
    /// leader has.
    ///
    /// # Errors
    ///
    /// The first of these that does not hold, with the seed.
    pub fn check(&self) -> Result<Duration, String> {
        // Node 4 comes into the right half, and later the node again.
        sound(self.seed, &self.records, 2)?;
        let made = &self.records[self.made].event;
        let TraceEvent::RangeCreated {
            cause: RangeCause::Snapshot,
            ..
        } = made
        else {
            return Err(format!("seed {}: the node made {made:?}", self.seed));
        };
        let (node, leader) = (self.applied_by(self.node), self.applied_by(self.leader));
        if node != leader {
            return Err(format!(
                "seed {}: the node applied the right half to {node:?}, and its leader to \
                 {leader:?}",
                self.seed
            ));
        }
        Ok(self.records[self.applied]
            .at
            .duration_since(self.records[self.removed].at))
    }

    /// The verdict on `ReturnsBelowRemoval`'s run, `Ok` where check 23 alone catches it. The split
    /// makes the right half of the configuration that it began with, at generation 2. The node
    /// had left the range at generation 3.
    ///
    /// # Errors
    ///
    /// Every fold that fails, where it is not that one or not for that, with the seed.
    pub fn caught(&self) -> Result<(), String> {
        // D-224: with what waited until the run's end.
        let failed: Vec<(Fold, String)> = invariants::folded_for_moves(&self.records)
            .ends()
            .into_iter()
            .filter_map(|(fold, verdict)| Some((fold, verdict.err()?)))
            .collect();
        let says = format!(
            "return after removal: node {} made a replica of range {} at generation 2 (cause: \
             split), and it had left the range at generation 3",
            self.node, self.right
        );
        if failed != [(Fold::ReturnAfterRemoval, says)] {
            return Err(format!("seed {}: the folds say {failed:?}", self.seed));
        }
        Ok(())
    }

    /// The last entry of the right half that `server` applied.
    fn applied_by(&self, server: u64) -> Option<u64> {
        self.records
            .iter()
            .filter_map(|record| match record.event {
                TraceEvent::RaftApply {
                    server: by,
                    range,
                    index,
                    ..
                } if (by, range) == (server, self.right) => Some(index),
                _ => None,
            })
            .max()
    }
}

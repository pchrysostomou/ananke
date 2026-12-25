//! **A leader that comes back with a split no node has traced** (SHARD.md §8, checks 16 and 20).
//! A split's apply is one batch (SHARD.md §5), and a node traces the split once the batch is on
//! its disk. Here P's leader, node 3, crashes between the two, and both followers are down. When
//! it starts again it states both halves of the split, and nothing in the trace says yet that
//! anybody applied it. For a while two checks have only that statement to go by:
//!
//! - Check 20: a node votes only in a range that it holds. Node 3 never traces how it came by R,
//!   the right half, and it votes in R.
//! - Check 16: the meta range names only what some node applied. Node 3 leads P again and tells
//!   the meta range P's new span, and the meta range applies that before any node has traced the
//!   split. The check waits for the first one that does.
//!
//! **The run** ([`crash_before_the_trace`]) takes the scheduler's steps one at a time where it
//! has to stop at an event, so nothing of it is left to the seed but the delays.
//!
//! 1. P moves from node 1 to node 4, as in [`crash`](super::crash), and node 3 leads it. So P is
//!    on nodes 2 to 4 and the meta range on nodes 1 to 3: the meta range can go on where P cannot.
//! 2. Node 4 crashes, and P is asked for the split. Node 2 crashes at the step at which node 3
//!    commits it, before anybody can have told it so.
//! 3. Node 3 crashes at the step at which its log is synced next. That is the split's batch, and
//!    the task that waits for it has not run. Node 3 starts again at once, and node 1 with it is
//!    the meta range's majority.
//! 4. A second later node 4 starts again. Its log of P ends before the split, so it votes for node
//!    3 and cannot lead. At the step at which node 3 takes office the link to node 4 is cut, and
//!    it is healed once the meta range has applied what node 3 says of P. Then node 4 hears of the
//!    split, applies it, and is the first to trace it.
//! 5. Node 4 is given R's lead, unless it has it. It needs node 3's vote for that, since node 2 is
//!    still down. Last, node 2 starts again.
//!
//! **Beside [`crash`](super::crash).** Both stop a node at the batch that applies a split. There
//! it is a follower and the others go on, so they have traced the split before it is back, and no
//! check has to wait. What is asked is the state on its disk and what clients see. Here nobody
//! else runs, and what is asked is that the checks take a correct node for one.
// D-NNN. It began as `restart_before_first_split_trace`, whose seed 1 D-192 names.

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::apply::Command;
use ananke_shard::range_variant::RangeVariants;
use bytes::Bytes;

use super::crash::{OPERATOR, SETTLE, STEP, VICTIM, give_the_lead, moved_cluster};
use super::{PARENT, SPLIT_KEY, split_of};
use crate::raft::{leader_of_range, server_addr};
use crate::ranges::fixture::{Cluster, start};

/// The node that crashes with the split on its disk: P's leader, and a voter of the meta range.
pub const LEADER: u64 = 3;
/// The follower whose word commits the split. It is down from then to the end of the shape.
const ACKED: u64 = 2;
/// The follower that never had the split's entry: the node that P moved onto.
pub const FOLLOWER: u64 = VICTIM;

/// One run of the shape.
#[derive(Clone)]
pub struct Restated {
    /// The seed.
    pub seed: u64,
    /// The number of the operator's request for the split.
    seq: u64,
    /// The records, from the first start to the end.
    pub records: Vec<TraceRecord>,
}

/// Where among a run's records the things stand that the run is built for, in their order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Order {
    /// The right half's id.
    pub right: u64,
    /// The generation that the split gave P.
    pub generation: u64,
    /// Node 3's crash.
    pub crashed: usize,
    /// Node 3's `RangesRestated`, which names both halves.
    pub restated: usize,
    /// The meta range's first apply that names P at that generation.
    pub named: usize,
    /// The first trace of the split, node 4's.
    pub traced: usize,
    /// Node 3's first vote, or pre-vote, for another node in the right half.
    pub granted: usize,
}

fn on(record: &TraceRecord, node: u64) -> bool {
    record.node.map(|at| u64::from(at.get())) == Some(node)
}

/// The node that `record` says crashed (`true`) or started again (`false`).
fn went(record: &TraceRecord) -> Option<(u64, bool)> {
    match record.event {
        TraceEvent::NodeCrashed { node } => Some((u64::from(node.get()), true)),
        TraceEvent::NodeRestarted { node } => Some((u64::from(node.get()), false)),
        _ => None,
    }
}

/// Whether `record` says how its node came by the range `of`: a split, a creation or a placeholder.
fn came_by(record: &TraceRecord, of: u64) -> bool {
    matches!(record.event, TraceEvent::RangeSplit { right: range, .. }
        | TraceEvent::RangeCreated { range, .. }
        | TraceEvent::RangeReplicaCreated { range } if range == of)
}

impl Restated {
    /// Every check of the run: those of a run that moves a replica, to its end (`checked` of
    /// `sim/move.rs`).
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    pub fn check(&self) -> Result<(), String> {
        crate::r#move::checked(self.seed, &self.records).map(drop)
    }

    /// That the run is of the shape it was built for, read off its trace.
    ///
    /// # Errors
    ///
    /// What was not so.
    pub fn order(&self) -> Result<Order, String> {
        let records = &self.records[..];
        let (split, right) = split_of(records).ok_or_else(|| self.lost("no node split P"))?;
        let asked = self.first(0, "nobody asked node 3 for the split", |record| {
            matches!(record.event, TraceEvent::RaftProposed {
                server: LEADER, range: PARENT, client: OPERATOR, seq, index, ..
            } if (seq, index) == (self.seq, split))
        })?;
        let committed = self.first(asked, "node 3 did not commit the split", |record| {
            matches!(record.event, TraceEvent::RaftCommit {
                server: LEADER, range: PARENT, index, ..
            } if index >= split)
        })?;
        let synced = self.first(committed, "node 3 synced nothing", |record| {
            on(record, LEADER) && matches!(record.event, TraceEvent::WalSynced { .. })
        })?;
        let crashed = self.first(committed, "node 3 did not crash", |record| {
            went(record) == Some((LEADER, true))
        })?;
        let (at, sync) = (records[crashed].at, records[synced].at);
        if crashed < synced || at != sync {
            return Err(self.lost(&format!(
                "node 3 crashed at {at:?}, and its first sync after the commit was at {sync:?}"
            )));
        }
        for node in [ACKED, FOLLOWER] {
            let mut last = records[..crashed].iter().rev().filter_map(went);
            if last.find(|(of, _)| *of == node) != Some((node, true)) {
                return Err(self.lost(&format!("node {node} was up when node 3 crashed")));
            }
        }
        // Node 3 has both halves, P with the split applied.
        let restated = self.first(crashed, "node 3 did not start again", |record| {
            on(record, LEADER) && matches!(record.event, TraceEvent::RangesRestated { .. })
        })?;
        let stated =
            records[crashed..restated]
                .iter()
                .rev()
                .find_map(|record| match record.event {
                    TraceEvent::RangeDescriptor {
                        range: PARENT,
                        applied,
                        generation,
                        ..
                    } if on(record, LEADER) => Some((applied, generation)),
                    _ => None,
                });
        let both = matches!(&records[restated].event, TraceEvent::RangesRestated { ranges, .. }
            if [PARENT, right].iter().all(|half| ranges.contains(half)));
        let generation = match stated {
            Some((applied, generation)) if both && applied == split => generation,
            _ => {
                return Err(self.lost(&format!(
                    "node 3 came back with {:?}, and P applied through {stated:?} after a split \
                     at {split}",
                    records[restated].event
                )));
            }
        };
        let named = self.first(0, "the meta range did not name P's left half", |record| {
            matches!(&record.event, TraceEvent::MetaApplied { descriptors, .. }
                if descriptors.iter().any(|of| (of.range, of.generation) == (PARENT, generation)))
        })?;
        let traced = self.first(0, "nobody traced the split", |record| {
            came_by(record, right)
                && !matches!(record.event, TraceEvent::RangeReplicaCreated { .. })
        })?;
        let granted = self.first(0, "node 3 voted for nobody in the right half", |record| {
            on(record, LEADER)
                && matches!(record.event, TraceEvent::RaftVote {
                    range, candidate, granted: true, ..
                } if range == right && candidate != LEADER)
        })?;
        if !on(&records[traced], FOLLOWER) {
            return Err(self.lost("another node than node 4 was the first to trace the split"));
        }
        let mut before = records[..granted].iter();
        if before.any(|record| on(record, LEADER) && came_by(record, right)) {
            return Err(self.lost("node 3 traced how it came by the right half before it voted"));
        }
        if !(restated < named && named < traced && traced < granted) {
            return Err(self.lost(&format!(
                "node 3 stated its ranges at record {restated}, the meta range named P's left half \
                 at {named}, node 4 traced the split at {traced}, and node 3 voted at {granted}"
            )));
        }
        Ok(Order {
            right,
            generation,
            crashed,
            restated,
            named,
            traced,
            granted,
        })
    }

    /// The place of the first record from `from` on that `is`.
    fn first(
        &self,
        from: usize,
        what: &str,
        is: impl Fn(&TraceRecord) -> bool,
    ) -> Result<usize, String> {
        let found = self.records[from..].iter().position(is);
        found.map(|at| from + at).ok_or_else(|| self.lost(what))
    }

    fn lost(&self, what: &str) -> String {
        format!("seed {}: {what}", self.seed)
    }
}

/// Takes one step of the scheduler at a time until a record from `seen` on `is` the one: its
/// event. No task has run since the step that traced it, and `seen` is behind it.
///
/// # Panics
///
/// No such record came in [`STEP`]. The message is `what`, with the seed.
fn step_until(
    cluster: &mut Cluster,
    seen: &mut usize,
    what: &str,
    is: impl Fn(&TraceRecord) -> bool,
) -> TraceEvent {
    let give_up = cluster.sim.now() + STEP;
    loop {
        let fresh = cluster.sim.trace_from(*seen);
        if let Some(at) = fresh.iter().position(&is) {
            *seen += at + 1;
            return fresh[at].event.clone();
        }
        *seen += fresh.len();
        let seed = cluster.sim.seed();
        assert!(cluster.sim.now() < give_up, "seed {seed}: {what}");
        cluster.sim.run_steps(1);
    }
}

/// Starts server `id` again on what its disk holds.
fn start_again(cluster: &mut Cluster, id: u64) {
    let (node, config) = cluster.node(id);
    cluster.sim.restart(node);
    start(&cluster.sim, node, config);
}

/// The shape on one seed: P's leader crashes once the split's batch is on its disk and before it
/// has traced the split, with both followers down, and comes back to vote in the right half and to
/// tell the meta range of the left one.
///
/// # Panics
///
/// A step of the shape did not happen on a live cluster. The message names the seed.
#[must_use]
pub fn crash_before_the_trace(seed: u64) -> Restated {
    let (mut cluster, _) = moved_cluster(seed, RangeVariants::correct());
    if leader_of_range(&cluster.sim, PARENT) != LEADER {
        give_the_lead(&mut cluster, PARENT, LEADER);
    }
    cluster.sim.run_for(SETTLE);
    let [acked, leader, follower] = [ACKED, LEADER, FOLLOWER].map(|id| cluster.node(id).0);
    cluster.sim.crash(follower);
    let mut seen = cluster.sim.trace_len();
    let split = Command::Split {
        key: Bytes::from_static(SPLIT_KEY.as_bytes()),
        right: 0,
    };
    let (seq, _) = cluster.send_at(PARENT, split, server_addr(LEADER));
    let what = "node 3 did not propose the split";
    let asked = step_until(&mut cluster, &mut seen, what, |record| {
        matches!(record.event, TraceEvent::RaftProposed {
            range: PARENT, client: OPERATOR, seq: of, ..
        } if of == seq)
    });
    let TraceEvent::RaftProposed { index: at, .. } = asked else {
        unreachable!("found by its event");
    };
    let what = "node 3 did not commit the split";
    step_until(&mut cluster, &mut seen, what, |record| {
        matches!(record.event, TraceEvent::RaftCommit {
            server: LEADER, range: PARENT, index, ..
        } if index >= at)
    });
    cluster.sim.crash(acked);
    let what = "node 3 synced nothing after its commit of the split";
    step_until(&mut cluster, &mut seen, what, |record| {
        on(record, LEADER) && matches!(record.event, TraceEvent::WalSynced { .. })
    });
    cluster.sim.crash(leader);
    start_again(&mut cluster, LEADER);
    cluster.sim.run_for(SETTLE);
    start_again(&mut cluster, FOLLOWER);
    let what = "node 3 does not lead P again";
    step_until(&mut cluster, &mut seen, what, |record| {
        matches!(
            record.event,
            TraceEvent::RaftLeader {
                server: LEADER,
                range: PARENT,
                ..
            }
        )
    });
    cluster.sim.block(leader, follower);
    let what = "the meta range was not told of P";
    step_until(&mut cluster, &mut seen, what, |record| {
        matches!(&record.event, TraceEvent::MetaApplied { descriptors, .. }
            if descriptors.iter().any(|of| of.range == PARENT))
    });
    cluster.sim.heal();
    let what = "node 4 did not split P";
    let traced = step_until(&mut cluster, &mut seen, what, |record| {
        on(record, FOLLOWER) && matches!(record.event, TraceEvent::RangeSplit { .. })
    });
    let TraceEvent::RangeSplit { right, .. } = traced else {
        unreachable!("found by its event");
    };
    cluster.sim.run_for(SETTLE);
    if leader_of_range(&cluster.sim, right) != FOLLOWER {
        give_the_lead(&mut cluster, right, FOLLOWER);
    }
    start_again(&mut cluster, ACKED);
    cluster.sim.run_for(SETTLE);
    Restated {
        seed,
        seq,
        records: cluster.sim.trace(),
    }
}

#[cfg(test)]
mod tests {
    //! What [`Restated::order`] reads off a run's trace, each part of it alone.

    use std::time::Duration;

    use super::*;

    type Doctor = fn(&mut Restated, &Order);

    /// The last record before `end` that `is`.
    fn last(run: &mut Restated, end: usize, is: impl Fn(&TraceRecord) -> bool) -> &mut TraceRecord {
        let mut before = run.records[..end].iter_mut().rev();
        before.find(|record| is(record)).expect("the run has one")
    }

    /// Seed 0's run is of its shape and passes every check. With one thing changed in its records
    /// it is not, and [`Restated::order`] says what is missing.
    #[test]
    fn a_run_that_lacks_a_part_of_the_order_says_which() {
        let run = crash_before_the_trace(0);
        assert_eq!(run.check(), Ok(()));
        let order = run.order().unwrap_or_else(|why| panic!("{why}"));
        let lacks: [(Doctor, &str); 13] = [
            (|run, _| run.seq += 1, "nobody asked node 3"),
            (
                |run, _| {
                    run.records.retain(|record| {
                        !matches!(
                            record.event,
                            TraceEvent::RaftCommit {
                                server: LEADER,
                                range: PARENT,
                                ..
                            }
                        )
                    });
                },
                "node 3 did not commit",
            ),
            (
                |run, order| run.records[order.crashed].at += Duration::from_nanos(1),
                "node 3 crashed at",
            ),
            (
                |run, order| {
                    let down = last(run, order.crashed, |of| went(of) == Some((ACKED, true)));
                    down.node = None;
                    down.event = TraceEvent::NodeRestarted {
                        node: match down.event {
                            TraceEvent::NodeCrashed { node } => node,
                            _ => unreachable!("found by its event"),
                        },
                    };
                },
                "node 2 was up",
            ),
            (
                |run, _| {
                    run.records
                        .retain(|record| went(record) != Some((FOLLOWER, true)));
                },
                "node 4 was up",
            ),
            (
                |run, order| {
                    let right = order.right;
                    if let TraceEvent::RangesRestated { ranges, .. } =
                        &mut run.records[order.restated].event
                    {
                        ranges.retain(|range| *range != right);
                    }
                },
                "node 3 came back with",
            ),
            (
                |run, order| {
                    let stated = last(run, order.restated, |record| {
                        matches!(
                            record.event,
                            TraceEvent::RangeDescriptor { range: PARENT, .. }
                        )
                    });
                    if let TraceEvent::RangeDescriptor { applied, .. } = &mut stated.event {
                        *applied -= 1;
                    }
                },
                "node 3 came back with",
            ),
            (
                |run, _| {
                    run.records
                        .retain(|record| !matches!(record.event, TraceEvent::MetaApplied { .. }));
                },
                "the meta range did not name",
            ),
            (
                |run, order| {
                    // Every replica of the meta range names it, so all of them go.
                    let named = run.records[order.named].clone();
                    run.records.insert(order.traced + 1, named);
                    let mut place = 0;
                    run.records.retain(|record| {
                        place += 1;
                        place > order.traced
                            || !matches!(record.event, TraceEvent::MetaApplied { .. })
                    });
                },
                "node 3 stated its ranges at",
            ),
            (
                |run, order| {
                    let named = run.records.remove(order.named);
                    run.records.insert(order.crashed, named);
                },
                "node 3 stated its ranges at",
            ),
            (
                |run, order| run.records[order.traced].node = None,
                "another node than node 4",
            ),
            (
                |run, _| {
                    run.records.retain(|record| {
                        !(on(record, LEADER) && matches!(record.event, TraceEvent::RaftVote { .. }))
                    });
                },
                "node 3 voted for nobody",
            ),
            (
                |run, order| {
                    let mut created = run.records[order.granted].clone();
                    created.event = TraceEvent::RangeReplicaCreated { range: order.right };
                    run.records.insert(order.granted, created);
                },
                "node 3 traced how it came by",
            ),
        ];
        let untold = lacks
            .iter()
            .enumerate()
            .filter_map(|(at, (doctor, words))| {
                let mut doctored = run.clone();
                doctor(&mut doctored, &order);
                let said = doctored.order().err().unwrap_or_default();
                (!said.starts_with(&format!("seed 0: {words}")))
                    .then(|| format!("change {at}, {words:?}: {said:?}"))
            });
        let untold: Vec<_> = untold.collect();
        assert!(untold.is_empty(), "not told: {untold:#?}");
    }
}

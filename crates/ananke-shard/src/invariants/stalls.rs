//! SHARD.md §8's bound on a stall: a replica that stands still at a merge does so for no longer than
//! [`STALL_BOUND`].
//!
//! A replica of L stands still where it comes to the entry `Merge` and its node holds no R that the
//! entry can take. It says so ([`TraceEvent::RangeMergeStalled`]), and only a snapshot from behind the
//! merge brings it on. Meanwhile it grants no vote and owes no election, so the timer check excuses
//! it. This fold asks that the excuse ends.
//!
//! A stall goes from the replica's first such record to the install that brings it to the merge, to its
//! removal, or to a crash of its node. What it says after its next start begins a new one.
//!
//! The snapshot can come from the range's leader alone. So the time of a stall does not run while no
//! leader could reach the server, and it begins anew when a fault comes or goes there. That is read
//! off the simulator's records of crashes, pauses and links, as [`MoveBound`] reads it, and never off
//! a node's word that it leads. That voters stand still themselves is no such fault: a range that has
//! no leader for that reason is named.

use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, NodeId, TraceEvent};
use ananke_raft::steps::Map;

use super::moves::{LEADER_AGAIN, MoveBound};

/// What the leader may take to learn that the replica takes no entry, to begin a snapshot for it and
/// to have it installed. It is as long as a node may hold a replica's core for one install, ten
/// maximum election timeouts of the default configuration (D-237).
const SNAPSHOT_THERE: Duration = Duration::from_secs(2);

/// How long a replica may stand still at a merge, once nothing keeps the range's leader from its node:
/// the time that the range may take to have a leader, and the time for a snapshot.
// D-NNN
pub const STALL_BOUND: Duration = LEADER_AGAIN.saturating_add(SNAPSHOT_THERE);

/// A replica that stands still.
#[derive(Clone, Debug)]
struct Stall {
    /// The merge's index in the range's log.
    merge: u64,
    began: Instant,
    /// From when its time runs. `None` while a fault may keep every leader from its node.
    since: Option<Instant>,
}

/// The bound, folded over the records.
#[derive(Clone, Debug, Default)]
pub(super) struct StallBound {
    /// The stalls that last, by range and server.
    open: Map<(u64, u64), Stall>,
    /// The longest that a stall took of its bound, and how many ended.
    ended: (Duration, usize),
    /// The first violation.
    pub(super) error: Option<String>,
}

fn id(node: NodeId) -> u64 {
    u64::from(node.get())
}

/// Asks the bound of a whole run. It gives the longest that a stall took of the bound, and how many
/// stalls ended.
///
/// # Errors
///
/// The first stall that lasts for too long.
// D-NNN
pub fn stall_bound(records: &[TraceRecord]) -> Result<(Duration, usize), String> {
    let (mut cluster, mut stalls) = (MoveBound::default(), StallBound::default());
    for record in records {
        cluster.push(record);
        stalls.push(record, &cluster);
    }
    stalls.error.map_or(Ok(stalls.ended), Err)
}

impl StallBound {
    /// Folds one record, which `cluster` has folded already. The first violation is kept, and nothing
    /// is judged after it.
    pub(super) fn push(&mut self, record: &TraceRecord, cluster: &MoveBound) {
        if self.error.is_some() {
            return;
        }
        let late = self.open.iter().find_map(|(replica, stall)| {
            let since = stall.since?;
            (record.at > since && record.at.duration_since(since) > STALL_BOUND)
                .then_some((replica, stall, since))
        });
        if let Some(((range, server), stall, since)) = late {
            self.error = Some(format!(
                "stall bound: server {server} stands still with range {range} before the merge at \
                 index {} since {:?}, and {STALL_BOUND:?} after {since:?}, when nothing kept a leader \
                 from it any more, no snapshot has brought it on",
                stall.merge, stall.began
            ));
            return;
        }
        let on = record.node.map(id);
        match &record.event {
            TraceEvent::RangeMergeStalled { range, index, .. } => {
                if let Some(server) = on {
                    let runs = cluster.a_leader_reaches(*range, server);
                    self.open.entry((*range, server)).or_insert(Stall {
                        merge: *index,
                        began: record.at,
                        since: runs.then_some(record.at),
                    });
                }
            }
            TraceEvent::RaftRecovered {
                server,
                range,
                applied,
                ..
            } => self.end(record.at, |replica, stall| {
                replica == (*range, *server) && stall.merge <= *applied
            }),
            TraceEvent::RangeRemoved { range, .. } => {
                self.end(record.at, |(of, server), _| {
                    of == *range && Some(server) == on
                });
            }
            TraceEvent::NodeCrashed { node } => {
                self.end(record.at, |(_, server), _| server == id(*node));
            }
            _ => {}
        }
        self.time(record, cluster);
    }

    /// The stalls that `over` names have ended.
    fn end(&mut self, at: Instant, over: impl Fn((u64, u64), &Stall) -> bool) {
        let ended = &mut self.ended;
        self.open.retain(|replica, stall| {
            let over = over(*replica, stall);
            if over {
                let took = stall.since.map(|since| at.duration_since(since));
                ended.0 = ended.0.max(took.unwrap_or_default());
                ended.1 += 1;
            }
            !over
        });
    }

    /// Lets the time of each stall stand still or run on. A fault that comes or goes at the stall's
    /// server or at a voter of its range begins it anew. A link is such a fault only between two of
    /// these. A record that says who can vote begins nothing anew that runs.
    fn time(&mut self, record: &TraceRecord, cluster: &MoveBound) {
        let nodes: Option<Vec<u64>> = match &record.event {
            TraceEvent::NodeCrashed { node }
            | TraceEvent::NodeRestarted { node }
            | TraceEvent::NodePaused { node }
            | TraceEvent::NodeResumed { node } => Some(vec![id(*node)]),
            TraceEvent::LinkBlocked { from, to }
            | TraceEvent::LinkUnblocked { from, to }
            | TraceEvent::LinkLimited { from, to, .. }
            | TraceEvent::LinkUnlimited { from, to }
            | TraceEvent::FramesHeld { from, to, .. }
            | TraceEvent::FramesReleased { from, to, .. } => Some(vec![id(*from), id(*to)]),
            // A partition cuts the whole network.
            TraceEvent::PartitionStarted { .. } | TraceEvent::PartitionHealed { .. } => {
                Some(Vec::new())
            }
            TraceEvent::RaftRefused { .. }
            | TraceEvent::RaftReseeded { .. }
            | TraceEvent::RangeCreated { .. }
            | TraceEvent::RangeDescriptor { .. }
            | TraceEvent::RaftRecovered { .. }
            | TraceEvent::RangeRemoved { .. } => None,
            _ => return,
        };
        for ((range, server), stall) in &mut self.open {
            let party = |node: &u64| node == server || cluster.names(*range, *node);
            let anew = nodes.as_ref().is_some_and(|all| all.iter().all(party));
            let since = stall.since.filter(|_| !anew).unwrap_or(record.at);
            stall.since = (cluster.a_leader_reaches(*range, *server)).then_some(since);
        }
    }
}

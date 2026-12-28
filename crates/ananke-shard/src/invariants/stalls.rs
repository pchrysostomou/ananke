//! SHARD.md §8's bound on a stall: a replica that stands still at a merge does so for no longer than
//! [`STALL_BOUND`], or than [`LEFT_OUT_BOUND`] where its range has left it out.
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
//!
//! **A server that its range has left out** gets no snapshot. Its node has to ask the leader about
//! the replica and to delete it (§7, step 5), which takes longer. The range takes a server in, or
//! has it, while its descriptor names the server as a voter or a change that is open does. Any
//! other server is left out: one that was moved away, or one whose change was given up or ended
//! with its leader's office. The bound that goes by that has its time begun anew each time that
//! this changes. That a change is open is the one thing here that is read off a leader's own word,
//! and the word of a leader counts for nothing once another one has led in a later term. A false
//! word can ask the shorter bound of a server that is no voter. One that names others, or that
//! gives the change up, asks the longer one of it and begins its time anew. For a voter no word
//! changes anything.

use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, NodeId, TraceEvent};
use ananke_raft::steps::{Map, Set};

use super::moves::{LEADER_AGAIN, MoveBound};

/// What the leader may take to learn that the replica takes no entry, to begin a snapshot for it and
/// to have it installed. It is as long as a node may hold a replica's core for one install, ten
/// maximum election timeouts of the default configuration (D-237).
const SNAPSHOT_THERE: Duration = Duration::from_secs(2);

/// How long a replica may stand still at a merge, once nothing keeps the range's leader from its node:
/// the time that the range may take to have a leader, and the time for a snapshot.
// D-276
pub const STALL_BOUND: Duration = LEADER_AGAIN.saturating_add(SNAPSHOT_THERE);

/// How long a replica may stand still that its range has left out, once nothing keeps the range's
/// leader from its node: the time that the range may take to have a leader, and ten questions.
///
/// A node asks about a replica after ten maximum election timeouts without a leader's word, and once
/// more after each ten (D-166). A question is four messages at the least: it goes out, the leader has
/// a round of its own confirmed, and it answers. Where the network loses one message of twenty, one
/// question in five comes to nothing, and ten in a row about once in twenty million.
// D-276
pub const LEFT_OUT_BOUND: Duration = LEADER_AGAIN.saturating_add(Duration::from_secs(20));

/// A replica that stands still.
#[derive(Clone, Debug)]
struct Stall {
    /// The merge's index in the range's log.
    merge: u64,
    began: Instant,
    /// Whether its range has left it out.
    left_out: bool,
    /// From when its time runs. `None` while a fault may keep every leader from its node.
    since: Option<Instant>,
}

/// A change of a range's voters that its leader said it accepted, and that is still open as far as the
/// records say.
#[derive(Clone, Debug)]
struct Change {
    leader: u64,
    term: u64,
    voters: Set<u64>,
}

impl Stall {
    const fn bound(&self) -> Duration {
        if self.left_out {
            LEFT_OUT_BOUND
        } else {
            STALL_BOUND
        }
    }
}

/// The bound, folded over the records.
#[derive(Clone, Debug, Default)]
pub(super) struct StallBound {
    /// The stalls that last, by range and server.
    open: Map<(u64, u64), Stall>,
    /// The last change of each range, until its leader gives it up or leads no longer.
    changes: Map<u64, Change>,
    /// The last term in which a server began to lead each range.
    led: Map<u64, u64>,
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
// D-276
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
            (record.at > since && record.at.duration_since(since) > stall.bound())
                .then_some((replica, stall, since))
        });
        if let Some(((range, server), stall, since)) = late {
            let missing = if stall.left_out {
                "when its range had left it out and nothing kept a leader from it any more, its node has \
                 not removed it"
            } else {
                "when nothing kept a leader from it any more, no snapshot has brought it on"
            };
            self.error = Some(format!(
                "stall bound: server {server} stands still with range {range} before the merge at \
                 index {} since {:?}, and {:?} after {since:?}, {missing}",
                stall.merge,
                stall.began,
                stall.bound()
            ));
            return;
        }
        let on = record.node.map(id);
        self.changes(record, on);
        match &record.event {
            TraceEvent::RangeMergeStalled { range, index, .. } => {
                if let Some(server) = on {
                    let runs = cluster.a_leader_reaches(*range, server);
                    let left_out = self.leaves_out(*range, server, cluster);
                    self.open.entry((*range, server)).or_insert(Stall {
                        merge: *index,
                        began: record.at,
                        left_out,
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

    /// A leader's word on a change of its range, or a record that ends the leader's office. A
    /// change is open from the leader's word that it accepted it. It ends when the leader gives it
    /// up, takes another role or term, or crashes, and when another server leads in a later term: a
    /// leader that is cut off or paused says nothing itself. Such a leader can still accept a
    /// change, which opens none. One that is made is in the descriptor.
    fn changes(&mut self, record: &TraceRecord, on: Option<u64>) {
        match &record.event {
            TraceEvent::RaftChangeAccepted {
                range,
                voters,
                term,
                ..
            } => {
                let over = self.led.get(range).is_some_and(|led| led > term);
                if let Some(leader) = on.filter(|_| !over) {
                    let (term, voters) = (*term, voters.iter().copied().collect());
                    let change = Change {
                        leader,
                        term,
                        voters,
                    };
                    self.changes.insert(*range, change);
                }
            }
            TraceEvent::RaftChangeGivenUp { range, .. } => {
                self.ends(*range, |change| Some(change.leader) == on);
            }
            TraceEvent::RaftTerm {
                server,
                range,
                term,
                role,
                ..
            } => {
                let leads = *role == "leader";
                if leads {
                    let led = self.led.entry(*range).or_default();
                    *led = (*led).max(*term);
                }
                self.ends(*range, |change| {
                    change.leader == *server || (leads && *term > change.term)
                });
            }
            TraceEvent::NodeCrashed { node } => {
                self.changes.retain(|_, change| change.leader != id(*node));
            }
            _ => {}
        }
    }

    /// The open change of `range` has ended, if `over` says so of it. It looks at no other range's: a node
    /// can have a thousand.
    fn ends(&mut self, range: u64, over: impl Fn(&Change) -> bool) {
        if self.changes.get(&range).is_some_and(over) {
            self.changes.remove(&range);
        }
    }

    /// Whether `range` has left `server` out: it is no voter, and no change that is open makes it one.
    fn leaves_out(&self, range: u64, server: u64, cluster: &MoveBound) -> bool {
        let change = self.changes.get(&range);
        !cluster.names(range, server)
            && change.is_none_or(|change| !change.voters.contains(&server))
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
    /// these. So does a record by which the range leaves the server out, or has it again. Another one
    /// that says who can vote begins nothing anew that runs.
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
            | TraceEvent::RangeRemoved { .. }
            | TraceEvent::RaftChangeAccepted { .. }
            | TraceEvent::RaftChangeGivenUp { .. }
            | TraceEvent::RaftTerm { .. } => None,
            _ => return,
        };
        let mut open = std::mem::take(&mut self.open);
        for ((range, server), stall) in &mut open {
            let party = |node: &u64| node == server || cluster.names(*range, *node);
            let left_out = self.leaves_out(*range, *server, cluster);
            let anew = nodes.as_ref().is_some_and(|all| all.iter().all(party))
                || left_out != stall.left_out;
            let since = stall.since.filter(|_| !anew).unwrap_or(record.at);
            stall.left_out = left_out;
            stall.since = (cluster.a_leader_reaches(*range, *server)).then_some(since);
        }
        self.open = open;
    }
}

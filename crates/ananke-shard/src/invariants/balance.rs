//! SHARD.md §8's balance check: SPEC §4's "balanced within 10 % after node add and remove", read
//! off the trace (Q30).
//!
//! The check judges in *windows*. The scenario names the changes that a window follows: a node
//! added, a node removed, or an instant of a run that does neither. The window opens one bound
//! after the later of that change and the end of the last fault, because a crash alone hands a
//! node's leaders to the others. It ends with the next change, the next fault or the trace. The
//! bound is the scenario's too, measured on the correct system before it is asserted (Q39).
//!
//! In a window each node's replicas and each node's leaders are within 10 % of their means, both
//! edges included, as it opens and after every record. The means are over the nodes that are
//! registered, are not removed and have not lost their store: every replica on an engine that a
//! re-seed built is quarantined, and all of them are to leave it. Where such a replica votes again
//! once it is told (D-316), the node counts again as soon as one has been told and none is left that has
//! not been. A removed node has neither
//! replica nor leader. A cluster that has no replica at all, or no leader, has no mean to be near
//! and is not balanced.
//!
//! **What it does not see.** A trace without a window passes, and the verdict does not say so:
//! [`Balance::windows`] does. A range that has no leader is in no node's count, so it is seen only
//! if that takes a node out of the band. A disk that was made slow is no fault here, since no
//! record says that it is fast again. And a node that is registered once more after its removal
//! is still a removed node: the check takes the later `NodeAdded` for a copy of the first, and
//! fails.
// D-242

use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, NodeId, TraceEvent};
use ananke_raft::steps::{Map, Set};

/// What a window follows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum After {
    /// The first `NodeAdded` of this node.
    Added(u64),
    /// The first `NodeRemoved` of this node.
    Removed(u64),
    /// This instant.
    Instant(Instant),
}

/// A time in which the check judged the cluster.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Window {
    /// The change that it follows.
    pub after: After,
    /// When it opened.
    pub opened: Instant,
    /// How often the cluster was judged in it: once as it opened, unless a record came at that
    /// very instant, and after each record since.
    pub judged: usize,
}

/// A fault that lasts until the trace says that it has ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Fault {
    Down(NodeId),
    Paused(NodeId),
    Partition,
    Blocked(NodeId, NodeId),
    Limited(NodeId, NodeId),
    Held(NodeId, NodeId),
}

/// What the check holds of a node.
#[derive(Clone, Debug, Default)]
struct Node {
    registered: bool,
    removed: bool,
    /// Whether it lost its store. The engine that it has since, a re-seed built.
    reseeded: bool,
    /// The ranges whose replica here has been told since that loss that it votes again. Only a host
    /// whose rebuilt stores vote again traces such a word.
    // D-316
    told: Set<u64>,
    /// The ranges whose replica here says that it stands on a rebuilt store, and has not been told.
    // D-316
    silent: Set<u64>,
    /// The ranges that it has an initialised replica of.
    replicas: Set<u64>,
    /// The ranges whose latest office it has, and that office has not ended.
    // D-248
    leads: Set<u64>,
}

impl Node {
    fn counts(&self) -> bool {
        // D-316: without a word this is what it was, a node that lost its store counts no more.
        let heals = !self.told.is_empty() && self.silent.is_empty();
        self.registered && !self.removed && (!self.reseeded || heals)
    }
}

/// The latest office of a range: the one of the highest term.
#[derive(Clone, Copy, Debug)]
struct Office {
    server: u64,
    term: u64,
    ended: bool,
}

/// The balance check, fed one record at a time.
#[derive(Clone, Debug)]
pub struct Balance {
    bound: Duration,
    after: Vec<After>,
    nodes: Map<u64, Node>,
    offices: Map<u64, Office>,
    /// The latest change of the cluster and when it was, if a window follows it.
    change: Option<(After, Instant)>,
    /// The faults that last.
    faults: Set<Fault>,
    /// When the last fault ended.
    calm: Instant,
    /// Whether the last of `windows` is open.
    open: bool,
    windows: Vec<Window>,
    /// The time of the last record.
    last: Option<Instant>,
    /// Whether a node, a replica or an office has changed since the cluster was last judged. The
    /// verdict on it is the same as long as none has.
    stale: bool,
    violation: Option<String>,
}

impl Balance {
    /// A check of a cluster that starts with the nodes `bootstrap`, which trace no `NodeAdded`. A
    /// window follows each change in `after` that the trace has.
    #[must_use]
    pub fn new(
        bootstrap: impl IntoIterator<Item = u64>,
        bound: Duration,
        after: impl IntoIterator<Item = After>,
    ) -> Self {
        let bootstrap = bootstrap.into_iter().map(|id| {
            let node = Node {
                registered: true,
                ..Node::default()
            };
            (id, node)
        });
        Self {
            bound,
            after: after.into_iter().collect(),
            nodes: bootstrap.collect(),
            offices: Map::default(),
            change: None,
            faults: Set::default(),
            calm: Instant::from_nanos(0),
            open: false,
            windows: Vec::new(),
            last: None,
            stale: true,
            violation: None,
        }
    }

    /// Folds one record. The first violation is kept, and nothing is judged after it.
    pub fn push(&mut self, record: &TraceRecord) {
        if self.violation.is_some() {
            return;
        }
        self.go_on_to(record.at);
        self.fold(record);
        if self.opens().is_some_and(|opens| opens <= record.at) {
            self.judge(record.at);
        } else {
            self.open = false;
        }
    }

    /// Folds records in order.
    pub fn extend<'a>(&mut self, records: impl IntoIterator<Item = &'a TraceRecord>) {
        for record in records {
            self.push(record);
        }
    }

    /// The windows that opened, in order. A scenario asserts that it had each one it named.
    #[must_use]
    pub fn windows(&self) -> &[Window] {
        &self.windows
    }

    /// Whether every state that a window had was within the band.
    ///
    /// # Errors
    ///
    /// The first that was not, with the node and its count.
    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }

    /// When the window after the latest change opens, if no fault comes before it.
    fn opens(&self) -> Option<Instant> {
        let (_, changed) = self.change?;
        if !self.faults.is_empty() {
            return None;
        }
        changed.max(self.calm).checked_add(self.bound)
    }

    /// Goes on from the last record to `now`. The instants on the way that a window follows are
    /// changes as they come.
    fn go_on_to(&mut self, now: Instant) {
        let last = self.last.replace(now);
        let came = self.after.iter().filter_map(|after| match after {
            After::Instant(at) if *at <= now && last.is_none_or(|last| *at > last) => Some(*at),
            _ => None,
        });
        let mut came: Vec<Instant> = came.collect();
        came.sort_unstable();
        for at in came {
            self.open_before(at);
            self.changed(After::Instant(at), at);
        }
        self.open_before(now);
    }

    /// Judges what stands as a window opens, if one opens before `now`. No record says so then.
    fn open_before(&mut self, now: Instant) {
        if let Some(opens) = self.opens()
            && !self.open
            && opens < now
        {
            self.judge(opens);
        }
    }

    /// A window follows `what` if the scenario named it. Otherwise none does until the next change.
    fn changed(&mut self, what: After, at: Instant) {
        self.open = false;
        self.change = self.after.contains(&what).then_some((what, at));
    }

    fn begins(&mut self, fault: Fault) {
        self.faults.insert(fault);
    }

    fn ends(&mut self, fault: Fault, at: Instant) {
        if self.faults.remove(&fault) {
            self.calm = at;
        }
    }

    fn node(&mut self, id: u64) -> &mut Node {
        self.stale = true;
        self.nodes.entry(id).or_default()
    }

    /// Ends the office of `range`, if `server` has it.
    fn stands_down(&mut self, server: u64, range: u64) {
        if let Some(office) = self.offices.get_mut(&range)
            && office.server == server
        {
            office.ended = true;
            // D-248
            self.node(server).leads.remove(&range);
        }
    }

    /// Ends every office of `server`.
    fn leaves_office(&mut self, server: u64) {
        // D-248: its own, and no other.
        for range in std::mem::take(&mut self.node(server).leads) {
            if let Some(office) = self.offices.get_mut(&range) {
                office.ended = true;
            }
        }
    }

    fn fold(&mut self, record: &TraceRecord) {
        let at = record.at;
        let on = record.node.map(|node| u64::from(node.get()));
        match &record.event {
            // Every replica of range 0 traces a registration, so only the first is the change.
            TraceEvent::NodeAdded { node } => {
                let held = self.node(*node);
                if !held.registered && !held.removed {
                    held.registered = true;
                    self.changed(After::Added(*node), at);
                }
            }
            TraceEvent::NodeRemoved { node } => {
                if !std::mem::replace(&mut self.node(*node).removed, true) {
                    self.changed(After::Removed(*node), at);
                }
            }
            TraceEvent::RangeCreated { range, .. } => {
                if let Some(on) = on {
                    self.node(on).replicas.insert(*range);
                }
            }
            TraceEvent::RangeRemoved { range, .. } => {
                if let Some(on) = on {
                    let node = self.node(on);
                    node.replicas.remove(range);
                    node.told.remove(range);
                    node.silent.remove(range);
                    self.stands_down(on, *range);
                }
            }
            // A start names every replica that the node has. A crash can cut the record of a
            // creation or of a deletion.
            TraceEvent::RangesRestated { ranges, .. } => {
                if let Some(on) = on {
                    self.node(on).replicas = ranges.iter().copied().collect();
                }
            }
            TraceEvent::RaftRefused { server, .. } => {
                let node = self.node(*server);
                node.reseeded = true;
                node.replicas.clear();
                node.told.clear();
                node.silent.clear();
                self.leaves_office(*server);
            }
            TraceEvent::RaftReseeded { server, range } => {
                let node = self.node(*server);
                node.reseeded = true;
                // A start says it again of a replica that has been told.
                if !node.told.contains(range) {
                    node.silent.insert(*range);
                }
            }
            // D-316
            TraceEvent::RaftVotesAgain { server, range, .. } => {
                let node = self.node(*server);
                node.told.insert(*range);
                node.silent.remove(range);
            }
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } => {
                // A leader of an older term can take office after that of a newer one.
                if self.offices.get(range).is_none_or(|held| held.term < *term) {
                    let office = Office {
                        server: *server,
                        term: *term,
                        ended: false,
                    };
                    // D-248
                    if let Some(older) = self.offices.insert(*range, office) {
                        self.node(older.server).leads.remove(range);
                    }
                    self.node(*server).leads.insert(*range);
                }
            }
            TraceEvent::RaftTerm {
                server,
                range,
                role,
                ..
            } if *role != "leader" => self.stands_down(*server, *range),
            TraceEvent::RaftRecovered { server, range, .. } => self.stands_down(*server, *range),
            TraceEvent::NodeCrashed { node } => {
                let id = u64::from(node.get());
                self.leaves_office(id);
                // A pause ends with the process that stood still.
                self.ends(Fault::Paused(*node), at);
                // A removed node that has nothing left stops for good, and nobody misses it.
                let held = self.node(id);
                if !held.removed || !held.replicas.is_empty() {
                    self.begins(Fault::Down(*node));
                }
            }
            TraceEvent::NodeRestarted { node } => self.ends(Fault::Down(*node), at),
            TraceEvent::NodePaused { node } => self.begins(Fault::Paused(*node)),
            TraceEvent::NodeResumed { node } => self.ends(Fault::Paused(*node), at),
            TraceEvent::PartitionStarted { .. } => self.begins(Fault::Partition),
            TraceEvent::PartitionHealed { .. } => self.ends(Fault::Partition, at),
            TraceEvent::LinkBlocked { from, to } => self.begins(Fault::Blocked(*from, *to)),
            TraceEvent::LinkUnblocked { from, to } => self.ends(Fault::Blocked(*from, *to), at),
            TraceEvent::LinkLimited { from, to, .. } => self.begins(Fault::Limited(*from, *to)),
            TraceEvent::LinkUnlimited { from, to } => self.ends(Fault::Limited(*from, *to), at),
            TraceEvent::FramesHeld { from, to, .. } => self.begins(Fault::Held(*from, *to)),
            TraceEvent::FramesReleased { from, to, .. } => self.ends(Fault::Held(*from, *to), at),
            _ => {}
        }
    }

    /// Judges the cluster as it stands at `at`, in the window after the latest change.
    fn judge(&mut self, at: Instant) {
        let Some((after, _)) = self.change.filter(|_| self.violation.is_none()) else {
            return;
        };
        if !std::mem::replace(&mut self.open, true) {
            self.windows.push(Window {
                after,
                opened: at,
                judged: 0,
            });
        }
        if let Some(window) = self.windows.last_mut() {
            window.judged += 1;
        }
        if std::mem::take(&mut self.stale) {
            let found = self.unbalanced();
            self.violation = found
                .map(|what| format!("balance: {what}, at {at:?}, in the window after {after:?}"));
        }
    }

    /// What is outside the band, if anything is.
    fn unbalanced(&self) -> Option<String> {
        // D-248: of each node how much it has, which it keeps itself. No range is asked.
        let load = |node: &Node| [node.replicas.len() as u64, node.leads.len() as u64];
        let counted = self.nodes.iter().filter(|(_, node)| node.counts());
        let loads: Vec<(u64, [u64; 2])> = counted.map(|(id, node)| (*id, load(node))).collect();
        let nodes = loads.len() as u64;
        for (which, what) in ["replicas", "leaders"].into_iter().enumerate() {
            let total = loads.iter().map(|(_, load)| load[which]).sum();
            if total == 0 {
                return Some(format!(
                    "there are no {what} on the {nodes} nodes that count"
                ));
            }
            for (id, load) in &loads {
                if !within_a_tenth(load[which], total, nodes) {
                    return Some(format!(
                        "node {id} has {} {what}, outside 10 % of the mean, {total} on {nodes} nodes",
                        load[which]
                    ));
                }
            }
        }
        let mut removed = self.nodes.iter().filter(|(_, node)| node.removed);
        removed.find_map(|(id, node)| {
            let [replicas, leaders] = load(node);
            (replicas + leaders > 0).then(|| {
                format!("node {id} was removed and has {replicas} replicas and {leaders} leaders")
            })
        })
    }
}

/// Whether `count` is within 10 % of `total / nodes`, both edges included: whole numbers only, so
/// that the edges are exact.
const fn within_a_tenth(count: u64, total: u64, nodes: u64) -> bool {
    let scaled = 10 * count * nodes;
    9 * total <= scaled && scaled <= 11 * total
}

#[cfg(test)]
mod tests;

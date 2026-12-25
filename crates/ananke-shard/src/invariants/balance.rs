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
//! edges included, after every record. The means are over the nodes that are registered, are not
//! removed and have not lost their store: every replica on an engine that a re-seed built is
//! quarantined, and all of them are to leave it. A removed node has neither replica nor leader.
//!
//! A trace without a window passes, and the verdict does not say so. [`Balance::windows`] does.
// D-MMM

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, NodeId, TraceEvent};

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
    /// How many states of the cluster were judged in it.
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
    /// The ranges that it has an initialised replica of.
    replicas: BTreeSet<u64>,
}

impl Node {
    const fn counts(&self) -> bool {
        self.registered && !self.removed && !self.reseeded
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
    nodes: BTreeMap<u64, Node>,
    offices: BTreeMap<u64, Office>,
    /// The latest change of the cluster and when it was, if a window follows it.
    change: Option<(After, Instant)>,
    /// The faults that last.
    faults: BTreeSet<Fault>,
    /// When the last fault ended.
    calm: Instant,
    /// Whether the last of `windows` is open.
    open: bool,
    windows: Vec<Window>,
    /// The time of the last record.
    last: Instant,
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
            offices: BTreeMap::new(),
            change: None,
            faults: BTreeSet::new(),
            calm: Instant::from_nanos(0),
            open: false,
            windows: Vec::new(),
            last: Instant::from_nanos(0),
            violation: None,
        }
    }

    /// Folds one record. The first violation is kept, and nothing is judged after it.
    pub fn push(&mut self, record: &TraceRecord) {
        if self.violation.is_some() {
            return;
        }
        self.pass_instants(record.at);
        // What stood when the window opened is judged too, though no record says so then.
        if let Some(opens) = self.opens()
            && !self.open
            && opens < record.at
        {
            self.judge(opens);
        }
        self.fold(record);
        if self.opens().is_some_and(|opens| opens <= record.at) {
            self.judge(record.at);
        } else {
            self.open = false;
        }
        self.last = record.at;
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

    /// Takes the instants that a window follows and that have come by `now` as changes.
    fn pass_instants(&mut self, now: Instant) {
        let last = self.last;
        let passed = self.after.iter().filter_map(|after| match after {
            After::Instant(at) if *at <= now && (*at > last || self.change.is_none()) => Some(*at),
            _ => None,
        });
        if let Some(at) = passed.max() {
            self.changed(After::Instant(at), at);
        }
    }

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
        self.nodes.entry(id).or_default()
    }

    /// Ends the offices of `server`: all of them, or the one of `range`.
    fn leaves_office(&mut self, server: u64, range: Option<u64>) {
        for (of, office) in &mut self.offices {
            if office.server == server && range.is_none_or(|range| range == *of) {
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
                    self.node(on).replicas.remove(range);
                    self.leaves_office(on, Some(*range));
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
                self.leaves_office(*server, None);
            }
            TraceEvent::RaftReseeded { server, .. } => self.node(*server).reseeded = true,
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
                    self.offices.insert(*range, office);
                }
            }
            TraceEvent::RaftTerm {
                server,
                range,
                role,
                ..
            } if *role != "leader" => self.leaves_office(*server, Some(*range)),
            TraceEvent::RaftRecovered { server, range, .. } => {
                self.leaves_office(*server, Some(*range));
            }
            TraceEvent::NodeCrashed { node } => {
                let id = u64::from(node.get());
                self.leaves_office(id, None);
                self.faults.remove(&Fault::Paused(*node));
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
        let Some((after, _)) = self.change else {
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
        self.violation = self.unbalanced().map(|what| {
            format!(
                "balance: {what}, at {at:?}, more than {:?} after {after:?}",
                self.bound
            )
        });
    }

    /// What is outside the band, if anything is.
    fn unbalanced(&self) -> Option<String> {
        let mut leads: BTreeMap<u64, u64> = BTreeMap::new();
        for office in self.offices.values().filter(|office| !office.ended) {
            *leads.entry(office.server).or_default() += 1;
        }
        let load = |id: &u64, node: &Node| {
            let leads = leads.get(id).copied().unwrap_or_default();
            [node.replicas.len() as u64, leads]
        };
        let counted = self.nodes.iter().filter(|(_, node)| node.counts());
        let loads: Vec<(u64, [u64; 2])> = counted.map(|(id, node)| (*id, load(id, node))).collect();
        let nodes = loads.len() as u64;
        for (which, what) in ["replicas", "leaders"].into_iter().enumerate() {
            let total = loads.iter().map(|(_, load)| load[which]).sum();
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
            let [replicas, leaders] = load(id, node);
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

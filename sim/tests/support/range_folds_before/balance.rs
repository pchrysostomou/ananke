use ananke_raft::steps::{Map as BTreeMap, Set as BTreeSet};
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, NodeId, TraceEvent};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum After {
    Added(u64),
    Removed(u64),
    Instant(Instant),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Window {
    pub after: After,
    pub opened: Instant,
    pub judged: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Fault {
    Down(NodeId),
    Paused(NodeId),
    Partition,
    Blocked(NodeId, NodeId),
    Limited(NodeId, NodeId),
    Held(NodeId, NodeId),
}

#[derive(Clone, Debug, Default)]
struct Node {
    registered: bool,
    removed: bool,
    reseeded: bool,
    replicas: BTreeSet<u64>,
}

impl Node {
    const fn counts(&self) -> bool {
        self.registered && !self.removed && !self.reseeded
    }
}

#[derive(Clone, Copy, Debug)]
struct Office {
    server: u64,
    term: u64,
    ended: bool,
}

#[derive(Clone, Debug)]
pub struct Balance {
    bound: Duration,
    after: Vec<After>,
    nodes: BTreeMap<u64, Node>,
    offices: BTreeMap<u64, Office>,
    change: Option<(After, Instant)>,
    faults: BTreeSet<Fault>,
    calm: Instant,
    open: bool,
    windows: Vec<Window>,
    last: Option<Instant>,
    stale: bool,
    violation: Option<String>,
}

impl Balance {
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
            last: None,
            stale: true,
            violation: None,
        }
    }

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

    pub fn extend<'a>(&mut self, records: impl IntoIterator<Item = &'a TraceRecord>) {
        for record in records {
            self.push(record);
        }
    }

    #[must_use]
    pub fn windows(&self) -> &[Window] {
        &self.windows
    }

    pub fn verdict(&self) -> Result<(), String> {
        self.violation.clone().map_or(Ok(()), Err)
    }

    fn opens(&self) -> Option<Instant> {
        let (_, changed) = self.change?;
        if !self.faults.is_empty() {
            return None;
        }
        changed.max(self.calm).checked_add(self.bound)
    }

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

    fn open_before(&mut self, now: Instant) {
        if let Some(opens) = self.opens()
            && !self.open
            && opens < now
        {
            self.judge(opens);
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
        self.stale = true;
        self.nodes.entry(id).or_default()
    }

    fn stands_down(&mut self, server: u64, range: u64) {
        if let Some(office) = self.offices.get_mut(&range)
            && office.server == server
        {
            office.ended = true;
            self.stale = true;
        }
    }

    fn leaves_office(&mut self, server: u64) {
        self.stale = true;
        let offices = self.offices.values_mut();
        for office in offices.filter(|office| office.server == server) {
            office.ended = true;
        }
    }

    fn fold(&mut self, record: &TraceRecord) {
        let at = record.at;
        let on = record.node.map(|node| u64::from(node.get()));
        match &record.event {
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
                    self.stands_down(on, *range);
                }
            }
            TraceEvent::RangesRestated { ranges, .. } => {
                if let Some(on) = on {
                    self.node(on).replicas = ranges.iter().copied().collect();
                }
            }
            TraceEvent::RaftRefused { server, .. } => {
                let node = self.node(*server);
                node.reseeded = true;
                node.replicas.clear();
                self.leaves_office(*server);
            }
            TraceEvent::RaftReseeded { server, .. } => self.node(*server).reseeded = true,
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } => {
                if self.offices.get(range).is_none_or(|held| held.term < *term) {
                    let office = Office {
                        server: *server,
                        term: *term,
                        ended: false,
                    };
                    self.offices.insert(*range, office);
                    self.stale = true;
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
                self.ends(Fault::Paused(*node), at);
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
            let [replicas, leaders] = load(id, node);
            (replicas + leaders > 0).then(|| {
                format!("node {id} was removed and has {replicas} replicas and {leaders} leaders")
            })
        })
    }
}

const fn within_a_tenth(count: u64, total: u64, nodes: u64) -> bool {
    let scaled = 10 * count * nodes;
    9 * total <= scaled && scaled <= 11 * total
}

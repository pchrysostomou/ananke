//! A cluster that gets a node and loses one (SHARD.md §7, §10 and §12; Q9, Q30, Q31): clients read and
//! write all the time and faults come one after another, and the cluster stays correct and ends
//! balanced. It is the second exit criterion of Stage E in small.
//!
//! Nodes 1 to 3 hold 118 user ranges and the two system ranges. Nodes 4 and 5 are registered and hold
//! nothing. The run has three phases ([`Phase`]):
//!
//! 1. the rebalancers spread the 360 replicas over the five nodes, 72 for each;
//! 2. a sixth node is started and registered, and each of the six is to have 60;
//! 3. a node that is no bootstrap node ([`leaver`]) is told to go. It is emptied, and then it is
//!    stopped for good. Each of the five that stay has 72 again.
//!
//! A phase is over when the cluster rests: the replicas and the leaders are even, no move is open, and
//! nothing has moved for [`QUIET`]. So it takes as long as it takes, [`WITHIN`] at most, and [`CALM`] at most after
//! its last fault. After the second phase and after the third the run goes on without a fault until the balance
//! check has asked whether the cluster is even: once with six nodes and once without the one that went.
//!
//! **The faults** are those of [`crate::ranges`]. Messages are lost, doubled and late. A node is cut off
//! from everybody or crashes, one at a time, and each cut heals and each crash has a restart. A crash
//! strikes the node that leads range 0, the node that the phase is about, or any node, in equal parts.
//! They come until the replicas of the phase are in place for the first time, and for [`STRUCK`] at the most:
//! what is not in place by then gets there in the calm. On a quarter of the seeds one node's clock is slow. The
//! faults and the clocks are drawn from streams of their own.
//!
//! **What does not run here.** The timer check, as Q39 says. No client asks for a split or a merge.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Sim, SimConfig, Trace, TraceRecord};
use ananke_env::{Environment, Instant, NodeId, RebalancePhase, TraceEvent};
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::Reply;
use ananke_raft::core::Variants;
use ananke_shard::client::Cache;
use ananke_shard::invariants::balance::{After, Balance};
use ananke_shard::invariants::cap::Cap;
use ananke_shard::range::RangeId;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::{Range, RebalanceConfig, ServerConfig};
use ananke_shard::variant::NodeVariants;
use bytes::Bytes;
use moirae_sched::{Pcg32, Policy};

use super::changes::{Changes, asked_for};
use super::grown::{AT_ONCE, Moved, moves_of};
use super::{Driver, EVERY, even, lead};
use crate::r#move::checked;
use crate::raft::{self, ClientKeys, ClientStats, server_addr};
use crate::ranges::fixture::{Cluster, add, remove, start};
use crate::ranges::{FIRST_RANGE, NODES, ROOT_RANGE, SNAPSHOT_THRESHOLD, server_config_of};

/// How many user ranges there are. With the two system ranges they have 72 replicas for each of five
/// nodes and 60 for each of six.
pub const USER_RANGES: u64 = 118;
/// How many a run has that is there for its code and not for its size: 18 replicas for each of five nodes,
/// and 15 for each of six.
pub const FEW: u64 = 28;
/// How many nodes there are at first.
pub const AT_FIRST: u64 = super::five::ALL;
/// How many there are once the sixth has joined.
pub const ALL: u64 = AT_FIRST + 1;
/// How many clients read and write.
pub const CLIENTS: u64 = 3;
/// How many voters each range has whenever nothing moves.
pub const FACTOR: usize = 3;
/// How many moves to one node a rebalancer may have under way at once: the part that a receiver has in the
/// policy's `per_node`.
pub const TO_EACH: usize = 2;
/// How long after a node's start its rebalancer begins. Nodes 4 and 5 are registered by then.
pub const WAIT: Duration = Duration::from_secs(3);
/// How long nothing has moved when the driver calls it rest: fifteen rounds of the rebalancer.
pub const QUIET: Duration = Duration::from_millis(1_500);
/// How long after their begin the rebalancers may take to fill nodes 4 and 5. The balance check has one
/// bound for all changes, and more replicas move here than in the other two phases together. On 200 seeds
/// without faults it took 22.0 s at the most, and this is a quarter more.
pub const FILLING: Duration = Duration::from_secs(28);
/// How long after its begin the last fault of a phase is over at the latest. A correct cluster can miss any
/// bound on a stretch that has faults without end, for each of them can throw it back. So each phase has a last
/// fault, also where its replicas are not in place yet, and [`CALM`] asks for its rest from there. A run of this
/// size is stopped by [`WITHIN`] before that, so this end acts only where the same phases are given longer, as a
/// thousand ranges need it.
pub const STRUCK: Duration = Duration::from_secs(90);
/// How long a phase may take at the most. A run in which one takes longer is stopped, and says so. On the first
/// thousand seeds with faults the longest took 62.5 s, and this is a quarter more.
pub const WITHIN: Duration = Duration::from_secs(79);
/// How long after the last fault of a phase the cluster may take to come to rest. A run in which it takes longer
/// is stopped, and says so. A phase without a fault is held to [`WITHIN`] alone. On the first thousand seeds it
/// took 13.4 s at the most, and this is a quarter more.
pub const CALM: Duration = Duration::from_secs(17);
/// How long a fault lasts at the most.
const LONGEST: Duration = Duration::from_millis(600);
/// How many records a run may have, the polls of a lean one among them (D-264). The longest of the first
/// thousand seeds had 5.3 million, and this is a quarter more, to the next million.
pub const RECORDS: usize = 7_000_000;
/// How often the driver looks at the trace.
const SLICE: Duration = Duration::from_millis(20);

/// The node that an operator takes out in the run of `seed`: 4, 5, or the one that has just joined.
#[must_use]
pub const fn leaver(seed: u64) -> u64 {
    NODES + 1 + seed % (ALL - NODES)
}

/// A phase of a run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Phase {
    /// When it began: with the rebalancers, with the sixth node's record in the register, or with the
    /// operator's word that a node is to go.
    pub began: Instant,
    /// When its last fault had ended, or when it began if it had none.
    pub calm: Instant,
    /// When every replica was where it is to be, for the first time.
    pub placed: Option<Instant>,
    /// From when it was spared any further fault although its replicas were not in place, for [`STRUCK`] was
    /// about to end. `None` if they came there under the faults.
    pub spared: Option<Instant>,
    /// When the driver found the cluster at rest.
    pub rested: Option<Instant>,
}

impl Phase {
    /// Whether every replica was where it is to be before the faults stopped for good, and how long after the
    /// last fault the cluster was at rest. `None` for a phase without a fault and for one without rest.
    #[must_use]
    pub fn came_to_rest(&self) -> Option<(bool, Duration)> {
        let rested = self.rested.filter(|_| self.calm > self.began)?;
        Some((self.spared.is_none(), rested.duration_since(self.calm)))
    }
}

/// What a fault does to a node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// It crashes and starts again on what its disk holds.
    Crash,
    /// It is cut off from every other node, the clients and the operator among them.
    Cut,
}

/// A fault that struck the run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fault {
    /// In which phase, from 0 on.
    pub phase: usize,
    /// What it did.
    pub kind: Kind,
    /// To which node.
    pub node: u64,
    /// Whether that node led range 0 then, so that its rebalancer was the one at work.
    pub office: bool,
    /// How many moves were open then.
    pub open: usize,
    /// From when.
    pub from: Instant,
    /// Until when.
    pub until: Instant,
}

/// One run.
#[derive(Clone, Debug, Default)]
pub struct Run {
    /// Its seed.
    pub seed: u64,
    /// How many user ranges it has: [`USER_RANGES`], or [`FEW`].
    pub ranges: u64,
    /// Whether the simulator scheduled it uniformly. Only then a check about time is asked (D-242).
    pub uniform: bool,
    /// The node whose clock is slow, and by how many millionths.
    pub slow: Option<(u64, i64)>,
    /// The node that joined.
    pub joined: u64,
    /// How long after [`WAIT`] the cluster is even for the first time.
    pub filled: Duration,
    /// The node that an operator took out.
    pub leaver: u64,
    /// Its phases, up to the one in which it was stopped.
    pub phases: Vec<Phase>,
    /// Its faults, in order.
    pub faults: Vec<Fault>,
    /// What its clients did.
    pub clients: ClientStats,
    /// Its trace.
    pub records: Trace,
    /// How many records it had, the polls that a lean trace leaves out among them: what [`RECORDS`] bounds.
    pub counted: usize,
    /// Why the driver stopped it, if it did.
    pub stopped: Option<String>,
}

/// The user ranges, each of one key: `k000` to `k001` and so on.
fn user_ranges(count: u64) -> Vec<Range> {
    let ranges = (0..count).map(|n| Range {
        id: RangeId(FIRST_RANGE + n),
        start: key(n),
        end: key(n + 1),
    });
    ranges.collect()
}

/// The key that the clients draw as `n`, which is the first of a range.
fn key(n: u64) -> Bytes {
    Bytes::from(format!("k{n:03}"))
}

/// The range that a client sends `key` to when it can not ask where the key is.
fn range_of_key(key: &Bytes) -> u64 {
    let digits = key
        .get(1..)
        .and_then(|digits| std::str::from_utf8(digits).ok());
    let n = digits.and_then(|digits| digits.parse::<u64>().ok());
    FIRST_RANGE + n.expect("a client's key is one of `key`'s")
}

/// Node `id`'s configuration. All six have it from the first, and the sixth starts later.
fn config(id: u64, ranges: u64, variants: RangeVariants) -> ServerConfig {
    let (raft, node) = (Variants::correct(), NodeVariants::correct());
    let mut config = server_config_of(
        id,
        raft,
        node,
        variants,
        user_ranges(ranges),
        SNAPSHOT_THRESHOLD,
    );
    config.rebalance = Some(RebalanceConfig {
        every: EVERY,
        wait: WAIT,
        ..RebalanceConfig::default()
    });
    config
}

/// A time from `least` to `most` milliseconds.
fn ms(rng: &mut Pcg32, least: u64, most: u64) -> Duration {
    Duration::from_millis(least + rng.below(most - least + 1))
}

/// What the driver has read off the trace, for its question whether the cluster rests.
struct View {
    /// The voters of each range, by the latest descriptor that some replica had, and its generation.
    voters: BTreeMap<u64, (u64, BTreeSet<u64>)>,
    /// The moves that a rebalancer has begun and not ended, by its node and the range.
    open: BTreeSet<(u64, u64)>,
    /// The nodes that were called empty.
    drained: BTreeSet<u64>,
    /// When something last moved.
    moved: Instant,
}

impl View {
    const fn new() -> Self {
        Self {
            voters: BTreeMap::new(),
            open: BTreeSet::new(),
            drained: BTreeSet::new(),
            moved: Instant::ZERO,
        }
    }

    fn take(&mut self, record: &TraceRecord) {
        match &record.event {
            TraceEvent::RangeCreated {
                range,
                generation,
                voters,
                ..
            }
            | TraceEvent::RangeDescriptor {
                range,
                generation,
                voters,
                ..
            } => {
                let held = self.voters.get(range);
                if held.is_none_or(|(held, _)| held < generation) {
                    let voters = voters.iter().copied().collect();
                    self.voters.insert(*range, (*generation, voters));
                    self.moved = record.at;
                }
            }
            TraceEvent::RebalanceMove { range, phase, .. } => {
                if let Some(by) = record.node {
                    let of = (u64::from(by.get()), *range);
                    if *phase == RebalancePhase::Began {
                        self.open.insert(of);
                    } else {
                        self.open.remove(&of);
                    }
                }
                self.moved = record.at;
            }
            // Nobody says how the moves of a rebalancer end whose node crashed.
            TraceEvent::NodeCrashed { node } => {
                let node = u64::from(node.get());
                self.open.retain(|(by, _)| *by != node);
            }
            TraceEvent::NodeDrained { node } => {
                self.drained.insert(*node);
            }
            TraceEvent::LeaderTransferDecided { .. }
            | TraceEvent::RaftLeader { .. }
            | TraceEvent::RaftChangeAccepted { .. } => self.moved = record.at,
            _ => {}
        }
    }

    /// Whether the replicas are even on `nodes`, and no range names another node.
    fn placed(&self, nodes: &BTreeSet<u64>) -> bool {
        let voters = self.voters.values().flat_map(|(_, voters)| voters.iter());
        let held = counted(nodes, voters.copied());
        held.len() == nodes.len() && even(&held)
    }
}

/// How often each of `nodes` is among `named`, and each other node that is.
fn counted(nodes: &BTreeSet<u64>, named: impl Iterator<Item = u64>) -> BTreeMap<u64, usize> {
    let mut counted: BTreeMap<u64, usize> = nodes.iter().map(|node| (*node, 0)).collect();
    for node in named {
        *counted.entry(node).or_default() += 1;
    }
    counted
}

/// What the size of a run sets: the node that joins, how long a phase may last, and when a trace is too long.
#[derive(Clone, Copy)]
pub(super) struct Size {
    /// The node that joins.
    pub(super) newcomer: u64,
    /// For how long after a phase began its faults may go on.
    pub(super) struck: Duration,
    /// How long a phase may last.
    pub(super) within: Duration,
    /// How long it may last after its last fault.
    pub(super) calm: Duration,
    /// Why the run is stopped, once its trace is too long.
    pub(super) over: fn(&Sim) -> Option<String>,
}

/// That of the runs that this file makes.
const SIX: Size = Size {
    newcomer: ALL,
    struck: STRUCK,
    within: WITHIN,
    calm: CALM,
    over: |sim| crate::lean::over_the_cap(sim, RECORDS),
};

/// A run while it goes on.
pub(super) struct Life {
    driver: Driver,
    size: Size,
    clients: Vec<NodeId>,
    /// Where the faults are drawn from, in a run that has them.
    rng: Option<Pcg32>,
    view: View,
    phases: Vec<Phase>,
    faults: Vec<Fault>,
    /// The nodes that run, or will again once the fault that strikes is over.
    nodes: BTreeSet<u64>,
    stopped: Option<String>,
}

impl Life {
    /// The rest of a run that has come to `cluster` with the servers `nodes`, and that `stopped` has ended if it
    /// says why. With `rng` its phases have faults.
    pub(super) fn after(
        cluster: Cluster,
        size: Size,
        nodes: BTreeSet<u64>,
        clients: Vec<NodeId>,
        rng: Option<Pcg32>,
        stopped: Option<String>,
    ) -> Self {
        Self {
            driver: Driver::new(cluster),
            size,
            clients,
            rng,
            view: View::new(),
            phases: Vec::new(),
            faults: Vec::new(),
            nodes,
            stopped,
        }
    }

    /// The simulation, for whoever watches the run.
    pub(super) const fn sim(&self) -> &Sim {
        &self.driver.cluster.sim
    }

    /// The newcomer starts and is registered, and the cluster evens itself out over it too.
    pub(super) fn joins(&mut self, afterwards: Duration) {
        if self.stopped.is_some() {
            return;
        }
        let newcomer = self.size.newcomer;
        let (at, config) = self.driver.cluster.node(newcomer);
        start(&self.driver.cluster.sim, at, config);
        self.nodes.insert(newcomer);
        let (began, address) = (self.now(), server_addr(newcomer));
        self.command(&add(newcomer, address), &address.to_string());
        let all = self.nodes.clone();
        self.phase(began, &all, Some(newcomer));
        self.stay_calm(afterwards);
    }

    /// An operator takes `leaver` out. Once it is called empty and the others are even, it is stopped for good.
    pub(super) fn leaves(&mut self, leaver: u64, afterwards: Duration) {
        if self.stopped.is_some() {
            return;
        }
        let (began, address) = (self.now(), server_addr(leaver));
        self.command(&remove(leaver, address), &format!("draining {address} 2"));
        let stay = self.nodes.iter().copied().filter(|node| *node != leaver);
        let stay: BTreeSet<u64> = stay.collect();
        self.phase(began, &stay, Some(leaver));
        if self.stopped.is_none() {
            let (at, _) = self.driver.cluster.node(leaver);
            self.driver.cluster.sim.crash(at);
            self.nodes.remove(&leaver);
            self.stay_calm(afterwards);
        }
    }

    /// The run is over: `run` with what this has of it.
    pub(super) fn over(self, run: Run) -> Run {
        let counted = self.driver.cluster.sim.whole_trace_len();
        let (_, records) = self.driver.cluster.sim.finish();
        Run {
            phases: self.phases,
            faults: self.faults,
            records,
            counted,
            stopped: self.stopped,
            ..run
        }
    }

    fn now(&self) -> Instant {
        self.driver.now()
    }

    /// Lets the run go on for `duration`, and reads what its trace has got. A run that was stopped
    /// stands still.
    fn go(&mut self, duration: Duration) {
        let end = self.now() + duration;
        while self.stopped.is_none() && self.now() < end {
            let slice = end.duration_since(self.now()).min(SLICE);
            let driver = &mut self.driver;
            driver.cluster.sim.run_for(slice);
            let new = driver.cluster.sim.trace_from(driver.read);
            driver.read += new.len();
            for record in &new {
                lead(&mut driver.leaders, record);
                self.view.take(record);
            }
            self.stopped = (self.size.over)(&driver.cluster.sim);
        }
    }

    /// Has range 0 take `command`, and waits until it answers `wanted`. A message can be lost and a
    /// leader can be away, so the operator asks again. The command names the record that it replaces, so
    /// it takes effect once, and a second one is answered with the record as it is.
    fn command(&mut self, command: &Command, wanted: &str) {
        let wanted = Reply::Outcome(Outcome::Value(Some(Bytes::from(wanted.to_owned()))));
        let mut said = None;
        for _ in 0..100 {
            let leader = self.driver.leaders.get(&ROOT_RANGE);
            let at = server_addr(leader.map_or(1, |(leader, _)| *leader));
            let cluster = &mut self.driver.cluster;
            let (_, answer) = cluster.send_at(ROOT_RANGE, command.clone(), at);
            self.go(Duration::from_millis(300));
            let answer = answer.lock().expect("the operator's answer").take();
            if answer.as_ref() == Some(&wanted) || self.stopped.is_some() {
                return;
            }
            said = answer.or(said);
        }
        self.stopped = Some(format!("range 0 did not take {command:?}: {said:?}"));
    }

    /// Whether the replicas and the leaders are even on `nodes`, no move is open, and nothing has moved
    /// for [`QUIET`].
    fn rests(&self, nodes: &BTreeSet<u64>) -> bool {
        let leaders = self.driver.leaders.values().map(|(leader, _)| *leader);
        let led = counted(nodes, leaders);
        self.view.open.is_empty()
            && self.now() >= self.view.moved + QUIET
            && self.view.placed(nodes)
            && led.len() == nodes.len()
            && even(&led)
    }

    /// A phase that began at `began`, in which the replicas are to come to `goal`, and that is about
    /// node `about` if it is about one. It has its faults, for [`STRUCK`] at the most, and then the driver
    /// waits for rest.
    fn phase(&mut self, began: Instant, goal: &BTreeSet<u64>, about: Option<u64>) {
        let index = self.phases.len();
        let (within, calm) = (self.size.within, self.size.calm);
        self.go(began.max(self.now()).duration_since(self.now()));
        let mut phase = Phase {
            began,
            calm: began,
            placed: None,
            spared: None,
            rested: None,
        };
        // A fault that begins later than this could last longer than the phase may have any.
        let latest = began + self.size.struck.saturating_sub(LONGEST + SLICE);
        while self.stopped.is_none() && phase.rested.is_none() {
            if self.view.placed(goal) {
                phase.placed.get_or_insert(self.now());
            }
            if self.rng.is_some() && phase.placed.is_none() && self.now() >= latest {
                phase.spared.get_or_insert(self.now());
            }
            let struck = phase.placed.is_none() && phase.spared.is_none();
            let gap = self.rng.as_mut().filter(|_| struck);
            if let Some(gap) = gap.map(|rng| ms(rng, 500, 2_500)) {
                let end = self.now() + gap;
                let until = end.min(latest);
                while self.stopped.is_none() && self.now() < until && !self.view.placed(goal) {
                    self.go(SLICE);
                }
                if self.now() >= end {
                    self.strike(index, about);
                    phase.calm = self.now();
                }
            } else {
                self.go(SLICE);
                let left = about.filter(|node| !goal.contains(node));
                let said = left.is_none_or(|node| self.view.drained.contains(&node));
                phase.rested = (said && self.rests(goal)).then(|| self.now());
            }
            let since_the_last = phase.calm > began && self.now() > phase.calm + calm;
            let late = self.now() > began + within || since_the_last;
            if late && self.stopped.is_none() && phase.rested.is_none() {
                let led = counted(
                    goal,
                    self.driver.leaders.values().map(|(leader, _)| *leader),
                );
                let voters = self.view.voters.values().flat_map(|(_, voters)| voters);
                self.stopped = Some(format!(
                    "no rest in phase {index} within {within:?}, or within {calm:?} of its last fault: {phase:?}, \
                     replicas {:?}, leaders {led:?}, open {:?}, last moved {:?}, called empty {:?}",
                    counted(goal, voters.copied()),
                    self.view.open,
                    self.view.moved,
                    self.view.drained
                ));
            }
        }
        self.phases.push(phase);
    }

    /// Goes on for [`QUIET`], and until `afterwards` has passed since the last fault of the phase that has
    /// just ended, or since it began if it had none.
    fn stay_calm(&mut self, afterwards: Duration) {
        let calm = self.phases.last().map_or(self.now(), |phase| phase.calm);
        let end = (self.now() + QUIET).max(calm + afterwards);
        self.go(end.duration_since(self.now()));
    }

    /// The next fault. It is over when this returns.
    fn strike(&mut self, phase: usize, about: Option<u64>) {
        let nodes: Vec<u64> = self.nodes.iter().copied().collect();
        let root = self.driver.leader(ROOT_RANGE);
        let rng = self.rng.as_mut().expect("a run with faults");
        let any = nodes[usize::try_from(rng.below(nodes.len() as u64)).expect("small")];
        let longest = u64::try_from(LONGEST.as_millis()).expect("small");
        let (kind, node, lasts) = match rng.below(4) {
            0 => (Kind::Cut, any, ms(rng, 150, longest)),
            // The leader of a range, as in `sim/ranges.rs`: a node is struck as often as it leads.
            1 => {
                let led = self.driver.leaders.range(FIRST_RANGE..);
                let led: Vec<u64> = led.map(|(_, (leader, _))| *leader).collect();
                let at = usize::try_from(rng.below(led.len() as u64)).expect("small");
                (Kind::Cut, led[at], ms(rng, 150, longest))
            }
            _ => {
                let node = match rng.below(3) {
                    0 => root,
                    1 => about.unwrap_or(any),
                    _ => any,
                };
                (Kind::Crash, node, ms(rng, 100, 400))
            }
        };
        let (from, open) = (self.now(), self.view.open.len());
        let (at, config) = self.driver.cluster.node(node);
        if kind == Kind::Crash {
            self.driver.cluster.sim.crash(at);
        } else {
            let nodes = self.driver.cluster.nodes.iter().map(|(node, _)| *node);
            let others = nodes.chain(self.clients.iter().copied());
            let others = others.chain([self.driver.cluster.operator]);
            let others: Vec<NodeId> = others.filter(|other| *other != at).collect();
            self.driver.cluster.sim.partition(&[at], &others);
        }
        self.go(lasts);
        if kind == Kind::Crash {
            self.driver.cluster.sim.restart(at);
            start(&self.driver.cluster.sim, at, config);
        } else {
            self.driver.cluster.sim.heal();
        }
        self.faults.push(Fault {
            phase,
            kind,
            node,
            office: node == root,
            open,
            from,
            until: self.now(),
        });
    }
}

/// The run of `seed`, with `faults` or without. Before the operator takes a node out, and at the end, it goes
/// on until `afterwards` has passed since the last fault and the last change of the nodes, and for [`QUIET`]
/// after the phase at least.
///
/// # Panics
///
/// If a node stops on an error.
#[must_use]
pub fn run(seed: u64, faults: bool, variants: RangeVariants, afterwards: Duration) -> Run {
    run_of(USER_RANGES, seed, faults, variants, afterwards)
}

/// [`run`] with another number of user ranges.
///
/// # Panics
///
/// If a node stops on an error.
#[must_use]
pub fn run_of(
    ranges: u64,
    seed: u64,
    faults: bool,
    variants: RangeVariants,
    afterwards: Duration,
) -> Run {
    let mut simulation = SimConfig::new(seed);
    simulation.lean = crate::lean::chosen();
    simulation.fs.latency_min = Duration::from_micros(100);
    simulation.fs.latency_max = Duration::from_millis(2);
    if faults {
        simulation.net.p_drop = 0.05;
        simulation.net.p_duplicate = 0.05;
        simulation.net.delay_min = Duration::from_millis(1);
        simulation.net.delay_max = Duration::from_millis(10);
    }
    simulation.run_length_hint = SimConfig::run_length_hint_for(
        u32::try_from(ALL + CLIENTS).expect("small"),
        Duration::from_secs(120),
    );
    let mut clocks = moirae_sched::stream(seed, "balance-clocks");
    let slow = (faults && seed % 4 == 3).then(|| {
        let by = i64::try_from(2_000 + clocks.below(98_001)).expect("small");
        (1 + clocks.below(ALL), by)
    });
    let mut sim = Sim::with_panic_decoder(simulation, &ananke_shard::frame::studio);
    let nodes = (1..=ALL).map(|id| {
        let drift = slow
            .filter(|(node, _)| *node == id)
            .map_or(0, |(_, by)| -by);
        (
            sim.add_node_with_clock(0, drift),
            config(id, ranges, variants),
        )
    });
    let nodes: Vec<(NodeId, ServerConfig)> = nodes.collect();
    for (at, config) in nodes.iter().take(usize::try_from(AT_FIRST).expect("small")) {
        start(&sim, *at, config.clone());
    }
    let operator = sim.add_node();
    let clients: Vec<NodeId> = (0..CLIENTS).map(|_| sim.add_node()).collect();
    let uniform = sim.policy() == Policy::Uniform;
    let cluster = Cluster {
        sim,
        nodes,
        operator,
        seq: 0,
        named: false,
    };
    let rng = faults.then(|| moirae_sched::stream(seed, "balance-faults"));
    let at_first = (1..=AT_FIRST).collect();
    let mut life = Life::after(cluster, SIX, at_first, clients, rng, None);
    // Every range elects.
    life.go(Duration::from_secs(1));
    let stats: Vec<Arc<Mutex<ClientStats>>> = life.clients.iter().map(|_| Arc::default()).collect();
    for ((n, at), stats) in (1..).zip(&life.clients).zip(&stats) {
        let (env, stats) = (life.driver.cluster.sim.env(*at), Arc::clone(stats));
        let keys = ClientKeys {
            count: ranges,
            name: key,
            fallback: range_of_key,
        };
        let (inner, correct) = (env.clone(), RangeVariants::correct());
        env.spawn("client", async move {
            let (node, cache) = (raft::Cluster::Node, Cache::new());
            raft::client_over(node, inner, n, ALL, stats, correct, keys, cache).await;
        });
    }
    for node in NODES + 1..=AT_FIRST {
        let address = server_addr(node);
        life.command(&add(node, address), &address.to_string());
    }

    let first: BTreeSet<u64> = (1..=AT_FIRST).collect();
    life.phase(Instant::ZERO + WAIT, &first, None);

    life.joins(afterwards);
    let leaver = leaver(seed);
    life.leaves(leaver, afterwards);

    let mut total = ClientStats::default();
    for one in &stats {
        total.add(&one.lock().expect("the clients' figures"));
    }
    let run = Run {
        seed,
        ranges,
        uniform,
        slow,
        joined: ALL,
        filled: FILLING,
        leaver,
        clients: total,
        ..Run::default()
    };
    life.over(run)
}

impl Run {
    /// The moves that the rebalancers began, in order, each with its end.
    #[must_use]
    pub fn moves(&self) -> Vec<Moved> {
        moves_of(&self.records)
    }

    /// How long after the last fault of the run, or after the operator's word if that was later, the last
    /// replica moved, the last hand-over was decided and the last leader was elected.
    #[must_use]
    pub fn settled_in(&self) -> Duration {
        let calm = self.phases.last().map_or(Instant::ZERO, |phase| phase.calm);
        let moves = |event: &TraceEvent| {
            matches!(
                event,
                TraceEvent::RebalanceMove { .. }
                    | TraceEvent::LeaderTransferDecided { .. }
                    | TraceEvent::RaftLeader { .. }
            )
        };
        let last = self.records.iter().rfind(|record| moves(&record.event));
        last.map_or(Duration::ZERO, |last| last.at.max(calm) - calm)
    }

    /// The cap on moves (Q31) over the whole run: [`AT_ONCE`] of one rebalancer, and [`TO_EACH`] of them to
    /// one node.
    #[must_use]
    pub fn cap(&self) -> Cap {
        let mut cap = Cap::new(AT_ONCE).to_each(TO_EACH);
        cap.extend(self.records.iter());
        cap
    }

    /// The crashes that a run of this kind is for, each with whether this one had it while moves were
    /// open: of the node whose rebalancer was at work, in each phase; of the node that had just joined,
    /// and of the node that was to go.
    #[must_use]
    pub fn met(&self) -> [(&'static str, bool); 5] {
        let struck = |phase: usize, which: &dyn Fn(&Fault) -> bool| {
            let mut crashes = (self.faults.iter()).filter(|fault| {
                fault.kind == Kind::Crash && fault.phase == phase && fault.open > 0
            });
            crashes.any(which)
        };
        let office: &dyn Fn(&Fault) -> bool = &|fault| fault.office;
        [
            ("the rebalancer's node as five fill", struck(0, office)),
            ("the rebalancer's node as six fill", struck(1, office)),
            ("the rebalancer's node as one empties", struck(2, office)),
            (
                "the node that has joined",
                struck(1, &|fault| fault.node == self.joined),
            ),
            (
                "the node that is to go",
                struck(2, &|fault| fault.node == self.leaver),
            ),
        ]
    }

    /// Whether no move and no change of voters is left open at the end, but for a move whose rebalancer
    /// crashed: nobody says how that one ended, and its change has an end all the same.
    fn nothing_hangs(&self) -> Result<(), String> {
        let crashed: BTreeMap<u64, Instant> = (self.faults.iter())
            .filter(|fault| fault.kind == Kind::Crash)
            .map(|fault| (fault.node, fault.from))
            .collect();
        let silenced = |moved: &Moved| crashed.get(&moved.by).is_some_and(|at| moved.began <= *at);
        let mut moves = self.moves().into_iter();
        if let Some(open) = moves.find(|moved| moved.ended.is_none() && !silenced(moved)) {
            return Err(format!("a move has no end: {open:?}"));
        }
        Changes::of(&self.records).verdict()
    }

    /// The cluster at the end: every range has [`FACTOR`] voters and is led by one of them, none names the
    /// node that went, and range 0 has that node's record as one that is to go.
    fn ends_whole(&self) -> Result<(), String> {
        let (mut view, mut leaders) = (View::new(), BTreeMap::new());
        let mut removed = BTreeSet::new();
        for record in self.records.iter() {
            view.take(record);
            lead(&mut leaders, record);
            if let TraceEvent::NodeRemoved { node } = record.event {
                removed.insert(node);
            }
        }
        let (gone, ranges) = (self.leaver, self.ranges + FIRST_RANGE);
        if removed != BTreeSet::from([gone]) || !view.drained.contains(&gone) {
            return Err(format!(
                "node {gone} was to go: {removed:?} were taken out and {:?} called empty",
                view.drained
            ));
        }
        if view.voters.len() as u64 != ranges {
            return Err(format!("{} ranges, not {ranges}", view.voters.len()));
        }
        let wrong = view.voters.iter().find(|(range, (_, voters))| {
            let leader = leaders.get(range).map(|(leader, _)| *leader);
            voters.len() != FACTOR
                || voters.contains(&gone)
                || leader.is_none_or(|leader| !voters.contains(&leader))
        });
        wrong.map_or(Ok(()), |(range, (_, voters))| {
            let leader = leaders.get(range);
            Err(format!(
                "range {range} ends on {voters:?}, led by {leader:?}"
            ))
        })
    }

    /// What the windows of the balance check follow: the instant that is `bound` before the end of
    /// [`FILLING`], the sixth node's record and the word that a node is to go. A cluster that is filled sooner
    /// gets its sixth node before that instant. The instant then stands where the second phase begins, for a
    /// change that came after the record would end the record's window before it opens.
    fn changes(&self, bound: Duration) -> [After; 3] {
        let began = Instant::ZERO + WAIT + self.filled.saturating_sub(bound);
        let joins = self.phases.get(1).map_or(began, |phase| phase.began);
        [
            After::Instant(began.min(joins)),
            After::Added(self.joined),
            After::Removed(self.leaver),
        ]
    }

    fn balance(&self, bound: Duration) -> Balance {
        let mut balance = Balance::new(1..=NODES, bound, self.changes(bound));
        balance.extend(self.records.iter());
        balance
    }

    /// Whether the balance check says of this run what a second reading of the whole trace says of it
    /// ([`super::reread`]).
    ///
    /// # Errors
    ///
    /// What the two say, if it is not the same.
    pub fn read_twice(&self, bound: Duration) -> Result<(), String> {
        let asked = (NODES, bound, &self.changes(bound)[..]);
        super::reread::agrees(&self.balance(bound), asked, &self.records)
    }

    /// The balance check of SHARD.md §8, `bound` after the last fault and the last change of the nodes, and
    /// [`FILLING`] after the rebalancers began. Two windows have to open: the one after the sixth node was
    /// added, and the one after a node was taken out, which has to be open at the end.
    ///
    /// # Errors
    ///
    /// What is out of balance, or which window did not open.
    pub fn balanced(&self, bound: Duration) -> Result<(), String> {
        let [_, added, removed] = self.changes(bound);
        let balance = self.balance(bound);
        let windows = balance.windows();
        let both = windows.iter().any(|window| window.after == added)
            && windows.last().is_some_and(|window| window.after == removed);
        let judged = balance.verdict().and_then(|()| {
            let missing = || format!("no window after {added:?}, or none at the end: {windows:?}");
            both.then_some(()).ok_or_else(missing)
        });
        judged.map_err(|what| format!("seed {}: {what}", self.seed))
    }

    /// Every check that is asked on every seed, by its name, with its verdict: that the driver did not stop
    /// the run; every check of the range layer and of Raft with the re-add window; that each key is
    /// linearizable; the cap on moves; that each change of voters was asked for; that nothing hangs;
    /// and the cluster as it is at the end.
    #[must_use]
    pub fn verdicts(&self) -> Vec<(&'static str, Result<(), String>)> {
        let stopped = self.stopped.clone().map_or(Ok(()), Err);
        let history = crate::lin::History::from_trace(&self.records);
        let linearizable = crate::lin::check(&history).map_err(|why| why.to_string());
        vec![
            ("driver", stopped),
            ("checks", checked(self.seed, &self.records).map(|_| ())),
            ("linearizable", linearizable),
            ("cap", self.cap().verdict()),
            ("asked for", asked_for(&self.records)),
            ("hangs", self.nothing_hangs()),
            ("end", self.ends_whole()),
        ]
    }

    /// The run's figures in one line, for a measurement.
    #[must_use]
    pub fn figures(&self) -> String {
        let ms = |at: Instant| at.as_nanos() / 1_000_000;
        let moves = self.moves();
        let phases = self.phases.iter().enumerate().map(|(index, phase)| {
            let next = self.phases.get(index + 1).map(|next| next.began);
            let within = |at: Instant| at >= phase.began && next.is_none_or(|next| at < next);
            let begun: Vec<&Moved> = moves.iter().filter(|moved| within(moved.began)).collect();
            let ended = |how| {
                let how = |moved: &&&Moved| moved.ended.is_some_and(|(_, ended)| ended == how);
                begun.iter().filter(how).count()
            };
            let handed = self.records.iter().filter(|record| {
                within(record.at) && matches!(record.event, TraceEvent::LeaderTransferDecided { .. })
            });
            let faults = self.faults.iter().filter(|fault| fault.phase == index);
            let (crashes, cuts): (Vec<&Fault>, Vec<&Fault>) =
                faults.partition(|fault| fault.kind == Kind::Crash);
            format!(
                "[began {} placed {:?} rested {:?} moves {} done {} given up {} handed {} crashes {} cuts {} \
                 last fault {} spared {}]",
                ms(phase.began),
                phase.placed.map(|at| ms(at) - ms(phase.began)),
                phase.rested.map(|at| ms(at) - ms(phase.began)),
                begun.len(),
                ended(RebalancePhase::Done),
                ended(RebalancePhase::Abandoned),
                handed.count(),
                crashes.len(),
                cuts.len(),
                ms(phase.calm) - ms(phase.began),
                phase.spared.is_some(),
            )
        });
        let phases: Vec<String> = phases.collect();
        let cap = self.cap();
        format!(
            "X {} uniform {} slow {:?} leaver {} records {} with polls {} end {} settled {} moves in all {} to one {:?} \
             off one {} client ops {} {}",
            self.seed,
            self.uniform,
            self.slow,
            self.leaver,
            self.records.len(),
            self.counted,
            self.records.last().map_or(0, |last| ms(last.at)),
            self.settled_in().as_millis(),
            cap.most_in_all(),
            cap.most_to_one(),
            cap.most_off_one(),
            self.clients.completed,
            phases.join(" "),
        )
    }
}

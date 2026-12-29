//! `sim/balance.rs` (SHARD.md §7 and §10; Q29, Q31): the rebalancer's task spreads the leaders of a
//! cluster over its nodes.
//!
//! Three nodes hold 58 user ranges and the two system ranges, each with a replica on every node.
//! While the rebalancers still wait ([`WAIT`]), the driver has every user range handed over to one
//! node. Then they begin, and nobody but them hands anything over. Sixty leaders on three nodes are
//! twenty for each ([`SHARE`]). What else happens to the cluster is the run's [`Shape`].
//!
//! **What is asserted per seed** ([`Report::check`]):
//!
//! - every check of the range layer and of Raft, as for a run in which replicas move;
//! - the balance check of SHARD.md §8, in a window that opens one bound after the rebalancers began
//!   or the last fault ended, and which has to be there;
//! - rest: once the window is open, no hand-over is decided any more, and at the end no node leads
//!   two ranges more than another. The balance check would let that pass;
//! - in a run in which no node goes away, no more hand-overs are decided than there were leaders
//!   above the share, and those that came to nothing;
//! - a hand-over is decided only by the node that leads range 0, in the term that it names, or
//!   within one tick after it has stood down, because the task hears of it at the next tick;
//! - a range whose new leader crashed is decided on again soon, after some others;
//! - ranges 0 and 1 are never handed over, and a node that is away is neither taken from nor given
//!   to once a round's wait has passed.
// D-257

pub mod changes;
pub mod cluster;
pub mod five;
pub mod grown;
pub mod office;
mod planned;
pub mod reread;
pub mod rounds;
pub mod thousand;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::sim::{SimConfig, TraceRecord};
use ananke_env::{Environment, Instant, NodeId, RebalancePhase, TraceEvent};
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::Reply;
use ananke_raft::core::{RaftConfig, Variants};
use ananke_shard::invariants::balance::{After, Balance};
use ananke_shard::invariants::cap::Cap;
use ananke_shard::range::RangeId;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::{Range, RebalanceConfig};
use ananke_shard::variant::NodeVariants;
use bytes::Bytes;

use crate::r#move::checked;
use crate::raft::{TICK, server_addr};
use crate::ranges::fixture::{Cluster, add, start};
use crate::ranges::{FIRST_RANGE, NODES, ROOT_RANGE, SNAPSHOT_THRESHOLD, server_config_of};

/// How many user ranges there are. With the two system ranges they are twenty for each node.
pub const USER_RANGES: u64 = 58;
/// How many leaders each node has once they are even.
pub const SHARE: usize = 20;
/// How often a rebalancer begins a round. The default is five times as long.
pub const EVERY: Duration = Duration::from_millis(100);
/// How long after the nodes' start the rebalancers begin. Until then the driver puts the leaders on
/// one node.
pub const WAIT: Duration = Duration::from_secs(4);
/// How many hand-overs are decided before the driver does what the run's shape asks for.
pub const MIDDLE: usize = 10;
/// How long a node is away that goes away in the middle.
pub const AWAY: Duration = Duration::from_secs(2);
/// How long the silent node is silent: the other two are even before it ends.
pub const SILENT: Duration = Duration::from_secs(5);
/// In [`Shape::Heir`]: within which time the range is decided on again. Measured on 1,000 seeds:
/// 0.72 to 0.94 s. The bound is half as long again, and the node is still away then.
pub const AGAIN: Duration = Duration::from_millis(1_400);
/// And how many other ranges come in between at least: the task leaves the range alone for five
/// rounds, and each of them has another range handed over. This is the rule's own number and has no
/// margin. No order of events gives fewer: a round counts only if the range's leader has answered,
/// and it always finds another range to hand over, since the full node keeps range 0 and leads far
/// more than the third node, which answers within a few of the 100 ms because no message is lost.
/// On 1,000 seeds it was 5 on 138, 6 on 861 and 7 on one: a round that ends before the hand-over's
/// limit is one more.
pub const BETWEEN: usize = 5;
/// How often the driver looks while it waits for a hand-over: less than a message takes.
const LOOK: Duration = Duration::from_micros(100);

/// What happens to the cluster while its leaders spread out.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Shape {
    /// Nothing.
    Calm,
    /// The node that leads range 0 crashes in the middle and starts again.
    Crash,
    /// The node that leads range 0 is cut off in the middle. It does not know at first that another
    /// node leads range 0.
    Cut,
    /// The node that leads range 0 hands it over in the middle of a round: it has asked the nodes,
    /// and one answer is held until it has stood down.
    HandedOver,
    /// One node is silent as the rebalancers begin: crashed on the even seeds, cut off on the odd.
    Silent,
    /// The node that is to lead a range crashes just as the range's leader is asked.
    Heir,
}

impl Shape {
    /// All of them.
    pub const ALL: [Self; 6] = [
        Self::Calm,
        Self::Crash,
        Self::Cut,
        Self::HandedOver,
        Self::Silent,
        Self::Heir,
    ];
}

/// A hand-over that a rebalancer decided (`LeaderTransferDecided`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Decision {
    /// When.
    pub at: Instant,
    /// The node whose rebalancer it is.
    pub by: u64,
    /// The range.
    pub range: u64,
    /// The node that leads it.
    pub from: u64,
    /// The node that is to lead it.
    pub to: u64,
    /// The term of range 0 in which it was decided.
    pub term: u64,
}

impl Decision {
    fn of(record: &TraceRecord) -> Option<Self> {
        let TraceEvent::LeaderTransferDecided {
            range,
            from,
            to,
            term,
        } = record.event
        else {
            return None;
        };
        Some(Self {
            at: record.at,
            by: u64::from(record.node?.get()),
            range,
            from,
            to,
            term,
        })
    }
}

/// One run.
#[derive(Clone, Debug)]
pub struct Report {
    /// Its seed.
    pub seed: u64,
    /// Its shape.
    pub shape: Shape,
    /// Its trace.
    pub records: Vec<TraceRecord>,
    /// The node that led every user range as the rebalancers began.
    pub full: u64,
    /// The node that led range 0 then.
    pub root: u64,
    /// The node that went away, from when and until when.
    pub away: Option<(u64, Instant, Instant)>,
    /// When the rebalancers began.
    pub began: Instant,
    /// From when on nothing is done to the cluster any more.
    pub calm: Instant,
}

/// The run's cluster, and what its trace has told the driver so far.
struct Driver {
    cluster: Cluster,
    read: usize,
    /// Each range's leader of the highest term, and the term.
    leaders: BTreeMap<u64, (u64, u64)>,
    decided: Vec<Decision>,
}

impl Driver {
    fn new(cluster: Cluster) -> Self {
        Self {
            cluster,
            read: 0,
            leaders: BTreeMap::new(),
            decided: Vec::new(),
        }
    }

    fn now(&self) -> Instant {
        self.cluster.sim.now()
    }

    fn at(&self, node: u64) -> NodeId {
        self.cluster.node(node).0
    }

    /// Takes in what the trace has got since the last look.
    fn look(&mut self) {
        let records = self.cluster.sim.trace_from(self.read);
        self.read += records.len();
        for record in &records {
            lead(&mut self.leaders, record);
            self.decided.extend(Decision::of(record));
        }
    }

    fn leader(&self, range: u64) -> u64 {
        let led = self.leaders.get(&range);
        let seed = self.cluster.sim.seed();
        led.unwrap_or_else(|| panic!("seed {seed}: range {range} never had a leader"))
            .0
    }

    /// Lets the run go on until `count` hand-overs have been decided, and gives the last of them.
    fn until_decided(&mut self, count: usize) -> Decision {
        let end = self.now() + Duration::from_secs(10);
        loop {
            self.look();
            if let Some(decision) = self.decided.get(count - 1) {
                return *decision;
            }
            let seed = self.cluster.sim.seed();
            let decided = self.decided.len();
            assert!(
                self.now() < end,
                "seed {seed}: {decided} hand-overs, not {count}"
            );
            self.cluster.sim.run_for(LOOK);
        }
    }

    /// Has each of `ranges` handed over to `full`, before the rebalancers begin.
    fn gather(&mut self, ranges: std::ops::Range<u64>, full: u64, began: Instant) {
        let mut asked: BTreeMap<u64, Instant> = BTreeMap::new();
        loop {
            self.look();
            let ranges = ranges.clone();
            let elsewhere: Vec<u64> = ranges.filter(|id| self.leader(*id) != full).collect();
            if elsewhere.is_empty() {
                return;
            }
            let now = self.now();
            assert!(
                now + Duration::from_millis(300) < began,
                "seed {}: ranges {elsewhere:?} are not on node {full}",
                self.cluster.sim.seed()
            );
            for range in elsewhere {
                let last = asked.get(&range);
                if last.is_none_or(|last| now >= *last + Duration::from_millis(500)) {
                    asked.insert(range, now);
                    let leader = server_addr(self.leader(range));
                    let command = Command::Transfer { to: full };
                    self.cluster.send_at(range, command, leader);
                }
            }
            self.cluster.sim.run_for(Duration::from_millis(50));
        }
    }

    /// Registers the nodes that are no bootstrap nodes. They hold nothing.
    fn register_the_others(&mut self) {
        for node in NODES + 1..=five::ALL {
            let address = server_addr(node);
            assert_eq!(
                self.cluster.call(ROOT_RANGE, add(node, address)),
                Reply::Outcome(Outcome::Value(Some(Bytes::from(address.to_string())))),
                "seed {}: node {node} was not registered",
                self.cluster.sim.seed()
            );
        }
    }

    /// `node` crashes, or every link to it is cut.
    fn leaves(&mut self, node: u64, crashes: bool) {
        let at = self.at(node);
        if crashes {
            self.cluster.sim.crash(at);
        } else {
            self.cluster.isolate(at);
        }
    }

    /// It starts again on what its disk holds, or the links heal.
    fn returns(&mut self, node: u64, crashed: bool) {
        if crashed {
            let (at, config) = self.cluster.node(node);
            self.cluster.sim.restart(at);
            start(&self.cluster.sim, at, config);
        } else {
            self.cluster.sim.heal();
        }
    }

    /// `node` crashes, and after [`AWAY`] it starts again and finds that it lost its store. So it is
    /// refused, builds a new one, and no replica that it gets there may vote (D-035). Without the
    /// mark it would take an empty directory for a first start, and its replicas would vote.
    // D-277
    fn loses_its_store(&mut self, node: u64) {
        self.leaves(node, true);
        self.cluster.sim.run_for(AWAY);
        let (at, config) = self.cluster.node(node);
        self.cluster.sim.restart(at);
        let (env, seed) = (self.cluster.sim.env(at), self.cluster.sim.seed());
        env.clone().spawn("a node whose store is lost", async move {
            let dir = &config.engine.dir;
            let marked = ananke_raft::store::mark_store_lost(&env, dir, "lost by the run").await;
            marked.unwrap_or_else(|why| panic!("seed {seed}: node {node}: {why}"));
            if let Err(why) = ananke_shard::server::run(env, config).await {
                panic!("seed {seed}: node {node} stopped: {why}");
            }
        });
    }

    /// Range 0 passes from `root` to `next` in the middle of a round of `root`'s rebalancer. The
    /// answer of `late` is under way until `root` has stood down for a while.
    fn hand_over_in_a_round(&mut self, root: u64, next: u64, late: u64) {
        // The round after this one begins at most `EVERY` after its decision.
        let decision = self.until_decided(MIDDLE);
        let early = Duration::from_millis(20);
        self.cluster.sim.run_for(EVERY - early);
        let (from, to) = (self.at(late), self.at(root));
        let asks = decision.at + EVERY + Duration::from_millis(3);
        let until = decision.at + EVERY + Duration::from_millis(50);
        let mut asked = false;
        while self.now() < until {
            self.cluster.sim.hold_frames(from, to);
            if !asked && self.now() >= asks {
                asked = true;
                let command = Command::Transfer { to: next };
                self.cluster.send_at(ROOT_RANGE, command, server_addr(root));
            }
            self.cluster.sim.run_for(LOOK);
        }
        self.cluster.sim.release_frames(from, to);
    }
}

/// Takes `record` in, if it says that a range has a new leader.
fn lead(leaders: &mut BTreeMap<u64, (u64, u64)>, record: &TraceRecord) {
    if let TraceEvent::RaftLeader {
        server,
        range,
        term,
        ..
    } = record.event
        && leaders.get(&range).is_none_or(|(_, held)| *held < term)
    {
        leaders.insert(range, (server, term));
    }
}

/// How many ranges each of the nodes `1..=nodes` leads at the end of `records`.
fn leads(records: &[TraceRecord], nodes: u64) -> BTreeMap<u64, usize> {
    let mut leaders = BTreeMap::new();
    for record in records {
        lead(&mut leaders, record);
    }
    let mut led: BTreeMap<u64, usize> = (1..=nodes).map(|node| (node, 0)).collect();
    for (server, _) in leaders.into_values() {
        *led.entry(server).or_default() += 1;
    }
    led
}

/// Whether no node leads two ranges more than another: what the policy calls rest.
fn even(led: &BTreeMap<u64, usize>) -> bool {
    let (least, most) = (led.values().min(), led.values().max());
    least
        .zip(most)
        .is_some_and(|(least, most)| most - least < 2)
}

/// The nodes that an operator had taken out by the end of `records`.
// D-277
fn taken_out(records: &[TraceRecord]) -> BTreeSet<u64> {
    let out = records.iter().filter_map(|record| match record.event {
        TraceEvent::NodeRemoved { node } => Some(node),
        _ => None,
    });
    out.collect()
}

/// Whether the cluster of `records`, which has `nodes` nodes, comes to rest. The rebalancers began at
/// `began`, and from `calm` on nothing was done to it. The balance check holds, and its window is
/// open at the end, `bound` after `calm` or later. No hand-over is decided and no move begins once it
/// is open, and none ends with two leaders more than another of the nodes that were not taken out and
/// did not lose their stores.
fn rests(
    records: &[TraceRecord],
    nodes: u64,
    [began, calm]: [Instant; 2],
    bound: Duration,
) -> Result<(), String> {
    let out = taken_out(records);
    let changes = out.iter().map(|node| After::Removed(*node));
    let changes = changes.chain([After::Instant(began)]);
    let mut balance = Balance::new(1..=NODES, bound, changes);
    balance.extend(records);
    balance.verdict()?;
    let window = balance.windows().last().map(|window| window.opened);
    let opened = window.filter(|opened| *opened >= calm + bound);
    let opened = opened.ok_or_else(|| format!("no window at the end: {window:?}"))?;
    let began = RebalancePhase::Began;
    let begins = |event: &TraceEvent| match event {
        TraceEvent::RebalanceMove { phase, .. } => *phase == began,
        TraceEvent::LeaderTransferDecided { .. } => true,
        _ => false,
    };
    let mut late = records.iter().filter(|record| record.at >= opened);
    if let Some(late) = late.find(|record| begins(&record.event)) {
        return Err(format!("no rest after {opened:?}: {late:?}"));
    }
    let lost = records.iter().filter_map(|record| match record.event {
        TraceEvent::RaftRefused { server, .. } => Some(server),
        _ => None,
    });
    let out: BTreeSet<u64> = out.into_iter().chain(lost).collect();
    let mut led = leads(records, nodes);
    led.retain(|node, _| !out.contains(node));
    let apart = || format!("a node rests with two leaders more than another: {led:?}");
    even(&led).then_some(()).ok_or_else(apart)
}

/// Whether no rebalancer has more than `at_once` moves under way at once (Q31).
fn capped(records: &[TraceRecord], at_once: usize) -> Result<(), String> {
    let mut cap = Cap::new(at_once);
    cap.extend(records);
    cap.verdict()
}

/// The first `count` user ranges: `k00` to `k01`, `k01` to `k02` and so on.
fn user_ranges(count: u64) -> Vec<Range> {
    let ranges = (0..count).map(|n| Range {
        id: RangeId(FIRST_RANGE + n),
        start: Bytes::from(format!("k{n:02}")),
        end: Bytes::from(format!("k{:02}", n + 1)),
    });
    ranges.collect()
}

/// One run of `shape` that goes on for `afterwards` once nothing is done to it any more.
#[must_use]
pub fn run(seed: u64, shape: Shape, variants: RangeVariants, afterwards: Duration) -> Report {
    let mut simulation = SimConfig::new(seed);
    simulation.fs.latency_min = Duration::from_micros(100);
    simulation.fs.latency_max = Duration::from_millis(2);
    let configs = (1..=NODES).map(|id| {
        let (raft, node) = (Variants::correct(), NodeVariants::correct());
        let ranges = user_ranges(USER_RANGES);
        let mut config = server_config_of(id, raft, node, variants, ranges, SNAPSHOT_THRESHOLD);
        config.rebalance = Some(RebalanceConfig {
            every: EVERY,
            wait: WAIT,
            moves: 0,
        });
        config
    });
    let began = Instant::ZERO + WAIT;
    let mut driver = Driver::new(Cluster::with_sim(simulation, configs, start));
    driver.look();
    let root = driver.leader(ROOT_RANGE);
    let others: Vec<u64> = (1..=NODES).filter(|node| *node != root).collect();
    let other = others[usize::from(seed % 4 >= 2)];
    let full = match shape {
        Shape::Calm => 1 + seed % NODES,
        Shape::Heir => root,
        // On half of the seeds the node that asks is the full one.
        Shape::Silent if seed % 8 < 4 => root,
        _ => other,
    };
    driver.gather(FIRST_RANGE..FIRST_RANGE + USER_RANGES, full, began);

    let mut away = None;
    let crashes = !matches!(shape, Shape::Cut) && !(shape == Shape::Silent && seed % 2 == 1);
    match shape {
        Shape::Calm => {}
        Shape::HandedOver => {
            // Not to the full node: that would be one leader more that has to go.
            let next = others.iter().copied().find(|node| *node != full);
            driver.hand_over_in_a_round(root, next.expect("three nodes"), full);
        }
        Shape::Silent => {
            let quiet = others.iter().copied().find(|node| *node != full);
            let quiet = quiet.expect("three nodes");
            let before = began.duration_since(driver.now()) - Duration::from_millis(200);
            driver.cluster.sim.run_for(before);
            let from = driver.now();
            driver.leaves(quiet, crashes);
            driver.cluster.sim.run_for(SILENT);
            away = Some((quiet, from, driver.now()));
            driver.returns(quiet, crashes);
        }
        Shape::Crash | Shape::Cut | Shape::Heir => {
            let decision = driver.until_decided(MIDDLE);
            let node = if shape == Shape::Heir {
                decision.to
            } else {
                root
            };
            let from = driver.now();
            driver.leaves(node, crashes);
            driver.cluster.sim.run_for(AWAY);
            away = Some((node, from, driver.now()));
            driver.returns(node, crashes);
        }
    }
    let calm = driver.now().max(began);
    let rest = calm.duration_since(driver.now()) + afterwards;
    driver.cluster.sim.run_for(rest);
    Report {
        seed,
        shape,
        records: driver.cluster.sim.trace(),
        full,
        root,
        away,
        began,
        calm,
    }
}

impl Report {
    /// The hand-overs that the rebalancers decided.
    #[must_use]
    pub fn decisions(&self) -> Vec<Decision> {
        self.records.iter().filter_map(Decision::of).collect()
    }

    /// How long after the last act of the driver a range had a new leader for the last time.
    #[must_use]
    pub fn spread_in(&self) -> Duration {
        let mut found = self.records.iter().rev();
        let last = found.find(|record| matches!(record.event, TraceEvent::RaftLeader { .. }));
        let last = last.map_or(self.calm, |record| record.at.max(self.calm));
        last.duration_since(self.calm)
    }

    /// How many leaders were above the share as the rebalancers began.
    #[must_use]
    pub fn above_the_share(&self) -> usize {
        let mut leaders = BTreeMap::new();
        for record in self.records.iter().filter(|record| record.at < self.began) {
            lead(&mut leaders, record);
        }
        let mut led: BTreeMap<u64, usize> = BTreeMap::new();
        for (server, _) in leaders.into_values() {
            *led.entry(server).or_default() += 1;
        }
        led.into_values().map(|led| led.saturating_sub(SHARE)).sum()
    }

    /// How many hand-overs came to nothing: the range had no new leader on the node that was to
    /// lead it before it was decided on again, or before the run ended.
    #[must_use]
    pub fn came_to_nothing(&self) -> usize {
        let mut open: BTreeMap<u64, u64> = BTreeMap::new();
        let mut nothing = 0;
        for record in &self.records {
            if let Some(decision) = Decision::of(record) {
                nothing += usize::from(open.insert(decision.range, decision.to).is_some());
            } else if let TraceEvent::RaftLeader { server, range, .. } = record.event
                && open.get(&range) == Some(&server)
            {
                open.remove(&range);
            }
        }
        nothing + open.len()
    }

    /// In [`Shape::Heir`]: how long after the hand-over whose node crashed the same range was
    /// decided on again, and how many other ranges were in between.
    #[must_use]
    pub fn again(&self) -> Option<(Duration, usize)> {
        let decisions = self.decisions();
        let first = decisions
            .get(MIDDLE - 1)
            .filter(|_| self.shape == Shape::Heir)?;
        let later = &decisions[MIDDLE..];
        let next = later.iter().position(|next| next.range == first.range)?;
        Some((later[next].at.duration_since(first.at), next))
    }

    /// The checks of the module's words, with the balance check's `bound`.
    ///
    /// # Errors
    ///
    /// The first that fails, with the seed.
    pub fn check(&self, bound: Duration) -> Result<(), String> {
        checked(self.seed, &self.records)?;
        let said = |what: String| format!("seed {}, {:?}: {what}", self.seed, self.shape);
        self.offices().map_err(said)?;
        self.nobody_away().map_err(said)?;
        // These rebalancers may move nothing.
        capped(&self.records, 0).map_err(said)?;
        rests(&self.records, NODES, [self.began, self.calm], bound).map_err(said)?;
        match self.shape {
            Shape::HandedOver => self.lost_in_a_round().map_err(said)?,
            Shape::Heir => self.passed_over().map_err(said)?,
            _ => {}
        }
        if self.away.is_none() {
            let (had, nothing) = (self.above_the_share(), self.came_to_nothing());
            let decided = self.decisions().len();
            if decided > had + nothing {
                return Err(said(format!(
                    "{decided} hand-overs for {had} leaders above the share, and {nothing} came to nothing"
                )));
            }
        }
        Ok(())
    }

    /// In [`Shape::HandedOver`]: the round in which range 0 passed on waited for the answer that was
    /// held, and its task saw then that the office was gone.
    fn lost_in_a_round(&self) -> Result<(), String> {
        let ended = |record: &&TraceRecord| {
            let own = record
                .node
                .is_some_and(|node| u64::from(node.get()) == self.root);
            own && matches!(
                record.event,
                TraceEvent::RebalancerOffice { began: false, .. }
            )
        };
        let ended = self.records.iter().find(ended).map(|record| record.at);
        let in_a_round = ended.is_some_and(|at| (self.calm..self.calm + TICK).contains(&at));
        let why = || {
            format!(
                "the office ended at {ended:?}, the answer came from {:?}",
                self.calm
            )
        };
        in_a_round.then_some(()).ok_or_else(why)
    }

    /// In [`Shape::Heir`]: the range whose new leader crashed is decided on again while that node
    /// is still away, and other ranges come in between.
    fn passed_over(&self) -> Result<(), String> {
        let again = self.again();
        let held = again.is_some_and(|(after, others)| after < AGAIN && others >= BETWEEN);
        held.then_some(()).ok_or_else(|| {
            format!("the hand-over that came to nothing: the range came again after {again:?}")
        })
    }

    /// Each hand-over is decided in the office that it names, and none is of a system range.
    fn offices(&self) -> Result<(), String> {
        // The last office of each node in range 0: its term, and when it ended.
        let mut offices: BTreeMap<u64, (u64, Option<Instant>)> = BTreeMap::new();
        for record in &self.records {
            let ended = match record.event {
                TraceEvent::RaftLeader {
                    server,
                    range: ROOT_RANGE,
                    term,
                    ..
                } => {
                    offices.insert(server, (term, None));
                    None
                }
                TraceEvent::RaftTerm {
                    server,
                    range: ROOT_RANGE,
                    role,
                    ..
                } if role != "leader" => Some(server),
                TraceEvent::NodeCrashed { node } => Some(u64::from(node.get())),
                _ => None,
            };
            if let Some(ended) = ended
                && let Some((_, end)) = offices.get_mut(&ended)
            {
                end.get_or_insert(record.at);
            }
            let Some(decision) = Decision::of(record) else {
                continue;
            };
            if decision.range < FIRST_RANGE {
                return Err(format!("a system range is handed over: {decision:?}"));
            }
            let office = offices.get(&decision.by);
            if office.is_none_or(|(term, end)| {
                *term != decision.term || end.is_some_and(|end| decision.at > end + TICK)
            }) {
                return Err(format!("{decision:?} in the office {office:?}"));
            }
        }
        Ok(())
    }

    /// No other node hands anything to the node that is away or takes anything from it, once the
    /// answers that it gave before are used up.
    fn nobody_away(&self) -> Result<(), String> {
        let Some((node, from, until)) = self.away else {
            return Ok(());
        };
        let ticks = u32::try_from(RaftConfig::default().election_ticks.0).expect("small");
        let silent = from + TICK * ticks;
        let named = self.decisions().into_iter().find(|decision| {
            let names = decision.from == node || decision.to == node;
            decision.by != node && names && (silent..until).contains(&decision.at)
        });
        named.map_or(Ok(()), |named| {
            Err(format!("node {node} is away since {from:?}: {named:?}"))
        })
    }
}

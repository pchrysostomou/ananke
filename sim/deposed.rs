//! A deposed leader re-seeds the voter that elected its successor (issue #348).
//!
//! Three servers, and one fault upon another:
//!
//! 1. `old` leads term *t*. It is cut off with one client, which writes to it: the entry
//!    stays with `old`, at the first index past what every server holds.
//! 2. `new` is elected in a later term with the vote of `voter`, appends its no-op at that
//!    same index and commits it with `voter`.
//! 3. `voter` crashes and its store is lost, the vote with it. The links move under it:
//!    `new` can reach nobody, `old` can reach `voter`.
//! 4. `old` is still in office, since a leader leaves it only at the check-quorum window
//!    that no majority answered. It re-seeds `voter` in term *t*, sends its entry, is
//!    acknowledged, and commits a second entry at the index.
//!
//! D-035's quarantine stops the votes `voter` would cast after its re-seed. It does not
//! undo the one that it cast before its loss, and `Raft::maybe_commit` counts its
//! acknowledgement as any follower's.
//!
//! [`Setup`] says how the run goes: how `new` is elected, how fast the clocks are, what
//! the network and the disk do, what keeps `new` away, and whether something on `old`
//! stands still meanwhile. [`Report::findings`] asks every check of the raft sweep of the
//! run, each on its own, so a test can see which of them report it.
//!
//! [`exposure`] reads the traces of the sweeps instead: how long their deposed leaders
//! stay in office, and how near a lost store ever comes to one.
//!
//! The simulator has clocks of any constant rate and no way to stop one, and it advances
//! time only when no task can run, so no schedule holds a task still while time passes.
//! [`PausedEnv`] is what does it here: an environment over the simulator's, for one
//! server, whose clock and whose tasks a switch in the driver's hand stops and starts.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::future::Future;
use std::net::SocketAddr;
use std::path::Path;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use ananke_env::sim::{
    RunHeader, Sim, SimClock, SimConfig, SimEnv, SimFs, SimNet, SimRng, TraceRecord,
};
use ananke_env::{
    ClientOp, Clock, Decision, Either, Environment, Instant, MessageId, Network, NodeId,
    RecoveredAs, Socket, TaskHandle, TraceEvent, WallTime, race,
};
use ananke_raft::apply::Command;
use ananke_raft::client::{Reply, Request};
use ananke_raft::core::Variants;
use ananke_raft::message::{Message, SnapshotStatus};
use ananke_raft::store::mark_store_lost;
use ananke_raft::{invariants, run as run_server};
use ananke_shard::descriptor::FIRST_GENERATION;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use bytes::Bytes;
use moirae_sched::Policy;

use crate::lin::{self, History};
use crate::raft::{
    self, ClientStats, Cluster, DIR, ELECTION_MIN, SERVERS, messages_of, node_config,
    node_server_config, server_addr,
};

/// The slice the driver advances in while it waits for a record: under the least network
/// delay, so a cut made at a record finds every message of that step still on its way.
const STEP: Duration = Duration::from_micros(250);

/// How long the servers elect before anything is asked of them.
const WARMUP: Duration = Duration::from_millis(1200);

/// How long the old leader is given, once the voter is back, to commit or to leave office.
const HOLD: Duration = Duration::from_millis(2000);

/// The process ids of the driver's own clients, one per call.
const CALLER: u64 = 95 << 32;

/// The operator's process id.
const OPERATOR: u64 = 94 << 32;

/// The key that only the old leader's client writes: an acknowledged write of it that a
/// later read does not find is a history with no order, whatever the times.
const OLD_KEY: &[u8] = b"k0a";
/// The key that only the new leader's client writes.
const NEW_KEY: &[u8] = b"k0b";
/// The key of the old leader's client's second write, where one is made.
const SECOND_KEY: &[u8] = b"k0c";

/// How the new leader is elected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Election {
    /// An operator asks the old leader to hand over (thesis §3.10). It sends `TimeoutNow`
    /// and keeps its office until it sees the new term, and the cut falls once the new
    /// one stands as a candidate.
    Transfer,
    /// The cut comes first, and one of the other two runs out of its election timeout.
    Timeout,
}

/// The servers' clocks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Clocks {
    /// Each within a third of the bound that the lease assumes, as half of the raft
    /// sweep's seeds draw them.
    InBound,
    /// The old leader's slow and the others' fast, as a quarter of the raft sweep's seeds
    /// draw them (`raft::draw_clocks`, "severely").
    SlowLeader,
}

/// The network and the disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Weather {
    /// Nothing is dropped, a message takes one to ten milliseconds, and the disk takes no
    /// time.
    Calm,
    /// The same network, on the sweep's disk: a tenth of a millisecond to two for every
    /// operation.
    SweepDisk,
    /// All of the raft sweep's own configuration: a twentieth of the messages dropped and
    /// a twentieth duplicated, its disk with its bit rot, its choice of the scheduling
    /// policy, and its two clients beside the driver's.
    Sweep,
}

/// What keeps the new leader from interfering once the voter has crashed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Away {
    /// It is cut off from both others.
    Cut,
    /// It crashes with the voter, and every link is up again.
    Down,
    /// Its link to the voter alone is cut: it still reaches the old leader.
    OnlyTheVoter,
    /// Nothing: every link is up again.
    Nothing,
}

/// What stands still on the old leader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Still {
    /// Its clock, while its tasks run: the limit of a slow clock.
    Clock,
    /// Its tasks, while its clock runs: a stopped process, or one that gets no processor.
    Tasks,
    /// Both: a machine that is suspended and resumed, on a clock that does not count the
    /// suspension.
    Machine,
}

/// One way to run the scenario.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Setup {
    /// The servers.
    pub cluster: Cluster,
    /// How the new leader is elected.
    pub election: Election,
    /// The clocks.
    pub clocks: Clocks,
    /// The network and the disk.
    pub weather: Weather,
    /// What keeps the new leader away.
    pub away: Away,
    /// Whether the voter's store is lost. Without it the voter restarts on the store that
    /// it had: the control.
    pub lost: bool,
    /// What stands still on the old leader from the cut on, and for how long.
    pub pause: Option<(Still, Duration)>,
    /// Another question on the same cut, with no crash and no lost store: this long after
    /// the new leader has answered a write, the client beside the old one reads its key
    /// there.
    pub read_at_the_old: Option<Duration>,
}

impl Setup {
    /// The plain schedule on one group: no loss of messages, no time on the disk, clocks
    /// in the bound, nothing paused.
    #[must_use]
    pub fn plain(election: Election) -> Self {
        Self {
            cluster: Cluster::OneGroup,
            election,
            clocks: Clocks::InBound,
            weather: Weather::Calm,
            away: Away::Cut,
            lost: true,
            pause: None,
            read_at_the_old: None,
        }
    }
}

// --- The pause ---

/// What the switch holds.
#[derive(Default)]
struct Pause {
    /// What the server's clock read when it stopped, while it stands still.
    stopped_at: Option<Instant>,
    /// How long it has stood still in all.
    lost: Duration,
    /// Whether the server's tasks stand still.
    tasks: bool,
    /// The tasks that were to run meanwhile.
    parked: Vec<Waker>,
}

/// Stops and starts one server's clock, its tasks or both.
#[derive(Clone, Default)]
struct Switch(Arc<Mutex<Pause>>);

impl Switch {
    fn lock(&self) -> MutexGuard<'_, Pause> {
        self.0.lock().unwrap()
    }

    fn stop(&self, clock: &SimClock, still: Still) {
        let now = clock.now();
        let mut pause = self.lock();
        if still != Still::Tasks {
            pause.stopped_at = Some(now);
        }
        if still != Still::Clock {
            pause.tasks = true;
        }
    }

    fn go(&self, clock: &SimClock) {
        let now = clock.now();
        let parked = {
            let mut pause = self.lock();
            if let Some(at) = pause.stopped_at.take() {
                pause.lost += now.duration_since(at);
            }
            pause.tasks = false;
            std::mem::take(&mut pause.parked)
        };
        for waker in parked {
            waker.wake();
        }
    }
}

/// A node's clock that a [`Switch`] can stop.
#[derive(Clone)]
pub struct PausedClock {
    inner: SimClock,
    switch: Switch,
}

impl Clock for PausedClock {
    fn now(&self) -> Instant {
        let now = self.inner.now();
        let pause = self.switch.lock();
        pause.stopped_at.unwrap_or(now) - pause.lost
    }

    fn wall(&self) -> WallTime {
        self.inner.wall()
    }

    fn sleep_until(&self, deadline: Instant) -> impl Future<Output = ()> + Send {
        let clock = self.clone();
        async move {
            loop {
                let now = clock.now();
                if now >= deadline {
                    return;
                }
                let left = deadline.duration_since(now);
                // A stopped clock is asked again every millisecond, so that a timer is
                // late by no more than that once the clock runs.
                let stopped = clock.switch.lock().stopped_at.is_some();
                let nap = if stopped {
                    left.min(Duration::from_millis(1))
                } else {
                    left
                };
                clock.inner.sleep(nap).await;
            }
        }
    }
}

/// A task that does not run while its server's tasks stand still.
struct Gate {
    task: Pin<Box<dyn Future<Output = ()> + Send>>,
    switch: Switch,
}

impl Future for Gate {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        {
            let mut pause = this.switch.lock();
            if pause.tasks {
                pause.parked.push(cx.waker().clone());
                return Poll::Pending;
            }
        }
        this.task.as_mut().poll(cx)
    }
}

/// The simulator's environment of one node, with a clock and tasks that a switch stops.
#[derive(Clone)]
pub struct PausedEnv {
    clock: PausedClock,
    inner: SimEnv,
}

impl Environment for PausedEnv {
    type Clock = PausedClock;
    type Fs = SimFs;
    type Net = SimNet;
    type Rng = SimRng;

    fn clock(&self) -> &PausedClock {
        &self.clock
    }

    fn fs(&self) -> &SimFs {
        self.inner.fs()
    }

    fn net(&self) -> &SimNet {
        self.inner.net()
    }

    fn rng(&self) -> &SimRng {
        self.inner.rng()
    }

    fn sched_rng(&self) -> &SimRng {
        self.inner.sched_rng()
    }

    fn range_rng(&self, range: u64) -> SimRng {
        self.inner.range_rng(range)
    }

    fn fresh_range_rng(&self, range: u64) -> SimRng {
        self.inner.fresh_range_rng(range)
    }

    fn spawn<F: Future<Output = ()> + Send + 'static>(
        &self,
        name: &'static str,
        f: F,
    ) -> TaskHandle {
        self.inner.spawn(
            name,
            Gate {
                task: Box::pin(f),
                switch: self.clock.switch.clone(),
            },
        )
    }

    fn trace(&self, event: TraceEvent) {
        self.inner.trace(event);
    }

    fn decision(&self) -> Decision {
        self.inner.decision()
    }

    fn trace_decided(&self, decided: Decision, event: TraceEvent) {
        self.inner.trace_decided(decided, event);
    }
}

// --- The driver ---

fn node(id: u64) -> NodeId {
    NodeId::new(u32::try_from(id).expect("small"))
}

fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

/// How far `at` is from `from`, in milliseconds, negative before it.
fn offset(at: Instant, from: Instant) -> f64 {
    if at >= from {
        ms(at.duration_since(from))
    } else {
        -ms(from.duration_since(at))
    }
}

/// Starts server `id` on `env`; with `lost` it first records in its store directory that
/// the store lost state, the mark a refusal leaves (D-044), so the open that follows is
/// refused.
fn serve<E: Environment>(env: E, cluster: Cluster, id: u64, variants: Variants, lost: bool) {
    let inner = env.clone();
    let task = match cluster {
        Cluster::OneGroup => "raft",
        Cluster::Node => "node",
    };
    env.spawn(task, async move {
        if lost
            && mark_store_lost(&inner, Path::new(DIR), "the scenario lost this store")
                .await
                .is_err()
        {
            return;
        }
        match cluster {
            Cluster::OneGroup => {
                let _ = run_server(inner, node_config(id, variants)).await;
            }
            Cluster::Node => {
                let _ = ananke_shard::server::run(
                    inner,
                    node_server_config(
                        id,
                        variants,
                        NodeVariants::correct(),
                        RangeVariants::correct(),
                        raft::NODE_SNAPSHOT_THRESHOLD,
                    ),
                )
                .await;
            }
        }
    });
}

/// One client operation, as a process of its own.
struct Call {
    /// The address it is made from.
    addr: SocketAddr,
    /// The process.
    client: u64,
    /// The server asked first.
    to: u64,
    /// The operation.
    op: ClientOp,
    /// How long the client waits before it abandons it.
    patience: Duration,
}

/// Makes one operation under the rules of the sweep's clients (RAFT.md §4): a write that
/// hears nothing is not sent again, a read is, and `NotLeader` sends either elsewhere.
async fn make<E: Environment>(env: E, cluster: Cluster, range: u64, call: Call) {
    let Call {
        addr,
        client,
        to,
        op,
        patience,
    } = call;
    let Ok(sock) = env.net().bind(addr).await else {
        return;
    };
    env.trace(TraceEvent::ClientInvoke {
        client,
        seq: 0,
        op: op.clone(),
    });
    let deadline = env.clock().now() + patience;
    let mut target = to;
    loop {
        let request = Request {
            client,
            seq: 0,
            command: raft::to_command(&op),
        };
        env.trace(TraceEvent::ClientSend {
            client,
            seq: 0,
            range,
            generation: FIRST_GENERATION,
            to: target,
            invoked: 0,
        });
        if sock
            .send(
                server_addr(target),
                cluster.encode(range, FIRST_GENERATION, request),
            )
            .await
            .is_err()
        {
            return;
        }
        let until = if op.is_write() {
            deadline
        } else {
            deadline.min(env.clock().now() + raft::TRY_TIMEOUT)
        };
        let mut got = None;
        loop {
            let recv = pin!(sock.recv());
            let timer = pin!(env.clock().sleep_until(until));
            match race(&env, recv, timer).await {
                Either::Left(Ok((_, bytes))) => {
                    if let Some(response) = cluster.decode(bytes)
                        && response.client == client
                        && response.seq == 0
                    {
                        got = Some(response.reply);
                        break;
                    }
                }
                Either::Left(Err(_)) => return,
                Either::Right(()) => break,
            }
        }
        let late = env.clock().now() >= deadline;
        match got {
            Some(Reply::Outcome(outcome)) => {
                env.trace(TraceEvent::ClientReturn {
                    client,
                    seq: 0,
                    result: raft::to_result(outcome),
                });
                return;
            }
            Some(Reply::NotLeader { leader }) if !late => {
                env.clock().sleep(raft::OP_GAP).await;
                target = leader.map_or(target % SERVERS + 1, |leader| leader.0);
            }
            None if !op.is_write() && !late => target = target % SERVERS + 1,
            Some(_) | None => return,
        }
    }
}

/// Who plays which part.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cast {
    /// The leader that is deposed and does not know it.
    pub old: u64,
    /// The term it leads.
    pub old_term: u64,
    /// The leader elected behind its back.
    pub new: u64,
    /// The term that one leads.
    pub new_term: u64,
    /// The server that voted for the new one and then loses its store.
    pub voter: u64,
    /// The index of the new leader's first entry, where the two commit apart.
    pub index: u64,
}

/// The run while it is driven.
struct Stage {
    sim: Sim,
    setup: Setup,
    variants: Variants,
    range: u64,
    old: u64,
    /// The client that stays beside the old leader.
    beside_old: NodeId,
    /// The client that stays beside the new one.
    beside_new: NodeId,
    admin: NodeId,
    switch: Switch,
    calls: u64,
    transfers: u64,
}

impl Stage {
    fn start(&self, id: u64, lost: bool) {
        let env = self.sim.env(node(id));
        let cluster = self.setup.cluster;
        if id == self.old && self.setup.pause.is_some() {
            let clock = PausedClock {
                inner: env.clock().clone(),
                switch: self.switch.clone(),
            };
            serve(
                PausedEnv { clock, inner: env },
                cluster,
                id,
                self.variants,
                lost,
            );
        } else {
            serve(env, cluster, id, self.variants, lost);
        }
    }

    /// One client operation from `from`, a process of its own, whose id is returned.
    fn call(&mut self, from: NodeId, to: u64, op: ClientOp, patience: Duration) -> u64 {
        self.calls += 1;
        let client = CALLER | self.calls;
        let call = Call {
            addr: SocketAddr::from(([10, 0, 5, u8::try_from(self.calls).expect("small")], 7000)),
            client,
            to,
            op,
            patience,
        };
        let env = self.sim.env(from);
        let inner = env.clone();
        env.spawn("caller", make(inner, self.setup.cluster, self.range, call));
        client
    }

    fn put(&mut self, from: NodeId, to: u64, key: &'static [u8], value: &str) -> u64 {
        let op = ClientOp::Put {
            key: Bytes::from_static(key),
            value: Bytes::from(value.to_owned()),
        };
        self.call(from, to, op, Duration::from_secs(4))
    }

    fn get(&mut self, from: NodeId, to: u64, key: &'static [u8]) -> u64 {
        let op = ClientOp::Get {
            key: Bytes::from_static(key),
        };
        self.call(from, to, op, Duration::from_secs(2))
    }

    /// The operator asks `from` to hand the lead to `to`.
    fn transfer(&mut self, from: u64, to: u64) {
        self.transfers += 1;
        let n = self.transfers;
        let (cluster, range) = (self.setup.cluster, self.range);
        let env = self.sim.env(self.admin);
        let inner = env.clone();
        env.spawn("admin", async move {
            let Ok(sock) = inner.net().bind(raft::admin_addr(n)).await else {
                return;
            };
            let request = Request {
                client: OPERATOR,
                seq: n,
                command: Command::Transfer { to },
            };
            let _ = sock
                .send(
                    server_addr(from),
                    cluster.encode(range, FIRST_GENERATION, request),
                )
                .await;
        });
    }

    /// The term `server` leads its range in and since when, if it is in office now.
    fn office(&self, server: u64) -> Option<(u64, Instant)> {
        let range = self.range;
        self.sim
            .trace()
            .iter()
            .rev()
            .find_map(|r| match &r.event {
                TraceEvent::RaftLeader {
                    server: s,
                    range: of,
                    term,
                    ..
                } if *s == server && *of == range => Some(Some((*term, r.decided))),
                TraceEvent::RaftTerm {
                    server: s,
                    range: of,
                    role,
                    ..
                } if *s == server && *of == range && *role != "leader" => Some(None),
                TraceEvent::NodeCrashed { node: n } if *n == node(server) => Some(None),
                _ => None,
            })
            .flatten()
    }
}

/// Reads the trace forward as the run grows.
struct Reader {
    next: usize,
}

impl Reader {
    /// The first record from the reader on that satisfies `found`, advancing the run by at
    /// most `budget` for it. The reader is left just past it.
    fn wait(
        &mut self,
        sim: &mut Sim,
        budget: Duration,
        found: impl Fn(&TraceRecord) -> bool,
    ) -> Option<TraceRecord> {
        let deadline = sim.now() + budget;
        loop {
            let records = sim.trace_from(self.next);
            if let Some(at) = records.iter().position(|r| found(r)) {
                self.next += at + 1;
                return records.into_iter().nth(at);
            }
            self.next += records.len();
            if sim.now() >= deadline {
                return None;
            }
            sim.run_for(STEP);
        }
    }
}

/// What one run produced.
#[derive(Debug)]
pub struct Report {
    /// The seed.
    pub seed: u64,
    /// How it was run.
    pub setup: Setup,
    /// The cores' variants.
    pub variants: Variants,
    /// Each server's clock rate error, in parts per million.
    pub drifts: Vec<i64>,
    /// Who played which part, once a new leader had committed.
    pub cast: Option<Cast>,
    /// When the old leader was cut off.
    pub cut: Option<Instant>,
    /// Where the cut fell in the old leader's check-quorum window, by its own clock and
    /// counted from its election: its checks run within a tick before every 100 ms.
    pub phase: Duration,
    /// Why the run did not get as far as the voter's crash, if it did not.
    pub undone: Option<&'static str>,
    /// The trace as records.
    pub records: Vec<TraceRecord>,
    /// What the moirae export needs besides the records.
    pub run: RunHeader,
    /// How the run was scheduled.
    pub policy: Policy,
    /// When the last fault healed.
    pub last_heal: Instant,
    /// Where the run stopped.
    pub ended: Instant,
    /// The clients' history.
    pub history: History,
}

/// The simulator's configuration of a run.
fn config(seed: u64, setup: &Setup) -> SimConfig {
    let mut config = if setup.weather == Weather::Sweep {
        raft::faults_config(seed, setup.cluster.bitrot())
    } else {
        let mut config = SimConfig::new(seed);
        config.net.delay_min = Duration::from_millis(1);
        config.net.delay_max = Duration::from_millis(10);
        if setup.weather == Weather::SweepDisk {
            config.fs.latency_min = Duration::from_micros(100);
            config.fs.latency_max = Duration::from_millis(2);
        }
        config.policy = Some(Policy::Uniform);
        config
    };
    config.run_length_hint = SimConfig::run_length_hint_for(6, Duration::from_secs(8));
    config
}

/// Runs the scenario for `seed`.
#[must_use]
pub fn run(seed: u64, setup: Setup, variants: impl Into<Variants>) -> Report {
    let variants = variants.into();
    let mut rng = moirae_sched::stream(seed, "deposed");
    let mut sim = Sim::new(config(seed, &setup));
    let old = 1 + rng.below(SERVERS);
    let mut drifts = Vec::new();
    for id in 1..=SERVERS {
        let small = |n: u64| i64::try_from(n).expect("small");
        let drift = match setup.clocks {
            Clocks::InBound => {
                let magnitude = small(rng.below(334));
                if rng.below(2) == 0 {
                    magnitude
                } else {
                    -magnitude
                }
            }
            Clocks::SlowLeader if id == old => -small(650_000 + rng.below(100_001)),
            Clocks::SlowLeader => small(250_000 + rng.below(100_001)),
        };
        drifts.push(drift);
        sim.add_node_with_clock(small(rng.below(50_000_000)), drift);
    }
    let beside_old = sim.add_node();
    let beside_new = sim.add_node();
    let admin = sim.add_node();
    let mut stage = Stage {
        sim,
        setup,
        variants,
        range: setup.cluster.ranges()[0],
        old,
        beside_old,
        beside_new,
        admin,
        switch: Switch::default(),
        calls: 0,
        transfers: 0,
    };
    for id in 1..=SERVERS {
        stage.start(id, false);
    }
    if setup.weather == Weather::Sweep {
        for (n, client) in [(1, beside_old), (2, beside_new)] {
            let env = stage.sim.env(client);
            let inner = env.clone();
            env.spawn(
                "client",
                raft::client_on(
                    setup.cluster,
                    inner,
                    n,
                    SERVERS,
                    Arc::new(Mutex::new(ClientStats::default())),
                    RangeVariants::correct(),
                ),
            );
        }
    }
    let mut played = Played::default();
    if let Err(why) = play(&mut stage, &mut rng, &drifts, &mut played) {
        played.undone = Some(why);
    }
    let sim = stage.sim;
    let records = sim.trace();
    Report {
        seed,
        setup,
        variants,
        drifts,
        cast: played.cast,
        cut: played.cut,
        phase: played.phase,
        undone: played.undone,
        run: sim.run_header(),
        policy: sim.policy(),
        last_heal: played.last_heal,
        ended: sim.now(),
        history: History::from_trace(&records),
        records,
    }
}

/// What the driver did.
#[derive(Default)]
struct Played {
    cast: Option<Cast>,
    cut: Option<Instant>,
    phase: Duration,
    undone: Option<&'static str>,
    last_heal: Instant,
}

/// How long `local` of a clock with `drift` takes in global time.
fn global(drift: i64, local: Duration) -> Duration {
    let nanos = i128::try_from(local.as_nanos()).expect("small") * 1_000_000
        / (1_000_000 + i128::from(drift));
    Duration::from_nanos(u64::try_from(nanos).expect("positive"))
}

/// How long `global` lasts on a clock with `drift`.
fn local(drift: i64, global: Duration) -> Duration {
    let nanos = i128::try_from(global.as_nanos()).expect("small") * (1_000_000 + i128::from(drift))
        / 1_000_000;
    Duration::from_nanos(u64::try_from(nanos).expect("positive"))
}

/// The schedule of the module's documentation. An error is a run that did not get as far
/// as the voter's crash.
fn play(
    stage: &mut Stage,
    rng: &mut moirae_sched::Pcg32,
    drifts: &[i64],
    played: &mut Played,
) -> Result<(), &'static str> {
    let (old, range, setup) = (stage.old, stage.range, stage.setup);
    let (beside_old, beside_new, admin) = (stage.beside_old, stage.beside_new, stage.admin);
    let drift = drifts[usize::try_from(old - 1).expect("small")];
    let others: Vec<u64> = (1..=SERVERS).filter(|&s| s != old).collect();
    let pick = others[usize::try_from(rng.below(2)).expect("small")];

    // The old leader takes office.
    stage.sim.run_for(WARMUP);
    for _ in 0..8 {
        if stage.office(old).is_some() {
            break;
        }
        let leader = raft::leader_of_range(&stage.sim, range);
        stage.transfer(leader, old);
        stage.sim.run_for(Duration::from_millis(300));
    }
    // Something for a snapshot to hold: none to twenty puts, so that on some seeds the
    // leader has taken one already and on others it takes its first for the re-seed.
    let fill = rng.below(21);
    let env = stage.sim.env(beside_old);
    let inner = env.clone();
    env.spawn(
        "fill",
        raft::spread_on(setup.cluster, inner, 1, old, range, fill),
    );
    stage.sim.run_for(Duration::from_millis(300));
    stage.put(beside_old, old, OLD_KEY, "a0");
    stage.put(beside_new, old, NEW_KEY, "b0");
    stage.sim.run_for(Duration::from_millis(400));
    let window = Duration::from_micros(rng.below(100_000));
    stage.sim.run_for(global(drift, window));
    let Some((old_term, since)) = stage.office(old) else {
        return Err("the old leader was not in office");
    };

    // The new one is elected behind its back.
    let mut reader = Reader {
        next: stage.sim.trace_len(),
    };
    if setup.election == Election::Transfer {
        let mut stands = None;
        for _ in 0..3 {
            stage.transfer(old, pick);
            stands = reader.wait(&mut stage.sim, Duration::from_millis(60), |r| {
                matches!(
                    &r.event,
                    TraceEvent::RaftTerm { server, range: of, role, .. }
                        if *server == pick && *of == range && *role == "candidate"
                )
            });
            if stands.is_some() {
                break;
            }
        }
        if stands.is_none() {
            return Err("nobody stood after the transfer");
        }
    }
    let cut = stage.sim.now();
    played.cut = Some(cut);
    played.phase = Duration::from_nanos(
        u64::try_from(local(drift, cut.duration_since(since)).as_nanos() % ELECTION_MIN.as_nanos())
            .expect("small"),
    );
    let far: Vec<NodeId> = others
        .iter()
        .map(|&s| node(s))
        .chain([beside_new, admin])
        .collect();
    stage.sim.partition(&[node(old), beside_old], &far);
    if let Some((still, _)) = setup.pause {
        let env = stage.sim.env(node(old));
        stage.switch.stop(env.clock(), still);
    }
    stage.put(beside_old, old, OLD_KEY, "a1");
    let Some(TraceRecord {
        event:
            TraceEvent::RaftLeader {
                server: new,
                term: new_term,
                last_index,
                ..
            },
        ..
    }) = reader.wait(&mut stage.sim, Duration::from_secs(2), |r| {
        matches!(
            &r.event,
            TraceEvent::RaftLeader { server, range: of, term, .. }
                if *server != old && *of == range && *term > old_term
        )
    })
    else {
        return Err("no new leader");
    };
    let voter = others
        .iter()
        .copied()
        .find(|&s| s != new)
        .expect("three servers");
    let write = stage.put(beside_new, new, NEW_KEY, "b1");
    let index = last_index + 1;
    if reader
        .wait(&mut stage.sim, Duration::from_secs(2), |r| {
            matches!(
                &r.event,
                TraceEvent::RaftCommit { server, range: of, term, index: at }
                    if *server == new && *of == range && *term == new_term && *at >= index
            )
        })
        .is_none()
    {
        return Err("the new leader committed nothing");
    }
    played.cast = Some(Cast {
        old,
        old_term,
        new,
        new_term,
        voter,
        index,
    });

    if let Some(after) = setup.read_at_the_old {
        let answered = reader.wait(
            &mut stage.sim,
            Duration::from_millis(300),
            |r| matches!(&r.event, TraceEvent::ClientReturn { client, .. } if *client == write),
        );
        if answered.is_none() {
            return Err("the new leader answered nothing");
        }
        stage.sim.run_for(after);
        stage.get(beside_old, old, NEW_KEY);
        stage.sim.run_for(Duration::from_millis(400));
        stage.sim.heal();
        played.last_heal = stage.sim.now();
        stage.sim.run_for(Duration::from_millis(1500));
        return Ok(());
    }

    // The voter crashes, its store is lost, and the links move while it is down.
    stage.sim.run_for(Duration::from_micros(rng.below(10_001)));
    stage.sim.crash(node(voter));
    if setup.away == Away::Down {
        stage.sim.crash(node(new));
    }
    stage.sim.heal();
    match setup.away {
        Away::Cut => stage.sim.partition(
            &[node(new), beside_new, admin],
            &[node(old), node(voter), beside_old],
        ),
        Away::OnlyTheVoter => stage.sim.partition(&[node(new)], &[node(voter)]),
        Away::Down | Away::Nothing => {}
    }
    stage.sim.run_for(Duration::from_micros(rng.below(20_001)));
    stage.sim.restart(node(voter));
    stage.start(voter, setup.lost);
    if let Some((still, for_)) = setup.pause {
        if still == Still::Clock {
            // Its heartbeats stand still with its clock, so only a write makes it speak.
            stage.sim.run_for(Duration::from_millis(5));
            stage.put(beside_old, old, SECOND_KEY, "c1");
        }
        if stage.sim.now() < cut + for_ {
            stage.sim.run_until(cut + for_);
        }
        let env = stage.sim.env(node(old));
        stage.switch.go(env.clock());
    }

    // The old leader commits a second entry there, or leaves office without.
    if stage.office(old).is_some_and(|(term, _)| term == old_term) {
        reader.wait(&mut stage.sim, HOLD, |r| match &r.event {
            TraceEvent::RaftCommit {
                server,
                range: of,
                term,
                index: at,
            } => *server == old && *of == range && *term == old_term && *at >= index,
            TraceEvent::RaftTerm {
                server,
                range: of,
                role,
                ..
            } => *server == old && *of == range && *role != "leader",
            _ => false,
        });
        // Its answer to its client, and the voter's apply.
        stage.sim.run_for(Duration::from_millis(60));
    }

    // Everything comes back, and the clients look.
    stage.sim.heal();
    if setup.away == Away::Down {
        stage.sim.restart(node(new));
        stage.start(new, false);
    }
    played.last_heal = stage.sim.now();
    stage.sim.run_for(Duration::from_millis(700));
    stage.put(beside_new, new, NEW_KEY, "b2");
    stage.get(beside_new, new, OLD_KEY);
    stage.sim.run_for(Duration::from_millis(1500));
    Ok(())
}

// --- What a run shows ---

/// The checks that [`Report::findings`] asks. The range layer's are asked on the node
/// alone.
pub const CHECKS: [&str; 10] = [
    "election safety",
    "log matching",
    "leader completeness",
    "state machine safety",
    "commit by the current term",
    "committed entries stay",
    "commit majority",
    "the range layer's checks",
    "linearizability",
    "a server stopped",
];

/// How a run ended for the old leader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The run did not get as far as the voter's crash.
    Undone(&'static str),
    /// It committed an entry of its own at an index where the new leader had committed
    /// another.
    CommittedTwice,
    /// It left office without.
    LeftOffice,
    /// It did neither while the driver waited.
    Neither,
}

/// When what happened, in a run that got as far as the voter's crash.
#[derive(Clone, Debug, Default)]
pub struct Milestones {
    /// The new leader's election, by its decision.
    pub elected: Option<Instant>,
    /// Its first commit.
    pub committed: Option<Instant>,
    /// The voter's crash.
    pub crashed: Option<Instant>,
    /// The voter's refusal of its store.
    pub refused: Option<Instant>,
    /// The first rejection with the refused mark that reached the old leader.
    pub rejected: Option<Instant>,
    /// The old leader's first stream to the voter.
    pub streamed: Option<Instant>,
    /// How many chunks the voter acknowledged to the old leader.
    pub chunks: usize,
    /// When it answered that the snapshot is installed.
    pub installed: Option<Instant>,
    /// The old leader's first match of the voter's rebuilt log.
    pub matched: Option<Instant>,
    /// The old leader's commit at the index, or past it.
    pub second: Option<Instant>,
    /// The answer to the write at the old leader.
    pub answered: Option<Instant>,
    /// When the old leader left office, and whether check quorum took it.
    pub left: Option<(Instant, bool)>,
}

impl Report {
    /// The milestones of the run.
    #[must_use]
    pub fn milestones(&self) -> Milestones {
        let mut m = Milestones::default();
        let Some(cast) = self.cast else {
            return m;
        };
        let range = self.setup.cluster.ranges()[0];
        let (from_voter, to_old) = (server_addr(cast.voter), server_addr(cast.old));
        let mut payloads: BTreeMap<MessageId, Bytes> = BTreeMap::new();
        let mut lost = false;
        for r in &self.records {
            match &r.event {
                TraceEvent::RaftLeader {
                    server,
                    range: of,
                    term,
                    ..
                } if (*server, *of, *term) == (cast.new, range, cast.new_term) => {
                    m.elected.get_or_insert(r.decided);
                }
                TraceEvent::RaftCommit {
                    server,
                    range: of,
                    term,
                    index,
                } if *of == range && *index >= cast.index => {
                    if (*server, *term) == (cast.new, cast.new_term) {
                        m.committed.get_or_insert(r.decided);
                    } else if (*server, *term) == (cast.old, cast.old_term) {
                        m.second.get_or_insert(r.decided);
                    }
                }
                TraceEvent::NodeCrashed { node: n } if *n == node(cast.voter) => {
                    m.crashed.get_or_insert(r.at);
                    lost = true;
                }
                TraceEvent::RaftRefused { server, .. } if *server == cast.voter && lost => {
                    m.refused.get_or_insert(r.at);
                }
                TraceEvent::RaftSnapshotStreams {
                    server,
                    range: of,
                    to,
                    ..
                } if (*server, *of, *to) == (cast.old, range, cast.voter) && lost => {
                    m.streamed.get_or_insert(r.at);
                }
                TraceEvent::RaftMatchStarted {
                    range: of,
                    follower,
                    ..
                } if lost
                    && r.node == Some(node(cast.old))
                    && (*of, *follower) == (range, cast.voter) =>
                {
                    m.matched.get_or_insert(r.at);
                }
                TraceEvent::RaftQuorumLost {
                    server,
                    range: of,
                    term,
                    ..
                } if (*server, *of, *term) == (cast.old, range, cast.old_term) => {
                    m.left = Some((r.decided, true));
                }
                TraceEvent::RaftTerm {
                    server,
                    range: of,
                    role,
                    ..
                } if (*server, *of) == (cast.old, range)
                    && *role != "leader"
                    && m.elected.is_some() =>
                {
                    m.left.get_or_insert((r.decided, false));
                }
                TraceEvent::MessageSent {
                    id,
                    from,
                    to,
                    payload,
                } if lost && (*from, *to) == (from_voter, to_old) => {
                    payloads.insert(*id, payload.clone());
                }
                TraceEvent::MessageDelivered { id, dup: false, .. } => {
                    let Some(payload) = payloads.remove(id) else {
                        continue;
                    };
                    for (of, message) in messages_of(&payload) {
                        if of != range {
                            continue;
                        }
                        match message {
                            Message::AppendEntriesResponse { refused: true, .. } => {
                                m.rejected.get_or_insert(r.at);
                            }
                            Message::InstallSnapshotResponse { status, .. } => {
                                m.chunks += 1;
                                if status == SnapshotStatus::Installed {
                                    m.installed.get_or_insert(r.at);
                                }
                            }
                            _ => {}
                        }
                    }
                }
                TraceEvent::ClientReturn { client, .. } if *client == self.write_at_the_old() => {
                    m.answered.get_or_insert(r.at);
                }
                _ => {}
            }
        }
        m
    }

    /// The process of the write the old leader takes once it is cut off: the driver's
    /// third call.
    fn write_at_the_old(&self) -> u64 {
        CALLER | 3
    }

    /// How the run ended for the old leader.
    #[must_use]
    pub fn outcome(&self) -> Outcome {
        if let Some(why) = self.undone {
            return Outcome::Undone(why);
        }
        let m = self.milestones();
        if m.second.is_some() {
            Outcome::CommittedTwice
        } else if m.left.is_some() {
            Outcome::LeftOffice
        } else {
            Outcome::Neither
        }
    }

    /// Every check of the raft sweep that reports the run, with its message. The log
    /// checks are asked one by one, so that one does not hide another. [`CHECKS`] names
    /// what was asked.
    #[must_use]
    pub fn findings(&self) -> Vec<(&'static str, String)> {
        let traced = || crate::traced(&self.records);
        let mut found = Vec::new();
        let mut ask = |name: &'static str, verdict: Result<(), String>| {
            if let Err(why) = verdict {
                found.push((name, why));
            }
        };
        ask("election safety", invariants::election_safety(traced()));
        ask("log matching", invariants::log_matching(traced()));
        ask(
            "leader completeness",
            invariants::leader_completeness(traced()),
        );
        ask(
            "state machine safety",
            invariants::state_machine_safety(traced()),
        );
        ask(
            "commit by the current term",
            invariants::commit_by_current_term(traced()),
        );
        ask(
            "committed entries stay",
            invariants::committed_never_truncated(traced()),
        );
        ask(
            "commit majority",
            invariants::commit_majority(traced(), SERVERS as usize),
        );
        if self
            .records
            .iter()
            .any(|r| matches!(r.event, TraceEvent::RangeCreated { .. }))
        {
            ask(
                "the range layer's checks",
                ananke_shard::invariants::all(&self.records).map_err(|why| why.to_string()),
            );
        }
        ask(
            "linearizability",
            lin::check(&self.history).map_err(|why| why.to_string()),
        );
        if let Some(why) = self.records.iter().find_map(|r| match &r.event {
            TraceEvent::RaftServerFailed { server, reason } => {
                Some(format!("server {server} failed: {reason}"))
            }
            _ => None,
        }) {
            ask("a server stopped", Err(why));
        }
        found
    }

    /// The first record at which the checker that the sweeps run beside a run reports it,
    /// with its message.
    #[must_use]
    pub fn first_report(&self) -> Option<(&TraceRecord, String)> {
        let mut checker = invariants::Checker::new(SERVERS as usize);
        for (record, traced) in self.records.iter().zip(crate::traced(&self.records)) {
            checker.push(traced);
            if let Err(why) = checker.verdict() {
                return Some((record, why));
            }
        }
        None
    }

    /// What the raft sweep's own check says of the run, in its order and its words. It is
    /// told the clocks' rates, by which it bounds an election timer.
    ///
    /// # Errors
    ///
    /// The first violation.
    pub fn check(&self) -> Result<(), String> {
        let mut report = raft::Report::over_a_run(raft::Run {
            seed: self.seed,
            variants: self.variants,
            policy: self.policy,
            header: self.run.clone(),
            records: self.records.clone(),
            last_heal: self.last_heal,
            ended: self.ended,
            isolations: Vec::new(),
            history: self.history.clone(),
            clients: ClientStats::default(),
            ranges: self.setup.cluster.hosted(),
            key_range: self.setup.cluster.key_range(),
            stopped: None,
        });
        report.schedule.drifts.clone_from(&self.drifts);
        report.check()
    }

    /// The run in one line: times in milliseconds from the cut.
    #[must_use]
    pub fn line(&self) -> String {
        let mut out = format!("seed {}: ", self.seed);
        let (Some(cast), Some(cut)) = (self.cast, self.cut) else {
            let _ = write!(out, "undone: {}", self.undone.unwrap_or("no cast"));
            return out;
        };
        let m = self.milestones();
        let at = |t: Option<Instant>| {
            t.map_or_else(|| "-".to_owned(), |t| format!("{:+.1}", offset(t, cut)))
        };
        let _ = write!(
            out,
            "old {} t{}, new {} t{}, voter {}, index {}, phase {:.0}: elected {}, committed {}, \
             crash {}, refused {}, rejection {}, stream {}, {} answers, installed {}, matched {}, \
             SECOND COMMIT {}, answered {}, left {}",
            cast.old,
            cast.old_term,
            cast.new,
            cast.new_term,
            cast.voter,
            cast.index,
            ms(self.phase),
            at(m.elected),
            at(m.committed),
            at(m.crashed),
            at(m.refused),
            at(m.rejected),
            at(m.streamed),
            m.chunks,
            at(m.installed),
            at(m.matched),
            at(m.second),
            at(m.answered),
            m.left.map_or_else(
                || "-".to_owned(),
                |(t, quorum)| format!(
                    "{:+.1}{}",
                    offset(t, cut),
                    if quorum { " by check quorum" } else { "" }
                )
            ),
        );
        out
    }

    /// The records that tell the run, one a line, from just before the cut.
    #[must_use]
    pub fn story(&self) -> Vec<String> {
        let (Some(cast), Some(cut)) = (self.cast, self.cut) else {
            return Vec::new();
        };
        let range = self.setup.cluster.ranges()[0];
        let mut out = Vec::new();
        for r in &self.records {
            if offset(r.at, cut) < -40.0 {
                continue;
            }
            let told = match &r.event {
                TraceEvent::RaftTerm { range: of, .. }
                | TraceEvent::RaftLeader { range: of, .. }
                | TraceEvent::RaftTransfer { range: of, .. }
                | TraceEvent::RaftQuorumLost { range: of, .. }
                | TraceEvent::RaftReplicaRefused { range: of, .. }
                | TraceEvent::RaftReseeded { range: of, .. }
                | TraceEvent::RaftSnapshot { range: of, .. }
                | TraceEvent::RaftSnapshotStreams { range: of, .. }
                | TraceEvent::RaftProgressReset { range: of, .. }
                | TraceEvent::RaftMatchStarted { range: of, .. }
                | TraceEvent::RaftRecovered { range: of, .. }
                | TraceEvent::RaftProposed { range: of, .. }
                | TraceEvent::RaftTruncate { range: of, .. }
                | TraceEvent::RaftVote {
                    range: of,
                    pre: false,
                    ..
                } => *of == range,
                TraceEvent::RaftAppend {
                    range: of, index, ..
                }
                | TraceEvent::RaftCommit {
                    range: of, index, ..
                }
                | TraceEvent::RaftApply {
                    range: of, index, ..
                } => *of == range && *index >= cast.index,
                TraceEvent::RaftRefused { .. }
                | TraceEvent::RaftAdopted { .. }
                | TraceEvent::RaftServerFailed { .. }
                | TraceEvent::PartitionStarted { .. }
                | TraceEvent::PartitionHealed { .. }
                | TraceEvent::LinkBlocked { .. }
                | TraceEvent::LinkUnblocked { .. }
                | TraceEvent::NodeCrashed { .. }
                | TraceEvent::NodeRestarted { .. } => true,
                TraceEvent::ClientInvoke { client, .. }
                | TraceEvent::ClientReturn { client, .. } => client & CALLER == CALLER,
                _ => false,
            };
            if told {
                out.push(format!("{:+9.3} ms  {:?}", offset(r.at, cut), r.event));
            }
        }
        out
    }
}

// --- What the sweeps reach ---

/// A leader in office after a later term's leader of its range was elected.
#[derive(Clone, Debug)]
pub struct Stay {
    /// The range.
    pub range: u64,
    /// The deposed leader.
    pub old: u64,
    /// The later one.
    pub new: u64,
    /// The later one's election.
    pub from: Instant,
    /// When the deposed one left office.
    pub until: Instant,
    /// For how long of it the third server was up and linked with both, both ways.
    pub third_reaches_both: Duration,
    /// Whether the third server was linked with the later leader at one time of it, and
    /// with the deposed one at a later time.
    pub third_moves_over: bool,
    /// How often the third server crashed in it.
    pub third_crashes: usize,
}

/// A replica whose store was refused for lost state.
#[derive(Clone, Debug)]
pub struct Loss {
    /// The range.
    pub range: u64,
    /// The server.
    pub server: u64,
    /// The server's last crash before the refusal.
    pub crashed: Instant,
    /// The refusal.
    pub refused: Instant,
    /// The highest term in which the lost store had granted a vote or stood itself.
    pub voted: u64,
    /// When the replica held a log again, and the term it held it in.
    pub reseeded: Option<(Instant, u64)>,
    /// How far the crash was from the nearest stay of a deposed leader of the range; zero
    /// inside one.
    pub nearest_stay: Option<Duration>,
    /// The leader of a term below `voted` that was in office after the refusal, if there
    /// was one: what issue #348 needs.
    pub outvoted: Option<u64>,
    /// How long two other servers both led the range while this one sat refused, and for
    /// how long of that it was linked, both ways, with the deposed one, and with both.
    pub between_two: Duration,
    /// See [`Loss::between_two`].
    pub linked_with_the_deposed: Duration,
    /// See [`Loss::between_two`].
    pub linked_with_both: Duration,
}

/// What one run of a sweep reached.
#[derive(Clone, Debug, Default)]
pub struct Exposure {
    /// Every stay of a deposed leader.
    pub stays: Vec<Stay>,
    /// Every lost store, once per replica that it held.
    pub losses: Vec<Loss>,
}

/// One leader's time in office.
struct Office {
    server: u64,
    range: u64,
    term: u64,
    from: Instant,
    until: Instant,
}

/// Reads a run of `servers` servers for the deposed leaders that stayed in office, and
/// for the stores that were lost.
#[must_use]
pub fn exposure(records: &[TraceRecord], servers: u64) -> Exposure {
    let end = records.last().map_or(Instant::ZERO, |r| r.at);
    let mut open: BTreeMap<(u64, u64), (u64, Instant)> = BTreeMap::new();
    let mut offices: Vec<Office> = Vec::new();
    let mut voted: BTreeMap<(u64, u64), u64> = BTreeMap::new();
    let mut terms: BTreeMap<(u64, u64), u64> = BTreeMap::new();
    let mut crashed: BTreeMap<u64, Instant> = BTreeMap::new();
    let mut losses: Vec<Loss> = Vec::new();
    // The links that are blocked and the nodes that are down, from each change on.
    let mut blocked: BTreeSet<(NodeId, NodeId)> = BTreeSet::new();
    let mut down: BTreeSet<NodeId> = BTreeSet::new();
    let mut world: Vec<(Instant, BTreeSet<(NodeId, NodeId)>, BTreeSet<NodeId>)> =
        vec![(Instant::ZERO, BTreeSet::new(), BTreeSet::new())];
    let mut crashes: Vec<(Instant, NodeId)> = Vec::new();
    let mut close =
        |open: &mut BTreeMap<(u64, u64), (u64, Instant)>, at: (u64, u64), until: Instant| {
            if let Some((term, from)) = open.remove(&at) {
                offices.push(Office {
                    server: at.0,
                    range: at.1,
                    term,
                    from,
                    until,
                });
            }
        };
    let pairs = |groups: &[Vec<NodeId>]| -> Vec<(NodeId, NodeId)> {
        let mut out = Vec::new();
        for (i, a) in groups.iter().enumerate() {
            for (j, b) in groups.iter().enumerate() {
                if i != j {
                    out.extend(a.iter().flat_map(|&x| b.iter().map(move |&y| (x, y))));
                }
            }
        }
        out
    };
    for r in records {
        match &r.event {
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } => {
                close(&mut open, (*server, *range), r.decided);
                open.insert((*server, *range), (*term, r.decided));
            }
            TraceEvent::RaftTerm {
                server,
                range,
                term,
                role,
                ..
            } => {
                terms.insert((*server, *range), *term);
                if *role != "leader" {
                    close(&mut open, (*server, *range), r.decided);
                }
                if *role == "candidate" {
                    let highest = voted.entry((*server, *range)).or_default();
                    *highest = (*highest).max(*term);
                }
            }
            TraceEvent::RaftVote {
                server,
                range,
                term,
                granted: true,
                pre: false,
                ..
            } => {
                let highest = voted.entry((*server, *range)).or_default();
                *highest = (*highest).max(*term);
            }
            TraceEvent::NodeCrashed { node: n } => {
                let server = u64::from(n.get());
                crashed.insert(server, r.at);
                crashes.push((r.at, *n));
                let held: Vec<(u64, u64)> =
                    open.keys().copied().filter(|&(s, _)| s == server).collect();
                for at in held {
                    close(&mut open, at, r.at);
                }
                down.insert(*n);
                world.push((r.at, blocked.clone(), down.clone()));
            }
            TraceEvent::NodeRestarted { node: n } => {
                down.remove(n);
                world.push((r.at, blocked.clone(), down.clone()));
            }
            TraceEvent::PartitionStarted { groups } => {
                blocked.extend(pairs(groups));
                world.push((r.at, blocked.clone(), down.clone()));
            }
            TraceEvent::PartitionHealed { groups } => {
                for pair in pairs(groups) {
                    blocked.remove(&pair);
                }
                world.push((r.at, blocked.clone(), down.clone()));
            }
            TraceEvent::LinkBlocked { from, to } => {
                blocked.insert((*from, *to));
                world.push((r.at, blocked.clone(), down.clone()));
            }
            TraceEvent::LinkUnblocked { from, to } => {
                blocked.remove(&(*from, *to));
                world.push((r.at, blocked.clone(), down.clone()));
            }
            TraceEvent::RaftReplicaRefused { server, range } => {
                losses.push(Loss {
                    range: *range,
                    server: *server,
                    crashed: crashed.get(server).copied().unwrap_or(r.at),
                    refused: r.at,
                    voted: voted.remove(&(*server, *range)).unwrap_or(0),
                    reseeded: None,
                    nearest_stay: None,
                    outvoted: None,
                    between_two: Duration::ZERO,
                    linked_with_the_deposed: Duration::ZERO,
                    linked_with_both: Duration::ZERO,
                });
            }
            TraceEvent::RaftRecovered {
                server,
                range,
                term,
                state,
                ..
            } => {
                terms.insert((*server, *range), *term);
                if *state != RecoveredAs::Refused {
                    reseeded(&mut losses, *server, *range, r.at, *term);
                }
            }
            TraceEvent::RaftAppend { server, range, .. } => {
                let term = terms.get(&(*server, *range)).copied().unwrap_or(0);
                reseeded(&mut losses, *server, *range, r.at, term);
            }
            _ => {}
        }
    }
    let left: Vec<(u64, u64)> = open.keys().copied().collect();
    for at in left {
        close(&mut open, at, end);
    }
    let mut stays: Vec<Stay> = Vec::new();
    for old in &offices {
        let Some(new) = offices
            .iter()
            .filter(|o| {
                o.range == old.range
                    && o.server != old.server
                    && o.term > old.term
                    && o.from < old.until
            })
            .min_by_key(|o| o.from)
        else {
            continue;
        };
        let (from, until) = (new.from.max(old.from), old.until);
        let mut stay = Stay {
            range: old.range,
            old: old.server,
            new: new.server,
            from,
            until,
            third_reaches_both: Duration::ZERO,
            third_moves_over: false,
            third_crashes: 0,
        };
        // On three servers there is one third; on more the links are not read.
        if servers == 3 {
            let third = node(6 - old.server - new.server);
            let (a, b) = (node(old.server), node(new.server));
            let mut met_new = false;
            for (i, (since, blocked, down)) in world.iter().enumerate() {
                let to = world.get(i + 1).map_or(end, |next| next.0).min(until);
                let since = (*since).max(from);
                if since >= to || down.contains(&third) {
                    continue;
                }
                let linked = |x: NodeId| {
                    !down.contains(&x)
                        && !blocked.contains(&(x, third))
                        && !blocked.contains(&(third, x))
                };
                if linked(a) && linked(b) {
                    stay.third_reaches_both += to.duration_since(since);
                }
                stay.third_moves_over |= met_new && linked(a) && !linked(b);
                met_new |= linked(b);
            }
            stay.third_crashes = crashes
                .iter()
                .filter(|(at, n)| *n == third && from <= *at && *at < until)
                .count();
        }
        stays.push(stay);
    }
    for loss in &mut losses {
        loss.nearest_stay = stays
            .iter()
            .filter(|s| s.range == loss.range)
            .map(|s| {
                if loss.crashed < s.from {
                    s.from.duration_since(loss.crashed)
                } else {
                    loss.crashed.duration_since(s.until)
                }
            })
            .min();
        loss.outvoted = offices
            .iter()
            .find(|o| {
                o.range == loss.range
                    && o.server != loss.server
                    && o.term < loss.voted
                    && o.from < loss.refused
                    && o.until > loss.refused
            })
            .map(|o| o.server);
        let held = loss.reseeded.map_or(end, |(at, _)| at);
        for stay in stays
            .iter()
            .filter(|s| s.range == loss.range && s.old != loss.server && s.new != loss.server)
        {
            let me = node(loss.server);
            for (i, (since, blocked, down)) in world.iter().enumerate() {
                let to = world
                    .get(i + 1)
                    .map_or(end, |next| next.0)
                    .min(stay.until)
                    .min(held);
                let since = (*since).max(stay.from).max(loss.refused);
                if since >= to {
                    continue;
                }
                let linked = |x: u64| {
                    let x = node(x);
                    !down.contains(&me)
                        && !down.contains(&x)
                        && !blocked.contains(&(x, me))
                        && !blocked.contains(&(me, x))
                };
                let lasts = to.duration_since(since);
                loss.between_two += lasts;
                if linked(stay.old) {
                    loss.linked_with_the_deposed += lasts;
                    if linked(stay.new) {
                        loss.linked_with_both += lasts;
                    }
                }
            }
        }
    }
    Exposure { stays, losses }
}

/// Marks the last loss of `server`'s replica of `range` as re-seeded, if it was not.
fn reseeded(losses: &mut [Loss], server: u64, range: u64, at: Instant, term: u64) {
    if let Some(loss) = losses
        .iter_mut()
        .rev()
        .find(|l| l.server == server && l.range == range)
        && loss.reseeded.is_none()
    {
        loss.reseeded = Some((at, term));
    }
}

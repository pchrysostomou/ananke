//! [`SimEnv`]: the deterministic simulator (SPEC.md §1.1, §1.3, §1.4).
//!
//! A [`Sim`] owns a single-threaded executor, a virtual clock, a seeded generator, an
//! in-memory network fabric and one in-memory disk per node. Each node gets a
//! [`SimEnv`], which implements [`Environment`]. Nothing in a run depends on wall-clock
//! time, thread scheduling or OS entropy, so two runs with the same [`SimConfig`]
//! produce byte-identical traces.
//!
//! Scheduling policy (DECISIONS.md D-016): every decision comes from a
//! [`moirae_sched::Scheduler`], chosen per seed by [`moirae_sched::Policy::for_seed`]
//! unless [`SimConfig::policy`] fixes it: half the seeds pick uniformly at random among
//! the runnable tasks, the rest run PCT. Every choice is recorded as
//! [`TraceEvent::TaskPolled`]. When nothing is runnable, virtual time jumps to the next
//! timer or message delivery.
//!
//! Randomness (D-017): every stream is derived from the seed by name, so a scheduling
//! change never moves a fault draw or a protocol draw; see `rng.rs`.
//!
//! Ties at equal virtual timestamps are broken by one sequence counter shared by timers
//! and deliveries, never by container iteration order; see `state.rs`.

mod clock;
mod finished;
mod fs;
mod net;
mod recording;
mod rng;
mod state;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use moirae_sched::Policy;

pub use self::clock::{SimClock, SimSleep};
pub use self::finished::Trace;
pub use self::fs::{Disk, Refused, SimFile, SimFs};
pub use self::net::{SimNet, SimRecv, SimSocket};
pub use self::recording::{PanicTrace, SimulationPanic, catch_sim_panic};
pub use self::rng::SimRng;
use self::state::{BoxFuture, Shared, SimTask, State};
use crate::{Decision, Environment, Instant, NodeId, Payload, TaskHandle, TraceEvent, WallTime};

/// Network fault injection (SPEC.md §1.4).
#[derive(Clone, Debug)]
pub struct NetFaults {
    /// Probability that a sent message is lost outright.
    pub p_drop: f64,
    /// Probability that a sent message is delivered twice: the copy takes its own
    /// delay, so it arrives before or after the original (SPEC §1.4). Drawn on the
    /// network stream only when above zero, so a zero leaves every trace unchanged.
    pub p_duplicate: f64,
    /// Shortest delivery delay.
    pub delay_min: Duration,
    /// Longest delivery delay. Messages with different delays reorder. A frame's
    /// delay starts once its sending socket has written its last byte (below).
    pub delay_max: Duration,
    /// How many frames may wait behind the one a sending socket is writing to a
    /// destination before the oldest waiting frame is dropped, traced
    /// `MessageDropped` with [`DropReason::QueueFull`](crate::DropReason::QueueFull):
    /// the bounded, drop-oldest queue per destination of D-015. `RealEnv`'s
    /// [`SEND_QUEUE_LEN`](crate::real::SEND_QUEUE_LEN), 1 024, by default. At least 1.
    // PROPOSED(D-056): SimEnv's bounded, drop-oldest queue per (sending socket,
    // destination), drained at a modelled per-link rate.
    pub send_queue_len: usize,
    /// How fast a sending socket writes its queue to one destination, in bytes per
    /// second: a frame of `n` bytes takes `n` over this, rounded up to the nanosecond,
    /// once the frames ahead of it are written. The queue fills when frames are sent
    /// to one destination faster than this drains them, which is how `RealEnv`'s
    /// fills. A gigabit link, 125 000 000, by default. Positive.
    // PROPOSED(D-056): SimEnv's bounded, drop-oldest queue per (sending socket,
    // destination), drained at a modelled per-link rate.
    pub link_bytes_per_sec: u64,
}

/// A gigabit link's rate in bytes per second, [`NetFaults::link_bytes_per_sec`]'s
/// default.
// PROPOSED(D-056): SimEnv's bounded, drop-oldest queue per (sending socket,
// destination), drained at a modelled per-link rate.
pub const GIGABIT_BYTES_PER_SEC: u64 = 125_000_000;

impl Default for NetFaults {
    fn default() -> Self {
        Self {
            p_drop: 0.0,
            p_duplicate: 0.0,
            delay_min: Duration::from_millis(1),
            delay_max: Duration::from_millis(1),
            send_queue_len: crate::real::SEND_QUEUE_LEN,
            link_bytes_per_sec: GIGABIT_BYTES_PER_SEC,
        }
    }
}

/// Filesystem fault injection (SPEC.md §1.3).
#[derive(Clone, Debug)]
pub struct FsFaults {
    /// Probability that `sync` actually persists. `1.0` is strict mode.
    pub p_durable: f64,
    /// Probability, per block per crash, that one bit of the block flips on disk. Bit
    /// rot: the storage engine's checksums must catch it.
    pub p_bitrot: f64,
    /// The block size bit rot is drawn over, in bytes.
    pub block_size: u64,
    /// The least time any filesystem operation takes.
    pub latency_min: Duration,
    /// The most time any filesystem operation takes; a delay is drawn uniformly from
    /// the range for every operation. Zero, the default, makes every operation
    /// complete at the instant it was issued and draws nothing. With a range, an
    /// operation in flight when the node crashes never reaches the disk, and the
    /// time between a write and its sync is a real window for a crash to land in.
    /// [`Sim::set_disk_delay`] gives one node another range while a run goes on.
    pub latency_max: Duration,
}

impl Default for FsFaults {
    fn default() -> Self {
        Self {
            p_durable: 1.0,
            p_bitrot: 0.0,
            block_size: 4096,
            latency_min: Duration::ZERO,
            latency_max: Duration::ZERO,
        }
    }
}

/// Per-node clock imperfection (SPEC.md §1.2), drawn when a node is added.
#[derive(Clone, Debug, Default)]
pub struct ClockFaults {
    /// Largest constant offset, either sign, between a node's clock and global time.
    pub max_skew: Duration,
    /// Largest rate error in parts per million, either sign. Must be below 1,000,000.
    pub max_drift_ppm: u32,
}

/// Everything that determines a run.
#[derive(Clone, Debug)]
pub struct SimConfig {
    /// The seed. Same config, same trace.
    pub seed: u64,
    /// Network faults.
    pub net: NetFaults,
    /// Filesystem faults.
    pub fs: FsFaults,
    /// Clock faults.
    pub clock: ClockFaults,
    /// What a node with zero skew reads as wall time at global time zero.
    pub wall_epoch: WallTime,
    /// The scheduling policy (D-016); `None` picks one from the seed, which is what a
    /// fuzz campaign wants. Fix it to compare the two on one seed.
    pub policy: Option<Policy>,
    /// PCT's estimate of the run's total polls, which sets its change-point rate
    /// (moirae-sched `Pct`). Derive it with [`SimConfig::run_length_hint_for`] from the
    /// scenario's duration and node count; it is never a per-task poll budget.
    pub run_length_hint: u64,
    /// How many times one task may be polled at a single virtual instant. A task that
    /// keeps itself runnable without letting time move is a busy loop; exceeding this
    /// records [`TraceEvent::PollBudgetExceeded`] and panics, so a 10k-seed run fails
    /// instead of hanging. Unrelated to `run_length_hint`.
    pub poll_budget: u64,
    /// What the trace keeps of a frame in the place of its bytes: `None`, the default, keeps
    /// the bytes. With a function here the trace is *lean*. It keeps what the function makes
    /// of each frame's bytes, which may still be the bytes, and no
    /// [`TraceEvent::TaskPolled`]. The run itself is the same.
    // D-264
    pub lean: Option<fn(&bytes::Bytes) -> Payload>,
}

impl SimConfig {
    /// No faults, one millisecond message delay, wall epoch 2026-01-01T00:00:00Z.
    #[must_use]
    pub fn new(seed: u64) -> Self {
        Self {
            seed,
            net: NetFaults::default(),
            fs: FsFaults::default(),
            clock: ClockFaults::default(),
            wall_epoch: WallTime::from_unix_nanos(1_767_225_600 * 1_000_000_000),
            policy: None,
            run_length_hint: 10_000,
            poll_budget: 100_000,
            lean: None,
        }
    }

    /// A [`run_length_hint`](Self::run_length_hint) for a scenario: one poll per node per
    /// millisecond of virtual time, which is the right order of magnitude for
    /// message-driven protocols with timers in the tens of milliseconds.
    ///
    /// It counts no ranges: a scenario whose nodes hold many asks
    /// [`run_length_hint_with`](Self::run_length_hint_with).
    #[must_use]
    pub fn run_length_hint_for(nodes: u32, duration: Duration) -> u64 {
        Self::run_length_hint_with(nodes, 1, duration)
    }

    /// The hint for a scenario in which each node holds `ranges` ranges: `ranges` / 200 polls more
    /// per node and millisecond, rounded down to whole polls. With one range, or none, it is
    /// [`run_length_hint_for`](Self::run_length_hint_for)'s number, which every scenario with a
    /// pinned trace was given.
    ///
    /// A node's polls do not grow in step with its ranges, since the heartbeats of all its ranges
    /// to one node travel in one frame. Three nodes that stand still were polled 14,936 times in
    /// ten seconds with 1 range, 26,972 times with 100 and 61,376 times with 300. The hint is
    /// 30,000, 45,000 and 75,000 there: above each of them, and by less as the ranges grow.
    // D-264: measured in run 52101479536. Beyond 300 ranges it goes on in a straight line, which
    // nothing has measured.
    #[must_use]
    pub fn run_length_hint_with(nodes: u32, ranges: u64, duration: Duration) -> u64 {
        const RANGES_PER_POLL: u128 = 200;
        let millis = u64::try_from(duration.as_millis()).unwrap_or(u64::MAX);
        let nodes_alone = u64::from(nodes).saturating_mul(millis.max(1));
        if ranges <= 1 {
            return nodes_alone;
        }
        let of_ranges =
            u128::from(nodes_alone).saturating_mul(u128::from(ranges)) / RANGES_PER_POLL;
        nodes_alone.saturating_add(u64::try_from(of_ranges).unwrap_or(u64::MAX))
    }
}

/// One trace entry: when, on which node, what.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TraceRecord {
    /// Global virtual time when the event was recorded: its durability time, since a
    /// node traces what a step did once it is durable (D-026). A check about what was
    /// durable when reads this, or the records' order (D-047).
    pub at: Instant,
    /// Global virtual time when the step that produced the event took it: its
    /// decision time, at or before `at`, and equal to it for every event recorded
    /// as it happens — sends, deliveries, drops, faults, and whatever a node traces
    /// with [`Environment::trace`]. A check about why a server did something, and
    /// so about what it could have known by then, reads this (D-047).
    // D-047: every trace record carries its decision time and its durability time.
    pub decided: Instant,
    /// The node the event belongs to; `None` for the simulator itself.
    pub node: Option<NodeId>,
    /// The event.
    pub event: TraceEvent,
}

impl TraceRecord {
    /// When the peer's message that the step behind this record took reached its
    /// node, in global virtual time, for a record that says: a term change taken
    /// from a message ([`TraceEvent::RaftTerm`]'s `received`). At or before
    /// [`decided`](Self::decided); `None` for every other record. The stamp is opaque
    /// to the code under test (D-047) and read here, by the harness, like the
    /// record's two times.
    // PROPOSED(D-050): a term's record carries when the message its step took was
    // received.
    #[must_use]
    pub fn received(&self) -> Option<Instant> {
        match &self.event {
            TraceEvent::RaftTerm { received, .. } => received.map(Decision::instant),
            _ => None,
        }
    }
}

/// What the moirae export reads of a run besides its records: the configuration,
/// the policy, each node's clock and every address ever bound. Taken from a [`Sim`]
/// once a run is over, it writes that run's JSONL later, from the records the caller
/// kept, and only if anyone asks for it ([`RunHeader::to_moirae`], D-052); the bytes
/// are the ones [`Sim::to_moirae`] writes.
// PROPOSED(D-052): a scenario's moirae JSONL is written when it is asked for.
#[derive(Clone, Debug)]
pub struct RunHeader {
    pub(crate) config: SimConfig,
    pub(crate) policy: Policy,
    pub(crate) clocks: Vec<(NodeId, clock::NodeClock)>,
    pub(crate) addrs: Vec<(std::net::SocketAddr, NodeId)>,
}

impl RunHeader {
    fn from_state(st: &State) -> Self {
        Self {
            config: st.config.clone(),
            policy: st.policy,
            clocks: st
                .nodes
                .iter()
                .map(|(id, n)| (*id, n.clock.clone()))
                .collect(),
            addrs: st.fabric.known.iter().map(|(a, n)| (*a, *n)).collect(),
        }
    }

    /// Whether the run's trace is lean ([`SimConfig::lean`]).
    // D-264
    #[must_use]
    pub fn is_lean(&self) -> bool {
        self.config.lean.is_some()
    }

    /// How the run was scheduled (D-016).
    // D-166: a check of a run reads its policy and its clocks from its header.
    #[must_use]
    pub fn policy(&self) -> Policy {
        self.policy
    }

    /// The clock the run gave `node`: its offset in nanoseconds and its rate error in parts
    /// per million. `None` for a node the run never added. The rate is the clock's for the
    /// whole run. The offset is its own until it starts again ([`Sim::start_clock`]) or stands
    /// still ([`Sim::suspend`]): [`node_time`](Self::node_time) knows both, and this says neither.
    // D-166, D-215, D-296
    #[must_use]
    pub fn clock_of(&self, node: NodeId) -> Option<(i64, i64)> {
        self.clocks
            .iter()
            .find(|(id, _)| *id == node)
            .map(|(_, clock)| (clock.skew_nanos, clock.drift_ppm))
    }

    /// What `node`'s clock read when global virtual time was `global`, by the skew and
    /// drift the run drew for it; `None` for a node the run never added. A harness task
    /// reads its own node's clock, and the records carry global time: this puts one of
    /// the records' times on the task's clock, so the two can be compared.
    // PROPOSED(D-137): D-092's asker read against the trace on one clock.
    #[must_use]
    pub fn node_time(&self, node: NodeId, global: Instant) -> Option<Instant> {
        self.clocks
            .iter()
            .find(|(id, _)| *id == node)
            .map(|(_, clock)| clock.reads(global))
    }
}

/// A simulation: the executor, the clock, the fabric, the disks and the trace.
pub struct Sim {
    shared: Arc<Shared>,
}

impl fmt::Debug for Sim {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sim")
            .field("now", &self.now())
            .finish_non_exhaustive()
    }
}

impl Sim {
    /// Starts a simulation at global time zero with no nodes.
    ///
    /// # Panics
    ///
    /// If `config` is inconsistent: a delay range with `min > max`, a probability
    /// outside `0..=1`, an empty send queue or a link that drains nothing, or a drift
    /// of a million ppm or more.
    #[must_use]
    pub fn new(config: SimConfig) -> Self {
        Self::with_panic_decoder(config, &crate::moirae::bytes_decoder)
    }

    /// Starts a simulation with the message decoder its panic trace should use.
    ///
    /// # Panics
    ///
    /// If the configuration is inconsistent, as for [`Sim::new`].
    #[must_use]
    pub fn with_panic_decoder(config: SimConfig, decoder: &'static crate::moirae::Decoder) -> Self {
        assert!(
            config.net.delay_min <= config.net.delay_max,
            "delay_min must not exceed delay_max"
        );
        assert!(
            (0.0..=1.0).contains(&config.net.p_drop),
            "p_drop must be within 0..=1"
        );
        assert!(
            config.net.send_queue_len > 0,
            "send_queue_len must be at least 1"
        );
        assert!(
            config.net.link_bytes_per_sec > 0,
            "link_bytes_per_sec must be positive"
        );
        assert!(
            (0.0..=1.0).contains(&config.fs.p_durable),
            "p_durable must be within 0..=1"
        );
        assert!(
            (0.0..=1.0).contains(&config.fs.p_bitrot),
            "p_bitrot must be within 0..=1"
        );
        assert!(config.fs.block_size > 0, "block_size must be positive");
        assert!(
            config.clock.max_drift_ppm < 1_000_000,
            "max_drift_ppm must be below 1,000,000"
        );
        assert!(
            config.run_length_hint > 0,
            "run_length_hint must be positive"
        );
        assert!(config.poll_budget > 0, "poll_budget must be positive");
        let shared = Arc::new(Shared::new(State::new(config)));
        recording::started(&shared, decoder);
        Self { shared }
    }

    /// The seed this run was started with.
    #[must_use]
    pub fn seed(&self) -> u64 {
        self.shared.lock().config.seed
    }

    /// The scheduling policy this run uses (D-016).
    #[must_use]
    pub fn policy(&self) -> Policy {
        self.shared.lock().policy
    }

    /// Adds a node whose clock skew and drift are drawn from the `clock` stream.
    pub fn add_node(&mut self) -> NodeId {
        let (skew, drift) = {
            let mut st = self.shared.lock();
            let max_skew = i64::try_from(st.config.clock.max_skew.as_nanos()).unwrap_or(i64::MAX);
            let max_drift = i64::from(st.config.clock.max_drift_ppm);
            let skew = rng::symmetric(&mut st.clock_stream, max_skew);
            let drift = rng::symmetric(&mut st.clock_stream, max_drift);
            (skew, drift)
        };
        self.add_node_with_clock(skew, drift)
    }

    /// Adds a node with an explicit clock offset (nanoseconds, either sign) and rate
    /// error (parts per million, either sign, above -1,000,000).
    pub fn add_node_with_clock(&mut self, skew_nanos: i64, drift_ppm: i64) -> NodeId {
        assert!(drift_ppm > -1_000_000, "drift_ppm must be above -1,000,000");
        let mut st = self.shared.lock();
        // 1-based, as in moirae traces (see `NodeId`).
        let id = NodeId::new(u32::try_from(st.nodes.len() + 1).expect("too many nodes"));
        let protocol = st.node_stream(id, "protocol");
        let sched = st.node_stream(id, "sched");
        st.nodes.insert(
            id,
            state::Node {
                clock: clock::NodeClock {
                    skew_nanos,
                    drift_ppm,
                    starts: Vec::new(),
                    stood: Vec::new(),
                },
                protocol,
                sched,
                ranges: BTreeMap::new(),
            },
        );
        st.fs.entry(id).or_insert_with(fs::NodeFs::new);
        id
    }

    /// An [`Environment`] handle for `node`. Any number may exist; they share the node,
    /// including its random streams.
    ///
    /// # Panics
    ///
    /// If `node` was not added to this simulation.
    #[must_use]
    pub fn env(&self, node: NodeId) -> SimEnv {
        let (rng, sched_rng) = {
            let st = self.shared.lock();
            let n = st
                .nodes
                .get(&node)
                .unwrap_or_else(|| panic!("unknown node {node}"));
            (n.protocol.clone(), n.sched.clone())
        };
        SimEnv {
            node,
            clock: SimClock {
                shared: self.shared.clone(),
                node,
            },
            fs: SimFs {
                shared: self.shared.clone(),
                node,
            },
            net: SimNet {
                shared: self.shared.clone(),
                node,
            },
            rng,
            sched_rng,
            shared: self.shared.clone(),
        }
    }

    /// Global virtual time.
    #[must_use]
    pub fn now(&self) -> Instant {
        self.shared.lock().now
    }

    /// Runs tasks and advances virtual time until nothing is due at or before
    /// `deadline`, then sets the time to `deadline`.
    pub fn run_until(&mut self, deadline: Instant) {
        loop {
            self.enqueue_wakes();
            let next = self.shared.lock().pick_runnable();
            if let Some(id) = next {
                self.poll(id);
                continue;
            }
            let (to, done) = match self.shared.lock().next_event_time() {
                Some(at) if at <= deadline => (at, false),
                _ => (deadline, true),
            };
            self.advance_to(to);
            if done {
                return;
            }
        }
    }

    /// Runs for `duration` of virtual time.
    pub fn run_for(&mut self, duration: Duration) {
        let deadline = self.now() + duration;
        self.run_until(deadline);
    }

    /// Takes up to `steps` scheduling steps: each is one poll of a runnable task or,
    /// when nothing is runnable, one advance of virtual time to the next timer. Stops
    /// early when nothing is left to do, and returns the steps taken.
    ///
    /// [`run_until`](Self::run_until) only ever stops with nothing runnable at the
    /// current instant, so a crash after it always finds every task between steps
    /// and every queue drained. A crash after `run_steps` can land between any two
    /// polls, which is where the bugs are.
    pub fn run_steps(&mut self, steps: u64) -> u64 {
        let mut taken = 0;
        while taken < steps {
            self.enqueue_wakes();
            let next = self.shared.lock().pick_runnable();
            if let Some(id) = next {
                self.poll(id);
                taken += 1;
                continue;
            }
            let Some(at) = self.shared.lock().next_event_time() else {
                break;
            };
            self.advance_to(at);
            taken += 1;
        }
        taken
    }

    /// Blocks every link between the two groups, both directions.
    ///
    /// When the two groups are disjoint and together cover every node this is a
    /// symmetric partition and the trace records `PartitionStarted`, which moirae shows
    /// as a wall. Anything else, or a second partition while one is in force, is
    /// recorded as one `LinkBlocked` per direction, which moirae's group model cannot
    /// express (SPEC §1.5).
    pub fn partition(&mut self, a: &[NodeId], b: &[NodeId]) {
        let mut st = self.shared.lock();
        let mut ga: Vec<NodeId> = a.to_vec();
        let mut gb: Vec<NodeId> = b.to_vec();
        ga.sort_unstable();
        ga.dedup();
        gb.sort_unstable();
        gb.dedup();
        let mut covered: Vec<NodeId> = ga.iter().chain(gb.iter()).copied().collect();
        covered.sort_unstable();
        let all: Vec<NodeId> = st.nodes.keys().copied().collect();
        let symmetric = covered == all
            && ga.iter().all(|x| !gb.contains(x))
            && st.fabric.active_partition.is_none();
        for &x in &ga {
            for &y in &gb {
                st.fabric.block(x, y);
                st.fabric.block(y, x);
            }
        }
        if symmetric {
            let groups = vec![ga, gb];
            st.fabric.active_partition = Some(groups.clone());
            st.record(None, TraceEvent::PartitionStarted { groups });
        } else {
            for &x in &ga {
                for &y in &gb {
                    for (from, to) in [(x, y), (y, x)] {
                        if st.fabric.links.insert((from, to)) {
                            st.record(Some(from), TraceEvent::LinkBlocked { from, to });
                        }
                    }
                }
            }
        }
    }

    /// Blocks one direction of one link. Recorded as `LinkBlocked`.
    pub fn block(&mut self, from: NodeId, to: NodeId) {
        let mut st = self.shared.lock();
        st.fabric.block(from, to);
        if st.fabric.links.insert((from, to)) {
            st.record(Some(from), TraceEvent::LinkBlocked { from, to });
        }
    }

    /// Loses every frame longer than `max_len` bytes from `from` to `to`, at its send
    /// and at its delivery, while shorter frames pass, until the next
    /// [`heal`](Self::heal): a path-MTU black hole, the network fault that loses a
    /// stream's large chunks while its small heartbeats and their answers get
    /// through. Each loss is `MessageDropped` with [`DropReason::Oversized`](crate::DropReason::Oversized); the
    /// limit is recorded as `LinkLimited`. A second call on the same direction
    /// replaces the bound. (D-049).
    pub fn limit_frames(&mut self, from: NodeId, to: NodeId, max_len: usize) {
        let mut st = self.shared.lock();
        st.fabric.limited.insert((from, to), max_len);
        st.record(Some(from), TraceEvent::LinkLimited { from, to, max_len });
    }

    /// Removes every block and every frame-length limit: `PartitionHealed` for a
    /// symmetric partition in force, then one `LinkUnblocked` per individually
    /// blocked direction, then one `LinkUnlimited` per limited direction.
    pub fn heal(&mut self) {
        let mut st = self.shared.lock();
        st.fabric.heal();
        if let Some(groups) = st.fabric.active_partition.take() {
            st.record(None, TraceEvent::PartitionHealed { groups });
        }
        let links = std::mem::take(&mut st.fabric.links);
        for (from, to) in links {
            st.record(Some(from), TraceEvent::LinkUnblocked { from, to });
        }
        // D-049: a frame-length limit lasts until the heal, like a block.
        let limited = std::mem::take(&mut st.fabric.limited);
        for (from, to) in limited.into_keys() {
            st.record(Some(from), TraceEvent::LinkUnlimited { from, to });
        }
    }

    /// Keeps every frame that is under way from `from` to `to` where it is, until
    /// [`release_frames`](Self::release_frames), and says how many there are: a network may
    /// hold a message for any time, while a later one passes it. What `from` sends from now on
    /// takes its usual time, and so does a frame that still waits in its sending socket's
    /// queue. A frame that is held outlives the process that sent it, as any frame under way
    /// does. This draws nothing. Recorded as `FramesHeld`, if any frame is.
    // D-215: an answer to an append of an earlier office.
    pub fn hold_frames(&mut self, from: NodeId, to: NodeId) -> usize {
        let mut st = self.shared.lock();
        let now = st.now;
        let frames = st.fabric.hold(from, to, now);
        if frames > 0 {
            st.record(Some(from), TraceEvent::FramesHeld { from, to, frames });
        }
        frames
    }

    /// Keeps a second delivery of every frame that is under way from `from` to `to`, until
    /// [`release_frames`](Self::release_frames), and says how many there are: a network may bring
    /// a message twice, and the second time late. The frame itself arrives in its usual time.
    /// This draws nothing. Recorded as `FramesHeld`, if any frame is.
    // D-249
    pub fn copy_frames(&mut self, from: NodeId, to: NodeId) -> usize {
        let mut st = self.shared.lock();
        let now = st.now;
        let frames = st.fabric.copy(from, to, now);
        if frames > 0 {
            st.record(Some(from), TraceEvent::FramesHeld { from, to, frames });
        }
        frames
    }

    /// Lets the frames that [`hold_frames`](Self::hold_frames) and
    /// [`copy_frames`](Self::copy_frames) keep between the two nodes arrive now, in the order in which they were due, and says how many there are. A blocked
    /// link or a receiver without a socket loses them, as it does any other frame. Recorded as
    /// `FramesReleased`, if any frame was held.
    // D-215: an answer to an append of an earlier office.
    pub fn release_frames(&mut self, from: NodeId, to: NodeId) -> usize {
        let mut st = self.shared.lock();
        let frames = st.release_frames(from, to);
        if frames > 0 {
            st.record(Some(from), TraceEvent::FramesReleased { from, to, frames });
        }
        frames
    }

    /// Starts `node`'s clock again from zero, as a process's clock starts with it (D-013): what
    /// its peers have from the last process is then a time that this one has yet to read.
    /// Without this call the clock runs on over a crash and a restart. The wall clock runs on
    /// in any case. Call it between the crash and the first task of the new process. This draws
    /// nothing. Recorded as `ClockStarted`.
    ///
    /// # Panics
    ///
    /// If `node` was not added to this simulation, or if a task of it is alive, whose timers
    /// are set by the clock as it runs.
    // D-215: an answer to an append of an earlier office.
    pub fn start_clock(&mut self, node: NodeId) {
        let mut st = self.shared.lock();
        let alive = st.tasks.values().any(|task| task.node == node);
        assert!(
            !alive,
            "node {node} runs, and its timers are set by its clock"
        );
        let now = st.now;
        let Some(of) = st.nodes.get_mut(&node) else {
            panic!("unknown node {node}");
        };
        of.clock.starts.push(now);
        st.record(Some(node), TraceEvent::ClockStarted { node });
    }

    /// Stops `node`'s process, as one that gets no processor stands still, or as a machine does
    /// whose clock counts the time for which it sleeps: none of its tasks runs until
    /// [`resume`](Self::resume), or until a [`crash`](Self::crash) ends the process. Where the
    /// clock stops too, [`suspend`](Self::suspend) is the call.
    ///
    /// Everything outside the process goes on. The node's clock runs, so its timers fall due.
    /// What its peers send is delivered and waits at its sockets, and what it sent before is
    /// delivered to them. A disk operation that is under way reaches the disk when the process
    /// runs again, or never if the node crashes first.
    ///
    /// A pause draws nothing, so the draws of a run do not move with it. Recorded as
    /// `NodePaused`. A node that stands still already is left as it is.
    ///
    /// # Panics
    ///
    /// If `node` was not added to this simulation.
    // D-215: a server whose process stood still.
    pub fn pause(&mut self, node: NodeId) {
        let mut st = self.shared.lock();
        assert!(st.nodes.contains_key(&node), "unknown node {node}");
        if st.pause(node) {
            st.record(Some(node), TraceEvent::NodePaused { node });
        }
    }

    /// Stops `node`'s machine: its process as a [`pause`](Self::pause) does, and its clock with
    /// it, the wall clock too. So does a machine that sleeps, or a virtual one that its host has
    /// paused. After [`resume`](Self::resume) both clocks go on from what they read now, and
    /// nothing on the node can tell that time has passed. A timer that was set before fires once
    /// the node's clock reads what it was set for. The other nodes' clocks run on.
    ///
    /// This draws nothing either. Recorded as `ClockStopped`, and then as `NodePaused`, so
    /// whoever takes the second for a process that stands still takes this for one too. The clock
    /// of a node that is paused already stops now. A [`crash`](Self::crash) ends the standstill of
    /// both, and the clock goes on from there.
    ///
    /// # Panics
    ///
    /// If `node` was not added to this simulation.
    // D-296: a machine that stands still with its clock.
    pub fn suspend(&mut self, node: NodeId) {
        {
            let mut st = self.shared.lock();
            let now = st.now;
            let Some(of) = st.nodes.get_mut(&node) else {
                panic!("unknown node {node}");
            };
            if of.clock.stop(now) {
                st.record(Some(node), TraceEvent::ClockStopped { node });
            }
        }
        self.pause(node);
    }

    /// Lets `node`'s process run again after a [`pause`](Self::pause), and its clock too after a
    /// [`suspend`](Self::suspend). Every task whose timer fell due or whose message came meanwhile
    /// is runnable now, and the scheduling policy says which of them runs first, as it does for any
    /// others. Recorded as `NodeResumed`. A node that does not stand still is left as it is.
    // D-215, D-296
    pub fn resume(&mut self, node: NodeId) {
        let mut st = self.shared.lock();
        if st.resume(node) {
            st.record(Some(node), TraceEvent::NodeResumed { node });
        }
    }

    /// Makes every filesystem operation that `node` issues from now on take between `min` and
    /// `max`, in place of [`FsFaults::latency_min`] and [`FsFaults::latency_max`]: a disk that
    /// is slow for a while. It holds until the next call for the node, also over a crash. The
    /// delay is drawn as the configuration's is, and a `max` of zero draws nothing. An
    /// operation that is under way keeps the time it has. Recorded as `DiskDelaySet`.
    ///
    /// # Panics
    ///
    /// If `node` was not added to this simulation, or if `min` is more than `max`.
    // D-215: a server that waits for a slow write.
    pub fn set_disk_delay(&mut self, node: NodeId, min: Duration, max: Duration) {
        assert!(min <= max, "the least delay must not exceed the most");
        let mut st = self.shared.lock();
        assert!(st.nodes.contains_key(&node), "unknown node {node}");
        st.node_fs(node).delay = Some((min, max));
        st.record(Some(node), TraceEvent::DiskDelaySet { node, min, max });
    }

    /// Makes each write that `node` issues from now on to a file whose path `means` names take `least`
    /// or longer: a disk that cannot keep up with what is written to some of its files, as the tables
    /// of a store. It holds until the next call for the node, also over a crash, and a `least` of zero
    /// ends it. Nothing is drawn. A write that is under way keeps the time it has. Recorded as
    /// `WritesSlowed`.
    ///
    /// # Panics
    ///
    /// If `node` was not added to this simulation.
    // D-331: a disk that is slower than the writers.
    pub fn slow_writes(
        &mut self,
        node: NodeId,
        means: fn(&std::path::Path) -> bool,
        least: Duration,
    ) {
        let mut st = self.shared.lock();
        assert!(st.nodes.contains_key(&node), "unknown node {node}");
        st.node_fs(node).slow_writes = (!least.is_zero()).then_some((means, least));
        st.record(Some(node), TraceEvent::WritesSlowed { node, least });
    }

    /// Gives the network the faults `net` from now on. A message that is under way keeps what it was given
    /// when it was sent.
    ///
    /// # Panics
    ///
    /// If the least delay is more than the most.
    // D-284: a run whose later part has faults that its first part has not.
    pub fn set_net(&mut self, net: NetFaults) {
        assert!(
            net.delay_min <= net.delay_max,
            "the least delay must not exceed the most"
        );
        self.shared.lock().config.net = net;
    }

    /// Marks `node` as starting again after a crash: records `NodeRestarted`. Spawning
    /// the node's tasks on `sim.env(node)` afterwards is the restart itself; what the
    /// tasks find on disk is what survived the crash.
    pub fn restart(&mut self, node: NodeId) {
        let mut st = self.shared.lock();
        assert!(st.nodes.contains_key(&node), "unknown node {node}");
        st.without_power.remove(&node);
        st.record(Some(node), TraceEvent::NodeRestarted { node });
    }

    /// Kills every task on `node`, unbinds its sockets, and applies the §1.3 crash
    /// model to its disk. Call [`restart`](Self::restart) and spawn again to bring it back.
    /// A [`pause`](Self::pause) of the node ends with the process.
    pub fn crash(&mut self, node: NodeId) {
        self.end_process(node, true);
    }

    /// Kills every task on `node` and unbinds its sockets, and leaves the machine up: the end
    /// of a process alone, by a kill or a panic. An operation of the disk that is on its way
    /// never reaches it, as at a [`crash`](Self::crash). What the process wrote and did not
    /// sync, in files and in directories, stays as it is: the next process reads it, and a
    /// later crash tears it as it tears whatever is pending.
    ///
    /// Recorded as `NodeKilled` and then `NodeCrashed`, so whoever takes the second for the end
    /// of a process takes a kill for one too.
    // D-275
    pub fn kill(&mut self, node: NodeId) {
        self.end_process(node, false);
    }

    /// The end of `node`'s process, with the loss of the machine's `power` or without.
    fn end_process(&mut self, node: NodeId, power: bool) {
        let futures: Vec<BoxFuture> = {
            let mut st = self.shared.lock();
            let victims: Vec<_> = st
                .tasks
                .iter()
                .filter(|(_, t)| t.node == node)
                .map(|(id, _)| *id)
                .collect();
            let futures = victims
                .into_iter()
                .filter_map(|id| st.remove_task(id))
                .collect();
            st.resume(node);
            st.fabric.remove_node_sockets(node);
            if power {
                st.apply_crash_faults(node);
                st.without_power.insert(node);
            } else {
                st.without_power.remove(&node);
                st.node_fs(node).leave_behind();
                st.record(Some(node), TraceEvent::NodeKilled { node });
            }
            st.record(Some(node), TraceEvent::NodeCrashed { node });
            futures
        };
        drop(futures);
    }

    /// Takes the disk out of `node`, which is left with an empty one: a disk that is lost, is not
    /// mounted at the next start, or goes into another node. A clone of it that is put back later
    /// is an older copy.
    ///
    /// It draws nothing. Recorded as `DiskTaken`. What the scenario has set for the node, a
    /// [`set_disk_delay`](Self::set_disk_delay) or a refusal that has not come yet
    /// ([`SimFs::refuse_next`]), stays with the node.
    ///
    /// # Panics
    ///
    /// If `node` was not added to this simulation, or if the last thing that happened to it is not
    /// a [`crash`](Self::crash). While a process runs, and after a [`kill`](Self::kill), something
    /// on the disk may wait for a sync, and only a loss of power says how much of it stays. Call
    /// for a crash first.
    // D-305
    #[must_use = "without it the disk is lost: put an empty one in where that is meant"]
    pub fn take_disk(&mut self, node: NodeId) -> Disk {
        let mut st = self.shared.lock();
        let disk = st.node_without_power(node).take_disk();
        let files = disk.files();
        st.record(Some(node), TraceEvent::DiskTaken { node, files });
        disk
    }

    /// Puts `disk` into `node`, in place of the one that it has. That one is gone, with everything
    /// on it: [`take_disk`](Self::take_disk) is how to keep it. The next process finds what is on
    /// `disk`, under the paths that it had on the node where it was taken.
    ///
    /// The process that runs finds it from its next operation on: a disk is mounted under a node
    /// that waits for it. For that the disk that the node has must be like the empty directory of
    /// such a mount: no file has a name on it, nothing waits for a sync, and no file is open. So
    /// nothing of it can reach the new one.
    ///
    /// It draws nothing. Recorded as `DiskPut`. What the scenario has set for the node stays. A
    /// [`SimFile`] that is still open from before names no file any more, neither on the new disk
    /// nor on the node's own once that one is back: each use of it is an error.
    ///
    /// # Panics
    ///
    /// If `node` was not added to this simulation, or if the last thing that happened to it is not
    /// a [`crash`](Self::crash) and its disk has a file, a change that waits for a sync, or a file
    /// that is still open. The text says which.
    // D-305, D-306
    pub fn put_disk(&mut self, node: NodeId, disk: Disk) {
        let mut st = self.shared.lock();
        let files = disk.files();
        st.node_for_a_disk(node).put_disk(disk);
        st.record(Some(node), TraceEvent::DiskPut { node, files });
    }

    /// Ends `node`'s sockets and leaves its tasks: the next `recv` on one of them is an error, as
    /// the real socket's is once nothing takes its connections any more. What is sent to them from
    /// here on is lost. Nothing is drawn, and no event names it, since no environment tells one.
    // D-294
    pub fn close_sockets(&mut self, node: NodeId) {
        let mut st = self.shared.lock();
        let waiting = st.fabric.waiting_at(node);
        st.fabric.remove_node_sockets(node);
        drop(st);
        waiting.into_iter().for_each(std::task::Waker::wake);
    }

    /// What is durably on `node`'s disk at `path`, if the file exists.
    #[must_use]
    pub fn durable_contents(&self, node: NodeId, path: &std::path::Path) -> Option<Vec<u8>> {
        let st = self.shared.lock();
        st.fs.get(&node)?.durable_contents(path).map(<[u8]>::to_vec)
    }

    /// How many writes to the file at `path` no sync has covered yet, as a process on `node` sees
    /// that file: what a crash right now can take of it. Zero for a file that does not exist.
    // D-275
    #[must_use]
    pub fn unsynced(&self, node: NodeId, path: &std::path::Path) -> usize {
        let st = self.shared.lock();
        st.fs.get(&node).map_or(0, |fs| fs.unsynced(path))
    }

    /// The file names durably in directory `dir` on `node`'s disk: the entries a
    /// crash right now would keep, the way [`durable_contents`](Self::durable_contents)
    /// is the bytes it would keep. Empty for a directory that does not exist.
    // D-041: the crash-safe adoption and the store identity marker.
    #[must_use]
    pub fn durable_names(&self, node: NodeId, dir: &std::path::Path) -> Vec<std::path::PathBuf> {
        let st = self.shared.lock();
        st.fs
            .get(&node)
            .map(|fs| fs.durable_names(dir))
            .unwrap_or_default()
    }

    /// A number that moves whenever `node`'s durable namespace, what
    /// [`durable_names`](Self::durable_names) reads, may have changed: at every
    /// `sync_dir` that makes a directory operation durable and at every crash. Equal
    /// numbers mean equal namespaces, so a watch polling the namespace need read it
    /// again only when the number has moved. Reading it reads a counter and nothing
    /// else.
    // PROPOSED(D-052): the harness's watch of the durable namespace reads a version
    // first.
    #[must_use]
    pub fn durable_version(&self, node: NodeId) -> u64 {
        let st = self.shared.lock();
        st.fs.get(&node).map_or(0, |fs| fs.durable_version())
    }

    /// A copy of the trace so far, for a look while the run goes on. A run that is over
    /// hands its trace to the caller without a copy: [`Sim::finish`].
    #[must_use]
    pub fn trace(&self) -> Vec<TraceRecord> {
        self.shared.lock().trace.clone()
    }

    /// How many records the trace holds so far, without copying it.
    #[must_use]
    pub fn trace_len(&self) -> usize {
        self.shared.lock().trace.len()
    }

    /// How many records the trace would hold so far if it were whole. A lean one leaves the
    /// polls out, and here they are counted. Whatever ends a run at a number of records asks
    /// for this one: by [`trace_len`](Self::trace_len) a lean run would go on where the same
    /// run with a whole trace is stopped.
    // D-264
    #[must_use]
    pub fn whole_trace_len(&self) -> usize {
        let st = self.shared.lock();
        st.trace.len() + st.polls_left_out
    }

    /// The bytes of memory that the trace takes so far: its records, and what it keeps of each
    /// message ([`Payload::kept`]). The few short lists and keys that other events hold beside
    /// their record are not counted.
    #[must_use]
    pub fn trace_bytes(&self) -> usize {
        let st = self.shared.lock();
        st.trace.len() * size_of::<TraceRecord>() + st.payloads_kept
    }

    /// A copy of the records from `from` on, and nothing before them: what a
    /// driver watching the run for an event needs, without copying the whole
    /// trace at every look. A `from` past the end gives nothing.
    // D-044: the crash aimed at a flush in flight watches the trace in
    // quarter-millisecond slices, and a whole-trace copy each time is the run's
    // cost, not the watch's.
    #[must_use]
    pub fn trace_from(&self, from: usize) -> Vec<TraceRecord> {
        let state = self.shared.lock();
        state
            .trace
            .get(from..)
            .map(<[TraceRecord]>::to_vec)
            .unwrap_or_default()
    }

    /// Everything the moirae export needs besides the records, copied out from under
    /// the lock: with [`Sim::trace`], what [`Sim::to_moirae`] writes.
    // PROPOSED(D-052): a scenario's moirae JSONL is written when it is asked for.
    #[must_use]
    pub fn run_header(&self) -> RunHeader {
        let st = self.shared.lock();
        RunHeader::from_state(&st)
    }

    /// Ends the run, and hands over its header and its trace. Not one record is copied: the
    /// caller, and the sweep that prints the trace of a check that panics later (D-198),
    /// share them. What the tasks still trace while they are taken down is in neither, as
    /// it is not in a [`Sim::trace`] taken here.
    // D-264: a finished trace is shared and not copied.
    #[must_use]
    pub fn finish(self) -> (RunHeader, Trace) {
        let (header, trace) = {
            let mut st = self.shared.lock();
            let records = std::mem::take(&mut st.trace);
            (RunHeader::from_state(&st), Trace::from(records))
        };
        recording::finished(&self.shared, &header, &trace);
        (header, trace)
    }

    fn enqueue_wakes(&self) {
        let ids = self.shared.take_wakes();
        if ids.is_empty() {
            return;
        }
        let mut st = self.shared.lock();
        for id in ids {
            st.make_runnable(id);
        }
    }

    fn poll(&self, id: TaskId) {
        let (mut future, waker) = {
            let mut st = self.shared.lock();
            let (instant, budget) = (st.instant, st.config.poll_budget);
            let Some(task) = st.tasks.get_mut(&id) else {
                return;
            };
            let Some(future) = task.future.take() else {
                return;
            };
            let (node, name, waker) = (task.node, task.name, task.waker.clone());
            if task.polls_at.0 != instant {
                task.polls_at = (instant, 0);
            }
            task.polls_at.1 += 1;
            let polls = task.polls_at.1;
            if st.config.lean.is_none() {
                st.record(Some(node), TraceEvent::TaskPolled { task: id });
            } else {
                st.polls_left_out += 1;
            }
            if polls > budget {
                st.record(
                    Some(node),
                    TraceEvent::PollBudgetExceeded { task: id, polls },
                );
                let now = st.now;
                drop(st);
                panic!(
                    "{id} ({name}) on {node} was polled {polls} times at virtual time {now:?} without time \
                     advancing: busy loop (SimConfig::poll_budget = {budget})"
                );
            }
            (future, waker)
        };
        let outcome = future.as_mut().poll(&mut Context::from_waker(&waker));
        let to_drop = {
            let mut st = self.shared.lock();
            match outcome {
                Poll::Ready(()) => {
                    if let Some(task) = st.take_task(id) {
                        st.record(Some(task.node), TraceEvent::TaskCompleted { task: id });
                    }
                    Some(future)
                }
                Poll::Pending => match st.tasks.get_mut(&id) {
                    Some(task) if task.abort_requested => {
                        st.remove_task(id);
                        Some(future)
                    }
                    Some(task) => {
                        task.future = Some(future);
                        None
                    }
                    None => Some(future),
                },
            }
        };
        drop(to_drop);
    }

    fn advance_to(&self, to: Instant) {
        let mut wakers = Vec::new();
        self.shared.lock().advance_to(to, &mut wakers);
        for waker in wakers {
            waker.wake();
        }
    }
}

impl Drop for Sim {
    /// Breaks the cycle between the shared state and the futures it owns, which hold
    /// environment handles pointing back at it.
    fn drop(&mut self) {
        let futures: Vec<BoxFuture> = {
            let mut st = self.shared.lock();
            recording::finishing(&self.shared, &mut st);
            let ids: Vec<_> = st.tasks.keys().copied().collect();
            ids.into_iter()
                .filter_map(|id| st.remove_task(id))
                .collect()
        };
        drop(futures);
    }
}

use crate::TaskId;

/// One node's [`Environment`] inside a [`Sim`]. Cheap to clone; clones share the node.
#[derive(Clone)]
pub struct SimEnv {
    shared: Arc<Shared>,
    node: NodeId,
    clock: SimClock,
    fs: SimFs,
    net: SimNet,
    rng: SimRng,
    sched_rng: SimRng,
}

impl fmt::Debug for SimEnv {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SimEnv")
            .field("node", &self.node)
            .finish_non_exhaustive()
    }
}

impl SimEnv {
    /// The node this environment belongs to.
    #[must_use]
    pub fn node(&self) -> NodeId {
        self.node
    }
}

impl Environment for SimEnv {
    type Clock = SimClock;
    type Fs = SimFs;
    type Net = SimNet;
    type Rng = SimRng;

    fn clock(&self) -> &SimClock {
        &self.clock
    }

    fn fs(&self) -> &SimFs {
        &self.fs
    }

    fn net(&self) -> &SimNet {
        &self.net
    }

    fn rng(&self) -> &SimRng {
        &self.rng
    }

    fn sched_rng(&self) -> &SimRng {
        &self.sched_rng
    }

    // PROPOSED(D-057): a named stream per node and range through the environment.
    fn range_rng(&self, range: u64) -> SimRng {
        self.shared.lock().range_stream(self.node, range)
    }

    fn fresh_range_rng(&self, range: u64) -> SimRng {
        self.shared.lock().fresh_range_stream(self.node, range)
    }

    fn spawn<F: Future<Output = ()> + Send + 'static>(
        &self,
        name: &'static str,
        f: F,
    ) -> TaskHandle {
        let weak = Arc::downgrade(&self.shared);
        let id = self
            .shared
            .lock()
            .spawn(&weak, self.node, name, Box::pin(f));
        TaskHandle::new(id, name, Box::new(SimTask { shared: weak, id }))
    }

    fn trace(&self, event: TraceEvent) {
        self.shared.lock().record(Some(self.node), event);
    }

    // D-047: global virtual time, read under the lock and nothing else —
    // no timer, no poll, no draw — so a stamp moves no schedule.
    fn decision(&self) -> Decision {
        Decision::at(self.shared.lock().now)
    }

    // D-047: every trace record carries its decision time and its durability time.
    fn trace_decided(&self, decided: Decision, event: TraceEvent) {
        self.shared
            .lock()
            .record_decided(Some(self.node), decided.instant(), event);
    }
}

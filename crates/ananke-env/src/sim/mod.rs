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
pub use self::fs::{SimFile, SimFs};
pub use self::net::{SimNet, SimRecv, SimSocket};
pub use self::recording::{PanicTrace, SimulationPanic, catch_sim_panic};
pub use self::rng::SimRng;
use self::state::{BoxFuture, Shared, SimTask, State};
use crate::{Decision, Environment, Instant, NodeId, TaskHandle, TraceEvent, WallTime};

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
        }
    }

    /// A [`run_length_hint`](Self::run_length_hint) for a scenario: one poll per node per
    /// millisecond of virtual time, which is the right order of magnitude for
    /// message-driven protocols with timers in the tens of milliseconds.
    #[must_use]
    pub fn run_length_hint_for(nodes: u32, duration: Duration) -> u64 {
        u64::from(nodes)
            * u64::try_from(duration.as_millis())
                .unwrap_or(u64::MAX)
                .max(1)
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
    pub(crate) clocks: Vec<(NodeId, i64, i64)>,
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
                .map(|(id, n)| (*id, n.skew_nanos, n.drift_ppm))
                .collect(),
            addrs: st.fabric.known.iter().map(|(a, n)| (*a, *n)).collect(),
        }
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
            .find(|(id, _, _)| *id == node)
            .map(|&(_, skew_nanos, drift_ppm)| state::clock_reads(skew_nanos, drift_ppm, global))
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
                skew_nanos,
                drift_ppm,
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

    /// Marks `node` as starting again after a crash: records `NodeRestarted`. Spawning
    /// the node's tasks on `sim.env(node)` afterwards is the restart itself; what the
    /// tasks find on disk is what survived the crash.
    pub fn restart(&mut self, node: NodeId) {
        let mut st = self.shared.lock();
        assert!(st.nodes.contains_key(&node), "unknown node {node}");
        st.record(Some(node), TraceEvent::NodeRestarted { node });
    }

    /// Kills every task on `node`, unbinds its sockets, and applies the §1.3 crash
    /// model to its disk. Call [`restart`](Self::restart) and spawn again to bring it back.
    pub fn crash(&mut self, node: NodeId) {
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
            st.fabric.remove_node_sockets(node);
            st.apply_crash_faults(node);
            st.record(Some(node), TraceEvent::NodeCrashed { node });
            futures
        };
        drop(futures);
    }

    /// What is durably on `node`'s disk at `path`, if the file exists.
    #[must_use]
    pub fn durable_contents(&self, node: NodeId, path: &std::path::Path) -> Option<Vec<u8>> {
        let st = self.shared.lock();
        st.fs.get(&node)?.durable_contents(path).map(<[u8]>::to_vec)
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

    /// A copy of the trace so far.
    #[must_use]
    pub fn trace(&self) -> Vec<TraceRecord> {
        self.shared.lock().trace.clone()
    }

    /// How many records the trace holds so far, without copying it.
    #[must_use]
    pub fn trace_len(&self) -> usize {
        self.shared.lock().trace.len()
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
            st.record(Some(node), TraceEvent::TaskPolled { task: id });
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

/// A diagnosis, never committed: a digest of a run's whole trace, and one of what stands before the
/// first question of a collector to a range's leader, without what D-211 only adds to an event's text.
mod pins {
    use std::fmt::Write as _;
    use std::hash::Hasher as _;

    use super::TraceRecord;
    use crate::TraceEvent;

    fn without(text: &mut String, from: &str, to: impl Fn(&str) -> usize) {
        if let Some(start) = text.find(from) {
            let end = start + to(&text[start..]);
            text.replace_range(start..end, "");
        }
    }

    fn normal(text: &mut String) {
        without(text, ", departed: [", |rest| rest.find(']').expect("a list ends") + 1);
        if text.contains("RangeRemoved {") {
            without(text, ", kept: ", |rest| rest.rfind(" } }").expect("a record ends"));
        }
        let mut from = 0;
        while let Some(at) = text[from..].find("-dynamic-r") {
            let number = from + at + "-dynamic-r".len();
            let end = text[number..]
                .find(|c: char| !c.is_ascii_digit())
                .map_or(text.len(), |n| number + n);
            if text[end..].starts_with("-g") {
                let quote = text[end..].find('"').map_or(text.len(), |n| end + n);
                text.replace_range(end..quote, "");
            }
            from = end;
        }
    }

    /// The question of a collector to a range's leader: 0x52 first and the command, 13, last.
    fn asks(event: &TraceEvent) -> bool {
        matches!(event, TraceEvent::MessageSent { payload, .. }
            if payload.first() == Some(&0x52) && payload.last() == Some(&13))
    }

    pub(super) fn print(seed: u64, records: &[TraceRecord]) {
        if records.is_empty() {
            return;
        }
        let mut whole = std::collections::hash_map::DefaultHasher::new();
        let mut before = None;
        let mut text = String::new();
        let (mut asked, mut answered) = (0u64, 0u64);
        let mut written = 0u64;
        for record in records {
            text.clear();
            write!(text, "{record:?}").expect("a string takes it");
            normal(&mut text);
            if asks(&record.event) {
                asked += 1;
                before.get_or_insert_with(|| whole.finish());
            }
            answered += u64::from(text.contains("event: RangeCollectionAnswered {"));
            whole.write(text.as_bytes());
            written += 1;
            if [4, 8, 10].contains(&seed) && written % 256 == 0 {
                println!("STEP {seed} {} {written} {:016x}", records.len(), whole.finish());
            }
            let near = [(4u64, 114_884u64), (8, 80_848), (10, 96_403)]
                .iter()
                .any(|&(of, end)| of == seed && written + 400 > end && written <= end + 20);
            if near {
                let short: String = text.chars().take(260).collect();
                println!("NEAR {seed} {} {written} {:016x} {short}", records.len(), whole.finish());
            }
        }
        let whole = whole.finish();
        println!(
            "PINRUN {seed} {} {asked} {answered} {whole:016x} {:016x}",
            records.len(),
            before.unwrap_or(whole)
        );
    }
}

impl Drop for Sim {
    /// Breaks the cycle between the shared state and the futures it owns, which hold
    /// environment handles pointing back at it.
    fn drop(&mut self) {
        let futures: Vec<BoxFuture> = {
            let mut st = self.shared.lock();
            recording::finishing(&self.shared, &st);
            // A diagnosis, never committed: one line for each run, with digests of its trace.
            pins::print(st.config.seed, &st.trace);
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

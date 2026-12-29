//! Three nodes that hold a hundred or a thousand ranges and stand still: no move, no split, no
//! fault (SPEC.md §4, SHARD.md §12, Q12; D-273). A few clients write for a while and stop, and
//! then nothing happens but heartbeats and their answers. That last stretch is the *quiet
//! window*. It shows what a range costs that has nothing to do.
//!
//! The network has one constant delay and loses nothing, and the nodes' clocks run at one rate.
//! Only so does the rule hold as it is written that a node sends another at most one frame of
//! heartbeats and one of answers in each tick ([`one_frame_a_tick`]). A repeated frame, a delay
//! that varies or a slower clock puts two frames into one tick on a node that does nothing wrong.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Sim, SimConfig, TraceRecord};
use ananke_env::{Environment, Instant, Payload, RangeState, TraceEvent};
use ananke_raft::apply::Command;
use ananke_raft::core::Variants;
use ananke_raft::types::ServerId;
use ananke_shard::client::{Cache, CollectionRead, RangedRequest, RangedResponse, is_ranged};
use ananke_shard::descriptor::{FIRST_GENERATION, RangeDescriptor};
use ananke_shard::range::RangeId;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::{Range, ServerConfig};
use ananke_shard::variant::NodeVariants;
use ananke_storage::EngineConfig;
use bytes::Bytes;
use moirae_sched::Policy;

use crate::lean::kind_of;
use crate::lin::History;
use crate::raft::{self, ClientKeys, ClientStats, Cluster, messages_of, server_of};
use crate::ranges;

/// Nodes in the cluster, each with a replica of every range.
pub const NODES: u64 = ranges::NODES;

/// How many bytes of a node's inbox each range is given, beside [`ranges::INBOX_BYTES`]. In one
/// tick a node can be sent a heartbeat (61 bytes) or an answer (74 bytes) of each range by each of
/// the two others.
const INBOX_BYTES_A_RANGE: usize = 270;

/// How a run is made.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Shape {
    /// The user ranges that every node holds from its first start.
    pub ranges: u64,
    /// How long the leaders may take, after that, until every node has applied to its replica of
    /// the meta range where each range is.
    pub registered_within: Duration,
    /// The clients that write and read in the loaded stretch.
    pub clients: u64,
    /// How long the ranges may take until each has a leader.
    pub lead_within: Duration,
    /// How long the clients go on.
    pub loaded: Duration,
    /// How long the nodes are left alone before the quiet window, for what the clients left.
    pub drain: Duration,
    /// The quiet window.
    pub quiet: Duration,
    /// Whether the nodes trace their rounds ([`TraceEvent::NodeRound`]).
    // D-274
    pub rounds: bool,
}

impl Shape {
    /// `ranges` ranges, three clients and the stretches that every run has.
    #[must_use]
    pub const fn of(ranges: u64) -> Self {
        Self {
            ranges,
            clients: 3,
            lead_within: Duration::from_secs(10),
            registered_within: Duration::from_secs(60),
            loaded: Duration::from_secs(1),
            drain: Duration::from_millis(500),
            quiet: Duration::from_secs(2),
            rounds: true,
        }
    }

    /// The most entries that a node may hold in memory of a log that it does not lead. No log is
    /// compacted here, so range 1's grows by an entry for each range that is registered, and by
    /// one more for a registration whose answer came late.
    #[must_use]
    pub const fn longest_log(&self) -> u64 {
        2 * self.ranges + 100
    }

    /// How many heartbeats a range has in the quiet window, and how many answers. On every second
    /// tick its leader sends one to each other node, and each answers it.
    #[must_use]
    pub fn beats(&self) -> usize {
        let core = server_config(1, self, NodeVariants::correct()).raft;
        let rounds =
            self.quiet.as_nanos() / raft::TICK.as_nanos() / u128::from(core.heartbeat_ticks);
        usize::try_from(u128::from(NODES - 1) * rounds).expect("small")
    }

    fn at_most(&self) -> Duration {
        self.lead_within + self.registered_within + self.loaded + self.drain + self.quiet
    }
}

/// The key that the `i`th range begins with, and the one key of it that a client writes.
fn key_of(i: u64) -> Bytes {
    Bytes::from(format!("k{i:06}"))
}

/// The range that holds `key`, which is one of [`key_of`].
fn range_of_key(key: &Bytes) -> u64 {
    let digits = std::str::from_utf8(&key[1..]).expect("digits");
    ranges::FIRST_RANGE + digits.parse::<u64>().expect("a number")
}

fn held(count: u64) -> Vec<Range> {
    let one = |i| Range {
        id: RangeId(ranges::FIRST_RANGE + i),
        start: key_of(i),
        end: key_of(i + 1),
    };
    (0..count).map(one).collect()
}

/// What a client knows of the ranges when it starts: where each of them is.
fn descriptors(count: u64) -> Vec<RangeDescriptor> {
    let one = |range: Range| RangeDescriptor {
        range: range.id,
        start: range.start,
        end: range.end,
        generation: FIRST_GENERATION,
        voters: (1..=NODES).map(ServerId).collect(),
        state: RangeState::Live,
        since: 0,
    };
    held(count).into_iter().map(one).collect()
}

fn config(seed: u64, shape: &Shape) -> SimConfig {
    let mut config = SimConfig::new(seed);
    config.lean = crate::lean::chosen();
    config.net.p_drop = 0.0;
    config.net.p_duplicate = 0.0;
    config.net.delay_min = Duration::from_millis(2);
    config.net.delay_max = config.net.delay_min;
    config.fs.p_durable = 1.0;
    config.fs.p_bitrot = 0.0;
    config.fs.latency_min = Duration::from_micros(100);
    config.fs.latency_max = Duration::from_millis(2);
    let tasks = u32::try_from(NODES + shape.clients).expect("small");
    config.run_length_hint = SimConfig::run_length_hint_with(tasks, shape.ranges, shape.at_most());
    config
}

/// A node as the ranges scenario has it, with an inbox and an engine for `shape`'s ranges.
fn server_config(id: u64, shape: &Shape, node: NodeVariants) -> ServerConfig {
    let mut config = ranges::server_config_of(
        id,
        Variants::correct(),
        node,
        RangeVariants::correct(),
        held(shape.ranges),
        ranges::SNAPSHOT_THRESHOLD,
    );
    let own = usize::try_from(shape.ranges).expect("small") * INBOX_BYTES_A_RANGE;
    config.inbox_bytes = ranges::INBOX_BYTES + own;
    config.engine = EngineConfig::new(PathBuf::from(ranges::DIR));
    config.trace_rounds = shape.rounds;
    config
}

/// What one run produced.
#[derive(Debug)]
pub struct Report {
    /// How it was made.
    pub shape: Shape,
    /// The run as the Raft checks read it.
    pub checked: raft::Report,
    /// When every range had a leader, and `None` if one had none in time.
    pub led: Option<Instant>,
    /// When every node had applied where each range is, and `None` if one had not in time.
    pub registered: Option<Instant>,
    /// The quiet window, from the first instant to the last.
    pub quiet: (Instant, Instant),
}

/// Runs `seed` with nothing broken.
#[must_use]
pub fn run(seed: u64, shape: Shape) -> Report {
    run_watched(seed, shape, NodeVariants::correct(), |_, _| {})
}

/// Runs `seed`, and calls `watch` with the stretch and the simulation as each tenth of a virtual
/// second ends. The run does not depend on it. It is there for whoever holds a clock against it.
pub fn run_watched(
    seed: u64,
    shape: Shape,
    node: NodeVariants,
    mut watch: impl FnMut(&'static str, &Sim),
) -> Report {
    const SLICE: Duration = Duration::from_millis(100);
    let decoder = &ananke_shard::frame::studio;
    let mut sim = Sim::with_panic_decoder(config(seed, &shape), decoder);
    let nodes: Vec<_> = (0..NODES).map(|_| sim.add_node_with_clock(0, 0)).collect();
    let hosts: Vec<_> = (0..shape.clients)
        .map(|_| sim.add_node_with_clock(0, 0))
        .collect();
    for (at, id) in nodes.into_iter().zip(1..) {
        let (env, config) = (sim.env(at), server_config(id, &shape, node));
        let inner = env.clone();
        env.spawn("node", async move {
            let _ = ananke_shard::server::run(inner, config).await;
        });
    }
    let mut run_for = |sim: &mut Sim, stretch, long: Duration| {
        let until = sim.now() + long;
        while sim.now() < until {
            sim.run_for(SLICE.min(until.duration_since(sim.now())));
            watch(stretch, sim);
        }
    };

    let hosted: BTreeSet<u64> = [ranges::ROOT_RANGE, ranges::META_RANGE]
        .into_iter()
        .chain(ranges::FIRST_RANGE..ranges::FIRST_RANGE + shape.ranges)
        .collect();
    let (mut leaderless, mut read, mut led) = (hosted.clone(), 0, None);
    while led.is_none() && sim.now() < Instant::ZERO + shape.lead_within {
        run_for(&mut sim, "elections", SLICE);
        for record in sim.trace_from(read) {
            read += 1;
            if let TraceEvent::RaftLeader { range, .. } = record.event {
                leaderless.remove(&range);
            }
        }
        led = leaderless.is_empty().then(|| sim.now());
    }

    // The first leader of a range tells the meta range where the range is, one entry for each. The
    // apply tasks are busy with these entries until the last one, and no window is quiet before.
    let user = || ranges::FIRST_RANGE..ranges::FIRST_RANGE + shape.ranges;
    let mut unapplied: BTreeSet<(u64, u64)> = (1..=NODES)
        .flat_map(|node| user().map(move |range| (node, range)))
        .collect();
    let (mut read, mut registered) = (0, None);
    let until = sim.now() + shape.registered_within;
    while registered.is_none() && sim.now() < until {
        run_for(&mut sim, "registrations", SLICE);
        for record in sim.trace_from(read) {
            read += 1;
            let (Some(at), TraceEvent::MetaApplied { index, descriptors }) =
                (record.node, &record.event)
            else {
                continue;
            };
            // Index 0 is what every store of the meta range begins with, before any leader.
            if *index > 0 {
                for one in descriptors {
                    unapplied.remove(&(u64::from(at.get()), one.range));
                }
            }
        }
        registered = unapplied.is_empty().then(|| sim.now());
    }

    let began = sim.now();
    let stats: Vec<Arc<Mutex<ClientStats>>> = hosts.iter().map(|_| Arc::default()).collect();
    for ((n, at), stats) in (1..).zip(&hosts).zip(&stats) {
        let (env, stats) = (sim.env(*at), Arc::clone(stats));
        let keys = ClientKeys {
            count: shape.ranges,
            name: key_of,
            fallback: range_of_key,
        };
        let cache = Cache::seeded(&descriptors(shape.ranges));
        let (inner, correct) = (env.clone(), RangeVariants::correct());
        env.spawn("client", async move {
            raft::client_over(Cluster::Node, inner, n, NODES, stats, correct, keys, cache).await;
        });
    }
    run_for(&mut sim, "loaded", shape.loaded);
    for at in hosts {
        sim.crash(at);
    }
    run_for(&mut sim, "drain", shape.drain);
    let from = sim.now();
    run_for(&mut sim, "quiet", shape.quiet);
    let ended = sim.now();

    let (header, records) = sim.finish();
    let mut clients = ClientStats::default();
    for one in &stats {
        clients.add(&one.lock().expect("the stats"));
    }
    let mut checked = raft::Report::over_a_run(raft::Run {
        seed,
        variants: Variants::correct(),
        policy: header.policy(),
        header,
        history: History::from_trace(&records),
        records,
        last_heal: began,
        ended,
        isolations: Vec::new(),
        clients,
        ranges: hosted.into_iter().collect(),
        key_range: range_of_key,
        stopped: None,
    });
    // The bound on a follower's log in memory is the one-group server's (D-082). These runs have
    // one of their own ([`Shape::longest_log`]).
    checked.cluster = Cluster::Node;
    Report {
        shape,
        checked,
        led,
        registered,
        quiet: (from, ended),
    }
}

/// A frame of Raft messages that one node sent another, by what it holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SentFrame {
    /// When it was sent.
    pub at: Instant,
    /// When it arrived, and `None` if it never did.
    pub arrived: Option<Instant>,
    /// The node that sent it.
    pub from: u64,
    /// The node that it was sent to.
    pub to: u64,
    /// The appends in it. In a quiet window they carry no entry: each is a heartbeat.
    pub heartbeats: usize,
    /// The answers to appends in it.
    pub answers: usize,
    /// The kinds of its other messages. Where it is no frame of Raft messages, what
    /// [`SentFrame::asked`] says, or `none` where nobody can name it.
    pub others: Vec<&'static str>,
    /// What it asks, or answers, where it is a message that one node's own task sends another node
    /// in the clients' protocol. It is no frame of any range.
    // D-284
    pub asked: Option<&'static str>,
    /// Its length on the wire.
    pub bytes: usize,
}

/// The range and the kind of each message in a frame, from its bytes or from their summary.
fn messages_in(payload: &Payload) -> Vec<(u64, &'static str)> {
    match payload.summary() {
        Some(summary) => {
            let said = summary.said();
            said.map(|said| (said.range, kind_of(&said))).collect()
        }
        None => {
            let messages = messages_of(payload);
            let said = messages.iter().map(|(range, one)| (*range, one.kind()));
            said.collect()
        }
    }
}

/// What the rebalancer of range 0's leader asks every node, round after round (SHARD.md §9).
const NODE_SUMMARY: &str = "summary of a node";
/// What a node asks after a replica that hears from no leader: whether its range still counts it.
const SILENT_REPLICA: &str = "read of a silent replica";

impl SentFrame {
    /// Whether it is a question that goes on in a cluster at rest, or the answer to one. The nodes'
    /// own tasks ask it, and no range sends it, so it does not count for the rule on the ranges'
    /// frames ([`one_frame_a_tick`]). Any other request says that something still moves.
    // D-284
    #[must_use]
    pub fn is_asked_at_rest(&self) -> bool {
        matches!(self.asked, Some(NODE_SUMMARY | SILENT_REPLICA))
    }
}

/// What `payload` asks, if it is a message of the clients' protocol (SHARD.md §4). The nodes speak
/// it to each other too: a node's own tasks ask the meta range and other nodes so. An answer is
/// named by the request that it answers. `asked` holds the requests so far, each by its client and
/// its number. A lean trace keeps the bytes of such a message.
// D-284
fn asked_in(
    payload: &Payload,
    asked: &mut BTreeMap<(u64, u64), &'static str>,
) -> Option<&'static str> {
    let bytes = payload.whole("the reader of the nodes' requests").ok()?;
    if !is_ranged(bytes) {
        return None;
    }
    if let Ok(answer) = RangedResponse::decode(bytes.clone()) {
        let of = (answer.response.client, answer.response.seq);
        return Some(asked.get(&of).copied().unwrap_or("answer to nobody"));
    }
    let (request, what) = if let Ok(read) = CollectionRead::decode(bytes.clone()) {
        (read.request, SILENT_REPLICA)
    } else {
        let request = RangedRequest::decode(bytes.clone()).ok()?.request;
        let what = match request.command {
            Command::NodeSummary => NODE_SUMMARY,
            Command::Lookup { .. } | Command::LookupNode { .. } => "lookup",
            Command::MetaUpdate { .. } => "update of meta",
            Command::Refill { .. } => "block of ids",
            _ => "command",
        };
        (request, what)
    };
    asked.insert((request.client, request.seq), what);
    Some(what)
}

/// The frames that the nodes sent each other in `window`, its first instant with it and its last
/// one without, in the trace's order. A whole trace and a lean one give the same.
#[must_use]
pub fn frames_in(records: &[TraceRecord], window: (Instant, Instant)) -> Vec<SentFrame> {
    let mut frames: Vec<SentFrame> = Vec::new();
    let mut under_way = BTreeMap::new();
    let mut requests = BTreeMap::new();
    for record in records {
        let (id, from, to, payload) = match &record.event {
            TraceEvent::MessageSent {
                id,
                from,
                to,
                payload,
            } => (*id, from, to, payload),
            TraceEvent::MessageDelivered { id, .. } => {
                if let Some(sent) = under_way.remove(id) {
                    let frame: &mut SentFrame = &mut frames[sent];
                    frame.arrived = Some(record.at);
                }
                continue;
            }
            _ => continue,
        };
        let (Some(from), Some(to)) = (server_of(*from), server_of(*to)) else {
            continue;
        };
        let asked = asked_in(payload, &mut requests);
        if record.at < window.0 || record.at >= window.1 {
            continue;
        }
        let mut frame = SentFrame {
            at: record.at,
            arrived: None,
            from,
            to,
            heartbeats: 0,
            answers: 0,
            others: Vec::new(),
            asked,
            bytes: payload.wire_len(),
        };
        let messages = messages_in(payload);
        if messages.is_empty() {
            frame.others.push(asked.unwrap_or("none"));
        }
        for (_, kind) in messages {
            match kind {
                "append-entries" => frame.heartbeats += 1,
                "append-entries-response" => frame.answers += 1,
                other => frame.others.push(other),
            }
        }
        under_way.insert(id, frames.len());
        frames.push(frame);
    }
    frames
}

/// The second part of Q12's rule: in a quiet window, on a network with one constant delay and no
/// loss, with clocks that run at one rate and on a uniform schedule, a node sends each other node
/// at most one frame of heartbeats and one of answers in a tick. It is asked without the ticks'
/// own instants:
/// - a heartbeat leaves on the sender's tick, so between two frames of heartbeats to one node
///   there is at least one `tick`;
/// - an answer leaves when the heartbeat has come, so between two frames of answers to one node a
///   frame of that node's heartbeats has arrived. Two such frames can be a little less than a tick
///   apart, since a shorter frame is written sooner: at a gigabit a heartbeat of 61 bytes more or
///   less makes 0.5 us.
///
/// A frame that holds both kinds counts as one of each. The answers in the first tick of `frames`
/// are not asked, because what they answer can have been sent before the first of `frames`.
///
/// # Errors
///
/// The first pair of frames that breaks it, a frame that does not belong into a quiet window, or
/// that there is no frame to ask.
pub fn one_frame_a_tick(frames: &[SentFrame], tick: Duration) -> Result<(), String> {
    let Some(first) = frames.first() else {
        return Err("the quiet window has no frame, so the rule was asked of nothing".to_owned());
    };
    let mut heartbeats: BTreeMap<(u64, u64), Instant> = BTreeMap::new();
    let mut answers: BTreeMap<(u64, u64), Instant> = BTreeMap::new();
    let mut arrivals: BTreeMap<(u64, u64), BTreeSet<Instant>> = BTreeMap::new();
    for frame in frames.iter().filter(|frame| frame.heartbeats > 0) {
        let pair = arrivals.entry((frame.from, frame.to)).or_default();
        pair.extend(frame.arrived);
    }
    for frame in frames {
        let (from, to, at) = (frame.from, frame.to, frame.at);
        if let Some(other) = frame.others.first() {
            return Err(format!(
                "the window is not quiet: node {from} sent node {to} a message of kind {other} at \
                 {at:?}"
            ));
        }
        if frame.heartbeats > 0
            && let Some(before) = heartbeats.insert((from, to), at)
            && at.duration_since(before) < tick
        {
            return Err(format!(
                "node {from} sent node {to} two frames of heartbeats within one tick, at \
                 {before:?} and at {at:?}"
            ));
        }
        if frame.answers > 0
            && let Some(before) = answers.insert((from, to), at)
            && before.duration_since(first.at) >= tick
        {
            let came = arrivals.get(&(to, from));
            let after = (Bound::Excluded(before), Bound::Included(at));
            if came.is_none_or(|came| came.range(after).next().is_none()) {
                return Err(format!(
                    "node {from} sent node {to} two frames of answers, at {before:?} and at \
                     {at:?}, and no heartbeat of node {to} came between them"
                ));
            }
        }
    }
    Ok(())
}

/// What one node sent another in the quiet window.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Traffic {
    /// Its frames.
    pub frames: usize,
    /// Those that hold a heartbeat.
    pub of_heartbeats: usize,
    /// Those that hold an answer.
    pub of_answers: usize,
    /// The messages in them.
    pub messages: usize,
    /// Their bytes on the wire.
    pub bytes: usize,
}

/// What the rounds of one node were in the quiet window ([`TraceEvent::NodeRound`]).
// D-274
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Rounds {
    /// Those that sent a frame or submitted a persist.
    pub rounds: usize,
    /// Those that submitted a persist.
    pub with_persists: usize,
    /// The frames that they made, by the node that they are for.
    pub frames: BTreeMap<u64, u64>,
}

impl Report {
    /// What a run that stands still has to show, beside every check that a run of the Raft
    /// scenarios is put to ([`raft::Report::check`]): every range got its leader and was registered
    /// in time, the clients got something done, no follower's log outgrew [`Shape::longest_log`],
    /// and in the quiet window no range changed its leader, no inbox dropped a message, and nothing
    /// but waking and sending was done. On a uniform schedule a node sent each other one at most
    /// one frame of heartbeats and one of answers in a tick ([`one_frame_a_tick`]). And each range
    /// had [`Shape::beats`] heartbeats and as many answers. A node may lead nothing and send no
    /// heartbeat: the others can have won every range before its replicas stand (seeds 23, 47 and
    /// 49 at a thousand ranges). That a round makes one frame for a node is asked by the checks of
    /// every run ([`ananke_shard::invariants::Rounds`]); here the frames of the rounds have to be
    /// those that went over the wire, if the nodes traced their rounds.
    ///
    /// # Errors
    ///
    /// The seed and the first of these that does not hold.
    pub fn check(&self) -> Result<(), String> {
        self.checked.check()?;
        self.stood_still().map_err(|why| {
            format!(
                "seed {}: {} ranges: {why}",
                self.checked.seed, self.shape.ranges
            )
        })
    }

    fn stood_still(&self) -> Result<(), String> {
        let shape = self.shape;
        if self.led.is_none() {
            return Err(format!(
                "not every range had a leader after {:?}",
                shape.lead_within
            ));
        }
        if self.registered.is_none() {
            return Err(format!(
                "not every node knew where each range is {:?} after the last had its leader",
                shape.registered_within
            ));
        }
        if self.checked.clients.completed == 0 {
            return Err(format!(
                "no client got one operation done in {:?}",
                shape.loaded
            ));
        }
        let (longest, server) = self.checked.largest_follower_log();
        if longest > shape.longest_log() {
            return Err(format!(
                "node {server} held {longest} entries of a log that it did not lead, over the \
                 bound of {}",
                shape.longest_log()
            ));
        }
        for record in self
            .checked
            .records
            .iter()
            .filter(|one| one.at >= self.quiet.0)
        {
            let at = record.at;
            match &record.event {
                TraceEvent::RaftLeader { server, range, .. } => {
                    return Err(format!(
                        "range {range} got a new leader in the quiet window: node {server}, {at:?}"
                    ));
                }
                TraceEvent::RaftInboxDropped {
                    server,
                    range,
                    kind,
                } => {
                    return Err(format!(
                        "node {server} dropped a message of kind {kind} for range {range} in the \
                         quiet window, at {at:?}"
                    ));
                }
                // What a cluster that stands still does: its time goes on, its tasks wake, and its
                // nodes send each other frames.
                TraceEvent::TimeAdvanced { .. }
                | TraceEvent::TaskPolled { .. }
                | TraceEvent::MessageSent { .. }
                | TraceEvent::MessageDelivered { .. }
                | TraceEvent::NodeRound { .. } => {}
                other => {
                    return Err(format!("the window is not quiet: {other:?} at {at:?}"));
                }
            }
        }
        if self.checked.policy == Policy::Uniform {
            one_frame_a_tick(&self.quiet_frames(), raft::TICK)?;
        }
        // To the last one: each comes a whole period after the one before, and the window is a
        // number of whole periods, wherever it begins.
        let due = shape.beats();
        for (range, (heartbeats, answers)) in self.beats() {
            if (heartbeats, answers) != (due, due) {
                return Err(format!(
                    "range {range} had {heartbeats} heartbeats and {answers} answers in the quiet \
                     window, and not {due} of each"
                ));
            }
        }
        if shape.rounds {
            let rounds = self.rounds();
            for ((from, to), sent) in self.traffic() {
                let made = rounds.get(&from).and_then(|one| one.frames.get(&to));
                let made = made.copied().unwrap_or_default();
                if made != sent.frames as u64 {
                    return Err(format!(
                        "the rounds of node {from} in the quiet window made {made} frames for node \
                         {to}, and {} went over the wire",
                        sent.frames
                    ));
                }
            }
        }
        Ok(())
    }

    /// How many heartbeats and how many answers each range had in the quiet window.
    #[must_use]
    pub fn beats(&self) -> BTreeMap<u64, (usize, usize)> {
        let ranges = self.checked.ranges.iter();
        let mut beats: BTreeMap<_, _> = ranges.map(|range| (*range, (0, 0))).collect();
        for record in &self.checked.records {
            let TraceEvent::MessageSent { payload, .. } = &record.event else {
                continue;
            };
            if record.at < self.quiet.0 || record.at >= self.quiet.1 {
                continue;
            }
            for (range, kind) in messages_in(payload) {
                let (heartbeats, answers) = beats.entry(range).or_default();
                match kind {
                    "append-entries" => *heartbeats += 1,
                    "append-entries-response" => *answers += 1,
                    _ => {}
                }
            }
        }
        beats
    }

    /// What the rounds of each node were in the quiet window. Nothing, if the nodes did not trace
    /// them ([`Shape::rounds`]).
    // D-274
    #[must_use]
    pub fn rounds(&self) -> BTreeMap<u64, Rounds> {
        let mut nodes: BTreeMap<u64, Rounds> = BTreeMap::new();
        for record in &self.checked.records {
            let TraceEvent::NodeRound {
                server,
                persists,
                frames,
            } = &record.event
            else {
                continue;
            };
            if record.at < self.quiet.0 || record.at >= self.quiet.1 {
                continue;
            }
            let node = nodes.entry(*server).or_default();
            node.rounds += 1;
            node.with_persists += usize::from(*persists > 0);
            for (to, count) in frames {
                *node.frames.entry(*to).or_default() += count;
            }
        }
        nodes
    }

    /// The frames of the quiet window ([`frames_in`]).
    #[must_use]
    pub fn quiet_frames(&self) -> Vec<SentFrame> {
        frames_in(&self.checked.records, self.quiet)
    }

    /// What each node sent each other one in the quiet window, by sender and receiver.
    #[must_use]
    pub fn traffic(&self) -> BTreeMap<(u64, u64), Traffic> {
        let mut pairs: BTreeMap<(u64, u64), Traffic> = BTreeMap::new();
        for frame in self.quiet_frames() {
            let pair = pairs.entry((frame.from, frame.to)).or_default();
            pair.frames += 1;
            pair.of_heartbeats += usize::from(frame.heartbeats > 0);
            pair.of_answers += usize::from(frame.answers > 0);
            pair.messages += frame.heartbeats + frame.answers + frame.others.len();
            pair.bytes += frame.bytes;
        }
        pairs
    }

    /// The records of each whole virtual second of the quiet window, and the bytes that the trace
    /// keeps of them: each record's own size and its message.
    #[must_use]
    pub fn records_by_second(&self) -> Vec<(usize, usize)> {
        let (from, until) = self.quiet;
        let seconds = usize::try_from(until.duration_since(from).as_secs()).expect("few");
        let mut by_second = vec![(0, 0); seconds];
        let inside = self.checked.records.iter().filter(|one| one.at >= from);
        for record in inside {
            let at = usize::try_from(record.at.duration_since(from).as_secs()).expect("few");
            let Some(second) = by_second.get_mut(at) else {
                continue;
            };
            second.0 += 1;
            second.1 += size_of::<TraceRecord>();
            if let TraceEvent::MessageSent { payload, .. } = &record.event {
                second.1 += payload.kept();
            }
        }
        by_second
    }
}

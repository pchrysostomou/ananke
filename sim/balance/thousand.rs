//! A thousand ranges on ten nodes, made by splits and spread by the rebalancers, at rest: what the large
//! runs begin with (SPEC.md §4, SHARD.md §12's second exit criterion of Stage E; Q9, Q12, Q18, Q30).
//!
//! Nodes 1 to 3 hold ten user ranges and the two system ranges. Nodes 4 to 10 are registered at the start
//! and hold nothing. From then on the cluster grows in place ([`Part`]):
//!
//! 1. the rebalancers spread the 36 replicas, 3 or 4 for each node;
//! 2. the driver has each of the ten ranges split into ten, and the rebalancers even out what that left;
//! 3. it has each of the hundred split into ten, and they even that out too. Now each node holds 300 or 301
//!    replicas and leads 100 or 101 ranges;
//! 4. the clients stop, and the *quiet window* follows, in which nothing happens but heartbeats.
//!
//! In two steps and not in one, because a rebalancer counts the replicas of ranges 0 and 1 as it counts the
//! others, and may not move them. Nodes 1 to 3 have two of those each, so of the ten user ranges they get
//! one or two replicas and the other nodes three or four. Were each range split into a hundred at once, some
//! nodes would hold a hundred and others four hundred, and 450 replicas would have to move.
//!
//! A part is over when the cluster rests: the replicas and the leaders are even, no move is open, and
//! nothing has moved for [`REST`]. The splits are asked of the ranges' leaders, [`AT_ONCE`] at a time and
//! never two of one range. A split that is refused or not answered is asked again.
//!
//! As in [`crate::scale`], the network has one constant delay and loses nothing, and the clocks run at one
//! rate: only so does the rule on the frames of a tick hold as it is written. No node comes or goes and none
//! fails; that is for the runs that stand on this one.
//!
//! **The trace is lean** (D-264): a whole one of such a run would not fit into the memory of the machines
//! that run it. A reader that needs a frame's bytes refuses it.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Sim, SimConfig, Trace, TraceRecord};
use ananke_env::{Environment, Instant, Network, NodeId, RebalancePhase, Socket, TraceEvent};
use ananke_raft::apply::{Command, Outcome, user_key_of};
use ananke_raft::client::{Reply, Request};
use ananke_raft::core::Variants;
use ananke_raft::invariants::{no_vote_after_a_loss, settled_once};
use ananke_shard::client::{Cache, RangedRequest, RangedResponse};
use ananke_shard::invariants;
use ananke_shard::range::RangeId;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::{Range, RebalanceConfig, ServerConfig};
use ananke_shard::variant::NodeVariants;
use ananke_storage::EngineConfig;
use bytes::Bytes;
use moirae_sched::Policy;

use super::changes::asked_for;
use super::{EVERY, capped, cluster, even, lead};
use crate::lean::{Caps, over_the_caps};
use crate::r#move::raft_checks;
use crate::raft::{self, ClientKeys, ClientStats, TICK, admin_addr, server_addr};
use crate::ranges::fixture::{Cluster, add, start};
use crate::ranges::{
    DIR, FIRST_RANGE, INBOX_BYTES, NODES, ROOT_RANGE, SNAPSHOT_THRESHOLD, server_config_of,
};
use crate::scale::{frames_in, one_frame_a_tick};
use crate::traced;

/// The nodes of the cluster.
pub const ALL: u64 = 10;
/// The user ranges that nodes 1 to 3 hold at the start.
pub const AT_FIRST: u64 = 10;
/// The user ranges at the end, each of one *piece*. The keys are cut into as many pieces as there are to
/// be ranges, and a split falls between two pieces.
pub const PIECES: u64 = 1_000;
/// Into how many ranges each step splits a range.
pub const STEP: u64 = 10;
/// Replicas of a range.
pub const FACTOR: usize = 3;
/// The clients that write and read from the first split to the last rest.
pub const CLIENTS: u64 = 3;
/// The keys they draw from, spread over all ranges.
pub const KEYS: u64 = 100;
/// How long after a node's start its rebalancer begins.
pub const WAIT: Duration = Duration::from_secs(3);
/// For how long nothing may have moved before the cluster is taken to rest.
pub const REST: Duration = Duration::from_millis(1_500);
/// How long one part may take before the run is given up: a quarter more than the longest of the seeds 0 to
/// 59, 45.1 s.
pub const WITHIN: Duration = Duration::from_secs(57);
/// How many splits the driver has under way at once. A split is under way until the right half has a leader
/// and a replica on each of its voters.
pub const AT_ONCE: usize = 10;
/// How long the right half of a split may take once the driver knows that the split was done. A run in which
/// one takes longer ends there, in words. On the seeds 0 to 59 the slowest had come, or was still waited for,
/// 33.1 s after its split was asked for, and this is a quarter more.
pub const HALF: Duration = Duration::from_secs(42);
/// How long the nodes are left alone before the quiet window, for what the clients left.
pub const DRAIN: Duration = Duration::from_millis(500);
/// The moves that the rebalancers may have in flight at once, which is their default (Q30).
const MOVES: usize = 4;

/// What a run may take: a quarter more than the largest of the seeds that a tier runs, with ten quiet seconds:
/// 8.12 million records, polls counted, and 1.248 GB, on seed 5, whose nine hundred splits took 39 s.
pub const CAPS: Caps = Caps {
    records: 10_200_000,
    bytes: 1_570_000_000,
};

/// How often the driver reads the trace.
const SLICE: Duration = Duration::from_millis(10);
/// How long the driver waits for the answer to a split before it asks again.
const PATIENCE: Duration = Duration::from_millis(500);
/// How long it leaves a range alone whose split was refused or not answered.
const PAUSE: Duration = Duration::from_millis(100);
/// After how many requests for a split the run is given up: each has an address of its own, whose number has
/// two bytes ([`admin_addr`]).
const MOST_ASKED: u64 = 65_000;
/// The number that the driver's splits go under as a client.
const DRIVER: u64 = 82;
/// What each replica may add to a node's inbox in a tick ([`crate::scale`]): a heartbeat and an answer,
/// 135 bytes, from each of two others.
const INBOX_BYTES_A_REPLICA: usize = 270;

/// The first key of piece `n`.
fn key(n: u64) -> Bytes {
    Bytes::from(format!("k{n:04}"))
}

/// The piece that begins with `key`, which is one of [`key`]'s.
fn piece(key: &[u8]) -> u64 {
    let digits = key
        .get(1..)
        .and_then(|digits| std::str::from_utf8(digits).ok());
    let n = digits.and_then(|digits| digits.parse().ok());
    n.expect("one of `key`'s")
}

/// The piece that begins at `bound`, where a user range of this run begins or ends. The trace has it as the
/// engine does, with the user's table in front of the key.
fn piece_at(bound: &[u8]) -> u64 {
    piece(user_key_of(bound).expect("a user range's bound"))
}

/// The key that the clients draw as `i`: the middle one of ten pieces.
fn client_key(i: u64) -> Bytes {
    key(PIECES / KEYS * i + PIECES / KEYS / 2)
}

/// The range that a client sends `key` to when it can not ask where the key is: the one that held it first.
fn first_range_of(key: &Bytes) -> u64 {
    FIRST_RANGE + piece(key) / (PIECES / AT_FIRST)
}

fn user_ranges() -> Vec<Range> {
    let wide = PIECES / AT_FIRST;
    (0..AT_FIRST)
        .map(|n| Range {
            id: RangeId(FIRST_RANGE + n),
            start: key(n * wide),
            end: key((n + 1) * wide),
        })
        .collect()
}

fn simulation(seed: u64, quiet: Duration) -> SimConfig {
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
    config.clock.max_skew = Duration::ZERO;
    config.clock.max_drift_ppm = 0;
    // The ranges of a node, and the time that the parts take together.
    config.run_length_hint = SimConfig::run_length_hint_with(
        u32::try_from(ALL + CLIENTS).expect("small"),
        PIECES * FACTOR as u64 / ALL,
        Duration::from_secs(60) + quiet,
    );
    config
}

/// Node `id`'s configuration, with room in its inbox and its engine for its share of a thousand ranges.
fn config(id: u64, variants: RangeVariants, node: NodeVariants) -> ServerConfig {
    let raft = Variants::correct();
    let mut config = server_config_of(id, raft, node, variants, user_ranges(), SNAPSHOT_THRESHOLD);
    let share = usize::try_from(PIECES * FACTOR as u64 / ALL).expect("small");
    config.inbox_bytes = INBOX_BYTES + share * INBOX_BYTES_A_REPLICA;
    config.engine = EngineConfig::new(PathBuf::from(DIR));
    config.trace_rounds = true;
    config.rebalance = Some(RebalanceConfig {
        every: EVERY,
        wait: WAIT,
        moves: MOVES,
    });
    config
}

/// A stretch of the run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Part {
    /// What it was for.
    pub name: &'static str,
    /// Its first instant.
    pub began: Instant,
    /// Its last instant.
    pub ended: Instant,
    /// The splits that were done in it.
    pub splits: usize,
    /// The splits that were asked for in it, again for each refusal and each silence.
    pub asked: usize,
}

/// What the driver has read off the trace about a range, by its newest descriptor.
struct Known {
    generation: u64,
    /// The pieces that it holds, from the first to the one after the last.
    pieces: (u64, u64),
    voters: BTreeSet<u64>,
}

/// What the driver has read off the trace.
struct View {
    ranges: BTreeMap<u64, Known>,
    /// Each range's leader of the highest term, and the term.
    leaders: BTreeMap<u64, (u64, u64)>,
    /// The nodes that have made a replica of each range, by a split or by an install.
    made: BTreeMap<u64, BTreeSet<u64>>,
    /// The generation of the descriptor that each node's replica of a range has come to.
    stands: BTreeMap<u64, BTreeMap<u64, u64>>,
    /// The moves that a rebalancer has begun and not ended, by its node and the range.
    open: BTreeSet<(u64, u64)>,
    /// When something last moved: a replica, a snapshot of one, a leader or the bounds of a range.
    moved: Instant,
}

impl View {
    const fn new() -> Self {
        Self {
            ranges: BTreeMap::new(),
            leaders: BTreeMap::new(),
            made: BTreeMap::new(),
            stands: BTreeMap::new(),
            open: BTreeSet::new(),
            moved: Instant::ZERO,
        }
    }

    fn take(&mut self, record: &TraceRecord) {
        lead(&mut self.leaders, record);
        // A replica is made by a split or by the install of a snapshot.
        if let TraceEvent::RangeCreated { range, .. }
        | TraceEvent::RaftSnapshot {
            range,
            taken: false,
            ..
        } = &record.event
            && let Some(by) = record.node
        {
            let made = self.made.entry(*range).or_default();
            made.insert(u64::from(by.get()));
        }
        match &record.event {
            TraceEvent::RangeCreated {
                range,
                generation,
                voters,
                start,
                end,
                ..
            }
            | TraceEvent::RangeDescriptor {
                range,
                generation,
                voters,
                start,
                end,
                ..
            } => {
                if let Some(by) = record.node {
                    let stands = self.stands.entry(*range).or_default();
                    stands.insert(u64::from(by.get()), *generation);
                }
                if matches!(record.event, TraceEvent::RangeCreated { .. }) {
                    self.moved = record.at;
                }
                let held = self.ranges.get(range).map(|known| known.generation);
                if *range >= FIRST_RANGE && held.is_none_or(|held| held < *generation) {
                    let known = Known {
                        generation: *generation,
                        pieces: (piece_at(start), piece_at(end)),
                        voters: voters.iter().copied().collect(),
                    };
                    self.ranges.insert(*range, known);
                    self.moved = record.at;
                }
            }
            TraceEvent::RangeRemoved { range, .. } => {
                if let (Some(by), Some(stands)) = (record.node, self.stands.get_mut(range)) {
                    stands.remove(&u64::from(by.get()));
                }
                self.moved = record.at;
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
            // A replica that a late split makes stands at the range's newest descriptor from its first
            // instant, and its leader may still have to bring it up by a snapshot. A stream that goes
            // says so when it opens, when its receiver has it wait or begin anew, and when nobody answers
            // a chunk in time.
            // D-284
            TraceEvent::RaftSnapshotStreams { .. }
            | TraceEvent::RaftSnapshotResumed { .. }
            | TraceEvent::RaftSnapshotStartOver { .. }
            | TraceEvent::RaftSnapshotHeld { .. }
            | TraceEvent::RaftSnapshot { taken: false, .. }
            | TraceEvent::LeaderTransferDecided { .. }
            | TraceEvent::RaftLeader { .. }
            | TraceEvent::RaftChangeAccepted { .. } => self.moved = record.at,
            _ => {}
        }
    }

    /// What the range that begins with piece `at` lacks of a leader and a replica on each of its voters, in
    /// words; `None` where it has both.
    fn lacks(&self, at: u64) -> Option<String> {
        let mut ranges = self.ranges.iter();
        let Some((range, known)) = ranges.find(|(_, known)| known.pieces.0 == at) else {
            return Some("no node has made it".to_owned());
        };
        let (made, leader) = (self.made.get(range), self.leaders.get(range));
        let whole = leader.is_some() && made.is_some_and(|made| known.voters.is_subset(made));
        (!whole).then(|| {
            let voters = &known.voters;
            format!("range {range} is on {made:?} of its voters {voters:?}, led by {leader:?}")
        })
    }

    /// The first range with a voter that has no replica of it, or one that has not come to the range's newest
    /// descriptor, in words. Its leader still has to bring that voter up, by its log or with a snapshot.
    // D-284
    fn behind(&self) -> Option<String> {
        self.ranges.iter().find_map(|(range, known)| {
            let (stands, newest) = (self.stands.get(range), known.generation);
            let there = |voter| stands.and_then(|stands| stands.get(voter)) == Some(&newest);
            (!known.voters.iter().all(there)).then(|| {
                let voters = &known.voters;
                format!("range {range} is at generation {newest} on {voters:?}, and its replicas at {stands:?}")
            })
        })
    }

    /// The first replica on a node that is no voter of its range, in words: a move has left it there. The node
    /// deletes it once its range has said that it is out. Where no leader comes to say so, the node asks after ten
    /// election timeouts of silence, and the leader it asks makes sure of its office with a round of heartbeats
    /// between two ticks.
    // D-284
    fn left(&self) -> Option<String> {
        self.ranges.iter().find_map(|(range, known)| {
            let mut on = self.stands.get(range)?.keys();
            let node = on.find(|node| !known.voters.contains(node))?;
            Some(format!(
                "range {range} is on {:?}, and node {node} still has a replica",
                known.voters
            ))
        })
    }

    /// How many replicas each node holds, those of the system ranges included.
    fn replicas(&self) -> BTreeMap<u64, usize> {
        let mut held: BTreeMap<u64, usize> = (1..=ALL).map(|node| (node, 0)).collect();
        for node in 1..=NODES {
            held.insert(node, usize::try_from(FIRST_RANGE).expect("small"));
        }
        for voter in self.ranges.values().flat_map(|known| &known.voters) {
            *held.entry(*voter).or_default() += 1;
        }
        held
    }

    /// How many ranges each node leads.
    fn led(&self) -> BTreeMap<u64, usize> {
        let mut led: BTreeMap<u64, usize> = (1..=ALL).map(|node| (node, 0)).collect();
        for (leader, _) in self.leaders.values() {
            *led.entry(*leader).or_default() += 1;
        }
        led
    }

    /// Whether the replicas and the leaders are even at `now`, no move is open, no voter is [`Self::behind`], no
    /// replica is [`Self::left`] and nothing has moved for [`REST`]. The voters of a right half are its parent's, and one of them that was
    /// behind at the split gets the right half with a snapshot, which can take longer than every move.
    fn rests(&self, now: Instant) -> bool {
        self.open.is_empty()
            && now >= self.moved + REST
            && even(&self.replicas())
            && even(&self.led())
            && self.behind().is_none()
            && self.left().is_none()
    }
}

/// How often each refusal of a split came, and how often no answer did, by the server that was asked.
pub type Refusals = BTreeMap<(&'static str, u64), usize>;

/// The splits that were refused or not answered and asked for again, by the reason: how many they are, how
/// often that was in all, and the piece of the split that it met most often, with how often. A refusal that
/// never ends shows there.
pub type Again = BTreeMap<&'static str, (usize, usize, (u64, usize))>;

/// [`Again`] of what each split met, by its piece.
fn again(met: &BTreeMap<u64, BTreeMap<&'static str, usize>>) -> Again {
    let mut again = Again::new();
    for (at, reasons) in met {
        for (reason, times) in reasons {
            let (splits, all, most) = again.entry(*reason).or_default();
            *splits += 1;
            *all += times;
            if *times > most.1 {
                *most = (*at, *times);
            }
        }
    }
    again
}

/// A split that the driver has asked for.
struct Asked {
    /// The generation of the range when it was.
    generation: u64,
    /// The piece that the right half is to begin with.
    at: u64,
    /// The server that it was asked of.
    of: u64,
    since: Instant,
    answer: Arc<Mutex<Option<Reply>>>,
    /// Since when the driver has known that the split was done.
    done: Option<Instant>,
}

/// A run while it goes on.
struct Life<W> {
    cluster: Cluster,
    /// The node from which the driver asks for splits, and the number of the last one.
    asks_from: NodeId,
    asked: u64,
    read: usize,
    view: View,
    parts: Vec<Part>,
    /// How often each refusal came of each server, and how often no answer did.
    refused: Refusals,
    /// The last of them: the range, its generation, the server and the refusal.
    last_refused: Option<(u64, u64, u64, &'static str)>,
    /// What each split was refused for, by its piece, and how often. It was asked for again each time.
    met: BTreeMap<u64, BTreeMap<&'static str, usize>>,
    /// The longest time from the request for a split until its right half had come, or until the step was over.
    longest_half: Duration,
    stopped: Option<String>,
    caps: Caps,
    watch: W,
}

impl<W: FnMut(&'static str, &Sim)> Life<W> {
    fn now(&self) -> Instant {
        self.cluster.sim.now()
    }

    /// Lets the run go on for one slice, and reads what its trace has got.
    fn go(&mut self) {
        self.cluster.sim.run_for(SLICE);
        let new = self.cluster.sim.trace_from(self.read);
        self.read += new.len();
        for record in &new {
            self.view.take(record);
        }
        if self.stopped.is_none() {
            self.stopped = over_the_caps(&self.cluster.sim, self.caps);
        }
    }

    /// Lets the run go on until `over`, in a part called `name`, unless that takes too long.
    fn part(&mut self, name: &'static str, mut over: impl FnMut(&mut Self) -> bool) {
        if self.stopped.is_some() {
            return;
        }
        let (began, splits, asked) = (self.now(), self.view.ranges.len(), self.asked);
        while self.stopped.is_none() && !over(self) {
            self.go();
            let long = self.now() > began + WITHIN;
            if self.stopped.is_none() && (long || self.asked >= MOST_ASKED) {
                let (replicas, led) = (self.view.replicas(), self.view.led());
                let why = if long { "time" } else { "requests" };
                self.stopped = Some(format!(
                    "{name} was not over within {WITHIN:?} and {MOST_ASKED} requests, and is out of {why} at {:?}: {} \
                     ranges, splits asked for {}, refused {:?}, the last {:?}, asked again {:?}, replicas {replicas:?}, leaders {led:?}, \
                     open {:?}, last moved {:?}, a voter behind {:?}, a replica left {:?}",
                    self.now(),
                    self.view.ranges.len(),
                    self.asked,
                    self.refused,
                    self.last_refused,
                    again(&self.met),
                    self.view.open,
                    self.view.moved,
                    self.view.behind(),
                    self.view.left()
                ));
            }
        }
        self.parts.push(Part {
            name,
            began,
            ended: self.now(),
            splits: self.view.ranges.len().saturating_sub(splits),
            asked: usize::try_from(self.asked - asked).expect("small"),
        });
        (self.watch)(name, &self.cluster.sim);
    }

    /// The rebalancers even the cluster out.
    fn spread(&mut self, name: &'static str) {
        self.part(name, |life| life.view.rests(life.now()));
    }

    /// Has every user range split until none holds more than `most` pieces.
    fn split_down_to(&mut self, name: &'static str, most: u64) {
        let mut under_way: BTreeMap<u64, Asked> = BTreeMap::new();
        // The ranges that are left alone, each with the instant until which it is.
        let mut alone: BTreeMap<u64, Instant> = BTreeMap::new();
        self.part(name, |life| {
            let now = life.now();
            let mut lost = None;
            under_way.retain(|range, asked| {
                // The split ends the range at the key. A risen generation is not enough: a move of the
                // range raises it too, and the split that was asked for before it is refused then.
                // D-284
                let split = life.view.ranges[range].pieces.1 <= asked.at;
                let refusal = match asked.answer.lock().expect("a split's answer").as_ref() {
                    _ if split => None,
                    Some(Reply::Outcome(Outcome::Refused(reason))) => Some(reason.name()),
                    Some(Reply::Outcome(_)) => None,
                    Some(Reply::NotLeader { .. }) => Some("not the leader"),
                    Some(Reply::RangeMismatch { .. }) => Some("mismatch"),
                    None if now < asked.since + PATIENCE => return true,
                    None => Some("no answer"),
                };
                let Some(refusal) = refusal else {
                    // Counted at each look: the step can end before the last halves have come.
                    life.longest_half = life.longest_half.max(now.duration_since(asked.since));
                    let Some(lacks) = life.view.lacks(asked.at) else {
                        return false;
                    };
                    if now > *asked.done.get_or_insert(now) + HALF {
                        lost = Some(format!(
                            "{name}: the split of range {range} at piece {} was done, and {HALF:?} later its \
                             right half has not come: {lacks}",
                            asked.at
                        ));
                    }
                    return true;
                };
                *life.refused.entry((refusal, asked.of)).or_default() += 1;
                let met = life.met.entry(asked.at).or_default();
                *met.entry(refusal).or_default() += 1;
                life.last_refused = Some((*range, asked.generation, asked.of, refusal));
                alone.insert(*range, now + PAUSE);
                false
            });
            if lost.is_some() {
                life.stopped = lost;
                return false;
            }
            let ranges = life.view.ranges.iter();
            let wide: Vec<(u64, u64, u64)> = ranges
                .filter(|(_, known)| known.pieces.1 - known.pieces.0 > most)
                .map(|(range, known)| {
                    let (first, last) = known.pieces;
                    let at = first + (last - first) / most / 2 * most;
                    (*range, known.generation, at)
                })
                .collect();
            alone.retain(|_, until| *until > now);
            for (range, generation, at) in &wide {
                if under_way.len() >= AT_ONCE {
                    break;
                }
                if alone.contains_key(range) {
                    continue;
                }
                let leader = life.view.leaders.get(range).map(|(leader, _)| *leader);
                if let (Some(leader), false) = (leader, under_way.contains_key(range)) {
                    let answer = life.ask_for_split(*range, *generation, *at, leader);
                    let asked = Asked {
                        generation: *generation,
                        at: *at,
                        of: leader,
                        since: now,
                        answer,
                        done: None,
                    };
                    under_way.insert(*range, asked);
                }
            }
            wide.is_empty()
        });
    }

    /// Asks `leader` to split `range`, of generation `generation`, before piece `at`.
    fn ask_for_split(
        &mut self,
        range: u64,
        generation: u64,
        at: u64,
        leader: u64,
    ) -> Arc<Mutex<Option<Reply>>> {
        self.asked += 1;
        let seq = self.asked;
        let env = self.cluster.sim.env(self.asks_from);
        let answer = Arc::new(Mutex::new(None));
        let said = Arc::clone(&answer);
        let request = RangedRequest {
            range: RangeId(range),
            generation,
            request: Request {
                client: DRIVER,
                seq,
                command: Command::Split {
                    key: key(at),
                    right: 0,
                },
            },
        };
        env.clone().spawn("splitter", async move {
            let Ok(socket) = env.net().bind(admin_addr(seq)).await else {
                return;
            };
            if socket
                .send(server_addr(leader), request.encode())
                .await
                .is_err()
            {
                return;
            }
            while let Ok((_, bytes)) = socket.recv().await {
                let Ok(answer) = RangedResponse::decode(bytes) else {
                    continue;
                };
                if answer.response.seq == seq {
                    *said.lock().expect("a split's answer") = Some(answer.response.reply);
                    return;
                }
            }
        });
        answer
    }

    /// Registers nodes 4 to 10, which hold nothing, all of them at once.
    fn register_the_others(&mut self) {
        let root = raft::leader_of_range(&self.cluster.sim, ROOT_RANGE);
        let asked: Vec<_> = (NODES + 1..=ALL)
            .map(|node| {
                let address = server_addr(node);
                let command = add(node, address);
                let (_, answer) = self.cluster.send_at(ROOT_RANGE, command, server_addr(root));
                (node, address, answer)
            })
            .collect();
        self.part("registration", |life| {
            let taken = asked.iter().all(|(node, address, answer)| {
                let wanted = Outcome::Value(Some(Bytes::from(address.to_string())));
                let answer = answer.lock().expect("the operator's answer");
                let taken = answer.as_ref() == Some(&Reply::Outcome(wanted));
                let seed = life.cluster.sim.seed();
                assert!(
                    taken || answer.is_none(),
                    "seed {seed}: node {node}: {answer:?}"
                );
                taken
            });
            taken && life.now() >= Instant::ZERO + WAIT
        });
    }
}

/// What a run of `seed` left behind.
#[derive(Debug)]
pub struct Thousand {
    /// Its seed.
    pub seed: u64,
    /// Whether its tasks were scheduled uniformly, as the rule on the frames of a tick asks.
    pub uniform: bool,
    /// Its parts, in order.
    pub parts: Vec<Part>,
    /// The quiet window, from the first instant to the last.
    pub quiet: (Instant, Instant),
    /// How often each refusal of a split came, and how often no answer did, by the server.
    pub refused: Refusals,
    /// The splits that were asked for again, by the reason.
    pub again: Again,
    /// The longest time from the request for a split until its right half had come, or until the step was over.
    pub longest_half: Duration,
    /// What the clients did.
    pub clients: ClientStats,
    /// Its trace.
    pub records: Trace,
    /// Why the driver gave it up, if it did.
    pub stopped: Option<String>,
}

/// What the trace of a run may take that goes on after the quiet window ([`run_changed`]): in records a
/// quarter more than the largest of the seeds that a tier runs, 49.61 million, polls counted. That one had
/// 7.732 GB, and a quarter more would let a process with this run alone pass 12 GB, which needs a quarter more
/// than its trace. So the cap on bytes is a little lower. The process of a tier has the runs without faults
/// too and took up to 3.7 GB more than its largest trace. A machine with 16 GB carries one run at a time.
pub const CAPS_OF_A_CHANGE: Caps = Caps {
    records: 62_100_000,
    bytes: 9_600_000_000,
};
/// For how long after a phase of such a run began its faults may go on, how long the phase may last, and how
/// long after its last fault. The first is the shape of the run, 93 s, which no phase without
/// faults needs: the longest took 74.7 s. The two others are a quarter more than the longest of the seeds that
/// a tier runs: with faults a phase was at rest after 157 s, and 65.5 s after the last one.
const CHANGE: cluster::Size = cluster::Size {
    newcomer: ALL + 1,
    struck: Duration::from_secs(93),
    within: Duration::from_secs(197),
    calm: Duration::from_secs(82),
    over: |sim| over_the_caps(sim, CAPS_OF_A_CHANGE),
};

/// A run that goes on after the quiet window: node 11 joins, and then a node that is no bootstrap node goes.
#[derive(Debug)]
pub struct Changed {
    /// The parts up to the quiet window, in order.
    pub parts: Vec<Part>,
    /// The quiet window, from the first instant to the last.
    pub quiet: (Instant, Instant),
    /// The longest time from the request for a split until its right half had come, or until the step was over.
    pub longest_half: Duration,
    /// The rest of it, with the trace of the whole.
    pub run: cluster::Run,
}

/// The run of `seed` to the end of its quiet window as in [`run`]. Then the clients come back under new numbers,
/// node 11 joins, and node 4, 5, .. or 11 is taken out, by the seed. The run goes on for `afterwards` after each
/// of the two. With `faults` the network loses and delays messages from the clients' return on, and each of the two
/// phases has its crashes and cuts ([`cluster`]).
pub fn run_changed(
    seed: u64,
    quiet: Duration,
    faults: bool,
    afterwards: Duration,
    watch: impl FnMut(&'static str, &Sim),
) -> Changed {
    let (ranges, node) = (RangeVariants::correct(), NodeVariants::correct());
    let grown = grow(seed, quiet, ranges, node, CAPS, true, watch);
    let (mut watch, mut cluster) = (grown.life.watch, grown.life.cluster);
    if faults {
        let mut net = simulation(seed, quiet).net;
        (net.p_drop, net.p_duplicate) = (0.05, 0.05);
        net.delay_min = Duration::from_millis(1);
        net.delay_max = Duration::from_millis(10);
        cluster.sim.set_net(net);
    }
    let mut stats = grown.stats;
    for (n, at) in (CLIENTS + 1..).zip(&grown.hosts) {
        cluster.sim.restart(*at);
        stats.push(client(&cluster.sim, n, *at, ALL + 1));
    }
    let rng = faults.then(|| moirae_sched::stream(seed, "balance-faults"));
    let nodes = (1..=ALL).collect();
    let mut life =
        cluster::Life::after(cluster, CHANGE, nodes, grown.hosts, rng, grown.life.stopped);
    life.joins(afterwards);
    watch("node 11 joins", life.sim());
    let leaver = NODES + 1 + seed % (ALL + 1 - NODES);
    life.leaves(leaver, afterwards);
    watch("a node goes", life.sim());
    let run = life.over(cluster::Run {
        seed,
        ranges: PIECES,
        uniform: grown.uniform,
        joined: ALL + 1,
        filled: grown.quiet.1.duration_since(Instant::ZERO + WAIT),
        leaver,
        clients: added(&stats),
        ..cluster::Run::default()
    });
    Changed {
        parts: grown.life.parts,
        quiet: grown.quiet,
        longest_half: grown.life.longest_half,
        run,
    }
}

impl Changed {
    /// Each check of [`cluster::Run::verdicts`] by its name, that no split is left which no voter has applied,
    /// that each phase had its last fault in time, that nothing moved in the quiet window, before anything
    /// changed, and there the rule on the frames of a tick.
    #[must_use]
    pub fn verdicts(&self) -> Vec<(&'static str, Result<(), String>)> {
        let mut verdicts = self.run.verdicts();
        let folded = invariants::folded_for_moves(&self.run.records);
        verdicts.push(("no split is left", folded.at_rest()));
        let mut phases = self.run.phases.iter();
        let late = phases.find(|phase| phase.calm > phase.began + CHANGE.struck);
        let late = late.map(|phase| format!("a phase had faults for too long: {phase:?}"));
        verdicts.push(("faults", late.map_or(Ok(()), Err)));
        verdicts.push(("quiet", nothing_moves(&self.run.records, self.quiet)));
        if self.run.uniform && self.run.stopped.is_none() {
            let mut frames = frames_in(&self.run.records, self.quiet);
            frames.retain(|frame| !frame.is_asked_at_rest());
            verdicts.push(("frames", one_frame_a_tick(&frames, TICK)));
        }
        verdicts
    }
}

/// The run of `seed` with nothing broken in the nodes, and a quiet window of `quiet`.
#[must_use]
pub fn run(seed: u64, quiet: Duration) -> Thousand {
    let (ranges, node) = (RangeVariants::correct(), NodeVariants::correct());
    run_watched(seed, quiet, ranges, node, CAPS, |_, _| {})
}

/// The run of `seed`. `watch` is called with the name of each part and the simulation as the part ends. The
/// run does not depend on it. It is there for whoever holds a clock against it.
pub fn run_watched(
    seed: u64,
    quiet: Duration,
    variants: RangeVariants,
    node: NodeVariants,
    caps: Caps,
    watch: impl FnMut(&'static str, &Sim),
) -> Thousand {
    let grown = grow(seed, quiet, variants, node, caps, false, watch);
    let clients = added(&grown.stats);
    let Life {
        cluster,
        parts,
        refused,
        met,
        longest_half,
        stopped,
        ..
    } = grown.life;
    let (_, records) = cluster.sim.finish();
    Thousand {
        seed,
        uniform: grown.uniform,
        parts,
        quiet: grown.quiet,
        refused,
        again: again(&met),
        longest_half,
        clients,
        records,
        stopped,
    }
}

/// A run at the end of its quiet window.
struct Grown<W> {
    life: Life<W>,
    /// The nodes that the clients ran on. They have stopped.
    hosts: Vec<NodeId>,
    stats: Vec<Arc<Mutex<ClientStats>>>,
    uniform: bool,
    quiet: (Instant, Instant),
}

/// What all of `stats` have together.
fn added(stats: &[Arc<Mutex<ClientStats>>]) -> ClientStats {
    let mut clients = ClientStats::default();
    for one in stats {
        clients.add(&one.lock().expect("the clients' figures"));
    }
    clients
}

/// Client `n` begins on the node `at`, and knows `servers` servers.
fn client(sim: &Sim, n: u64, at: NodeId, servers: u64) -> Arc<Mutex<ClientStats>> {
    let (env, stats) = (sim.env(at), Arc::default());
    let keys = ClientKeys {
        count: KEYS,
        name: client_key,
        fallback: first_range_of,
    };
    let (inner, correct, own) = (env.clone(), RangeVariants::correct(), Arc::clone(&stats));
    env.spawn("client", async move {
        let (node, cache) = (raft::Cluster::Node, Cache::new());
        raft::client_over(node, inner, n, servers, own, correct, keys, cache).await;
    });
    stats
}

/// The run up to the end of its quiet window. With `another` there is an eleventh node, which has not started.
fn grow<W: FnMut(&'static str, &Sim)>(
    seed: u64,
    quiet: Duration,
    variants: RangeVariants,
    node: NodeVariants,
    caps: Caps,
    another: bool,
    watch: W,
) -> Grown<W> {
    let configs = (1..=ALL + u64::from(another)).map(|id| config(id, variants, node));
    let mut cluster = Cluster::with_sim(simulation(seed, quiet), configs, |sim, at, config| {
        if u64::from(at.get()) <= ALL {
            start(sim, at, config);
        }
    });
    let asks_from = cluster.sim.add_node();
    let hosts: Vec<NodeId> = (0..CLIENTS).map(|_| cluster.sim.add_node()).collect();
    let uniform = cluster.sim.policy() == Policy::Uniform;
    let mut life = Life {
        cluster,
        asks_from,
        asked: 0,
        read: 0,
        view: View::new(),
        parts: Vec::new(),
        refused: BTreeMap::new(),
        last_refused: None,
        met: BTreeMap::new(),
        longest_half: Duration::ZERO,
        stopped: None,
        caps,
        watch,
    };
    life.register_the_others();
    life.spread("ten ranges spread");

    let clients = (1..).zip(&hosts);
    let stats = clients.map(|(n, at)| client(&life.cluster.sim, n, *at, ALL));
    let stats = stats.collect();
    life.split_down_to("each of ten split into ten", PIECES / AT_FIRST / STEP);
    life.spread("a hundred spread");
    life.split_down_to("each of a hundred split into ten", 1);
    life.spread("a thousand spread");

    for at in &hosts {
        life.cluster.sim.crash(*at);
    }
    let drained = life.now() + DRAIN;
    life.part("drain", |life| life.now() >= drained);
    let from = life.now();
    life.part("quiet", |life| life.now() >= from + quiet);
    let ended = life.now();

    Grown {
        life,
        hosts,
        stats,
        uniform,
        quiet: (from, ended),
    }
}

/// What the quiet window `(from, to)` asks on every schedule: that it has no new leader, no hand-over, no move,
/// no replica that is made or gets a snapshot, and no message dropped at a full inbox. A run that goes on after
/// it changes something at its last instant.
fn nothing_moves(records: &[TraceRecord], (from, to): (Instant, Instant)) -> Result<(), String> {
    let mut within = records
        .iter()
        .filter(|record| record.at > from && record.at < to);
    let moving = within.find(|record| {
        matches!(
            record.event,
            TraceEvent::RaftLeader { .. }
                | TraceEvent::LeaderTransferDecided { .. }
                | TraceEvent::RebalanceMove { .. }
                | TraceEvent::RangeCreated { .. }
                | TraceEvent::RaftSnapshot { taken: false, .. }
                | TraceEvent::RaftInboxDropped { .. }
        )
    });
    moving.map_or(Ok(()), |moving| Err(format!("not quiet: {moving:?}")))
}

/// One of [`Thousand::CHECKS`]: its name and what it asks.
pub type Check = (&'static str, fn(&Thousand) -> Result<(), String>);

impl Thousand {
    /// What is asked of every run, each check by its name: that the driver did not give the run up; that no
    /// node says that something failed in it; the checks of the range layer, Raft's, that no replica settles
    /// twice and none votes after it lost its store; that each key is linearizable; the cap on moves; that each
    /// change of voters was asked for; and that the cluster has come to its rest and keeps it.
    pub const CHECKS: [Check; 10] = [
        ("driver", |run| run.stopped.clone().map_or(Ok(()), Err)),
        ("nothing failed", |run| {
            let failed =
                // D-295
                |record: &&TraceRecord| crate::reads::failed(&record.event).is_some();
            let mut all = run.records.iter().filter(failed);
            all.next().map_or(Ok(()), |first| {
                Err(format!("{first:?}, and {} more", all.count()))
            })
        }),
        ("ranges", |run| {
            invariants::all_at_rest(&run.records).map_err(|why| why.to_string())
        }),
        ("raft", |run| {
            let checked = raft_checks(&run.records);
            checked.verdict().map_err(|why| why.to_string())
        }),
        ("settled once", |run| {
            settled_once(traced(&run.records)).map_err(|why| why.to_string())
        }),
        ("no vote after a loss", |run| {
            no_vote_after_a_loss(traced(&run.records)).map_err(|why| why.to_string())
        }),
        ("linearizable", |run| {
            let history = crate::lin::History::from_trace(&run.records);
            crate::lin::check(&history).map_err(|why| why.to_string())
        }),
        ("cap", |run| capped(&run.records, MOVES)),
        ("asked for", |run| asked_for(&run.records)),
        ("at rest", Self::at_rest),
    ];

    /// The first of [`CHECKS`](Self::CHECKS) that fails.
    ///
    /// # Errors
    ///
    /// That one, with the seed.
    pub fn check(&self) -> Result<(), String> {
        for (name, check) in Self::CHECKS {
            check(self).map_err(|why| format!("seed {}: {name}: {why}", self.seed))?;
        }
        Ok(())
    }

    /// Whether the run ends as it should: a thousand user ranges of one piece each, every range on three
    /// voters and led by one of them, the replicas and the leaders even, some work of the clients done, and
    /// in the quiet window nothing but heartbeats: [`nothing_moves`], and, on a uniform schedule, the rule on
    /// the frames of a tick.
    fn at_rest(&self) -> Result<(), String> {
        let mut view = View::new();
        for record in self.records.iter() {
            view.take(record);
        }
        let mut pieces: Vec<(u64, u64)> = view.ranges.values().map(|known| known.pieces).collect();
        pieces.sort_unstable();
        if !pieces.iter().copied().eq((0..PIECES).map(|n| (n, n + 1))) {
            return Err(format!("{} ranges, not {PIECES} of a piece", pieces.len()));
        }
        let wrong = view.ranges.iter().find(|(range, known)| {
            let leader = view.leaders.get(range).map(|(leader, _)| *leader);
            known.voters.len() != FACTOR
                || leader.is_none_or(|leader| !known.voters.contains(&leader))
        });
        if let Some((range, known)) = wrong {
            let leader = view.leaders.get(range);
            return Err(format!(
                "range {range} on {:?}, led by {leader:?}",
                known.voters
            ));
        }
        let (replicas, led) = (view.replicas(), view.led());
        if !even(&replicas) || !even(&led) {
            return Err(format!("not even: replicas {replicas:?}, leaders {led:?}"));
        }
        if let Some(behind) = view.behind() {
            return Err(format!("a voter is behind: {behind}"));
        }
        if let Some(left) = view.left() {
            return Err(format!("a replica is left: {left}"));
        }
        if self.clients.completed == 0 {
            return Err("no client got anything done".to_owned());
        }
        nothing_moves(&self.records, self.quiet)?;
        if self.uniform {
            // D-284: what the nodes' tasks go on asking each other is no frame of a range.
            let mut frames = frames_in(&self.records, self.quiet);
            frames.retain(|frame| !frame.is_asked_at_rest());
            one_frame_a_tick(&frames, TICK)?;
        }
        Ok(())
    }

    /// The run's figures in one line, for a measurement.
    #[must_use]
    pub fn figures(&self) -> String {
        let ms = |at: Instant| at.as_nanos() / 1_000_000;
        let parts = self.parts.iter().map(|part| {
            format!(
                "{} {}-{} ({} splits, {} asked)",
                part.name,
                ms(part.began),
                ms(part.ended),
                part.splits,
                part.asked
            )
        });
        let parts: Vec<String> = parts.collect();
        let moves = |phase| {
            let ended = |record: &&TraceRecord| matches!(record.event, TraceEvent::RebalanceMove { phase: of, .. } if of == phase);
            self.records.iter().filter(ended).count()
        };
        let mut at_rest: BTreeMap<&str, usize> = BTreeMap::new();
        for frame in frames_in(&self.records, self.quiet) {
            *at_rest
                .entry(frame.asked.unwrap_or("the ranges"))
                .or_default() += 1;
        }
        let without = invariants::folded_for_moves(&self.records).splits_without_a_voter();
        format!(
            "K {} uniform {} records {} moves {}/{}/{} refused {:?} asked again {:?} longest half {:?} splits without a voter {without} \
             client ops {} frames at rest {at_rest:?} | {}",
            self.seed,
            self.uniform,
            self.records.len(),
            moves(RebalancePhase::Began),
            moves(RebalancePhase::Done),
            moves(RebalancePhase::Abandoned),
            self.refused,
            self.again,
            self.longest_half,
            self.clients.completed,
            parts.join(", "),
        )
    }
}

#[cfg(test)]
mod tests {
    use ananke_env::{RangeCause, RangeRemovedCause, RangeState, StartOver};
    use ananke_raft::apply::user_key;

    use super::*;

    /// The instant at which everything of a hand-written run was made. Its quiet window begins there.
    const MADE: Instant = Instant::ZERO;
    /// The generation that each of its ranges has.
    const NEWEST: u64 = 7;

    fn by(node: u64, event: TraceEvent) -> TraceRecord {
        TraceRecord {
            at: MADE,
            decided: MADE,
            node: Some(NodeId::new(u32::try_from(node).expect("small"))),
            event,
        }
    }

    /// The range of piece `n` alone.
    const fn range_of(n: u64) -> u64 {
        FIRST_RANGE + n
    }

    /// `node` makes its replica of piece `n`'s range, by a split or from a snapshot.
    fn makes(node: u64, n: u64, voters: &[u64]) -> TraceRecord {
        let event = TraceEvent::RangeCreated {
            range: range_of(n),
            cause: RangeCause::Split,
            parent: None,
            start: user_key(&key(n)),
            end: user_key(&key(n + 1)),
            generation: NEWEST,
            voters: voters.to_vec(),
            floor_index: 0,
            floor_term: 0,
            incarnation: 1,
        };
        by(node, event)
    }

    /// The replica of piece `n`'s range on `node` comes to `generation`, by its log or by an install.
    fn comes_to(node: u64, n: u64, generation: u64, voters: &[u64]) -> TraceRecord {
        let event = TraceEvent::RangeDescriptor {
            range: range_of(n),
            index: 9,
            applied: 9,
            start: user_key(&key(n)),
            end: user_key(&key(n + 1)),
            generation,
            voters: voters.to_vec(),
            state: RangeState::Live,
        };
        by(node, event)
    }

    fn removes(node: u64, n: u64) -> TraceRecord {
        let event = TraceEvent::RangeRemoved {
            range: range_of(n),
            generation: NEWEST,
            incarnation: 1,
            cause: RangeRemovedCause::Collected,
            kept: None,
        };
        by(node, event)
    }

    fn leads(node: u64, n: u64, term: u64) -> TraceRecord {
        let event = TraceEvent::RaftLeader {
            server: node,
            range: range_of(n),
            term,
            last_index: 9,
        };
        by(node, event)
    }

    /// The voters of the thousand ranges, piece by piece, the leader first. Each node leads a hundred. Nodes 1 to 3
    /// hold the system ranges too, so each of them has one replica less than its three hundred: node 4, 5 or 6 has it.
    fn placed() -> Vec<Vec<u64>> {
        let node = |n: u64| n % ALL + 1;
        let of = |n: u64| vec![node(n), node(n + 1), node(n + 2)];
        let mut placed: Vec<Vec<u64>> = (0..PIECES).map(of).collect();
        for (n, from, to) in [(8, 1, 4), (9, 2, 5), (1, 3, 6)] {
            let voters: &mut Vec<u64> = &mut placed[n];
            let voter = voters.iter_mut().find(|voter| **voter == from);
            *voter.expect("a voter of it") = to;
        }
        placed
    }

    /// The trace of a run that ends as it should.
    fn right(placed: &[Vec<u64>]) -> Vec<TraceRecord> {
        let of = |(n, voters): (u64, &Vec<u64>)| {
            let made = voters.iter().map(|node| makes(*node, n, voters));
            let mut records: Vec<TraceRecord> = made.collect();
            records.push(leads(voters[0], n, 1));
            records
        };
        (0..).zip(placed).flat_map(of).collect()
    }

    /// What the clause "at rest" says of a run with this trace, on a schedule that is not uniform.
    fn said(records: Vec<TraceRecord>, completed: u64) -> Result<(), String> {
        let run = Thousand {
            seed: 0,
            uniform: false,
            parts: Vec::new(),
            quiet: (MADE, MADE + REST),
            refused: Refusals::new(),
            again: Again::new(),
            longest_half: Duration::ZERO,
            clients: ClientStats {
                completed,
                ..ClientStats::default()
            },
            records: records.into(),
            stopped: None,
        };
        run.at_rest()
    }

    /// What the driver reads off `records`, and whether it calls the cluster at rest.
    fn seen(records: &[TraceRecord]) -> (Option<String>, bool) {
        let mut view = View::new();
        for record in records {
            view.take(record);
        }
        (view.behind(), view.rests(MADE + REST))
    }

    /// A voter without a replica, or with one that has not come to its range's newest descriptor, is behind: the
    /// driver goes on, and a run that ends so is red. Seed 5 of the first ten was called at rest with such a voter,
    /// and its replica came by a snapshot in the quiet window.
    // D-284
    #[test]
    fn a_cluster_with_a_voter_that_is_behind_is_not_at_rest() {
        let placed = placed();
        let (n, voters) = (905, &placed[905]);
        let (late, right) = (voters[2], right(&placed));
        assert_eq!(seen(&right), (None, true));
        assert_eq!(said(right.clone(), 1), Ok(()));
        let named = |records: &[TraceRecord]| {
            let (behind, rests) = seen(records);
            let behind = behind.expect("a voter is behind");
            assert!(
                behind.starts_with(&format!("range {} is at", range_of(n))),
                "{behind}"
            );
            assert!(!rests, "{behind}");
            let said = said(records.to_vec(), 1);
            assert_eq!(said, Err(format!("a voter is behind: {behind}")));
        };
        let is_late = |record: &TraceRecord| {
            let made = matches!(record.event, TraceEvent::RangeCreated { range, .. } if range == range_of(n));
            made && record
                .node
                .is_some_and(|node| u64::from(node.get()) == late)
        };

        // It never had one, until a snapshot brings it.
        let mut records = right.clone();
        records.retain(|record| !is_late(record));
        assert_eq!(records.len() + 1, right.len());
        named(&records);
        records.push(makes(late, n, voters));
        assert_eq!(seen(&records), (None, true));

        // The other two have come to a newer descriptor, and it follows.
        let mut records = right.clone();
        records.extend(
            voters[..2]
                .iter()
                .map(|node| comes_to(*node, n, NEWEST + 1, voters)),
        );
        named(&records);
        records.push(comes_to(late, n, NEWEST + 1, voters));
        assert_eq!(seen(&records), (None, true));

        // It had one, and has lost it.
        let mut records = right.clone();
        records.push(removes(late, n));
        named(&records);

        // A node that is no voter is not waited for as one: it has nothing to come to.
        let other = (1..=ALL).find(|node| !voters.contains(node));
        let other = other.expect("ten nodes and three voters");
        let mut records = right;
        records.push(comes_to(other, n, NEWEST - 1, voters));
        assert_eq!(seen(&records).0, None);
    }

    /// The replica that a move left on a node that is no voter any more is waited for until the node has deleted it.
    /// On seed 12 the node asked after it in the first millisecond of the quiet window, and the leader that it asked
    /// sent its followers a second frame of heartbeats within a tick.
    // D-284
    #[test]
    fn a_cluster_with_a_replica_that_a_move_left_is_not_at_rest() {
        let placed = placed();
        let (n, voters) = (905, &placed[905]);
        let other = (1..=ALL).find(|node| !voters.contains(node));
        let other = other.expect("ten nodes and three voters");
        let mut records = right(&placed);
        records.push(comes_to(other, n, NEWEST - 1, voters));
        assert_eq!(seen(&records), (None, false));
        let said_of = said(records.clone(), 1).expect_err("a replica is left");
        let words = format!("a replica is left: range {} is on ", range_of(n));
        assert!(said_of.starts_with(&words), "{said_of}");
        assert!(
            said_of.ends_with(&format!("node {other} still has a replica")),
            "{said_of}"
        );
        records.push(removes(other, n));
        assert_eq!(seen(&records), (None, true));
        assert_eq!(said(records, 1), Ok(()));
    }

    /// A stream of a snapshot that goes puts the rest off, and so does a replica that is made late: it stands at its
    /// range's newest descriptor at once, and its leader may still have to bring it up. On seed 5 the window began
    /// 503 ms after such a replica was made, and 3 ms before the install. In the window each of the two is red.
    // D-284
    #[test]
    fn a_cluster_with_a_snapshot_under_way_is_not_at_rest() {
        let placed = placed();
        let (n, voters) = (905, &placed[905]);
        let (leader, late, right) = (voters[0], voters[2], right(&placed));
        let range = range_of(n);
        let installed = |taken| TraceEvent::RaftSnapshot {
            server: late,
            range,
            last_index: 9,
            last_term: 1,
            taken,
        };
        let moving = [
            by(
                leader,
                TraceEvent::RaftSnapshotStreams {
                    server: leader,
                    range,
                    to: late,
                    streams: 1,
                },
            ),
            by(
                leader,
                TraceEvent::RaftSnapshotResumed {
                    server: leader,
                    range,
                    to: late,
                    offset: 0,
                },
            ),
            by(
                late,
                TraceEvent::RaftSnapshotStartOver {
                    server: late,
                    range,
                    from: leader,
                    reason: StartOver::Cap,
                },
            ),
            by(
                late,
                TraceEvent::RaftSnapshotHeld {
                    server: late,
                    range,
                },
            ),
            by(late, installed(false)),
            makes(late, n, voters),
        ];
        // The first instants at which the driver may call it at rest: without `record`, and with it.
        let rests = |record: &TraceRecord| {
            let mut view = View::new();
            for record in &right {
                view.take(record);
            }
            let before = view.rests(MADE + REST);
            let mut record = record.clone();
            record.at = MADE + SLICE;
            view.take(&record);
            assert_eq!(view.behind(), None);
            let after = [Duration::ZERO, SLICE].map(|more| view.rests(MADE + REST + more));
            (before, after)
        };
        for record in &moving {
            assert_eq!(rests(record), (true, [false, true]), "{record:?}");
        }
        // The leader of a range that the clients write takes a snapshot of it for itself.
        let taken = by(late, installed(true));
        assert_eq!(rests(&taken), (true, [true, true]));

        let ends = |record: &TraceRecord| {
            let mut record = record.clone();
            record.at = MADE + SLICE;
            said([right.clone(), vec![record]].concat(), 1)
        };
        for record in &moving[4..] {
            let said = ends(record).expect_err("the window is not quiet");
            assert!(said.starts_with("not quiet: "), "{said}");
        }
        assert_eq!(ends(&taken), Ok(()));
    }

    /// The other clauses of "at rest", each asked of the right run in which one thing was changed.
    #[test]
    fn a_thousand_ranges_that_are_not_at_rest_are_seen() {
        let placed = placed();
        let right = right(&placed);
        let red = |records: Vec<TraceRecord>, completed, words: &str| {
            let said = said(records, completed).expect_err(words);
            assert!(said.contains(words), "{said}");
        };
        red(right.clone(), 0, "no client got anything done");

        let without = |n: u64| {
            let is_of = |record: &TraceRecord| match record.event {
                TraceEvent::RangeCreated { range, .. } | TraceEvent::RaftLeader { range, .. } => {
                    range == range_of(n)
                }
                _ => false,
            };
            let mut records = right.clone();
            records.retain(|record| !is_of(record));
            records
        };
        red(without(905), 1, "999 ranges, not 1000 of a piece");
        let mut records = without(905);
        let two = &placed[905][..2];
        records.extend(two.iter().map(|node| makes(*node, 905, two)));
        records.push(leads(two[0], 905, 1));
        red(records, 1, "range 907 on {");

        // Two hand-overs from one node to another leave it with two ranges fewer than that one has at least.
        let (from, to) = (placed[0][0], placed[0][1]);
        let both = |(_, voters): &(u64, &Vec<u64>)| voters[0] == from && voters.contains(&to);
        let handed: Vec<TraceRecord> = (0..)
            .zip(&placed)
            .filter(both)
            .take(2)
            .map(|(n, _)| leads(to, n, 2))
            .collect();
        assert_eq!(handed.len(), 2);
        red([right.clone(), handed].concat(), 1, "not even");

        let range = range_of(0);
        let in_the_window = [
            TraceEvent::RaftInboxDropped {
                server: 4,
                range,
                kind: "append-entries",
            },
            leads(placed[0][0], 0, 2).event,
            TraceEvent::LeaderTransferDecided {
                range,
                from,
                to,
                term: 1,
            },
            TraceEvent::RebalanceMove {
                range,
                from,
                to: 4,
                phase: RebalancePhase::Began,
            },
        ];
        for event in in_the_window {
            let mut record = by(4, event);
            record.at = MADE + SLICE;
            let mut records = right.clone();
            records.push(record);
            red(records, 1, "not quiet");
        }
    }
}

//! The Phase 2 sweep (SPEC.md §3, RAFT.md §2, §5): three servers running
//! `ananke_raft::node` and two clients, under drops, duplicates, reordering, clock
//! skew and drift, partitions, one-way blocks and crashes with the §1.3 disk model.
//! [`run`] draws a fault schedule from the seed, drives it, and returns a [`Report`]
//! whose [`check`](Report::check) states what the run must satisfy:
//!
//! - the four log invariants of Figure 3 and the three rule folds, from
//!   `ananke_raft::invariants`, over the trace;
//! - linearizability of the clients' history, by [`crate::lin`], which is what
//!   decides whether a read served by a lease was stale (RAFT.md §2, invariant 6);
//! - pre-vote's property: a server cut off from the others does not raise its term;
//! - on seeds scheduled uniformly, where a task cannot be starved: after the last
//!   fault heals a client write completes within [`LIVENESS_TIMEOUTS`] election
//!   timeouts; and a follower that hears from no current leader and grants no vote
//!   for [`TIMER_TIMEOUTS`] timeouts campaigns, the rule a server that resets its
//!   timer on any message breaks.
//!
//! Every server's clock is drawn per seed (RAFT.md §3): on half the seeds every
//! rate error is within a third of [`DRIFT_BOUND_PPM`], so the lease's assumption
//! holds. On the other half one server runs slow and two run fast, so the
//! assumption fails between every pair, and the guard must revoke or the checker
//! must see a stale read: on half of those the magnitudes are moderate, two
//! thousand to a hundred thousand parts per million, where the guard has to notice
//! movement the lease's margin still absorbs; on the rest they are severe, the slow
//! server at a quarter to two fifths of true rate and the fast ones fifteen to
//! thirty-five percent fast, where a lease the slow server measures by its own
//! clock outlives the fast followers' timers and a read it serves is stale. No real
//! clock does that; with a hundred-millisecond election timeout and a tick of
//! margin it is what the arithmetic needs, and the arithmetic is the same at any
//! scale. [`Report::drift_exceeded`] says which a seed was.
//!
//! A slow clock never leads on its own: its timer fires late in real time and the
//! fast servers win every election. So every schedule opens with two lease trials
//! ([`Trial`]), one after the other: an operator asks the leader to hand over to
//! the server with the slowest clock (leadership transfer, thesis §3.10), its
//! lease forms, and it is then cut off with a reading client while the others
//! elect and write. The adversary chose the clocks and chooses the operator's
//! request; correlating them is its privilege. Under the guard the slow leader
//! trusts no promise whose offset moved and serves by heartbeat round; without it
//! (`Variant::LeaseTrustsTheClock`) it serves a stale read. One trial's window is
//! a coin toss of the fault geometry; two per seed keep the variant's catch rate
//! from being one window's statistical noise.
//!
//! One fault is a driver rather than an outage: [`Fault::FigureEight`] opens the
//! §5.4.2 window at the default batch size (issue #22, D-031). A follower a new
//! leader must catch up in more than one AppendEntries only exists behind a
//! backlog of more than `max_batch` uncommitted entries, which client-paced
//! traffic never builds: the driver isolates a follower with a client, fires a
//! burst of puts at the leader without awaiting replies, crashes the leader with
//! the burst appended, and steers it back into the lead — a restart resets the
//! commit index, the third server's sends are blocked so only the restarted
//! leader can assemble a majority, and the isolated follower votes it in. The new
//! leader re-sends its backlog in batches, and one that counts older-term
//! replicas for commit (`Variant::CountOlderTermForCommit`) advances its commit
//! index onto an older term's entry at the first acknowledgement below its no-op,
//! which the commit-by-current-term fold reports.
//!
//! Every fault-model test runs a known-buggy variant beside the correct one
//! (CLAUDE.md): each [`Variant`](ananke_raft::core::Variant) of RAFT.md §5 that
//! this stage ships must be caught
//! by one of these checks on some seed, and the correct server must pass every seed.
//!
//! The disk honours `fsync` here (`p_durable = 1`): a disk that acknowledges a sync
//! it did not do loses persistent state, and Raft's safety argument assumes it is
//! persistent (D-026). Bit rot and torn writes stay on, and the engine's checksums
//! turn them into a refusal (`RaftRefused`) rather than a hole.
//!
//! Clients keep the history honest (RAFT.md §4, `ananke_raft::client`): a write
//! whose answer never comes is not resent, since the entry may yet commit; it is
//! abandoned as pending and the client continues as a new process. A get may be
//! retried, since a second read changes nothing.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::ops::ControlFlow;
use std::path::PathBuf;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::moirae::{Decoder, Export};
use ananke_env::sim::{RunHeader, Sim, SimConfig, TraceRecord};
use ananke_env::{
    ApplyEffect, ClientOp, ClientResult, Clock, Either, Environment, Instant, MessageId,
    MismatchAt, Network, NodeId, RangeState, Rng, Socket, TraceEvent, race,
};
use ananke_raft::apply::{Command, Outcome, SplitRefusal, user_key};
use ananke_raft::client::{Reply, Request, Response};
use ananke_raft::core::{RaftConfig, Variant, Variants};
use ananke_raft::message::{self, Frame, Message};
use ananke_raft::node::SINGLE_GROUP;
use ananke_raft::store::LOST_STATE;
use ananke_raft::{NodeConfig, ServerId, invariants, run as run_server};
use ananke_shard::client::{Cache, RangedRequest, RangedResponse};
use ananke_shard::descriptor::{FIRST_GENERATION, RangeDescriptor};
use ananke_shard::invariants::ClientRefreshes;
use ananke_shard::once;
use ananke_shard::range::RangeId;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::server::ServerConfig;
use ananke_shard::variant::NodeVariants;
use ananke_storage::EngineConfig;
use ananke_storage::engine::Variant as EngineVariant;
use bytes::Bytes;
use moirae_sched::Policy;

use crate::lin::{self, History};

pub mod judged;
pub use judged::Judged;

/// How many servers.
pub const SERVERS: u64 = 3;
/// How many clients, each on its own node.
pub const CLIENTS: u64 = 2;
/// How many keys the clients touch: few, so that reads and writes meet.
pub const KEYS: u64 = 2;
/// The minimum election timeout; the maximum is twice it (RAFT.md §1).
pub const ELECTION_MIN: Duration = Duration::from_millis(100);
/// One tick of the core: `ELECTION_MIN` over the core's minimum election ticks.
pub const TICK: Duration = Duration::from_millis(10);
/// How long a client waits for a get before abandoning it, across its tries.
pub const OP_TIMEOUT: Duration = Duration::from_millis(250);
/// How long a client waits on one server before trying another, for a get.
pub const TRY_TIMEOUT: Duration = Duration::from_millis(40);
/// How long a client waits for a write, which gets one try: a second copy would
/// be a second write, and a client that waits longer on a leader that has been
/// cut off writes nothing while the lease it should be testing is live.
pub const WRITE_TIMEOUT: Duration = Duration::from_millis(60);
/// The pause between a client's operations.
pub const OP_GAP: Duration = Duration::from_millis(5);
/// After the last heal, a client write must complete within this many maximum
/// election timeouts.
pub const LIVENESS_TIMEOUTS: u32 = 10;
/// A follower that hears from no current leader and grants no vote for this many
/// maximum election timeouts must have started an election.
pub const TIMER_TIMEOUTS: u32 = 2;
/// How long the timer check excuses a replica whose core its node holds to delete it, in
/// minimum election timeouts by the node's own clock. A leader checks its quorum once in such
/// a window. The deletion can wait behind other jobs of the node, so the hold is measured from its
/// turn, and the whole of it against [`INSTALL_HOLD_TIMEOUTS`] (D-247). A replica that is held for
/// longer than either has no excuse at all. D-166 says how the number was measured.
// D-166, D-247
pub const COLLECTION_HOLD_WINDOWS: u32 = 3;
/// How long a node may hold a replica's core for a live install of its range, in maximum election
/// timeouts by the node's own clock. A longer hold is a gap in the timer check, however it ends.
/// D-237 says what was measured: a hold lasts as long as the installs before it in the `snapshot`
/// task's queue and the disk under them, so this bound stands well above the timer check's own.
// D-237
pub const INSTALL_HOLD_TIMEOUTS: u32 = 10;
/// The bound on the rate at which two servers' clocks may drift apart, in parts per
/// million, that the lease assumes (RAFT.md §1).
pub const DRIFT_BOUND_PPM: u64 = 1_000;
/// Where each server keeps its store.
pub const DIR: &str = "/raft";
/// The slice of virtual time the run advances between looks at the trace.
pub const SLICE: Duration = Duration::from_millis(50);
/// How often, in slices, the safety folds run over the trace so far.
pub const CHECK_EVERY: u32 = 10;
/// The most trace records a run may produce before it is stopped as a runaway:
/// the correct server produces a few tens of thousands.
pub const TRACE_CAP: usize = 400_000;

/// This scenario's `snapshot_threshold`: the entries a log may outgrow its
/// prefix by before its replica compacts. 4 096 in the server's default
/// (`core.rs`); 12 here, so that compaction and the snapshot path are reached
/// inside a run.
// PROPOSED(D-078): the follower log bound is stated as a multiple of this.
pub const SNAPSHOT_THRESHOLD: u64 = 12;

/// The bound on the largest in-memory log of any follower replica, **in entries**
/// (Stage B's exit; Q39).
///
/// It is a number of entries and not a multiple of [`SNAPSHOT_THRESHOLD`], though
/// 768 is 64 × this scenario's threshold of 12 and that is how it was chosen. What
/// the bound measures is a follower's *apply lag* in entries, and the threshold
/// does not scale that lag: written as a product, raising the threshold for some
/// unrelated reason would silently double the bound while the measured maximum
/// barely moved. A threshold change has to be re-measured against this number
/// instead — which is the point (D-039). At the server's own 4 096 the same lag
/// would be a fraction of one threshold, so read as a production figure the
/// multiple is very conservative; SHARD.md's exit asks for it stated there, and
/// 64 × 4 096 is 262 144 entries, a bound nothing could trip.
///
/// Measured before it was asserted, on the correct system under this scenario's
/// client writes; D-078 records the sweep, the command and the machine. At a
/// thousand seeds the largest was **342 entries, 28.5 ×** the threshold, on server
/// 1 of seed 514, over a distribution whose bulk sits at 4 to 8 ×: 50 seeds of a
/// thousand reach 12 ×, 13 reach 16 ×, 8 reach 20 × and 1 reaches 28 ×. **64 ×**
/// leaves 2.25 × over that maximum.
///
/// The tail is **not** geometric, and the risk model this comment first carried —
/// ten thousand seeds reaching about 38 ×, passing 48 × one run in ten, 64 ×
/// about one run in 470 — was refuted by the nightly it was written beside: ten
/// thousand seeds reached 28 ×, on seed 514, the identical seed and the identical
/// maximum as one thousand. What can honestly be said is that neither tier has
/// come within 2 × of this bound.
///
/// It is not a vacuous bound, and it is not an unfalsifiable one. Under
/// [`ananke_raft::core::Variant::FollowerNeverCompacts`] — the server as it was
/// built before D-065 — the same sweep at the same tier reaches **878 entries,
/// 73 ×**, on seed 512, and would have kept growing with a longer run: a
/// follower's log had nothing to bound it at all (SHARD.md:339-340). That variant
/// is caught on 5 of the first thousand seeds, by this bound on all five, and
/// `a_replica_that_never_compacts_outgrows_the_follower_log_bound` pins seed 512
/// against it. A bound the correct system trips is a model error to take to the
/// owner, never a number to widen (D-030, D-039).
///
// PROPOSED(D-078): a follower compacts its log to its own applied index.
pub const FOLLOWER_LOG_BOUND: u64 = 768;

/// The maximum election timeout.
#[must_use]
pub fn election_max() -> Duration {
    ELECTION_MIN * 2
}

/// The address of server `id` (1-based).
#[must_use]
pub fn server_addr(id: u64) -> SocketAddr {
    SocketAddr::from(([10, 0, 0, u8::try_from(id).expect("small")], 7000))
}

/// The address of client `n` (1-based).
#[must_use]
pub fn client_addr(n: u64) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, u8::try_from(n).expect("small")], 7000))
}

/// The operator's address for its `n`th request (1-based): one socket per
/// request, so a second trial's transfer does not depend on the first socket's
/// fate.
#[must_use]
pub fn admin_addr(n: u64) -> SocketAddr {
    SocketAddr::from(([10, 0, 2, u8::try_from(n).expect("small")], 7000))
}

/// The burst client's address for the schedule's `n`th Figure 8 driver (1-based):
/// its own socket per driver, like the operator's per request.
#[must_use]
pub fn burst_addr(n: u64) -> SocketAddr {
    SocketAddr::from(([10, 0, 3, u8::try_from(n).expect("small")], 7000))
}

/// The filling client's address for the schedule's `n`th
/// [`Fault::RetakeUnderStream`] (1-based): its own socket per driver, like the
/// burst client's. (D-043).
#[must_use]
pub fn spread_addr(n: u64) -> SocketAddr {
    SocketAddr::from(([10, 0, 4, u8::try_from(n).expect("small")], 7000))
}

/// The server bound to `addr`, if it is a server's: [`server_addr`] read backwards.
///
/// The address alone says it, so it holds for as many servers as the run has. It counted to
/// [`SERVERS`] before D-166, and what reached node 4 or 5 of a run of five nodes was read by
/// no check. No client, operator or driver binds an address of this form.
// D-166
#[must_use]
pub fn server_of(addr: SocketAddr) -> Option<u64> {
    let SocketAddr::V4(v4) = addr else {
        return None;
    };
    let id = u64::from(v4.ip().octets()[3]);
    (id > 0 && server_addr(id) == addr).then_some(id)
}

/// A node id (1-based, like the trace) for server `id`: servers are added first.
pub(crate) fn node_of_server(id: u64) -> NodeId {
    NodeId::new(u32::try_from(id).expect("small"))
}

/// The system this scenario's arms are driven against (SHARD.md §12, Stage B's
/// first exit criterion).
///
/// Every arm below — the isolations, the one-way blocks, the crashes, the lease
/// trials, the Figure 8 driver, the crashes aimed at an install, an adoption and a
/// refusal — is written once and driven against whichever of these the run names.
/// What varies between them is small and is all here: how a server is spawned,
/// which ranges it holds, which range an arm aims at, who leads that range, and how
/// a client addresses it. Everything else — when an arm fires, what it waits for,
/// what it heals — is the same code, so the two clusters cannot drift apart
/// (PROPOSED D-082).
///
/// [`Cluster::OneGroup`] keeps Phase 2's unit and Phase 2's draws: a schedule drawn
/// for it draws from exactly the streams it drew from before this enum existed, in
/// exactly the order, so every seed pinned in `sim/tests/raft.rs` runs the run it
/// was pinned on. [`Cluster::Node`] is §4's node, and its schedule takes the range
/// each leader-relative arm aims at from a stream of its own (§11, env 8; D-031).
// PROPOSED(D-082): the arms are shared and the node is a second cluster of them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cluster {
    /// One server, one Raft group: [`ananke_raft::run`], the unit Phase 2 built
    /// and the one every pinned seed of this sweep was pinned against.
    OneGroup,
    /// The node of SHARD.md §4: [`ananke_shard::server::run`], four ranges on every
    /// node over one socket, one engine, one inbox and one ticker.
    Node,
}

/// The node cluster's `snapshot_threshold`: the one-group sweep's own, 12, and
/// `sim/install.rs`'s (D-083).
///
/// It was `1 << 30` from PROPOSED D-082 until this slice, and that number was an
/// absence rather than a setting: the `snapshot` task was not wired to the node's
/// host, so a small threshold would have produced a stream of takes nobody served
/// and followers behind a prefix nobody streamed, and the sweep asserted on every
/// seed that no action had been asked for. PROPOSED D-083 wired the task, and this
/// slice puts the four stream variants of §10 under these arms, which needs the
/// path *reached*: a leader asks for a take when its log has outgrown its compacted
/// prefix by the threshold, a follower asks for a record on the same condition
/// (D-078), and a leader asks for an install only for a follower whose `next` has
/// fallen at or below the compacted prefix. At 12 all three happen on every seed,
/// and the sweep asserts that rather than the absence it asserted before
/// (PROPOSED D-086).
// PROPOSED(D-086): the node reaches the stream path, and the absence becomes a reach.
pub const NODE_SNAPSHOT_THRESHOLD: u64 = 12;

/// The keys the node cluster's clients draw from: two per range, as the node
/// scenario's are ([`crate::ranges::KEYS`]), so a range's liveness is about a key
/// some client wrote and not about the one key the cluster has.
// PROPOSED(D-082): the arms are shared and the node is a second cluster of them.
pub const NODE_KEYS: u64 = 2 * crate::ranges::RANGES;

impl Cluster {
    /// Every range a node of this cluster hosts, the system ranges first: what the
    /// trace's oracle holds a replica event's range to, and what a coverage divides
    /// by. The arms and the keys draw from [`Cluster::ranges`], the user ranges,
    /// since no client writes a system range and no arm aims at one yet.
    // D-096: the bootstrap nodes host ranges 0 and 1 beside the user ranges.
    #[must_use]
    pub fn hosted(self) -> Vec<u64> {
        match self {
            Self::OneGroup => vec![SINGLE_GROUP],
            Self::Node => [crate::ranges::ROOT_RANGE, crate::ranges::META_RANGE]
                .into_iter()
                .chain(self.ranges())
                .collect(),
        }
    }

    /// The user ranges every server of this cluster holds, in id order.
    #[must_use]
    pub fn ranges(self) -> Vec<u64> {
        match self {
            Self::OneGroup => vec![SINGLE_GROUP],
            Self::Node => (crate::ranges::FIRST_RANGE
                ..crate::ranges::FIRST_RANGE + crate::ranges::RANGES)
                .collect(),
        }
    }

    /// How many keys a client draws from.
    #[must_use]
    pub fn keys(self) -> u64 {
        match self {
            Self::OneGroup => KEYS,
            Self::Node => NODE_KEYS,
        }
    }

    /// The map from a key to the range that serves it, which the write bound and
    /// the liveness check read per key (D-071).
    #[must_use]
    pub fn key_range(self) -> fn(&Bytes) -> u64 {
        match self {
            Self::OneGroup => range_of_key,
            Self::Node => node_range_of_key,
        }
    }

    /// What this cluster's clients draw their keys from: `k0` up to [`Cluster::keys`],
    /// routed by [`Cluster::key_range`] where the cache cannot say.
    // D-113: the client's keys and first cache are its scenario's.
    #[must_use]
    pub fn client_keys(self) -> ClientKeys {
        ClientKeys {
            count: self.keys(),
            name: plain_key,
            fallback: self.key_range(),
        }
    }

    /// The cache client `n` of this cluster starts with, on the node cluster, by
    /// thirds: [`stale_descriptor`] for the first client and every third after it —
    /// a client that knew the cluster before its ranges were fixed, so that every seed
    /// has requests refused at receipt and clients that converge through
    /// `RangeMismatch` alone (§3; D-097) — [`root_descriptor`] alone for the
    /// second and every third after it, a client that found the cluster through
    /// configuration and looks everything else up through ranges 0 and 1 (SHARD.md §2,
    /// §3; D-098), and the bootstrap descriptors of the configuration for the
    /// third (§2). The sweep's two clients are one of each of the first two kinds.
    /// Nothing on one group, which has no ranges to route among. A leader hint per
    /// range lives in it on both.
    // D-097: the node cluster's client routes by its cache, and every
    // other client starts stale.
    // D-098: every third client starts knowing range 0 alone.
    #[must_use]
    pub fn initial_cache(self, n: u64) -> Cache {
        match self {
            Self::OneGroup => Cache::new(),
            Self::Node if n % 3 == 1 => Cache::seeded(&[stale_descriptor()]),
            Self::Node if n % 3 == 2 => Cache::seeded(&[root_descriptor()]),
            Self::Node => Cache::seeded(&node_descriptors()),
        }
    }

    /// How likely a block is to rot on this cluster's disk.
    ///
    /// The one-group server's disk rots, and its engine's checksums turn a rotted
    /// table into a refusal the server survives by re-seeding. The node's does not.
    /// PROPOSED D-082 set that while Q15's whole-node refusal and re-seed were another
    /// slice's (PR #86), when a refusal stopped the node and took its four ranges with
    /// it; that slice is in the tree now (D-077), and a node whose store is refused
    /// re-seeds every replica it holds beside the refused directory and goes on. The
    /// rot stays off all the same, because turning it on redraws every schedule of
    /// this cluster — the file system's draws are the seed's — and with them every
    /// rate PROPOSED D-086, D-089 and D-091 measured; that is the owner's to take,
    /// with those rates re-measured. What this cluster sees instead is the refusal a
    /// crash can produce on its own, an engine a restart cannot open: #123's nightly
    /// reached one on 1 of 10 000 seeds (run 35949696476, on 677cad3) where the sweep
    /// asserted none. The sweep counts every one, prints its seed and its reason, and
    /// asserts of it what D-077 promises (`sim/tests/node.rs`), rather than asserting
    /// there are none.
    // PROPOSED(D-082): what the node cluster does not reach yet, asserted absent.
    // PROPOSED(D-086): the re-seed is in the tree; a refusal is counted and D-077's
    // fan-out asserted of it, and the rot stays off for the schedules' sake.
    #[must_use]
    pub fn bitrot(self) -> f64 {
        match self {
            Self::OneGroup => 0.02,
            Self::Node => 0.0,
        }
    }

    /// Spawns server `id` on its node, as a start or as a restart.
    pub(crate) fn spawn(
        self,
        sim: &Sim,
        id: u64,
        variants: Variants,
        node: NodeVariants,
        range: RangeVariants,
    ) {
        self.spawn_on(EngineVariant::Correct, sim, id, variants, node, range);
    }

    /// [`Cluster::spawn`], with the server's storage engine under `engine` ([`run_on_engine`]).
    // D-233
    fn spawn_on(
        self,
        engine: EngineVariant,
        sim: &Sim,
        id: u64,
        variants: Variants,
        node: NodeVariants,
        range: RangeVariants,
    ) {
        let env = sim.env(node_of_server(id));
        let inner = env.clone();
        match self {
            Self::OneGroup => {
                env.spawn("raft", async move {
                    let mut config = node_config(id, variants);
                    config.engine.variant = engine;
                    let _ = run_server(inner, config).await;
                });
            }
            Self::Node => {
                env.spawn("node", async move {
                    let mut config =
                        node_server_config(id, variants, node, range, NODE_SNAPSHOT_THRESHOLD);
                    config.engine.variant = engine;
                    let _ = ananke_shard::server::run(inner, config).await;
                });
            }
        }
    }

    /// What shows the packets of this cluster in an exported trace: the group's own frames and
    /// client packets, or the node's batch frames and ranged packets.
    // D-166: a node's packets showed as malformed.
    pub fn decoder(self) -> &'static Decoder {
        match self {
            Self::OneGroup => &message::studio,
            Self::Node => &ananke_shard::frame::studio,
        }
    }

    /// The request a client of this cluster puts on the wire for `range`.
    ///
    /// Crate-visible rather than private because `crate::membership` drives its own
    /// operator sockets against either cluster and encodes on them (PROPOSED D-084).
    pub(crate) fn encode(self, range: u64, generation: u64, request: Request) -> Bytes {
        match self {
            Self::OneGroup => request.encode(),
            Self::Node => RangedRequest {
                range: RangeId(range),
                generation,
                request,
            }
            .encode(),
        }
    }

    /// The request in a packet that a client of this cluster sent, if it is one: what
    /// [`Cluster::encode`] put in it.
    // D-222
    pub(crate) fn decode_request(self, bytes: Bytes) -> Option<Request> {
        match self {
            Self::OneGroup => Request::decode(bytes).ok(),
            Self::Node => RangedRequest::decode(bytes).ok().map(|r| r.request),
        }
    }

    /// The answer in a packet a client of this cluster received, if it is one.
    ///
    /// Crate-visible for the same reason as [`Cluster::encode`] (PROPOSED D-084).
    pub(crate) fn decode(self, bytes: Bytes) -> Option<Response> {
        self.decode_ranged(bytes).map(|(_, response)| response)
    }

    /// The answer in a packet a client of this cluster received, with the range it
    /// names: `RangedResponse::range` on a node, and nothing on one group, whose
    /// answers name no range. What a client matches a reply's range on (D-195, K1).
    // D-195: K1, a reply counts only if it names the send's range.
    pub(crate) fn decode_ranged(self, bytes: Bytes) -> Option<(Option<u64>, Response)> {
        match self {
            Self::OneGroup => Response::decode(bytes).ok().map(|r| (None, r)),
            Self::Node => RangedResponse::decode(bytes)
                .ok()
                .map(|r| (Some(r.range.get()), r.response)),
        }
    }
}

/// The node cluster's map from a key to its range: the scenario's fixed map
/// (SHARD.md, Stage B), which every client, driver and check reads.
///
/// A key is `k`, the number of the first key of its range's span, and whatever the
/// writer wants after it: the clients write `k0` to `k7`, two to a range, and the
/// Figure 8 driver's burst and the re-take driver's fill write keys of their arm's
/// own range — `k4b`, `k4f2.7` — which sort inside that range's span, so the map
/// and the spans `RangeCreated` names agree. A key the map does not know is the
/// first range's, so the map is total, as a routing table must be.
// PROPOSED(D-082): the arms are shared and the node is a second cluster of them.
#[must_use]
pub fn node_range_of_key(key: &Bytes) -> u64 {
    let digits = std::str::from_utf8(key)
        .ok()
        .and_then(|key| key.strip_prefix('k'))
        .map(|rest| {
            rest.split(|c: char| !c.is_ascii_digit())
                .next()
                .unwrap_or("")
        })
        .filter(|digits| !digits.is_empty())
        .and_then(|digits| digits.parse::<u64>().ok())
        .unwrap_or(0);
    crate::ranges::FIRST_RANGE + (digits / 2).min(crate::ranges::RANGES - 1)
}

/// What nodes with no replica of a range answered clients over `records` (SHARD.md §3;
/// D-195), from `RangeUnheldAnswered`: a count of its own, since `RangeMismatchSent`, and
/// every fold of it, counts replicas' refusals alone.
// D-195
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UnheldAnswers {
    /// `RangeMismatch` carrying no descriptor.
    pub empty: usize,
    /// `RangeMismatch` carrying descriptors of other ranges.
    pub carrying: usize,
    /// `NotLeader` with no leader: the range was being created on the node.
    pub creating: usize,
}

impl UnheldAnswers {
    /// Every answer of the three kinds.
    #[must_use]
    pub fn total(&self) -> usize {
        self.empty + self.carrying + self.creating
    }

    /// Adds `other`'s counts to these.
    pub fn add(&mut self, other: UnheldAnswers) {
        self.empty += other.empty;
        self.carrying += other.carrying;
        self.creating += other.creating;
    }
}

/// [`UnheldAnswers`] over `records`.
// D-195
#[must_use]
pub fn unheld_answers_of(records: &[TraceRecord]) -> UnheldAnswers {
    let mut out = UnheldAnswers::default();
    for record in records {
        if let TraceEvent::RangeUnheldAnswered {
            creating,
            descriptors,
            ..
        } = &record.event
        {
            if *creating {
                out.creating += 1;
            } else if descriptors.is_empty() {
                out.empty += 1;
            } else {
                out.carrying += 1;
            }
        }
    }
    out
}

/// One number a client sent an operation under, as [`writes_keep_their_seq`] reads it.
// D-195
#[derive(Default)]
struct SentUnder {
    /// The number its operation was invoked under.
    invoked: u64,
    /// The range its last send named.
    range: u64,
    /// The `ClientSend`s under it.
    sends: u64,
    /// The refusals from nodes with no replica its client counted under it.
    refusals: u64,
}

/// What [`writes_keep_their_seq`] holds a write to, from the first refusal from a node with
/// no replica its client counted.
// D-195
struct Held {
    /// The number and the range that refusal was for, which every later send carries.
    number: (u64, u64),
    /// Why the write sends nothing more, from the refusal that ended its sends on.
    ended: Option<String>,
}

/// D-195's K3 read off `records` (SHARD.md §3), for every write whose client counted a refusal
/// from a node with no replica: a `ClientMismatch` that carries no descriptor of the range its
/// last send under that number named.
/// - From the first such refusal on, every later `ClientSend` of the operation carries that
///   number and that range. The write never moves on under a fresh number, nor takes its number
///   to another range.
/// - At each such refusal, if some `ClientSend` of the number so far was not refused by such a
///   node, the write sends nothing more: no `ClientSend` of the operation follows. It also sends
///   nothing more once a replica has refused it after such a node had, since that replica's span
///   no longer holds the key and the number stays on the range.
///
/// A replica's `NotLeader` leaves no record of the client's, and K3 is not asked at it: a
/// write that follows one after such a refusal breaks nothing here. A get, which moves on
/// under a fresh number, is not read. [`RangeVariant::ClientRetriesRefuser`] breaks the first
/// clause and [`RangeVariant::ClientKeepsSeqPastPending`] the second.
///
/// # Errors
///
/// The first send that breaks it, with its client and operation.
// D-195
pub fn writes_keep_their_seq(records: &[TraceRecord]) -> Result<(), String> {
    // Whether each operation, by (client, the number it was invoked under), is a write.
    let mut writes: BTreeMap<(u64, u64), bool> = BTreeMap::new();
    // What was sent under each number, by (client, number).
    let mut sent: BTreeMap<(u64, u64), SentUnder> = BTreeMap::new();
    // What each write is held to, by (client, operation).
    let mut held: BTreeMap<(u64, u64), Held> = BTreeMap::new();
    for record in records {
        match &record.event {
            TraceEvent::ClientInvoke { client, seq, op } => {
                writes.insert((*client, *seq), op.is_write());
            }
            TraceEvent::ClientSend {
                client,
                seq,
                range,
                to,
                invoked,
                ..
            } => {
                if let Some(held) = held.get(&(*client, *invoked)) {
                    let (number, of) = held.number;
                    if (number, of) != (*seq, *range) {
                        return Err(format!(
                            "K3: client {client} sent write {invoked} to server {to} as {seq} \
                             under range {range}, after a node with no replica of range {of} \
                             refused it as {number}, where the write keeps its number and its \
                             range (SHARD.md §3; D-195)"
                        ));
                    }
                    if let Some(why) = &held.ended {
                        return Err(format!(
                            "K3: client {client} sent write {invoked} to server {to} as {seq} \
                             under range {range} after {why}, where the write sends nothing \
                             more (SHARD.md §3; D-195)"
                        ));
                    }
                }
                let under = sent.entry((*client, *seq)).or_default();
                under.invoked = *invoked;
                under.range = *range;
                under.sends += 1;
            }
            TraceEvent::ClientMismatch {
                client,
                seq,
                descriptors,
            } => {
                let Some(under) = sent.get_mut(&(*client, *seq)) else {
                    continue;
                };
                let write = (*client, under.invoked);
                if !writes.get(&write).copied().unwrap_or(false) {
                    continue;
                }
                let range = under.range;
                if descriptors.iter().any(|(of, ..)| *of == range) {
                    if let Some(held) = held.get_mut(&write) {
                        held.ended.get_or_insert_with(|| {
                            format!(
                                "a replica of range {range} refused it, after a node with no \
                                 replica of the range had"
                            )
                        });
                    }
                    continue;
                }
                under.refusals += 1;
                let (sends, refusals) = (under.sends, under.refusals);
                let held = held.entry(write).or_insert(Held {
                    number: (*seq, range),
                    ended: None,
                });
                if sends != refusals {
                    held.ended.get_or_insert_with(|| {
                        format!(
                            "a node with no replica of range {range} refused it when only \
                             {refusals} of its {sends} sends as {seq} had been refused by such \
                             nodes"
                        )
                    });
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// D-195's K4 read off `records` (SHARD.md §3): how many operations sent again to a server
/// that had refused them the send's range with no replica. Only a `NotLeader` hint naming
/// that server takes an operation back to it, and once in the operation: a second such send
/// is an error. A refusal is the last send's under the number its `ClientMismatch` names,
/// since such a refusal counts only from the send's target and for its range (K1), so this is
/// asked of the correct client alone.
///
/// # Errors
///
/// The second such send of one operation, with its client.
// D-195
pub fn sends_back_to_a_refuser(records: &[TraceRecord]) -> Result<usize, String> {
    // Each number's operation and its last send, by (client, number): the operation, the
    // server and the range.
    let mut sent: BTreeMap<(u64, u64), (u64, u64, u64)> = BTreeMap::new();
    // What refused each operation with no replica, by (client, operation): the servers with
    // the range each refused.
    let mut refused: BTreeMap<(u64, u64), BTreeSet<(u64, u64)>> = BTreeMap::new();
    // The operations that went back once, by (client, operation).
    let mut back: BTreeSet<(u64, u64)> = BTreeSet::new();
    for record in records {
        match &record.event {
            TraceEvent::ClientSend {
                client,
                seq,
                range,
                to,
                invoked,
                ..
            } => {
                let operation = (*client, *invoked);
                if refused
                    .get(&operation)
                    .is_some_and(|refused| refused.contains(&(*to, *range)))
                    && !back.insert(operation)
                {
                    return Err(format!(
                        "K4: client {client} sent operation {invoked} a second time to a server \
                         that had refused it the range with no replica, server {to} for range \
                         {range}, where a hint naming such a server is followed once in an \
                         operation (SHARD.md §3; D-195)"
                    ));
                }
                sent.insert((*client, *seq), (*invoked, *to, *range));
            }
            TraceEvent::ClientMismatch {
                client,
                seq,
                descriptors,
            } => {
                if let Some(&(invoked, to, range)) = sent.get(&(*client, *seq))
                    && !descriptors.iter().any(|(of, ..)| *of == range)
                {
                    refused
                        .entry((*client, invoked))
                        .or_default()
                        .insert((to, range));
                }
            }
            _ => {}
        }
    }
    Ok(back.len())
}

/// `RangeMismatchSent` over `records`, by where the server saw it (SHARD.md §3): replicas'
/// refusals, and none from a node with no replica (D-195).
// D-097
#[must_use]
pub fn mismatches_sent_of(records: &[TraceRecord]) -> BTreeMap<MismatchAt, usize> {
    let mut out = BTreeMap::new();
    for record in records {
        if let TraceEvent::RangeMismatchSent { at, .. } = &record.event {
            *out.entry(*at).or_default() += 1;
        }
    }
    out
}

/// The one descriptor a client that knew the cluster before its ranges were fixed
/// would hold: §2's "range 2, the rest of the keyspace" over the whole user keyspace
/// at generation 0, below every bootstrap descriptor, so that every `RangeMismatch`
/// it draws replaces it for the part the answer names (SHARD.md §3).
// D-097: a client that starts stale.
#[must_use]
pub fn root_descriptor() -> RangeDescriptor {
    let span = ananke_shard::system::root_span();
    RangeDescriptor {
        range: ananke_shard::system::ROOT_RANGE,
        start: span.start,
        end: span.end,
        generation: FIRST_GENERATION,
        voters: (1..=SERVERS).map(ServerId).collect(),
        state: RangeState::Live,
    }
}

/// `RaftRead` served by the root or the meta range over `records`: the lookups
/// (SHARD.md §1, §3; Q36).
// D-098
#[must_use]
pub fn lookups_served_of(records: &[TraceRecord]) -> usize {
    records
        .iter()
        .filter(|record| {
            matches!(
                &record.event,
                TraceEvent::RaftRead { range, .. }
                    if RangeId(*range).is_system()
            )
        })
        .count()
}

/// `MetaApplied` after the bootstrap over `records`: how many, and how many of them
/// won some sub-interval, which is what an update that changes something does
/// (SHARD.md §1).
// D-098
#[must_use]
pub fn meta_applies_of(records: &[TraceRecord]) -> (usize, usize) {
    let mut applies = 0;
    let mut took = 0;
    for record in records {
        if let TraceEvent::MetaApplied { index, descriptors } = &record.event
            && *index > 0
        {
            applies += 1;
            took += usize::from(descriptors.iter().any(|d| !d.won.is_empty()));
        }
    }
    (applies, took)
}

/// `RangeIdsLeased` over `records` by the first apply of each of range 0's indices:
/// the blocks granted (SHARD.md §5, Q17), and the nodes granted one.
// D-099
#[must_use]
pub fn ids_leased_of(records: &[TraceRecord]) -> (usize, BTreeSet<u64>) {
    let mut indices = BTreeSet::new();
    let mut nodes = BTreeSet::new();
    for record in records {
        if let TraceEvent::RangeIdsLeased { node, index, .. } = &record.event
            && indices.insert(*index)
        {
            nodes.insert(*node);
        }
    }
    (indices.len(), nodes)
}

/// The splits over `records` (SHARD.md §5; D-100), by the first `RangeSplit`
/// of each (parent, index): how many took effect, how many right halves were created
/// on some replica, how many right halves elected a leader, and how many writes were
/// applied through a right half.
// D-100
#[must_use]
pub fn splits_of(records: &[TraceRecord]) -> SplitCoverage {
    let mut seen: BTreeSet<(u64, u64)> = BTreeSet::new();
    let mut rights: BTreeSet<u64> = BTreeSet::new();
    let mut parents: BTreeSet<u64> = BTreeSet::new();
    let mut coverage = SplitCoverage::default();
    let mut restating = Restating::default();
    for record in records {
        restating.saw(record);
        match &record.event {
            TraceEvent::RangeSplit {
                range,
                right,
                index,
                ..
            } => {
                if seen.insert((*range, *index)) {
                    coverage.applied += 1;
                    rights.insert(*right);
                    parents.insert(*range);
                }
            }
            TraceEvent::RaftRecovered { range, .. } if rights.contains(range) => {
                coverage.right_reopened += 1;
            }
            TraceEvent::RaftSnapshot {
                range,
                taken: false,
                ..
            } if rights.contains(range) || parents.contains(range) => {
                coverage.halves_installed += 1;
                // PROPOSED(D-118): reopening a checkpoint restates its original `taken` flag.
                coverage.live_half_installs += usize::from(!restating.restated());
            }
            TraceEvent::RangeMismatchSent {
                range,
                at: MismatchAt::Apply,
                ..
            } if parents.contains(range) => {
                coverage.refused_at_apply += 1;
            }
            TraceEvent::RangeCreated {
                range,
                cause: ananke_env::RangeCause::Split,
                ..
            } => {
                if rights.contains(range) {
                    coverage.right_replicas += 1;
                }
            }
            TraceEvent::RaftLeader { range, .. } if rights.contains(range) => {
                coverage.right_leaders += 1;
            }
            TraceEvent::RaftApply {
                range,
                effect: ananke_env::ApplyEffect::Applied,
                key: Some(_),
                ..
            } if rights.contains(range) => {
                coverage.right_writes += 1;
            }
            _ => {}
        }
    }
    coverage
}

/// What a run's placeholders did (SHARD.md §5, Q22), over `records`: each made, traced
/// `RangeReplicaCreated`, and ended by its node's own creation of the range — at the
/// apply of the split that makes it, or at the install a stream to the placeholder
/// completed into — or by its node's crash, which forgets it; how often a placeholder's
/// install was refused because its span overlapped an initialised replica on the node
/// (`StartOver::Overlaps`, Q27); and how long each voter of a split's parent that was
/// installed the parent's snapshot at or past the split while it held no right half
/// waited for the right half to be created on it (#170).
// D-109
#[must_use]
pub fn placeholders_of(records: &[TraceRecord]) -> PlaceholderCoverage {
    let mut coverage = PlaceholderCoverage::default();
    let mut open: BTreeMap<(u64, u64), Instant> = BTreeMap::new();
    let mut held: BTreeSet<(u64, u64)> = BTreeSet::new();
    // (parent, index) → (right, the voters of the parent's configuration at it).
    let mut splits: BTreeMap<(u64, u64), (u64, Vec<u64>)> = BTreeMap::new();
    let mut waiting: BTreeMap<(u64, u64), Instant> = BTreeMap::new();
    // The replicas a node answers for as replicas: from its creation of the range to its
    // refusal or the range's removal there (D-109 §1.6).
    let mut created: BTreeSet<(u64, u64)> = BTreeSet::new();
    for (at, record) in records.iter().enumerate() {
        let node = record.node.map(|node| u64::from(node.get()));
        match &record.event {
            TraceEvent::RangeCreated { range, .. } => {
                if let Some(node) = node {
                    created.insert((node, *range));
                }
            }
            TraceEvent::RangeRemoved { range, .. }
            | TraceEvent::RaftReplicaRefused { range, .. } => {
                if let Some(node) = node {
                    created.remove(&(node, *range));
                }
            }
            TraceEvent::RaftRefused { .. } => {
                if let Some(node) = node {
                    created.retain(|(of, _)| *of != node);
                }
            }
            TraceEvent::MessageSent { payload, .. } => {
                if let Some(node) = node {
                    coverage.answered_for_a_replica += messages_of(payload)
                        .iter()
                        .filter(|(range, message)| {
                            created.contains(&(node, *range))
                                && matches!(
                                    message,
                                    Message::AppendEntriesResponse {
                                        hint: 1,
                                        echo: 0,
                                        incarnation: 0,
                                        refused: true,
                                        ..
                                    }
                                )
                        })
                        .count();
                }
            }
            _ => {}
        }
        match &record.event {
            TraceEvent::RangeReplicaCreated { range } => {
                coverage.made += 1;
                if let Some(node) = node {
                    open.entry((node, *range)).or_insert(record.at);
                }
            }
            TraceEvent::RangeCreated {
                range,
                cause,
                parent,
                floor_index,
                voters,
                ..
            } => {
                let Some(node) = node else { continue };
                held.insert((node, *range));
                if open.remove(&(node, *range)).is_some() {
                    match cause {
                        ananke_env::RangeCause::Snapshot => coverage.installed += 1,
                        _ => coverage.by_split += 1,
                    }
                }
                if *cause == ananke_env::RangeCause::Split
                    && let Some(parent) = parent
                {
                    splits
                        .entry((*parent, *floor_index))
                        .or_insert_with(|| (*range, voters.clone()));
                }
                if let Some(since) = waiting.remove(&(node, *range)) {
                    coverage
                        .installed_voters_waited
                        .push(record.at.duration_since(since));
                }
            }
            TraceEvent::RangeRemoved { range, .. } => {
                if let Some(node) = node {
                    held.remove(&(node, *range));
                }
            }
            TraceEvent::NodeCrashed { node: crashed } => {
                let crashed = u64::from(crashed.get());
                let before = open.len();
                open.retain(|(of, _), _| *of != crashed);
                coverage.forgotten += before - open.len();
            }
            TraceEvent::RaftRefused { .. } => {
                if let Some(node) = node {
                    held.retain(|(of, _)| *of != node);
                }
            }
            TraceEvent::RaftSnapshotStartOver {
                reason: ananke_env::StartOver::Overlaps,
                ..
            } => coverage.refused_for_overlap += 1,
            // A live install of a split's parent, at or past the split, onto a voter
            // there that holds no right half: the replica `RaftSnapshotState` and
            // `RaftSnapshot` trace at one instant at a live install's switch (D-091).
            TraceEvent::RaftSnapshot {
                server,
                range,
                last_index,
                last_term,
                taken: false,
            } if at > 0
                && matches!(
                    &records[at - 1].event,
                    TraceEvent::RaftSnapshotState { server: s, range: g, last_index: i, last_term: t, .. }
                        if (s, g, i, t) == (server, range, last_index, last_term)
                ) =>
            {
                let Some(node) = node else { continue };
                for ((parent, index), (right, voters)) in &splits {
                    if parent == range
                        && last_index >= index
                        && voters.contains(server)
                        && !held.contains(&(node, *right))
                    {
                        waiting.entry((node, *right)).or_insert(record.at);
                    }
                }
            }
            _ => {}
        }
    }
    coverage.open_at_end = open.len();
    coverage.installed_voters_never = waiting.len();
    coverage
}

/// What [`placeholders_of`] counts.
// D-109
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PlaceholderCoverage {
    /// Placeholders made.
    pub made: usize,
    /// Of those, ended by the node's apply of the split that makes their range.
    pub by_split: usize,
    /// Of those, ended by an install into the placeholder, which created the replica.
    pub installed: usize,
    /// Of those, forgotten by their node's crash.
    pub forgotten: usize,
    /// Still placeholders when the run ended.
    pub open_at_end: usize,
    /// Placeholders' installs refused because the snapshot's span overlapped an
    /// initialised replica on the node.
    pub refused_for_overlap: usize,
    /// How long each voter of a split's parent installed the parent's snapshot at or
    /// past the split, holding no right half, waited for its right half (#170).
    pub installed_voters_waited: Vec<Duration>,
    /// Such voters still without their right half when the run ended.
    pub installed_voters_never: usize,
    /// Placeholder answers sent for a replica that exists: an `AppendEntriesResponse`
    /// refused with a hint of 1, an echo of zero and store incarnation 0, sent by a node
    /// for a range it has traced the creation of and has not been refused or removed
    /// from since (SHARD.md §5: the placeholder becomes a replica at its install).
    pub answered_for_a_replica: usize,
}

/// The candidate bound on how long an installed voter waits for its right half (PROPOSED
/// D-141, the owner's reading R of D-107): from its install's switch to its node's creation
/// of R. **Measured and printed, and not asserted by any test until the owner rules on it**
/// (D-141's question). Read off the correct system by the repo's rule for such a bound,
/// twice the worst measured (D-076's `READS_OUTSTANDING`), rounded up to the millisecond
/// this constant is written in. The worst is the sharded sweep's at ten thousand seeds,
/// 2.816 s (2.815 544 043 s: seed 3378, node 3, right half 36, a crash inside the wait),
/// over 8 577 installed voters given their right half by its creation on seeds 0 to 9 999
/// on 8760c49 with reading R; twice it is 5.631 088 s. The correct system fails it there:
/// 189 installed voters on 117 of those seeds never get theirs, each a right half that
/// elects no leader after the install, #220's wedge, and on 58 of them in a form #220's
/// exception does not cover (a third voter quarantined, D-130). The two sweeps print, at
/// every tier, on how many seeds a voter is late against it ([`right_half_late`]).
// PROPOSED(D-141)
pub const RIGHT_HALF_ARRIVAL: Duration = Duration::from_millis(5_632);

/// The first installed voter of `voters` whose right half was not created on it within
/// `bound` of its install's switch, in words: one whose node created R, restated it with
/// no creation traced (a crash having cut R's creation from the trace) or was refused
/// after the bound ran out, or that was still waiting when the run ended, at `ended`, past
/// it. `None` where every one was given R in time, was refused first, or is not yet due.
/// A measurement the sweeps print against [`RIGHT_HALF_ARRIVAL`], **not asserted** until
/// the owner rules (PROPOSED D-141).
// PROPOSED(D-141)
#[must_use]
pub fn right_half_late(
    voters: &[ananke_shard::invariants::InstalledVoter],
    ended: Instant,
    bound: Duration,
) -> Option<String> {
    use ananke_shard::invariants::WaitEnded;
    voters.iter().find_map(|voter| {
        let due = voter.since + bound;
        let what = match voter.ended {
            Some((at, _)) if at <= due => return None,
            None if ended <= due => return None,
            Some((at, WaitEnded::Created)) => format!("it was created at {at:?}"),
            Some((at, WaitEnded::Restated)) => {
                format!("its restatement at {at:?} held it, with no creation of it traced")
            }
            Some((at, WaitEnded::Refused)) => format!("its store was refused at {at:?}"),
            None => format!("none was when the run ended at {ended:?}"),
        };
        Some(format!(
            "right half's arrival: node {} is a voter of range {}'s configuration at its split \
             at index {}, an install put its replica of range {} at index {} at {:?}, and no \
             replica of the right half {} was created on it within {bound:?}: {what} (SHARD.md \
             §8, check 8; PROPOSED D-141)",
            voter.node,
            voter.parent,
            voter.index,
            voter.parent,
            voter.installed_at,
            voter.since,
            voter.right,
        ))
    })
}

/// What [`splits_of`] counts.
// D-100
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SplitCoverage {
    /// Splits that took effect, by first apply.
    pub applied: usize,
    /// Replicas of right halves created by a split's apply.
    pub right_replicas: usize,
    /// Terms a right half elected a leader in.
    pub right_leaders: usize,
    /// Keyed writes applied through a right half.
    pub right_writes: usize,
    /// Restatements of a right half: a restart that reopened it from its keys
    /// (SHARD.md §5).
    pub right_reopened: usize,
    /// Snapshots traced as installed onto a half after its split — a parent after it
    /// split, or a right half: every `RaftSnapshot { taken: false }` of one. A live
    /// install replaces the half's span and no key of the other's. A restart's
    /// restatement of an install, or of a follower's compaction (D-078), says
    /// `taken: false` too and is counted with them; a restated take says
    /// `taken: true` and is not.
    // PROPOSED(D-118): the restatement restates each record's `taken`, so a restated
    // take is no longer counted here.
    pub halves_installed: usize,
    /// Live snapshot installs on either half after the split, excluding the
    /// snapshot record emitted when a replica reopens its log.
    pub live_half_installs: usize,
    /// Writes refused at apply on a parent after its split: proposed under the
    /// parent's old span and appended above the split's index (SHARD.md §3, §5).
    pub refused_at_apply: usize,
}

/// Range 0's descriptor as configuration fixes it (SHARD.md §2): what a client that
/// found the cluster through configuration alone starts with.
// D-098
#[must_use]
pub fn stale_descriptor() -> RangeDescriptor {
    let ranges = crate::ranges::ranges();
    let first = ranges.first().expect("a range").span();
    let last = ranges.last().expect("a range").span();
    RangeDescriptor {
        range: RangeId(crate::ranges::FIRST_RANGE),
        start: first.start,
        end: last.end,
        generation: 0,
        voters: (1..=SERVERS).map(ServerId).collect(),
        state: RangeState::Live,
    }
}

/// The descriptors the node cluster's bootstrap writes for its user ranges (SHARD.md
/// §2): every configured range at the first generation with the bootstrap nodes as
/// voters, which is what a client of the cluster starts its cache with.
// D-097
#[must_use]
pub fn node_descriptors() -> Vec<RangeDescriptor> {
    crate::ranges::ranges()
        .iter()
        .map(|range| {
            let span = range.span();
            RangeDescriptor {
                range: range.id,
                start: span.start,
                end: span.end,
                generation: FIRST_GENERATION,
                voters: (1..=SERVERS).map(ServerId).collect(),
                state: RangeState::Live,
            }
        })
        .collect()
}

/// The first key of range index `pick`'s span: what a driver aimed at that range
/// prefixes its keys with, so that they sort inside the span (`node_range_of_key`).
fn node_key_prefix(pick: u64) -> String {
    format!("k{}", pick * 2)
}

/// One fault of a schedule. Every fault heals before the next starts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Fault {
    /// A symmetric partition: `server` and client `client` on one side, everyone
    /// else on the other.
    Isolate {
        /// The server cut off.
        server: u64,
        /// The client on its side (1-based).
        client: u64,
        /// How long.
        for_: Duration,
    },
    /// The leader in force isolated with client 1, the others and client 2 on the
    /// other side.
    IsolateLeader {
        /// How long.
        for_: Duration,
    },
    /// One direction of one link between servers blocked.
    OneWay {
        /// Messages from this server...
        from: u64,
        /// ...to this one are dropped.
        to: u64,
        /// How long.
        for_: Duration,
    },
    /// A server crashes and restarts after `down`.
    Crash {
        /// Which.
        server: u64,
        /// How long it stays down.
        down: Duration,
    },
    /// The leader in force crashes and restarts after `down`.
    CrashLeader {
        /// How long it stays down.
        down: Duration,
    },
    /// The rule-5 scenario (RAFT.md §5): the links towards `server`, a follower,
    /// are blocked for `one_way` while its own messages still arrive, so it hears
    /// nothing, times out, and pre-votes into the majority every timeout, each
    /// request declined; `crash_after` into that, the leader crashes for `down`. A
    /// follower that resets its timer on the declined requests does not campaign
    /// while the leader is down. Under check quorum a deposed leader stops its
    /// stale heartbeats within an election timeout, so this is the stale sender
    /// that lasts (D-028).
    StaleSender {
        /// The follower cut off from receiving; the leader's neighbour if it leads.
        server: u64,
        /// How long the links towards it stay blocked.
        one_way: Duration,
        /// When the leader crashes, into the block.
        crash_after: Duration,
        /// How long it stays down.
        down: Duration,
    },
    /// The Figure 8 driver (issue #22, D-031): the §5.4.2 window at the default
    /// batch size, which needs a new leader re-sending more uncommitted older-term
    /// entries than one AppendEntries carries. `follower` is isolated with
    /// `client` while the majority commits; a burst of puts is fired at the
    /// leader without awaiting replies, so its log runs far ahead of the isolated
    /// follower; the leader crashes with the burst appended and restarts with its
    /// commit index reset, since the commit index is not persisted; the third
    /// server's sends are blocked so neither it nor the isolated follower can
    /// assemble a majority, and the restarted leader, holding the longest log,
    /// campaigns and wins with the isolated follower's vote. It then re-sends its
    /// backlog in batches of `max_batch`, and a leader that counts older-term
    /// replicas for commit advances onto an older term's entry at the first
    /// acknowledgement below its no-op, which commit-by-current-term reports.
    FigureEight {
        /// The follower cut off with `client`; the leader's neighbour if it leads.
        follower: u64,
        /// The client on its side (1-based).
        client: u64,
        /// How long the isolation runs before the burst: the majority commits
        /// ahead of the isolated follower.
        settle: Duration,
        /// How many puts the burst fires: drawn so the appended backlog exceeds
        /// `max_batch` with margin.
        burst: u64,
        /// How long after the burst starts the leader crashes: time to append
        /// most of it, one synced batch per entry.
        crash_after: Duration,
        /// How long the crashed leader stays down.
        down: Duration,
        /// How long the third server's sends stay blocked past the restart: time
        /// for the old leader to campaign and re-send its backlog.
        steer: Duration,
    },
    /// A split of the range the arm aims at, asked by an admin of its leader at its
    /// middle key (SHARD.md §5, Q18; D-100): drawn on the node cluster only,
    /// where a range can split, and followed by `settle` for the right half to elect
    /// and the clients to find it. The admin follows `NotLeader` for a round of the
    /// servers and records the answer — done, or refused with its reason — for the
    /// report; a split that lands is what the checks fold, and one refused is coverage.
    Split {
        /// How long the run waits after the ask.
        settle: Duration,
    },
    /// §10's shape for `IdBlockResumed` (SHARD.md §5, Q17; D-100): the node
    /// that proposed the last split done is crashed, restarted after `down`, handed
    /// the lead of a range the split did not cut (`Command::Transfer`, thesis §3.10)
    /// and asked, alone, to split it, then `settle` follows. A correct node's new run
    /// draws a fresh block for the second split; the variant resumes its record's
    /// block from the first id, the one the first split took, and check 18 sees the
    /// right half named before. Drawn after the split. If no split is done by then, the
    /// arm is a wait of `settle` and nothing else: it asks nothing of the cluster, so it
    /// leaves the run's `last_heal` where the arm before it left it — which is that arm's
    /// end, a heal or not — and no gap follows it (D-120).
    // D-120: with no split done the arm is its settle alone.
    SplitFromRestarted {
        /// How long the proposer stays down.
        down: Duration,
        /// How long the run waits after the ask.
        settle: Duration,
    },
    /// A crash aimed at the middle of a snapshot install (RAFT.md §5, stage E).
    /// First `server` is isolated for `isolate`, long enough to fall behind the
    /// snapshot threshold and go quiet past the designation, so the leader
    /// compacts and feeds it the snapshot on heal; then the run advances in
    /// small slices until the stream's final chunk is delivered to it, waits
    /// `grace` for the receiver's repair to be in flight, and crashes it for
    /// `down`. The correct install has no window here — its staging directory is
    /// not a store until the repair is durable and `CURRENT` is written last —
    /// while `Variant::SnapshotWithoutCurrentLast` comes back on the leader's
    /// identity, which state machine safety reports. If no final chunk lands
    /// within [`INSTALL_WAIT_BUDGET`], the crash never fires and the fault was
    /// an isolation. Drawn from its own `moirae_sched` stream
    /// ("snapshot-crash"), never lengthening the shared schedule stream (D-031).
    CrashInstalling {
        /// The follower isolated and then crashed mid-install; the leader's
        /// neighbour if it leads when the fault starts.
        server: u64,
        /// How long it is cut off first, to fall behind the threshold.
        isolate: Duration,
        /// How long after the final chunk's delivery the crash lands.
        grace: Duration,
        /// How long the receiver stays down.
        down: Duration,
    },
    /// A crash aimed at the adoption of a completed install (D-041).
    /// The same setup as [`Fault::CrashInstalling`] — `server` isolated for
    /// `isolate` so the leader feeds it a snapshot on heal — but the run then
    /// waits for the receiver to trace the install complete (`RaftSnapshot {
    /// taken: false }`, after which its next incarnation adopts the staged store
    /// at its start), watches the receiver's store directory on the durable disk
    /// and crashes it the moment the adoption's first change to that directory
    /// is durable: the old store's files all gone, or a file not there before
    /// synced in, whichever the adoption does first. The receiver is down for
    /// `down`, restarts into the adoption the crash interrupted, and is crashed
    /// the same way again, `crashes` times in all, the way a machine that
    /// reboots into the same work is; a restart whose adoption makes no durable
    /// change within [`ADOPTION_WAIT_BUDGET`] is crashed at the budget's end.
    /// The crash-safe adoption copies and syncs before it touches the old store,
    /// so its first durable change is a copy synced in with the old store whole,
    /// and every crash here re-runs the adoption on the same staged bytes;
    /// `Variant::AdoptionAsBuilt` deletes the old store first, so its first
    /// durable change is the old store gone with the copies' entries not yet
    /// synced, and a crash there whose bit rot lands on the staging `CURRENT` —
    /// one block, two per cent per crash — restarts the server on a fresh store,
    /// which committed-entries-stay reports (the nightly's seed 6325). `crashes`
    /// is that many rolls of the rot's dice. If no install completes within
    /// [`INSTALL_WAIT_BUDGET`], no crash fires and the fault was an isolation.
    /// Drawn from its own `moirae_sched` stream ("adoption-crash"), never
    /// lengthening the shared schedule stream or the install crash's (D-031),
    /// and drawn on one seed in [`ADOPTION_STORM_IN`] rather than on every
    /// schedule: the storm is the most expensive fault the sweep carries and the
    /// share is what keeps `scripts/premerge.sh` inside its quarter of an hour.
    CrashAdopting {
        /// The follower isolated and then crashed mid-adoption; the leader's
        /// neighbour if it leads when the fault starts.
        server: u64,
        /// How long it is cut off first, to fall behind the threshold.
        isolate: Duration,
        /// How long the receiver stays down after each crash.
        down: Duration,
        /// How many times it is crashed.
        crashes: u64,
    },
    /// A crash storm aimed at the window a refusal has to be laundered in
    /// (D-044). Each round waits for `server` to rotate a memtable it
    /// has not finished flushing and crashes it there: until that flush switches
    /// `CURRENT`, the manifest in force is the older one, so the log tail is two
    /// memtables and the open after the crash replays enough to fill a memtable
    /// and rotate it again. When that open is also refused for lost state — the
    /// same crash's bit rot landing in a table the manifest lists — the engine
    /// as built flushes what it replayed and writes over the loss, and the crash
    /// after *that* is the one that matters.
    ///
    /// Both halves are needed, and the second follows from the first. The
    /// engine as built launders a refusal away only if the memtable its recovery
    /// replayed is over the threshold and is flushed: a table, a manifest
    /// without the dropped one, `CURRENT` switched to it, and the log segments
    /// that held the lost records deleted. A crash at an ordinary moment leaves
    /// a tail of *one* memtable, which replays into a memtable that never
    /// rotates and is never flushed, so nothing is written over the loss and the
    /// store stays visibly damaged: over a hundred release seeds the sweep's
    /// sixty-odd refusals laundered nothing at all, and the aim is what makes
    /// the replay big enough. At the sweep's write rate a server fills a
    /// sixteen-kilobyte memtable about every two seconds and takes some fifteen
    /// milliseconds to flush it, so the window is a hundredth of the time and no
    /// crash at a moment of its own choosing finds it. Once the loss is
    /// laundered the store is self-consistent, and the next crash and restart
    /// opens it clean — no refusal, no install — so a voter with a hole in its
    /// state machine rejoins and pre-votes, which state machine safety reports
    /// at the restatement whose log cannot account for the applied index it
    /// recovered (the thousand-seed premerge, seed 687).
    ///
    /// With the fix there is nothing to aim at: the refused engine is quiesced
    /// before it can flush, and the store's marker says it lost state, so every
    /// restart is refused again until an install replaces the store. A victim
    /// already sitting refused when a round comes is crashed after `grace`
    /// instead, without waiting for a flush it will never make. If no flush
    /// begins within [`FLUSH_WAIT_BUDGET`] the round crashes at the budget's
    /// end anyway, which is a crash at an ordinary moment, the sweep's usual
    /// kind. Drawn from its own `moirae_sched` stream ("refusal-crash"), never
    /// lengthening the shared schedule stream or the other crashes' (D-031).
    CrashRefused {
        /// The server crashed and restarted; the leader's neighbour if it leads
        /// when the fault starts.
        server: u64,
        /// How long the victim stays down after each crash.
        down: Duration,
        /// How long after a refusal the crash lands: time enough for the engine
        /// as built to finish flushing what the recovery replayed, which takes
        /// some fifteen milliseconds at the sweep's disk latencies.
        grace: Duration,
        /// How many times it is crashed.
        crashes: u64,
    },
    /// The shape D-043 named and left to the sweep's owner: a leader
    /// re-taking a snapshot while a stream to a designated follower is in
    /// flight, with a second designated follower behind it.
    ///
    /// Three steps. First `follower` is isolated for `isolate`, long enough to
    /// fall behind the snapshot threshold and go quiet past the designation, as
    /// [`Fault::CrashInstalling`] does, so a stream follows the heal; the run
    /// then advances in small slices until that stream opens
    /// ([`TraceEvent::RaftSnapshotStreams`]), or [`STREAM_WAIT_BUDGET`] runs
    /// out, in which case the fault was an isolation and nothing else. Second,
    /// the leader's *other* follower is cut off for `freeze`. The leader keeps
    /// its quorum — the follower it is feeding answers every heartbeat, so
    /// check quorum is satisfied — but it has nobody left to count: the fed
    /// follower's match is far behind and the cut-off one is unreachable, so
    /// nothing commits and the leader's applied index stands still at the index
    /// it last took. That is the whole trick. A take goes at the applied index,
    /// so while it stands still every take the leader is asked for is a take at
    /// the index the running stream is reading, which as built means the one
    /// directory that stream has open: `snapshot::take` sweeps it and writes it
    /// again, the sender's file list is stale, the stream restarts from offset
    /// 0, and a stream that restarts twice is given up with `retake`, which
    /// clears the leader's checkpoint and asks for the take that scrambles the
    /// next one. The correct server takes into a new numbered version and the
    /// stream reads the version it pinned untouched (D-043). Third,
    /// the cut-off follower heals having itself fallen behind and gone quiet, so
    /// it too is designated: as built it waits in the backlog behind a stream
    /// that never ends and is fed nothing, while the correct server streams to
    /// both at once. With neither follower countable the commit index does not
    /// move again, and the liveness check reports it `hold` and the gap and the
    /// settle later — which is seed 5909's wedge, assembled rather than waited
    /// for. Drawn from its own `moirae_sched` stream ("retake-stream"), never
    /// lengthening the shared schedule stream or any other arm's (D-031).
    /// (D-043).
    RetakeUnderStream {
        /// The follower isolated and then fed the snapshot; the leader's
        /// neighbour if it leads when the fault starts.
        follower: u64,
        /// How many filling puts open the fault, each on its own key and
        /// four hundred bytes long: the state machine, and with it the
        /// checkpoint, has to be worth streaming before any of this is aimable.
        fill: u64,
        /// How long the filling puts are given to commit and reach the disk
        /// before the isolation begins.
        settle: Duration,
        /// How long it is cut off first, to fall behind the threshold.
        isolate: Duration,
        /// How long the leader's other follower is cut off once the stream is
        /// in flight: the window in which the leader commits nothing, its
        /// applied index stands still, and every take it is asked for lands at
        /// the index the stream is reading.
        freeze: Duration,
        /// The quiet after that follower heals, with both designated.
        hold: Duration,
    },
    /// Issue #32's shape, aimed rather than waited for (D-050): a message that
    /// raises a server's term delivered before an isolation begins and taken by a
    /// step inside it, because the server's `raft` task was still awaiting a
    /// persist when the message arrived. Each of `tries` rounds asks the leader in
    /// force to hand over to the follower after it (leadership transfer, thesis
    /// §3.10), whose campaign sends the third server a RequestVote of a higher
    /// term; the run advances in slices of [`TERM_RAISE_STEP`] until a message from
    /// a server carrying a term above the third server's last traced term is
    /// delivered to it, or [`TERM_RAISE_WAIT_BUDGET`] runs out, and cuts that server
    /// off alone at the slice's end for `isolate`, then leaves `quiet` before the
    /// next round. A slice ends with nothing runnable, so a `raft` task that was idle
    /// has already taken the message, before the isolation, and one that was busy
    /// takes it inside the window: the shape. Never drawn by [`Schedule::draw`], so
    /// no sweep schedule moves; the directed scenario
    /// [`Schedule::term_raise_behind_a_step`] is its one user.
    // PROPOSED(D-050): a term's record carries when the message its step took was
    // received.
    IsolateOnTermRaise {
        /// How many rounds.
        tries: u64,
        /// How long each isolation lasts.
        isolate: Duration,
        /// The quiet after each round.
        quiet: Duration,
    },
}

/// The slice [`Fault::IsolateOnTermRaise`] advances in while it waits for a
/// term-raising delivery: a tenth of the sweep disk's fastest operation, so an
/// isolation begins well inside any persist that was running at the delivery.
/// (D-050).
pub const TERM_RAISE_STEP: Duration = Duration::from_micros(10);

/// The longest a [`Fault::IsolateOnTermRaise`] round waits for a term-raising
/// delivery after asking for the transfer. A transfer's campaign reaches the
/// other follower within a few network delays. (D-050).
pub const TERM_RAISE_WAIT_BUDGET: Duration = Duration::from_millis(300);

/// The first sequence number and admin socket a [`Fault::IsolateOnTermRaise`]
/// round's transfer request uses, past the lease trials' two. (D-050).
const TERM_RAISE_ADMIN: u64 = 3;

/// The longest a [`Fault::CrashInstalling`] waits for an install to stream
/// before giving up and doing nothing.
pub const INSTALL_WAIT_BUDGET: Duration = Duration::from_millis(4000);

/// The longest a [`Fault::RetakeUnderStream`] waits, after healing the follower
/// it cut off, for a stream to that follower to open before giving up and
/// leaving the fault an isolation. A designation costs two minimum election
/// timeouts of quiet and the stream opens on the next heartbeat after the heal,
/// so a stream that is coming has come well inside this; the budget is shorter
/// than [`INSTALL_WAIT_BUDGET`] because it waits for the stream's *opening*, not
/// for a chunk of it to land. (D-043).
pub const STREAM_WAIT_BUDGET: Duration = Duration::from_millis(2500);

/// One seed in this many draws a [`Fault::RetakeUnderStream`], from the fault's
/// own `moirae_sched` stream ("retake-stream"). The arm costs a seed its
/// isolation, the wait for the stream, the freeze and the hold — some two
/// seconds of virtual time — which is why it is not on every schedule; a quarter
/// of the seeds is what the catch rate at the hundred-seed tier needs and what
/// `scripts/premerge.sh`'s quarter of an hour affords beside the adoption
/// storm's own quarter. (D-043).
pub const RETAKE_STREAM_IN: u64 = 4;

/// The longest a [`Fault::CrashRefused`] waits for its victim to begin flushing
/// a memtable before crashing it anyway. A server fills a sixteen-kilobyte
/// memtable about every two seconds at the sweep's write rate. (D-044).
pub const FLUSH_WAIT_BUDGET: Duration = Duration::from_millis(2500);

/// One seed in this many draws a [`Fault::CrashAdopting`] storm, from the
/// fault's own `moirae_sched` stream ("adoption-crash"). D-041 appended the
/// storm to every schedule and the sweep paid for it: the raft test binary's
/// thousand seeds went from 667 s to 2218 s and `scripts/premerge.sh` from about
/// thirteen minutes to forty, over the fifteen-minute target of the tier
/// (D-040). The crash count on a seed that draws the storm is unchanged, so what
/// the share costs is the catch rate — roughly a quarter of what it was — and
/// what it buys back is three quarters of the seeds at their old price.
/// (D-041).
pub const ADOPTION_STORM_IN: u64 = 4;

/// The longest a [`Fault::CrashAdopting`] waits, after the install's completion
/// or a restart, for the adoption's first durable change to the store directory
/// before crashing the server anyway. An adoption reaches that change within a
/// few dozen disk operations, tens of milliseconds at the sweep's latencies; a
/// restart that is refused instead makes no change at all. (D-041).
pub const ADOPTION_WAIT_BUDGET: Duration = Duration::from_millis(100);

/// How long a [`Fault::CrashAdopting`] waits after a restart that finds no store
/// file durable in the directory at all — the old store gone and every copy's
/// entry lost at the crash before — since then the adoption's first durable
/// change would be its copies synced in, past the window that matters; the
/// crash lands in the adoption's opening reads and first copies instead.
/// (D-041).
const EMPTY_STORE_DELAY: Duration = Duration::from_millis(3);

impl Fault {
    /// Whether this arm aims at a path [`Cluster::Node`] has not got: the adoption of
    /// a staged store, or the refusal of a store that lost state.
    ///
    /// Each is an arm whose whole aim is one of those paths — a crash timed at an
    /// adoption's first durable change, or at the window a refusal can be laundered
    /// in. On a node that adopts no staged store and cannot be refused, each would
    /// wait out its budget and fire as an ordinary isolation or crash, which
    /// [`Schedule::draw`] draws anyway. [`Schedule::draw_on_the_node`] leaves them
    /// out and says why.
    ///
    /// **Two arms left this list in PROPOSED D-086.** [`Fault::CrashInstalling`] and
    /// [`Fault::RetakeUnderStream`] were here until the `snapshot` task was wired to
    /// the node (PROPOSED D-083): they aim at an install's last chunk and at a leader
    /// re-taking under a live stream, and the node now has both. They carry
    /// `SnapshotWithoutCurrentLast` and `SharedSnapshotDir`, which is why the two
    /// variants could not be re-asserted on the node before and can be now.
    ///
    /// The two that stay are not a preference. [`Fault::CrashAdopting`] aims at "the
    /// moment the adoption's first change to the store directory is durable", and a
    /// node adopts no staged store at its start — the rule has no subject here, which
    /// D-082 recorded with the owner's ruling that `AdoptionAsBuilt` is re-asserted on
    /// the two rules that remain. [`Fault::CrashRefused`] aims at a refused store; the
    /// whole-node refusal and re-seed are in the tree (D-077), but this cluster's disk
    /// does not rot ([`Cluster::bitrot`]), so a refusal here is a crash's doing and
    /// about one seed in ten thousand has one — an arm timed at a refusal would wait
    /// out its budget on the rest. It comes back with the rot, which is the owner's.
    // PROPOSED(D-086): the two stream arms come back; the adoption and refusal arms
    // keep waiting for the slices that own their paths.
    #[must_use]
    pub fn needs_a_path_the_node_has_not_got(&self) -> bool {
        matches!(self, Self::CrashAdopting { .. } | Self::CrashRefused { .. })
    }
}

/// One lease trial; two open every schedule, see the module documentation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Trial {
    /// How long the slowest leads before it is cut off: time for its lease.
    pub settle: Duration,
    /// How long it is cut off with client 1.
    pub isolate: Duration,
}

/// How long a trial gives the transfer before it looks for the new leader.
const TRANSFER_WAIT: Duration = Duration::from_millis(300);
/// The quiet after each trial's heal, before the next trial or the faults: time
/// for the cluster to elect and for the clients to write between the windows.
const TRIAL_GAP: Duration = Duration::from_millis(500);
/// The operator's client process in the trace.
const ADMIN: u64 = 99 << 32;

/// The split admin's first sequence number and address slot: above the term-raise
/// admin's, whose slots are `TERM_RAISE_ADMIN` and after (D-100).
const SPLIT_ADMIN: u64 = 100;
/// How long a split's admin waits for each answer before it tries the next server.
const SPLIT_WAIT_BUDGET: Duration = Duration::from_millis(600);
/// How long the split admin waits before asking again: after `NoRangeId`, and, for a
/// restarted proposer's admin, after no answer, `NotLeader` or a mismatch. 150 ms is
/// one and a half minimum election timeouts (`ELECTION_MIN`), the sweep's own choice
/// (D-100): D-092's A says only that the asker retries, and the
/// minimum election timeout is D-092's interval for the refill's resend (D-104).
const SPLIT_RETRY: Duration = Duration::from_millis(150);

/// What the split arms' admins recorded on a run (SHARD.md §5; D-100).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SplitStats {
    /// Splits asked.
    pub asked: u64,
    /// Answered done: proposed, and applied on the leader.
    pub done: u64,
    /// Refused, by the reason's name.
    pub refused: BTreeMap<&'static str, u64>,
    /// Asked of every server in turn and answered by none in time.
    pub unanswered: u64,
    /// The server that answered the last split done, and the range it split: what
    /// [`Fault::SplitFromRestarted`] crashes and asks again.
    pub proposer: Option<u64>,
    /// The range the last split done cut.
    pub range: Option<u64>,
    /// Splits asked of a restarted proposer alone, and how many of those were done.
    pub from_restarted: u64,
    /// Of the splits asked of a restarted proposer, the ones answered done.
    pub from_restarted_done: u64,
}

/// The key a split of `range` cuts at on the node cluster: the second of the two the
/// range's clients draw from, so both halves keep one (D-100).
#[must_use]
pub fn split_key_of(range: u64) -> Bytes {
    Bytes::from(format!("k{}", 2 * (range - crate::ranges::FIRST_RANGE) + 1))
}

/// The split admin: asks `range`'s leader, `target` first, to split at `key`, follows
/// `NotLeader` around the servers once, and records the answer (D-100).
// The ask's seven parts and its stickiness, spelt out rather than bundled.
#[allow(clippy::too_many_arguments)]
async fn split_admin<E: Environment>(
    cluster: Cluster,
    env: E,
    seq: u64,
    mut target: u64,
    range: u64,
    key: Bytes,
    stats: Arc<Mutex<SplitStats>>,
    sticky: bool,
) {
    let Ok(sock) = env.net().bind(admin_addr(seq)).await else {
        return;
    };
    {
        let mut stats = stats.lock().unwrap();
        stats.asked += 1;
        stats.from_restarted += u64::from(sticky);
    }
    // An admin that follows `NotLeader` round the servers asks each twice; one that
    // sticks to a restarted node waits out its catch-up and the lead's transfer
    // between asks, `SPLIT_RETRY` each, for four times as many.
    let tries = if sticky { SERVERS * 4 } else { SERVERS * 2 };
    for _ in 0..tries {
        let request = Request {
            client: ADMIN,
            seq,
            command: Command::Split {
                key: key.clone(),
                right: 0,
            },
        };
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
        let answer = {
            let recv = pin!(sock.recv());
            let timer = pin!(env.clock().sleep(SPLIT_WAIT_BUDGET));
            race(&env, recv, timer).await
        };
        let Either::Left(Ok((_, bytes))) = answer else {
            if sticky {
                env.clock().sleep(SPLIT_RETRY).await;
            } else {
                target = target % SERVERS + 1;
            }
            continue;
        };
        let Ok(response) = RangedResponse::decode(bytes) else {
            continue;
        };
        if response.response.seq != seq {
            continue;
        }
        match response.response.reply {
            Reply::Outcome(Outcome::Refused(reason)) => {
                *stats
                    .lock()
                    .unwrap()
                    .refused
                    .entry(reason.name())
                    .or_default() += 1;
                if reason == SplitRefusal::NoRangeId {
                    // D-092's A, as proposed: a split asked while the node's
                    // block holds no id is refused and the asker retries — here after
                    // `SPLIT_RETRY`, the sweep's own interval and not D-092's, for the
                    // rest of the round.
                    env.clock().sleep(SPLIT_RETRY).await;
                    continue;
                }
                return;
            }
            Reply::Outcome(_) => {
                let mut stats = stats.lock().unwrap();
                stats.done += 1;
                stats.from_restarted_done += u64::from(sticky);
                stats.proposer = Some(target);
                stats.range = Some(range);
                return;
            }
            Reply::NotLeader { leader } => {
                if sticky {
                    env.clock().sleep(SPLIT_RETRY).await;
                } else {
                    target = leader.map_or(target % SERVERS + 1, |leader| leader.0);
                }
            }
            Reply::RangeMismatch { .. } => {
                if sticky {
                    env.clock().sleep(SPLIT_RETRY).await;
                } else {
                    target = target % SERVERS + 1;
                }
            }
        }
    }
    stats.lock().unwrap().unanswered += 1;
}
/// The base of the burst clients' process ids in the trace: the schedule's `n`th
/// Figure 8 driver writes as process `BURST | n`, distinct per driver so two
/// bursts' sequence numbers never collide in the history.
const BURST: u64 = 98 << 32;
/// The key the bursts write, outside the clients' [`KEYS`]: nothing ever reads
/// it, so the checker's per-key search sees only puts that always apply and the
/// hundred-odd pending operations a burst leaves cost it nothing.
const BURST_KEY: &[u8] = b"burst";
/// The base of the filling clients' process ids in the trace, one per
/// [`Fault::RetakeUnderStream`]. (D-043).
const SPREAD: u64 = 97 << 32;
/// How many bytes each filling put carries. The state machine the clients build
/// on their own is two keys of a dozen bytes, so a checkpoint of it is one chunk
/// and an install is over before anything can be aimed at it; a hundred
/// kilobytes is a checkpoint of a couple of dozen chunks, which is long enough
/// for a stream to still be running when the next take lands and long enough for
/// the network's drops and duplicates to make a receiver ask to start over.
/// (D-043).
const SPREAD_VALUE_BYTES: usize = 400;

/// Every server's clock, `nodes` of them, as the module documentation says, from `rng`:
/// each one's rate error in parts per million and its offset in nanoseconds, by server
/// index. The slow server is drawn among the first `slow_among`: this sweep's three, and
/// `sim/shard.rs`'s bootstrap nodes of five, since only those lead anything there.
pub(crate) fn draw_clocks(
    rng: &mut moirae_sched::Pcg32,
    slow_among: u64,
    nodes: u64,
) -> (Vec<i64>, Vec<i64>) {
    // Clocks, as the module documentation says: within the bound, or one
    // server slow and two fast, moderately or severely.
    let within = rng.below(2) == 0;
    let severe = rng.below(2) == 0;
    let slow = rng.below(slow_among);
    let mut drifts = Vec::new();
    let mut skews = Vec::new();
    for i in 0..nodes {
        let (magnitude, sign) = if within {
            let sign = if rng.below(2) == 0 { 1 } else { -1 };
            (rng.below(DRIFT_BOUND_PPM / 3 + 1), sign)
        } else if severe {
            // The slow server's heartbeats, at a fifth of its clock's timeout,
            // must still arrive within the fast followers' minimum timeout, or
            // it cannot lead at all: the rates stay within a factor of five.
            let (lo, hi) = if i == slow {
                (650_000, 750_000)
            } else {
                (250_000, 350_000)
            };
            (lo + rng.below(hi - lo + 1), if i == slow { -1 } else { 1 })
        } else {
            let lo = 2_000f64.ln();
            let hi = 100_000f64.ln();
            let u = rng.below(1_000_000) as f64 / 1_000_000.0;
            (
                (lo + (hi - lo) * u).exp() as u64,
                if i == slow { -1 } else { 1 },
            )
        };
        drifts.push(sign * i64::try_from(magnitude).expect("small"));
        let skew = i64::try_from(rng.below(50_000_000)).expect("small");
        skews.push(if rng.below(2) == 0 { skew } else { -skew });
    }
    (drifts, skews)
}

/// The fault schedule of one run, in global virtual time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Schedule {
    /// All links up, servers electing and clients starting.
    pub warmup: Duration,
    /// The lease trials, one after the other, right after the warmup.
    pub trials: Vec<Trial>,
    /// The faults, each healed before the next, with `gaps[i]` of quiet after it.
    pub faults: Vec<Fault>,
    /// The quiet after each fault. One arm spends none: [`Fault::SplitFromRestarted`]
    /// with no split done, whose own wait is that quiet (D-120). It is the
    /// only one, and not because it injects nothing — a [`Fault::Split`] whose ask goes
    /// unanswered or refused injects nothing either, and spends its gap at the loop's
    /// foot like every other arm.
    // D-120: that one arm spends no gap; no general rule is claimed.
    pub gaps: Vec<Duration>,
    /// The quiet after the last fault: the liveness window.
    pub settle: Duration,
    /// Each server's clock rate error in parts per million, by server index.
    pub drifts: Vec<i64>,
    /// Each server's clock offset in nanoseconds, by server index.
    pub skews: Vec<i64>,
    /// Which of the cluster's ranges each leader-relative fault aims at, as an
    /// index into [`Cluster::ranges`], one per entry of `faults`.
    ///
    /// Empty on a schedule drawn for [`Cluster::OneGroup`], where the cluster has
    /// one range and there is nothing to aim: [`Schedule::range_of`] answers the
    /// only range there is, and no draw is spent, so a one-group schedule is drawn
    /// from exactly the streams it was drawn from before this field existed and
    /// every pinned seed of this sweep keeps its run.
    ///
    /// On the node it is drawn from a stream of its own, `arm-range`, as §11's env
    /// item 8 asks: which range an arm aims at is the arm's own draw, so changing
    /// it moves no other arm's dice (D-031).
    // PROPOSED(D-082): a leader-relative arm on a node of many ranges draws its
    // range from its own stream.
    pub range_picks: Vec<u64>,
}

impl Schedule {
    /// The empty schedule: no warmup, no trial, no fault, and every clock true.
    ///
    /// It is what a run driven by *another* scenario's faults carries, so that the
    /// checks this scenario's [`Report`] makes can be asked of that run's trace
    /// (see [`Report::over_a_run`]): the faults such a run ran are in its
    /// `isolations` and its `last_heal`, which is all those checks read, and this
    /// schedule claims none of its own rather than a drawn one it did not run.
    // PROPOSED(D-076): the node scenario's report borrows these checks.
    #[must_use]
    pub fn none() -> Self {
        Self {
            warmup: Duration::ZERO,
            trials: Vec::new(),
            faults: Vec::new(),
            gaps: Vec::new(),
            settle: Duration::ZERO,
            drifts: vec![0; SERVERS as usize],
            skews: vec![0; SERVERS as usize],
            range_picks: Vec::new(),
        }
    }

    /// A schedule drawn from `seed`: three to six faults with random kinds,
    /// targets and durations, each followed by a quiet of at least two maximum
    /// election timeouts, so a check after a heal sees the heal's effect alone.
    #[must_use]
    pub fn draw(seed: u64) -> Self {
        let mut rng = moirae_sched::stream(seed, "schedule");
        let ms = |rng: &mut moirae_sched::Pcg32, lo: u64, hi: u64| {
            Duration::from_millis(lo + rng.below(hi - lo + 1))
        };
        let count = 3 + rng.below(4);
        let mut faults = Vec::new();
        let mut gaps = Vec::new();
        // The Figure 8 driver draws from its own stream, so its parameters can be
        // tuned without re-drawing every schedule's other faults, clocks and
        // trials; and it takes two slots of eight, since its window needs the
        // burst, the crash and the steering to line up and a rarer draw would be
        // seen lining up on too few seeds to report a rate.
        let mut f8 = moirae_sched::stream(seed, "figure8");
        for _ in 0..count {
            let fault = match rng.below(8) {
                0 => Fault::Isolate {
                    server: 1 + rng.below(SERVERS),
                    client: 1 + rng.below(CLIENTS),
                    for_: ms(&mut rng, 300, 900),
                },
                1 => Fault::IsolateLeader {
                    for_: ms(&mut rng, 300, 900),
                },
                2 => {
                    let from = 1 + rng.below(SERVERS);
                    let to = 1 + (from - 1 + 1 + rng.below(SERVERS - 1)) % SERVERS;
                    Fault::OneWay {
                        from,
                        to,
                        for_: ms(&mut rng, 300, 900),
                    }
                }
                3 => Fault::Crash {
                    server: 1 + rng.below(SERVERS),
                    down: ms(&mut rng, 50, 400),
                },
                4 => Fault::CrashLeader {
                    down: ms(&mut rng, 50, 400),
                },
                5 => Fault::StaleSender {
                    server: 1 + rng.below(SERVERS),
                    one_way: ms(&mut rng, 900, 1300),
                    crash_after: ms(&mut rng, 200, 400),
                    down: ms(&mut rng, 300, 500),
                },
                _ => Fault::FigureEight {
                    follower: 1 + f8.below(SERVERS),
                    client: 1 + f8.below(CLIENTS),
                    settle: ms(&mut f8, 300, 600),
                    burst: 112 + f8.below(65),
                    crash_after: ms(&mut f8, 450, 750),
                    down: ms(&mut f8, 150, 350),
                    steer: ms(&mut f8, 600, 1000),
                },
            };
            faults.push(fault);
            gaps.push(ms(&mut rng, 450, 700));
        }
        // A crash aimed mid-install, on half the seeds, appended after the drawn
        // faults. It draws from its own stream so the shared "schedule" stream's
        // draws — and with them every other fault's dice — never move when this
        // arm changes (D-031).
        let mut snap = moirae_sched::stream(seed, "snapshot-crash");
        if snap.below(2) == 0 {
            faults.push(Fault::CrashInstalling {
                server: 1 + snap.below(SERVERS),
                isolate: ms(&mut snap, 700, 1100),
                grace: ms(&mut snap, 2, 20),
                down: ms(&mut snap, 50, 300),
            });
            gaps.push(ms(&mut snap, 450, 700));
        }
        // A crash storm aimed at the adoption that follows a completed install,
        // on one seed in [`ADOPTION_STORM_IN`], appended after the install
        // crash: its window is a two-per-cent roll of the disk's dice per crash,
        // so a seed that draws the storm rolls sixteen to thirty-two times. The
        // share is the arm's price. Waiting for an install, then some two dozen
        // aimed crashes with a restart each, is the most expensive fault a
        // schedule carries, and on every seed it took the raft binary's thousand
        // seeds from 667 s to 2218 s and `scripts/premerge.sh` from about
        // thirteen minutes to forty, well past the fifteen that tier exists for;
        // a quarter of the seeds keeps the catch and gives the other three
        // quarters their old cost back. Drawn from this arm's own stream, so
        // neither the shared "schedule" draws nor the install crash's move when
        // the share changes (D-031). (D-041).
        let mut adopt = moirae_sched::stream(seed, "adoption-crash");
        if adopt.below(ADOPTION_STORM_IN) == 0 {
            faults.push(Fault::CrashAdopting {
                server: 1 + adopt.below(SERVERS),
                isolate: ms(&mut adopt, 700, 1100),
                down: ms(&mut adopt, 10, 40),
                crashes: 16 + adopt.below(17),
            });
            gaps.push(ms(&mut adopt, 450, 700));
        }
        // A crash storm aimed at the laundering window of a refusal, on every
        // seed, appended last: the adoption storm before it is where the disk's
        // rot turns into refusals, and a server left refused by it takes this
        // storm's crashes straight away. Its own stream, so no other arm's dice
        // move when this one changes (D-031). (D-044).
        let mut refused = moirae_sched::stream(seed, "refusal-crash");
        faults.push(Fault::CrashRefused {
            server: 1 + refused.below(SERVERS),
            down: ms(&mut refused, 10, 40),
            grace: ms(&mut refused, 60, 160),
            crashes: 3 + refused.below(3),
        });
        gaps.push(ms(&mut refused, 450, 700));
        // The re-take under a running stream, on one seed in
        // [`RETAKE_STREAM_IN`], appended after every crash storm so the wedge it
        // builds is the last thing standing when the liveness window opens: a
        // crash that came after it would restart a server, and a new leader's
        // progress reset is exactly what undoes the wedge. Its own stream, so no
        // other arm's dice move when this one changes (D-031). (D-043).
        let mut retake = moirae_sched::stream(seed, "retake-stream");
        if retake.below(RETAKE_STREAM_IN) == 0 {
            faults.push(Fault::RetakeUnderStream {
                follower: 1 + retake.below(SERVERS),
                fill: 250 + retake.below(101),
                settle: ms(&mut retake, 500, 800),
                isolate: ms(&mut retake, 1500, 2500),
                freeze: ms(&mut retake, 500, 900),
                hold: ms(&mut retake, 200, 400),
            });
            gaps.push(ms(&mut retake, 450, 700));
        }
        let (drifts, skews) = draw_clocks(&mut rng, SERVERS, SERVERS);
        Self {
            warmup: Duration::from_millis(1200),
            trials: vec![
                Trial {
                    settle: ms(&mut rng, 600, 900),
                    isolate: ms(&mut rng, 500, 800),
                },
                Trial {
                    settle: ms(&mut rng, 600, 900),
                    isolate: ms(&mut rng, 500, 800),
                },
            ],
            faults,
            gaps,
            settle: election_max() * LIVENESS_TIMEOUTS + Duration::from_millis(200),
            drifts,
            skews,
            range_picks: Vec::new(),
        }
    }

    /// A schedule for [`Cluster::Node`] drawn from `seed`: [`Schedule::draw`]'s
    /// own draw, with the arms aimed at paths the node has not got taken out, and
    /// with the range each leader-relative arm aims at drawn from a stream of its
    /// own (SHARD.md §11, env 8).
    ///
    /// **What it keeps** is everything Q41's round and the batched wire are about:
    /// the two lease trials, the isolations, the leader isolation, the one-way
    /// blocks, the crashes, the leader crash, [`Fault::StaleSender`]'s rule-5 shape
    /// and the Figure 8 driver. Seven of Phase 2's eight `sim/raft.rs` variants are
    /// caught on these (§10), and on the node each is caught with four ranges'
    /// persists sharing one group commit and four ranges' messages sharing one
    /// frame.
    ///
    /// **What it takes out** is the two arms that aim at paths this node has no
    /// subject for — [`Fault::CrashAdopting`] and [`Fault::CrashRefused`] — with the
    /// reason for each in [`Fault::needs_a_path_the_node_has_not_got`]. The other two
    /// arms of that kind, [`Fault::CrashInstalling`] and [`Fault::RetakeUnderStream`],
    /// were taken out with them by PROPOSED D-082, when `ananke_shard::snapshot` was
    /// not yet wired to the host; PROPOSED D-083 wired it and PROPOSED D-086 draws
    /// them again, so the install's last chunk and a re-take under a live stream are
    /// reached here and §10's stream variants are measured on them. An arm kept
    /// without its path would fire, wait out its budget and reduce to an isolation or
    /// an ordinary crash, which the schedule already draws: it would cost the tier its
    /// time and assert nothing.
    ///
    /// The snapshot path is asserted **reached** on every seed by `sim/tests/node.rs`
    /// (PROPOSED D-086); a store refused — a crash's doing on a disk that does not
    /// rot, [`Cluster::bitrot`] — is counted there and D-077's fan-out asserted of it.
    // PROPOSED(D-082): the arms are shared and the node is a second cluster of them.
    // PROPOSED(D-086): the two stream arms are drawn on the node again.
    #[must_use]
    pub fn draw_on_the_node(seed: u64) -> Self {
        let drawn = Self::draw(seed);
        let mut faults = Vec::new();
        let mut gaps = Vec::new();
        for (fault, gap) in drawn.faults.iter().zip(drawn.gaps.iter()) {
            if fault.needs_a_path_the_node_has_not_got() {
                continue;
            }
            faults.push(fault.clone());
            gaps.push(*gap);
        }
        // D-104: these two split arms stand in for `sim/shard.rs`'s driver, a
        // departure from §12's text, and stay when it lands so no node schedule moves.
        // One split per schedule, at a drawn position among the arms, from a stream
        // of its own so the other arms' draws stay where they were (D-100).
        let mut split = moirae_sched::stream(seed, "split");
        let at = usize::try_from(split.below(faults.len() as u64 + 1)).expect("small");
        let settle = Duration::from_millis(400 + split.below(401));
        faults.insert(at, Fault::Split { settle });
        gaps.insert(at, Duration::from_millis(100 + split.below(201)));
        // And after it, the second split asked of its proposer restarted (§10's
        // `IdBlockResumed` shape), at a drawn position among the arms that follow.
        let after =
            at + 1 + usize::try_from(split.below((faults.len() - at) as u64)).expect("small");
        let down = Duration::from_millis(200 + split.below(201));
        let settle = Duration::from_millis(800 + split.below(401));
        faults.insert(after, Fault::SplitFromRestarted { down, settle });
        gaps.insert(after, Duration::from_millis(100 + split.below(201)));
        let mut rng = moirae_sched::stream(seed, "arm-range");
        let range_picks = faults
            .iter()
            .map(|_| rng.below(crate::ranges::RANGES))
            .collect();
        Self {
            faults,
            gaps,
            range_picks,
            ..drawn
        }
    }

    /// The raw draw the `i`th fault spends on its range, before any cluster's ranges
    /// are consulted: what [`Schedule::range_of`] resolves and what the stream arms'
    /// aim spends among the ranges their victim actually lags (PROPOSED D-089). Zero
    /// for a schedule built by hand, which has no picks.
    // PROPOSED(D-089): the stream arms aim their victim at a range it lags.
    #[must_use]
    pub fn range_pick(&self, i: usize) -> u64 {
        self.range_picks.get(i).copied().unwrap_or(0)
    }

    /// The range the `i`th fault **draws**, on `cluster`.
    ///
    /// One group has one range and every arm draws it; the node's arms take theirs
    /// from [`Schedule::range_picks`]. A pick past the cluster's ranges — a schedule
    /// built by hand — falls back to the first, so the answer is always a range the
    /// cluster holds.
    ///
    /// For most arms the draw is also the aim. **It is not for the two stream arms**:
    /// [`Fault::CrashInstalling`] and [`Fault::RetakeUnderStream`] resolve theirs
    /// against the trace at the arm, against the ranges their victim actually lags
    /// (`lagging_range`, PROPOSED D-089), preferring this draw where it qualifies. What
    /// those two aimed at is recorded per arm in [`Report::install_aims`] and
    /// [`Report::stream_aims`], and the schedule alone no longer answers it.
    // PROPOSED(D-082): a leader-relative arm resolves its leader per range.
    // PROPOSED(D-089): the stream arms aim their victim at a range it lags.
    #[must_use]
    pub fn range_of(&self, cluster: Cluster, i: usize) -> u64 {
        let ranges = cluster.ranges();
        let pick = usize::try_from(self.range_picks.get(i).copied().unwrap_or(0)).expect("small");
        ranges
            .get(pick)
            .or_else(|| ranges.first())
            .copied()
            .unwrap_or(SINGLE_GROUP)
    }

    /// The directed schedule for issue #32's shape (D-050): after the warmup,
    /// no lease trial and one [`Fault::IsolateOnTermRaise`] of `tries` rounds, each
    /// isolation 300 ms and each quiet 500 ms, then the liveness window. Every clock
    /// runs true, so a transfer goes where it is asked.
    // PROPOSED(D-050): a term's record carries when the message its step took was
    // received.
    #[must_use]
    pub fn term_raise_behind_a_step(tries: u64) -> Self {
        Self {
            warmup: Duration::from_millis(1200),
            trials: Vec::new(),
            faults: vec![Fault::IsolateOnTermRaise {
                tries,
                isolate: Duration::from_millis(300),
                quiet: Duration::from_millis(500),
            }],
            gaps: vec![Duration::from_millis(500)],
            settle: election_max() * LIVENESS_TIMEOUTS + Duration::from_millis(200),
            drifts: vec![0; SERVERS as usize],
            skews: vec![0; SERVERS as usize],
            range_picks: Vec::new(),
        }
    }

    /// The server with the slowest clock, 1-based.
    #[must_use]
    pub fn slowest(&self) -> u64 {
        let (i, _) = self
            .drifts
            .iter()
            .enumerate()
            .min_by_key(|(_, d)| **d)
            .expect("servers");
        i as u64 + 1
    }

    /// The largest rate at which two servers' clocks drift apart, in parts per
    /// million.
    #[must_use]
    pub fn max_relative_drift_ppm(&self) -> u64 {
        let mut max = 0;
        for a in &self.drifts {
            for b in &self.drifts {
                max = max.max((a - b).unsigned_abs());
            }
        }
        max
    }

    /// Whether some pair of servers drifts apart faster than the lease assumes.
    #[must_use]
    pub fn drift_exceeded(&self) -> bool {
        self.max_relative_drift_ppm() > DRIFT_BOUND_PPM
    }

    /// The whole run's virtual duration.
    #[must_use]
    pub fn total(&self) -> Duration {
        let faults: Duration = self
            .faults
            .iter()
            .map(|fault| match fault {
                Fault::Isolate { for_, .. }
                | Fault::IsolateLeader { for_ }
                | Fault::OneWay { for_, .. } => *for_,
                Fault::Crash { down, .. } | Fault::CrashLeader { down } => *down,
                Fault::StaleSender { one_way, .. } => *one_way,
                Fault::FigureEight {
                    settle,
                    crash_after,
                    down,
                    steer,
                    ..
                } => *settle + *crash_after + *down + *steer,
                Fault::CrashInstalling {
                    isolate,
                    grace,
                    down,
                    ..
                } => *isolate + INSTALL_WAIT_BUDGET + *grace + *down,
                Fault::CrashAdopting {
                    isolate,
                    down,
                    crashes,
                    ..
                } => {
                    *isolate
                        + INSTALL_WAIT_BUDGET
                        + (ADOPTION_WAIT_BUDGET + *down) * u32::try_from(*crashes).expect("small")
                }
                // D-044: two crashes a round, either side of the
                // catch-up, or one after the grace when the victim is refused.
                Fault::CrashRefused {
                    down,
                    grace,
                    crashes,
                    ..
                } => (FLUSH_WAIT_BUDGET + *grace + *down) * u32::try_from(*crashes).expect("small"),
                // D-043: the fill, the isolation, the wait for the
                // stream, the freeze behind it and the hold after it.
                Fault::RetakeUnderStream {
                    settle,
                    isolate,
                    freeze,
                    hold,
                    ..
                } => *settle + *isolate + STREAM_WAIT_BUDGET + *freeze + *hold,
                // PROPOSED(D-050): a round's wait, isolation and quiet.
                Fault::IsolateOnTermRaise {
                    tries,
                    isolate,
                    quiet,
                } => {
                    (TERM_RAISE_WAIT_BUDGET + *isolate + *quiet)
                        * u32::try_from(*tries).expect("small")
                }
                // D-100: the admin's ask and the settle after it.
                Fault::Split { settle } => SPLIT_WAIT_BUDGET + *settle,
                Fault::SplitFromRestarted { down, settle } => {
                    *down + TRANSFER_WAIT + SPLIT_WAIT_BUDGET + *settle
                }
            })
            .sum();
        let trials: Duration = self
            .trials
            .iter()
            .map(|t| TRANSFER_WAIT + t.settle + t.isolate + TRIAL_GAP)
            .sum();
        self.warmup + trials + faults + self.gaps.iter().sum::<Duration>() + self.settle
    }
}

/// What the clients counted.
#[derive(Clone, Debug, Default)]
pub struct ClientStats {
    /// Operations that returned.
    pub completed: u64,
    /// Operations abandoned as pending.
    pub abandoned: u64,
    /// Tries answered with NotLeader.
    pub redirected: u64,
    /// Tries answered with RangeMismatch (SHARD.md §3).
    // D-097
    pub mismatched: u64,
    /// Lookups the client made through range 0 or range 1 (SHARD.md §1, §3).
    // D-098
    pub lookups: u64,
    /// Refusals from a node with no replica of the range a send named: a
    /// `RangeMismatch` that does not carry that range's descriptor (SHARD.md §3;
    /// D-195, K2).
    // D-195
    pub unheld_refused: u64,
    /// Operations that met such a refusal and still returned.
    // D-195
    pub completed_after_unheld: u64,
    /// Sends, later in the same operation, to a server that had refused the send's
    /// range with no replica: only a `NotLeader` hint naming it, followed once (K4).
    // D-195
    pub resent_to_refuser: u64,
    /// Refusals and `NotLeader`s to an operation's sequence number that did not count,
    /// because they came from another server than the send's target or named another
    /// range (K1). An `Outcome` always counts.
    // D-195
    pub unattributed: u64,
    /// Writes that sent nothing more after a refusal from a node with no replica (K3) and
    /// waited to their deadline without an outcome. Counted at the end of the wait, and only
    /// where the deadline had come, so a wait cut short counts nowhere.
    // D-195
    pub waited_out: u64,
    /// Writes that sent nothing more after such a refusal, and that an `Outcome` from any
    /// server reached while they waited: they returned. With `waited_out`, every wait of the
    /// correct client's that ended.
    // D-195
    pub returned_waiting: u64,
    /// Writes that a replica refused for its span while a send of the same number to another
    /// server was open: they sent nothing more and waited, as the ones above did (#327).
    // D-249
    pub refused_with_a_send_open: u64,
}

impl ClientStats {
    /// Adds `other`'s counts to these: one run's clients summed.
    pub fn add(&mut self, other: &ClientStats) {
        self.completed += other.completed;
        self.abandoned += other.abandoned;
        self.redirected += other.redirected;
        self.mismatched += other.mismatched;
        self.lookups += other.lookups;
        self.unheld_refused += other.unheld_refused;
        self.completed_after_unheld += other.completed_after_unheld;
        self.resent_to_refuser += other.resent_to_refuser;
        self.unattributed += other.unattributed;
        self.waited_out += other.waited_out;
        self.returned_waiting += other.returned_waiting;
        self.refused_with_a_send_open += other.refused_with_a_send_open;
    }
}

pub(crate) type SharedStats = Arc<Mutex<ClientStats>>;

/// What one run produced.
#[derive(Debug)]
pub struct Report {
    /// The seed.
    pub seed: u64,
    /// Which server ran: the set of known bugs it carried, empty for the correct
    /// one (D-045).
    // D-045: a variant is a set.
    pub variants: Variants,
    /// How the run was scheduled (D-016).
    pub policy: Policy,
    /// The faults it ran.
    pub schedule: Schedule,
    /// The trace as records.
    pub records: Vec<TraceRecord>,
    /// What the moirae export needs besides [`Report::records`]:
    /// [`Report::jsonl`] writes the trace from the two when it is asked for.
    // PROPOSED(D-052): a scenario's moirae JSONL is written when it is asked for.
    pub run: RunHeader,
    /// When the last fault healed or the last crashed server restarted — or, where the
    /// last arm healed nothing, when it finished. Every arm but one sets this at its own
    /// end at the fault loop's foot, whether or not it injected anything:
    /// [`Fault::Split`] sets it at its end with its split done, refused or unanswered,
    /// and a split is no heal and crashes no one. The one exception is
    /// [`Fault::SplitFromRestarted`] with no split done, which asks nothing of the
    /// cluster at all and so has no moment of its own to date this from; it leaves the
    /// field where the arm before it left it, which is as near the last real heal as the
    /// run can say and never further from it than the arm's own end would be
    /// (D-120).
    // D-120: the no-split arm asks nothing, so it does not move this.
    pub last_heal: Instant,
    /// Where the simulation stopped: the virtual time once the run's last advance
    /// returned, read off the simulator and not worked out from the schedule.
    ///
    /// [`Schedule::total`] is not this. It counts every budgeted wait at its whole
    /// budget — an install that landed early, a stream that opened at once, a
    /// term raise delivered on the first try — and an arm's tail whether or not the
    /// arm reached it, so it lies past the end of every run the sweeps measured, by
    /// more than the liveness bound on many (D-102).
    // D-102: the run's end is where the simulation stopped.
    pub ended: Instant,
    /// Every isolation of one server: (server, from, until).
    pub isolations: Vec<(u64, Instant, Instant)>,
    /// In how many of the trials the slowest clock led when the trial cut the
    /// leader off.
    pub trials_led_by_slowest: usize,
    /// How many [`Fault::RetakeUnderStream`] arms got as far as a stream: the
    /// arm's aim is a leader re-taking under a running stream, and a run where
    /// the follower it isolated was caught up by entries instead never held a
    /// stream to re-take under. What the sweep asserts fired. (D-043).
    pub aimed_streams: usize,
    /// How many [`Fault::CrashInstalling`] arms reached the final chunk of the range
    /// they aimed at and crashed their victim there: the arm's firing
    /// (PROPOSED D-086; the range is the aimed one since PROPOSED D-089).
    pub aimed_installs: usize,
    /// Each [`Fault::CrashInstalling`] arm of this run as **(the range the schedule
    /// drew, the range it aimed at)**: the two are equal where the victim was behind
    /// the drawn range's compacted prefix, and the aim is a range it was behind
    /// otherwise (PROPOSED D-089).
    ///
    /// Both halves are kept because the two failures they report are different ones.
    /// The aimed range says the aim is a **per-range** one and not a constant: an aim
    /// that answered one range every time would fire as often as this one and leave
    /// three of the four ranges' installs never crashed at. The pair says the aim
    /// **spends the arm's own draw**: an aim that ignored it would still fire, still
    /// spread — the candidates differ from arm to arm — and would quietly stop being a
    /// function of the seed's schedule, which is what makes one seed's arm
    /// reproducible from its draw. Neither is something a single-range world can be
    /// wrong about: there the drawn range, the aimed range and the only range are one.
    // PROPOSED(D-089): the stream arms aim their victim at a range it lags.
    pub install_aims: Vec<(u64, u64)>,
    /// Each [`Fault::RetakeUnderStream`] arm of this run, read the same way
    /// (PROPOSED D-089).
    // PROPOSED(D-089): the stream arms aim their victim at a range it lags.
    pub stream_aims: Vec<(u64, u64)>,
    /// Servers refused at a restart, with the reason.
    pub refused: Vec<(u64, String)>,
    /// Why the run stopped early, if it did: a safety violation the folds saw at a
    /// slice boundary, or a runaway past [`TRACE_CAP`].
    pub stopped: Option<String>,
    /// The clients' history.
    pub history: History,
    /// The clients' counts.
    pub clients: ClientStats,
    /// The ranges this run's configuration fixed at bootstrap (SHARD.md §2): the
    /// one group of this scenario, four of the node's. The trace's payload oracle
    /// asks that every record about a replica name one of them.
    // PROPOSED(D-076): the run says which ranges it hosts.
    pub ranges: Vec<u64>,
    /// The range a key is served by in this run: the scenario's fixed map (SHARD.md,
    /// Stage B), which the write bound and the liveness check read. One group's
    /// scenario maps every key to it; the node's maps its keys over four ranges, and
    /// that is what lets the liveness half of the majority carve-out be told from
    /// the cluster-wide reading at all (D-071, item 6). It is the map the run
    /// **started** with: a split does not change it, and what follows the splits is
    /// `Report::serving_at` (PROPOSED D-102, D-121).
    // PROPOSED(D-076): the scenario's key-to-range map is the run's, not a constant.
    pub key_range: fn(&Bytes) -> u64,
    /// Which system the run was driven against.
    // PROPOSED(D-082): the arms are shared and the node is a second cluster of them.
    pub cluster: Cluster,
    /// Every leader-relative arm that fired, as (the range it drew, the leader of
    /// that range it resolved, when it resolved it).
    ///
    /// What [`Report::arms_hit_their_ranges`] reads. All four of the arms that
    /// resolve a leader per range are here — [`Fault::IsolateLeader`] and
    /// [`Fault::CrashLeader`], which aim at the leader itself, and
    /// [`Fault::StaleSender`] and [`Fault::FigureEight`], which choose a victim
    /// *relative* to it and would pick the wrong follower just as silently. Empty for
    /// a run another scenario drove.
    // PROPOSED(D-082): a leader-relative arm resolves its leader per range.
    pub aimed: Vec<(u64, u64, Instant)>,
    /// What the split arms' admins recorded (D-100).
    pub splits: SplitStats,
}

/// One client operation that says something of the servers ([`heard`]).
// D-222
#[derive(Clone, Copy, Debug)]
pub(crate) struct Heard {
    /// When its client asked for it.
    pub(crate) asked: Instant,
    /// Whether it is a write.
    pub(crate) write: bool,
    /// When it returned, if it did.
    pub(crate) returned: Option<Instant>,
}

/// The client operations on the keys that `ours` names, asked for at or after `since`, that say
/// something of the servers. One that returned does. So does one of which a request was
/// delivered to a server, if its client's wait for it ([`WRITE_TIMEOUT`], or [`OP_TIMEOUT`] for
/// a read) was over before the run ended.
///
/// A request that was dropped says nothing of the servers: the network lost it, cut the link or
/// let no frame of that length through, or the client's own send queue was full. One that was
/// dropped because no server had a socket there does say something. The membership scenario
/// fails such a run by itself (`gone_after_heal`). Here it counts as not heard. All this is
/// read off the clients' own records and not off the history, which leaves out an operation
/// that returned nothing and was never proposed (D-103).
// D-222
pub(crate) fn heard(
    records: &[TraceRecord],
    cluster: Cluster,
    since: Instant,
    ours: impl Fn(&Bytes) -> bool,
) -> Vec<Heard> {
    let end = records.last().map_or(since, |r| r.at);
    // Each operation, by its client and its own number: when it was asked for, whether it is a
    // write, and whether its client's wait was over at the end.
    let mut asked: BTreeMap<(u64, u64), (Instant, bool, bool)> = BTreeMap::new();
    let mut sends: BTreeMap<(u64, u64), u64> = BTreeMap::new();
    let mut under_way: BTreeMap<MessageId, (u64, u64)> = BTreeMap::new();
    let mut heard: BTreeMap<(u64, u64), Heard> = BTreeMap::new();
    for record in records {
        match &record.event {
            TraceEvent::ClientInvoke { client, seq, op }
                if record.at >= since && ours(op.key()) =>
            {
                let write = op.is_write();
                let wait = if write { WRITE_TIMEOUT } else { OP_TIMEOUT };
                asked.insert((*client, *seq), (record.at, write, record.at + wait < end));
            }
            TraceEvent::ClientSend {
                client,
                seq,
                invoked,
                ..
            } if asked.contains_key(&(*client, *invoked)) => {
                sends.insert((*client, *seq), *invoked);
            }
            TraceEvent::MessageSent {
                id, from, payload, ..
            } if server_of(*from).is_none() => {
                if let Some(request) = cluster.decode_request(payload.clone())
                    && let Some(invoked) = sends.get(&(request.client, request.seq))
                {
                    under_way.insert(*id, (request.client, *invoked));
                }
            }
            TraceEvent::MessageDelivered { id, .. } => {
                if let Some(operation) = under_way.get(id)
                    && let (asked, write, true) = asked[operation]
                {
                    heard.entry(*operation).or_insert(Heard {
                        asked,
                        write,
                        returned: None,
                    });
                }
            }
            TraceEvent::ClientReturn { client, seq, .. } => {
                if let Some(&(asked, write, _)) = asked.get(&(*client, *seq)) {
                    let returned = Some(record.at);
                    heard.insert(
                        (*client, *seq),
                        Heard {
                            asked,
                            write,
                            returned,
                        },
                    );
                }
            }
            _ => {}
        }
    }
    heard.into_values().collect()
}

/// A range's first client write after the last heal
/// ([`Report::recoveries_by_final_range`]).
// D-113: the write bound per range the run ended with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Recovery {
    /// When the first of them was called.
    pub first_call: Instant,
    /// When the first of them completed, if one did.
    pub first_completed: Option<Instant>,
}

/// What another scenario's run hands [`Report::over_a_run`].
// PROPOSED(D-076): the node scenario is checked by the checks D-071 keyed.
pub struct Run {
    /// The seed.
    pub seed: u64,
    /// The cores' known-buggy variants.
    pub variants: Variants,
    /// How the run was scheduled (D-016).
    pub policy: Policy,
    /// What the moirae export needs besides the records.
    pub header: RunHeader,
    /// The trace as records.
    pub records: Vec<TraceRecord>,
    /// When the run's last fault healed.
    pub last_heal: Instant,
    /// Where the run's simulation stopped ([`Report::ended`]).
    // D-102: the run's end is where the simulation stopped.
    pub ended: Instant,
    /// Every isolation of one node: (node, from, until).
    pub isolations: Vec<(u64, Instant, Instant)>,
    /// The clients' history.
    pub history: History,
    /// The clients' counts.
    pub clients: ClientStats,
    /// The ranges the run's configuration fixed.
    pub ranges: Vec<u64>,
    /// The run's map from a key to the range that serves it.
    pub key_range: fn(&Bytes) -> u64,
    /// Why the run stopped early, if it did.
    pub stopped: Option<String>,
}

/// Which replica a per-replica record is about, for the folds that follow one
/// server's records in order.
///
/// Every variant of [`TraceEvent`] that carries a `server` is here. It is a list,
/// and a list left behind is how [`Restating`]'s positional rule would go wrong
/// quietly — the review of this slice found seven kinds missing from it — so
/// [`Restating::saw`] does not trust the list alone: it clears the record's
/// emitting node as well, which covers a kind this function has never heard of
/// (`RaftMatchStarted`, which is about a leader and its follower and carries no
/// `server` at all, is one such). The two together are why adding the seven
/// changed no count.
// PROPOSED(D-078): a follower compacts its log to its own applied index.
fn replica_of(event: &TraceEvent) -> Option<u64> {
    match event {
        TraceEvent::RaftAppend { server, .. }
        | TraceEvent::RaftTruncate { server, .. }
        | TraceEvent::RaftCompacted { server, .. }
        | TraceEvent::RaftSnapshot { server, .. }
        | TraceEvent::RaftCommit { server, .. }
        | TraceEvent::RaftApply { server, .. }
        | TraceEvent::RaftConfig { server, .. }
        | TraceEvent::RaftRecovered { server, .. }
        | TraceEvent::RaftReseeded { server, .. }
        | TraceEvent::RaftTerm { server, .. }
        | TraceEvent::RaftLeader { server, .. }
        | TraceEvent::RaftVote { server, .. }
        | TraceEvent::RaftRead { server, .. }
        | TraceEvent::RangeDescriptorRead { server, .. }
        // D-166: a collector's descriptor read, answered or refused.
        | TraceEvent::RangeCollectionAnswered { server, .. }
        | TraceEvent::RangeCollectionRefused { server, .. }
        // D-166: and the hold that its own collection takes of a replica.
        | TraceEvent::RangeCollectionHeld { server, .. }
        | TraceEvent::RangeCollectionReleased { server, .. }
        | TraceEvent::RaftLeaseRevoked { server, .. }
        | TraceEvent::RaftTransfer { server, .. }
        | TraceEvent::RaftHandOver { server, .. }
        | TraceEvent::RaftHandOverEnded { server, .. }
        | TraceEvent::RaftQuorumLost { server, .. }
        | TraceEvent::RaftProposed { server, .. }
        | TraceEvent::RaftRefused { server, .. }
        | TraceEvent::RaftServerFailed { server, .. }
        | TraceEvent::RaftInboxDropped { server, .. }
        | TraceEvent::RaftSnapshotResumed { server, .. }
        | TraceEvent::RaftAdopted { server, .. }
        | TraceEvent::RaftProgressReset { server, .. }
        // D-212: a re-seeded follower counts behind a fence.
        | TraceEvent::RaftFenced { server, .. }
        | TraceEvent::RaftReseedSettled { server, .. }
        | TraceEvent::RaftSnapshotDeleted { server, .. }
        | TraceEvent::RaftSnapshotReused { server, .. }
        | TraceEvent::RaftSnapshotStreams { server, .. }
        // D-110: the leader's half of the overlap rule (#180's review, N8).
        | TraceEvent::RaftSnapshotOverlapped { server, .. }
        | TraceEvent::RaftSnapshotRestream { server, .. }
        // PROPOSED(D-127): the resend bound's give-up is traced.
        | TraceEvent::RaftSnapshotGaveUp { server, .. }
        // D-238: a slot whose stream stands still goes to one that asks.
        | TraceEvent::RaftSnapshotSlotPassed { server, .. }
        // D-216: what stands in the part of the span that an install gave up.
        | TraceEvent::RaftSnapshotLeft { server, .. }
        // D-220: a job and an install of one range, one of which waited.
        | TraceEvent::RaftSwitchWaited { server, .. } => Some(*server),
        _ => None,
    }
}

/// Tells a re-statement's `RaftSnapshot` from one the run just made, and with it
/// which snapshots move a replica's compacted prefix.
///
/// The distinction matters twice over, and both times the answer is not `taken`.
/// A **take** writes a checkpoint and leaves the log alone: the core holds the
/// prefix until `maybe_compact` drops it, which on a leader waits for every
/// follower's match (D-037), and the compaction is what `RaftCompacted` reports.
/// An **install** replaces the log under the snapshot at once. A **re-statement**
/// stands in for a prefix that is already gone from the store, whether the record
/// under it was a take's or an install's — so a re-stated take moves the prefix
/// where a live take does not.
///
/// A re-statement is read off its position: the `apply` loop traces the durable log
/// as a `RaftTruncate` to one past its end and then, if there is a prefix, the
/// snapshot standing in for it (`node.rs`), with nothing of that server's between
/// the two. An install's snapshot never follows that server's own truncation with
/// nothing in between. The split this reads was checked against the counts the
/// review of this slice took by instrumenting the two emission sites themselves —
/// 9 342 installs and 10 788 re-statements over a thousand raft seeds — and agrees
/// with both.
// PROPOSED(D-078): a follower compacts its log to its own applied index.
#[derive(Default)]
pub(crate) struct Restating {
    after_truncate: BTreeSet<u64>,
    restated: bool,
}

impl Restating {
    /// Folds one record in. Call it once per record, before asking anything.
    ///
    /// "Nothing of that server's in between" is read two ways at once, because
    /// either alone is a list that can fall behind the trace: the record's event
    /// names a server ([`replica_of`]), and the record's own node emitted it. The
    /// restatement's two traces are back to back with no await between them
    /// (`node.rs`), so on the correct path nothing of either kind can land
    /// between, and the second reading costs nothing; what it buys is that a new
    /// event kind, or one missing from `replica_of`, cannot silently turn an
    /// install into a re-statement.
    pub(crate) fn saw(&mut self, record: &TraceRecord) {
        self.restated = false;
        match &record.event {
            TraceEvent::RaftTruncate { server, .. } => {
                self.after_truncate.insert(*server);
            }
            TraceEvent::RaftSnapshot { server, .. } => {
                self.restated = self.after_truncate.remove(server);
            }
            other => {
                if let Some(server) = replica_of(other) {
                    self.after_truncate.remove(&server);
                }
                if let Some(node) = record.node {
                    self.after_truncate.remove(&u64::from(node.get()));
                }
            }
        }
    }

    /// Whether the record just folded in is a re-statement's snapshot.
    pub(crate) fn restated(&self) -> bool {
        self.restated
    }

    /// Whether the record just folded in leaves the replica's log starting past the
    /// snapshot it names: an install or a re-statement, never a live take.
    fn moves_the_prefix(&self, event: &TraceEvent) -> bool {
        match event {
            TraceEvent::RaftSnapshot { taken, .. } => self.restated || !taken,
            _ => false,
        }
    }
}

/// The compactions a replica made while it was not leading, and of those the
/// ones whose prefix swallowed the configuration entry in force, so that
/// D-029's revert floor — the configuration held at the new prefix's end —
/// is what the replica would revert to from there.
///
/// The second is the direct measure of what D-065 said would happen: the
/// floor, reached on 3 of 10 000 seeds before this and deferred to issue #56,
/// becomes a routine path on a follower. It is *observed*, not inferred: a
/// compaction that carried the prefix from `prev` to `through` swallowed a
/// configuration entry only when this server holds one at an index strictly
/// inside that step, `prev < index <= through`. The indices are the
/// `RaftConfig` records, which the core traces at the index of every
/// configuration entry it puts in force (`core.rs`, `adopt`); index 0 is the
/// initial configuration, which is no entry and can be swallowed by nothing.
///
/// The first build of this measure asked instead whether the server's *last*
/// `RaftConfig` index was at or below `through`. That holds for every
/// compaction by construction — `Raft::new` sets `membership_index` to
/// `snap_index` when the log holds no configuration entry, 0 at a first open —
/// so the count was a copy of the total under another name, and would have
/// read 100 % on a tree with D-029's floor deleted. It is the shape D-039
/// warns of, a measurement that is structural rather than observed; the
/// review of this slice caught it, and the figures it produced are struck
/// from D-078.
// PROPOSED(D-078): a follower compacts its log to its own applied index.
#[must_use]
pub fn follower_compactions(records: &[TraceRecord]) -> (usize, usize) {
    let mut leading: BTreeMap<u64, bool> = BTreeMap::new();
    let mut configs: BTreeMap<u64, BTreeSet<u64>> = BTreeMap::new();
    let mut prefix: BTreeMap<u64, u64> = BTreeMap::new();
    let mut restating = Restating::default();
    let (mut count, mut swallowed) = (0usize, 0usize);
    for record in records {
        restating.saw(record);
        match &record.event {
            TraceEvent::RaftRecovered { server, .. } => {
                leading.insert(*server, false);
            }
            TraceEvent::RaftTerm { server, role, .. } => {
                leading.insert(*server, *role == "leader");
            }
            TraceEvent::RaftLeader { server, .. } => {
                leading.insert(*server, true);
            }
            TraceEvent::RaftConfig { server, index, .. } if *index > 0 => {
                configs.entry(*server).or_default().insert(*index);
            }
            // A take leaves the prefix where it was until `maybe_compact` drops
            // it; an install and a re-statement stand in for one already gone
            // ([`LogShape`]'s own notes).
            TraceEvent::RaftSnapshot {
                server, last_index, ..
            } if restating.moves_the_prefix(&record.event) => {
                let at = prefix.entry(*server).or_default();
                *at = (*at).max(*last_index);
            }
            TraceEvent::RaftCompacted {
                server, through, ..
            } => {
                let at = prefix.entry(*server).or_default();
                let prev = std::mem::replace(at, (*at).max(*through));
                if !leading.get(server).copied().unwrap_or_default() {
                    count += 1;
                    swallowed += usize::from(configs.get(server).is_some_and(|set| {
                        set.iter().any(|index| *index > prev && index <= through)
                    }));
                }
            }
            _ => {}
        }
    }
    (count, swallowed)
}

impl Report {
    /// A report over a run another scenario drove: the node scenario's
    /// ([`crate::ranges`]), whose faults are its own and whose trace this scenario's
    /// checks are asked of.
    ///
    /// Everything the checks read is the run's: the records, the isolations it made,
    /// when it last healed, where it stopped, its clients' history, the ranges its
    /// configuration fixed and the map from a key to its range. What is *not* the
    /// run's is [`Report::schedule`], which is [`Schedule::none`] — the faults were
    /// not drawn by [`Schedule::draw`] — and the fields of this scenario's own arms
    /// (`trials_led_by_slowest`, `aimed_streams`), which are zero. No check reads
    /// any of them: the schedule is read for the servers' clocks alone, and those are the
    /// run's, for every server that the trace names (D-166).
    ///
    /// The run's end was the one exception until D-102: the liveness
    /// readings took it from the schedule, and [`Schedule::none`]'s total is zero, so
    /// every run handed here ended at the origin by that reading and D-086's
    /// exemption for a write pending at the end never applied to it. The end is the
    /// run's own now ([`Run::ended`]).
    // PROPOSED(D-076): the node scenario is checked by the checks D-071 keyed.
    // D-102: the run's end is the run's, not the schedule's.
    #[must_use]
    pub fn over_a_run(run: Run) -> Self {
        let Run {
            seed,
            variants,
            policy,
            header,
            records,
            last_heal,
            ended,
            isolations,
            history,
            clients,
            ranges,
            key_range,
            stopped,
        } = run;
        let refused: Vec<(u64, String)> = records
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::RaftRefused { server, reason } => Some((*server, reason.clone())),
                _ => None,
            })
            .collect();
        // D-166: the run may have more servers than this scenario's own, and its header has
        // the clock of each. The header of a trace written by hand knows no node.
        // The rate holds for the whole run, and it is all that the checks read. The offset is
        // right in every scenario but `lease::earlier_office`, where a clock starts again
        // (D-215): there it is the one from before.
        let servers = records
            .iter()
            .filter_map(|record| replica_of(&record.event))
            .fold(SERVERS, u64::max);
        let (skews, drifts) = (1..=servers)
            .map(|id| header.clock_of(node_of_server(id)).unwrap_or((0, 0)))
            .unzip();
        Self {
            seed,
            variants,
            policy,
            schedule: Schedule {
                drifts,
                skews,
                ..Schedule::none()
            },
            records,
            run: header,
            last_heal,
            ended,
            isolations,
            trials_led_by_slowest: 0,
            aimed_streams: 0,
            aimed_installs: 0,
            install_aims: Vec::new(),
            stream_aims: Vec::new(),
            refused,
            stopped,
            history,
            clients,
            ranges,
            key_range,
            // A run another scenario drove is `sim/ranges.rs`'s, and this says
            // `OneGroup` so that the follower-log bound is still asked of it.
            //
            // That is deliberate and it is *not* the same judgement as the one this
            // scenario's node cluster gets. `ranges::Report::check` calls
            // `self.checked.check()` and adds its own clauses; it does not opt out of
            // this one, so naming the cluster here is the whole of the decision.
            // Asking the bound there is safe and worth keeping: that scenario's node
            // has no follower compaction either, but it also has no client load worth
            // the name against this one: the review of this slice measured its largest
            // follower log at **66 entries over a hundred seeds and 74 over a
            // thousand** against the bound's 768 — a margin over ten times the figure,
            // barely growing with the tier, where this scenario's node reaches 610. A bound with that much room is a
            // tripwire rather than a claim about a mechanism, and a tripwire on a
            // scenario that should never approach it is worth having. The day it
            // tightens, the judgement moves to `ranges::Report::check` where the
            // scenario can make it for itself.
            // PROPOSED(D-082): the follower-log bound is the one-group server's, and
            // the node scenario's run is named `OneGroup` here so it keeps it.
            cluster: Cluster::OneGroup,
            aimed: Vec::new(),
            splits: SplitStats::default(),
        }
    }

    /// The trace as moirae JSONL, written from [`Report::records`] under the run's
    /// header now, when it is asked for, rather than at the end of every run; the
    /// bytes are the ones the simulator's own export writes (D-052).
    ///
    /// # Panics
    ///
    /// If the trace does not export to moirae v2.
    // PROPOSED(D-052): a scenario's moirae JSONL is written when it is asked for.
    #[must_use]
    pub fn jsonl(&self) -> String {
        // [`Report::cluster`] says `OneGroup` of the node runs that another scenario drove, so
        // the trace says which decoder it needs.
        let cluster = if self.traces_descriptors() {
            Cluster::Node
        } else {
            Cluster::OneGroup
        };
        self.run
            .to_moirae(&self.records, &Export::new(cluster.decoder()))
            .expect("the raft trace exports to moirae v2")
    }

    /// Whether some pair of servers' clocks drifted apart faster than the lease
    /// assumes on this seed.
    #[must_use]
    pub fn drift_exceeded(&self) -> bool {
        self.schedule.drift_exceeded()
    }

    /// Reads served by a lease.
    #[must_use]
    pub fn lease_reads(&self) -> usize {
        self.count(|e| matches!(e, TraceEvent::RaftRead { lease: true, .. }))
    }

    /// Reads served after a heartbeat round.
    #[must_use]
    pub fn read_index_reads(&self) -> usize {
        self.count(|e| matches!(e, TraceEvent::RaftRead { lease: false, .. }))
    }

    /// Times the guard stopped trusting a follower.
    #[must_use]
    pub fn lease_revokes(&self) -> usize {
        self.count(|e| matches!(e, TraceEvent::RaftLeaseRevoked { .. }))
    }

    /// Times a leader stepped down for want of a majority.
    #[must_use]
    pub fn quorum_losses(&self) -> usize {
        self.count(|e| matches!(e, TraceEvent::RaftQuorumLost { .. }))
    }

    /// Puts the Figure 8 drivers' bursts invoked on this run.
    #[must_use]
    pub fn burst_puts(&self) -> usize {
        self.count(
            |e| matches!(e, TraceEvent::ClientInvoke { client, .. } if client >> 32 == BURST >> 32),
        )
    }

    /// The span the run's records cover: the last record's time less the first's.
    ///
    /// It is what a rate is divided by, in place of the schedule's planned total —
    /// they agree on a run that finished, and a run stopped as a runaway is exactly
    /// the case where they would not.
    // PROPOSED(D-082): the measurements SHARD.md §12 asks of the sweeps.
    #[must_use]
    pub fn observed(&self) -> Duration {
        match (self.records.first(), self.records.last()) {
            (Some(first), Some(last)) => last.at.duration_since(first.at),
            _ => Duration::ZERO,
        }
    }

    /// Trace records per virtual second divided by the run's range count: the
    /// figure Stage B measures against [`TRACE_CAP`], which sizes the scenarios of
    /// Stages C to E.
    ///
    /// The numerator is the **whole** trace — every client operation, every
    /// `MessageSent` and `MessageDelivered`, the engine's records — and only a part
    /// of it is about a range at all, so this is an upper bound on any range's own
    /// rate and not that rate ([`Report::busiest_range_records_per_second`] is the
    /// observed one). A cap sized from this figure is sized conservatively, which
    /// is the direction to be wrong in.
    // PROPOSED(D-082): the measurements SHARD.md §12 asks of the sweeps.
    #[must_use]
    pub fn records_per_second_per_range(&self) -> f64 {
        let seconds = self.observed().as_secs_f64().max(f64::EPSILON);
        self.records.len() as f64 / self.ranges.len().max(1) as f64 / seconds
    }

    /// The records that name a range, counted for the busiest range, per observed
    /// virtual second: the rate a range's own records actually reach.
    // PROPOSED(D-082): the measurements SHARD.md §12 asks of the sweeps.
    #[must_use]
    pub fn busiest_range_records_per_second(&self) -> f64 {
        let seconds = self.observed().as_secs_f64().max(f64::EPSILON);
        records_by_range_of(&self.records)
            .into_values()
            .max()
            .unwrap_or(0) as f64
            / seconds
    }

    /// The messages the node's inbox dropped under its byte bound, by the kind it
    /// dropped and the range it was of: the coverage SHARD.md §12 asks each
    /// scenario to print.
    ///
    /// A drop costs a follower its timer reset and a leader a promise (§4), which
    /// is why the policy drops the noisiest pair's oldest heartbeat and never a
    /// message carrying entries or snapshot data (D-072). The count is printed, not
    /// asserted at zero: a bounded inbox that never dropped anything would say the
    /// bound was never reached, and what the bound is for is the tick at 1 000
    /// ranges where it is.
    // PROPOSED(D-082): the inbox's drops under its byte bound, printed.
    #[must_use]
    pub fn inbox_drops(&self) -> BTreeMap<(&'static str, u64), usize> {
        inbox_drops_of(&self.records)
    }

    /// Every apply's lag, in virtual time: from the `RaftCommit` that made a range's
    /// index committed on a node to that node's `RaftApply` of it, by range.
    ///
    /// SHARD.md §12's measurement, and §4's threshold is on the **median**: Q14's
    /// grouped applies are built if it exceeds one heartbeat interval, 20 ms. The
    /// sweep's disk latencies drive it — an apply is a synced batch — and on the
    /// node one `apply` task carries every range, so a range's lag is its own work
    /// plus whatever the task was doing for the others
    /// ([`Report::cross_range_apply_holds`]).
    ///
    /// A commit index advancing to `index` makes every index above the last one
    /// committed, so each of them is stamped with that record's time; a later
    /// commit over the same index — a restart resets the commit index, which is not
    /// persisted — restamps it, and the apply is measured from the stamp in force
    /// when it happened. An index applied with no commit of it in the trace before
    /// it contributes nothing rather than a guess.
    // PROPOSED(D-082): the apply lag per range, under the sweep's client load.
    #[must_use]
    pub fn apply_lags(&self) -> BTreeMap<u64, Vec<Duration>> {
        apply_lags_of(&self.records)
    }

    /// The median apply lag over every range of the run, and the median per range.
    ///
    /// `None` when nothing was both committed and applied, which is a run that put
    /// no work through any range.
    // PROPOSED(D-082): the apply lag per range, under the sweep's client load.
    #[must_use]
    pub fn median_apply_lag(&self) -> (Option<Duration>, BTreeMap<u64, Duration>) {
        let lags = self.apply_lags();
        let mut all: Vec<Duration> = Vec::new();
        let mut per_range = BTreeMap::new();
        for (range, mut of_range) in lags {
            all.extend(of_range.iter().copied());
            of_range.sort_unstable();
            if let Some(median) = median(&of_range) {
                per_range.insert(range, median);
            }
        }
        all.sort_unstable();
        (median(&all), per_range)
    }

    /// How long a range's ready apply waited through **another** range's apply job
    /// on the same node, in virtual time, over windows in which that node was up
    /// throughout.
    ///
    /// D-036's figure as far as this node can produce it. One `apply` task per node
    /// takes every range's jobs one at a time (Q14), so "one range's take holds the
    /// node's other ranges' applies" is the extreme case of a hold that exists
    /// whatever the job is. Until PROPOSED D-086 this node took no snapshot — the
    /// `snapshot` task was not wired to its host — so the take's own hold could not be
    /// measured here at all; it takes them now, D-086 records how the ordinary hold
    /// moved with the threshold, and the take's own hold goes to the owner with it.
    /// What is measured is the hold by an ordinary apply.
    ///
    /// The fold, over one node's applies in time order. For three consecutive applies
    /// at `t0 < t1 < t2` where the one at `t2` is of a different range than the one at
    /// `t1`, and `t2`'s entry became committed at `r <= t1`: the hold is
    /// `t1 - max(r, t0)` — the part of the job that ran from `t0` to `t1`, another
    /// range's, that the range applied at `t2` spent waiting with its own entry
    /// already committed.
    ///
    /// **A window in which the node crashed is not a hold, and is dropped.** Clamping
    /// to `t0` was once thought to rule a crash out, and it does not: a node that
    /// crashes just after `t0` and restarts before `t1` leaves two applies far apart
    /// with no work between them, and the gap is the node being dead, not one range
    /// holding another. The review of this slice found the maximum this fold reported
    /// was exactly that — seed 71, server 1, window 8.067849144 s to 8.640712611 s,
    /// with `NodeCrashed` at 8.068 s and `NodeRestarted` at 8.413 s inside it, 345 ms
    /// of the 573 spent down — and the next three maxima were the same shape. So a
    /// hold whose window holds a `NodeCrashed` or a `NodeRestarted` of that server is
    /// not counted, and the count of what was dropped is returned beside the holds,
    /// because a fold that quietly drops its input is a fold that says nothing.
    ///
    /// What is left is still an **upper bound on one job's hold and a lower bound on
    /// the wait's total**, because an apply's completion is all the trace carries.
    // PROPOSED(D-082): how long one range's applies hold the node's others.
    #[must_use]
    pub fn cross_range_apply_holds(&self) -> Vec<Duration> {
        self.cross_range_apply_holds_counted().0
    }

    /// The holds, and how many windows were dropped for holding a crash or a restart
    /// of their node.
    // PROPOSED(D-082): a window in which the node crashed is not a hold.
    #[must_use]
    pub fn cross_range_apply_holds_counted(&self) -> (Vec<Duration>, usize) {
        cross_range_apply_holds_of(&self.records)
    }

    /// Every peer frame this run's nodes sent, decoded: how many messages it
    /// carried and how many distinct ranges those messages were of.
    ///
    /// What says a frame between two nodes carries several ranges — the parameter
    /// four is fixed for (SHARD.md §12) — read off the frames themselves. A frame
    /// of the one-group codec counts as one message of one range, which is what it
    /// is.
    // PROPOSED(D-082): the batching claim is read off this sweep's own frames.
    #[must_use]
    pub fn frames_carried(&self) -> (BTreeMap<usize, usize>, BTreeMap<usize, usize>) {
        let mut messages: BTreeMap<usize, usize> = BTreeMap::new();
        let mut ranges: BTreeMap<usize, usize> = BTreeMap::new();
        for record in &self.records {
            let TraceEvent::MessageSent { payload, .. } = &record.event else {
                continue;
            };
            if ananke_shard::is_ranged(payload) {
                continue;
            }
            let carried = messages_of(payload);
            if carried.is_empty() {
                continue;
            }
            *messages.entry(carried.len()).or_default() += 1;
            let of: BTreeSet<u64> = carried.iter().map(|(range, _)| *range).collect();
            *ranges.entry(of.len()).or_default() += 1;
        }
        (messages, ranges)
    }

    /// How many of this run's peer frames carried messages of more than one range.
    // PROPOSED(D-082): the batching claim is read off this sweep's own frames.
    #[must_use]
    pub fn frames_of_several_ranges(&self) -> usize {
        let (_, ranges) = self.frames_carried();
        ranges
            .iter()
            .filter(|(carried, _)| **carried > 1)
            .map(|(_, frames)| *frames)
            .sum()
    }

    /// Snapshot actions traced on this run.
    // PROPOSED(D-082): what the node cluster does not reach yet, asserted absent.
    #[must_use]
    pub fn snapshot_actions(&self) -> usize {
        self.count(|e| matches!(e, TraceEvent::RaftSnapshot { .. }))
    }

    /// How many of this run's leader-relative arms hit the leader of the range they
    /// drew, and how many fired: the teeth of §11's env item 8.
    ///
    /// An arm on a node of four ranges draws a range and cuts off *that range's*
    /// leader. An arm that resolved "the leader" without the range would cut off
    /// whichever range elected last, which is a perfectly good fault and which no
    /// check of the run would report — so this is what reports it. The fold is a
    /// forward walk of the finished trace keeping the latest `RaftLeader` per range,
    /// which is not the backward windowed search the arm itself used.
    ///
    /// It is not asserted at one: a leadership change between the arm's read and its
    /// partition is ordinary, and on one group every arm aims at the only range there
    /// is. What the sweep asserts is a floor measured on the correct system.
    // PROPOSED(D-082): a leader-relative arm resolves its leader per range.
    #[must_use]
    pub fn arms_hit_their_ranges(&self) -> (usize, usize) {
        let mut hit = 0;
        for (range, server, at) in &self.aimed {
            let mut leader = None;
            for record in &self.records {
                if record.at > *at {
                    break;
                }
                if let TraceEvent::RaftLeader {
                    server: who,
                    range: of,
                    ..
                } = &record.event
                    && of == range
                {
                    leader = Some(*who);
                }
            }
            hit += usize::from(leader == Some(*server));
        }
        (hit, self.aimed.len())
    }

    /// The highest index any replica of this run appended, committed or applied.
    ///
    /// What says a core could not have asked for a snapshot action at all. Counting
    /// `RaftSnapshot` records alone would not: the node's `Host::snapshot` bumps a
    /// counter and traces nothing (`ananke_shard::server::Gaps`), so a take the node
    /// dropped on the floor would leave no record for a check to find and the
    /// absence would be asserted against a silence. The condition behind every
    /// action is the log's length against `snapshot_threshold`, and that the trace
    /// does carry.
    // PROPOSED(D-082): what the node cluster does not reach yet, asserted absent.
    #[must_use]
    pub fn highest_index(&self) -> u64 {
        highest_index_of(&self.records)
    }
}

/// The middle value of a sorted slice, the lower of the two when it is even.
// D-095: the whole-trace readings as functions over a prefix, so the
// equivalence test in `sim/tests/node.rs` can hold the incremental folds to them.
/// The apply lag per range over `records` from the first: the whole-trace reading
/// [`Report::apply_lags`] takes, kept as the reference the incremental
/// [`crate::folds::ApplyLagFold`] is held to (D-095).
#[must_use]
pub fn apply_lags_of(records: &[TraceRecord]) -> BTreeMap<u64, Vec<Duration>> {
    let mut committed: BTreeMap<(u64, u64), (u64, BTreeMap<u64, Instant>)> = BTreeMap::new();
    let mut lags: BTreeMap<u64, Vec<Duration>> = BTreeMap::new();
    for record in records {
        match &record.event {
            TraceEvent::RaftCommit {
                server,
                range,
                index,
                ..
            } => {
                let (highest, at) = committed.entry((*server, *range)).or_default();
                for i in (*highest + 1)..=*index {
                    at.insert(i, record.at);
                }
                *highest = (*highest).max(*index);
            }
            TraceEvent::RaftApply {
                server,
                range,
                index,
                ..
            } => {
                if let Some((_, at)) = committed.get(&(*server, *range))
                    && let Some(committed_at) = at.get(index)
                    && record.at >= *committed_at
                {
                    lags.entry(*range)
                        .or_default()
                        .push(record.at.duration_since(*committed_at));
                }
            }
            _ => {}
        }
    }
    lags
}

/// The cross-range holds over `records` from the first, in two passes: the
/// whole-trace reading [`Report::cross_range_apply_holds_counted`] takes, kept as the
/// reference the one-pass [`crate::folds::CrossRangeHoldFold`] is held to
/// (D-095).
#[must_use]
pub fn cross_range_apply_holds_of(records: &[TraceRecord]) -> (Vec<Duration>, usize) {
    // Every crash and restart, by the node that suffered it, in time order.
    let mut downs: BTreeMap<u64, Vec<Instant>> = BTreeMap::new();
    for record in records {
        let node = match &record.event {
            TraceEvent::NodeCrashed { node } | TraceEvent::NodeRestarted { node } => {
                u64::from(node.get())
            }
            _ => continue,
        };
        downs.entry(node).or_default().push(record.at);
    }
    let mut committed: BTreeMap<(u64, u64), (u64, BTreeMap<u64, Instant>)> = BTreeMap::new();
    // The two most recent applies on each node: (t0, t1) with t1's range.
    let mut last: BTreeMap<u64, (Option<Instant>, Instant, u64)> = BTreeMap::new();
    let mut holds = Vec::new();
    let mut dropped = 0usize;
    for record in records {
        match &record.event {
            TraceEvent::RaftCommit {
                server,
                range,
                index,
                ..
            } => {
                let (highest, at) = committed.entry((*server, *range)).or_default();
                for i in (*highest + 1)..=*index {
                    at.insert(i, record.at);
                }
                *highest = (*highest).max(*index);
            }
            TraceEvent::RaftApply {
                server,
                range,
                index,
                ..
            } => {
                if let Some(&(t0, t1, of)) = last.get(server)
                    && of != *range
                    && let Some((_, at)) = committed.get(&(*server, *range))
                    && let Some(&ready) = at.get(index)
                    && ready <= t1
                {
                    let from = match t0 {
                        Some(t0) if t0 > ready => t0,
                        _ => ready,
                    };
                    // A node's own server id is its node id in these scenarios
                    // (`node_of_server`), so the crash records are looked up by it.
                    let crashed = downs
                        .get(server)
                        .is_some_and(|at| at.iter().any(|&a| a >= from && a <= t1));
                    if crashed {
                        dropped += 1;
                    } else {
                        holds.push(t1.duration_since(from));
                    }
                }
                let t0 = last.get(server).map(|&(_, t1, _)| t1);
                last.insert(*server, (t0, record.at, *range));
            }
            _ => {}
        }
    }
    (holds, dropped)
}

/// The inbox's drops over `records`, by kind and range: [`Report::inbox_drops`]'s
/// reading, the reference for [`crate::folds::NodeCoverageFold`] (D-095).
#[must_use]
pub fn inbox_drops_of(records: &[TraceRecord]) -> BTreeMap<(&'static str, u64), usize> {
    let mut by: BTreeMap<(&'static str, u64), usize> = BTreeMap::new();
    for record in records {
        if let TraceEvent::RaftInboxDropped { range, kind, .. } = &record.event {
            *by.entry((kind, *range)).or_default() += 1;
        }
    }
    by
}

/// The highest index any append, commit or apply in `records` names:
/// [`Report::highest_index`]'s reading, the reference for
/// [`crate::folds::NodeCoverageFold`] (D-095).
#[must_use]
pub fn highest_index_of(records: &[TraceRecord]) -> u64 {
    records
        .iter()
        .filter_map(|record| match &record.event {
            TraceEvent::RaftAppend { index, .. }
            | TraceEvent::RaftCommit { index, .. }
            | TraceEvent::RaftApply { index, .. } => Some(*index),
            _ => None,
        })
        .max()
        .unwrap_or(0)
}

/// Records per range over `records`, by [`range_of`]: what
/// [`Report::busiest_range_records_per_second`] reads, the reference for
/// [`crate::folds::NodeCoverageFold`] (D-095).
#[must_use]
pub fn records_by_range_of(records: &[TraceRecord]) -> BTreeMap<u64, usize> {
    let mut by_range: BTreeMap<u64, usize> = BTreeMap::new();
    for record in records {
        if let Some(range) = range_of(&record.event) {
            *by_range.entry(range).or_default() += 1;
        }
    }
    by_range
}

fn median(sorted: &[Duration]) -> Option<Duration> {
    if sorted.is_empty() {
        return None;
    }
    Some(sorted[(sorted.len() - 1) / 2])
}

/// The range a record about a replica names, and `None` for a record about
/// something else: a node's store (`RaftRefused`, `RaftAdopted`,
/// `RaftServerFailed`), the network, a client or the simulator itself.
///
/// The `Raft*` kinds about a replica: the twenty-three D-069 gave a `range`, the
/// three it adds carrying one, and those added since. A kind a later stage adds
/// joins this list; the moirae export's exhaustive `convert` is what says one
/// exists.
#[must_use]
pub fn range_of(event: &TraceEvent) -> Option<u64> {
    match event {
        TraceEvent::RaftTerm { range, .. }
        | TraceEvent::RaftVote { range, .. }
        | TraceEvent::RaftLeader { range, .. }
        | TraceEvent::RaftAppend { range, .. }
        | TraceEvent::RaftTruncate { range, .. }
        | TraceEvent::RaftCommit { range, .. }
        | TraceEvent::RaftApply { range, .. }
        | TraceEvent::RaftConfig { range, .. }
        | TraceEvent::RaftSnapshot { range, .. }
        | TraceEvent::RaftRead { range, .. }
        | TraceEvent::RangeDescriptorRead { range, .. }
        // D-166: a collector's descriptor read, answered or refused.
        | TraceEvent::RangeCollectionAnswered { range, .. }
        | TraceEvent::RangeCollectionRefused { range, .. }
        // D-166: and the hold that its own collection takes of a replica.
        | TraceEvent::RangeCollectionHeld { range, .. }
        | TraceEvent::RangeCollectionReleased { range, .. }
        | TraceEvent::RaftLeaseRevoked { range, .. }
        | TraceEvent::RaftTransfer { range, .. }
        | TraceEvent::RaftHandOver { range, .. }
        | TraceEvent::RaftHandOverEnded { range, .. }
        | TraceEvent::RaftQuorumLost { range, .. }
        | TraceEvent::RaftRecovered { range, .. }
        | TraceEvent::RaftProposed { range, .. }
        | TraceEvent::RaftInboxDropped { range, .. }
        | TraceEvent::RaftCompacted { range, .. }
        | TraceEvent::RaftReseeded { range, .. }
        | TraceEvent::RaftSnapshotResumed { range, .. }
        | TraceEvent::RaftProgressReset { range, .. }
        // D-212: a re-seeded follower counts behind a fence.
        | TraceEvent::RaftFenced { range, .. }
        | TraceEvent::RaftReseedSettled { range, .. }
        | TraceEvent::RaftSnapshotDeleted { range, .. }
        | TraceEvent::RaftSnapshotReused { range, .. }
        | TraceEvent::RaftSnapshotStreams { range, .. }
        // D-110: the leader's half of the overlap rule (#180's review, N8).
        | TraceEvent::RaftSnapshotOverlapped { range, .. }
        | TraceEvent::RaftSnapshotRestream { range, .. }
        // PROPOSED(D-127): the resend bound's give-up is traced.
        | TraceEvent::RaftSnapshotGaveUp { range, .. }
        // D-238: a slot whose stream stands still goes to one that asks.
        | TraceEvent::RaftSnapshotSlotPassed { range, .. }
        // D-216: what stands in the part of the span that an install gave up.
        | TraceEvent::RaftSnapshotLeft { range, .. }
        // D-220: a job and an install of one range, one of which waited.
        | TraceEvent::RaftSwitchWaited { range, .. }
        | TraceEvent::RaftMatchStarted { range, .. }
        | TraceEvent::RaftLearnerRound { range, .. }
        | TraceEvent::RaftChangeAccepted { range, .. }
        // D-245: a change whose new server is silent is given up.
        | TraceEvent::RaftChangeGivenUp { range, .. } => Some(*range),
        _ => None,
    }
}

/// The range a key is served by. The scenario fixes its ranges and a client takes
/// its key's range from that fixed map (SHARD.md, Stage B); while a node runs one
/// group every key is in it.
// PROPOSED(D-071): the write bound is asked per key, of a range with a majority.
#[must_use]
pub fn range_of_key(_key: &Bytes) -> u64 {
    SINGLE_GROUP
}

/// The structure of what SHARD.md §8's trace carries, over a run's records: the
/// oracle of the payload the checks of §8 will read, which nothing in the tree read
/// before it. Every check of §8 is keyed by range and reads `key`, `effect` and a
/// read's `applied`; until those checks arrive a field stamped wrong is a field
/// nothing sees, and the three mutations this fold was written against — a wrong
/// range on one event kind, `applied` for a configuration entry, a single-key apply
/// with its `key` dropped — passed every tier without it.
///
/// Four checks over the records the run already walks, each naming the record it
/// fails on:
///
/// - every `Raft*` record about a replica carries one of `hosted`, the ranges the
///   run's configuration fixed — [`SINGLE_GROUP`] alone while a server runs one
///   group, four of them on a node (D-069, D-076). The three events about a node's
///   *store* —
///   `RaftRefused`, `RaftAdopted`, `RaftServerFailed` — carry none, which their
///   types say, so there is nothing to fold for them;
/// - a [`TraceEvent::RaftApply`] with [`ApplyEffect::Applied`] carries the key it
///   executed, and one with [`ApplyEffect::None`] — a no-op, a configuration entry,
///   a command naming no key — carries none. The other five effects belong to §3's
///   re-check and to §5's and §6's range commands and no apply of this stage can
///   produce one (`node.rs`), so one here is a stamp from nowhere and fails too;
///   the stage that emits them widens this arm;
/// - a [`TraceEvent::RaftRead`]'s `applied` is at or above its read index: the core
///   holds a confirmed read until `applied >= index` (`core.rs`), and the value and
///   the index come from one engine version, so a record saying otherwise says the
///   read was served from a state older than the index it claims.
/// - a [`TraceEvent::RangeDescriptorRead`] also requires the serving engine version's
///   applied index to reach the confirmed read index, for both lease and read-index reads,
///   and so does a [`TraceEvent::RangeCollectionAnswered`], the same read served to a
///   collector (D-166).
///
/// # Errors
///
/// The first record that violates one of these checks.
// PROPOSED(D-069): the payload of SHARD.md §8's trace has an oracle here.
pub fn payload_is_well_formed(records: &[TraceRecord], hosted: &[u64]) -> Result<(), String> {
    // The ranges the run hosts: configuration's, and every right half a split's apply
    // creates (SHARD.md §5; D-100), named anywhere in the run and not only before
    // the record. A node crashed with a split's batch durable and its `RangeSplit` not yet
    // traced restates the right half at its next start, log first and descriptor last,
    // before any node has traced the split: seed 88 of the sharded sweep under `NoPreVote`
    // (D-113).
    let mut hosted: BTreeSet<u64> = hosted.iter().copied().collect();
    for record in records {
        match &record.event {
            TraceEvent::RangeSplit { right: range, .. }
            | TraceEvent::RangeCreated { range, .. }
            | TraceEvent::RangeDescriptor { range, .. } => {
                hosted.insert(*range);
            }
            _ => {}
        }
    }
    for record in records {
        let range = range_of(&record.event);
        if let Some(range) = range
            && !hosted.contains(&range)
        {
            return Err(format!(
                "the trace's payload: a replica's record carries range {range}, which is not \
                 one of the ranges {hosted:?} this run hosts: {:?}",
                record.event
            ));
        }
        match &record.event {
            TraceEvent::RaftApply {
                server,
                index,
                key,
                effect,
                ..
            } => match effect {
                ApplyEffect::Applied if key.is_none() => {
                    return Err(format!(
                        "the trace's payload: server {server}'s apply of {index} is `applied` \
                         and names no key"
                    ));
                }
                ApplyEffect::None if key.is_some() => {
                    return Err(format!(
                        "the trace's payload: server {server}'s apply of {index} is `none` and \
                         names the key {key:?}"
                    ));
                }
                // D-097: the apply check's refusal, which names its key.
                ApplyEffect::OutOfSpan if key.is_none() => {
                    return Err(format!(
                        "the trace's payload: server {server}'s apply of {index} is \
                         `out_of_span` and names no key"
                    ));
                }
                // D-098: a range command's effects, which name no key — a
                // `MetaUpdate` took effect, or applied as nothing.
                ApplyEffect::Took | ApplyEffect::Refused if key.is_some() => {
                    return Err(format!(
                        "the trace's payload: server {server}'s apply of {index} is `{}` \
                         and names the key {key:?}, where a range command names none",
                        effect.as_str()
                    ));
                }
                ApplyEffect::Applied
                | ApplyEffect::None
                | ApplyEffect::OutOfSpan
                | ApplyEffect::Took
                | ApplyEffect::Refused => {}
                other => {
                    return Err(format!(
                        "the trace's payload: server {server}'s apply of {index} is `{}`, which \
                         belongs to a stage this one does not run",
                        other.as_str()
                    ));
                }
            },
            TraceEvent::RangeDescriptorRead {
                server,
                range,
                index,
                applied,
                ..
            }
            | TraceEvent::RangeCollectionAnswered {
                server,
                range,
                index,
                applied,
                ..
            } if applied < index => {
                return Err(format!(
                    "the trace's payload: server {server} served range {range}'s descriptor at index {index} from applied index {applied}"
                ));
            }
            TraceEvent::RaftRead {
                server,
                index,
                applied,
                key,
                ..
            } if applied < index => {
                return Err(format!(
                    "the trace's payload: server {server} served a read of {key:?} at index \
                     {index} from an engine version whose applied index is {applied}"
                ));
            }
            _ => {}
        }
    }
    Ok(())
}

/// The messages one delivered payload carries, each with the range it is about.
///
/// A one-group server's frame is one message of [`SINGLE_GROUP`]; a node's frame is
/// a batch, several messages each tagged with its range (D-072). A payload that is
/// neither — a client's request, a packet the network mangled — carries none.
// PROPOSED(D-076): the trace's checks read a batch frame's messages.
#[must_use]
pub fn messages_of(payload: &Bytes) -> Vec<(u64, Message)> {
    // The one-group frame is tried first, and the order is not a preference: the two
    // codecs' first bytes collide. A batch frame's version is 1 and `ananke-raft`'s
    // tag 1 is a pre-vote, so a pre-vote frame — 33 bytes of `1 | from | term |
    // last index | last term` — parses as a batch frame of two messages the codec
    // then refuses, and read batch-first every pre-vote delivery of every one-group
    // scenario would reset no timer at all. It cannot go the other way: a batch
    // frame's first byte is 1, a pre-vote is exactly 33 bytes, `Frame::decode`
    // refuses trailing bytes, and the smallest batch frame is 34 — its five-byte
    // header, a twelve-byte tag and a message of at least seventeen. The node
    // scenario's sweep pins that direction
    // (`no_batch_frame_of_the_node_parses_as_a_frame_of_the_one_group_server`).
    // PROPOSED(D-076): a payload is a one-group frame when it parses as one, and a
    // batch frame otherwise.
    if let Ok(frame) = Frame::decode(payload.clone()) {
        return vec![(SINGLE_GROUP, frame.message)];
    }
    match ananke_shard::decode(payload) {
        Ok(decoded) => decoded
            .messages
            .into_iter()
            .map(|tagged| (tagged.range.get(), tagged.frame.message))
            .collect(),
        Err(_) => Vec::new(),
    }
}

/// A leader traces one [`TraceEvent::RaftMatchStarted`] per (range, leader, term,
/// follower, incarnation) *per tracking window*: the rule the event's own
/// definition states — the *first* rise of `matched` under the store incarnation
/// the follower's answer carried (SHARD.md §8) — folded per run, so that a leader
/// emitting one on every rise is seen.
///
/// The rule is a *replica's*, and so is every map here: the leader is the record's
/// node **and the range the record names**, and its term is the latest term record
/// of that replica. Keyed by the node alone — as this fold was written, when a node
/// ran one group — a node leading four ranges reads whichever range's term record
/// came last for all four, and one leader's four first rises under one follower
/// collapse into one key. The node scenario's sweep fails on every seed under that
/// key and no one-range sweep can tell the two apart (D-076).
///
/// A window is one stretch of one replica's leader tracking one follower. It opens
/// at the leader's term, and where the leader *begins tracking the follower
/// afresh*: `on_change` re-inserts a `Progress` with `incarnation: None` and
/// `match_started: false` for every target server outside the voters in force
/// (core.rs:2074-2103). That is a voter removed and re-added inside one
/// leadership, which the correct system does and which issue #81 caught on
/// membership seed 7205 — leader 3 of term 2 grew to {1, 2, 3, 4, 5}, shrank to
/// {1, 2, 3} and grew again, and server 4's match rose from zero a second time
/// under the incarnation it had never left.
///
/// A change of the follower's incarnation clears the flag too (core.rs:1845). A
/// change to a store's own number is deliberately *not* a window: it changes the
/// key's own incarnation, so a repeat under one key means that number came back
/// after another store's. No store of the correct system takes a number already
/// used — a fresh store is incarnation 1 and a re-seed draws `next_u64().max(2)`
/// (node.rs:2327) — so such a repeat is D-042's window, a delayed success from the
/// store the leader has moved past, which SHARD.md §8 says is the case D-042 names
/// the step to take for and not a bound to widen.
///
/// **A change to 0 is read by what could have sent it.** 0 is no store's number: a
/// node stamps it on an answer for a replica it holds no store of, a placeholder's
/// (`ServerHost::unheld`, D-109) or a refused server's (D-042), and a store
/// stamps its own. So a store's number *can* repeat around a 0 on the correct system:
/// D-042's own consequences name it, "a rejection stamped 0 that is delayed past the
/// install is a change too", which forgets the follower's progress for a round trip.
/// The store's next answer is a change back, the leader records the same number
/// again, and the rise after it is the first rise after that record, which is what
/// SHARD.md §8's `RaftMatchStarted` says it is. Seed 8934 of the sharded sweep is the
/// shape: node 2's placeholder of range 43 answered, node 2's split made the store,
/// the store's first answer overtook the placeholder's, and leader 1 traced a rise, a
/// reset to 0, a reset back and a rise under the one number. (This comment said a
/// retired incarnation could not repeat; that seed is what falsified it.
/// D-113 §5.)
///
/// What tells that from a store that lost its state is whether the follower holds a
/// store when the leader reads the 0. If it does, the 0 is older than the store, a
/// delayed answer, and the leader is tracking the follower afresh: a window. If its
/// last word was a refusal, the 0 is the refused server's own and nothing has replaced
/// what it lost, so a number that then comes back is a store that lost its state and
/// opened again as if whole. That is how `RefusalNotDurable` is caught on 54 of a
/// thousand raft seeds, every one of them by this fold, which is what
/// `a_server_whose_refusal_is_not_durable_is_caught` asserts from the thousand-seed
/// tier (D-056); `seed_21_a_refused_followers_zero_opens_no_window` holds it at every
/// tier. The trace says a store is held from the follower's `RaftRecovered`,
/// `RangeCreated` or an install's `RaftSnapshot` (`taken: false`, traced before the
/// install's answer goes) to its node's next `RaftRefused` or its `RangeRemoved`. A
/// store that stamped 0 on a live answer would be read as a delayed one here; none
/// does, `stamp` and `send_message` taking the number from the store that answers.
///
/// A fresh tracking is read in the trace by *refining* what SHARD.md §8 recognises
/// (SHARD.md:1358-1364): §8 takes a `RaftChangeAccepted` of the leader whose
/// `voters` include `n` as a re-admission on its own, and attaches "while its
/// configuration in force includes `n`" to its `RaftLeader` alternative instead.
/// Three conditions narrow that to exactly the accepts at which `on_change`
/// re-inserts a `Progress`, each one a branch it returns from first:
///
/// - The follower is outside the leader's own configuration in force, its latest
///   `RaftConfig` of that range: `on_change` takes as learners the targets outside
///   `membership.voters` and no others (core.rs:2074-2077).
/// - That configuration is not joint: a change accepted with `new_voters` in force
///   is answered from that branch and never reaches the learners (core.rs:2067).
/// - The accept is not a repeat of the change already in flight, which the core
///   holds through its catch-up phase and accepts again without re-tracking
///   anything (core.rs:2065, D-029) — the scenario's operator repeats it. Two
///   accepts of one target are one window while no `RaftConfig` of the leader's
///   and no term record of its own falls between them: `append_joint` traces the
///   first and ends the phase, and `become_leader` and `become_follower` clear the
///   change without tracing a configuration at all (core.rs:1410, core.rs:1680),
///   which the leader's own `RaftTerm` is what shows.
///
/// The counters cannot see any of this: dropping the `match_started` clause from
/// the core's guard raises this sweep's count from 1 840 to 63 164 at a hundred
/// seeds, on every one of which a match start is still seen, with every seed still
/// green. Measured on this tree, the mutation planted and this fold silenced.
///
/// # Errors
///
/// The first repeat, naming the leader, the term, the follower and the incarnation.
// PROPOSED(D-069): `RaftMatchStarted` is the first rise, and this is what says so.
// PROPOSED(D-076): the fold is keyed by `(range, leader, term, follower,
// incarnation)`.
// PROPOSED(D-079): per tracking window, so that a re-added voter's fresh progress
// is a fresh first rise (issue #81).
// D-113: a 0 read while the follower holds a store is a delayed answer, and
// opens a window; a refused follower's 0 does not.
pub fn match_starts_are_first_rises(records: &[TraceRecord]) -> Result<(), String> {
    // (range, server): the replicas whose store the trace says is there.
    let mut stores: BTreeSet<(u64, u64)> = BTreeSet::new();
    let mut terms: BTreeMap<(u64, u64), u64> = BTreeMap::new();
    // Each replica's configuration as its own `RaftConfig` states it: the voters
    // in force, and whether it is joint.
    let mut in_force: BTreeMap<(u64, u64), (BTreeSet<u64>, bool)> = BTreeMap::new();
    // The voters of the change a leader last accepted with no configuration and no
    // term record of its own traced since.
    let mut last_accepted: BTreeMap<(u64, u64), Vec<u64>> = BTreeMap::new();
    // How many times a leader has begun tracking a follower afresh.
    let mut windows: BTreeMap<(u64, u64, u64), u64> = BTreeMap::new();
    let mut started: BTreeSet<(u64, u64, u64, u64, u64, u64)> = BTreeSet::new();
    for record in records {
        let node = record.node.map_or(0, |node| u64::from(node.get()));
        match &record.event {
            TraceEvent::RaftRecovered { server, range, .. }
            | TraceEvent::RaftSnapshot {
                server,
                range,
                taken: false,
                ..
            } => {
                stores.insert((*range, *server));
            }
            TraceEvent::RangeCreated { range, .. } => {
                stores.insert((*range, node));
            }
            TraceEvent::RangeRemoved { range, .. } => {
                stores.remove(&(*range, node));
            }
            TraceEvent::RaftRefused { server, .. } => {
                stores.retain(|(_, on)| on != server);
            }
            _ => {}
        }
        match &record.event {
            TraceEvent::RaftTerm {
                server,
                range,
                term,
                ..
            }
            | TraceEvent::RaftRecovered {
                server,
                range,
                term,
                ..
            } => {
                terms.insert((*range, *server), *term);
                // Taking office and stepping down both clear the core's change
                // (core.rs:1410, core.rs:1680) without tracing a configuration, so
                // the catch-up phase a repeat would fall in ends here too.
                last_accepted.remove(&(*range, *server));
            }
            TraceEvent::RaftConfig {
                server,
                range,
                old,
                joint,
                ..
            } => {
                in_force.insert((*range, *server), (old.iter().copied().collect(), *joint));
                last_accepted.remove(&(*range, *server));
            }
            TraceEvent::RaftChangeAccepted { range, voters, .. } => {
                if let Some((voters_in_force, joint)) = in_force.get(&(*range, node))
                    && !joint
                    && last_accepted.get(&(*range, node)) != Some(voters)
                {
                    for follower in voters.iter().filter(|s| !voters_in_force.contains(s)) {
                        *windows.entry((*range, node, *follower)).or_default() += 1;
                    }
                }
                last_accepted.insert((*range, node), voters.clone());
            }
            // The same change asked for again is another one from here on.
            // D-245: a change whose new server is silent is given up.
            TraceEvent::RaftChangeGivenUp { range, .. } => {
                last_accepted.remove(&(*range, node));
            }
            TraceEvent::RaftProgressReset {
                range,
                follower,
                incarnation: 0,
                ..
            } if stores.contains(&(*range, *follower)) => {
                *windows.entry((*range, node, *follower)).or_default() += 1;
            }
            TraceEvent::RaftMatchStarted {
                range,
                follower,
                incarnation,
                matched,
                ..
            } => {
                let term = terms.get(&(*range, node)).copied().unwrap_or_default();
                let window = windows
                    .get(&(*range, node, *follower))
                    .copied()
                    .unwrap_or_default();
                if !started.insert((*range, node, term, *follower, *incarnation, window)) {
                    return Err(format!(
                        "match starts: leader {node} of term {term} of group {range} traced a \
                         second first rise of {follower}'s match under incarnation \
                         {incarnation} (at {matched}), with nothing between them that began \
                         the tracking afresh"
                    ));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// The voters of a configuration in force: its one set, and while it is joint the new
/// side's beside it.
// D-186: the majority is the configuration in force's, as an election counts it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Voters {
    old: BTreeSet<u64>,
    new: Option<BTreeSet<u64>>,
}

impl Voters {
    /// One set, as a descriptor or a creation names it.
    fn of(voters: &[u64]) -> Self {
        Self {
            old: voters.iter().copied().collect(),
            new: None,
        }
    }

    /// Every voter, on either side.
    fn all(&self) -> BTreeSet<u64> {
        let new = self.new.iter().flatten();
        self.old.iter().chain(new).copied().collect()
    }

    /// Whether the voters `counts` accepts are a majority on each side.
    fn majority(&self, counts: impl Fn(u64) -> bool) -> bool {
        let of = |side: &BTreeSet<u64>| {
            side.iter().filter(|&&voter| counts(voter)).count() * 2 > side.len()
        };
        of(&self.old) && self.new.as_ref().is_none_or(of)
    }
}

/// Whether a voter that holds no replica of its range counts as able to help elect
/// ([`Report::electorates_in`]). It has a placeholder at most and votes for nobody (Q22).
// D-239
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Unheld {
    /// It does, as the majority rule has it, by which the checks about time ask a range or let it
    /// be ([`Report::ranges_with_a_majority_up`]).
    Counts,
    /// It does not. This is asked for a move alone, whose operator only a leader can answer.
    DoesNot,
}

/// What the majority rule finds of one range ([`Report::ranges_with_a_majority_up`]).
// D-186: the majority is the configuration in force's, as an election counts it.
struct Electorate {
    /// Whether some server leads the voters it needs, or could be elected by them.
    live: bool,
    /// The voters that could neither be elected nor help elect.
    impaired: BTreeSet<u64>,
    /// Why each of them could not.
    // D-239
    why: BTreeMap<u64, &'static str>,
    /// Whether its able servers state different voters, so that their logs were compared.
    // D-166: a report says what the rule had to judge.
    disputed: bool,
}

/// What one replica's log looks like as the trace tells it, and whether the
/// replica was leading when it looked that way.
///
/// The core keeps the entries past its compacted prefix in memory (D-025), so the
/// length is `last - snap`: `last` moves on an append and on a truncation, and
/// `snap` on a compaction and on a snapshot restated or installed.
///
/// A *take* does not move it. `RaftSnapshot { taken: true }` says a checkpoint was
/// written, not that the log was cut: the core still holds the prefix until
/// `maybe_compact` drops it, which a leader does only once every follower's match
/// is past it (D-037), and the compaction is what `RaftCompacted` reports. The
/// first build of this fold moved `snap` there too, and so read the log as shorter
/// than the core held it for the window between the two — on 27 of 1 000 raft
/// seeds, by as much as 12 entries. The maximum was unaffected, but under-reading
/// is the wrong direction for a bound, so a take is no longer counted here.
///
/// A *re-stated* take is the other way round: the prefix it names really is gone
/// from the store by then, whether the record under it was a take's or an
/// install's, so it does move `snap`. [`Restating`] is what tells the two apart,
/// and it is the same rule the compaction counters read.
// PROPOSED(D-078): Stage B's exit measures the largest in-memory log of any
// follower replica.
#[derive(Clone, Copy, Default)]
struct LogShape {
    snap: u64,
    last: u64,
    leading: bool,
}

impl LogShape {
    fn len(self) -> u64 {
        self.last.saturating_sub(self.snap)
    }
}

/// Folds every replica's log shape over the trace, calling `saw` after each
/// record that changed one, with the server and its shape.
// PROPOSED(D-078): Stage B's exit measures the largest in-memory log of any
// follower replica.
fn fold_logs(
    records: &[TraceRecord],
    mut saw: impl FnMut(u64, LogShape) -> Result<(), String>,
) -> Result<(), String> {
    let mut shapes: BTreeMap<u64, LogShape> = BTreeMap::new();
    let mut restating = Restating::default();
    for record in records {
        restating.saw(record);
        let server = match &record.event {
            TraceEvent::RaftAppend { server, .. }
            | TraceEvent::RaftTruncate { server, .. }
            | TraceEvent::RaftCompacted { server, .. }
            | TraceEvent::RaftSnapshot { server, .. }
            | TraceEvent::RaftRecovered { server, .. }
            | TraceEvent::RaftTerm { server, .. }
            | TraceEvent::RaftLeader { server, .. } => *server,
            _ => continue,
        };
        let shape = shapes.entry(server).or_default();
        match &record.event {
            TraceEvent::RaftAppend { index, .. } => shape.last = shape.last.max(*index),
            // A restatement re-states the durable log as a truncation to one past
            // its end, then the snapshot, then the entries; a conflict truncates.
            TraceEvent::RaftTruncate { from_index, .. } => {
                shape.last = from_index.saturating_sub(1).max(shape.snap);
            }
            // A prefix only ever moves forward: `maybe_compact` compacts to an
            // index past `snap_index` or returns. `max` rather than assignment so
            // the fold says that rather than relying on it.
            TraceEvent::RaftCompacted { through, .. } => {
                shape.snap = shape.snap.max(*through);
                shape.last = shape.last.max(*through);
            }
            // An install and a re-statement stand in for a prefix the log no
            // longer holds; a live take leaves the log as it was ([`Restating`]).
            TraceEvent::RaftSnapshot { last_index, .. }
                if restating.moves_the_prefix(&record.event) =>
            {
                shape.snap = shape.snap.max(*last_index);
                shape.last = shape.last.max(shape.snap);
            }
            // A restart begins as a follower, whatever the last incarnation was.
            TraceEvent::RaftRecovered { .. } => shape.leading = false,
            TraceEvent::RaftTerm { role, .. } => shape.leading = *role == "leader",
            TraceEvent::RaftLeader { .. } => shape.leading = true,
            _ => {}
        }
        let shape = *shape;
        saw(server, shape)?;
    }
    Ok(())
}

/// Every compaction is at or below an index the compacting server knew committed
/// (D-065): a follower compacts to its own applied index, and on the correct
/// system a follower's applied index never passes its commit index, so the prefix
/// it drops holds nothing uncommitted.
///
/// This is the assertion D-065 asks for, and it is the one the leader's rule has
/// always met too — a take is at the applied index, which is at or below the
/// commit index — so it is asked of every server, not only of followers.
///
/// # Errors
///
/// The first compaction past what its server knew committed.
// PROPOSED(D-078): a follower compacts its log to its own applied index.
pub fn compaction_stays_committed(records: &[TraceRecord]) -> Result<(), String> {
    let mut committed: BTreeMap<u64, u64> = BTreeMap::new();
    for record in records {
        match &record.event {
            TraceEvent::RaftCommit { server, index, .. } => {
                let seen = committed.entry(*server).or_default();
                *seen = (*seen).max(*index);
            }
            // An install's prefix, and a re-statement standing in for one, is
            // committed by construction: a leader streams only what it had
            // committed, and the receiver traced no commit of its own for those
            // indices, so without this arm the check would fail on the correct
            // system. A **take** is a different matter, and is excluded: its
            // `last_index` is the taker's *applied* index, the very quantity
            // `ApplyBeforeCommit` corrupts, so a take raising this floor would
            // hand the oracle its bound from the bug it watches for. Raising the
            // floor a compaction is compared against is the only way a check of
            // this shape can hide anything — the reasoning D-078 first recorded
            // here had that backwards, and the review of this slice caught it.
            //
            // Measured, not assumed: with the arm narrowed, `ApplyBeforeCommit`
            // is still caught on 999 of 1 000 seeds, first seed 0 with the same
            // message, and the correct system still passes every seed. Nothing
            // was masked; the weakening was latent.
            TraceEvent::RaftSnapshot {
                server,
                last_index,
                taken: false,
                ..
            } => {
                let seen = committed.entry(*server).or_default();
                *seen = (*seen).max(*last_index);
            }
            TraceEvent::RaftCompacted {
                server, through, ..
            } => {
                let seen = committed.get(server).copied().unwrap_or_default();
                if *through > seen {
                    return Err(format!(
                        "compaction: server {server} compacted through {through}, past the {seen} \
                         it knew committed"
                    ));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

impl Report {
    /// The events, without their times.
    #[must_use]
    pub fn events(&self) -> Vec<TraceEvent> {
        self.records.iter().map(|r| r.event.clone()).collect()
    }

    /// The largest in-memory log any replica of this run held while it was not
    /// leading, in entries, and the server that held it (Stage B's exit; Q39).
    ///
    /// The log the core keeps in memory is the tail past its compacted prefix
    /// (D-025), so this is `last_index - snap_index` at its highest over the run,
    /// read off the trace. A leader's log is not counted: what the exit bounds is
    /// the follower's, which before D-065 had nothing to bound it.
    // PROPOSED(D-078): Stage B's exit measures the largest in-memory log of any
    // follower replica.
    #[must_use]
    pub fn largest_follower_log(&self) -> (u64, u64) {
        let mut worst = (0u64, 0u64);
        let _ = fold_logs(&self.records, |server, shape| {
            if !shape.leading && shape.len() > worst.0 {
                worst = (shape.len(), server);
            }
            Ok(())
        });
        worst
    }

    /// The compactions this run's replicas made while not leading, and of those
    /// the ones whose prefix swallowed the configuration entry in force
    /// ([`follower_compactions`]).
    // PROPOSED(D-078): a follower compacts its log to its own applied index.
    #[must_use]
    pub fn follower_compactions(&self) -> (usize, usize) {
        follower_compactions(&self.records)
    }

    /// The `RaftSnapshot { taken: false }` records split into the installs a
    /// server really made and the prefixes a restart re-stated (`Restating`, which
    /// is where the rule that tells the two apart is written).
    ///
    /// The two are one event kind, and counting them together stopped being honest
    /// with D-065: before a follower compacted, a replica that had neither taken
    /// nor installed opened with `snap_index == 0` and re-stated no snapshot at
    /// all, so the `taken: false` records were installs and the re-statements of
    /// installs. Now every replica that has compacted re-states one at every later
    /// open, and a sweep that calls the whole population "installed" reports
    /// installs that never happened — which is what D-078 first did.
    // PROPOSED(D-078): a follower compacts its log to its own applied index.
    #[must_use]
    pub fn snapshots_installed_and_restated(&self) -> (usize, usize) {
        let mut restating = Restating::default();
        let (mut installed, mut restated) = (0usize, 0usize);
        for record in &self.records {
            restating.saw(record);
            if let TraceEvent::RaftSnapshot { taken: false, .. } = &record.event {
                if restating.restated() {
                    restated += 1;
                } else {
                    installed += 1;
                }
            }
        }
        (installed, restated)
    }

    /// How many snapshots a restart re-stated as the replica's own take: the
    /// `RaftSnapshot { taken: true }` records `Restating` reads as a restatement's.
    ///
    /// The one-group server restates each record's own `taken`. The node did not until
    /// PROPOSED D-118: it traced every restated record as an install, so on its trace
    /// this was 0 whatever its stores held.
    // PROPOSED(D-118): the restatement restates each record's `taken`.
    #[must_use]
    pub fn takes_restated(&self) -> usize {
        let mut restating = Restating::default();
        self.records
            .iter()
            .filter(|record| {
                restating.saw(record);
                restating.restated()
                    && matches!(record.event, TraceEvent::RaftSnapshot { taken: true, .. })
            })
            .count()
    }

    /// How many records satisfy `f`.
    pub fn count(&self, f: impl Fn(&TraceEvent) -> bool) -> usize {
        self.records.iter().filter(|r| f(&r.event)).count()
    }

    /// Whether any record satisfies `f`.
    pub fn has(&self, f: impl Fn(&TraceEvent) -> bool) -> bool {
        self.records.iter().any(|r| f(&r.event))
    }

    /// Whether the run was scheduled uniformly, so that liveness can be asked of it.
    #[must_use]
    pub fn uniform(&self) -> bool {
        self.policy == Policy::Uniform
    }

    /// Every range the trace names a replica of.
    // PROPOSED(D-071): the checks about time are asked per range.
    #[must_use]
    pub fn ranges(&self) -> BTreeSet<u64> {
        Self::ranges_in(&self.records)
    }

    fn ranges_in(records: &[TraceRecord]) -> BTreeSet<u64> {
        records
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::RangeCreated { range, .. } | TraceEvent::RangeRemoved { range, .. } => {
                    Some(*range)
                }
                event => range_of(event),
            })
            .collect()
    }

    /// The ranges whose replicas that are neither refused nor quarantined form a
    /// majority at the end of the run: the ranges the checks about time are asked
    /// of (SHARD.md §8), where RAFT.md §2 asked them of the cluster. A refused
    /// replica is down until a snapshot re-seeds it, which its restatement's
    /// `RaftRecovered` says (RAFT.md §3) — but a re-seeded server never votes again
    /// (D-035), so while it counts for commits it cannot help elect, and a range
    /// whose impaired replicas reach half has no leader to wait for: a refused
    /// replica can only be re-seeded *by* a leader, so the deadlock is real and
    /// priced into D-035, not a liveness failure. Seed 8 reaches exactly that, and
    /// is the seed of this tree that does: rot refuses server 2, a leader re-seeds
    /// it and the quarantine sticks (D-035); rot then refuses server 1, which no
    /// leader ever re-seeds; and server 3 is left with nobody able to grant it a
    /// vote. Its live set is empty and nothing about time is asked of the run.
    /// (D-030 and D-035 tell the same story of seed 60 of *their* release runs;
    /// every schedule has been redrawn since, and seed 60 of this tree has its
    /// range live.)
    ///
    /// A node's refusal is its whole store's, so every replica *on it* counts as
    /// refused (SHARD.md §8); its re-seed and its quarantine are per replica.
    ///
    /// "On it" is the load-bearing word, and until D-077 this read it as *every range
    /// in the run*. With one group on a server the two are the same sentence. With four
    /// ranges on a node they are not: a refusal marked its node down for ranges it never
    /// held and for ranges created after it was refused, and since a range whose
    /// impaired replicas reach half is dropped from this set, each of those ranges was
    /// silently exempted from the checks about time — the bound, the recovery margin,
    /// every tooth §8 has. One refusal on a four-range node exempted the three ranges
    /// the refusal did not touch. The direction is the dangerous one: the checks pass
    /// because they are not asked.
    ///
    /// The ranges a refusal takes down are now the ones the node says it held, from the
    /// `RaftReplicaRefused` its refusal traces per replica. They cannot come from the
    /// node's *store*, and this is why the event exists: `RaftRefused` is traced before
    /// the store opens — the refusal is what stops it opening — so at that instant there
    /// is nothing to ask. What the node does have is the ranges §2 fixed at bootstrap,
    /// in its configuration before it touches a disk, and those are what it names.
    ///
    /// A `RaftRefused` with no `RaftReplicaRefused` beside it therefore takes nothing
    /// down. That is not a gap but the one-group server, which hosts a group rather than
    /// holding ranges and whose refusal `sim/quorum.rs` and the `raft` arms still raise:
    /// its range is `SINGLE_GROUP`, the only range of those runs, and it is marked down
    /// by its own per-replica event once the node traces one. Until a scenario runs the
    /// node, the sole reader of this is the node's own sweep.
    ///
    /// **A replica configuration never names is read from the node's own creations**
    /// (D-113). The node's refusal names configuration's ranges, since those
    /// are all it knows before it opens its store, so a right half on a refused node is
    /// named by no `RaftReplicaRefused` (#178). §8 is plain about it: every replica on a
    /// refused node counts as refused in this rule. So a `RaftRefused` takes down every
    /// replica outside configuration that its node traced a `RangeCreated` of since its
    /// last refusal, until that replica's `RaftRecovered`; and a voter outside
    /// configuration on an engine a re-seed built, holding nothing of the range, counts as
    /// impaired too, since a placeholder grants no vote (Q22) and the install that ends it
    /// quarantines (D-109). Configuration's replicas are read as they were, from the events
    /// the node traces of them: `RefuseOneRangeOnly` is the node naming too few, which
    /// this must not paper over.
    ///
    /// **Configuration places a range on nodes, not everywhere** (D-187). A range that a
    /// bootstrap made on nodes 1 to 3 is outside configuration on node 4, where a move put
    /// it and no refusal names it. So what configuration placed is read by range and node,
    /// from each node's own `RangeCreated { cause: bootstrap }`. A `RangeRemoved` ends that
    /// and everything else read of the replica, so one that a later move puts back on the
    /// node is outside configuration there too. Until then the node holds nothing of the
    /// range and grants nothing, so a configuration that still names it does not make it
    /// able.
    ///
    /// **The voters are those of the configuration in force** (D-186). A move changes them,
    /// so a former voter's refusal costs the range nothing and a new voter's does. The
    /// record read is `RaftConfig`, the latest one each server traced of its own replica. A
    /// server traces it at the append of a configuration entry, at a truncation that takes
    /// one back, at a start and at an install. A split's right half traces none until its
    /// first change or its node's next start, and starts under the voters its
    /// `RangeCreated` names. A server that has stated neither holds nothing of the range
    /// yet, and is read under the range's latest descriptor. It counts as able, as it did
    /// before, unless a re-seed built its engine. It has a placeholder at most, which grants
    /// nothing, until the split's apply or an install makes the replica there. Where neither
    /// can come, it is still counted: that is the first exception below. While a configuration is
    /// joint an election needs a majority on each side (thesis §4.3), and so does this rule.
    /// The descriptor alone will not do: it changes where `C_new` applies, so through the whole
    /// joint phase it names the old side only.
    ///
    /// **Servers can disagree about it.** A configuration is in force on a server from its
    /// append, so one can hold the joint entry and another not. The rule takes no single
    /// server's word for the range. It asks what an election asks. The range is live, in the
    /// state its trace ends in, exactly where some able server has, on each side of its own
    /// configuration, a majority of voters that are able and whose logs are no more up to date
    /// than its own. Whether that server is itself a voter makes no difference (D-213).
    ///
    /// - It never calls a range live that could elect nobody, with one exception. Take the
    ///   server it finds. If that server may stand, its timer fires, and each of those voters
    ///   grants, since a vote looks at the log and never at who is a member. The same voters
    ///   then acknowledge its entries. If it may not, its configuration leaves it out, and it
    ///   knows two entries to be committed: the one of that configuration, and one of the last
    ///   term in its log. Then one of those voters holds both. Of all of them the one with the
    ///   best log has the same configuration, may stand and wins (D-213). The exception is
    ///   a right half that needs the vote of a placeholder, which grants nothing (Q22). SHARD.md
    ///   §5 says where no apply ends it: an install put that voter's replica of the parent past
    ///   the split, or it has no replica of the parent (#220), or the parent left its node first.
    ///   Only a leader of the right half could then install it there, and nobody is elected. The
    ///   range is called live all the same, as it was before.
    ///   [`crate::shard::RightHalf::excused`] answers for #220's shape in the meta convergence
    ///   bound alone (D-113, D-142). The rule reads no routes, and it needs none. The one that
    ///   stands has the address of every voter of its configuration (D-223), and a voter without
    ///   the address of the one that stands answers it where its request came from (D-230, #320).
    /// - It never excuses a range that a majority could serve. Nobody else can win, but with a
    ///   vote that was given before: a replica that is down or removed does not answer, a
    ///   quarantined one refuses, and so does one with a more up-to-date log. A sitting leader
    ///   without such a majority commits only by what a quarantined replica acknowledges, or by
    ///   what a voter acknowledged before it went down or took an entry of a newer term.
    ///   Neither counts, as before (D-035). The second can still end a change, and then the
    ///   servers that are up can be a majority of its voters. With no leader no log changes,
    ///   and so no configuration, and the range stays as it is.
    ///
    /// **So a change that stopped half way excuses nothing by itself** (#349, D-213). Where a
    /// majority is able on each side of the configuration of the able server whose log is the
    /// most up to date, the rule finds that server, and the range is asked for its writes.
    ///
    /// The range's latest `RaftConfig`, whoever traced it, would fail both ways. A server
    /// that lags restates an older configuration at its restart, after everyone else. And a
    /// joint entry that only a lost leader held asks for a side that no server left knows
    /// of. Where every able server has one and the same configuration, as on a range that
    /// never moves, its able voter with the most up-to-date log has every other's vote. The
    /// rule is then a majority of able voters on each side, and no log is read for it.
    // PROPOSED(D-071): the checks about time are asked per range.
    // PROPOSED(D-077): a refusal marks down the ranges its node held, which its
    // per-replica refusal events name, and not every range in the run.
    // D-186: the majority is the configuration in force's, as an election counts it.
    // D-187: a placement is a range's on a node.
    // D-213: a server that its configuration leaves out can be elected.
    #[must_use]
    pub fn ranges_with_a_majority_up(&self) -> BTreeSet<u64> {
        self.electorates()
            .into_iter()
            .filter(|(_, electorate)| electorate.live)
            .map(|(range, _)| range)
            .collect()
    }

    /// Per range of the run, the voters [`Report::ranges_with_a_majority_up`] counts as neither
    /// up nor able to help elect: refused, quarantined, removed, or holding nothing of a range
    /// configuration did not place there on an engine a re-seed built. They are voters, on
    /// either side, of the configuration that rule judged the range by: the one of the server it
    /// found, or, where it found none, of the able server whose log is the most up to date.
    /// That rule's reading, and nothing else.
    // D-113: §6 reads the sets as well as their sizes.
    // D-186: a server the range moved away from is no voter of it.
    #[must_use]
    pub fn impaired_voters(&self) -> BTreeMap<u64, BTreeSet<u64>> {
        self.electorates()
            .into_iter()
            .map(|(range, electorate)| (range, electorate.impaired))
            .collect()
    }

    /// The ranges that the checks about time ask nothing of, since
    /// [`Report::ranges_with_a_majority_up`] does not name them, each with the voters that could
    /// not help elect and the reason of each. A figure, which no check reads.
    // D-239
    #[must_use]
    pub fn ranges_excused(&self) -> BTreeMap<u64, BTreeMap<u64, &'static str>> {
        self.electorates()
            .into_iter()
            .filter(|(_, electorate)| !electorate.live)
            .map(|(range, electorate)| (range, electorate.why))
            .collect()
    }

    /// The ranges that can elect nobody when the run is over, for an operator that waits to hear
    /// from a leader how its move ended. No other check reads it.
    // D-239
    pub(crate) fn ranges_without_a_leader(&self, unheld: Unheld) -> BTreeSet<u64> {
        Self::electorates_in(&self.records, unheld)
            .into_iter()
            .filter(|(_, electorate)| !electorate.live)
            .map(|(range, _)| range)
            .collect()
    }

    /// When `range`, which has a majority up at the run's end, last got one back that it lacked at
    /// `from` or later. Each instant is judged as [`Report::ranges_without_a_leader`] judges a run
    /// that was over there. `None` where it had one from `from` on.
    // D-239
    pub(crate) fn majority_back_since(
        &self,
        range: u64,
        from: Instant,
        unheld: Unheld,
    ) -> Option<Instant> {
        let up = |records: &[TraceRecord]| {
            (Self::electorates_in(records, unheld).get(&range))
                .is_some_and(|electorate| electorate.live)
        };
        let until = self.records.iter().rposition(|record| record.at <= from);
        let after = until.map_or(0, |at| at + 1);
        let mut before = up(&self.records[..after]);
        let mut back = None;
        for (at, record) in self.records.iter().enumerate().skip(after) {
            // What a node says of who can vote in a range, and of who its voters are.
            let of = match &record.event {
                TraceEvent::RaftReplicaRefused { range, .. }
                | TraceEvent::RaftRecovered { range, .. }
                | TraceEvent::RaftReseeded { range, .. }
                | TraceEvent::RaftConfig { range, .. }
                | TraceEvent::RangeCreated { range, .. }
                | TraceEvent::RangeRemoved { range, .. } => *range,
                // It is every replica's of its node.
                TraceEvent::RaftRefused { .. } => range,
                _ => continue,
            };
            if of == range {
                let now = up(&self.records[..=at]);
                if now && !before {
                    back = Some(record.at);
                }
                before = now;
            }
        }
        back
    }

    /// Per range of the run, the majority rule's answer ([`Report::ranges_with_a_majority_up`],
    /// which argues it) and the voters it found unable ([`Report::impaired_voters`]).
    fn electorates(&self) -> BTreeMap<u64, Electorate> {
        Self::electorates_in(&self.records, Unheld::Counts)
    }

    /// The replicas that their nodes hold after `records`, by range and node: from the record that
    /// one was made, or was recovered where a crash cut the first (D-187), until its node removes
    /// it or its store is refused.
    // D-239
    fn replicas_held(records: &[TraceRecord]) -> BTreeSet<(u64, u64)> {
        let mut held = BTreeSet::new();
        for record in records {
            let on = record.node.map_or(0, |node| u64::from(node.get()));
            match &record.event {
                TraceEvent::RangeCreated { range, .. } => {
                    held.insert((*range, on));
                }
                TraceEvent::RaftRecovered { server, range, .. } => {
                    held.insert((*range, *server));
                }
                TraceEvent::RangeRemoved { range, .. } => {
                    held.remove(&(*range, on));
                }
                TraceEvent::RaftRefused { server, .. } => held.retain(|(_, node)| node != server),
                _ => {}
            }
        }
        held
    }

    /// [`Report::electorates`] of a run that was over after `records`, and of `unheld`.
    fn electorates_in(records: &[TraceRecord], unheld: Unheld) -> BTreeMap<u64, Electorate> {
        // D-239: read for a move alone.
        let holders = (unheld == Unheld::DoesNot).then(|| Self::replicas_held(records));
        let ranges = Self::ranges_in(records);
        let mut down: BTreeSet<(u64, u64)> = BTreeSet::new();
        let mut quarantined: BTreeSet<(u64, u64)> = BTreeSet::new();
        // D-187: by range and node, since a move places a range configuration made on
        // some nodes on another.
        let mut configured: BTreeSet<(u64, u64)> = BTreeSet::new();
        let mut held: BTreeSet<(u64, u64)> = BTreeSet::new();
        // D-187: the replicas their node removed and does not hold again.
        let mut removed: BTreeSet<(u64, u64)> = BTreeSet::new();
        let mut on_a_reseed: BTreeSet<u64> = BTreeSet::new();
        // D-186: each replica's own configuration in force.
        let mut in_force: BTreeMap<(u64, u64), Voters> = BTreeMap::new();
        let mut voters: BTreeMap<u64, (u64, Vec<u64>)> = BTreeMap::new();
        let mut state = |range: u64, generation: u64, named: &[u64]| {
            let latest = voters.entry(range).or_insert((generation, named.to_vec()));
            if generation >= latest.0 {
                *latest = (generation, named.to_vec());
            }
        };
        for record in records {
            match &record.event {
                TraceEvent::RaftReplicaRefused { server, range } => {
                    down.insert((*range, *server));
                }
                TraceEvent::RaftRecovered { server, range, .. } => {
                    down.remove(&(*range, *server));
                    // D-187: the node holds it, whatever became of its `RangeCreated`, which
                    // a crash after the install's switch can cut.
                    removed.remove(&(*range, *server));
                }
                TraceEvent::RaftReseeded { server, range } => {
                    quarantined.insert((*range, *server));
                }
                TraceEvent::RaftConfig {
                    server,
                    range,
                    old,
                    new,
                    joint,
                    ..
                } => {
                    let stated = Voters {
                        old: old.iter().copied().collect(),
                        new: joint.then(|| new.iter().copied().collect()),
                    };
                    in_force.insert((*range, *server), stated);
                }
                // D-113: the node's refusal, for the replicas no per-replica
                // refusal can name (#178).
                TraceEvent::RaftRefused { server, .. } => {
                    let lost: Vec<u64> = held
                        .iter()
                        .filter(|(_, on)| on == server)
                        .map(|&(range, _)| range)
                        .collect();
                    for range in lost {
                        held.remove(&(range, *server));
                        if !configured.contains(&(range, *server)) {
                            down.insert((range, *server));
                        }
                    }
                    on_a_reseed.insert(*server);
                }
                TraceEvent::RangeCreated {
                    range,
                    cause,
                    generation,
                    voters: named,
                    ..
                } => {
                    if let Some(node) = record.node {
                        let replica = (*range, u64::from(node.get()));
                        held.insert(replica);
                        removed.remove(&replica);
                        if *cause == ananke_env::RangeCause::Bootstrap {
                            configured.insert(replica);
                        }
                        // D-186: what the replica starts under. A split is refused while
                        // its parent's configuration is joint, so one set says it all.
                        in_force.insert(replica, Voters::of(named));
                    }
                    state(*range, *generation, named);
                }
                // D-187: the node deleted the replica, and with it what the rule read of it.
                TraceEvent::RangeRemoved { range, .. } => {
                    if let Some(node) = record.node {
                        let replica = (*range, u64::from(node.get()));
                        configured.remove(&replica);
                        held.remove(&replica);
                        down.remove(&replica);
                        quarantined.remove(&replica);
                        in_force.remove(&replica);
                        removed.insert(replica);
                    }
                }
                TraceEvent::RangeDescriptor {
                    range,
                    generation,
                    voters: named,
                    ..
                } => state(*range, *generation, named),
                _ => {}
            }
        }
        let able = |range: u64, server: u64| {
            let replica = (range, server);
            // A voter on an engine a re-seed built that holds nothing of a range
            // configuration did not place there: it grants no vote from a placeholder, and
            // the install that ends the placeholder quarantines it (D-109), so it helps
            // elect nobody either way.
            let never_to_vote = voters.contains_key(&range)
                && on_a_reseed.contains(&server)
                && !configured.contains(&replica)
                && !held.contains(&replica);
            !(never_to_vote
                || down.contains(&replica)
                || quarantined.contains(&replica)
                || removed.contains(&replica)
                || (holders.as_ref()).is_some_and(|holders| !holders.contains(&replica)))
        };
        // The first reason that holds, for a figure and for no verdict.
        // D-239
        let unable = |range: u64, server: u64| {
            let replica = (range, server);
            if down.contains(&replica) {
                "refused"
            } else if quarantined.contains(&replica) {
                "quarantined"
            } else if removed.contains(&replica) {
                "removed"
            } else if on_a_reseed.contains(&server) {
                "nothing of it on a re-seeded engine"
            } else {
                "a placeholder at most"
            }
        };
        // The voters a server that has stated none is read under: the latest descriptor's,
        // and the cluster's where the trace holds no descriptor, as one group's does not.
        let unstated = |range: u64| {
            voters.get(&range).map_or_else(
                || Voters {
                    old: (1..=SERVERS).collect(),
                    new: None,
                },
                |(_, named)| Voters::of(named),
            )
        };
        // Per range, every able server the trace places there, each with its own
        // configuration in force.
        let standing: BTreeMap<u64, Vec<(u64, Voters)>> = ranges
            .into_iter()
            .map(|range| {
                let unstated = unstated(range);
                let mut servers = unstated.all();
                servers.extend(
                    in_force
                        .range((range, 0)..=(range, u64::MAX))
                        .map(|(&(_, server), _)| server),
                );
                let standing = servers
                    .into_iter()
                    .filter(|&server| able(range, server))
                    .map(|server| {
                        let own = in_force.get(&(range, server)).unwrap_or(&unstated);
                        (server, own.clone())
                    })
                    .collect();
                (range, standing)
            })
            .collect();
        // Which log is ahead matters only where able servers disagree about the voters.
        let disputed: BTreeSet<u64> = standing
            .iter()
            .filter(|(_, servers)| servers.windows(2).any(|pair| pair[0].1 != pair[1].1))
            .map(|(&range, _)| range)
            .collect();
        let ends = Self::log_ends(records, &disputed);
        standing
            .into_iter()
            .map(|(range, servers)| {
                let end = |server: u64| ends.get(&(range, server)).copied().unwrap_or_default();
                // D-213: a server that its own configuration leaves out is asked like a voter.
                let serves = |(server, voters): &(u64, Voters)| {
                    voters.majority(|voter| able(range, voter) && end(voter) <= end(*server))
                };
                // The server that serves the range or could, or where there is none the one
                // whose log is the most up to date.
                let first = servers
                    .iter()
                    .max_by_key(|standing| (serves(standing), end(standing.0)));
                let live = first.is_some_and(serves);
                let mut impaired =
                    first.map_or_else(|| unstated(range).all(), |(_, voters)| voters.all());
                impaired.retain(|&voter| !able(range, voter));
                let why = impaired
                    .iter()
                    .map(|&voter| (voter, unable(range, voter)))
                    .collect();
                let electorate = Electorate {
                    live,
                    impaired,
                    why,
                    disputed: disputed.contains(&range),
                };
                (range, electorate)
            })
            .collect()
    }

    /// Where each replica's log of `ranges` ends when the trace stops, as the term and the
    /// index of its last entry, in the order a voter compares them before it grants (RAFT.md
    /// §1). An empty log has no entry here.
    ///
    /// A creation starts a log at its floor. An install keeps what follows its snapshot only
    /// where the log held the snapshot's own last entry, which a snapshot the server took
    /// itself always finds. The restatement after an install, as at a start, says where the
    /// log ends. A compaction drops a prefix and moves no end.
    // D-186: the majority is the configuration in force's, as an election counts it.
    fn log_ends(
        records: &[TraceRecord],
        ranges: &BTreeSet<u64>,
    ) -> BTreeMap<(u64, u64), (u64, u64)> {
        if ranges.is_empty() {
            return BTreeMap::new();
        }
        // Each replica's entries: their terms, by index.
        let mut logs: BTreeMap<(u64, u64), BTreeMap<u64, u64>> = BTreeMap::new();
        for record in records {
            match &record.event {
                TraceEvent::RaftAppend {
                    server,
                    range,
                    index,
                    entry_term,
                    ..
                } if ranges.contains(range) => {
                    logs.entry((*range, *server))
                        .or_default()
                        .insert(*index, *entry_term);
                }
                TraceEvent::RaftTruncate {
                    server,
                    range,
                    from_index,
                } if ranges.contains(range) => {
                    logs.entry((*range, *server))
                        .or_default()
                        .retain(|index, _| index < from_index);
                }
                TraceEvent::RaftRecovered {
                    server,
                    range,
                    last_index,
                    ..
                } if ranges.contains(range) => {
                    logs.entry((*range, *server))
                        .or_default()
                        .retain(|index, _| index <= last_index);
                }
                TraceEvent::RaftSnapshot {
                    server,
                    range,
                    last_index,
                    last_term,
                    ..
                } if ranges.contains(range) => {
                    let log = logs.entry((*range, *server)).or_default();
                    if log.get(last_index) != Some(last_term) {
                        *log = BTreeMap::from([(*last_index, *last_term)]);
                    }
                }
                TraceEvent::RangeCreated {
                    range,
                    floor_index,
                    floor_term,
                    ..
                } if ranges.contains(range) => {
                    if let Some(node) = record.node {
                        logs.insert(
                            (*range, u64::from(node.get())),
                            BTreeMap::from([(*floor_index, *floor_term)]),
                        );
                    }
                }
                TraceEvent::RangeRemoved { range, .. } if ranges.contains(range) => {
                    if let Some(node) = record.node {
                        logs.remove(&(*range, u64::from(node.get())));
                    }
                }
                _ => {}
            }
        }
        logs.into_iter()
            .filter_map(|(replica, log)| {
                let (&index, &term) = log.last_key_value()?;
                Some((replica, (term, index)))
            })
            .collect()
    }

    /// Whether every range of the run has a majority that can still elect a leader
    /// ([`Report::ranges_with_a_majority_up`]): what the sweep's figures print, where
    /// the checks about time ask it of each range on its own.
    #[must_use]
    pub fn majority_up(&self) -> bool {
        self.ranges_with_a_majority_up().len() == self.ranges().len()
    }

    /// How long after the last heal the first client write completed, if one did:
    /// the quickest range's recovery ([`Report::writes_after_heal_by_starting_range`]).
    /// The minimum over every range does not depend on how writes are keyed to ranges,
    /// so this is the same figure whichever map reads them.
    #[must_use]
    pub fn time_to_write_after_heal(&self) -> Option<Duration> {
        self.writes_after_heal_by_starting_range()
            .into_values()
            .flatten()
            .min()
    }

    /// The splits the run took, in the trace's order, by the first `RangeSplit` of
    /// each: (the parent, the right half, the right half's first key, when that first
    /// `RangeSplit` was traced).
    // PROPOSED(D-102): the exemption's evidence is the serving range's.
    fn splits_taken(&self) -> Vec<(u64, u64, Bytes, Instant)> {
        let mut seen: BTreeSet<(u64, u64)> = BTreeSet::new();
        let mut splits = Vec::new();
        for record in &self.records {
            if let TraceEvent::RangeSplit {
                range, right, key, ..
            } = &record.event
                && seen.insert((*range, *right))
            {
                splits.push((*range, *right, key.clone(), record.at));
            }
        }
        splits
    }

    /// The range serving `key` at `at`: [`Report::key_range`]'s, then each split of
    /// `splits` ([`Report::splits_taken`]) traced at or before `at` moving the keys at
    /// or above its key to its right half. At [`Report::ended`] that is every split:
    /// the range serving the key where the run stopped. [`Report::key_range`] is the
    /// map the run started with and a split does not change it; this follows the
    /// splits, so a right half and its parent are two ranges here, as they are two
    /// logs. A split's key is the engine's encoding of the user's key, which keeps the
    /// user's order, so the client's key is compared encoded.
    // PROPOSED(D-102): the exemption's evidence is the serving range's.
    fn serving_at(&self, splits: &[(u64, u64, Bytes, Instant)], key: &Bytes, at: Instant) -> u64 {
        let encoded = user_key(key);
        splits
            .iter()
            .filter(|(_, _, _, traced)| *traced <= at)
            .fold(
                (self.key_range)(key),
                |serving, (parent, right, first, _)| {
                    if serving == *parent && encoded >= *first {
                        *right
                    } else {
                        serving
                    }
                },
            )
    }

    /// The range a post-heal write is the evidence of in the per-range readings: the one
    /// serving its key when it completed ([`Report::serving_at`] at its return), the log
    /// that committed it, as [`Report::last_completion_after_heal`] reads a completion;
    /// and for a write still pending, the one serving its key where the run stopped
    /// ([`Report::ended`]), the log it is waiting on, as [`Report::post_heal_writes`]
    /// reads it. D-102's two readings of a write's range, shared.
    // PROPOSED(D-121): the per-range readings key a write by the range serving its key.
    fn serving_write(&self, splits: &[(u64, u64, Bytes, Instant)], op: &crate::lin::Op) -> u64 {
        self.serving_at(splits, op.op.key(), op.ret.unwrap_or(self.ended))
    }

    /// When each range last **completed** a client write called at or after the last
    /// heal: what shows a range live while a write was pending on it, for
    /// [`Report::post_heal_writes`]'s exemption, which asks for a completion after
    /// that write's own call. Each write is the range's that served its key **when it
    /// completed** ([`Report::serving_at`] at its return), the log that committed it:
    /// a write a parent committed before its split is the parent's evidence, which
    /// its left half keeps, and never its right half's, whose log did not yet exist.
    /// An operation the trace closed by its entry's apply counts as completed, as
    /// everywhere else the history is read (`lin.rs`): the entry committed, which is
    /// the evidence asked for.
    // PROPOSED(D-102): the exemption asks for the range shown live after the call.
    fn last_completion_after_heal(
        &self,
        splits: &[(u64, u64, Bytes, Instant)],
    ) -> BTreeMap<u64, Instant> {
        let mut last: BTreeMap<u64, Instant> = BTreeMap::new();
        for op in &self.history.ops {
            if let Some(ret) = op.ret
                && op.op.is_write()
                && op.call >= self.last_heal
            {
                let at = last
                    .entry(self.serving_at(splits, op.op.key(), ret))
                    .or_insert(ret);
                *at = (*at).max(ret);
            }
        }
        last
    }

    /// The post-heal writes the two liveness readings are asked of: every client
    /// write called at or after the last heal, **except one still pending where the
    /// run stopped ([`Report::ended`]) that is no evidence either way** — the run
    /// ended before the bound could say whether it would complete — which is what
    /// D-076's review said of a write in flight at the end and how a write no leader
    /// proposed is already treated (`lin.rs`). A pending write is that when either:
    ///
    /// - it was called less than [`WRITE_TIMEOUT`] before the end: its client was
    ///   still waiting for the answer, and a run that stops inside a client's own
    ///   wait says nothing of the cluster; or
    /// - it was called inside the bound of the end **and the range serving its key
    ///   completed a client write, called after the heal, after this write was
    ///   called** ([`Report::last_completion_after_heal`]), so the write is waiting on
    ///   a log shown to be committing while it waited.
    ///
    /// Any other pending write is evidence: one the bound has run out on is the
    /// wedge, and so is one on a range that completed nothing after it was called,
    /// which its client had already given up waiting for.
    ///
    /// Found by the merged tree's first nightly (PROPOSED D-086, run 36049438254):
    /// seed 3164's only post-heal write to `k6` was a CAS issued 47 ms before the
    /// trace's end and proposed 7 ms later by a live leader, and the per-key
    /// reading turned it into "no client write to k6 completed after the last
    /// heal" — on a range that had committed six other writes since the heal and
    /// served the key twelve times. It was the branch's before the merge too,
    /// masked on #123's nightly by a tier-level tripwire that panicked first.
    ///
    /// **The end and the two conditions are PROPOSED D-102's**, and each answers a
    /// defect of D-086's first form or of the fix for it.
    ///
    /// - *The end is where the run stopped.* D-086 read the end as
    ///   [`Schedule::total`], which counts every budgeted wait at its whole budget
    ///   and lies past the true end of every run the sweeps measured, by more than
    ///   the bound on 4 008 of the correct node's ten thousand — by 2.714 s on seed
    ///   8885 of `main`'s nightly on 6c54705 (run 37918619653), where k5's only
    ///   post-heal write was called 11 ms before the run stopped and read as a wedge.
    ///   A run handed over by another scenario carried [`Schedule::none`], whose total
    ///   is zero, so the exemption never applied there at all.
    /// - *Inside the bound, the range is shown live after the call.* The true end
    ///   alone excuses more than the artefact: under `SharedSnapshotDir` on the node
    ///   it excused the only post-heal writes of ranges that had committed nothing for
    ///   6.5 to 18.4 s, on 33 of seeds 0 to 1 999 of 6c54705, because each was called
    ///   inside the bound of the end. Nor is a completion **before** the write was
    ///   called evidence for it: `ApplyWaitsForEveryRange` stalls every range's
    ///   applies, and on eleven of its ten thousand uniform runs the merged form of
    ///   this clause — any completion after the heal — excused writes that a 4 s
    ///   extension of the run never answers, each by a completion 0.744 to 2.724 s
    ///   before the end and before the write's own call (#157's review; seed 613 is
    ///   pinned). A completion after the call says the log committed while the write
    ///   waited, and since the call is inside the bound, that the range was silent
    ///   for less than the bound when the run stopped.
    /// - *A write its client still waits for is no evidence on any range.* A split
    ///   leaves each half of a two-key range serving one key, and a half's evidence is
    ///   then that key's own: seed 2809 of the correct node on fdc5fc0 splits range 4
    ///   at `k5`, and the left half's one key, `k4`, is written once after the heal,
    ///   21 ms before the run stops — read as the wedge by the second condition alone,
    ///   though the half served `k4` eight times after the heal. The wedges the second
    ///   condition keeps are not of that shape: every one has a write its client had
    ///   already given up on.
    ///
    /// The evidence is the range's and not the key's. For the per-key reading the
    /// key's own would be no exemption at all — a key with a completed post-heal write
    /// reads that write whatever its pending ones, and a key without one is exactly
    /// the case excused — and the per-range reading's minimum is decided by any
    /// completed write before a pending one can matter. The range is the unit the log
    /// is: a write to `k5` is proposed into the same log as a write to `k4`, and that
    /// log committing after the heal is what says the cluster serves the key.
    ///
    /// And it is the range **serving** the key where the run stopped
    /// ([`Report::serving_at`]), not [`Report::key_range`]'s, because a split
    /// makes two logs of one span and the starting map still reads them as one: under
    /// `SharedSnapshotDir` on the node, seeds 8 and 54 of `main` at fdc5fc0 wedge a
    /// split's left half for 6.7 and 5.9 s while its right half completes every
    /// write, and evidence read through the starting map would excuse the wedged
    /// half's pending writes by its sibling's.
    // PROPOSED(D-086): a write pending at the run's end inside the bound is no
    // evidence, as the reading's own doc said.
    // PROPOSED(D-102): at the true end; inside the bound only on a range shown live
    // after the write's call; inside the client's own wait on any range.
    fn post_heal_writes(&self) -> impl Iterator<Item = &crate::lin::Op> {
        let bound = election_max() * LIVENESS_TIMEOUTS;
        let splits = self.splits_taken();
        let last_completion = self.last_completion_after_heal(&splits);
        self.history.ops.iter().filter(move |op| {
            let since = op.call.max(self.last_heal);
            let pending_for = op
                .ret
                .is_none()
                .then(|| self.ended.checked_duration_since(since))
                .flatten();
            let excused = pending_for.is_some_and(|pending| {
                pending <= WRITE_TIMEOUT
                    || (pending <= bound
                        && last_completion
                            .get(&self.serving_at(&splits, op.op.key(), self.ended))
                            .is_some_and(|completed| *completed > op.call))
            });
            op.op.is_write() && op.call >= self.last_heal && !excused
        })
    }

    /// Per key some client wrote to after the last heal, how long the **slowest** of
    /// those writes took **from its own call** — `ret − max(call, last_heal)`, and
    /// every write folded here was called at or after the heal — with `None` for a
    /// key whose post-heal writes all stayed pending. The write bound is asked of
    /// each of these (SHARD.md §8).
    ///
    /// The slowest and not the quickest, which is the whole point of reading a write
    /// from its own call: under the old reading (`ret − last_heal`) the earliest
    /// completion was also the smallest number, so a minimum meant "the key's first
    /// completion after the heal" and a key served late failed the bound. Measured
    /// from each write's own call that stops being true — a minimum then means "the
    /// fastest write to this key", which a single quick write hides every slow one
    /// behind. D-076's review planted exactly that: a key called 10 ms after the heal
    /// and served at 2.9 s, with a second write to it served in 10 ms, passed a
    /// bound of 2 s. The maximum is what asks the bound of every post-heal write
    /// there is, which is what SHARD.md §8 says. It widens nothing: the bound is the
    /// same bound, and the correct system's slowest post-heal write over a thousand
    /// seeds of the node scenario is **101.93275 ms** against it, measured on this
    /// tree (75.622274 ms over a hundred; no key of any seed passes the bound under
    /// either reading).
    ///
    /// The interval is the write's own and not the time since the heal, because the
    /// time since the heal is not the cluster's alone: with eight keys, two clients
    /// and a 60 % write mix, the first post-heal write to one particular key can
    /// simply not be *issued* for two seconds, and reading `ret − last_heal`
    /// charged that idle time to the cluster. With one range and two keys the two
    /// readings all but coincided, which is why no sweep saw it before the node
    /// scenario; with four ranges the nightly found six seeds of ten thousand where
    /// the client's own idleness passed the bound on its own (run 35645688334,
    /// seeds 2400, 4976, 5193, 6508, 6605 and 9204 — on each of the three
    /// reproduced, the key was served in about 25 ms once anybody asked for it).
    ///
    /// What this reading keeps is every tooth about the *cluster*: a post-heal write
    /// that takes longer than the bound to come back still fails it, and a key whose
    /// post-heal writes all stay pending is still the wedge this check is here to
    /// see. What it stops carrying is the recovery time proper — how long after the
    /// heal the range became writable at all — which is read per range instead,
    /// where no client's choice of key can lengthen it
    /// ([`Report::writes_after_heal_by_starting_range`]). Neither reading is widened: the
    /// bound is the same bound, asked of two things the old one conflated.
    ///
    /// An operation the trace closed by its entry's apply counts as completed, as
    /// it does everywhere else the history is read: the client abandoned it, but
    /// the entry applied (`lin.rs`). A write no leader ever proposed is not in the
    /// history at all and is no key's evidence either way.
    // PROPOSED(D-071): the write bound is asked per key.
    // PROPOSED(D-076): a post-heal write is measured from its own call, and the
    // recovery time proper is asked per range.
    #[must_use]
    pub fn writes_after_heal_by_key(&self) -> BTreeMap<Bytes, Option<Duration>> {
        let mut by_key: BTreeMap<Bytes, Option<Duration>> = BTreeMap::new();
        for op in self.post_heal_writes() {
            let took = op
                .ret
                .map(|ret| ret.duration_since(op.call.max(self.last_heal)));
            let worst = by_key.entry(op.op.key().clone()).or_default();
            // The slowest of the key's post-heal writes, so that no quick write
            // hides a slow one; `None` still means "none of them completed", which
            // is the wedge, and a write still in flight when the run ended is not
            // one (D-076's review).
            *worst = match (*worst, took) {
                (Some(one), Some(another)) => Some(one.max(another)),
                (one, another) => one.or(another),
            };
        }
        by_key
    }

    /// Per range of the map the run **started** with ([`Report::key_range`]) some client
    /// wrote to a key of after the last heal, how long after **the heal** the first of
    /// those writes completed, and `None` for a range whose post-heal writes all stayed
    /// pending: the recovery time proper, which the per-key reading above no longer
    /// carries.
    ///
    /// It is keyed by range and not by the cluster for D-071's reason — one minimum
    /// over every write is passed by a wedged range beside a live one, since the
    /// live one's writes complete — and not by key, because which key a client draws
    /// next is the client's business and not the cluster's. Every range of a
    /// scenario this is asked of is written to within milliseconds of nearly any moment its
    /// clients are running, so this minimum hardly ever waits on a draw the way one key's
    /// does. Where it does, the check says so ([`Report::first_writes_asked_late`]).
    ///
    /// **A split does not change this map**, so after one a parent and its right half,
    /// two logs, are one range here, and one minimum over the two is passed by a wedged
    /// half beside a live sibling as one over the cluster is by a wedged range beside a
    /// live one (#148). The halves are read by [`Report::recoveries_by_final_range`],
    /// each from its own first write; this reading stays beside that one, asked of the
    /// span the run started with from the heal, because a span two keys wide waits on no
    /// one key's draw and its recovery is still the cluster's to answer (PROPOSED D-121).
    /// It was `writes_after_heal_by_range` until then, a name that read as the ranges the
    /// run has.
    // PROPOSED(D-076): the recovery time proper is asked per range.
    // PROPOSED(D-121): named for the map it reads; the halves are read beside it.
    #[must_use]
    pub fn writes_after_heal_by_starting_range(&self) -> BTreeMap<u64, Option<Duration>> {
        let mut by_range: BTreeMap<u64, Option<Duration>> = BTreeMap::new();
        for op in self.post_heal_writes() {
            let took = op.ret.map(|ret| ret.duration_since(self.last_heal));
            let first = by_range.entry((self.key_range)(op.op.key())).or_default();
            *first = match (*first, took) {
                (Some(one), Some(another)) => Some(one.min(another)),
                (one, another) => one.or(another),
            };
        }
        by_range
    }

    /// Every invariant the run must satisfy, or the first violation.
    ///
    /// # Errors
    ///
    /// A message naming the seed and the violation.
    pub fn check(&self) -> Result<(), String> {
        self.check_with(ananke_shard::invariants::all, Self::liveness)?;
        self.no_vote_after_a_loss()
    }

    /// D-035's promise, over the whole run ([`invariants::no_vote_after_a_loss`]): a server
    /// that lost its store grants no vote and no pre-vote again, and leads nothing. It is
    /// asked after every other check, here and in the sharded sweep's verdict, so a run
    /// that breaks one of those names that one.
    ///
    /// # Errors
    ///
    /// A message naming the seed and the first such vote or leader.
    // D-212
    pub fn no_vote_after_a_loss(&self) -> Result<(), String> {
        let seed = self.seed;
        invariants::no_vote_after_a_loss(crate::traced(&self.records))
            .map_err(|violation| format!("seed {seed}: {violation}"))
    }

    /// [`Report::check`] for a run whose ranges are made by splits, its write bound asked
    /// per range the run ended with ([`Report::liveness_by_final_range`]) and check 15 asked
    /// among the range layer's (Q32); every other check is the same, in the same order, but
    /// the last one: [`Report::no_vote_after_a_loss`] is the caller's to ask, after its own.
    ///
    /// # Errors
    ///
    /// A message naming the seed and the violation.
    // D-113: the write bound per range the run ended with.
    // D-168: and check 15, for the moves the sharded sweep will draw. It draws none yet, so the
    // check has nothing there that it could catch.
    pub fn check_by_final_range(&self) -> Result<(), String> {
        self.check_with(
            ananke_shard::invariants::all_for_moves,
            Self::liveness_by_final_range,
        )
    }

    /// Check 8's right half's clause under the owner's reading R of D-107 (PROPOSED D-141):
    /// R owed from a voter's apply of the split and kept across its restarts, and from a
    /// restatement past the split only where no install put the voter's P there since its
    /// last refusal. Not in [`Report::check`], whose verdict every node scenario and variant
    /// test reads; the node sweep and the sharded sweep ask it of the correct system beside
    /// that verdict. The installed voter's wait for R is not asked here: its bound,
    /// [`RIGHT_HALF_ARRIVAL`], is measured and printed until the owner rules (D-141).
    ///
    /// # Errors
    ///
    /// A message naming the seed and the clause's violation.
    // PROPOSED(D-141)
    pub fn right_half_held(&self) -> Result<(), String> {
        let seed = self.seed;
        ananke_shard::invariants::folded(&self.records)
            .verdict_of(ananke_shard::invariants::Fold::RightHalf)
            .map_err(|violation| format!("seed {seed}: {violation}"))
    }

    /// D-195's K3 read off the run's trace ([`writes_keep_their_seq`]): from the first
    /// refusal from a node with no replica its client counted, a write keeps its number and
    /// its range, and sends nothing more once such a refusal finds a send of the number that
    /// no such node refused. Not in [`Report::check`], whose verdict every node scenario and
    /// variant test reads, the client as built's among them; the node sweep and the sharded
    /// sweep ask it of the correct system beside that verdict.
    ///
    /// # Errors
    ///
    /// A message naming the seed and the send that breaks it.
    // D-195
    pub fn writes_keep_their_seq(&self) -> Result<(), String> {
        let seed = self.seed;
        writes_keep_their_seq(&self.records)
            .map_err(|violation| format!("seed {seed}: {violation}"))
    }

    /// D-195's K4 read off the run's trace ([`sends_back_to_a_refuser`]): how many of the
    /// clients' operations went back to a server that had refused them the range with no
    /// replica, once each. Asked beside [`Report::writes_keep_their_seq`], of the correct
    /// system alone.
    ///
    /// # Errors
    ///
    /// A message naming the seed and the operation that went back twice.
    // D-195
    pub fn sends_back_to_a_refuser(&self) -> Result<usize, String> {
        let seed = self.seed;
        sends_back_to_a_refuser(&self.records)
            .map_err(|violation| format!("seed {seed}: {violation}"))
    }

    /// The checks, with `range_layer` as the range layer's over the whole run and `liveness`
    /// as the reading of the write bound. Each of the two answers with a verdict, so a
    /// caller chooses which checks are asked and never how much of a checker's verdict is
    /// read: the clause for a run's end is part of both forms (D-192, D-168).
    fn check_with(
        &self,
        range_layer: fn(&[TraceRecord]) -> Result<(), String>,
        liveness: fn(&Self) -> Result<(), String>,
    ) -> Result<(), String> {
        let seed = self.seed;
        let fail = |what: String| Err(format!("seed {seed}: {what}"));
        if let Some(why) = &self.stopped {
            return fail(why.clone());
        }
        // D-212: the commit check asks which store holds an entry.
        if let Err(violation) = crate::raft_checks(&self.records, SERVERS, self.variants) {
            return fail(violation);
        }
        // SHARD.md §8's checks 7 to 10 and 14 to 25, those of them `range_layer` asks,
        // folded over the whole trace of a run that traces descriptors: the node's. One
        // group traces none (Q40).
        // D-097
        if self.traces_descriptors()
            && let Err(violation) = range_layer(&self.records)
        {
            return fail(violation);
        }
        if let Err(violation) = lin::check(&self.history) {
            return fail(violation.to_string());
        }
        if let Some(failed) = self.records.iter().find_map(|r| match &r.event {
            TraceEvent::RaftServerFailed { server, reason } => Some((server, reason)),
            _ => None,
        }) {
            return fail(format!("server {} failed: {}", failed.0, failed.1));
        }
        // PROPOSED(D-069): the trace SHARD.md §8 asks for has an oracle, so that a
        // field stamped wrong fails a sweep before §8's checks are written.
        if let Err(violation) = payload_is_well_formed(&self.records, &self.ranges) {
            return fail(violation);
        }
        if let Err(violation) = match_starts_are_first_rises(&self.records) {
            return fail(violation);
        }
        if let Err(violation) = self.isolation_keeps_the_term() {
            return fail(violation);
        }
        // D-065's two, last of the safety folds so that a run a Phase 2 variant
        // already fails still fails with the violation its pinned seed names.
        // PROPOSED(D-078): a follower compacts its log to its own applied index.
        if let Err(violation) = compaction_stays_committed(&self.records) {
            return fail(violation);
        }
        // Asked of the one-group server alone, and the reason is the node's, not a
        // convenience. D-078's follower compaction is the core asking its `apply` task
        // for a `SnapshotAction::Record`, and the node's host has nowhere to send that
        // action — it fails the run on one now (D-076's review), and the node scenario
        // keeps every core below the threshold that would ask: no record is written, no
        // prefix is dropped, and a follower replica on the node has nothing bounding
        // its in-memory log but the run's length. The bound is a bound on a mechanism
        // this node does not run, so asking it here would be asserting a property
        // nobody built — measured at 372 entries over a hundred seeds against the
        // bound's 768, and growing with the tier, which is a
        // nightly waiting to turn red on a claim the entry itself denies. The node's
        // sweep prints the distribution instead, and the slice that wires the
        // `snapshot` task owes the node its own bound.
        // PROPOSED(D-082): the follower-log bound is the one-group server's.
        if self.cluster == Cluster::OneGroup
            && let Err(violation) = self.follower_log_is_bounded()
        {
            return fail(violation);
        }
        // Both are asked only of a range whose unimpaired replicas form a majority
        // (SHARD.md §8), which each reads for itself: with none, both pass.
        if self.uniform() {
            if let Err(violation) = liveness(self) {
                return fail(violation);
            }
            if let Err(violation) = self.timers_fire() {
                return fail(violation);
            }
        }
        Ok(())
    }

    /// Whether the run traced a descriptor at all: the node cluster's runs do, from
    /// every replica's bootstrap creation, and one group's never do.
    // D-097
    #[must_use]
    pub fn traces_descriptors(&self) -> bool {
        self.records
            .iter()
            .any(|r| matches!(r.event, TraceEvent::RangeCreated { .. }))
    }

    /// `RangeMismatchSent`, by where the server saw it (SHARD.md §3).
    // D-097
    #[must_use]
    pub fn mismatches_sent(&self) -> BTreeMap<MismatchAt, usize> {
        mismatches_sent_of(&self.records)
    }

    /// The largest in-memory log of any follower replica, against the entry bound
    /// [`FOLLOWER_LOG_BOUND`] (Stage B's exit; Q39).
    ///
    /// A follower compacts one tick after its log passes the threshold, and the
    /// entries of that tick's round, of the persist the compaction waits behind
    /// and of a catch-up batch a follower far behind takes in one go all land on
    /// top of the threshold — so the bound is a multiple of it, not the threshold
    /// itself.
    // PROPOSED(D-078): a follower compacts its log to its own applied index.
    fn follower_log_is_bounded(&self) -> Result<(), String> {
        let (longest, server) = self.largest_follower_log();
        if longest > FOLLOWER_LOG_BOUND {
            return Err(format!(
                "follower log: server {server} held {longest} entries in memory while not \
                 leading, over the bound of {FOLLOWER_LOG_BOUND} entries"
            ));
        }
        Ok(())
    }

    /// Liveness: on a uniform run, a client write to *every key* of a range whose
    /// unimpaired replicas form a majority completes within [`LIVENESS_TIMEOUTS`]
    /// maximum election timeouts of the last heal (SHARD.md §8).
    ///
    /// The bound is asked of every write to each key some client wrote to after the
    /// heal — the slowest of them is what is read
    /// ([`Report::writes_after_heal_by_key`]) — and of no other: a key no client
    /// wrote to in the window is no evidence of anything, and the two clients draw
    /// their keys at random. A key whose post-heal writes all stayed pending is the
    /// wedge this check is here to see. With no range left with a majority nothing
    /// is asked, as nothing was when the check was the cluster's. A key is asked where
    /// the range serving it at the run's end has a majority up: that range's majority is
    /// the one that can answer it, and after a split it is not the range the run started
    /// with (PROPOSED D-121, #148).
    ///
    /// The same bound is asked, per live range, of the recovery time proper: how
    /// long after the heal the first write to any key of that range completed
    /// ([`Report::writes_after_heal_by_starting_range`]). The per-key reading measures
    /// each write from its own call and so cannot carry that; the per-range one waits on
    /// no client's choice of key and so is not the client's idleness read as the
    /// cluster's (D-076). Once in some ten thousand runs it does wait on that choice, and
    /// then the range is judged from its first write (D-235).
    ///
    /// **And of each range a split cut, from its own first write** (PROPOSED D-121,
    /// #148). The reading from the heal is of the ranges the run started with, and a
    /// split makes two logs of one of them, so a wedged half beside a live sibling passes
    /// it on the sibling's completion. Each range a split cut, on either side, is asked
    /// what [`Report::liveness_by_final_range`] asks of every final range: its first
    /// completion within the bound of its first post-heal write in the history
    /// ([`Report::recoveries_by_final_range`]), and a half whose writes all stayed pending
    /// is the wedge. From that write and not from the heal, because a split leaves each
    /// half of a two-key range serving one key, and a half's first write is then one key's
    /// draw, the client's idleness again (D-076). A range no split cut is the same range
    /// in both maps and is read from the heal alone, as before. So a run with no split
    /// reads exactly as it did, and the reading from the heal is asked as it was, before
    /// the halves, so a run it failed still fails. What can still move a verdict, either
    /// way, is which keys the per-key reading asks: a key is asked on the majority of the
    /// range serving it, which differs from the starting map's only where a half has a
    /// majority up and the range the run started with does not, or the reverse.
    ///
    /// Public since PROPOSED D-086's merge with `main`: `sim/tests/node.rs` reads it
    /// directly to attribute a wedge under a variant, because [`Report::check`]
    /// reports a node's own failure first and a wedged range's clients retry their
    /// reads into `READS_OUTSTANDING` (issue #125) before the liveness clause is
    /// reached. Ask it as `check` does, of uniform schedules only (D-016).
    ///
    /// # Errors
    ///
    /// The violation, naming the key or the range and the bound.
    // PROPOSED(D-086): the fold is readable on its own, so a wedge is attributed.
    // PROPOSED(D-121): the keys and the halves are read through the range serving them.
    pub fn liveness(&self) -> Result<(), String> {
        let live = self.ranges_with_a_majority_up();
        if live.is_empty() {
            return Ok(());
        }
        let splits = self.splits_taken();
        let asked = self.every_key_written_after_the_heal(&live, &splits)?;
        self.ranges_recovered(&live, &splits)?;
        if asked == 0 {
            return Err(format!(
                "liveness: no client write completed after the last heal at {:?}",
                self.last_heal
            ));
        }
        Ok(())
    }

    /// [`Report::liveness`]'s per-range answer: the arms it asks of the ranges, in its
    /// order and in its words, without the per-key reading asked before them or the arm
    /// for the clients writing nothing asked after. D-076's reading from the heal over
    /// the map the run started with, then each range a split cut from its first post-heal
    /// write (PROPOSED D-121). `liveness` asks exactly this, through the same code, so
    /// what reads it reads `liveness`'s own answer about the ranges: `sim/tests/node.rs`
    /// asks it of runs the per-key reading reports first, where `liveness` itself names
    /// only the key. Ask it as `check` asks `liveness`, of uniform schedules only (D-016).
    ///
    /// # Errors
    ///
    /// The violation, naming the range and the bound.
    // PROPOSED(D-121): `liveness`'s per-range arms, readable on their own.
    pub fn liveness_of_the_ranges(&self) -> Result<(), String> {
        let live = self.ranges_with_a_majority_up();
        if live.is_empty() {
            return Ok(());
        }
        self.ranges_recovered(&live, &self.splits_taken())
    }

    /// The per-range arms of [`Report::liveness`], shared with
    /// [`Report::liveness_of_the_ranges`]: the reading from the heal over the starting map
    /// ([`Report::recovery_from_the_heal`]), asked as it was and first, so a run it failed
    /// still fails with its words; then each range a split cut, on either side, from its
    /// first post-heal write ([`Report::recovery_from_the_first_call`]).
    // PROPOSED(D-121): the halves are asked beside the reading from the heal.
    fn ranges_recovered(
        &self,
        live: &BTreeSet<u64>,
        splits: &[(u64, u64, Bytes, Instant)],
    ) -> Result<(), String> {
        self.recovery_from_the_heal(live)?;
        let cut: BTreeSet<u64> = splits
            .iter()
            .flat_map(|(parent, right, _, _)| [*parent, *right])
            .collect();
        self.recovery_from_the_first_call(live, splits, |range| cut.contains(&range))
    }

    /// The per-key reading of the write bound: every key some client wrote after the heal
    /// whose range serving it at the run's end ([`Report::serving_at`]) is in `live`, its
    /// slowest post-heal write from its own call within the bound, and a key whose
    /// post-heal writes all stayed pending the wedge ([`Report::writes_after_heal_by_key`]).
    /// The number of keys asked, or the first violation.
    // PROPOSED(D-071): the write bound is asked per key.
    // D-113: asked where the range serving the key at the end has a majority.
    // PROPOSED(D-121): on every run, and not only the sharded sweep's.
    fn every_key_written_after_the_heal(
        &self,
        live: &BTreeSet<u64>,
        splits: &[(u64, u64, Bytes, Instant)],
    ) -> Result<usize, String> {
        let bound = election_max() * LIVENESS_TIMEOUTS;
        let mut asked = 0usize;
        for (key, took) in self.writes_after_heal_by_key() {
            if !live.contains(&self.serving_at(splits, &key, self.ended)) {
                continue;
            }
            asked += 1;
            let key = String::from_utf8_lossy(&key).into_owned();
            match took {
                Some(took) if took <= bound => {}
                Some(took) => {
                    return Err(format!(
                        "liveness: the slowest client write to {key} after the last heal took {took:?} from its own call, over {bound:?}"
                    ));
                }
                None => {
                    return Err(format!(
                        "liveness: no client write to {key} completed after the last heal at {:?}",
                        self.last_heal
                    ));
                }
            }
        }
        Ok(asked)
    }

    /// The recovery time proper (D-076): per range of [`Report::key_range`] with a majority
    /// up, of those in `live`, the first write completed within the bound of **the heal**
    /// ([`Report::writes_after_heal_by_starting_range`]). A range that the clients asked for
    /// its first write too late for that is judged from that write
    /// (`Report::first_write_was_asked_late`).
    // PROPOSED(D-076): the recovery time proper is asked per range.
    // D-113: read beside the per-range arm from the first call.
    fn recovery_from_the_heal(&self, live: &BTreeSet<u64>) -> Result<(), String> {
        let bound = election_max() * LIVENESS_TIMEOUTS;
        for (range, took) in self.writes_after_heal_by_starting_range() {
            if !live.contains(&range) {
                continue;
            }
            match took {
                Some(took) if took <= bound => {}
                // D-235
                Some(took) if self.first_write_was_asked_late(range, took) => {}
                Some(took) => {
                    return Err(format!(
                        "liveness: range {range} took {took:?} after the last heal to complete a client write, over {bound:?}"
                    ));
                }
                // A range every one of whose post-heal writes stayed pending is
                // already the per-key reading's wedge, key by key; this arm is here
                // so the two readings cannot disagree about what pending means.
                None => {
                    return Err(format!(
                        "liveness: no client write to range {range} completed after the last heal at {:?}",
                        self.last_heal
                    ));
                }
            }
        }
        Ok(())
    }

    /// Whether it was the clients that made `range`'s first write after the last heal late,
    /// and not the range. That write completed `took` after the heal, which is over the bound.
    ///
    /// The clients draw their keys, and a range of two keys of eight can go without a write
    /// for two seconds while it answers every read. Then the time from the heal is the
    /// clients' and says nothing of the range. So four things are asked instead:
    ///
    /// - No server heard a write of the range that was asked for in the first three quarters
    ///   of the bound ([`heard`]). One that the network lost says nothing of the range
    ///   (D-222). One that a server heard and did not answer counts like any other, so a range
    ///   that had a write early is judged from the heal.
    /// - The write completed within the bound of the first one that a server heard.
    /// - Until then the range was not silent for longer than the bound, from the heal on:
    ///   between two of its answers there is never more. So it did come back in time. A
    ///   range that comes back too late is silent for longer, whatever it was asked for.
    /// - The clients did as they should: none sent an operation again as a range had refused it
    ///   ([`ClientRefreshes`], check 17). One that does is busy with that operation and asks
    ///   the other ranges for less, so this delay is its fault and stays a finding.
    ///
    /// A run without the clients' records, like a history written by hand, shows neither and
    /// is judged from the heal.
    // D-235
    fn first_write_was_asked_late(&self, range: u64, took: Duration) -> bool {
        let bound = election_max() * LIVENESS_TIMEOUTS;
        let completed = self.last_heal + took;
        let heard = heard(&self.records, self.cluster, self.last_heal, |key| {
            (self.key_range)(key) == range
        });
        let first = heard.iter().filter(|it| it.write).map(|it| it.asked).min();
        let within = |from: Instant, to: Instant| to.checked_duration_since(from);
        let late = first.and_then(|first| within(self.last_heal, first));
        let asked_late = late.is_some_and(|late| late >= bound * 3 / 4);
        let in_time = first
            .and_then(|first| within(first, completed))
            .is_some_and(|took| took <= bound);
        let mut answers: Vec<Instant> = heard
            .iter()
            .filter_map(|it| it.returned)
            .filter(|at| *at < completed)
            .collect();
        answers.sort_unstable();
        answers.push(completed);
        let mut last = self.last_heal;
        let never_silent = answers.into_iter().all(|at| {
            let silent = at.duration_since(last);
            last = at;
            silent <= bound
        });
        let mut clients = ClientRefreshes::default();
        for record in &self.records {
            clients.push(record);
        }
        asked_late && in_time && never_silent && clients.verdict().is_ok()
    }

    /// The live ranges that took longer than the bound from the last heal to complete a
    /// client's write, and are not at fault for it (`Report::first_write_was_asked_late`),
    /// each with that time. Empty on a run that liveness is not asked of. A sweep counts
    /// them, since they have to be few.
    // D-235
    #[must_use]
    pub fn first_writes_asked_late(&self) -> Vec<(u64, Duration)> {
        if !self.uniform() {
            return Vec::new();
        }
        let bound = election_max() * LIVENESS_TIMEOUTS;
        let live = self.ranges_with_a_majority_up();
        self.writes_after_heal_by_starting_range()
            .into_iter()
            .filter_map(|(range, took)| Some((range, took?)))
            .filter(|(range, took)| {
                live.contains(range)
                    && *took > bound
                    && self.first_write_was_asked_late(*range, *took)
            })
            .collect()
    }

    /// The per-range arm read from each range's first post-heal write in the history
    /// ([`Report::recoveries_by_final_range`]): of each range in `live` that `asked` picks,
    /// the first completion within the bound of that write's call, and a range whose
    /// post-heal writes all stayed pending the wedge. Not always the per-key reading's
    /// wedge: a key that completed a write on a parent before a split passes that
    /// reading, and the right half's own writes are what stayed pending.
    // D-113: the write bound per range the run ended with.
    // PROPOSED(D-121): shared by both liveness readings.
    fn recovery_from_the_first_call(
        &self,
        live: &BTreeSet<u64>,
        splits: &[(u64, u64, Bytes, Instant)],
        asked: impl Fn(u64) -> bool,
    ) -> Result<(), String> {
        let bound = election_max() * LIVENESS_TIMEOUTS;
        for (range, recovery) in self.recoveries_by(splits) {
            if !live.contains(&range) || !asked(range) {
                continue;
            }
            match recovery.first_completed {
                Some(completed) => {
                    let took = completed.duration_since(recovery.first_call.max(self.last_heal));
                    if took > bound {
                        return Err(format!(
                            "liveness: range {range} took {took:?} from its first client write after the last heal to complete one, over {bound:?}"
                        ));
                    }
                }
                None => {
                    return Err(format!(
                        "liveness: no client write to range {range} completed after the last heal at {:?}",
                        self.last_heal
                    ));
                }
            }
        }
        Ok(())
    }

    /// The range serving `key` where the run stopped: [`Report::key_range`]'s, then every
    /// split the trace took, read where the run stopped ([`Report::ended`]).
    // D-113: the write bound per range the run ended with.
    #[must_use]
    pub fn final_range_of(&self, key: &Bytes) -> u64 {
        self.serving_at(&self.splits_taken(), key, self.ended)
    }

    /// Per range the run ended with that some client wrote to after the last heal, when
    /// the first of those writes was called and when the first of them completed.
    /// The writes are the ones the per-key reading reads ([`Report::writes_after_heal_by_key`]).
    ///
    /// Each write is the range's that served its key **when it completed**, the log that
    /// committed it, and a write still pending is the range's serving its key where the
    /// run stopped, the log it waits on (`Report::serving_write`, D-102's two readings).
    /// Read where the run stopped instead, as this was until PROPOSED D-121, a write a
    /// parent committed before a split after the heal is its right half's, whose log did
    /// not exist yet, so a right half whose own writes all stay pending is passed on its
    /// parent's completion: one half's wedge behind the other's log, #148's shape by the
    /// map the run ended with. Every range a write is keyed to is one the run ended with,
    /// since a parent goes on as its left half.
    ///
    /// **The keying moves verdicts both ways.** The same completion, a parent's before its
    /// split of a key its right half serves later, is now the left half's evidence, so it
    /// can pass a left half the keying where the run stopped failed: one whose own first
    /// post-heal write was proposed and never committed and whose key was answered again
    /// only past the bound (#158's per-key fold passes that key). That is D-102's rule and
    /// not a widening: the parent's log, which the left half is, did commit a write then.
    /// [`Report::liveness`] cannot move that way, since it asked no half before PROPOSED
    /// D-121; [`Report::liveness_by_final_range`] can, and the owner is asked (D-121).
    // D-113: the write bound per range the run ended with.
    // PROPOSED(D-121): each write keyed by the range serving its key when it completed.
    #[must_use]
    pub fn recoveries_by_final_range(&self) -> BTreeMap<u64, Recovery> {
        self.recoveries_by(&self.splits_taken())
    }

    /// [`Report::recoveries_by_final_range`], over `splits` ([`Report::splits_taken`]).
    // PROPOSED(D-121): each write keyed by the range serving its key when it completed.
    fn recoveries_by(&self, splits: &[(u64, u64, Bytes, Instant)]) -> BTreeMap<u64, Recovery> {
        let mut by_range: BTreeMap<u64, Recovery> = BTreeMap::new();
        for op in self.post_heal_writes() {
            let range = self.serving_write(splits, op);
            let recovery = by_range.entry(range).or_insert(Recovery {
                first_call: op.call,
                first_completed: None,
            });
            recovery.first_call = recovery.first_call.min(op.call);
            recovery.first_completed = match (recovery.first_completed, op.ret) {
                (Some(one), Some(another)) => Some(one.min(another)),
                (one, another) => one.or(another),
            };
        }
        by_range
    }

    /// The write bound of [`Report::liveness`], asked per range the run ended with
    /// (SHARD.md §8), for a run whose ranges are made by splits: [`Report::key_range`] is
    /// the map the run started with, and on such a run it reads every key as one range's.
    ///
    /// - **Per key**, the same fold and the same bound: every key some client wrote after
    ///   the heal, its slowest write from its own call, asked where the range serving the
    ///   key at the run's end has a majority up ([`Report::ranges_with_a_majority_up`]).
    /// - **Per range**, what [`Report::recoveries_by_final_range`] reads, each write the
    ///   range's that served its key when it completed (PROPOSED D-121): a range whose
    ///   post-heal writes in the history all stayed pending is the wedge, and otherwise the
    ///   first completion comes within the bound of the first call in the history. That
    ///   call and not the heal, because a range here is as few as two of sixteen keys, and
    ///   a write to one sent to a node that does not lead it, or dropped, is abandoned
    ///   after one [`WRITE_TIMEOUT`] and never proposed, so it leaves no operation
    ///   (`lin.rs`): the delay is the clients' routing and the network's loss. Being the
    ///   history's, this origin moves with any stall in which nothing is proposed, so it
    ///   cannot say how long the cluster took to come back. The next arm can.
    /// - **The keyspace from the heal**, [`Report::liveness`]'s own per-range reading and
    ///   D-076's "how long after the heal the range became writable at all", kept beside
    ///   the arm above: per range of [`Report::key_range`] with a majority up, the first
    ///   write completed within the bound of the heal. A run whose keys all start in one
    ///   range asks that of its whole keyspace.
    /// - **The clients wrote nothing**, the arm [`Report::liveness`] ends with, is asked
    ///   where every range the history touched has a majority up. Where only some have, a
    ///   live range with no write in the history says nothing.
    ///
    /// **What this cannot see** (#197, #158). Every arm reads the history, and a write no
    /// leader proposed is not in it, so a range whose clients asked for writes that nothing
    /// proposed is in none of them: no client having drawn its keys and no leader having
    /// taken its writes read the same, and a live range with no leader passes. And the
    /// first completion ends the question: a range that recovers and then wedges passes,
    /// as does a key with one completed write and one left pending. Neither is new here;
    /// D-103's reading from the invocations is not a drop-in, as #197 measures.
    ///
    /// **What moved against [`Report::liveness`] under the map that starts every key in one
    /// range** (D-113 §5). The bound is the same constant, the whole-keyspace
    /// reading from the heal is the same code, and every key that reading asks is still
    /// asked: a voter impaired on any final range is on a refused node, and a refused
    /// bootstrap node impairs every range configuration names, so if the first range has a
    /// majority up every final range has. `sim/tests/shard.rs` asserts that inclusion on
    /// every seed, and it says nothing of a reading's origin. The arm read from each
    /// range's first call is an addition, and it is weaker than asking each final range
    /// from the heal would be, which nothing here asks. The arm for the clients writing
    /// nothing asks less, on purpose: that is §2 (c)'s false arm.
    ///
    /// # Errors
    ///
    /// The violation, naming the key or the range and the bound.
    // D-113: the write bound per range the run ended with.
    // PROPOSED(D-121): its arms shared with `liveness`, which asks them of a split's halves.
    pub fn liveness_by_final_range(&self) -> Result<(), String> {
        let live = self.ranges_with_a_majority_up();
        if live.is_empty() {
            return Ok(());
        }
        let splits = self.splits_taken();
        let asked = self.every_key_written_after_the_heal(&live, &splits)?;
        self.recovery_from_the_first_call(&live, &splits, |_| true)?;
        self.recovery_from_the_heal(&live)?;
        let touched: BTreeSet<u64> = self
            .history
            .ops
            .iter()
            .map(|op| self.serving_at(&splits, op.op.key(), self.ended))
            .collect();
        if asked == 0 && touched.iter().all(|range| live.contains(range)) {
            return Err(format!(
                "liveness: no client write completed after the last heal at {:?}",
                self.last_heal
            ));
        }
        Ok(())
    }

    /// Whether reading records by decision time (D-047) moved this run's
    /// verdict, given `verdict`, the result [`Report::check`] returned: the check
    /// as it stood reads the pre-vote and timer checks' records by durability time,
    /// and every other check is the same under both. Worked out from `verdict`
    /// without running the checks that do not move — the linearizability search
    /// above all — so a sweep can report, on every seed, what the entry changed.
    /// The pre-vote check `verdict` comes from also excuses a term change taken
    /// from a message received before the isolation (D-050), so a catch removed
    /// here is removed by either reading.
    // D-047: every trace record carries its decision time and its durability time.
    #[must_use]
    pub fn moved_by_decision_time(&self, verdict: &Result<(), String>) -> Option<Moved> {
        let live = self.uniform();
        let by_durability = |from_pre_vote: bool| -> Result<(), String> {
            if from_pre_vote {
                self.isolation_keeps_the_term_by(RecordTime::Durable)?;
                if live {
                    self.liveness()?;
                }
            }
            if live {
                self.timers_fire_by(RecordTime::Durable)?;
            }
            Ok(())
        };
        match verdict {
            Ok(()) => by_durability(true).err().map(Moved::Lost),
            Err(violation) => {
                let what = violation
                    .split_once(": ")
                    .map_or(violation.as_str(), |(_, what)| what);
                let from_pre_vote = what.starts_with("pre-vote: ");
                if !from_pre_vote && !what.starts_with("timers: ") {
                    return None;
                }
                // A run that failed the timer check passed the pre-vote check by
                // decision time; by durability time it may fail there instead.
                if !from_pre_vote
                    && self
                        .isolation_keeps_the_term_by(RecordTime::Durable)
                        .is_err()
                {
                    return None;
                }
                by_durability(from_pre_vote)
                    .is_ok()
                    .then(|| Moved::Gained(what.to_owned()))
            }
        }
    }

    /// The records of `server` decided before `at` and traced at or after it: the
    /// decisions a timer-check flag at `at` can straddle (D-047).
    // D-047: every trace record carries its decision time and its durability time.
    #[must_use]
    pub fn decisions_straddling(&self, server: u64, at: Instant) -> Vec<&TraceRecord> {
        self.records
            .iter()
            .filter(|r| r.node.is_some_and(|node| u64::from(node.get()) == server))
            .filter(|r| r.decided < at && at <= r.at)
            .collect()
    }

    /// Pre-vote (thesis §9.6): a server that receives nothing does not raise its
    /// term. Checked over every isolation the schedule made: the server's term at
    /// the heal equals its term when the isolation began. An isolation during
    /// which the server was refused, re-seeded or finished installing a snapshot
    /// is skipped: an install's restatement re-states the term the stream
    /// carried, which is no election of the isolated server's (RAFT.md §3).
    ///
    /// The check is about why the server's term moved, so it reads each term
    /// record by the time its step decided it (D-047), and a term change whose
    /// step took a message the server had received by the isolation's start is
    /// that message's doing, however long the message waited for the step (D-050):
    /// [`Report::isolation_keeps_the_term_by_cause`].
    fn isolation_keeps_the_term(&self) -> Result<(), String> {
        self.isolation_keeps_the_term_by_cause()
    }

    /// The pre-vote check [`Report::check`] makes: the check by decision time,
    /// [`Report::isolation_keeps_the_term_by`] under [`RecordTime::Decided`], except
    /// that an isolation is not flagged when every change of its server's term
    /// decided inside the window was taken from a peer's message the server had
    /// received by the window's start ([`TraceRecord::received`]). The server knows
    /// when it received the message and says so on the record, so the check asks
    /// whether the cause arrived before the window without modelling the inbox a
    /// message waits in behind a persist or an install.
    ///
    /// It flags nothing the check by decision time does not: it is that check's
    /// verdict with a named excuse. A change of term from a step that took no
    /// peer's message — a campaign on the server's own timer without pre-vote, a
    /// restatement, a completion — carries no receipt and is flagged as before,
    /// whatever else changed the term in the same window. A candidacy stepped from a
    /// granting `PreVoteResponse`, or from a `TimeoutNow`, carries the receipt of
    /// that message, and is excused when it was received by the isolation's start,
    /// like any change a message caused: the election was decided by what reached
    /// the server before it was cut off.
    ///
    /// # Errors
    ///
    /// The first isolation the check by decision time flags whose term changes
    /// inside the window are not all taken from messages received by its start, in
    /// that check's words.
    // PROPOSED(D-050): a term's record carries when the message its step took was
    // received.
    pub fn isolation_keeps_the_term_by_cause(&self) -> Result<(), String> {
        let records = self.pre_vote_records();
        let streams = self.install_stream_terms();
        self.isolations
            .iter()
            .try_for_each(|&(server, from, until)| {
                Self::keeps_its_term_by_cause(&records, &streams, server, from, until)
            })
    }

    /// [`Report::isolation_keeps_the_term_by_cause`] on one isolation: `server` cut
    /// off from `from` to `until`, one of [`Report::isolations`].
    ///
    /// # Errors
    ///
    /// The isolation's violation, in the check's words.
    // PROPOSED(D-050): a term's record carries when the message its step took was
    // received.
    pub fn isolation_keeps_its_term_by_cause(
        &self,
        server: u64,
        from: Instant,
        until: Instant,
    ) -> Result<(), String> {
        Self::keeps_its_term_by_cause(
            &self.pre_vote_records(),
            &self.install_stream_terms(),
            server,
            from,
            until,
        )
    }

    /// [`Report::isolation_keeps_its_term_by_cause`] over `records`, the
    /// [`Report::pre_vote_records`].
    // PROPOSED(D-052): the pre-vote check reads its records from one pass over the
    // trace.
    fn keeps_its_term_by_cause(
        records: &[&TraceRecord],
        streams: &StreamTerms,
        server: u64,
        from: Instant,
        until: Instant,
    ) -> Result<(), String> {
        Self::ranges_of(records, server)
            .into_iter()
            .try_for_each(|range| {
                Self::replica_keeps_its_term_by_cause(records, streams, range, server, from, until)
            })
    }

    /// [`Report::keeps_its_term_by_cause`] on one replica of the isolated server:
    /// the property is per (range, server) (SHARD.md §8), and the excuse is that
    /// replica's own.
    // PROPOSED(D-071): pre-vote's property is per (range, server).
    fn replica_keeps_its_term_by_cause(
        records: &[&TraceRecord],
        streams: &StreamTerms,
        range: u64,
        server: u64,
        from: Instant,
        until: Instant,
    ) -> Result<(), String> {
        let verdict = Self::replica_keeps_its_term_by(
            records,
            streams,
            RecordTime::Decided,
            range,
            server,
            from,
            until,
        );
        if verdict.is_ok() {
            return verdict;
        }
        let changes = Self::term_changes_decided_in(records, range, server, from, until);
        let caused_before = !changes.is_empty()
            && changes
                .iter()
                .all(|r| r.received().is_some_and(|received| received <= from));
        if caused_before { Ok(()) } else { verdict }
    }

    /// Every range the trace shows a replica of on `server`, from `records`, the
    /// [`Report::pre_vote_records`]: the replicas whose terms the pre-vote property
    /// is asked of, which are the replicas that stepped.
    ///
    /// A replica's term record is the only thing read. A `RangeCreated` on the node
    /// adds nothing: a replica that ever steps traces a term record, and one that
    /// never steps has no term to keep — while the creation's `floor_term` would be
    /// read as the term the window began with and its absent term record as 0, so
    /// an arm for it could only report a raise "from `floor_term` to 0" that never
    /// happened. The creation is still read for the floor term of a replica that
    /// *does* step ([`Report::created_term_in`]).
    // PROPOSED(D-071): pre-vote's property is per (range, server).
    fn ranges_of(records: &[&TraceRecord], server: u64) -> BTreeSet<u64> {
        records
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::RaftTerm {
                    server: s, range, ..
                } if *s == server => Some(*range),
                _ => None,
            })
            .collect()
    }

    /// `server`'s term records decided in `(from, until]` that change its term from
    /// the term record before them, in record order: what D-050's excuse reads for an
    /// isolation from `from` to `until`.
    // PROPOSED(D-050): a term's record carries when the message its step took was
    // received.
    #[must_use]
    pub fn isolation_term_changes(
        &self,
        server: u64,
        from: Instant,
        until: Instant,
    ) -> Vec<&TraceRecord> {
        let records = self.pre_vote_records();
        Self::ranges_of(&records, server)
            .into_iter()
            .flat_map(|range| Self::term_changes_decided_in(&records, range, server, from, until))
            .collect()
    }

    /// The records the pre-vote check and its predicates read, in record order:
    /// every term record, and every record the check's skip looks for. The trace
    /// holds tens of thousands of records and these a few hundred, so a check over
    /// every isolation passes over the trace once and reads each isolation from
    /// these alone; filtering to the kinds the helpers match keeps every answer.
    // PROPOSED(D-052): the pre-vote check reads its records from one pass over the
    // trace.
    fn pre_vote_records(&self) -> Vec<&TraceRecord> {
        self.records
            .iter()
            .filter(|r| {
                matches!(
                    &r.event,
                    TraceEvent::RaftTerm { .. }
                        | TraceEvent::RaftRefused { .. }
                        | TraceEvent::RaftReseeded { .. }
                        | TraceEvent::RaftSnapshot { taken: false, .. }
                        | TraceEvent::RangeCreated { .. }
                        // D-112: an install's restatement is read as the
                        // term its creation wrote ([`Report::installed_term`]).
                        | TraceEvent::RaftRecovered { .. }
                )
            })
            .collect()
    }

    /// `server`'s term records decided in `(from, until]` that change its term from
    /// the term record before them, in record order, from `records`, the
    /// [`Report::pre_vote_records`].
    // PROPOSED(D-050): a term's record carries when the message its step took was
    // received.
    fn term_changes_decided_in<'a>(
        records: &[&'a TraceRecord],
        range: u64,
        server: u64,
        from: Instant,
        until: Instant,
    ) -> Vec<&'a TraceRecord> {
        let mut previous = 0;
        let mut changes = Vec::new();
        for &record in records {
            let TraceEvent::RaftTerm {
                server: s,
                range: g,
                term,
                ..
            } = &record.event
            else {
                continue;
            };
            if (*g, *s) != (range, server) {
                continue;
            }
            if *term != previous && from < record.decided && record.decided <= until {
                changes.push(record);
            }
            previous = *term;
        }
        changes
    }

    /// The pre-vote check with the server's term records read by `time`: under
    /// [`RecordTime::Decided`] the check [`Report::check`] makes, and under
    /// [`RecordTime::Durable`] the check as it stood before D-047, word
    /// for word. One function for both, so the two cannot drift apart and a pinned
    /// seed can show the gap and the fix side by side.
    ///
    /// Only the term records move with `time`. The skip reads the durability time
    /// under both: it stands in for an install's or a re-seed's restatement landing
    /// inside the window, which is traced when the new incarnation starts, after
    /// the event the skip looks for is durable, so when that event was *recorded*
    /// is the nearer bound on where the restatement lands.
    ///
    /// # Errors
    ///
    /// The first isolation whose server's term differs at its heal from its term at
    /// its start, read by `time`.
    // D-047: every trace record carries its decision time and its durability time.
    pub fn isolation_keeps_the_term_by(&self, time: RecordTime) -> Result<(), String> {
        let records = self.pre_vote_records();
        let streams = self.install_stream_terms();
        self.isolations
            .iter()
            .try_for_each(|&(server, from, until)| {
                Self::keeps_its_term_by(&records, &streams, time, server, from, until)
            })
    }

    /// [`Report::isolation_keeps_the_term_by`] on one isolation: `server` cut off
    /// from `from` to `until`, one of [`Report::isolations`].
    ///
    /// # Errors
    ///
    /// The isolation's violation, in the check's words.
    pub fn isolation_keeps_its_term_by(
        &self,
        time: RecordTime,
        server: u64,
        from: Instant,
        until: Instant,
    ) -> Result<(), String> {
        Self::keeps_its_term_by(
            &self.pre_vote_records(),
            &self.install_stream_terms(),
            time,
            server,
            from,
            until,
        )
    }

    /// [`Report::isolation_keeps_its_term_by`] over `records`, the
    /// [`Report::pre_vote_records`].
    // PROPOSED(D-052): the pre-vote check reads its records from one pass over the
    // trace.
    fn keeps_its_term_by(
        records: &[&TraceRecord],
        streams: &StreamTerms,
        time: RecordTime,
        server: u64,
        from: Instant,
        until: Instant,
    ) -> Result<(), String> {
        Self::ranges_of(records, server)
            .into_iter()
            .try_for_each(|range| {
                Self::replica_keeps_its_term_by(records, streams, time, range, server, from, until)
            })
    }

    /// [`Report::keeps_its_term_by`] on one replica of the isolated server: the
    /// property is per (range, server) (SHARD.md §8), since a term is a range's and
    /// one range's election says nothing of another's.
    ///
    /// A range created on the isolated node during the isolation takes the term of
    /// its `RangeCreated` as the term the isolation began with (SHARD.md §8): the
    /// replica did not exist at the start, and the term its creation names is no
    /// election of its own.
    ///
    /// A replica an install created *before* the isolation, whose core first states
    /// its term inside it, takes that restatement's term as the term the isolation
    /// began with, where it equals the term of the stream the install completed
    /// ([`Report::installed_term`], D-112). The switch wrote that term before
    /// the window, and no core of the replica exists to change it until the
    /// restatement. What the check still trusts is that pairing: the stream is read
    /// as the done chunk of the creation's snapshot delivered last to the node by the
    /// time its switch was decided, and a restatement of exactly that term, after a
    /// `RaftRecovered` of it, is read as the creation's.
    ///
    /// The violation names the server, the terms and the window and not the range,
    /// which forty-four pinned assertions take word for word and a run of this stage
    /// has one of; the stage that gives a node many ranges moves those pins and
    /// names it there (SHARD.md, Stage B, the commits that move schedules).
    // PROPOSED(D-071): pre-vote's property is per (range, server).
    fn replica_keeps_its_term_by(
        records: &[&TraceRecord],
        streams: &StreamTerms,
        time: RecordTime,
        range: u64,
        server: u64,
        from: Instant,
        until: Instant,
    ) -> Result<(), String> {
        if Self::reseeding_during(records, range, server, from, until) {
            return Ok(());
        }
        // PROPOSED(D-127): a replica created inside the window by the reading's own clock
        // begins it at the term its creation wrote, where the trace states that term.
        let before = match Self::created_term_by(records, streams, time, range, server, from, until)
        {
            Some(created) => created,
            None => match Self::term_by(records, streams, range, server, time, from) {
                0 => Self::created_term_in(records, range, server, from, until).unwrap_or(0),
                term => term,
            },
        };
        let after = Self::term_by(records, streams, range, server, time, until);
        if after != before {
            return Err(format!(
                "pre-vote: server {server} raised its term from {before} to {after} while isolated from {from:?} to {until:?}"
            ));
        }
        Ok(())
    }

    /// Whether *any* replica on `server` was refused, re-seeded or finished
    /// installing a snapshot while isolated from `from` to `until`, by when those
    /// records were traced: the skip the pinned-seed straddle predicates take,
    /// where the pre-vote check takes it per replica
    /// ([`Report::reseeding_during`]). It is the skip as it stood before the
    /// property was keyed by (range, server), so a pin's predicate reads the
    /// window it was pinned on.
    // PROPOSED(D-071): pre-vote's property is per (range, server).
    fn reseeding_during_any(
        records: &[&TraceRecord],
        server: u64,
        from: Instant,
        until: Instant,
    ) -> bool {
        records.iter().any(|r| {
            r.at >= from
                && r.at <= until
                && matches!(&r.event,
                    TraceEvent::RaftRefused { server: s, .. }
                    | TraceEvent::RaftReseeded { server: s, .. }
                    | TraceEvent::RaftSnapshot { server: s, taken: false, .. }
                    if *s == server)
        })
    }

    /// The term `server`'s replica of `range` was created with, where its last creation
    /// falls inside `(from, until]` read by `time`, as the term records are, and the trace
    /// states that term: a split's floor term, or an install's where D-112 ties it to its
    /// stream ([`Report::installed_term`]). `None` where no creation falls there, or the
    /// last one's term cannot be read, which leaves the window read as before. From
    /// `records`, the [`Report::pre_vote_records`].
    ///
    /// The window then begins at that term: the replica the window ends with is the one
    /// that creation made, and the term it was made with is no election of the isolated
    /// server's. An install's term is its stream's, whose done chunk reached the node by
    /// the switch's decision, and nothing reaches a node once it is cut off; a split's is
    /// its floor's. A raise after the creation is still a raise, from that term.
    ///
    /// On a node that has left the range and comes back, an install starts the replica in the
    /// term of the one before it, where that is above the stream's (SHARD.md §7, D-211). The
    /// term cannot be read from the stream then, and the window is read as before: from the
    /// last term of the replica before, which is the one the new replica starts in.
    ///
    /// Without it the decided reading compared two replicas. Shard seed 2147 on the plain
    /// schedule: node 3's refusal at 5.487 s left its range 30 a placeholder with no core;
    /// the install of a term-5 stream, delivered before the isolation from 6.088 s to
    /// 6.441 s, was decided at 6.389 s inside it and traced at 6.449 s after it; and the
    /// check read the start from the term-4 replica the refusal had taken away and the end
    /// from the install, "raised its term from 4 to 5". The skip and
    /// [`Report::created_term_in`] read the creation's trace time, past the window.
    // PROPOSED(D-127): a creation inside the window, by the reading's clock, starts it.
    fn created_term_by(
        records: &[&TraceRecord],
        streams: &StreamTerms,
        time: RecordTime,
        range: u64,
        server: u64,
        from: Instant,
        until: Instant,
    ) -> Option<u64> {
        let (index, created) = records.iter().enumerate().rev().find(|(_, record)| {
            matches!(&record.event, TraceEvent::RangeCreated { range: g, .. } if *g == range)
                && record.node.map(|node| u64::from(node.get())) == Some(server)
                && from < time.of(record)
                && time.of(record) <= until
        })?;
        match &created.event {
            TraceEvent::RangeCreated {
                cause: ananke_env::RangeCause::Split,
                floor_term,
                ..
            } => Some(*floor_term),
            TraceEvent::RangeCreated {
                cause: ananke_env::RangeCause::Snapshot,
                ..
            } => Self::installed_term(records, streams, index, range, server),
            _ => None,
        }
    }

    /// The floor term of `server`'s replica of `range` where its `RangeCreated` was
    /// traced while the server was isolated from `from` to `until`, and `None`
    /// otherwise; from `records`, the [`Report::pre_vote_records`].
    // PROPOSED(D-071): pre-vote's property is per (range, server).
    fn created_term_in(
        records: &[&TraceRecord],
        range: u64,
        server: u64,
        from: Instant,
        until: Instant,
    ) -> Option<u64> {
        records.iter().find_map(|record| match &record.event {
            TraceEvent::RangeCreated {
                range: g,
                floor_term,
                ..
            } if *g == range
                && record.node.map(|node| u64::from(node.get())) == Some(server)
                && record.at >= from
                && record.at <= until =>
            {
                Some(*floor_term)
            }
            _ => None,
        })
    }

    /// Whether `server` was refused, re-seeded or finished installing a snapshot
    /// while isolated from `from` to `until`, by when those records were traced:
    /// the pre-vote check's skip; from `records`, the [`Report::pre_vote_records`].
    fn reseeding_during(
        records: &[&TraceRecord],
        range: u64,
        server: u64,
        from: Instant,
        until: Instant,
    ) -> bool {
        records.iter().any(|r| {
            r.at >= from
                && r.at <= until
                && match &r.event {
                    // A node's refusal is its whole store's, so it skips every
                    // range on it; the re-seed and the install are one replica's
                    // (SHARD.md §8).
                    TraceEvent::RaftRefused { server: s, .. } => *s == server,
                    TraceEvent::RaftReseeded {
                        server: s,
                        range: g,
                    }
                    | TraceEvent::RaftSnapshot {
                        server: s,
                        range: g,
                        taken: false,
                        ..
                    } => (*g, *s) == (range, server),
                    _ => false,
                }
        })
    }

    /// `server`'s term at `at`: its last `RaftTerm` whose `time` is at or before
    /// `at`, 0 before any. A server's term records come from one task's steps in
    /// sequence, each decided after the one before was traced, so their decision
    /// times rise with their order just as their durability times do, and the last
    /// such record is the latest either way. From `records`, the
    /// [`Report::pre_vote_records`].
    fn term_by(
        records: &[&TraceRecord],
        streams: &StreamTerms,
        range: u64,
        server: u64,
        time: RecordTime,
        at: Instant,
    ) -> u64 {
        let on = |r: &TraceRecord| r.node.map(|node| u64::from(node.get())) == Some(server);
        // Each source of the replica's term by `at`, with where it stands: `None` for an
        // install's creation, whose term the trace states only at the replica's
        // restatement ([`Report::installed_term`]).
        let sources: Vec<(usize, Option<u64>)> = records
            .iter()
            .enumerate()
            .filter(|(_, r)| time.of(r) <= at)
            .filter_map(|(index, r)| match &r.event {
                TraceEvent::RaftTerm {
                    server: s,
                    range: g,
                    term,
                    ..
                } if (*g, *s) == (range, server) => Some((index, Some(*term))),
                // A right half starts at its floor's term (SHARD.md §5, Q20) and
                // traces no `RaftTerm` for it: the creation is the term's source
                // until an election moves it, else a replica created before an
                // isolation reads as raising its term from 0 at its first pre-vote
                // inside it (D-100).
                TraceEvent::RangeCreated {
                    range: g,
                    cause: ananke_env::RangeCause::Split,
                    floor_term,
                    ..
                } if *g == range && on(r) => Some((index, Some(*floor_term))),
                // D-112: an install's creation, a placeholder's or a
                // re-seed's.
                TraceEvent::RangeCreated {
                    range: g,
                    cause: ananke_env::RangeCause::Snapshot,
                    ..
                } if *g == range && on(r) => Some((index, None)),
                _ => None,
            })
            .collect();
        // The latest source. An install's creation the trace cannot tie to the term its
        // stream carried gives way to the source before it. That is the reading before
        // D-112 whenever the source before it is a term record, a split's creation or
        // nothing; an install's creation before it gives nothing either, unless its own
        // restatement came before the creation after it, which the latest source would
        // then be ([`Report::installed_term`]; #184's review, N4).
        for &(index, term) in sources.iter().rev() {
            match term {
                Some(term) => return term,
                None => {
                    if let Some(term) = Self::installed_term(records, streams, index, range, server)
                    {
                        return term;
                    }
                }
            }
        }
        0
    }

    /// The term an install's creation wrote, as the trace states it (D-112):
    /// the term of the replica's restatement after the creation at `created` in
    /// `records`, when that restatement is the term the install's stream carried.
    ///
    /// The switch writes the replica's whole state, its term the stream's or the later one
    /// that its node kept of the replica before it (D-211), durably and
    /// before anything is awaited, and traces `RangeCreated { cause: snapshot }` there.
    /// The term itself is first traced at the replica's restatement, when its core
    /// starts: `RaftRecovered` and then `RaftTerm` with role `follower` and no receipt
    /// (D-109 §2, `created_by_install`; a re-seeded replica's `installed`). Between the
    /// two no core of the replica exists and nothing can change its term, so the
    /// restatement's term is the creation's. It is taken only where it equals the term of
    /// the stream the install completed ([`Report::install_stream_terms`]): a restatement
    /// of any other term, or a first term record of any other shape, is not the
    /// creation's term and gives `None`.
    ///
    /// The restatement is looked for up to the replica's next creation and no further: a
    /// term record after a later creation is that creation's (#184's review, N4). So an
    /// install's creation the fold falls back past, because the creation after it could
    /// not be paired, gives `None` unless its own restatement came before that later
    /// creation, and the fold reads on as it did before D-112.
    // D-112: the pre-vote fold reads an install's creation as a term source.
    fn installed_term(
        records: &[&TraceRecord],
        streams: &StreamTerms,
        created: usize,
        range: u64,
        server: u64,
    ) -> Option<u64> {
        let creation = records.get(created)?;
        let stream = *streams.get(&(server, range, creation.at))?;
        let mut recovered = None;
        for record in &records[created + 1..] {
            match &record.event {
                TraceEvent::RangeCreated { range: g, .. }
                    if *g == range
                        && record.node.map(|node| u64::from(node.get())) == Some(server) =>
                {
                    return None;
                }
                TraceEvent::RaftRecovered {
                    server: s,
                    range: g,
                    term,
                    ..
                } if (*g, *s) == (range, server) => recovered = Some(*term),
                TraceEvent::RaftTerm {
                    server: s,
                    range: g,
                    term,
                    role,
                    received,
                } if (*g, *s) == (range, server) => {
                    let restated =
                        recovered == Some(*term) && *role == "follower" && received.is_none();
                    return (restated && *term == stream).then_some(*term);
                }
                _ => {}
            }
        }
        None
    }

    /// The term of the stream each install's creation completed (D-112): for
    /// every `RangeCreated { cause: snapshot }` on a node, the term of the last
    /// `InstallSnapshot` chunk of that range marked done, for the snapshot the creation
    /// names (its floor index and term), delivered to the node by the time the switch
    /// was decided (`decided`, the install's decision, and not when its creation was
    /// traced, which is later: a chunk delivered between the two cannot be the one the
    /// switch installed; #184's review, N1). Last means delivered last.
    /// That chunk's term is the stream's identity's, which the switch writes as the
    /// replica's term (`Identity`, the repair's `term`), unless its node kept a later one
    /// (D-211). Keyed by (server, range, when
    /// the creation was traced). A creation no delivered chunk matches is absent, and
    /// the pre-vote fold then takes nothing from it (`Report::installed_term`).
    ///
    /// It reads the node's deliveries backwards from each creation and decodes only the
    /// payloads of messages delivered to that node, and an install's creation is rare,
    /// so the one pass over the trace it adds to the pre-vote check is all it costs a
    /// seed with none.
    #[must_use]
    pub fn install_stream_terms(&self) -> StreamTerms {
        let mut terms = StreamTerms::new();
        for (at, record) in self.records.iter().enumerate() {
            let TraceEvent::RangeCreated {
                range,
                cause: ananke_env::RangeCause::Snapshot,
                floor_index,
                floor_term,
                ..
            } = &record.event
            else {
                continue;
            };
            let Some(server) = record.node.map(|node| u64::from(node.get())) else {
                continue;
            };
            // The deliveries to the node by the switch's decision, by where each
            // stands, and the matching chunk delivered last among them.
            let mut pending: BTreeMap<ananke_env::MessageId, usize> = BTreeMap::new();
            let mut latest: Option<(usize, u64)> = None;
            for (position, earlier) in self.records[..at].iter().enumerate().rev() {
                // Every delivery not yet seen stands before `position`: once the latest
                // match is later than every delivery still waiting for its send, no
                // earlier record can change the answer.
                if let Some((delivered_at, _)) = latest
                    && pending.values().all(|waiting| *waiting < delivered_at)
                {
                    break;
                }
                match &earlier.event {
                    TraceEvent::MessageDelivered { id, .. }
                        if earlier.at <= record.decided
                            && earlier.node.map(|node| u64::from(node.get())) == Some(server) =>
                    {
                        pending.insert(*id, position);
                    }
                    TraceEvent::MessageSent { id, payload, .. } => {
                        let Some(delivered_at) = pending.remove(id) else {
                            continue;
                        };
                        let stream =
                            messages_of(payload)
                                .into_iter()
                                .find_map(|(group, message)| match message {
                                    Message::InstallSnapshot {
                                        term,
                                        last_index,
                                        last_term,
                                        done: true,
                                        ..
                                    } if group == *range
                                        && last_index == *floor_index
                                        && last_term == *floor_term =>
                                    {
                                        Some(term)
                                    }
                                    _ => None,
                                });
                        if let Some(term) = stream
                            && latest.is_none_or(|(best, _)| delivered_at > best)
                        {
                            latest = Some((delivered_at, term));
                        }
                    }
                    _ => {}
                }
            }
            if let Some((_, term)) = latest {
                terms.insert((server, *range, record.at), term);
            }
        }
        terms
    }

    /// Election timers fire (moirae rule 5): a running replica that is not the
    /// leader of its range campaigns within [`TIMER_TIMEOUTS`] maximum election
    /// timeouts of the last AppendEntries it received from a leader of that range's
    /// term or later, the last vote it granted, its range's `RangeCreated`, or its
    /// start. Only a replica that may campaign owes an election (D-174): a voter, on
    /// either side while it is joint, of its own configuration in force, which its node
    /// states in `RaftConfig`; and a server that this configuration leaves out, for as
    /// long as its records do not say that it knows that entry to be committed (D-213).
    /// A replica that starts to owe one is measured from there. A removed replica owes
    /// none from its `RangeRemoved` until the node holds the range again. A re-seeded
    /// server is exempt: it never campaigns on that store, by design (RAFT.md §3,
    /// D-035). So is a placeholder, from its `RangeReplicaCreated` to its range's
    /// `RangeCreated` on that node: it has no core and runs no timer (SHARD.md §8,
    /// D-109). So is a replica whose core the node holds for a live install, from the
    /// install's decision to the restatement its switch traces (PROPOSED D-091) or,
    /// where the hold ends with no switch, to its release, which resets its clock
    /// (PROPOSED D-134). A replica whose core the node holds to delete it is not exempt, and its
    /// silence is measured without the hold. That begins at its `RangeCollectionHeld` and ends at
    /// the deletion or, where the node lets the core go with nothing deleted, at its
    /// `RangeCollectionReleased`. The deletion's turn is where the node last ended an install of
    /// another range in the hold, or a take of one that it had begun before the hold, and else the
    /// hold's beginning. One of the two has to end the hold
    /// within [`COLLECTION_HOLD_WINDOWS`] minimum election timeouts of the turn, the whole hold
    /// may be no longer than an install's (D-247), and it has to be the only one in that silence.
    /// Any other hold counts as silence. A hold of that kind that neither of the two ends is a gap
    /// itself too, once it is past the bound from its turn, or past an install's in all (D-166,
    /// D-247). The first
    /// gap [`Report::replay_timers`] finds under every reset arm, in a range whose unimpaired
    /// replicas form a majority (SHARD.md §8), is the violation.
    ///
    /// The check is per (range, server) (SHARD.md §8): a replica's timer is its
    /// own, reset by what reaches *it*, so one range's heartbeats must not stand in
    /// for another's silence on the same node.
    ///
    /// Whether a replica campaigned in time is about when it decided to, so the
    /// replay reads every record by its decision time (D-047).
    fn timers_fire(&self) -> Result<(), String> {
        self.timers_fire_by(RecordTime::Decided)
    }

    /// The timer check with the records read by `time`: under
    /// [`RecordTime::Durable`], the check as it stood before D-047.
    // D-047: every trace record carries its decision time and its durability time.
    fn timers_fire_by(&self, time: RecordTime) -> Result<(), String> {
        let live = self.ranges_with_a_majority_up();
        self.timers_fire_in(&live, time).map(|_| ())
    }

    /// [`Report::timers_fire_by`] of the ranges in `live`, and the replicas it asked for no
    /// election ([`Report::timer_skips`]).
    // D-166: a report says what the check had to judge.
    fn timers_fire_in(&self, live: &BTreeSet<u64>, time: RecordTime) -> Result<TimerSkips, String> {
        let mut first = None;
        let replay = self.replay_timers(
            TimerResets::ALL,
            time,
            |gap| {
                if !live.contains(&gap.range) {
                    return ControlFlow::Continue(());
                }
                first = Some(gap);
                ControlFlow::Break(())
            },
            None,
        );
        if let Some(gap) = first {
            return Err(gap.violation());
        }
        // D-237: the replay leaves out a core that an install holds, whatever ends the hold. So
        // the hold itself is asked for its length, and by nothing but its two ends.
        let long = self.install_holds().into_iter().find(|hold| {
            live.contains(&hold.range) && hold.lasted() > self.install_hold_bound(hold.server)
        });
        long.map_or(Ok(replay.skips), |hold| {
            Err(hold.violation(self.install_hold_bound(hold.server)))
        })
    }

    /// The timer check's bound for `server`: [`TIMER_TIMEOUTS`] maximum election
    /// timeouts by its own clock, which a slow clock takes longer to measure in
    /// global time.
    fn timer_bound(&self, server: u64) -> Duration {
        self.by_its_clock(server, election_max() * TIMER_TIMEOUTS)
    }

    /// The longest hold for a deletion that excuses a replica of `server` in the timer check, by
    /// its own clock: [`COLLECTION_HOLD_WINDOWS`] minimum election timeouts from its turn on, and
    /// no more than an install's own hold in all.
    // D-166, D-247
    fn collection_hold_bound(&self, server: u64) -> HoldLength {
        HoldLength {
            whole: self.install_hold_bound(server),
            from_its_turn: self.by_its_clock(server, ELECTION_MIN * COLLECTION_HOLD_WINDOWS),
        }
    }

    /// The longest hold for a live install that `server` may take: [`INSTALL_HOLD_TIMEOUTS`]
    /// maximum election timeouts by its own clock.
    // D-237
    fn install_hold_bound(&self, server: u64) -> Duration {
        self.by_its_clock(server, election_max() * INSTALL_HOLD_TIMEOUTS)
    }

    /// Whether each hold of an install has its record where the node took it: a completion of a live
    /// install and a release are both dated back to that step, so each ends a hold that begins at
    /// its decision time ([`Report::install_holds`]).
    ///
    /// # Errors
    ///
    /// The first such record that no hold begins with.
    // D-237
    pub fn install_holds_have_their_start(&self) -> Result<(), String> {
        let holds: BTreeSet<(u64, u64, Instant)> = single_install_holds(&self.records)
            .iter()
            .map(|hold| (hold.range, hold.server, hold.from))
            .collect();
        for (index, record) in self.records.iter().enumerate() {
            let replica = match &record.event {
                TraceEvent::RaftSnapshotReleased { server, range } => (*range, *server),
                TraceEvent::RaftSnapshot {
                    server,
                    range,
                    taken: false,
                    ..
                } if Self::reads_back(&self.records, index, *range, *server)
                    && self.a_replica_was_held(index, *range, *server) =>
                {
                    (*range, *server)
                }
                _ => continue,
            };
            if !holds.contains(&(replica.0, replica.1, record.decided)) {
                return Err(format!(
                    "no hold of server {}'s replica of range {} begins at {:?}, where an install that ends at {:?} was decided",
                    replica.1, replica.0, record.decided, record.at
                ));
            }
        }
        Ok(())
    }

    /// Whether the install that completes at record `index` replaced a replica, whose core the
    /// node held, and not a placeholder, which has none: a placeholder's switch traces the
    /// replica's `RangeCreated` at the same instant.
    // D-237
    fn a_replica_was_held(&self, index: usize, range: u64, server: u64) -> bool {
        let at = self.records[index].at;
        let near = self.records[..index]
            .iter()
            .rev()
            .take_while(|r| r.at == at);
        !near.chain(self.records[index..].iter().take_while(|r| r.at == at)).any(|r| {
            r.node.is_some_and(|node| u64::from(node.get()) == server)
                && matches!(r.event, TraceEvent::RangeCreated { range: made, .. } if made == range)
        })
    }

    /// [`install_holds`] of this run.
    // D-237
    #[must_use]
    pub fn install_holds(&self) -> Vec<InstallHold> {
        install_holds(&self.records)
    }

    /// The global time in which the clock of `server` measures `span`.
    fn by_its_clock(&self, server: u64, span: Duration) -> Duration {
        let ppm = self.schedule.drifts[server as usize - 1];
        let rate = (1_000_000 + ppm) as f64 / 1_000_000.0;
        span.div_f64(rate)
    }

    /// Whether the `RaftSnapshot` at `index` is the restatement's re-trace of the
    /// replica's snapshot rather than an install's completion: a start traces the
    /// snapshot, the configuration and its `RaftRecovered` at one instant
    /// (`crates/ananke-raft/src/node.rs`), where the completion is traced by the
    /// snapshot task with no restatement behind it. The restatement is that
    /// replica's, so it is looked for on the same (range, server).
    // PROPOSED(D-063): a server adopting a completed install has no election timer.
    fn restates(records: &[TraceRecord], index: usize, range: u64, server: u64) -> bool {
        let at = records[index].at;
        records[index..]
            .iter()
            .take_while(|r| r.at == at)
            .any(|r| match &r.event {
                TraceEvent::RaftRecovered {
                    server: s,
                    range: g,
                    ..
                } => (*g, *s) == (range, server),
                _ => false,
            })
    }

    /// Whether the `RaftSnapshot { taken: false }` at `index` is **the node's live
    /// install switching** rather than a staged whole-store install completing
    /// (D-063's) or a start's re-trace of the store's snapshot.
    ///
    /// The node reads the range's replica back out of the engine at the switch and
    /// traces it, and the two records are paired by `(range, last_index, last_term)`
    /// (PROPOSED D-083, `crates/ananke-shard/src/install.rs`): the read-back is
    /// traced immediately before the completion, at the same instant, because
    /// nothing else runs between them. A take's read-back carries the same event and
    /// is told apart by the pairing — a take's completion is `taken: true` and
    /// carries its own index and term. The one-group server writes this record on no
    /// path at all, so a staged install's completion never matches and keeps D-063's
    /// arm.
    ///
    /// This is the fence the arm **opens** on, and it is a named event and not a
    /// timing coincidence: no read-back, no exemption from this arm. A hold that ends
    /// with no switch has no read-back, and opens on the release the node traces for
    /// it instead (`RaftSnapshotReleased`, PROPOSED D-134).
    // PROPOSED(D-091): the node's live install holds one range, and the replay does
    // not measure a replica whose core is held.
    // PROPOSED(D-134): the timer check exempts a hold however it ends.
    fn reads_back(records: &[TraceRecord], index: usize, range: u64, server: u64) -> bool {
        let record = &records[index];
        let TraceEvent::RaftSnapshot {
            last_index,
            last_term,
            ..
        } = &record.event
        else {
            return false;
        };
        index > 0
            && records[index - 1].at == record.at
            && matches!(
                &records[index - 1].event,
                TraceEvent::RaftSnapshotState {
                    server: s,
                    range: g,
                    last_index: i,
                    last_term: t,
                    ..
                } if (*g, *s, *i, *t) == (range, server, *last_index, *last_term)
            )
    }

    /// How long the replica, as (range, server), was silent from `since` to `at`, as the timer check
    /// counts it: without the hold for its deletion that [`CollectionHolds::left_out`] names.
    // D-166
    fn silence(
        &self,
        holds: &CollectionHolds,
        replica: (u64, u64),
        since: Instant,
        at: Instant,
    ) -> Duration {
        let bound = self.collection_hold_bound(replica.1);
        let held = holds.left_out(replica, since, at, bound);
        at.duration_since(since).saturating_sub(held)
    }

    /// The timer check's replay, with the reset arms `resets` names switched on,
    /// handing `gap` every stretch in which a running follower went past its bound,
    /// and every hold of a collection that went past it and that nothing ends (D-166):
    /// once per stretch, at the first record past the bound, in record order. A follower in
    /// such a hold runs on for this replay, so a hold that nothing ends can give both. The
    /// replay's state goes on past a reported gap exactly as if nothing had been
    /// reported, so a gap closes only when the server is reset, campaigns, leads,
    /// is re-seeded or crashes. The gap of a hold closes at the replica's next hold or at a
    /// crash of its node, and at nothing else. `gap` returning `Break` stops the replay.
    ///
    /// [`Report::timers_fire`] is this replay under [`TimerResets::ALL`], stopped at
    /// the first gap; the pinned seeds' predicates are the same replay with an arm
    /// switched off, so the check and the predicates cannot drift apart.
    ///
    /// The records are replayed in the order of `time` (D-047), ties kept
    /// in record order, and each is at its `time`. By durability time that is the
    /// trace's own order. By decision time it is the order the servers decided in:
    /// a campaign, a granted vote or a step-down traced after its persist resets a
    /// server's clock at its step, and is replayed before any record decided later,
    /// so no bound is measured past a reset the server had already made. Records
    /// recorded as they happen — deliveries, sends, crashes, restatements — have one
    /// time and the same place under both.
    ///
    /// With `probe` naming a record, by its index in [`Report::records`], and a
    /// server, the replay also returns that server's state as it stood once the
    /// record was replayed and checked: what [`Report::timer_removal`] compares
    /// between the two readings (issue #33). It returns the replicas it skipped beside
    /// it, up to where it stopped ([`Report::timer_skips`]).
    // PROPOSED(D-051): a removed catch is asserted against the isolation or the flag it
    // names.
    fn replay_timers(
        &self,
        resets: TimerResets,
        time: RecordTime,
        mut gap: impl FnMut(TimerGap) -> ControlFlow<()>,
        probe: Option<(usize, u64, u64)>,
    ) -> TimerReplay {
        // A server measures its timeout by its own clock: a slow one takes longer
        // in global time, and the bound scales with its rate. The clock is the
        // node's, so every replica on it measures the same bound.
        let bound_for = |server: u64| self.timer_bound(server);
        let mut payloads: BTreeMap<ananke_env::MessageId, Bytes> = BTreeMap::new();
        // Every set below is keyed by the replica, (range, server), not the server:
        // one node runs a group per range and each has its own election timer
        // (SHARD.md §8).
        let mut up: BTreeSet<(u64, u64)> = BTreeSet::new();
        let mut leaders: BTreeSet<(u64, u64)> = BTreeSet::new();
        let mut reseeded: BTreeSet<(u64, u64)> = BTreeSet::new();
        // The replicas this replay took out of `up` for a live install's hold, and
        // nothing else. It is a subset of the replicas not in `up`, and it is what
        // tells the arm's close from every other way a replica is down: a crashed
        // replica is re-admitted by its restart's `RaftTerm` and by nothing earlier,
        // which is unchanged here.
        // PROPOSED(D-091): the node's live install holds one range, and the replay
        // does not measure a replica whose core is held.
        // By replica, when the hold began.
        let mut held: BTreeMap<(u64, u64), Instant> = BTreeMap::new();
        // The holds of cores for their deletion. No arm below reads them: for every arm the
        // replica runs on in such a hold, as it did before the node traced one. They are read
        // where a silence is measured, after the arms, and nowhere else. So whatever a hold hides
        // from this check, it hides there.
        // D-166
        let holds = if resets.collection_hold {
            CollectionHolds::of(&self.records)
        } else {
            CollectionHolds::default()
        };
        let endless = holds.endless();
        // The placeholders, from each `RangeReplicaCreated` to its replica's
        // `RangeCreated` (SHARD.md §8): a placeholder has no core and so no election
        // timer, and the check skips it. A crash forgets every placeholder on the node,
        // as the node does.
        // D-109: the timer check skips a placeholder.
        let mut placeholders: BTreeSet<(u64, u64)> = BTreeSet::new();
        // The replicas whose state their node deleted, until the node holds the range
        // again. A crash does not end it, since the deletion is durable, and neither does
        // a term or a configuration traced late.
        // D-174
        let mut removed: BTreeSet<(u64, u64)> = BTreeSet::new();
        let mut terms: BTreeMap<(u64, u64), u64> = BTreeMap::new();
        let mut clocks = TimerClocks::default();
        // By replica, and by whether it is the silence of its core or the length of its hold.
        let mut reported: BTreeMap<((u64, u64), bool), Instant> = BTreeMap::new();
        let mut replay = TimerReplay::default();
        // D-047: the replay's order; stable, so ties keep record order. Every record is
        // replayed at its `time`, and a hold let go with no switch once more, at its
        // durability time, which is where the hold ended: the one record carries both
        // ends of the hold, so it is both fences (`RaftSnapshotReleased`). That second
        // place is the record's own in the trace's order, after the records traced
        // before it at that instant and before those traced after it.
        // PROPOSED(D-134): the timer check exempts a hold however it ends.
        let mut order: Vec<(Instant, usize, bool, &TraceRecord)> = self
            .records
            .iter()
            .enumerate()
            .map(|(index, record)| (time.of(record), index, false, record))
            .collect();
        order.extend(
            self.records
                .iter()
                .enumerate()
                .filter(|(_, record)| {
                    matches!(record.event, TraceEvent::RaftSnapshotReleased { .. })
                })
                .map(|(index, record)| (record.at, index, true, record)),
        );
        order.sort_by_key(|&(at, index, closing, _)| (at, index, closing));
        for (at, index, closing, record) in order {
            clocks.replaying = index;
            // PROPOSED(D-134): **the close fence of a hold let go with no switch**, at
            // the release's durability time, where the core the range kept takes ticks
            // again: it is back in the running set here and its clock starts here, as
            // the restored replica's does at a switch (D-091's close), so a replica
            // released by an abandoned install must still campaign within its bound
            // of the release. It answers any hold this replay took out, so a switch
            // that rebuilt no replica, which opened on its completion, closes here as
            // well. Nothing is checked at this second place, so every gap is still
            // reported at a record's own time: the close re-admits one replica with a
            // fresh clock and moves no other, and the next record checks them all.
            if closing {
                if let TraceEvent::RaftSnapshotReleased { server, range } = record.event
                    && resets.released_hold
                    && held.remove(&(range, server)).is_some()
                {
                    up.insert((range, server));
                    clocks.reset((range, server), at);
                }
                continue;
            }
            // D-213: what the replica knows to be committed. A crash forgets the commit index,
            // and a start or an install states the applied one. An apply says nothing more: the
            // commit before it is traced.
            match &record.event {
                TraceEvent::RaftCommit {
                    server,
                    range,
                    index,
                    ..
                }
                | TraceEvent::RaftRecovered {
                    server,
                    range,
                    applied: index,
                    ..
                } => clocks.restate((*range, *server), at, |own| {
                    own.known = own.known.max(*index);
                }),
                TraceEvent::NodeCrashed { node } => {
                    let server = u64::from(node.get());
                    for (_, own) in clocks.standing.iter_mut().filter(|(r, _)| r.1 == server) {
                        own.known = 0;
                    }
                }
                _ => {}
            }
            match &record.event {
                TraceEvent::RaftReseeded { server, range } => {
                    reseeded.insert((*range, *server));
                }
                TraceEvent::MessageSent { id, payload, .. } => {
                    payloads.insert(*id, payload.clone());
                }
                TraceEvent::MessageDelivered { id, to, .. } => {
                    // Any contact from a leader of the replica's term or later
                    // resets its election timer (moirae rule 5): an AppendEntries,
                    // whether its consistency check passes or not, and equally an
                    // InstallSnapshot, which is how a leader reaches a follower whose
                    // next index has fallen below the leader's compacted prefix
                    // (RAFT.md §1). The core routes the snapshot to its own task, but
                    // the follower is hearing from the leader all the same, and its
                    // incarnation's timer stays fresh across the install. The chunk
                    // counts by its term, not by who sends it: seed 164, found by a
                    // local ten-thousand-seed run on 1373601, was a follower whose
                    // chunks kept arriving from a deposed leader after it lost its
                    // quorum, with no leader in the cluster at all
                    // (`Report::snapshot_fed_timer_gaps`).
                    //
                    // The message resets the timer of **the replica it is addressed
                    // to**, which is a (range, server) and not a server: a frame of
                    // the one-group server carries one message of one group, and a
                    // node's batch frame tags each message it holds with its range
                    // (SHARD.md §4; §11, raft 1), which the decode reads there
                    // (D-072's codec, `ananke_shard::decode`).
                    //
                    // Read as one group's — as this replay stood, when no node sent
                    // a batch frame — every heartbeat a node receives for any of its
                    // four ranges either resets one range's timer or, since a batch
                    // frame does not parse as a single one, resets nothing at all:
                    // on the node scenario's traces the second is what happens, and
                    // every follower replica reads as having heard from no leader
                    // between its own appends. The node sweep fails on half its
                    // seeds under that reading and no one-range sweep can tell the
                    // two apart (D-076).
                    // PROPOSED(D-076): a batch frame resets the timer of each range
                    // it carries.
                    if let Some(server) = server_of(*to)
                        && let Some(payload) = payloads.get(id)
                    {
                        for (range, message) in messages_of(payload) {
                            if message.term() < terms.get(&(range, server)).copied().unwrap_or(0) {
                                continue;
                            }
                            match message {
                                Message::AppendEntries { .. } => clocks.reset((range, server), at),
                                Message::InstallSnapshot { .. } if resets.install_snapshot => {
                                    clocks.reset((range, server), at);
                                }
                                Message::InstallSnapshot { .. } => {
                                    *clocks.installs.entry((range, server)).or_default() += 1;
                                }
                                _ => {}
                            }
                        }
                    }
                }
                // A replica's creation arms its election timer (SHARD.md §8): a
                // group born at a split, or installed onto a node that held none,
                // starts counting from there.
                // PROPOSED(D-071): the timer check is per (range, server).
                TraceEvent::RangeCreated {
                    range,
                    voters,
                    floor_index,
                    ..
                } => {
                    if let Some(server) = record.node.map(|node| u64::from(node.get())) {
                        let replica = (*range, server);
                        // D-109: a placeholder ends at its replica's creation.
                        placeholders.remove(&replica);
                        // D-174: and so does a removal. The creation names the voters the
                        // replica starts under. An install states its configuration right
                        // after it, but a split's right half states none, so for that one
                        // the creation is the only word on it until its first change or
                        // its node's next start. What a creation starts from is committed.
                        removed.remove(&replica);
                        let own = Standing {
                            votes: voters.contains(&server),
                            config: *floor_index,
                            known: *floor_index,
                        };
                        clocks.standing.insert(replica, own);
                        clocks.reset(replica, at);
                    }
                }
                // The configuration in force on this replica changed or was stated again:
                // a configuration entry appended, one taken back by a truncation, a start
                // or an install. A voter on either side of a joint configuration may
                // campaign, and so may a server left out that does not know that entry to be
                // committed (D-213). A replica that may from here on is measured from here,
                // since what its timer did before owed nobody an election. One that might
                // already keeps its clock, so a configuration stated twice moves no deadline.
                // D-174: only a replica that may campaign owes an election.
                TraceEvent::RaftConfig {
                    server,
                    range,
                    index,
                    old,
                    new,
                    joint,
                    ..
                } => clocks.restate((*range, *server), at, |own| {
                    own.votes = votes_in_force(*server, old, *joint, new);
                    own.config = *index;
                }),
                // A start names every replica its node holds once it has restated them
                // (SHARD.md §8), so one named here exists, whatever the trace said of it
                // last. A crash between the switch that made a replica again and its
                // `RangeCreated` cuts the creation, and a check that waited for it would
                // skip the replica for the rest of the run. Its clock started at the term
                // the same start restated.
                // D-174
                TraceEvent::RangesRestated { ranges, .. } => {
                    if let Some(server) = record.node.map(|node| u64::from(node.get())) {
                        for &range in ranges {
                            removed.remove(&(range, server));
                        }
                    }
                }
                // A placeholder is no replica: it has no core and runs no timer, so
                // nothing is measured of it until its range is created on the node
                // (SHARD.md §8).
                // D-109: the timer check skips a placeholder.
                TraceEvent::RangeReplicaCreated { range } => {
                    if let Some(server) = record.node.map(|node| u64::from(node.get())) {
                        placeholders.insert((*range, server));
                        up.remove(&(*range, server));
                        leaders.remove(&(*range, server));
                    }
                }
                // And its removal ends it: a replica whose state was deleted keeps
                // no timer to fire (SHARD.md §8).
                // PROPOSED(D-071): the timer check is per (range, server).
                TraceEvent::RangeRemoved { range, .. } => {
                    if let Some(server) = record.node.map(|node| u64::from(node.get())) {
                        up.remove(&(*range, server));
                        leaders.remove(&(*range, server));
                        // PROPOSED(D-091): a replica whose state was deleted is not
                        // held for an install any more either.
                        held.remove(&(*range, server));
                        // D-174: and a term traced late does not make it one that owes
                        // an election again.
                        removed.insert((*range, server));
                        replay.skips.removed.insert((*range, server));
                    }
                }
                // D-039: a completed snapshot install re-states the replica
                // and rebuilds its incarnation with a fresh election timer. The
                // install was the leader's doing and the replica was busy finishing
                // it, so the restatement counts as the leader's contact here. A crash
                // restart re-states the same way and is reset below when its RaftTerm
                // re-admits it; this arm is for the replica that never went down. Seed
                // 385, found by a local ten-thousand-seed run on f54b468: cut off
                // alone mid-install, it campaigned a hundred milliseconds after the
                // switch and twenty-five past the bound
                // (`Report::timer_gaps_rescued_by_restatement`).
                //
                // PROPOSED(D-063) supersedes this arm under [`TimerResets::ALL`]:
                // every restatement on a server that never went down follows a
                // completed install, and D-063's arm below takes the replica out of
                // `up` there, so `up.contains` is false here and the `RaftTerm` the
                // restatement ends with is what resets the clock. The arm and
                // [`TimerResets::WITHOUT_RESTATEMENT`] stay because seed 385's pin
                // is that replay, which is the check as it stood on f54b468.
                TraceEvent::RaftRecovered { server, range, .. }
                    if up.contains(&(*range, *server)) =>
                {
                    if resets.restatement {
                        clocks.reset((*range, *server), at);
                    } else {
                        *clocks.restatements.entry((*range, *server)).or_default() += 1;
                    }
                }
                // PROPOSED(D-091): **the close fence of the live install's hold.**
                // The node releases the range at the switch and the restored replica
                // traces its restatement (`CoreWork::Restore`,
                // `crates/ananke-shard/src/server.rs`), which is where the new
                // replica's election timer starts counting — so the replica is back
                // in the running set here and its clock starts here, exactly as a
                // start's does. This arm answers **only** a replica this replay took
                // out for a hold: a `RaftRecovered` on a replica that is down for any
                // other reason still does nothing, and its restart's `RaftTerm` is
                // still what re-admits it.
                TraceEvent::RaftRecovered { server, range, .. }
                    if held.contains_key(&(*range, *server)) =>
                {
                    held.remove(&(*range, *server));
                    // The restored replica leads nothing, whatever the one it replaces did.
                    leaders.remove(&(*range, *server));
                    up.insert((*range, *server));
                    clocks.reset((*range, *server), at);
                }
                // PROPOSED(D-063): a completed install ends the incarnation
                // (`Next::Reinstall`, `crates/ananke-raft/src/node.rs`): the server
                // adopts the staged store, opens the engine on it and restates,
                // and only the restatement arms the next core's election timer. It
                // is no more running in between than a crashed server is between
                // its crash and its restart, and the replay treats it the same
                // way: out of `up` at the completion, back in at the restatement's
                // `RaftTerm`, which resets the clock as every start does. Seed
                // 2605, the nightly's (run 35111624618): server 3 finished
                // installing snapshot 374 at 19.704 s, 24.7 ms after the leader's
                // last AppendEntries, and the adoption — RaftAdopted at 19.881 s,
                // the WAL recovered at 19.957 s — restated at 20.002 s, 322.4 ms
                // after that contact and 8.4 ms past its 313.98 ms bound
                // (`Report::timer_gaps_rescued_by_adoption`). The restatement's own
                // re-trace of the snapshot is not a completion: a `RaftRecovered`
                // for the replica follows it at the same instant.
                // PROPOSED(D-091): **the open fence of the live install's hold.** An
                // install into a live store keeps its incarnation (D-042, D-066): the
                // node replaces the range's replica in place, the engine is never
                // reopened and the node's other three ranges go on running, so
                // D-063's arm — written for a run-loop incarnation that ends at the
                // completion and begins again at its restatement — does not apply and
                // does not fire (its `restates` predicate sees the restatement this
                // switch traces at the same instant). What the node does instead is
                // **hold the one range**, from the repair's capture to the switch:
                // "the range's core must take no input and no tick from the capture
                // to the switch" (D-066), which `CoreWork::Hold` implements
                // (`crates/ananke-shard/src/server.rs`, PROPOSED D-083). A core that
                // takes no tick has no election timer to fire, and D-066 re-keyed
                // D-063's exemption here in so many words: it "does not apply to a
                // live install, which ends no incarnation. It is re-keyed to the
                // range's hold above, the one stretch in which a replica's core has
                // no timer to fire."
                //
                // The arm opens at the **install's decision**, which is this record's
                // decision time: the node decides the install when the `raft` task
                // hands the repair over, which is the step that takes the hold
                // (`crates/ananke-shard/src/install.rs`, `finish`). So the exemption
                // is never wider than the hold — the decision is at or after the hold
                // is taken — and it closes at the restatement below. Read by
                // durability time (D-047) the record sits at the switch and the
                // restatement follows it at the same instant, so the exemption is
                // empty there: the narrower reading, which can hide nothing.
                //
                // Seeds 272 and 516, which PROPOSED D-089's per-range aim reached and
                // nothing before it did: server 2's replica of range 4, fed a
                // snapshot of that range, last heard an AppendEntries of its term at
                // 21.356963658 s, was held from the install's decision at
                // 21.647374004 s to its restatement at 21.789195738 s, and the replay
                // flagged it at 21.757937867 s — inside the hold
                // (`Report::timer_gaps_held_by_a_live_install`).
                TraceEvent::RaftSnapshot {
                    server,
                    range,
                    taken: false,
                    ..
                } if up.contains(&(*range, *server))
                    && Self::reads_back(&self.records, index, *range, *server) =>
                {
                    if resets.live_install {
                        // One range's hold, and one range's. The node holds the range
                        // being installed and leaves its other three running
                        // (PROPOSED D-083, `hold_for_install`), so this takes the
                        // replica out of the running set and never the node.
                        up.remove(&(*range, *server));
                        leaders.remove(&(*range, *server));
                        held.insert((*range, *server), at);
                    } else {
                        *clocks.live_installs.entry((*range, *server)).or_default() += 1;
                    }
                }
                TraceEvent::RaftSnapshot {
                    server,
                    range,
                    taken: false,
                    ..
                } if up.contains(&(*range, *server))
                    && !Self::restates(&self.records, index, *range, *server) =>
                {
                    if resets.adoption {
                        up.remove(&(*range, *server));
                        leaders.remove(&(*range, *server));
                    } else {
                        *clocks.adoptions.entry((*range, *server)).or_default() += 1;
                    }
                }
                // PROPOSED(D-134): **the open fence of a hold let go with no switch.**
                // D-091's arm above opens on the switch's completion, so a hold that
                // ended any other way had no fence at all and was measured as a running
                // core: seed 16725 of the sharded sweep held server 3's replica of range
                // 2 for an install from 7.681 s, flagged it at 8.194 s, inside the hold,
                // and the install gave up at 8.222 s with the staged bytes unusable and
                // no switch (issue #227). The node lets such a hold go with
                // `RaftSnapshotReleased`, decided at the install's decision, which is
                // the step that took the hold (`crates/ananke-shard/src/server.rs`,
                // `released`), so the record is replayed here at the hold's start and
                // again at its end, where the close above puts the replica back. The
                // replica is held and not removed: the core the range keeps is the one
                // it had, its role with it, so whether it leads is left as it stood.
                // Read by durability time both places are one, and the exemption is
                // empty: the narrower reading, as D-091's is.
                TraceEvent::RaftSnapshotReleased { server, range }
                    if resets.released_hold && up.contains(&(*range, *server)) =>
                {
                    up.remove(&(*range, *server));
                    held.insert((*range, *server), at);
                }
                // D-237: **the hold's own record**, where the node takes it. The two arms above
                // open on the record at the hold's end, which is dated back to its start, so a
                // hold that a crash cuts opened on neither, and the replay read its core as one
                // that runs (seed 7877 of the sharded sweep with servers that stand still, #376).
                // The replica is held and not removed: whether it leads is left as it stood until
                // the switch says otherwise. How long the hold may last is asked apart, of every
                // hold ([`Report::install_holds`]).
                //
                // A second hold in one silence is left out as the first is. Two leaders can each have
                // sent a whole state, and the node takes a hold for the second once it has given up
                // the first. A node that takes the hold again and again is asked for the length of
                // all these holds together ([`install_holds`]).
                TraceEvent::RaftSnapshotHeld { server, range }
                    if resets.install_hold && up.contains(&(*range, *server)) =>
                {
                    up.remove(&(*range, *server));
                    held.insert((*range, *server), at);
                }
                TraceEvent::RaftTerm {
                    server,
                    range,
                    term,
                    role,
                    ..
                } => {
                    terms.insert((*range, *server), *term);
                    // D-237: a term that the step before the hold decided, at the instant at which
                    // the hold began, was traced after its sync and so inside the hold. It says
                    // nothing of the core since. A later one does: a held core decides no term.
                    let before_the_hold = held.get(&(*range, *server)) == Some(&at);
                    if !up.contains(&(*range, *server)) && !before_the_hold {
                        // PROPOSED(D-091): a replica whose node crashed mid-install
                        // is re-admitted by its restart's `RaftTerm`, as every start
                        // is, and the hold closes with it. It is the second of the
                        // arm's two closes and it is the one every crash already had.
                        held.remove(&(*range, *server));
                        up.insert((*range, *server));
                        clocks.reset((*range, *server), at);
                    }
                    match *role {
                        "leader" => {
                            leaders.insert((*range, *server));
                        }
                        "pre-candidate" | "candidate" => {
                            leaders.remove(&(*range, *server));
                            clocks.reset((*range, *server), at);
                        }
                        _ => {
                            // A leader that steps down starts counting from here:
                            // its timer meant nothing while it led.
                            if leaders.remove(&(*range, *server)) {
                                clocks.reset((*range, *server), at);
                            }
                        }
                    }
                }
                TraceEvent::RaftLeader { server, range, .. } => {
                    leaders.insert((*range, *server));
                }
                TraceEvent::RaftVote {
                    server,
                    range,
                    granted: true,
                    pre: false,
                    ..
                } => {
                    clocks.reset((*range, *server), at);
                }
                // A crash takes every replica on the node down with it.
                TraceEvent::NodeCrashed { node } => {
                    let server = u64::from(node.get());
                    up.retain(|&(_, s)| s != server);
                    leaders.retain(|&(_, s)| s != server);
                    // PROPOSED(D-091): the hold dies with the node that took it. The
                    // replica is down for the ordinary reason now, and its restart's
                    // `RaftTerm` is what re-admits it.
                    held.retain(|&(_, s), _| s != server);
                    // D-109: and so do its placeholders, which held nothing.
                    placeholders.retain(|&(_, s)| s != server);
                }
                _ => {}
            }
            let mut flagged = BTreeSet::new();
            // D-166: and since when a hold that nothing ends has lasted, whether or not its replica
            // owes an election. A follower in one is asked for its silence too.
            let running = up.iter().map(|&replica| (replica, None));
            let kept = endless
                .iter()
                .filter(|(_, hold)| hold.from <= at && hold.until.is_none_or(|until| until >= at))
                .map(|&(replica, hold)| (replica, Some(hold)));
            for ((range, server), hold) in running.chain(kept) {
                if hold.is_none()
                    && (leaders.contains(&(range, server))
                        || reseeded.contains(&(range, server))
                        || placeholders.contains(&(range, server))
                        || removed.contains(&(range, server)))
                {
                    continue;
                }
                // D-174: asked last, so that what is counted is the replicas this skip
                // alone answers for.
                if hold.is_none() && clocks.silent((range, server)) {
                    replay.skips.non_voters.insert((range, server));
                    continue;
                }
                let since = hold
                    .map(|hold| hold.from)
                    .or_else(|| clocks.last_reset.get(&(range, server)).copied())
                    .unwrap_or(at);
                // D-166: the one place that leaves a hold for a deletion out. Asked only past the
                // bound, since the silence is no longer without it.
                let bound = bound_for(server);
                // D-247: a hold that nothing ends has the bound from its turn on, and may be no
                // longer in all than a hold that excuses.
                let past = match hold {
                    Some(hold) => {
                        at.duration_since(hold.turn) > bound
                            || at.duration_since(since) > self.install_hold_bound(server)
                    }
                    None => {
                        at.duration_since(since) > bound
                            && self.silence(&holds, (range, server), since, at) > bound
                    }
                };
                if past && reported.get(&((range, server), hold.is_some())) != Some(&since) {
                    reported.insert(((range, server), hold.is_some()), since);
                    flagged.insert((range, server));
                    let found = TimerGap {
                        server,
                        range,
                        since,
                        at,
                        record: index,
                        installs: clocks.installs.get(&(range, server)).copied().unwrap_or(0),
                        restatements: clocks
                            .restatements
                            .get(&(range, server))
                            .copied()
                            .unwrap_or(0),
                        adoptions: clocks.adoptions.get(&(range, server)).copied().unwrap_or(0),
                        live_installs: clocks
                            .live_installs
                            .get(&(range, server))
                            .copied()
                            .unwrap_or(0),
                        held: hold.is_some(),
                    };
                    if gap(found).is_break() {
                        return replay;
                    }
                }
            }
            if let Some((target, range, server)) = probe
                && target == index
            {
                replay.probed = Some(TimerState {
                    up: up.contains(&(range, server)),
                    leader: leaders.contains(&(range, server)),
                    reseeded: reseeded.contains(&(range, server)),
                    may_campaign: !(placeholders.contains(&(range, server))
                        || removed.contains(&(range, server))
                        || clocks.silent((range, server))),
                    since: clocks.last_reset.get(&(range, server)).copied(),
                    since_record: clocks.last_reset_record.get(&(range, server)).copied(),
                    flagged: flagged.contains(&(range, server)),
                });
            }
        }
        replay
    }
}

/// Whether `server` votes in the configuration a `RaftConfig` states: in its one set, or
/// on either side while it is joint. `joint` says whether there is a second side, and an
/// empty `new` does not: a one-group install states `new` filled beside `joint: false`.
// D-174: only a replica that may campaign owes an election.
fn votes_in_force(server: u64, old: &[u64], joint: bool, new: &[u64]) -> bool {
    old.contains(&server) || (joint && new.contains(&server))
}

/// What a replay of the timer check returns beside the gaps it reports.
#[derive(Default)]
struct TimerReplay {
    /// The probed replica's state, where the replay reached the probe's record.
    probed: Option<TimerState>,
    /// The replicas it asked no election of because they may hold none.
    skips: TimerSkips,
}

/// The replicas, as (range, server), of which the timer check asked no election because
/// they may hold none ([`Report::timer_skips`]).
// D-174: only a replica that may campaign owes an election.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TimerSkips {
    /// Running followers, on no re-seeded store, that were at some record left out by their
    /// own configuration in force and knew it to be committed: learners, and servers a change
    /// removed.
    // D-213
    pub non_voters: BTreeSet<(u64, u64)>,
    /// Replicas whose state their node deleted.
    pub removed: BTreeSet<(u64, u64)>,
}

/// The term of the stream each install's creation completed, keyed by (server, range,
/// when the creation was traced): [`Report::install_stream_terms`].
// D-112
pub type StreamTerms = BTreeMap<(u64, u64, Instant), u64>;

/// Which of a record's two times a check reads (D-047). A node traces a
/// step's events once what they report is durable (D-026), so a record's
/// [`TraceRecord::at`] is when it became durable and its
/// [`TraceRecord::decided`] when the step that produced it was taken; for every
/// record traced as it happens the two are one instant.
// D-047: every trace record carries its decision time and its durability time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordTime {
    /// When the step was taken: for a check about why a server did something, and
    /// so about what it could have known when it did.
    Decided,
    /// When the record was traced, which is when what it reports was durable: for a
    /// check about what was durable when.
    Durable,
}

/// How reading records by decision time moved one run's verdict
/// ([`Report::moved_by_decision_time`]).
// D-047: every trace record carries its decision time and its durability time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Moved {
    /// The run passes, and by durability time it failed with this violation.
    Lost(String),
    /// The run fails with this pre-vote or timer violation, and by durability time
    /// it passed.
    Gained(String),
}

impl RecordTime {
    /// `record`'s time of this kind.
    #[must_use]
    pub fn of(self, record: &TraceRecord) -> Instant {
        match self {
            Self::Decided => record.decided,
            Self::Durable => record.at,
        }
    }
}

/// Which reset arms of the timer check's replay are switched on
/// ([`Report::timer_gaps`]). An AppendEntries from a leader of the server's term or
/// later, a granted vote, a campaign, a start and a leader's step-down always
/// reset the clock; these two are the arms added after the check first stood,
/// each for a seed a ten-thousand-seed run found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimerResets {
    /// An `InstallSnapshot` chunk delivered from a server of the receiver's term or
    /// later (D-030's stanza, added on f54b468 for seed 164).
    pub install_snapshot: bool,
    /// An install's restatement, `RaftRecovered` on a server that never went down
    /// (D-039, for seed 385).
    pub restatement: bool,
    /// A completed install takes the server out of the replay's running set until
    /// its restatement puts it back: the incarnation ended at the completion and
    /// the next one starts at the restatement, so there is no election timer in
    /// between (PROPOSED D-063, for seed 2605).
    // PROPOSED(D-063): a server adopting a completed install has no election timer.
    pub adoption: bool,
    /// The node's live install holds the one range it replaces, from the repair's
    /// capture to the manifest switch, and a held core takes no tick: the replica
    /// leaves the replay's running set at the install's decision and its
    /// restatement puts it back (PROPOSED D-091, for seeds 272 and 516). The
    /// incarnation is kept across it (D-042, D-066), which is what makes this a
    /// different arm from `adoption` and not a widening of it.
    // PROPOSED(D-091): the node's live install holds one range, and the replay does
    // not measure a replica whose core is held.
    pub live_install: bool,
    /// The same hold, however it ends: a live install the node lets go with no
    /// switch, abandoned or rebuilding no replica, takes the replica out of the
    /// replay's running set at the install's decision and puts it back, its clock
    /// reset, at the release, both read off the one `RaftSnapshotReleased` the
    /// node traces for it (PROPOSED D-134, for seed 16725 of the sharded sweep).
    /// A hold D-091's arm opened on a switch that rebuilt no replica closes at
    /// that release too, where it had no close but the replica's next `RaftTerm`.
    // PROPOSED(D-134): the timer check exempts a hold however it ends.
    pub released_hold: bool,
    /// The hold that a node takes to delete its own replica, from its `RangeCollectionHeld` to its
    /// `RangeRemoved` or, where nothing was deleted, to its `RangeCollectionReleased`. It resets no
    /// clock. A silence is measured without it, if it is the only one in that silence and ends
    /// within [`COLLECTION_HOLD_WINDOWS`] of its turn and within [`INSTALL_HOLD_TIMEOUTS`] in all.
    /// A hold that nothing ends is a gap itself once it is past the bound of the check from its
    /// turn, or past that whole length.
    // D-166, D-247
    pub collection_hold: bool,
    /// The hold of an install is left out from the record of its start
    /// ([`TraceEvent::RaftSnapshotHeld`]), and not only from the records at its end that are dated
    /// back to it.
    // D-237
    pub install_hold: bool,
}

impl TimerResets {
    /// Every arm: the check [`Report::check`] makes.
    pub const ALL: Self = Self {
        install_snapshot: true,
        restatement: true,
        adoption: true,
        live_install: true,
        released_hold: true,
        collection_hold: true,
        install_hold: true,
    };
    /// Every arm but the last: the check as it stood before D-166 gave a collection's hold
    /// its records, which measured a core held for a deletion as one that runs. What this one
    /// names and [`TimerResets::ALL`] does not, one hold explains.
    // D-166
    pub const WITHOUT_COLLECTION_HOLD: Self = Self {
        collection_hold: false,
        ..Self::ALL
    };

    /// Every reset, but a hold of an install is known from its end alone, as it was until it had a
    /// record where it begins. The hold's length is not asked here either way.
    // D-237
    pub const WITHOUT_INSTALL_HOLD: Self = Self {
        install_hold: false,
        ..Self::ALL
    };
    /// Neither arm: the check as it stood on 1373601, which read only
    /// AppendEntries as a leader's contact.
    pub const APPEND_ENTRIES_ONLY: Self = Self {
        install_snapshot: false,
        restatement: false,
        adoption: false,
        live_install: false,
        released_hold: false,
        collection_hold: false,
        install_hold: false,
    };
    /// Every arm but D-039's: the check as it stood on f54b468.
    pub const WITHOUT_RESTATEMENT: Self = Self {
        install_snapshot: true,
        restatement: false,
        adoption: false,
        live_install: false,
        released_hold: false,
        collection_hold: false,
        install_hold: false,
    };
    /// Every arm but D-063's: the check as it stood on 1a1cad2, which read the
    /// install's restatement as the leader's contact but measured the adoption
    /// before it against the bound.
    // PROPOSED(D-063): a server adopting a completed install has no election timer.
    pub const WITHOUT_ADOPTION: Self = Self {
        install_snapshot: true,
        restatement: true,
        adoption: false,
        live_install: false,
        released_hold: false,
        collection_hold: false,
        install_hold: false,
    };
    /// Every arm but PROPOSED D-091's, and so but D-134's, its sequel: the check
    /// exactly as it stood on 1d17dcc, which measured a replica against its bound
    /// while the node held its core for a live install of that range.
    // PROPOSED(D-091): the node's live install holds one range, and the replay does
    // not measure a replica whose core is held.
    pub const WITHOUT_LIVE_INSTALL: Self = Self {
        install_snapshot: true,
        restatement: true,
        adoption: true,
        live_install: false,
        released_hold: false,
        collection_hold: false,
        install_hold: false,
    };
    /// Every arm but PROPOSED D-134's: the check exactly as it stood on 0d67f99,
    /// which exempted a live install's hold only where it ended in a switch, and
    /// measured a hold the node let go with no switch as a running core.
    // PROPOSED(D-134): the timer check exempts a hold however it ends.
    pub const WITHOUT_RELEASED_HOLD: Self = Self {
        install_snapshot: true,
        restatement: true,
        adoption: true,
        live_install: true,
        released_hold: false,
        collection_hold: false,
        install_hold: false,
    };
}

/// One stretch in which a running follower, neither leading nor re-seeded, went
/// past its timer bound in the timer check's replay ([`Report::timer_gaps`]), or in which
/// a node held a replica's core to delete it for longer than that, and nothing ended the
/// hold (D-166).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimerGap {
    /// The server.
    pub server: u64,
    /// The range whose replica on it went past the bound: the timer is the
    /// replica's, not the node's (SHARD.md §8).
    // PROPOSED(D-071): the timer check is per (range, server).
    pub range: u64,
    /// Its clock's last reset under the replay's arms, or the beginning of the hold (`held`).
    pub since: Instant,
    /// The first record past its bound: where the check would have reported it.
    pub at: Instant,
    /// That record's index in [`Report::records`] (issue #33).
    // PROPOSED(D-051): a removed catch is asserted against the isolation or the flag it
    // names.
    pub record: usize,
    /// `InstallSnapshot` chunks of the server's term or later delivered to it in
    /// `(since, at]` that did not reset its clock: zero when that arm is on.
    pub installs: usize,
    /// Install restatements on it, while it was up, in `(since, at]` that did not
    /// reset its clock: zero when that arm is on.
    pub restatements: usize,
    /// Installs it completed, while it was up, in `(since, at]` that did not take
    /// it out of the replay's running set: zero when that arm is on.
    // PROPOSED(D-063): a server adopting a completed install has no election timer.
    pub adoptions: usize,
    /// Live installs of this range that switched on it, while it was up, whose hold
    /// is inside `(since, at]` and did not take it out of the replay's running set:
    /// zero when that arm is on.
    // PROPOSED(D-091): the node's live install holds one range, and the replay does
    // not measure a replica whose core is held.
    pub live_installs: usize,
    /// Whether it is the hold of a collection that nothing ends, and no core that ran.
    // D-166
    pub held: bool,
}

/// One hold of a replica's core for a live install of its range ([`Report::install_holds`]).
// D-237
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InstallHold {
    /// The server whose node held the core.
    pub server: u64,
    /// The range of the install.
    pub range: u64,
    /// Where the node took the hold.
    pub from: Instant,
    /// Where the hold ended.
    pub until: Instant,
    /// What ended it.
    pub end: HoldEnd,
}

/// What ended a hold for a live install.
// D-237
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum HoldEnd {
    /// The switch: the replica it built stated its recovery.
    Switched,
    /// The node let the core go with no switch.
    Released,
    /// The node took a hold of the same core again and never said that it had let it go. Such a
    /// hold goes on in the next one ([`install_holds`]).
    HeldAgain,
    /// The node deleted the replica.
    Removed,
    /// The node crashed.
    Crashed,
    /// Nothing did before the run ended.
    RunEnded,
}

/// Every hold of a core for a live install of its range, in the order in which the nodes took
/// them. Holds of one replica that follow each other, each let go with no switch and the next one
/// taken less than a minimum election timeout later, are one hold: in between the core cannot have
/// stood for election. So are two of which nothing says that the node let the first one go.
// D-237
#[must_use]
pub fn install_holds(records: &[TraceRecord]) -> Vec<InstallHold> {
    let mut holds: Vec<InstallHold> = Vec::new();
    for hold in single_install_holds(records) {
        let before = holds
            .iter_mut()
            .rev()
            .find(|before| (before.range, before.server) == (hold.range, hold.server));
        match before {
            Some(before)
                if matches!(before.end, HoldEnd::Released | HoldEnd::HeldAgain)
                    && hold.from.duration_since(before.until) < ELECTION_MIN =>
            {
                (before.until, before.end) = (hold.until, hold.end);
            }
            _ => holds.push(hold),
        }
    }
    holds
}

/// Each hold by itself: from its `RaftSnapshotHeld` to the first record that ends it
/// ([`HoldEnd`]).
// D-237
fn single_install_holds(records: &[TraceRecord]) -> Vec<InstallHold> {
    let mut holds: Vec<InstallHold> = Vec::new();
    // The place in `holds` of each replica's hold that is still open.
    let mut open: BTreeMap<(u64, u64), usize> = BTreeMap::new();
    for record in records {
        let on = record.node.map(|node| u64::from(node.get()));
        let (replica, end) = match (&record.event, on) {
            (TraceEvent::RaftSnapshotHeld { server, range }, _) => {
                ((*range, *server), HoldEnd::HeldAgain)
            }
            (TraceEvent::RaftRecovered { server, range, .. }, _) => {
                ((*range, *server), HoldEnd::Switched)
            }
            (TraceEvent::RaftSnapshotReleased { server, range }, _) => {
                ((*range, *server), HoldEnd::Released)
            }
            (TraceEvent::RangeRemoved { range, .. }, Some(server)) => {
                ((*range, server), HoldEnd::Removed)
            }
            (TraceEvent::NodeCrashed { node }, _) => {
                let crashed = u64::from(node.get());
                open.retain(|replica, hold| {
                    if replica.1 == crashed {
                        (holds[*hold].until, holds[*hold].end) = (record.at, HoldEnd::Crashed);
                    }
                    replica.1 != crashed
                });
                continue;
            }
            _ => continue,
        };
        if let Some(hold) = open.remove(&replica) {
            (holds[hold].until, holds[hold].end) = (record.at, end);
        }
        if end == HoldEnd::HeldAgain {
            open.insert(replica, holds.len());
            holds.push(InstallHold {
                server: replica.1,
                range: replica.0,
                from: record.at,
                // Where nothing ends it, it lasts to the run's end.
                until: records.last().map_or(record.at, |last| last.at),
                end: HoldEnd::RunEnded,
            });
        }
    }
    holds
}

/// What a sweep prints of the holds that its nodes took for an install, each with its seed: how many
/// there were, and the longest against its bound, so that the room under the bound stays in sight.
// D-237
#[must_use]
pub fn holds_of_a_sweep(sweep: &str, holds: &[(InstallHold, u64)]) -> String {
    let longest = holds.iter().max_by_key(|(hold, _)| hold.lasted());
    format!(
        "{sweep}: {} holds of a core for an install, against the bound of {:?}: the longest {:?}, on \
         seed {:?}, ended by {:?}",
        holds.len(),
        election_max() * INSTALL_HOLD_TIMEOUTS,
        longest.map(|(hold, _)| hold.lasted()),
        longest.map(|(_, seed)| seed),
        longest.map(|(hold, _)| hold.end),
    )
}

/// One hold of a replica's core for its deletion ([`deletion_holds`]). Both lengths are by
/// its node's clock, as the bounds of the timer check are.
// D-247
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeletionHold {
    /// The server whose node held the core.
    pub server: u64,
    /// The range of the replica.
    pub range: u64,
    /// Where the node took the hold.
    pub from: Instant,
    /// How far the node's clock is off, in parts per million.
    pub clock: i64,
    /// How long the hold lasted, or how long it had when a crash or the run's end cut it.
    pub whole: Duration,
    /// The same from the deletion's turn on.
    pub from_its_turn: Duration,
    /// Whether the deletion or a release ended it.
    pub ended: bool,
}

/// Every hold of a core for its deletion, by replica, as the timer check reads it, in the run that
/// `header` names.
// D-247
#[must_use]
pub fn deletion_holds(records: &[TraceRecord], header: &RunHeader) -> Vec<DeletionHold> {
    let ended = records.last().map_or(Instant::default(), |last| last.at);
    let mut found = Vec::new();
    for ((range, server), holds) in CollectionHolds::of(records).0 {
        let (_, clock) = header.clock_of(node_of_server(server)).unwrap_or((0, 0));
        let by_its_clock = |span: Duration| span.mul_f64((1_000_000 + clock) as f64 / 1e6);
        found.extend(holds.into_iter().map(|hold| {
            let until = hold.until.unwrap_or(ended);
            let lasted = hold.lasts.unwrap_or(HoldLength {
                whole: until.duration_since(hold.from),
                from_its_turn: until.duration_since(hold.turn),
            });
            DeletionHold {
                server,
                range,
                from: hold.from,
                clock,
                whole: by_its_clock(lasted.whole),
                from_its_turn: by_its_clock(lasted.from_its_turn),
                ended: hold.lasts.is_some(),
            }
        }));
    }
    found
}

/// What a sweep prints of the holds that its nodes took for a deletion, each with its seed: the
/// longest whole and the longest from its turn, each beside its bound.
// D-247
#[must_use]
pub fn deletions_of_a_sweep(sweep: &str, holds: &[(DeletionHold, u64)]) -> String {
    let longest = |length: fn(&DeletionHold) -> Duration| {
        let longest = holds.iter().max_by_key(|(hold, _)| length(hold));
        longest.map(|(hold, seed)| (length(hold), *seed, hold.clock))
    };
    format!(
        "{sweep}: {} holds of a core for a deletion, {} of them behind another job; by the node's clock, the \
         longest from its turn (length, seed, clock in ppm) {:?}, against {:?}, and the longest \
         in all {:?}, against {:?}",
        holds.len(),
        holds
            .iter()
            .filter(|(hold, _)| hold.from_its_turn < hold.whole)
            .count(),
        longest(|hold| hold.from_its_turn),
        ELECTION_MIN * COLLECTION_HOLD_WINDOWS,
        longest(|hold| hold.whole),
        election_max() * INSTALL_HOLD_TIMEOUTS,
    )
}

impl InstallHold {
    /// How long the hold lasted.
    #[must_use]
    pub fn lasted(&self) -> Duration {
        self.until.duration_since(self.from)
    }

    /// The hold as a violation of the timer check, over `bound`.
    fn violation(&self, bound: Duration) -> String {
        format!(
            "timers: server {} held the core of its replica of range {} for an install from {:?} to {:?}, for {:?} and over {bound:?} ({:?})",
            self.server,
            self.range,
            self.from,
            self.until,
            self.lasted(),
            self.end
        )
    }
}

impl TimerGap {
    /// The timer check's words for this gap.
    #[must_use]
    // PROPOSED(D-051): a removed catch is asserted against the isolation or the flag it
    // names.
    pub fn violation(&self) -> String {
        // D-166
        if self.held {
            return format!(
                "timers: server {} has held the core of its replica of range {} since {:?} to delete it, and had neither deleted the replica nor let the core go by {:?}",
                self.server, self.range, self.since, self.at
            );
        }
        format!(
            "timers: server {}'s replica of range {} heard from no leader of its term and granted no vote since {:?} and had not campaigned by {:?}",
            self.server, self.range, self.since, self.at
        )
    }
}

/// The per-replica clocks of the timer replay, each keyed by (range, server), and
/// what arrived since each reset that the replay's arms did not count as one.
#[derive(Default)]
struct TimerClocks {
    last_reset: BTreeMap<(u64, u64), Instant>,
    /// The index in [`Report::records`] of the record behind each `last_reset`.
    last_reset_record: BTreeMap<(u64, u64), usize>,
    installs: BTreeMap<(u64, u64), usize>,
    restatements: BTreeMap<(u64, u64), usize>,
    // PROPOSED(D-063): a server adopting a completed install has no election timer.
    adoptions: BTreeMap<(u64, u64), usize>,
    // PROPOSED(D-091): the node's live install holds one range, and the replay does
    // not measure a replica whose core is held.
    live_installs: BTreeMap<(u64, u64), usize>,
    /// What decides whether each replica may campaign.
    // D-174, D-213
    standing: BTreeMap<(u64, u64), Standing>,
    /// The index of the record being replayed.
    replaying: usize,
}

/// A hold of a replica's core for its deletion (`RangeCollectionHeld`), as the timer check reads it.
/// A held core takes no tick, so it has no election timer to fire.
///
/// It reads the same in every replay, whichever of a record's two times that goes by: from the
/// node's decision to hold the core to its decision to delete the replica or to let the core go. A
/// node may write either down later.
// D-166
#[derive(Clone, Copy, Debug)]
struct CollectionHold {
    /// When the node took it.
    from: Instant,
    /// When the deletion's turn came, as far as the trace shows it: where the node last ended an
    /// install or a take of another range that stood before it ([`CollectionHolds::turn`]), and
    /// `from` if it ended none in the hold.
    // D-247
    turn: Instant,
    /// When it was over, and `None` if it was not before the trace ends.
    until: Option<Instant>,
    /// How long it lasted, up to where its end was traced, and `None` if nothing ended it. The
    /// deletion ends it, or the release where nothing was deleted. A crash does not. It cuts the
    /// hold, and the trace does not say what the node would have done. So does the next hold of the
    /// replica. A held core cannot be held again, so the node had let it go and had not said so.
    lasts: Option<HoldLength>,
}

/// How long a hold for a deletion lasted, or how long one may last, whole and from its turn on.
// D-247
#[derive(Clone, Copy, Debug)]
struct HoldLength {
    whole: Duration,
    from_its_turn: Duration,
}

/// The holds of a trace, in its order, by replica as (range, server).
///
/// An install's hold is none of these. It has a record where it begins, leaves its replica out
/// from there on, and is asked for its own length ([`install_holds`]; D-134, D-237).
// D-166
#[derive(Default)]
struct CollectionHolds(BTreeMap<(u64, u64), Vec<CollectionHold>>);

impl CollectionHolds {
    fn of(records: &[TraceRecord]) -> Self {
        let mut holds = Self::default();
        for record in records {
            holds.turn(record);
            let on = record.node.map(|node| u64::from(node.get()));
            match (&record.event, on) {
                (TraceEvent::RangeCollectionHeld { server, range }, _) => {
                    let replica = (*range, *server);
                    holds.over(replica, record, false);
                    holds.0.entry(replica).or_default().push(CollectionHold {
                        from: record.decided,
                        turn: record.decided,
                        until: None,
                        lasts: None,
                    });
                }
                (TraceEvent::RangeCollectionReleased { server, range }, _) => {
                    holds.over((*range, *server), record, true);
                }
                (TraceEvent::RangeRemoved { range, .. }, Some(server)) => {
                    holds.over((*range, server), record, true);
                }
                (TraceEvent::NodeCrashed { node }, _) => {
                    let server = u64::from(node.get());
                    let its: Vec<_> = holds.0.keys().filter(|r| r.1 == server).copied().collect();
                    for replica in its {
                        holds.over(replica, record, false);
                    }
                }
                _ => {}
            }
        }
        holds
    }

    /// If the replica is in a hold, `by` ends it, or cuts it.
    fn over(&mut self, replica: (u64, u64), by: &TraceRecord, ends: bool) {
        let last = self.0.get_mut(&replica).and_then(|holds| holds.last_mut());
        if let Some(hold) = last.filter(|hold| hold.until.is_none()) {
            hold.until = Some(by.decided);
            hold.lasts = ends.then(|| HoldLength {
                whole: by.at.duration_since(hold.from),
                from_its_turn: by.at.duration_since(hold.turn),
            });
        }
    }

    /// If `record` ends an install or a take, it puts off the turn of every deletion of another
    /// range that its node holds a core for, where the trace shows that it stood before it.
    ///
    /// A deletion goes through the node's `apply` task and then through its `snapshot` task. Each
    /// takes one job at a time and in order. The `snapshot` task installs, and writes that down as
    /// the job ends. So an install that ends in the hold stood before the deletion. The `apply`
    /// task takes. A take that it had begun before the hold stood before the deletion, and there
    /// is one at the most. One that it began in the hold may stand behind it. The trace does not
    /// say which, so it does not count.
    ///
    /// The node's own deletion of another range does not count, though the tasks had it first. A
    /// node that is late with each of a row of deletions is named for what the last one waited.
    ///
    /// Both records are dated back to where the node began. A start and a replica that an install
    /// rebuilt restate their snapshot too, and trace that as it happens.
    // D-247
    fn turn(&mut self, record: &TraceRecord) {
        let TraceEvent::RaftSnapshot {
            server,
            range,
            taken,
            ..
        } = record.event
        else {
            return;
        };
        if record.decided == record.at {
            return;
        }
        let others = self
            .0
            .iter_mut()
            .filter(|(r, _)| r.1 == server && r.0 != range);
        for hold in others.filter_map(|(_, holds)| holds.last_mut()) {
            if hold.until.is_none() && (!taken || record.decided < hold.from) {
                hold.turn = record.at;
            }
        }
    }

    /// The holds that nothing ends.
    fn endless(&self) -> Vec<((u64, u64), CollectionHold)> {
        let each = self
            .0
            .iter()
            .flat_map(|(&replica, holds)| holds.iter().map(move |&hold| (replica, hold)));
        each.filter(|(_, hold)| hold.lasts.is_none()).collect()
    }

    /// The part of the replica's silence from `since` to `at` that the timer check does not count.
    /// That is a hold, if the silence has only that one in it and it ended within `bound`, whole and
    /// from its turn on. So a node cannot put the check off by a hold that ends late, by a crash in
    /// it, nor by holding the replica again and again: each silence is longer by one such hold at
    /// the most.
    fn left_out(
        &self,
        replica: (u64, u64),
        since: Instant,
        at: Instant,
        bound: HoldLength,
    ) -> Duration {
        let holds = self.0.get(&replica).into_iter().flatten();
        let mut inside =
            holds.filter(|hold| hold.from <= at && hold.until.is_none_or(|until| until > since));
        let (Some(hold), None) = (inside.next(), inside.next()) else {
            return Duration::ZERO;
        };
        match (hold.until, hold.lasts) {
            (Some(until), Some(lasts))
                if lasts.whole <= bound.whole && lasts.from_its_turn <= bound.from_its_turn =>
            {
                until.min(at).duration_since(hold.from.max(since))
            }
            _ => Duration::ZERO,
        }
    }
}

/// What decides whether a replica may campaign, as its own records tell it. A replica is a
/// voter as long as none of them says otherwise.
///
/// The core asks a server that its configuration leaves out one thing more: whether it knows
/// an entry of the last term in its log to be committed (D-213). Where it does not, the server
/// campaigns too, and this check asks no election of it. The check may ask less than the core
/// does, and never more.
// D-174: only a replica that may campaign owes an election.
// D-213: a server that its configuration leaves out stands until it knows that it is out.
#[derive(Clone, Copy, Debug)]
struct Standing {
    /// Whether its configuration in force has it as a voter, on either side.
    votes: bool,
    /// The index of that configuration's entry.
    config: u64,
    /// The highest index it knows to be committed.
    known: u64,
}

impl Default for Standing {
    fn default() -> Self {
        Self {
            votes: true,
            config: 0,
            known: 0,
        }
    }
}

impl TimerClocks {
    /// Whether the replica may owe no election: its configuration leaves it out, and it knows
    /// that entry to be committed.
    fn silent(&self, replica: (u64, u64)) -> bool {
        self.standing
            .get(&replica)
            .is_some_and(|own| !own.votes && own.config <= own.known)
    }

    /// Changes what decides whether the replica may campaign. One that may from here on, and
    /// might not before, is measured from here.
    fn restate(&mut self, replica: (u64, u64), at: Instant, change: impl FnOnce(&mut Standing)) {
        let silent = self.silent(replica);
        change(self.standing.entry(replica).or_default());
        if silent && !self.silent(replica) {
            self.reset(replica, at);
        }
    }

    fn reset(&mut self, replica: (u64, u64), at: Instant) {
        self.last_reset.insert(replica, at);
        self.last_reset_record.insert(replica, self.replaying);
        self.installs.remove(&replica);
        self.restatements.remove(&replica);
        self.adoptions.remove(&replica);
        self.live_installs.remove(&replica);
    }
}

/// One server's state in the timer check's replay once a given record was
/// replayed and checked: what the timer check's replay returns for a probe.
// PROPOSED(D-051): a removed catch is asserted against the isolation or the flag it
// names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimerState {
    /// Running: started and not crashed since.
    pub up: bool,
    /// Leading, so its timer is not checked.
    pub leader: bool,
    /// On a re-seeded store, so its timer is not checked.
    pub reseeded: bool,
    /// Holding a replica that is a voter of its own configuration in force, or that does not
    /// know the entry that leaves it out to be committed (D-213). A placeholder and a removed
    /// replica are not checked.
    // D-174: only a replica that may campaign owes an election.
    pub may_campaign: bool,
    /// Its clock's last reset.
    pub since: Option<Instant>,
    /// The index in [`Report::records`] of the record that made that reset.
    pub since_record: Option<usize>,
    /// Whether the replay reported a gap for it at this record.
    pub flagged: bool,
}

/// Why a timer catch the check by durability time made is not made by decision
/// time ([`Report::timer_removal`]): each names the record whose two times differ
/// and so place it differently against the flag record under the two readings.
// PROPOSED(D-051): a removed catch is asserted against the isolation or the flag it
// names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimerRemoval {
    /// By decision time the server's clock was last reset, at the flag record, later
    /// than by durability time, by this record: a reset of the server decided by the
    /// flag record's decision and traced after the flag record.
    ResetMovedBack {
        /// The reset's index in [`Report::records`].
        reset: usize,
    },
    /// The flag record itself, read by its decision time, is within the server's
    /// bound of the reset the check by durability time measured from: decided at
    /// or before that reset plus the bound, traced after it.
    FlagMovedBack {
        /// The flag record's index in [`Report::records`].
        flag: usize,
    },
    /// By decision time the server was leading, down, on a re-seeded store or not one
    /// that may campaign at the flag record, so its timer was not checked there, where by
    /// durability time it was a running follower that may: this record of its status is
    /// replayed before the flag record under one reading and after it under the other.
    StatusMoved {
        /// The status record's index in [`Report::records`].
        record: usize,
    },
}

/// The trace predicates the pinned seeds assert (CLAUDE.md: a pinned seed asserts
/// its mechanism, never just green). Each names the situation a seed was pinned
/// for as a function of the trace alone — [`Report::records`], with server-to-server
/// payloads decoded by [`Frame::decode`], and [`Report::schedule`] and
/// [`Report::last_heal`] where it says so — so a pin can assert that its seed
/// still reaches the situation, or that the seed's schedule has moved away from it
/// and the day it comes back the pin says so.
impl Report {
    /// Every gap the timer check's replay finds with the arms `resets` names
    /// switched on, one per stretch past a server's bound, reading every record by
    /// its decision time as the check does (D-047). Under
    /// [`TimerResets::ALL`] this is empty exactly when the check's timer rule
    /// passes.
    #[must_use]
    pub fn timer_gaps(&self, resets: TimerResets) -> Vec<TimerGap> {
        self.timer_gaps_by(resets, RecordTime::Decided)
    }

    /// [`Report::timer_gaps`] with the records read by `time`: under
    /// [`RecordTime::Durable`], the replay as it stood before D-047.
    // D-047: every trace record carries its decision time and its durability time.
    #[must_use]
    pub fn timer_gaps_by(&self, resets: TimerResets, time: RecordTime) -> Vec<TimerGap> {
        let mut gaps = Vec::new();
        self.replay_timers(
            resets,
            time,
            |gap| {
                gaps.push(gap);
                ControlFlow::Continue(())
            },
            None,
        );
        gaps
    }

    /// The replicas the timer check skips because they may hold no election: those that
    /// know that their configuration in force leaves them out, and those their node
    /// removed. The sweeps print how many. Both counts are of a correct system's events,
    /// so neither is asserted. The check is asked of a uniform run alone, so any other
    /// skips nobody.
    ///
    /// Every other replica votes from its creation on, so a trace with no record that
    /// says otherwise is not replayed a second time for the count.
    // D-174: only a replica that may campaign owes an election.
    #[must_use]
    pub fn timer_skips(&self) -> TimerSkips {
        let says_so = |record: &TraceRecord| match &record.event {
            TraceEvent::RangeRemoved { .. } => true,
            TraceEvent::RangeCreated { voters, .. } => record
                .node
                .is_some_and(|node| !voters.contains(&u64::from(node.get()))),
            TraceEvent::RaftConfig {
                server,
                old,
                new,
                joint,
                ..
            } => !votes_in_force(*server, old, *joint, new),
            _ => false,
        };
        if !(self.uniform() && self.records.iter().any(says_so)) {
            return TimerSkips::default();
        }
        self.replay_timers(
            TimerResets::ALL,
            RecordTime::Decided,
            |_| ControlFlow::Continue(()),
            None,
        )
        .skips
    }

    /// Why the check by decision time does not make `gap`, the first gap of the
    /// timer check's replay by durability time (D-047, issue #33), derived from the
    /// two replays themselves rather than from a list of the ways it can happen.
    ///
    /// Both replays are read at the gap's flag record `X`. By durability time the
    /// flagged server is there a running follower whose clock was last reset at
    /// `gap.since`, more than its bound before `X`. By decision time the replay does
    /// not flag it at `X` exactly when it is leading, down, re-seeded or not one that
    /// may campaign there, or its clock's last reset `S'` is within the bound of `X`'s
    /// decision time. So every removal has at least one of these reasons, and each is
    /// backed by a record whose two times place it differently against `X`:
    ///
    /// - [`TimerRemoval::StatusMoved`]: the server's status at `X` differs. Its
    ///   status records — its `RaftTerm`s and `RaftLeader`s, its `RaftReseeded` and
    ///   its crashes — come from one task in sequence, their decision times rising
    ///   with their order, so the records either reading replays before `X` are a
    ///   prefix of that sequence; the status differs only if the two prefixes do,
    ///   and some status record is before `X` under one reading and after it under
    ///   the other. Whether it may campaign is status too (D-174), and is said by its
    ///   `RaftConfig`s, by the `RaftCommit`s that tell it of them (D-213) and by its
    ///   node's `RangeCreated`, `RangeReplicaCreated`, `RangeRemoved` and
    ///   `RangesRestated` of the range.
    /// - [`TimerRemoval::ResetMovedBack`]: `S'` is later than `gap.since`. The
    ///   record behind `S'` is replayed before `X` by decision time; had it been
    ///   before `X` in the trace's order the replay by durability time would have
    ///   reset the clock there too, since a reset under the decision order is a
    ///   reset under the trace's (a delivery counts against a term no higher, and
    ///   every other reset reads the server's own records, whose order both readings
    ///   share); so it is after `X` in the trace's order and decided before it was
    ///   traced.
    /// - [`TimerRemoval::FlagMovedBack`]: `X`, read by its decision time, is within
    ///   the bound of `gap.since`; then `X` was decided before it was traced, since
    ///   by durability time it is past the bound.
    ///
    /// The hold for a deletion that a silence is measured without (D-166) adds no reason. It is the
    /// same under both readings and depends on the silence's two ends alone, and a silence that
    /// begins earlier or ends later is no shorter without it.
    ///
    /// Every applicable reason is returned. In the simulator's traces the first
    /// record at any instant is `TimeAdvanced`, decided as it is recorded, so the
    /// flag record is one and `FlagMovedBack` does not arise there; it does in a
    /// trace without those records, and the reason stays exact for any trace.
    ///
    /// # Errors
    ///
    /// When the replay by durability time does not flag `gap` at its record, when the
    /// replay by decision time flags it there too, or when a reason's backing record
    /// is not there: each is a fault in the reasoning, not a removal.
    // PROPOSED(D-051): a removed catch is asserted against the isolation or the flag it
    // names.
    pub fn timer_removal(&self, gap: &TimerGap) -> Result<Vec<TimerRemoval>, String> {
        let (server, range, flag) = (gap.server, gap.range, gap.record);
        let x = self
            .records
            .get(flag)
            .ok_or_else(|| format!("the flag record {flag} is not in the trace"))?;
        let state = |time| {
            self.replay_timers(
                TimerResets::ALL,
                time,
                |_| ControlFlow::Continue(()),
                Some((flag, range, server)),
            )
            .probed
            .ok_or_else(|| format!("the replay by {time:?} time never replayed record {flag}"))
        };
        let durable = state(RecordTime::Durable)?;
        if !(durable.flagged
            && durable.up
            && !durable.leader
            && !durable.reseeded
            && durable.may_campaign
            && durable.since == Some(gap.since))
        {
            return Err(format!(
                "the replay by durability time does not flag server {server} since {:?} at record {flag}: {durable:?}",
                gap.since
            ));
        }
        let decided = state(RecordTime::Decided)?;
        if decided.flagged {
            return Err(format!(
                "the replay by decision time flags server {server} at record {flag} too: {decided:?}"
            ));
        }
        // Before the flag record under each reading: by index, and by decision time
        // with ties in record order.
        let before_by_decision =
            |index: usize, r: &TraceRecord| (r.decided, index) < (x.decided, flag);
        let on_its_node =
            |r: &TraceRecord| r.node.is_some_and(|node| u64::from(node.get()) == server);
        let mut reasons = Vec::new();
        if decided.leader || decided.reseeded || !decided.up || !decided.may_campaign {
            let moved = self.records.iter().enumerate().find(|&(index, r)| {
                let status = match &r.event {
                    TraceEvent::RaftTerm {
                        server: s,
                        range: g,
                        ..
                    }
                    | TraceEvent::RaftLeader {
                        server: s,
                        range: g,
                        ..
                    }
                    | TraceEvent::RaftReseeded {
                        server: s,
                        range: g,
                        ..
                    }
                    // D-174: whether it may campaign is its status too.
                    | TraceEvent::RaftConfig {
                        server: s,
                        range: g,
                        ..
                    } => (*g, *s) == (range, server),
                    // D-213: and so is what it commits, where that is what keeps it from
                    // campaigning.
                    TraceEvent::RaftCommit {
                        server: s,
                        range: g,
                        ..
                    } => !decided.may_campaign && (*g, *s) == (range, server),
                    // D-174: and whether its node holds a replica of the range at all.
                    TraceEvent::RangeCreated { range: g, .. }
                    | TraceEvent::RangeReplicaCreated { range: g }
                    | TraceEvent::RangeRemoved { range: g, .. } => *g == range && on_its_node(r),
                    TraceEvent::RangesRestated { ranges, .. } => {
                        ranges.contains(&range) && on_its_node(r)
                    }
                    TraceEvent::NodeCrashed { node } => u64::from(node.get()) == server,
                    // PROPOSED(D-063): a completed install takes the server out of
                    // the replay's running set until its restatement, so it says
                    // its status the way a crash does — and, being traced once the
                    // staged store is durable and decided when the stream was
                    // staged, it is exactly the kind of record whose two times
                    // place it differently against a flag record. The
                    // restatement's own re-trace of the snapshot changes no status
                    // and is not one of these.
                    TraceEvent::RaftSnapshot {
                        server: s,
                        range: g,
                        taken: false,
                        ..
                    } => {
                        (*g, *s) == (range, server)
                            && (!Self::restates(&self.records, index, *g, *s)
                                // D-237: and the completion of a live install, which takes the
                                // replica out from the install's decision on.
                                || Self::reads_back(&self.records, index, *g, *s))
                    }
                    // D-237: the restatement of a switch, which ends the hold.
                    TraceEvent::RaftRecovered {
                        server: s,
                        range: g,
                        ..
                    } => (*g, *s) == (range, server),
                    // PROPOSED(D-134): a hold let go with no switch takes the replica
                    // out at its decision time and puts it back at its durability
                    // time, so it says its status the way a completed install does.
                    TraceEvent::RaftSnapshotReleased {
                        server: s,
                        range: g,
                    } => (*g, *s) == (range, server),
                    _ => false,
                };
                // D-237: a release is replayed at both ends of its hold, so its second place, where
                // the hold ended, can be the one that lies on the other side of the flag.
                let its_end = matches!(r.event, TraceEvent::RaftSnapshotReleased { .. })
                    && (index < flag) != ((r.at, index) < (x.decided, flag));
                status && ((index < flag) != before_by_decision(index, r) || its_end)
            });
            match moved {
                Some((record, _)) => reasons.push(TimerRemoval::StatusMoved { record }),
                None => {
                    return Err(format!(
                        "by decision time server {server} is not checked at record {flag} ({decided:?}), but no record of its status is placed differently against that record"
                    ));
                }
            }
        } else {
            let since = decided
                .since
                .ok_or_else(|| format!("server {server} runs with no reset by decision time"))?;
            if since > gap.since {
                let reset = decided
                    .since_record
                    .ok_or_else(|| format!("server {server}'s reset has no record"))?;
                let r = &self.records[reset];
                if !(reset > flag && r.decided < r.at) {
                    return Err(format!(
                        "server {server}'s clock is reset later by decision time, by record {reset}, which is not a reset decided before and traced after record {flag}: {r:?}"
                    ));
                }
                reasons.push(TimerRemoval::ResetMovedBack { reset });
            }
            // D-166: measured as the check measures it.
            let holds = CollectionHolds::of(&self.records);
            let silence = self.silence(&holds, (range, server), gap.since, x.decided);
            if x.decided < x.at && silence <= self.timer_bound(server) {
                reasons.push(TimerRemoval::FlagMovedBack { flag });
            }
            if reasons.is_empty() {
                return Err(format!(
                    "by decision time server {server} is not flagged at record {flag}, but neither its reset nor the flag record moved: {decided:?}"
                ));
            }
        }
        Ok(reasons)
    }

    /// The isolation a pre-vote violation of the check by `time` names: the first of
    /// [`Report::isolations`] whose own verdict under that check is `violation`,
    /// word for word (issue #33).
    #[must_use]
    // PROPOSED(D-051): a removed catch is asserted against the isolation or the flag it
    // names.
    pub fn isolation_named_by(
        &self,
        time: RecordTime,
        violation: &str,
    ) -> Option<(u64, Instant, Instant)> {
        self.isolations
            .iter()
            .copied()
            .find(|&(server, from, until)| {
                self.isolation_keeps_its_term_by(time, server, from, until)
                    .is_err_and(|e| e == violation)
            })
    }

    /// Seed 164's situation: a follower past its timer bound on AppendEntries alone
    /// while `InstallSnapshot` chunks of its term kept arriving — the gaps of the
    /// replay with neither the InstallSnapshot arm nor D-039's
    /// restatement arm, that hold at least one such chunk. On the trace seed 164
    /// failed with (1373601) this is one gap: server 2 from 12.9405 s, flagged at
    /// 13.3397 s against a 399.19 ms bound, with 21 chunks in it. That gap also
    /// holds a restatement (13.1429 s), so D-039's arm alone would have silenced it
    /// too: no seed-164 predicate isolates the InstallSnapshot arm.
    #[must_use]
    pub fn snapshot_fed_timer_gaps(&self) -> Vec<TimerGap> {
        self.timer_gaps(TimerResets::APPEND_ENTRIES_ONLY)
            .into_iter()
            .filter(|gap| gap.installs > 0)
            .collect()
    }

    /// Seed 385's situation: a follower past its timer bound that an install's
    /// restatement inside the stretch would have reset — the gaps of the replay
    /// with every arm but D-039's that hold at least one restatement on
    /// the server while it was up. When [`Report::check`] passes, every gap of
    /// that replay is one of these, since a stretch without a restatement is
    /// flagged by the check itself. On the trace seed 385 failed with (f54b468)
    /// this is one gap: server 1 from 14.0308 s, restated at 14.2596 s, flagged at
    /// 14.3350 s against a 302.26 ms bound.
    #[must_use]
    pub fn timer_gaps_rescued_by_restatement(&self) -> Vec<TimerGap> {
        self.timer_gaps(TimerResets::WITHOUT_RESTATEMENT)
            .into_iter()
            .filter(|gap| gap.restatements > 0)
            .collect()
    }

    /// Seed 2605's situation: a follower past its timer bound over a stretch it
    /// spent adopting a completed install — the gaps of the replay with every arm
    /// but D-063's that hold at least one install this server completed while it
    /// was up. When [`Report::check`] passes, every gap of that replay is one of
    /// these, since a stretch with no completed install in it is flagged by the
    /// check itself. On the trace seed 2605 failed with (the nightly's run
    /// 35111624618, HEAD 1a1cad2) this is one gap: server 3 from 19.679704065 s,
    /// the leader's last AppendEntries; the install of snapshot 374 completed
    /// 24.655 ms later, at 19.704359292 s; and the adoption it started —
    /// `RaftAdopted` at 19.880743071 s, the WAL recovered at 19.957360426 s —
    /// restated at 20.002065925 s, 322.362 ms after that contact and 8.378 ms past
    /// its 313.983572 ms bound, with the flag falling at the first record past the
    /// bound, 19.994418991 s. Ten of the leader's frames were aimed at the server
    /// inside that stretch — nine `AppendEntries` and one `InstallSnapshot`, all
    /// from server 1 — and the partition at 19.729 s dropped every one of them at
    /// the send as `Partitioned`, with one client frame beside them; nothing was
    /// delivered to server 3 in the window at all.
    // PROPOSED(D-063): a server adopting a completed install has no election timer.
    #[must_use]
    pub fn timer_gaps_rescued_by_adoption(&self) -> Vec<TimerGap> {
        self.timer_gaps(TimerResets::WITHOUT_ADOPTION)
            .into_iter()
            .filter(|gap| gap.adoptions > 0)
            .collect()
    }

    /// Seeds 272's and 516's situation: a replica past its timer bound over a
    /// stretch the node spent holding its core for a **live install** of that range
    /// — the gaps of the replay with every arm but PROPOSED D-091's that hold at
    /// least one such install's switch. When [`Report::check`] passes, every gap of
    /// that replay is one of these, since a stretch with no live install's hold in
    /// it is flagged by the check itself.
    ///
    /// On the trace seed 272 fails with on 1d17dcc this is one gap: server 2's
    /// replica of range 4, its clock last reset by an `AppendEntries` of its term at
    /// 21.356963658 s; leader 3 then stopped appending to it and streamed it a
    /// snapshot of range 4, re-opening the stream at offset 0 five times across the
    /// window; the install was decided at 21.647374004 s, when the `raft` task handed
    /// the repair over and held the range, and its switch was durable at
    /// 21.789195738 s, where the restored replica traced its restatement. The flag
    /// fell at 21.757937867 s, 31.3 ms before that restatement and 110.6 ms inside
    /// the hold, against server 2's 400.94 ms bound. **No `InstallSnapshot` chunk of
    /// range 4 was delivered to it inside the window**, so D-030's arm had nothing to
    /// fire on, and the replica kept its incarnation across the install (D-042,
    /// D-066), so D-063's had nothing to fire on either.
    // PROPOSED(D-091): the node's live install holds one range, and the replay does
    // not measure a replica whose core is held.
    #[must_use]
    pub fn timer_gaps_held_by_a_live_install(&self) -> Vec<TimerGap> {
        self.timer_gaps(TimerResets::WITHOUT_LIVE_INSTALL)
            .into_iter()
            .filter(|gap| gap.live_installs > 0)
            .collect()
    }

    /// Seeds 1885's and 2023's situation, and the nightly's eleven variant catches
    /// of the same shape (D-047): a term rise of an isolated server that
    /// straddles the isolation's start — its step decided at or before `from` and
    /// its record traced after `from`, by `until` — so the pre-vote check reads it
    /// inside the window by durability time and before it by decision time. Those
    /// are the boundaries the two readings draw, so a catch the check by durability
    /// time makes on an isolation and the check by decision time does not has a
    /// straddle on that isolation, the server's terms rising along its records.
    /// Each carries how many messages from a server were delivered to the isolated
    /// one in `(from, until]`: a rise with none there was caused by nothing that
    /// reached it while it was cut off. Each also carries the messages from a server
    /// delivered to it at the instant its step was decided, as (sender, kind, term):
    /// what the step can have taken, so a pin can tie the decision time to its cause
    /// and not only place it before the window. Isolations the pre-vote check skips
    /// are skipped here too, so this is exactly what the durability-time check reads
    /// as a rise and the decision-time check does not.
    ///
    /// On the trace seed 1885 failed with (run 34711427220, 14c3e17): server 1's
    /// term 10, decided at the step that took a RequestVote delivered at 15.2005 s,
    /// traced at 15.2030 s when its persist was durable, 48 µs after a partition
    /// that began at 15.2030 s, with no delivery to it until 17.112 s.
    // D-047: every trace record carries its decision time and its durability time.
    #[must_use]
    pub fn isolation_term_straddles(&self) -> Vec<TermStraddle> {
        let pre_vote = self.pre_vote_records();
        let sent: BTreeMap<ananke_env::MessageId, SentMessage> = self
            .raft_messages()
            .into_iter()
            .map(|m| (m.id, m))
            .collect();
        let delivered_at = |server: u64, at: Instant| -> Vec<(u64, &'static str, u64)> {
            self.records
                .iter()
                .filter(|r| r.at == at)
                .filter_map(|r| match &r.event {
                    TraceEvent::MessageDelivered { id, to, .. }
                        if server_of(*to) == Some(server) =>
                    {
                        sent.get(id)
                            .map(|m| (m.from, m.message.kind(), m.message.term()))
                    }
                    _ => None,
                })
                .collect()
        };
        let mut straddles = Vec::new();
        for &(server, from, until) in &self.isolations {
            if Self::reseeding_during_any(&pre_vote, server, from, until) {
                continue;
            }
            let mut previous = 0;
            for record in &self.records {
                let TraceEvent::RaftTerm {
                    server: s,
                    term,
                    role,
                    ..
                } = &record.event
                else {
                    continue;
                };
                if *s != server {
                    continue;
                }
                // PROPOSED(D-051): the window's boundaries as the two readings
                // draw them — a record is before the isolation by durability time
                // when traced at or before `from`, by decision time when decided at
                // or before it — so this is exactly the change the two readings
                // place on different sides of `from`.
                if record.decided <= from
                    && from < record.at
                    && record.at <= until
                    && *term != previous
                {
                    let deliveries = self
                        .records
                        .iter()
                        .filter(|r| r.at > from && r.at <= until)
                        .filter(|r| {
                            matches!(&r.event, TraceEvent::MessageDelivered { from: f, to, .. }
                                if server_of(*to) == Some(server) && server_of(*f).is_some())
                        })
                        .count();
                    straddles.push(TermStraddle {
                        server,
                        from,
                        until,
                        before: previous,
                        term: *term,
                        role,
                        decided: record.decided,
                        at: record.at,
                        deliveries,
                        causes: delivered_at(server, record.decided),
                    });
                }
                previous = *term;
            }
        }
        straddles
    }

    /// Issue #32's situation (D-050): a change of an isolated server's term whose
    /// step was decided inside the isolation, in `(from, until]`, and took a
    /// peer's message the server had received by the isolation's start — a message
    /// that waited in the inbox behind a persist or an install. The check by
    /// decision time reads the change inside the window; the check
    /// [`Report::check`] makes excuses it. Each carries the messages from a server
    /// delivered to the isolated one at the instant it received the message, as
    /// (sender, kind, term), so a pin can tie the receipt to the message and not
    /// only place it before the window, and how many messages from a server were
    /// delivered to it in `(from, until]`. Isolations the pre-vote check skips are
    /// skipped here too.
    // PROPOSED(D-050): a term's record carries when the message its step took was
    // received.
    #[must_use]
    pub fn isolation_received_straddles(&self) -> Vec<ReceivedStraddle> {
        let pre_vote = self.pre_vote_records();
        let sent: BTreeMap<ananke_env::MessageId, SentMessage> = self
            .raft_messages()
            .into_iter()
            .map(|m| (m.id, m))
            .collect();
        let mut straddles = Vec::new();
        for &(server, from, until) in &self.isolations {
            if Self::reseeding_during_any(&pre_vote, server, from, until) {
                continue;
            }
            let mut previous = 0;
            for record in &self.records {
                let TraceEvent::RaftTerm {
                    server: s,
                    term,
                    role,
                    ..
                } = &record.event
                else {
                    continue;
                };
                if *s != server {
                    continue;
                }
                if let Some(received) = record.received()
                    && received <= from
                    && from < record.decided
                    && record.decided <= until
                    && *term != previous
                {
                    let deliveries = self
                        .records
                        .iter()
                        .filter(|r| r.at > from && r.at <= until)
                        .filter(|r| {
                            matches!(&r.event, TraceEvent::MessageDelivered { from: f, to, .. }
                                if server_of(*to) == Some(server) && server_of(*f).is_some())
                        })
                        .count();
                    let causes = self
                        .records
                        .iter()
                        .filter(|r| r.at == received)
                        .filter_map(|r| match &r.event {
                            TraceEvent::MessageDelivered { id, to, .. }
                                if server_of(*to) == Some(server) =>
                            {
                                sent.get(id)
                                    .map(|m| (m.from, m.message.kind(), m.message.term()))
                            }
                            _ => None,
                        })
                        .collect();
                    straddles.push(ReceivedStraddle {
                        server,
                        from,
                        until,
                        before: previous,
                        term: *term,
                        role,
                        received,
                        decided: record.decided,
                        at: record.at,
                        deliveries,
                        causes,
                    });
                }
                previous = *term;
            }
        }
        straddles
    }

    /// Every installed snapshot that put a server's snapshot floor below one its
    /// snapshots had already reached: where the checker's floor rule as built on
    /// ea6fe7d — a floor that only rose — and the rule since (an install sets the
    /// floor exactly, D-030) first disagree. Seed 7381's precondition: a refused
    /// server re-seeded from a leader snapshot older than its lost store's. On the
    /// trace seed 7381 failed with there are three, all server 2 at index 58 under
    /// a floor of 128 (7.951 s, then two restatements of the same install).
    #[must_use]
    pub fn floor_lowering_installs(&self) -> Vec<FloorLowering> {
        self.fold_floors().0
    }

    /// Seed 7381's situation: a restatement whose recovered applied index makes
    /// state machine safety replay an index inside `(exact floor, risen floor]` —
    /// covered by the floor that only rose, held or not by the log under the exact
    /// one, so the two rules give that index different answers. On the trace seed
    /// 7381 failed with this is server 2 at 8.2896 s, index 65, exact floor 58,
    /// risen floor 128.
    #[must_use]
    pub fn recoveries_under_a_lost_floor(&self) -> Vec<LostFloorReplay> {
        self.fold_floors().1
    }

    /// The fold behind the two floor predicates: per server the floor as it only
    /// rises (`high`), the floor as an install sets it exactly (`exact`), and the
    /// checker's last applied index.
    fn fold_floors(&self) -> (Vec<FloorLowering>, Vec<LostFloorReplay>) {
        let mut high: BTreeMap<u64, u64> = BTreeMap::new();
        let mut exact: BTreeMap<u64, u64> = BTreeMap::new();
        let mut applied: BTreeMap<u64, u64> = BTreeMap::new();
        let mut lowered = Vec::new();
        let mut replays = Vec::new();
        for record in &self.records {
            match &record.event {
                TraceEvent::RaftSnapshot {
                    server,
                    last_index,
                    taken,
                    ..
                } => {
                    let risen = high.entry(*server).or_default();
                    if !taken && *last_index < *risen {
                        lowered.push(FloorLowering {
                            server: *server,
                            at: record.at,
                            last_index: *last_index,
                            floor: *risen,
                        });
                    }
                    *risen = (*risen).max(*last_index);
                    let set = exact.entry(*server).or_default();
                    if *taken {
                        *set = (*set).max(*last_index);
                    } else {
                        *set = *last_index;
                        let last = applied.entry(*server).or_default();
                        *last = (*last).max(*last_index);
                    }
                }
                TraceEvent::RaftApply { server, index, .. } => {
                    applied.insert(*server, *index);
                }
                TraceEvent::RaftRefused { server, .. } => {
                    applied.remove(server);
                }
                TraceEvent::RaftRecovered {
                    server,
                    applied: through,
                    ..
                } => {
                    let from = applied.get(server).copied().unwrap_or(0) + 1;
                    let (risen, set) = (
                        high.get(server).copied().unwrap_or(0),
                        exact.get(server).copied().unwrap_or(0),
                    );
                    let (first, last) = (from.max(set + 1), (*through).min(risen));
                    if risen > set && first <= last {
                        replays.push(LostFloorReplay {
                            server: *server,
                            at: record.at,
                            exact: set,
                            risen,
                            indices: (first, last),
                        });
                    }
                    if *through >= from {
                        applied.insert(*server, *through);
                    }
                }
                _ => {}
            }
        }
        (lowered, replays)
    }

    /// Every window between a completed snapshot install and the adoption that
    /// puts it in service (D-041), with the first crash that landed inside
    /// it: opened by an installed `RaftSnapshot`, closed by the server's
    /// `RaftAdopted`, `RaftRecovered` (a tree without adoption, or a restart's
    /// restatement) or `RaftRefused` (a damaged staging store). A restart's
    /// restatement opens and closes at one instant; those are left out. Seed 6325's
    /// situation is a window with a crash: on the trace it failed with, server 1
    /// installed index 129 at 5.7711 s and was crashed at 5.8120 s, inside the copy.
    #[must_use]
    pub fn adoption_windows(&self) -> Vec<AdoptionWindow> {
        let mut open: BTreeMap<u64, usize> = BTreeMap::new();
        let mut windows: Vec<AdoptionWindow> = Vec::new();
        for record in &self.records {
            match &record.event {
                TraceEvent::RaftSnapshot {
                    server,
                    taken: false,
                    ..
                } if !open.contains_key(server) => {
                    open.insert(*server, windows.len());
                    windows.push(AdoptionWindow {
                        server: *server,
                        installed: record.at,
                        closed: None,
                        crashed: None,
                    });
                }
                TraceEvent::RaftAdopted { server }
                | TraceEvent::RaftRecovered { server, .. }
                | TraceEvent::RaftRefused { server, .. } => {
                    if let Some(window) = open.remove(server) {
                        windows[window].closed = Some(record.at);
                    }
                }
                TraceEvent::NodeCrashed { node } => {
                    if let Some(&window) = open.get(&u64::from(node.get())) {
                        windows[window].crashed.get_or_insert(record.at);
                    }
                }
                _ => {}
            }
        }
        windows.retain(|w| w.crashed.is_some() || w.closed != Some(w.installed));
        windows
    }

    /// Seed 687's situation: every restart of a server that was refused because its
    /// engine opened and lost state ([`LOST_STATE`]), with no install replacing that
    /// store in between — no installed `RaftSnapshot`, `RaftAdopted` or
    /// `RaftRecovered` on it — as (server, refused, restarted). A refusal for a
    /// store damaged before the engine opened is not counted: that engine never
    /// ran, so there is nothing it could have flushed over the loss. On the trace
    /// seed 687 failed with this is (3, 7.9209 s, 13.5320 s), and the restart
    /// opened clean on the laundered store.
    #[must_use]
    pub fn restarts_after_lost_state_refusal(&self) -> Vec<(u64, Instant, Instant)> {
        let mut refused: BTreeMap<u64, Instant> = BTreeMap::new();
        let mut restarts = Vec::new();
        for record in &self.records {
            match &record.event {
                TraceEvent::RaftRefused { server, reason } if reason.starts_with(LOST_STATE) => {
                    refused.entry(*server).or_insert(record.at);
                }
                TraceEvent::RaftSnapshot {
                    server,
                    taken: false,
                    ..
                }
                | TraceEvent::RaftAdopted { server }
                | TraceEvent::RaftRecovered { server, .. } => {
                    refused.remove(server);
                }
                TraceEvent::NodeRestarted { node } => {
                    let server = u64::from(node.get());
                    if let Some(&at) = refused.get(&server) {
                        restarts.push((server, at, record.at));
                    }
                }
                _ => {}
            }
        }
        restarts
    }

    /// Every message one server sent another, decoded, with the range it is about
    /// and the index of its record: what the stream predicates read.
    ///
    /// It reads through [`messages_of`], which takes a one-group frame as one message
    /// of [`SINGLE_GROUP`] and a node's batch frame as the several messages it
    /// carries, each tagged with its range (D-072, D-076). It decoded a one-group
    /// frame *only* until PROPOSED D-086, which meant every fold built on it —
    /// [`Report::retakes_under_streams`] and [`Report::duplicate_chunk_loop`], the two
    /// `SharedSnapshotDir`'s catch is read from — answered **empty on every seed of
    /// the node cluster**, whatever the node did. That is not a wrong number; it is a
    /// fold that cannot report, and an assertion over it would have been green because
    /// nothing was read rather than because nothing was wrong.
    // PROPOSED(D-086): the stream folds read the node's batch frames, not one-group
    // frames alone.
    fn raft_messages(&self) -> Vec<SentMessage> {
        let mut sent = Vec::new();
        for (index, record) in self.records.iter().enumerate() {
            let TraceEvent::MessageSent {
                id,
                from,
                to,
                payload,
            } = &record.event
            else {
                continue;
            };
            let (Some(from), Some(to)) = (server_of(*from), server_of(*to)) else {
                continue;
            };
            for (range, message) in messages_of(payload) {
                sent.push(SentMessage {
                    id: *id,
                    record: index,
                    at: record.at,
                    from,
                    to,
                    range,
                    message,
                });
            }
        }
        sent
    }

    /// Every snapshot a server took: its `RaftSnapshot` with `taken` set, paired
    /// with the checkpoint its own take wrote on its node — the last
    /// `CheckpointWritten` of that node still unclaimed. A checkpoint is discarded
    /// unclaimed by its node's crash and by a `RaftTruncate` on its server, so a
    /// restart's or an install's restatement of the record's snapshot, which
    /// writes no checkpoint and follows its truncation (`retook_at_one_index`
    /// reads the same marker), can never claim the checkpoint of a take that did
    /// not finish. Such a restatement is not a take.
    ///
    /// The pairing does **not** require the two records to carry the same instant.
    /// It did until D-060, whose checkpoint format record
    /// (`format::write_checkpoint_record` in `snapshot::take_numbered`) put an
    /// awaited write between the engine's checkpoint and the `RaftSnapshot` traced
    /// once the take returns: the take's two records now sit two to six
    /// milliseconds apart, and the instant-equal pairing found nothing on any
    /// seed. The fold's time assumption is durability, not one instant — a
    /// checkpoint is claimed by the next take of its own node, and a crash or a
    /// truncation between the two discards it (D-047's table).
    #[must_use]
    pub fn snapshot_takes(&self) -> Vec<SnapshotTake> {
        snapshot_takes_of(&self.records)
    }

    /// The most registered reads any one replica held at once in this run, with the
    /// replica: the high-water mark `RaftReadsOutstanding` traces, which is the count
    /// `READS_OUTSTANDING` is held to (PROPOSED D-076). `None` on a run that
    /// registered no read.
    // PROPOSED(D-086): a replica's registered reads' high-water mark is traced.
    #[must_use]
    pub fn reads_outstanding_worst(&self) -> Option<(u64, u64, u64)> {
        self.records
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::RaftReadsOutstanding {
                    server,
                    range,
                    outstanding,
                } => Some((*outstanding, *server, *range)),
                _ => None,
            })
            .max()
            .map(|(outstanding, server, range)| (server, range, outstanding))
    }

    /// Every take at an index its server had already taken at, that landed under a
    /// live stream of a snapshot at that index to some follower. Live means the
    /// stream showed itself on both sides of the take: before it, the stream's
    /// opening to that follower (`RaftSnapshotStreams`) or a chunk at the index
    /// sent to it; after it, a chunk at the index sent to it — with no other stream
    /// opened to that follower in between, and no `Installed` answer from the
    /// follower at the index in between. A tree that traces no openings (before
    /// D-043) is read by its chunks alone. Whether the stream survived is
    /// `installed_after`: a re-take the follower still installs after was harmless
    /// to it, and one it never installs after is the scrambled stream of D-043. The
    /// re-take with no stream under it, the common and harmless kind, is not here.
    #[must_use]
    pub fn retakes_under_streams(&self) -> Vec<RetakeUnderStream> {
        let messages = self.raft_messages();
        // Keyed by (server, range, follower) throughout, not by (server, follower):
        // a node streams four ranges to one follower at once, and a stream of range 3
        // opening to server 2 says nothing about a take of range 5 (PROPOSED D-086).
        let openings: Vec<(usize, Instant, u64, u64, u64)> = self
            .records
            .iter()
            .enumerate()
            .filter_map(|(index, r)| match &r.event {
                TraceEvent::RaftSnapshotStreams {
                    server, range, to, ..
                } => Some((index, r.at, *server, *range, *to)),
                _ => None,
            })
            .collect();
        let takes = self.snapshot_takes();
        // Whoever was sent anything: the run may have more servers than this scenario's own.
        // D-166
        let followers: BTreeSet<u64> = messages.iter().map(|m| m.to).collect();
        let mut retakes = Vec::new();
        for (n, take) in takes.iter().enumerate() {
            let earlier: Vec<&SnapshotTake> = takes[..n]
                .iter()
                .filter(|t| {
                    t.server == take.server && t.range == take.range && t.index == take.index
                })
                .collect();
            if earlier.is_empty() {
                continue;
            }
            let same_dir = earlier.iter().any(|t| t.dir == take.dir);
            let chunk = |m: &SentMessage, follower: u64| {
                m.from == take.server
                    && m.to == follower
                    && m.range == take.range
                    && matches!(m.message, Message::InstallSnapshot { last_index, .. }
                        if last_index == take.index)
            };
            let installed = |m: &SentMessage, follower: u64| {
                m.from == follower
                    && m.to == take.server
                    && m.range == take.range
                    && matches!(m.message, Message::InstallSnapshotResponse {
                        last_index,
                        status: message::SnapshotStatus::Installed,
                        ..
                    } if last_index == take.index)
            };
            for &follower in followers.iter().filter(|&&f| f != take.server) {
                let Some(after) = messages
                    .iter()
                    .find(|m| m.record > take.record && chunk(m, follower))
                else {
                    continue;
                };
                // The stream's last sign of life before the take, as (record, time).
                let opened = openings
                    .iter()
                    .rev()
                    .find(|&&(record, _, server, range, to)| {
                        record < take.record
                            && server == take.server
                            && range == take.range
                            && to == follower
                    })
                    .map(|&(record, at, ..)| (record, at));
                let sent = messages
                    .iter()
                    .rev()
                    .find(|m| m.record < take.record && chunk(m, follower))
                    .map(|m| (m.record, m.at));
                let Some((since, before)) = opened.max(sent) else {
                    continue;
                };
                let reopened = openings.iter().any(|&(_, at, server, range, to)| {
                    server == take.server
                        && range == take.range
                        && to == follower
                        && before < at
                        && at <= after.at
                });
                let installed_between = messages
                    .iter()
                    .any(|m| m.record > since && m.record < after.record && installed(m, follower));
                if reopened || installed_between {
                    continue;
                }
                retakes.push(RetakeUnderStream {
                    leader: take.server,
                    range: take.range,
                    follower,
                    index: take.index,
                    same_dir,
                    before,
                    retook: take.at,
                    after: after.at,
                    installed_after: messages
                        .iter()
                        .any(|m| m.record > take.record && installed(m, follower)),
                });
            }
        }
        retakes
    }

    /// The leader in force at the last heal, as (server, term): the last to be
    /// elected at or before it that had not stepped down or crashed by then. Who
    /// led is a question of what the servers had decided by the heal, so an
    /// election or a step-down is read by its decision time (D-047).
    #[must_use]
    pub fn leader_at_last_heal(&self) -> Option<(u64, u64)> {
        let mut leader = None;
        // D-047: decided by the heal, folded in decision order; stable, so
        // ties keep record order. One server's leadership records keep their record
        // order under decision time, but two servers' need not: a leader elected
        // first can be traced after its successor, whose persist was shorter, and a
        // fold in record order would then end on the superseded one. A crash is
        // recorded as it happens.
        let mut decided: Vec<&TraceRecord> = self
            .records
            .iter()
            .filter(|r| r.decided <= self.last_heal)
            .collect();
        decided.sort_by_key(|record| record.decided);
        for record in decided {
            match &record.event {
                TraceEvent::RaftLeader { server, term, .. } => leader = Some((*server, *term)),
                TraceEvent::RaftTerm { server, role, .. }
                    if *role != "leader" && leader.is_some_and(|(s, _)| s == *server) =>
                {
                    leader = None;
                }
                TraceEvent::NodeCrashed { node }
                    if leader.is_some_and(|(s, _)| s == u64::from(node.get())) =>
                {
                    leader = None;
                }
                _ => {}
            }
        }
        leader
    }

    /// The followers the leader in force at the last heal could never count after
    /// it: each answered that leader's AppendEntries in its term at least once
    /// after the heal, never with success, and never answered a stream of it with
    /// `Installed`. Seed 5909's wedge had both followers here — on the trace it
    /// failed with, server 2 behind a scrambled stream and server 3 queued behind
    /// that stream — and a leader needs only one countable follower to commit.
    #[must_use]
    pub fn uncounted_after_heal(&self) -> BTreeSet<u64> {
        let Some((leader, term)) = self.leader_at_last_heal() else {
            return BTreeSet::new();
        };
        let mut answered: BTreeSet<u64> = BTreeSet::new();
        let mut counted: BTreeSet<u64> = BTreeSet::new();
        for m in self.raft_messages() {
            if m.at < self.last_heal || m.to != leader || m.message.term() != term {
                continue;
            }
            match m.message {
                Message::AppendEntriesResponse { success, .. } => {
                    answered.insert(m.from);
                    if success {
                        counted.insert(m.from);
                    }
                }
                Message::InstallSnapshotResponse {
                    status: message::SnapshotStatus::Installed,
                    ..
                } => {
                    counted.insert(m.from);
                }
                _ => {}
            }
        }
        answered.difference(&counted).copied().collect()
    }

    /// Every re-seed episode a leader ran (D-049): from the first rejection
    /// stamped store incarnation 0 — a refused server's (RAFT.md §3) — that a
    /// follower answered a leader with in its term, to that follower's `Installed`
    /// answer, or to the end of the leader's tenure when the install did not come
    /// first: its step-down, its crash, or its election in a later term. A
    /// completed episode is followed on through the adoption, to the follower's
    /// first AppendEntries response of the term from the store the install built,
    /// or to the tenure's end if that comes first. Messages are read in the order
    /// they were delivered to the leader, at their delivery.
    ///
    /// Re-seed progress is what the leader's code counts, reconstructed from the
    /// trace ([`StreamProgress`]): an acknowledgement of the stream the leader has
    /// open to the follower that takes it past the furthest point any
    /// acknowledgement had taken that stream, and the `Installed` answer; a stream
    /// opened afresh (`RaftSnapshotStreams`) starts its own count, and a stream the
    /// receiver asked to start over a third time is given up. A delivery's time
    /// stands for the moment the leader's core sees it: a rejection is stepped as
    /// it arrives, and an acknowledgement is taken at the leader's next tick, the
    /// tick whose check can read it, so attributing both to the window their
    /// delivery falls in is what the check does, up to the time the message waits
    /// to be processed.
    ///
    /// Each measure is scored against three ways of counting the refused follower
    /// for check quorum, as if the leader's other follower had been away for the
    /// whole of it: the leader as built, which counts its rejections; the correct
    /// leader, which counts a rejection only in a window with re-seed progress; and
    /// a leader counting nothing from it. For each, the share of
    /// [`EPISODE_PHASES`] evenly spaced placements of the leader's check-quorum
    /// windows in which some window lying wholly inside the stretch would have
    /// found nothing to count — the chance the leader would have stepped down in
    /// it, since where its windows fall is its own ticks' business. Windows are the
    /// minimum election timeout by the leader's clock. No placement counts the
    /// follower's answers from its new store, since the stretch through adoption
    /// ends at the first. Beside those, the stretches the three differ on, in
    /// windows: the episode's length, the wait for the first progress, the longest
    /// gap between two progress marks; and one that is the run's rather than a
    /// rule's, the longest stretch in which no other server answered the leader
    /// from a store, the refused follower being its only contact.
    #[must_use]
    pub fn reseed_episodes(&self) -> Vec<ReseedEpisode> {
        struct Open {
            leader: u64,
            follower: u64,
            term: u64,
            start: Instant,
            rejections: Vec<Instant>,
            progress: Vec<Instant>,
            last_other: Instant,
            only_contact: Duration,
            installed: Option<Instant>,
        }
        let rate = |leader: u64| -> f64 {
            let ppm = self.schedule.drifts[usize::try_from(leader - 1).expect("a server")];
            1.0 + ppm as f64 / 1_000_000.0
        };
        let score = |episode: &Open, end: Instant, completed: bool| -> ReseedEpisode {
            let leader = episode.leader;
            let windows = |d: Duration| d.as_secs_f64() * rate(leader) / ELECTION_MIN.as_secs_f64();
            let window = ELECTION_MIN.div_f64(rate(leader));
            let within = |at: &[Instant], from: Instant, to: Instant| {
                let first = at.partition_point(|&t| t < from);
                at.get(first).is_some_and(|&t| t < to)
            };
            let deposed = |until: Instant, counts: &dyn Fn(bool, bool) -> bool| -> f64 {
                let mut deposed = 0u32;
                for phase in 0..EPISODE_PHASES {
                    let offset = window.mul_f64(f64::from(phase) / f64::from(EPISODE_PHASES));
                    let mut check = episode.start + offset + window;
                    while check <= until {
                        let from = check - window;
                        let rejected = within(&episode.rejections, from, check);
                        let progressed = within(&episode.progress, from, check);
                        if !counts(rejected, progressed) {
                            deposed += 1;
                            break;
                        }
                        check += window;
                    }
                }
                f64::from(deposed) / f64::from(EPISODE_PHASES)
            };
            let installed = episode.installed.unwrap_or(end);
            let stream = |counts: &dyn Fn(bool, bool) -> bool| deposed(installed, counts);
            let through = |counts: &dyn Fn(bool, bool) -> bool| deposed(end, counts);
            let as_built = |rejected: bool, _: bool| rejected;
            let correct = |rejected: bool, progressed: bool| rejected && progressed;
            let nothing = |_: bool, _: bool| false;
            let before_install: Vec<Instant> = episode
                .progress
                .iter()
                .copied()
                .filter(|&t| t <= installed)
                .collect();
            ReseedEpisode {
                leader,
                term: episode.term,
                follower: episode.follower,
                start: episode.start,
                end: installed,
                completed: episode.installed.is_some(),
                answered_from_store: completed,
                through_adoption_end: end,
                length_windows: windows(installed.duration_since(episode.start)),
                adoption_windows: windows(end.duration_since(installed)),
                before_stream_windows: windows(
                    before_install
                        .first()
                        .copied()
                        .unwrap_or(installed)
                        .duration_since(episode.start),
                ),
                progress_gap_windows: windows(
                    before_install
                        .windows(2)
                        .map(|pair| pair[1].duration_since(pair[0]))
                        .max()
                        .unwrap_or(Duration::ZERO),
                ),
                only_contact_windows: windows(
                    episode
                        .only_contact
                        .max(installed.duration_since(episode.last_other)),
                ),
                deposed_as_built: stream(&as_built),
                deposed_correct: stream(&correct),
                deposed_counting_nothing: stream(&nothing),
                deposed_as_built_through_adoption: through(&as_built),
                deposed_correct_through_adoption: through(&correct),
                deposed_counting_nothing_through_adoption: through(&nothing),
            }
        };
        let mut progress = StreamProgress::default();
        let mut tenures: BTreeMap<u64, u64> = BTreeMap::new();
        let mut open: BTreeMap<(u64, u64), Open> = BTreeMap::new();
        let mut sent: BTreeMap<ananke_env::MessageId, (u64, u64, Message)> = BTreeMap::new();
        let mut episodes = Vec::new();
        for record in &self.records {
            let at = record.at;
            let ended = match &record.event {
                TraceEvent::RaftLeader { server, term, .. } => {
                    tenures.insert(*server, *term).map(|_| *server)
                }
                TraceEvent::RaftTerm { server, role, .. } if *role != "leader" => {
                    tenures.remove(server).map(|_| *server)
                }
                TraceEvent::NodeCrashed { node } => {
                    let server = u64::from(node.get());
                    progress.crashed(server);
                    tenures.remove(&server).map(|_| server)
                }
                TraceEvent::RaftSnapshotStreams { server, to, .. } => {
                    progress.opened(*server, *to);
                    None
                }
                TraceEvent::MessageSent {
                    id,
                    from,
                    to,
                    payload,
                } => {
                    if let (Some(from), Some(to), Ok(frame)) = (
                        server_of(*from),
                        server_of(*to),
                        Frame::decode(payload.clone()),
                    ) {
                        progress.sent(from, to, &frame.message);
                        sent.insert(*id, (from, to, frame.message));
                    }
                    None
                }
                _ => None,
            };
            if let Some(leader) = ended {
                let keys: Vec<(u64, u64)> =
                    open.keys().filter(|(l, _)| *l == leader).copied().collect();
                for key in keys {
                    let episode = open.remove(&key).expect("an open episode");
                    episodes.push(score(&episode, at, false));
                }
                continue;
            }
            let TraceEvent::MessageDelivered { id, .. } = &record.event else {
                continue;
            };
            let Some((from, to, message)) = sent.get(id) else {
                continue;
            };
            let (from, to) = (*from, *to);
            if progress.delivered(from, to, message)
                && let Some(episode) = open.get_mut(&(to, from))
            {
                episode.progress.push(at);
                if matches!(
                    message,
                    Message::InstallSnapshotResponse {
                        status: message::SnapshotStatus::Installed,
                        ..
                    }
                ) && episode.installed.is_none()
                {
                    episode.installed = Some(at);
                }
            }
            let Some(&term) = tenures.get(&to) else {
                continue;
            };
            let Message::AppendEntriesResponse {
                term: answered,
                success,
                refused,
                ..
            } = message
            else {
                continue;
            };
            if *answered != term {
                continue;
            }
            // The refused mark, not incarnation 0: the same set of answers on this
            // one-group sweep, where a refused server has no store, and the reading
            // that carries to a node whose re-seed builds one.
            // PROPOSED(D-087): D-049's rule keyed on a refused mark the answer carries.
            if !*success && *refused {
                open.entry((to, from))
                    .or_insert(Open {
                        leader: to,
                        follower: from,
                        term,
                        start: at,
                        rejections: Vec::new(),
                        progress: Vec::new(),
                        last_other: at,
                        only_contact: Duration::ZERO,
                        installed: None,
                    })
                    .rejections
                    .push(at);
                continue;
            }
            if let Some(episode) = open.get(&(to, from))
                && episode.installed.is_some()
            {
                let episode = open.remove(&(to, from)).expect("an open episode");
                episodes.push(score(&episode, at, true));
                continue;
            }
            for ((leader, follower), episode) in &mut open {
                if *leader == to && *follower != from && episode.installed.is_none() {
                    episode.only_contact = episode
                        .only_contact
                        .max(at.duration_since(episode.last_other));
                    episode.last_other = at;
                }
            }
        }
        episodes
    }

    /// A leader's stale progress for a refused `follower` (D-042's
    /// hazard): the first refusal of the follower after which the leader it last
    /// answered with success, in that answer's term, sent it at least one
    /// AppendEntries and every one at or above the match index that answer
    /// acknowledged, while the follower rejected at least one and accepted none,
    /// the leader never reset its progress and the follower was never re-seeded.
    /// The leader as built (`IgnoreIncarnation`) leaves exactly that; the correct
    /// leader resets at the follower's first answer after the refusal.
    #[must_use]
    pub fn stale_progress(&self, follower: u64) -> Option<StaleProgress> {
        let messages = self.raft_messages();
        for (index, record) in self.records.iter().enumerate() {
            if !matches!(&record.event, TraceEvent::RaftRefused { server, .. } if *server == follower)
            {
                continue;
            }
            let Some((leader, term, matched)) = messages
                .iter()
                .rev()
                .filter(|m| m.record < index && m.from == follower)
                .find_map(|m| match m.message {
                    Message::AppendEntriesResponse {
                        term,
                        success: true,
                        match_index,
                        ..
                    } => Some((m.to, term, match_index)),
                    _ => None,
                })
            else {
                continue;
            };
            let forgotten = self.records[index..].iter().any(|r| match &r.event {
                TraceEvent::RaftProgressReset {
                    server,
                    follower: f,
                    ..
                } => *server == leader && *f == follower,
                TraceEvent::RaftReseeded { server, .. } => *server == follower,
                _ => false,
            });
            if forgotten {
                continue;
            }
            let (mut probes, mut rejections, mut below, mut accepted) = (0, 0, false, false);
            for m in messages.iter().filter(|m| m.record > index) {
                match m.message {
                    Message::AppendEntries {
                        term: t,
                        prev_index,
                        ..
                    } if m.from == leader && m.to == follower && t == term => {
                        probes += 1;
                        below |= prev_index < matched;
                    }
                    Message::AppendEntriesResponse {
                        term: t, success, ..
                    } if m.from == follower && m.to == leader && t == term => {
                        if success {
                            accepted = true;
                        } else {
                            rejections += 1;
                        }
                    }
                    _ => {}
                }
            }
            if probes > 0 && rejections > 0 && !below && !accepted {
                return Some(StaleProgress {
                    leader,
                    term,
                    matched,
                    refused: record.at,
                    probes,
                    rejections,
                });
            }
        }
        None
    }

    /// D-042's fix at work on `follower`: its first refusal, then the
    /// first progress reset of it by a leader after that, then its first re-seed
    /// after the reset, as their times.
    #[must_use]
    pub fn refusal_reset_reseed(&self, follower: u64) -> Option<(Instant, Instant, Instant)> {
        let at = |from: Instant, f: &dyn Fn(&TraceEvent) -> bool| {
            self.records
                .iter()
                .find(|r| r.at >= from && f(&r.event))
                .map(|r| r.at)
        };
        let refused = at(
            Instant::ZERO,
            &|e| matches!(e, TraceEvent::RaftRefused { server, .. } if *server == follower),
        )?;
        let reset = at(
            refused,
            &|e| matches!(e, TraceEvent::RaftProgressReset { follower: f, .. } if *f == follower),
        )?;
        let reseeded = at(
            reset,
            &|e| matches!(e, TraceEvent::RaftReseeded { server, .. } if *server == follower),
        )?;
        Some((refused, reset, reseeded))
    }

    /// The duplicate-file loop of a stream under one identity (D-043's
    /// Decision): how many deliveries to `follower`, after `since`, of a chunk of
    /// `range` at offset 0 from `leader` the follower answered — its next answer to
    /// the leader — with `More` naming a different file. That is a file the receiver
    /// had already assembled under the stream's identity, so it points the sender
    /// back at the file before, whose acknowledgement sends the same chunk again,
    /// and every `More` keeps the stream from timing out.
    ///
    /// `range` is the stream's, and both halves are filtered by it: a node feeds four
    /// ranges to one follower at once, and a `More` of range 3 says nothing about the
    /// chunk of range 5 that was delivered just before it. The answer side reads
    /// through [`messages_of`] for the same reason `Report::raft_messages` does —
    /// `Frame::decode` alone sees none of a node's frames (PROPOSED D-086).
    #[must_use]
    pub fn duplicate_chunk_loop(
        &self,
        leader: u64,
        range: u64,
        follower: u64,
        since: Instant,
    ) -> usize {
        let chunks: BTreeMap<ananke_env::MessageId, Bytes> = self
            .raft_messages()
            .into_iter()
            .filter_map(|m| match m.message {
                Message::InstallSnapshot {
                    file, offset: 0, ..
                } if m.from == leader && m.to == follower && m.range == range => Some((m.id, file)),
                _ => None,
            })
            .collect();
        let mut pending: Option<&Bytes> = None;
        let mut looped = 0;
        for record in self.records.iter().filter(|r| r.at > since) {
            match &record.event {
                TraceEvent::MessageDelivered { id, .. } if chunks.contains_key(id) => {
                    pending = chunks.get(id);
                }
                TraceEvent::MessageSent {
                    from, to, payload, ..
                } if server_of(*from) == Some(follower) && server_of(*to) == Some(leader) => {
                    if let Some(file) = pending
                        && messages_of(payload).into_iter().any(|(of, message)| {
                            of == range
                                && matches!(
                                    message,
                                    Message::InstallSnapshotResponse {
                                        file: ref answered,
                                        status: message::SnapshotStatus::More,
                                        ..
                                    } if answered != file
                                )
                        })
                    {
                        looped += 1;
                    }
                    pending = None;
                }
                _ => {}
            }
        }
        looped
    }
}

/// A term rise that straddles the start of its server's isolation
/// ([`Report::isolation_term_straddles`]).
// D-047: every trace record carries its decision time and its durability time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TermStraddle {
    /// The isolated server.
    pub server: u64,
    /// When the isolation began.
    pub from: Instant,
    /// When it healed.
    pub until: Instant,
    /// The server's term on its term record before the rise.
    pub before: u64,
    /// The term it rose to.
    pub term: u64,
    /// The role the rise put it in: `follower` for a term adopted from a message,
    /// `candidate` for a campaign.
    pub role: &'static str,
    /// When the step that raised it was taken: before `from`.
    pub decided: Instant,
    /// When the rise was traced, once durable: in `[from, until]`.
    pub at: Instant,
    /// Messages from a server delivered to it in `(from, until]`.
    pub deliveries: usize,
    /// The messages from a server delivered to it at `decided`, as (sender, kind,
    /// term): what the step that raised the term can have taken.
    pub causes: Vec<(u64, &'static str, u64)>,
}

/// A change of an isolated server's term decided inside the isolation from a
/// message received before it ([`Report::isolation_received_straddles`]).
// PROPOSED(D-050): a term's record carries when the message its step took was
// received.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReceivedStraddle {
    /// The isolated server.
    pub server: u64,
    /// When the isolation began.
    pub from: Instant,
    /// When it healed.
    pub until: Instant,
    /// The server's term on its term record before the change.
    pub before: u64,
    /// The term it changed to.
    pub term: u64,
    /// The role the change put it in.
    pub role: &'static str,
    /// When the server received the message the step took: at or before `from`.
    pub received: Instant,
    /// When the step was taken: in `(from, until]`.
    pub decided: Instant,
    /// When the change was traced, once durable.
    pub at: Instant,
    /// Messages from a server delivered to it in `(from, until]`.
    pub deliveries: usize,
    /// The messages from a server delivered to it at `received`, as (sender, kind,
    /// term): what the step can have taken.
    pub causes: Vec<(u64, &'static str, u64)>,
}

/// An installed snapshot below the floor a server's snapshots had reached
/// ([`Report::floor_lowering_installs`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FloorLowering {
    /// The server.
    pub server: u64,
    /// When it installed.
    pub at: Instant,
    /// The installed snapshot's last index: the exact floor from here.
    pub last_index: u64,
    /// The highest snapshot index it had before: the floor that only rose.
    pub floor: u64,
}

/// A restatement that replays applied indices between the exact floor and the
/// risen one ([`Report::recoveries_under_a_lost_floor`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LostFloorReplay {
    /// The server.
    pub server: u64,
    /// The restatement's time.
    pub at: Instant,
    /// The floor as the last install set it.
    pub exact: u64,
    /// The floor as it only rose.
    pub risen: u64,
    /// The first and last replayed index inside `(exact, risen]`.
    pub indices: (u64, u64),
}

/// A completed install and its adoption ([`Report::adoption_windows`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdoptionWindow {
    /// The server.
    pub server: u64,
    /// When the install completed.
    pub installed: Instant,
    /// When the window closed, if it did before the run ended.
    pub closed: Option<Instant>,
    /// The first crash of the server inside the window, if one landed there.
    pub crashed: Option<Instant>,
}

/// One message between servers, decoded ([`Report::raft_messages`]).
struct SentMessage {
    id: ananke_env::MessageId,
    record: usize,
    at: Instant,
    from: u64,
    to: u64,
    /// The range the message is about: [`SINGLE_GROUP`] on a one-group frame, and the
    /// batch frame's own tag on the node (PROPOSED D-086).
    range: u64,
    message: Message,
}

/// Every snapshot a server took on `records`: [`Report::snapshot_takes`], for a scenario
/// whose report is not this one's. A restatement says `taken: true` where its record does
/// and takes nothing, so a reader asking whether a take happened reads this and not the
/// event's flag.
// PROPOSED(D-118): the restatement restates each record's `taken`.
#[must_use]
pub fn snapshot_takes_of(records: &[TraceRecord]) -> Vec<SnapshotTake> {
    let mut written: BTreeMap<u64, (Instant, PathBuf)> = BTreeMap::new();
    let mut takes = Vec::new();
    for (index, record) in records.iter().enumerate() {
        match &record.event {
            TraceEvent::CheckpointWritten { dir, .. } => {
                if let Some(node) = record.node {
                    written.insert(u64::from(node.get()), (record.at, dir.clone()));
                }
            }
            TraceEvent::RaftTruncate { server, .. } => {
                written.remove(server);
            }
            TraceEvent::RaftSnapshot {
                server,
                range,
                last_index,
                taken: true,
                ..
            } => {
                if let Some((at, dir)) = written.remove(server) {
                    takes.push(SnapshotTake {
                        server: *server,
                        // The take's range, from its own record. Pairing the
                        // checkpoint with the node's next `RaftSnapshot` stays
                        // sound on a node of four ranges because a take is the
                        // `apply` task's and that task runs one job at a time
                        // (Q14, D-083), so two ranges' takes cannot interleave
                        // on one node. What is *not* sound without this field is
                        // asking whether a server took at an index it had taken
                        // at before: four ranges cross the threshold at about one
                        // index (PROPOSED D-086).
                        range: *range,
                        index: *last_index,
                        dir,
                        at,
                        record: index,
                    });
                }
            }
            TraceEvent::NodeCrashed { node } => {
                written.remove(&u64::from(node.get()));
            }
            _ => {}
        }
    }
    takes
}

/// One snapshot taken ([`Report::snapshot_takes`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotTake {
    /// The server.
    pub server: u64,
    /// The range the snapshot is of.
    ///
    /// A server of one group takes one range's snapshots and `(server, index)` names
    /// a take uniquely there. A node takes four ranges' — and four ranges whose
    /// clients write at about one rate cross `snapshot_threshold` at about one index,
    /// so `(server, index)` names two different snapshots of two different ranges over
    /// and over. Every fold that asks "did this server take at an index it had already
    /// taken at" — `SharedSnapshotDir`'s whole symptom — keys on `(server, range,
    /// index)` because of this (PROPOSED D-086).
    // PROPOSED(D-086): a take is a range's, and two ranges take at one index.
    pub range: u64,
    /// The snapshot's last index.
    pub index: u64,
    /// The checkpoint directory it wrote.
    pub dir: PathBuf,
    /// When.
    pub at: Instant,
    /// The index of its `RaftSnapshot` record in [`Report::records`].
    pub record: usize,
}

/// A re-take under a live stream ([`Report::retakes_under_streams`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetakeUnderStream {
    /// The server that took, and was streaming.
    pub leader: u64,
    /// The range taken again, whose stream it was.
    // PROPOSED(D-086): a take is a range's, and two ranges take at one index.
    pub range: u64,
    /// The follower the stream fed.
    pub follower: u64,
    /// The index taken again.
    pub index: u64,
    /// Whether the take wrote a directory an earlier take at the index had
    /// written: the shared directory of `SharedSnapshotDir`, rewritten under the
    /// stream reading it.
    pub same_dir: bool,
    /// The stream's last sign of life before the take: its opening, or a chunk
    /// at the index sent to the follower.
    pub before: Instant,
    /// The take.
    pub retook: Instant,
    /// The stream's first chunk sent after it.
    pub after: Instant,
    /// Whether the follower ever answered `Installed` at the index after the take.
    pub installed_after: bool,
}

/// How many placements of a leader's check-quorum windows
/// [`Report::reseed_episodes`] tries on each episode.
pub const EPISODE_PHASES: u32 = 20;

/// The re-seed progress a leader's code counts (D-049), reconstructed from the
/// trace for [`Report::reseed_episodes`]: per leader and follower, the stream the
/// leader's `snapshot` task has open, the furthest point any acknowledgement took
/// it, and how many times its receiver asked to start over.
///
/// A stream opens at `RaftSnapshotStreams` and ends at its `Installed` answer, at
/// the third ask to start over, or with its leader's crash. An acknowledgement is
/// the stream's when it names the snapshot the leader's chunks to that follower
/// last named. Its position is the file it names and the offset in it, a file
/// counting as done once the offset reaches the size the leader's chunks gave it;
/// files order by name, as the checkpoint's directory listing orders them for the
/// leader's `Sender`. One thing the code does is left out: a stream given up
/// after eight resends with nothing acknowledged is not closed here, and an
/// acknowledgement arriving after that and before a new stream opens would be
/// counted — the receiver acknowledges only chunks, and none has been sent to it
/// for the four hundred milliseconds of resends.
#[derive(Debug, Default)]
pub struct StreamProgress {
    /// (leader, follower) → the stream open: the furthest position and the asks
    /// to start over.
    streams: BTreeMap<(u64, u64), ((Bytes, u64), u32)>,
    /// (leader, follower) → the snapshot the leader's last chunk to it named.
    identity: BTreeMap<(u64, u64), (u64, u64)>,
    /// (leader, follower, last index, last term, file) → its size.
    sizes: BTreeMap<(u64, u64, u64, u64, Bytes), u64>,
}

impl StreamProgress {
    /// `leader` opened a stream to `follower`: it starts from its first byte.
    pub fn opened(&mut self, leader: u64, follower: u64) {
        self.streams
            .insert((leader, follower), ((Bytes::new(), 0), 0));
    }

    /// `server` crashed: its streams are gone.
    pub fn crashed(&mut self, server: u64) {
        self.streams.retain(|(leader, _), _| *leader != server);
    }

    /// `from` sent `message` to `to`: a chunk names its snapshot and its file's size.
    pub fn sent(&mut self, from: u64, to: u64, message: &Message) {
        if let Message::InstallSnapshot {
            last_index,
            last_term,
            file,
            total,
            ..
        } = message
        {
            self.identity.insert((from, to), (*last_index, *last_term));
            self.sizes
                .insert((from, to, *last_index, *last_term, file.clone()), *total);
        }
    }

    /// `message` from `from` was delivered to `to`: whether it is re-seed progress
    /// the leader `to` counts.
    pub fn delivered(&mut self, from: u64, to: u64, message: &Message) -> bool {
        let Message::InstallSnapshotResponse {
            last_index,
            last_term,
            file,
            offset,
            status,
            ..
        } = message
        else {
            return false;
        };
        if self.identity.get(&(to, from)) != Some(&(*last_index, *last_term)) {
            return false;
        }
        let Some((furthest, restarts)) = self.streams.get_mut(&(to, from)) else {
            return false;
        };
        match status {
            message::SnapshotStatus::Installed => {
                self.streams.remove(&(to, from));
                true
            }
            message::SnapshotStatus::Restart => {
                *restarts += 1;
                if *restarts > 2 {
                    self.streams.remove(&(to, from));
                }
                false
            }
            // A cap-wait, which the one-group receiver never sends: it has no cap
            // (RAFT.md:214-218). If one arrived it would be the opposite of progress —
            // nothing was staged and the stream stands exactly where it stood — and it
            // is not a restart either, so it is neither counted nor credited.
            // PROPOSED(D-090): a cap-wait is not progress and is not a start-over.
            message::SnapshotStatus::Waiting => false,
            // The overlap rule's refusal: the stream ends there, and nothing it covered
            // is progress.
            // D-110: the overlap rule's refusal ends the stream.
            message::SnapshotStatus::Overlaps => {
                self.streams.remove(&(to, from));
                false
            }
            message::SnapshotStatus::More => {
                let done = self
                    .sizes
                    .get(&(to, from, *last_index, *last_term, file.clone()))
                    .is_some_and(|&size| *offset >= size);
                let position = (file.clone(), if done { u64::MAX } else { *offset });
                if !file.is_empty() && position > *furthest {
                    *furthest = position;
                    true
                } else {
                    false
                }
            }
        }
    }
}

/// One re-seed episode a leader ran ([`Report::reseed_episodes`], D-049). The
/// stretches are in check-quorum windows of the leader's clock; the shares are of
/// [`EPISODE_PHASES`] placements of those windows.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ReseedEpisode {
    /// The leader.
    pub leader: u64,
    /// Its term.
    pub term: u64,
    /// The refused follower.
    pub follower: u64,
    /// The first refused rejection delivered to the leader in the tenure.
    pub start: Instant,
    /// The follower's `Installed` answer, or the tenure's end.
    pub end: Instant,
    /// Whether the install's answer ended it.
    pub completed: bool,
    /// Whether the follower then answered the leader from its new store in the
    /// tenure.
    pub answered_from_store: bool,
    /// That answer, or the tenure's end; `end` for an episode that did not complete.
    pub through_adoption_end: Instant,
    /// From the first refused rejection to `end`.
    pub length_windows: f64,
    /// From `end` to `through_adoption_end`: the verification's answer to the
    /// adoption's first answer.
    pub adoption_windows: f64,
    /// From the first refused rejection to the stream's first progress, or to
    /// `end` when none came.
    pub before_stream_windows: f64,
    /// The longest gap between two consecutive progress marks up to `end`.
    pub progress_gap_windows: f64,
    /// The longest stretch up to `end` in which no other server answered the
    /// leader from a store.
    pub only_contact_windows: f64,
    /// Up to `end`: the share of placements in which a leader counting the refused
    /// follower's rejections, as built, would have found a window with nothing to
    /// count.
    pub deposed_as_built: f64,
    /// The same for the correct leader, which counts a rejection only beside
    /// re-seed progress in its window.
    pub deposed_correct: f64,
    /// The same for a leader counting nothing from a refused follower.
    pub deposed_counting_nothing: f64,
    /// The three shares again, up to `through_adoption_end`.
    pub deposed_as_built_through_adoption: f64,
    /// See [`ReseedEpisode::deposed_as_built_through_adoption`].
    pub deposed_correct_through_adoption: f64,
    /// See [`ReseedEpisode::deposed_as_built_through_adoption`].
    pub deposed_counting_nothing_through_adoption: f64,
}

/// A leader's stale progress for a refused follower ([`Report::stale_progress`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StaleProgress {
    /// The leader.
    pub leader: u64,
    /// Its term.
    pub term: u64,
    /// The match index the follower last acknowledged to it before the refusal.
    pub matched: u64,
    /// The refusal.
    pub refused: Instant,
    /// The leader's AppendEntries to the follower after the refusal, all at or
    /// above `matched`.
    pub probes: usize,
    /// The follower's rejections of them.
    pub rejections: usize,
}

/// The simulator configuration for `seed` and `schedule`.
#[must_use]
pub fn config(seed: u64, schedule: &Schedule) -> SimConfig {
    let mut config = faults_config(seed, 0.02);
    config.run_length_hint = SimConfig::run_length_hint_for(
        u32::try_from(SERVERS + CLIENTS).expect("small"),
        schedule.total(),
    );
    config
}

/// The network, clocks and disk this sweep runs under, with `bitrot` as the disk's rate of
/// rot: what `sim/shard.rs` runs under too. The run-length hint is each caller's own.
pub(crate) fn faults_config(seed: u64, bitrot: f64) -> SimConfig {
    let mut config = SimConfig::new(seed);
    config.net.p_drop = 0.05;
    config.net.p_duplicate = 0.05;
    config.net.delay_min = Duration::from_millis(1);
    config.net.delay_max = Duration::from_millis(10);
    config.clock.max_skew = Duration::from_millis(50);
    config.clock.max_drift_ppm = 500;
    config.fs.p_durable = 1.0;
    config.fs.p_bitrot = bitrot;
    config.fs.latency_min = Duration::from_micros(100);
    config.fs.latency_max = Duration::from_millis(2);
    config
}

/// The simulator's configuration for `cluster`'s run of `seed`.
///
/// The raft sweep's drops, duplicates, delays, clock skew and disk latencies
/// whichever cluster runs; what differs is the bit rot, and [`Cluster::bitrot`]
/// says why.
// PROPOSED(D-082): the arms are shared and the node is a second cluster of them.
#[must_use]
pub fn config_on(cluster: Cluster, seed: u64, schedule: &Schedule) -> SimConfig {
    let mut config = config(seed, schedule);
    config.fs.p_bitrot = cluster.bitrot();
    config
}

/// The server configuration for `id` under `variants`: the set of known bugs
/// this server carries, which a single [`Variant`](ananke_raft::core::Variant)
/// converts into (D-045).
// D-045: a variant is a set.
#[must_use]
pub fn node_config(id: u64, variants: impl Into<Variants>) -> NodeConfig {
    let variants = variants.into();
    let mut engine = EngineConfig::new(PathBuf::from(DIR));
    engine.memtable_bytes = 16 * 1024;
    engine.segment_bytes = 16 * 1024;
    engine.background_compaction = true;
    NodeConfig {
        id: ServerId(id),
        listen: server_addr(id),
        servers: (1..=SERVERS)
            .map(|s| (ServerId(s), server_addr(s)))
            .collect(),
        initial_voters: (1..=SERVERS).map(ServerId).collect(),
        // The default batch size: a follower behind by up to `max_batch` entries
        // is caught up in one message, so under client-paced traffic a new
        // leader's own no-op rides with the older entries it re-sends and the
        // Figure 8 window never opens. [`Fault::FigureEight`] opens it
        // deliberately: a burst leaves a restarted leader re-sending a backlog of
        // more entries than one message carries, and the window is every
        // acknowledgement below its no-op (D-031, issue #22). D-026's sweep ran
        // one entry per message instead, so the window opened on ordinary
        // catch-ups and the batched paths went unexercised.
        //
        // A small snapshot threshold, so leaders compact routinely and a follower
        // partitioned away for under a second falls behind by more than it —
        // the clients write a couple of dozen entries a second — and lands in
        // the snapshot path on real schedules; a chunk small enough that an
        // install takes many chunks, so resumption under drops actually happens
        // (RAFT.md §1, stage E).
        raft: RaftConfig {
            variants,
            tick_nanos: u64::try_from(TICK.as_nanos()).expect("small"),
            drift_bound_ppm: DRIFT_BOUND_PPM,
            snapshot_threshold: SNAPSHOT_THRESHOLD,
            snapshot_chunk: 4096,
            ..RaftConfig::default()
        },
        engine,
        inbox_capacity: 128,
    }
}

/// One node of the node cluster, configured as this scenario needs it: the raft
/// sweep's tick, drift bound and clocks over [`crate::ranges`]'s four ranges.
///
/// `snapshot_threshold` is the caller's, because two scenarios run this node and
/// stand on opposite sides of the snapshot path. The raft-arms sweep passes
/// [`NODE_SNAPSHOT_THRESHOLD`], the one-group sweep's 12, so that every seed reaches
/// the path — the takes, the records and the streams §10's four stream variants are
/// measured on (PROPOSED D-086). `sim/quorum.rs` passes its own
/// [`crate::quorum::NODE_SNAPSHOT_THRESHOLD`], `1 << 30`, so that no leader there compacts of
/// itself: ranges 0 and 1 of its refused node are filled from the log, as PROPOSED D-085 and
/// D-087 measured them, and the only streams are the ones that the placeholders of the node's
/// user ranges ask for (D-225). That scenario asserts both, and the stream
/// path is this sweep's to measure (D-082, D-086).
///
/// The disk does not rot on this cluster ([`Cluster::bitrot`]), which is the other
/// parameter that is not the raft sweep's; its reason is with the figure.
///
/// The node carries three sets of known bugs: `variants` for its cores, `node` for
/// itself and `range_variants` for the range layer (Q37).
// PROPOSED(D-082): the arms are shared and the node is a second cluster of them.
// PROPOSED(D-086): the threshold is the scenario's own — the sweep that reaches the
// path passes 12, and a scenario whose rates were measured without it keeps `1 << 30`.
// D-105: the range layer's variants carried beside the node's.
#[must_use]
pub fn node_server_config(
    id: u64,
    variants: impl Into<Variants>,
    node: NodeVariants,
    range_variants: RangeVariants,
    snapshot_threshold: u64,
) -> ServerConfig {
    let mut engine = EngineConfig::new(PathBuf::from(DIR));
    engine.memtable_bytes = 16 * 1024;
    engine.segment_bytes = 16 * 1024;
    engine.background_compaction = true;
    ServerConfig {
        id: ServerId(id),
        listen: server_addr(id),
        servers: (1..=SERVERS)
            .map(|s| (ServerId(s), server_addr(s)))
            .collect(),
        ranges: crate::ranges::ranges(),
        bootstrap: (1..=SERVERS).map(ServerId).collect(),
        raft: RaftConfig {
            variants: variants.into(),
            tick_nanos: u64::try_from(TICK.as_nanos()).expect("small"),
            drift_bound_ppm: DRIFT_BOUND_PPM,
            snapshot_threshold,
            ..RaftConfig::default()
        },
        engine,
        inbox_bytes: crate::ranges::INBOX_BYTES,
        snapshot_cap: crate::ranges::SNAPSHOT_CAP,
        id_block: crate::ranges::ID_BLOCK,
        refill_at: crate::ranges::REFILL_AT,
        node,
        range_variants,
    }
}

/// The leader in force: the server of the latest `RaftLeader` event, or server 1.
///
/// Read back over the trace's tail in windows rather than over a copy of the whole
/// trace (D-046): a fault round asks this of a trace that only grows, and
/// the answer is almost always within the last few hundred records. A window that
/// holds no `RaftLeader` doubles until the trace is exhausted, so the answer is the
/// whole trace's either way.
pub(crate) fn leader_now(sim: &Sim) -> u64 {
    leader_of_range(sim, SINGLE_GROUP)
}

/// The server leading the most of `cluster`'s ranges, ties to the lowest id.
///
/// What an arm means by "the leader" when it is about a *node* and not a range:
/// the lease trial cuts one node off and wants the one whose leases are worth
/// cutting off. On one group the cluster has one range and this is exactly
/// [`leader_now`].
// PROPOSED(D-082): "the leader" of a node of four ranges is the one leading most.
pub(crate) fn leader_of_the_cluster(sim: &Sim, cluster: Cluster) -> u64 {
    let mut leading: BTreeMap<u64, usize> = BTreeMap::new();
    for range in cluster.ranges() {
        *leading.entry(leader_of_range(sim, range)).or_default() += 1;
    }
    leading
        .into_iter()
        .max_by_key(|&(server, count)| (count, std::cmp::Reverse(server)))
        .map_or(1, |(server, _)| server)
}

/// The leader of `range` in force, read the same way.
///
/// On a node of four ranges "the leader" is a question about a range and not about
/// a cluster: node `a` leads one range while node `b` leads the one beside it, and
/// an arm that cut off "the leader" without saying of what would cut off whichever
/// range elected last. Which range each leader-relative arm aims at is its own
/// draw (§11, env 8), and this is where the draw is spent.
// PROPOSED(D-082): a leader-relative arm resolves its leader per range.
pub(crate) fn leader_of_range(sim: &Sim, range: u64) -> u64 {
    let len = sim.trace_len();
    let mut window = 256;
    loop {
        let from = len.saturating_sub(window);
        let found = sim
            .trace_from(from)
            .iter()
            .rev()
            .find_map(|r| match r.event {
                TraceEvent::RaftLeader {
                    server, range: of, ..
                } if of == range => Some(server),
                _ => None,
            });
        if let Some(server) = found {
            return server;
        }
        if from == 0 {
            return 1;
        }
        window *= 2;
    }
}

/// The range of `cluster` the two stream arms aim `victim` at: one the victim is
/// **actually behind the leader's compacted prefix of**, preferring the range the
/// schedule drew when the victim is behind that one.
///
/// This is what PROPOSED D-086 left to the owner and PROPOSED D-089 takes.
/// [`Fault::CrashInstalling`] and [`Fault::RetakeUnderStream`] draw their victim
/// from one stream and their range from another, so on a node the arm reached its
/// situation only where the two draws happened to agree — where the victim it drew
/// was, by coincidence, behind the compacted prefix of the range it drew. It was:
/// the install crash reached the final chunk of the range it drew on **0 of 100**
/// seeds and 1 of 1 000, which is why `SnapshotWithoutCurrentLast` had no assertion
/// below the nightly at all. On one group there is nothing to coincide: the arm has
/// one range, and an isolated victim is behind it by construction.
///
/// So the victim is drawn as before and the *range* is resolved here, against the
/// trace, at the moment the arm has cut the victim off and healed it — the moment
/// the lag it is about exists. A range qualifies when the victim's own highest
/// appended index of that range is below the index that range's leader has compacted
/// through: the entries it needs are gone from the leader's log, so a designation and
/// a stream are the only way it catches up, which is precisely the situation both
/// arms are about.
///
/// **The drawn range wins where it qualifies**, which keeps the draw meaningful, keeps
/// [`Fault::RetakeUnderStream`]'s filling puts and its watch on one range, and leaves
/// a seed that was already aimed right aimed the same way. Where it does not, the
/// draw chooses among the ranges that do, so the aim still spreads over the node's
/// ranges rather than collapsing onto the busiest one. Where **no** range qualifies
/// the drawn range is returned unchanged and the arm reduces to an isolation exactly
/// as it does today: this can make an arm fire where it did not, never the reverse.
///
/// One group short-circuits before the scan: with one range the answer is that range
/// whatever the trace says, so [`Cluster::OneGroup`]'s runs are the runs they were,
/// byte for byte, and no figure of Phase 2's moves with this.
// PROPOSED(D-089): the stream arms aim their victim at a range it lags.
fn lagging_range(sim: &Sim, cluster: Cluster, victim: u64, pick: u64, drawn: u64) -> u64 {
    let ranges = cluster.ranges();
    if ranges.len() <= 1 {
        return drawn;
    }
    // The victim's own highest append per range, and the highest index each server
    // has compacted through per range. One forward walk of the trace: the arm runs
    // at most twice in a schedule and the answer is about the whole run, not its
    // tail, so the windowed backward search `leader_of_range` uses does not fit —
    // a range whose leader never compacted has no record to find in any window.
    let mut appended: BTreeMap<u64, u64> = BTreeMap::new();
    let mut compacted: BTreeMap<(u64, u64), u64> = BTreeMap::new();
    for record in sim.trace() {
        match &record.event {
            TraceEvent::RaftAppend {
                server,
                range,
                index,
                ..
            } if *server == victim => {
                let at = appended.entry(*range).or_default();
                *at = (*at).max(*index);
            }
            TraceEvent::RaftCompacted {
                server,
                range,
                through,
            } => {
                let at = compacted.entry((*server, *range)).or_default();
                *at = (*at).max(*through);
            }
            _ => {}
        }
    }
    // The leader of each range is who designates and who streams, so it is that
    // server's compacted prefix the victim has to be behind — not any server's. A
    // follower that compacted further than its leader says nothing about what the
    // leader can serve from its log.
    let leaders: BTreeMap<u64, u64> = ranges
        .iter()
        .map(|range| (*range, leader_of_range(sim, *range)))
        .collect();
    aim_among_lagging(&ranges, &leaders, &appended, &compacted, pick, drawn)
}

/// The aim itself, over what the walk above read: which of `ranges` the victim lags,
/// and which of those the arm's own draw spends itself on.
///
/// Split out of [`lagging_range`] so the rule can be stated on inputs built by hand
/// (`the_aim_is_that_ranges_leaders_prefix_and_prefers_the_draw`, below) rather than
/// only on the schedules a sweep happens to draw. The review of PROPOSED D-089 found
/// that of the three load-bearing properties, **"that range's leader's prefix, not any
/// server's"** had no mutation behind it: a scan that read the highest prefix *anyone*
/// compacted of that range passed the gate, the install variant's hundred-seed
/// assertion and the per-range spread alike, firing 12 of 100 against 14. The sweep
/// cannot separate it, because a rate of 12 % and a rate of 14 % are not a test;
/// inputs built by hand can, and do, deterministically and at every tier.
///
/// `leaders` maps each range to the server leading it. A range with no leader in the
/// map does not qualify: the arm is about a stream the leader opens, and a range
/// nobody leads opens none.
// PROPOSED(D-089): the stream arms aim their victim at a range it lags.
fn aim_among_lagging(
    ranges: &[u64],
    leaders: &BTreeMap<u64, u64>,
    appended: &BTreeMap<u64, u64>,
    compacted: &BTreeMap<(u64, u64), u64>,
    pick: u64,
    drawn: u64,
) -> u64 {
    let lagging: Vec<u64> = ranges
        .iter()
        .copied()
        .filter(|range| {
            let Some(leader) = leaders.get(range).copied() else {
                return false;
            };
            let prefix = compacted.get(&(leader, *range)).copied().unwrap_or(0);
            prefix > appended.get(range).copied().unwrap_or(0)
        })
        .collect();
    if lagging.contains(&drawn) || lagging.is_empty() {
        return drawn;
    }
    let at = usize::try_from(pick).expect("small") % lagging.len();
    lagging[at]
}

// D-131: shared with the sharded sweep's load clients.
pub(crate) fn to_command(op: &ClientOp) -> Command {
    match op {
        ClientOp::Put { key, value } => Command::Put {
            key: key.clone(),
            value: value.clone(),
        },
        ClientOp::Get { key } => Command::Get { key: key.clone() },
        ClientOp::Delete { key } => Command::Delete { key: key.clone() },
        ClientOp::Cas { key, expect, value } => Command::Cas {
            key: key.clone(),
            expect: expect.clone(),
            value: value.clone(),
        },
    }
}

// D-131: shared with the sharded sweep's load clients.
pub(crate) fn to_result(outcome: Outcome) -> ClientResult {
    match outcome {
        Outcome::Done => ClientResult::Done,
        Outcome::Swapped(swapped) => ClientResult::Swapped(swapped),
        Outcome::Value(value) => ClientResult::Value(value),
        // A refusal answers a split, which no client sends as an operation of the
        // history (SHARD.md §5, §9; D-100).
        Outcome::Refused(reason) => unreachable!("a split's refusal, {reason:?}, as an operation"),
    }
}

/// Where a client's lookup sequence numbers start (SHARD.md §3, §9): an operation's
/// number is what its `ClientSend`s and its proposals share, so a lookup, which is no
/// operation, counts from a base no operation reaches in a run.
const LOOKUP_SEQ_BASE: u64 = 1 << 40;

/// Where a client of `cluster` sends `key`: the range and the generation its cache
/// names (SHARD.md §3), looked up through ranges 0 and 1 when the cache holds no entry
/// for the key (§1; D-098), or the group on one group. A lookup that finds
/// nothing leaves the operation to the scenario's map at the first generation, which
/// the sweep counts.
///
/// A cached entry whose range is marked stale is looked up again too: every server an
/// operation could send to refused the range with no replica (D-195, K4). `bound`,
/// when given, is the deadline of an operation that met such a refusal, which no
/// lookup outlives (K4); an operation's first route, and every route of one that met
/// none, gives none.
#[allow(clippy::too_many_arguments)]
async fn route_on<E: Environment>(
    cluster: Cluster,
    env: &E,
    sock: &<E::Net as Network>::Socket,
    cache: &mut Cache,
    seq: &mut u64,
    process: u64,
    servers: u64,
    key: &Bytes,
    stats: &SharedStats,
    fallback: fn(&Bytes) -> u64,
    bound: Option<Instant>,
) -> (u64, u64) {
    match cluster {
        Cluster::OneGroup => (fallback(key), FIRST_GENERATION),
        Cluster::Node => {
            let encoded = user_key(key);
            // D-195: K4, a range every server refused is looked up at the next route.
            let stale = cache
                .lookup(&encoded)
                .map(|entry| entry.range)
                .is_some_and(|range| cache.take_stale(range));
            if stale || cache.lookup(&encoded).is_none() {
                stats.lock().unwrap().lookups += 1;
                lookup_through(env, sock, cache, seq, process, servers, key, bound).await;
            }
            cache
                .lookup(&encoded)
                .map_or((fallback(key), FIRST_GENERATION), |entry| {
                    (entry.range.get(), entry.generation)
                })
        }
    }
}

/// The client's lookup (SHARD.md §1, §3; Q36): range 1's descriptor through range 0
/// when the cache lacks it, then the key's through range 1, each a `Lookup` sent to
/// the range's leader hint or its voters in turn under a sequence number of its own,
/// and what comes back merged into the cache. Not an operation: nothing of it is
/// traced by the client or enters the history.
#[allow(clippy::too_many_arguments)]
async fn lookup_through<E: Environment>(
    env: &E,
    sock: &<E::Net as Network>::Socket,
    cache: &mut Cache,
    seq: &mut u64,
    process: u64,
    servers: u64,
    key: &Bytes,
    bound: Option<Instant>,
) {
    let meta = ananke_shard::system::META_RANGE;
    let root = ananke_shard::system::ROOT_RANGE;
    if !cache.entries().any(|entry| entry.range == meta) {
        ask(
            env,
            sock,
            cache,
            seq,
            process,
            servers,
            root,
            Bytes::new(),
            bound,
        )
        .await;
    }
    if cache.entries().any(|entry| entry.range == meta) {
        ask(
            env,
            sock,
            cache,
            seq,
            process,
            servers,
            meta,
            key.clone(),
            bound,
        )
        .await;
    }
}

/// One lookup of `about` through `range`: sent to the range's hint or its voters in
/// turn, followed on `NotLeader`, learned on an answer, given up after a round of
/// tries, an answer that carries nothing, or `bound`. A `RangeMismatch`, which a node
/// with no replica of the system range answers, is rotated past as `NotLeader` with no
/// leader is (D-195, K6).
///
/// It reads the client's socket, and drops every reply that is not its own. So it
/// runs only where no reply of the operation's can still count: before the
/// operation's first send, after a refusal that left the operation's number behind,
/// and for a get, whose number a refusal moves on; never for a write whose number may
/// be pending after a refusal from a node with no replica (K6).
#[allow(clippy::too_many_arguments)]
async fn ask<E: Environment>(
    env: &E,
    sock: &<E::Net as Network>::Socket,
    cache: &mut Cache,
    seq: &mut u64,
    process: u64,
    servers: u64,
    range: RangeId,
    about: Bytes,
    bound: Option<Instant>,
) {
    let generation = cache
        .entries()
        .find(|entry| entry.range == range)
        .map_or(FIRST_GENERATION, |entry| entry.generation);
    let mut target = cache
        .hint(range)
        .map_or(1 + env.rng().below(servers), |leader| leader.0);
    for _ in 0..servers * 2 {
        // D-195: K4, no lookup outlives the operation's deadline where one is given.
        if bound.is_some_and(|bound| env.clock().now() >= bound) {
            return;
        }
        *seq += 1;
        let sent = *seq;
        let request = RangedRequest {
            range,
            generation,
            request: Request {
                client: process,
                seq: sent,
                command: Command::Lookup { key: about.clone() },
            },
        };
        if sock
            .send(server_addr(target), request.encode())
            .await
            .is_err()
        {
            return;
        }
        let deadline = env.clock().now() + TRY_TIMEOUT;
        let deadline = bound.map_or(deadline, |bound| deadline.min(bound));
        let mut got = None;
        loop {
            let recv = pin!(sock.recv());
            let timer = pin!(env.clock().sleep_until(deadline));
            match race(env, recv, timer).await {
                Either::Left(Ok((_, bytes))) => {
                    if let Some(response) = Cluster::Node.decode(bytes)
                        && response.client == process
                        && response.seq == sent
                    {
                        got = Some(response.reply);
                        break;
                    }
                }
                Either::Left(Err(_)) => return,
                Either::Right(()) => break,
            }
        }
        match got {
            Some(Reply::Outcome(Outcome::Value(Some(bytes)))) => {
                if let Ok(descriptor) = RangeDescriptor::decode(bytes) {
                    cache.learn(&descriptor);
                }
                cache.set_hint(range, ServerId(target));
                return;
            }
            Some(Reply::Outcome(_)) => return,
            Some(Reply::NotLeader { leader: Some(l) }) => target = l.0,
            // D-195: K6, a node with no replica of the system range is passed over.
            Some(Reply::NotLeader { leader: None } | Reply::RangeMismatch { .. }) | None => {
                cache.clear_hint(range);
                target = target % servers + 1;
            }
        }
    }
}

/// One client: operations on random keys against the leader it last heard of,
/// following NotLeader hints, abandoning a write it hears nothing about. Client 1
/// reads more than it writes: it is the client the trial and the leader isolation
/// keep on the cut-off leader's side, where a lease read is what matters.
/// `servers` is how many server nodes it may try: the membership scenario runs
/// five, this sweep three.
pub(crate) async fn client<E: Environment>(env: E, n: u64, servers: u64, stats: SharedStats) {
    client_on(
        Cluster::OneGroup,
        env,
        n,
        servers,
        stats,
        RangeVariants::correct(),
    )
    .await;
}

/// The same client against `cluster`: the same draws, the same deadlines and the
/// same rules about what may be retried, with its key's range on every message and
/// the leader it last heard of kept **per range**.
///
/// One leader for the cluster would be wrong on a node: node `a` leads one range
/// while node `b` leads the one beside it, and a client that remembered one would
/// take a `NotLeader` on three ranges in four. On one group the map holds one key
/// and every draw falls exactly where it fell before (PROPOSED D-082).
///
/// The client is the range layer's, so the variants it reads are the range layer's:
/// [`RangeVariant::ClientIgnoresMismatch`] (D-105), and
/// [`RangeVariant::ClientRetriesRefuser`] and [`RangeVariant::ClientKeepsSeqPastPending`]
/// (D-195).
// PROPOSED(D-082): the arms are shared and the node is a second cluster of them.
// D-105: the range layer's variants carried beside the node's.
pub(crate) async fn client_on<E: Environment>(
    cluster: Cluster,
    env: E,
    n: u64,
    servers: u64,
    stats: SharedStats,
    range_variants: RangeVariants,
) {
    client_over(
        cluster,
        env,
        n,
        servers,
        stats,
        range_variants,
        cluster.client_keys(),
        cluster.initial_cache(n),
    )
    .await;
}

/// The keys a client draws from, and the range it sends a key to when neither its
/// cache nor a lookup places it: [`Cluster::client_keys`] for the two clusters of this
/// file, and `sim/shard.rs`'s own for the sharded sweep, whose ranges are made by the
/// splits its driver draws (D-113).
// D-113: the client's keys and first cache are its scenario's.
#[derive(Clone, Copy, Debug)]
pub struct ClientKeys {
    /// How many keys it draws among.
    pub count: u64,
    /// The key it draws as `i`.
    pub name: fn(u64) -> Bytes,
    /// The range a key goes to when the cache cannot say: on one group the only one,
    /// on a node the scenario's fixed map.
    pub fallback: fn(&Bytes) -> u64,
}

/// A key as the clients of this file name it: `k` and its number.
fn plain_key(i: u64) -> Bytes {
    Bytes::from(format!("k{i}"))
}

/// The client of [`client_on`] over `keys`, starting from `cache`: the same draws, the
/// same deadlines and the same rules, with the scenario's own keys and first cache. Every
/// draw falls where [`client_on`]'s fell before the two were told apart, so no schedule of
/// this file moves (D-113).
// D-113: the client's keys and first cache are its scenario's.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn client_over<E: Environment>(
    cluster: Cluster,
    env: E,
    n: u64,
    servers: u64,
    stats: SharedStats,
    range_variants: RangeVariants,
    keys: ClientKeys,
    cache: Cache,
) {
    client_with(
        cluster,
        env,
        (n, servers),
        stats,
        range_variants,
        keys,
        cache,
        None,
    )
    .await;
}

/// The operations a directed client runs, in order, in place of drawing its own; it
/// stops after the last.
// D-195: the directed client tests run the sweep's client on operations they choose.
pub(crate) type Script = Vec<Scripted>;

/// One operation of a [`Script`]: the operation, and the server its first send goes to
/// when the test names one, in place of the range's hint or the draw. A test that names
/// none leaves the first target to the client, as the sweeps do.
// D-195: T5 and T6 send a write first to a server of their choosing, with no hint.
#[derive(Clone, Debug)]
pub(crate) struct Scripted {
    /// The operation.
    pub(crate) op: ClientOp,
    /// The server its first send goes to, if the test names one.
    pub(crate) first: Option<u64>,
}

impl Scripted {
    /// `op`, its first target left to the client.
    pub(crate) fn op(op: ClientOp) -> Self {
        Self { op, first: None }
    }
}

/// What one operation has met of nodes that hold no replica of the range a send named
/// (SHARD.md §3; D-195, K1-K4): which `(server, range)` pairs refused, whether a
/// `NotLeader` hint naming one of them was followed, and the sends of the operation's
/// current number with how many of them such a node refused (K3). The count is kept for
/// every operation and read only once one has met such a refusal, and the rest is empty
/// until then, so nothing that reads it moves the schedule of an operation that met none.
#[derive(Default)]
struct Refusers {
    refused: BTreeSet<(u64, u64)>,
    hint_followed: bool,
    /// The number the operation's last send carried, how many of its sends carried it,
    /// and how many of those a node with no replica of the send's range refused.
    number: (u64, u64, u64),
    /// The servers that the sends of that number went to ([`once::Sends`]).
    // D-249
    sends: once::Sends,
}

impl Refusers {
    /// Whether the operation has met a refusal from a node with no replica: from then
    /// on every refusal and `NotLeader` counts only if it comes from the send's target
    /// and names its range (K1), and no send goes past the deadline (K4).
    fn met(&self) -> bool {
        !self.refused.is_empty()
    }

    fn has_refused(&self, server: u64, range: u64) -> bool {
        self.refused.contains(&(server, range))
    }

    /// Records a send to `server` under `seq`: the count starts again at each new number.
    fn sending(&mut self, seq: u64, server: u64) {
        self.sends.sent(seq, server);
        if self.number.0 != seq {
            self.number = (seq, 0, 0);
        }
        self.number.1 += 1;
    }

    /// Records that a node with no replica of the last send's range refused it (K3).
    fn refused_unheld(&mut self) {
        self.number.2 += 1;
    }

    /// Whether a node with no replica of the range refused every send of the current
    /// number so far: what K3 asks at each such refusal, and nowhere else. If so, the write
    /// goes on as a new write would. A send answered otherwise, or not at all, makes this
    /// false: a `NotLeader` came from a replica, or from a node creating one, which proposes
    /// a late copy of that send once it leads, knowing no proposal of another server's.
    ///
    /// It does not say that no replica has had the write, or that nothing can be pending. A
    /// refusal is definite for the delivery refused and not for the send, which the network
    /// can deliver twice:
    /// - the refuser may itself have proposed the write, from an earlier delivery of the same
    ///   send, before it lost the range;
    /// - it can come to hold the range and lead it, and propose a late copy then.
    ///
    /// The write can take effect twice either way (D-195, "Safety against main"; #21).
    fn every_send_refused(&self) -> bool {
        self.number.1 == self.number.2
    }

    /// Whether to follow a `NotLeader` hint naming `leader` for `range` (K4): always,
    /// unless `leader` refused `range` with no replica; then only the first time in the
    /// operation, since it may hold the range by now and may not.
    fn follows(&mut self, leader: u64, range: u64) -> bool {
        if !self.has_refused(leader, range) {
            return true;
        }
        if self.hint_followed {
            return false;
        }
        self.hint_followed = true;
        true
    }

    /// The server to send `range`'s operation to after `target` (K4): the cached
    /// descriptor's voters first, then every server, each list taken in turn from the
    /// one after `target`, and none that refused `range`. `None` when each has. No draw.
    fn next(&self, cache: &Cache, range: u64, servers: u64, target: u64) -> Option<u64> {
        let after = |list: Vec<u64>| -> Vec<u64> {
            let at = list
                .iter()
                .position(|server| *server == target)
                .map_or(0, |at| at + 1);
            let mut turned = list[at..].to_vec();
            turned.extend_from_slice(&list[..at]);
            turned
        };
        let voters: Vec<u64> = cache
            .entries()
            .find(|entry| entry.range.get() == range)
            .map(|entry| entry.voters.iter().map(|voter| voter.0).collect())
            .unwrap_or_default();
        after(voters)
            .into_iter()
            .chain(after((1..=servers).collect()))
            .find(|server| (1..=servers).contains(server) && !self.has_refused(*server, range))
    }
}

/// Whether `reply` to a keyed command sent to `range` is a refusal from a node with no
/// replica of it: a `RangeMismatch` that carries no descriptor of `range` (SHARD.md §3;
/// D-195, K2). A replica's refusal always carries its own first.
fn unheld_refusal(reply: &Reply, range: u64) -> bool {
    match reply {
        Reply::RangeMismatch { descriptors } => !descriptors.iter().any(|bytes| {
            RangeDescriptor::decode(bytes.clone())
                .is_ok_and(|descriptor| descriptor.range.get() == range)
        }),
        Reply::Outcome(_) | Reply::NotLeader { .. } => false,
    }
}

/// Whether a reply to the operation's number counts (SHARD.md §3; D-195, K1, as
/// amended). An `Outcome` counts from any server, as before D-195: within an operation a
/// number names one range, since every move to another range takes a fresh number, so the
/// outcome is the operation's own. A refusal or a `NotLeader` counts from any server only
/// until the operation has `met` a refusal from a node with no replica, and is not such a
/// refusal itself; from then on, and for such a refusal, only if it is `attributed`, from
/// the send's target and for its range. The client as built counts every reply.
///
/// That is the client under [`RangeVariant::ClientTakesAnyRefusal`]. The correct one asks
/// [`once::counts`] from its first send on, so its refusals are always attributed.
// D-249: attributed from the first send on (#327).
fn counts_as_found(reply: &Reply, attributed: bool, met: bool, range: u64, as_built: bool) -> bool {
    let strict = !as_built && (met || unheld_refusal(reply, range));
    !strict || once::counts(reply, attributed, attributed)
}

/// K3's wait (SHARD.md §3; D-195): a write that a node with no replica refused while a
/// send of its number had been answered otherwise, or not at all, sends nothing more and
/// waits out its `deadline` for its outcome; so does one that a replica refused after such a
/// node had, and one that a replica refused while a send to another server is open
/// ([`once::Sends`]; #327). Returns the first `Outcome` for `(process, seq)`, from whichever server sent it
/// (K1), or `None` at the deadline and not before; every other reply, a refusal or a
/// `NotLeader` from any server among them, is dropped. `Err` when the socket fails.
/// `(target, range)` is the last send's, which K1 reads.
async fn wait_out<E: Environment>(
    cluster: Cluster,
    env: &E,
    sock: &<E::Net as Network>::Socket,
    (process, seq): (u64, u64),
    (target, range): (u64, u64),
    deadline: Instant,
) -> Result<Option<Outcome>, ()> {
    loop {
        let recv = pin!(sock.recv());
        let timer = pin!(env.clock().sleep_until(deadline));
        match race(env, recv, timer).await {
            Either::Left(Ok((from, bytes))) => {
                let Some((named, response)) = cluster.decode_ranged(bytes) else {
                    continue;
                };
                if response.client != process || response.seq != seq {
                    continue;
                }
                let names_range = named.is_none_or(|named| named == range);
                if !once::counts(&response.reply, from == server_addr(target), names_range) {
                    continue;
                }
                if let Reply::Outcome(result) = response.reply {
                    return Ok(Some(result));
                }
            }
            Either::Left(Err(_)) => return Err(()),
            Either::Right(()) => return Ok(None),
        }
    }
}

/// [`client_over`], on `script`'s operations when one is given (D-195's directed
/// tests) and on its own draws otherwise. `who` is the client's number and how many
/// servers it may try.
///
/// **A refusal from a node with no replica** (SHARD.md §3; D-195), a `RangeMismatch`
/// for a keyed command that carries no descriptor of the range the send named (K2), is
/// definite for that delivery alone. From the first in an operation on:
/// - a refusal or a `NotLeader` counts only if it comes from the send's target and names
///   the send's range, and so does such a refusal itself; an `Outcome` for the number
///   counts from any server (K1, [`counts`]);
/// - K3 is asked of a write at each such refusal, and nowhere else. If every send of its
///   number so far was refused by such a node, the write goes on under that number, to the
///   same range, or is abandoned as pending if the answer moved the key to another range
///   (Q11). Otherwise it sends nothing more: it waits out its deadline, taking an `Outcome`
///   for the number from any server, and is abandoned as pending if none comes, as it is
///   where such a node is silent ([`wait_out`]). A get moves on under a fresh number;
/// - a replica's `NotLeader` is handled as it was before D-195, before such a refusal and
///   after it: the write goes on under its number. So the replica that sent it can propose a
///   late copy of that send once it leads, though the leader has applied the write, as it
///   could for the client before D-195 where the write's first server was a follower (T7 in
///   `sim/tests/split.rs`; #21);
/// - a replica's refusal after such a one always moves the key, and the write's number stays
///   on the range, so the write sends nothing more and waits in the same way;
/// - the refuser's hint is cleared and `(refuser, range)` is not sent to again, but for the
///   operation's first `NotLeader` hint naming a refuser, which is followed. After such a
///   refusal the next target is the range's hint, where it names no refuser. Otherwise, and
///   after silence, a `NotLeader` with no leader or one whose hint is not followed, it is the
///   next server that has not refused, the cached voters first, chosen with no draw. When
///   none is left, a write is abandoned as pending, after its wait where it has one, and the
///   range marked for a lookup at the next route, and a get looks it up within its deadline
///   (K4);
/// - an empty refusal keeps the cache's entry, and a full one is learned by the
///   generation rule (K5);
/// - no send and no lookup goes past the deadline (K4), and no lookup runs for a write
///   (K6).
///
/// Until an operation meets such a refusal each of these is dormant, and the client is
/// the one before D-195: the same draws in the same order, the same sends. On nodes
/// that send no such refusal, as none did before D-195, it runs as it ran.
/// `RangeVariant::ClientRetriesRefuser` keeps the client as built, which treats every
/// `RangeMismatch` alike: a fresh number, the entry evicted when it carries nothing,
/// and the hint kept. `RangeVariant::ClientKeepsSeqPastPending` keeps K3 as first ruled:
/// a write keeps its number and moves on whatever its earlier sends were answered, and
/// never waits at such a refusal.
///
/// A [`Scripted`] operation's first send goes to the server it names, where it names
/// one, in place of the hint or the draw.
// D-195
#[allow(clippy::too_many_arguments)]
pub(crate) async fn client_with<E: Environment>(
    cluster: Cluster,
    env: E,
    (n, servers): (u64, u64),
    stats: SharedStats,
    range_variants: RangeVariants,
    keys: ClientKeys,
    cache: Cache,
    script: Option<Script>,
) {
    let Ok(sock) = env.net().bind(client_addr(n)).await else {
        return;
    };
    let mut script = script.map(|mut script| {
        script.reverse();
        script
    });
    let mut incarnation = 0u64;
    let mut process = n << 32 | incarnation;
    let mut seq = 0u64;
    // What it knows of the ranges, and the leader it last heard of per range
    // (SHARD.md §3). On one group the cache holds no span and only the hint.
    // D-097: the node cluster's client routes by its cache.
    let mut cache = cache;
    // The lookups' sequence numbers, from a base no operation reaches: a lookup
    // under an operation's number would be paired with it by the history's closure
    // (`invoked`), and the twenty-seed run saw a put answered with a lookup's value.
    let mut lookup_seq: u64 = LOOKUP_SEQ_BASE;
    // The server the last abandoned operation went to: not the first to try next.
    let mut avoid: Option<u64> = None;
    let mut known: BTreeMap<Bytes, Option<Bytes>> = BTreeMap::new();
    // D-195: the client as built, for a refusal from a node with no replica.
    let as_built = range_variants.contains(RangeVariant::ClientRetriesRefuser);
    // D-195: K3 as first ruled, which keeps a write's number past a send that may be
    // pending.
    let keeps_past_pending = range_variants.contains(RangeVariant::ClientKeepsSeqPastPending);
    // D-249: the client before #327 was closed. The client as built is older still.
    let as_found = as_built || range_variants.contains(RangeVariant::ClientTakesAnyRefusal);
    loop {
        let scripted = match script.as_mut() {
            Some(script) => match script.pop() {
                Some(scripted) => Some(scripted),
                None => return,
            },
            None => None,
        };
        let key = match &scripted {
            Some(scripted) => scripted.op.key().clone(),
            None => (keys.name)(env.rng().below(keys.count)),
        };
        let (mut range, mut generation) = route_on(
            cluster,
            &env,
            &sock,
            &mut cache,
            &mut lookup_seq,
            process,
            servers,
            &key,
            &stats,
            keys.fallback,
            None,
        )
        .await;
        // The operation's own number, which its `ClientInvoke` and `ClientReturn`
        // carry; a resend after a replica's `RangeMismatch`, and a get's resend after any,
        // goes under a fresh one (SHARD.md §3, §9; Q10; D-195).
        let invoked = seq;
        let value = Bytes::from(format!("{n}.{incarnation}.{invoked}"));
        let (op, first) = match scripted {
            Some(Scripted { op, first }) => (op, first),
            None => {
                let draw = env.rng().below(10);
                let op = match (n, draw) {
                    (1, 0..=6) | (_, 4..=6) => ClientOp::Get { key: key.clone() },
                    (1, 7) | (_, 0..=3) => ClientOp::Put {
                        key: key.clone(),
                        value,
                    },
                    (1, 8) | (_, 7) => ClientOp::Delete { key: key.clone() },
                    _ => ClientOp::Cas {
                        key: key.clone(),
                        expect: known.get(&key).cloned().unwrap_or(None),
                        value,
                    },
                };
                (op, None)
            }
        };
        env.trace(TraceEvent::ClientInvoke {
            client: process,
            seq: invoked,
            op: op.clone(),
        });
        let command = to_command(&op);
        let deadline = env.clock().now()
            + if op.is_write() {
                WRITE_TIMEOUT
            } else {
                OP_TIMEOUT
            };
        // D-195: a scripted operation's first send goes where the test names, if it does.
        let mut target = first.unwrap_or_else(|| {
            cache.hint(RangeId(range)).map_or_else(
                || {
                    let pick = 1 + env.rng().below(servers);
                    if avoid == Some(pick) {
                        pick % servers + 1
                    } else {
                        pick
                    }
                },
                |leader| leader.0,
            )
        });
        let mut outcome = None;
        // D-195: the refusals this operation met from nodes with no replica.
        let mut refusers = Refusers::default();
        // D-249: a write that a replica refused while a send to another server is open.
        let mut open = false;
        loop {
            // D-195: K4, no send past the deadline once a node with no replica refused.
            if refusers.met() && env.clock().now() >= deadline {
                break;
            }
            if refusers.has_refused(target, range) {
                stats.lock().unwrap().resent_to_refuser += 1;
            }
            let request = Request {
                client: process,
                seq,
                command: command.clone(),
            };
            // D-097: every send is traced, with the operation it belongs
            // to (SHARD.md §8, §9).
            env.trace(TraceEvent::ClientSend {
                client: process,
                seq,
                range,
                generation,
                to: target,
                invoked,
            });
            // D-195: K3, the sends of the operation's current number.
            refusers.sending(seq, target);
            if sock
                .send(
                    server_addr(target),
                    cluster.encode(range, generation, request),
                )
                .await
                .is_err()
            {
                return;
            }
            let try_deadline = if op.is_write() {
                deadline
            } else {
                deadline.min(env.clock().now() + TRY_TIMEOUT)
            };
            let mut got = None;
            loop {
                let recv = pin!(sock.recv());
                let timer = pin!(env.clock().sleep_until(try_deadline));
                match race(&env, recv, timer).await {
                    Either::Left(Ok((from, bytes))) => {
                        if let Some((named, response)) = cluster.decode_ranged(bytes)
                            && response.client == process
                            && response.seq == seq
                        {
                            // D-195: K1. Until a refusal from a node with no
                            // replica, a reply matches on the client and the number
                            // alone, as before D-195; such a refusal, and every
                            // refusal and `NotLeader` after one, counts only from the
                            // send's target and for its range; an `Outcome` from any.
                            // D-249: and so from the first send on, but for the client as
                            // it was found.
                            let from_target = from == server_addr(target);
                            let names_range = named.is_none_or(|named| named == range);
                            let counted = if as_found {
                                counts_as_found(
                                    &response.reply,
                                    from_target && names_range,
                                    refusers.met(),
                                    range,
                                    as_built,
                                )
                            } else {
                                once::counts(&response.reply, from_target, names_range)
                            };
                            if counted {
                                got = Some(response.reply);
                                break;
                            }
                            stats.lock().unwrap().unattributed += 1;
                        }
                    }
                    Either::Left(Err(_)) => return,
                    Either::Right(()) => break,
                }
            }
            let now = env.clock().now();
            // D-195: K4, every candidate refused; what the operation does then.
            let mut exhausted = false;
            match got {
                Some(Reply::Outcome(result)) => {
                    outcome = Some(result);
                    break;
                }
                Some(Reply::NotLeader { leader: hint }) => {
                    stats.lock().unwrap().redirected += 1;
                    if now >= deadline {
                        break;
                    }
                    // D-195: K3 is not asked here: a replica's `NotLeader` is handled as it
                    // was before D-195, after a refusal from a node with no replica too.
                    match hint {
                        // D-195: K4, a hint naming a refuser is followed once.
                        Some(l) if !refusers.follows(l.0, range) => {
                            env.clock().sleep(Duration::from_millis(20)).await;
                            match refusers.next(&cache, range, servers, target) {
                                Some(next) => target = next,
                                None => exhausted = true,
                            }
                        }
                        Some(l) => target = l.0,
                        None => {
                            env.clock().sleep(Duration::from_millis(20)).await;
                            if refusers.met() {
                                match refusers.next(&cache, range, servers, target) {
                                    Some(next) => target = next,
                                    None => exhausted = true,
                                }
                            } else {
                                target = target % servers + 1;
                            }
                        }
                    }
                }
                // The key is not that range's to serve there (SHARD.md §3): the
                // request took no effect, at receipt, at serving or at apply alike.
                // A replica's refusal is merged by generation, and the operation goes
                // again to the range the cache now names, under a fresh sequence
                // number the history pairs with `invoked` (§9, Q10). A refusal from a
                // node with no replica of the range is D-195's, below.
                // D-097
                Some(Reply::RangeMismatch { descriptors }) => {
                    stats.lock().unwrap().mismatched += 1;
                    let decoded: Vec<RangeDescriptor> = descriptors
                        .iter()
                        .filter_map(|bytes| RangeDescriptor::decode(bytes.clone()).ok())
                        .collect();
                    env.trace(TraceEvent::ClientMismatch {
                        client: process,
                        seq,
                        descriptors: decoded
                            .iter()
                            .map(|d| (d.range.get(), d.generation, d.start.clone(), d.end.clone()))
                            .collect(),
                    });
                    if now >= deadline {
                        break;
                    }
                    // `ClientIgnoresMismatch`: the resend goes to the range and
                    // generation the client had, merging nothing (§10, Q38).
                    // D-105: read from the range layer's set.
                    if range_variants.contains(RangeVariant::ClientIgnoresMismatch) {
                        seq += 1;
                        target = target % servers + 1;
                        continue;
                    }
                    // D-195: K2-K5, a refusal from a node with no replica of the range:
                    // definite for this delivery alone.
                    if !as_built && !decoded.iter().any(|d| d.range.get() == range) {
                        stats.lock().unwrap().unheld_refused += 1;
                        refusers.refused.insert((target, range));
                        refusers.refused_unheld();
                        if cache.hint(RangeId(range)) == Some(ServerId(target)) {
                            cache.clear_hint(RangeId(range));
                        }
                        // K5: learned by the generation rule; an empty one evicts nothing.
                        for descriptor in &decoded {
                            cache.learn(descriptor);
                        }
                        let moved = cache
                            .lookup(&user_key(&key))
                            .map(|entry| (entry.range.get(), entry.generation))
                            .filter(|(at, _)| *at != range);
                        if op.is_write() {
                            // K3: the number stays on the range, or the write is
                            // abandoned as pending.
                            if moved.is_some() {
                                break;
                            }
                            // K3: and it goes on only if every send of its number so far
                            // was refused by a node with no replica. Otherwise it sends
                            // nothing more and waits out its deadline, below.
                            if !keeps_past_pending && !refusers.every_send_refused() {
                                break;
                            }
                        } else {
                            // K3: a get moves on under a fresh number.
                            seq += 1;
                            if let Some(at) = moved {
                                (range, generation) = at;
                            }
                        }
                        match cache
                            .hint(RangeId(range))
                            .map(|leader| leader.0)
                            .filter(|leader| !refusers.has_refused(*leader, range))
                            .or_else(|| refusers.next(&cache, range, servers, target))
                        {
                            Some(next) => target = next,
                            None => exhausted = true,
                        }
                    } else if refusers.met() && op.is_write() {
                        // D-195: a write whose number was kept past a refusal from a node
                        // with no replica, refused by a replica whose span no longer
                        // holds the key: the key has moved, and the number stays on the
                        // range (K3), so the write sends nothing more. That send was not
                        // refused by a node with no replica, so the write waits out its
                        // deadline below, and is abandoned as pending if nothing comes.
                        for descriptor in &decoded {
                            cache.learn(descriptor);
                        }
                        break;
                    } else if op.is_write() && !as_found && !refusers.sends.all_went_to(target) {
                        // D-249: a replica refused the write because the key has moved, and
                        // another server that a send of this number went to may have done it
                        // before the split, or be about to. Under a new number the write could
                        // take effect twice (#327), so it sends nothing more. It waits out its
                        // deadline below, and is abandoned as pending if nothing comes.
                        for descriptor in &decoded {
                            cache.learn(descriptor);
                        }
                        stats.lock().unwrap().refused_with_a_send_open += 1;
                        open = true;
                        break;
                    } else {
                        seq += 1;
                        if decoded.is_empty() {
                            cache.evict(&user_key(&key));
                        }
                        for descriptor in &decoded {
                            cache.learn(descriptor);
                        }
                        (range, generation) = route_on(
                            cluster,
                            &env,
                            &sock,
                            &mut cache,
                            &mut lookup_seq,
                            process,
                            servers,
                            &key,
                            &stats,
                            keys.fallback,
                            refusers.met().then_some(deadline),
                        )
                        .await;
                        target = match cache.hint(RangeId(range)) {
                            Some(leader) if !refusers.has_refused(leader.0, range) => leader.0,
                            _ if refusers.met() => {
                                match refusers.next(&cache, range, servers, target) {
                                    Some(next) => next,
                                    None => break,
                                }
                            }
                            _ => target % servers + 1,
                        };
                    }
                }
                None => {
                    // A get can be asked again elsewhere; a write cannot.
                    if !op.is_write() && now < deadline {
                        if refusers.met() {
                            match refusers.next(&cache, range, servers, target) {
                                Some(next) => target = next,
                                None => exhausted = true,
                            }
                        } else {
                            target = target % servers + 1;
                        }
                    } else {
                        break;
                    }
                }
            }
            if exhausted {
                // D-195: K4. Every server that could take the range refused it with no
                // replica: the range is looked up at the next route. A write is
                // abandoned as pending, after its wait where it has one (K3); a get looks
                // it up now, within its deadline, under a fresh number, and goes on if
                // the lookup names a server left.
                cache.mark_stale(RangeId(range));
                if op.is_write() {
                    break;
                }
                seq += 1;
                (range, generation) = route_on(
                    cluster,
                    &env,
                    &sock,
                    &mut cache,
                    &mut lookup_seq,
                    process,
                    servers,
                    &key,
                    &stats,
                    keys.fallback,
                    Some(deadline),
                )
                .await;
                match refusers.next(&cache, range, servers, target) {
                    Some(next) => target = next,
                    None => break,
                }
            }
        }
        // D-195: K3. A write that met a refusal from a node with no replica, with a send
        // of its number that was answered otherwise or not at all, sends nothing more: it
        // waits out its deadline for its outcome from any server, and is abandoned as
        // pending if none comes. Never reached by an operation that met no such refusal, but
        // by a write that a replica refused while a send to another server is open.
        // D-249: the second case.
        if outcome.is_none()
            && op.is_write()
            && (open || (refusers.met() && !keeps_past_pending && !refusers.every_send_refused()))
            && env.clock().now() < deadline
        {
            match wait_out(
                cluster,
                &env,
                &sock,
                (process, seq),
                (target, range),
                deadline,
            )
            .await
            {
                Ok(Some(result)) => {
                    stats.lock().unwrap().returned_waiting += 1;
                    outcome = Some(result);
                }
                // Counted where the wait ends, and only once the deadline has come: a wait
                // that gave up before it is counted nowhere, which T6 asserts on.
                Ok(None) if env.clock().now() >= deadline => {
                    stats.lock().unwrap().waited_out += 1;
                }
                Ok(None) => {}
                Err(()) => return,
            }
        }
        match outcome {
            Some(result) => {
                // D-195: never a hint naming a server that refused the range with no
                // replica, which a wait's outcome from another server leaves as the
                // target.
                if !refusers.has_refused(target, range) {
                    cache.set_hint(RangeId(range), ServerId(target));
                }
                match (&op, &result) {
                    (ClientOp::Put { value, .. }, Outcome::Done) => {
                        known.insert(key, Some(value.clone()));
                    }
                    (ClientOp::Delete { .. }, Outcome::Done) => {
                        known.insert(key, None);
                    }
                    (ClientOp::Get { .. }, Outcome::Value(value)) => {
                        known.insert(key, value.clone());
                    }
                    (ClientOp::Cas { value, .. }, Outcome::Swapped(true)) => {
                        known.insert(key, Some(value.clone()));
                    }
                    _ => {}
                }
                env.trace(TraceEvent::ClientReturn {
                    client: process,
                    seq: invoked,
                    result: to_result(result),
                });
                let mut stats = stats.lock().unwrap();
                stats.completed += 1;
                if refusers.met() {
                    stats.completed_after_unheld += 1;
                }
            }
            None => {
                stats.lock().unwrap().abandoned += 1;
                cache.clear_hint(RangeId(range));
                avoid = Some(target);
                incarnation += 1;
                process = n << 32 | incarnation;
                known.clear();
            }
        }
        seq += 1;
        env.clock().sleep(OP_GAP).await;
    }
}

/// The Figure 8 driver's burst: `count` puts on [`BURST_KEY`] fired at server
/// `target` without awaiting replies, as the schedule's `n`th driver. Every
/// operation is invoked in the trace and abandoned; the checker closes each at
/// its entry's apply, with a result no client saw, or leaves it pending
/// (RAFT.md §4). The ones the doomed leader appends are the backlog the driver
/// needs; a reply, had anyone read one, would arrive only after the entry
/// applied, so never for the entries the crash cuts off.
async fn burst<E: Environment>(
    cluster: Cluster,
    env: E,
    n: u64,
    target: u64,
    range: u64,
    count: u64,
) {
    let Ok(sock) = env.net().bind(burst_addr(n)).await else {
        return;
    };
    let process = BURST | n;
    // One group's burst writes [`BURST_KEY`], as it always has. The node's writes a
    // key of the range its arm aims at, prefixed with that range's first key so
    // that the fixed map routes it there and it sorts inside the span
    // `RangeCreated` names (`node_range_of_key`). The backlog the driver needs is a
    // backlog of *that range's* log, and a burst on the wrong range would leave the
    // isolated follower's own range with nothing to catch up on.
    // PROPOSED(D-082): a driver aimed at a range writes a key of that range.
    let key = match cluster {
        Cluster::OneGroup => Bytes::from_static(BURST_KEY),
        Cluster::Node => Bytes::from(format!(
            "{}b",
            node_key_prefix(range - crate::ranges::FIRST_RANGE)
        )),
    };
    for seq in 0..count {
        let key = key.clone();
        let value = Bytes::from(format!("b{n}.{seq}"));
        env.trace(TraceEvent::ClientInvoke {
            client: process,
            seq,
            op: ClientOp::Put {
                key: key.clone(),
                value: value.clone(),
            },
        });
        let request = Request {
            client: process,
            seq,
            command: Command::Put { key, value },
        };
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
    }
}

/// The re-take driver's filling puts (D-043): `count` puts of
/// [`SPREAD_VALUE_BYTES`] bytes each, every one on its own key, fired at server
/// `target` without awaiting replies as the schedule's `n`th driver. They are
/// there for their size, not their outcome: the state machine the two clients
/// build is two keys of a dozen bytes, whose checkpoint is a single chunk and
/// whose install is over in a round trip, and nothing can be aimed at a stream
/// that short. Each key is written once and never read, so the checker's
/// per-key search sees one put that always applies, as [`burst`]'s do.
pub(crate) async fn spread<E: Environment>(env: E, n: u64, target: u64, count: u64) {
    spread_on(Cluster::OneGroup, env, n, target, SINGLE_GROUP, count).await;
}

/// The same filling puts against `cluster`, on keys of `range`.
// PROPOSED(D-082): a driver aimed at a range writes a key of that range.
pub(crate) async fn spread_on<E: Environment>(
    cluster: Cluster,
    env: E,
    n: u64,
    target: u64,
    range: u64,
    count: u64,
) {
    let Ok(sock) = env.net().bind(spread_addr(n)).await else {
        return;
    };
    let process = SPREAD | n;
    let prefix = match cluster {
        Cluster::OneGroup => String::new(),
        Cluster::Node => node_key_prefix(range - crate::ranges::FIRST_RANGE),
    };
    for seq in 0..count {
        let key = Bytes::from(format!("{prefix}f{n}.{seq}"));
        let value = Bytes::from(vec![b'f'; SPREAD_VALUE_BYTES]);
        env.trace(TraceEvent::ClientInvoke {
            client: process,
            seq,
            op: ClientOp::Put {
                key: key.clone(),
                value: value.clone(),
            },
        });
        let request = Request {
            client: process,
            seq,
            command: Command::Put { key, value },
        };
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
    }
}

/// Runs the scenario for `seed` with the schedule drawn from it, under the set
/// of bugs `variants` — a single [`Variant`](ananke_raft::core::Variant) or a
/// [`Variants`] of several
/// (D-045).
// D-045: a variant is a set.
#[must_use]
pub fn run(seed: u64, variants: impl Into<Variants>) -> Report {
    run_with(seed, Schedule::draw(seed), variants)
}

/// [`run`] as `seed` was found: the cores carry `variants` with
/// [`RAFT_AS_FOUND`](crate::RAFT_AS_FOUND) on as well, and the client carries
/// [`RANGES_AS_FOUND`](crate::RANGES_AS_FOUND). The servers of one group have no range layer, but
/// their client is the one that drives the node's ranges, so a decision that changes that client
/// moves the runs of one group too.
// D-249
#[must_use]
pub fn run_as_found(seed: u64, variants: impl Into<Variants>) -> Report {
    run_on(
        Cluster::OneGroup,
        seed,
        Schedule::draw(seed),
        crate::raft_as_found(variants),
        NodeVariants::correct(),
        crate::ranges_as_found(RangeVariants::correct()),
    )
}

/// Runs the scenario for `seed` with an explicit schedule.
// D-045: a variant is a set.
#[must_use]
pub fn run_with(seed: u64, schedule: Schedule, variants: impl Into<Variants>) -> Report {
    run_on(
        Cluster::OneGroup,
        seed,
        schedule,
        variants,
        NodeVariants::correct(),
        RangeVariants::correct(),
    )
}

/// Runs the scenario for `seed` on the node of SHARD.md §4, with four ranges on
/// every node, under the arms [`Schedule::draw_on_the_node`] keeps: the cores carry
/// `variants`, the node `node` and the range layer `range`, three sets read by three
/// layers (Q37).
// PROPOSED(D-082): the arms are shared and the node is a second cluster of them.
// D-105: the range layer's variants carried beside the node's.
#[must_use]
pub fn run_on_the_node(
    seed: u64,
    variants: impl Into<Variants>,
    node: NodeVariants,
    range: RangeVariants,
) -> Report {
    run_on(
        Cluster::Node,
        seed,
        Schedule::draw_on_the_node(seed),
        variants,
        node,
        range,
    )
}

/// Runs `schedule`'s arms against `cluster`.
///
/// One body, two clusters: which arm fires when, what it waits for and what it
/// heals is the same code whichever system is underneath, so the node's sweep and
/// the one-group sweep cannot drift apart (PROPOSED D-082).
// PROPOSED(D-082): the arms are shared and the node is a second cluster of them.
// D-105: the range layer's variants carried beside the node's.
#[must_use]
pub fn run_on(
    cluster: Cluster,
    seed: u64,
    schedule: Schedule,
    variants: impl Into<Variants>,
    node_variants: NodeVariants,
    range_variants: RangeVariants,
) -> Report {
    run_on_engine(
        |_| EngineVariant::Correct,
        cluster,
        seed,
        schedule,
        variants,
        node_variants,
        range_variants,
    )
}

/// [`run_on`], with the storage engine of server `id` under `engines(id)`. It is for a pin of a
/// broken server whose fault reached a store before the engine compared each table with its
/// entry in the manifest: with [`EngineVariant::OpenIgnoresEntry`] beside the server's own
/// variant the wrong table is installed as it was. No sweep draws it from a seed, and
/// [`run_on`] runs the correct engine.
///
/// On one group this is the engine alone. The end of a snapshot's stream compares there
/// whatever the engine does (`Assembler::verify`).
// D-233
#[must_use]
pub fn run_on_engine(
    engines: impl Fn(u64) -> EngineVariant,
    cluster: Cluster,
    seed: u64,
    schedule: Schedule,
    variants: impl Into<Variants>,
    node_variants: NodeVariants,
    range_variants: RangeVariants,
) -> Report {
    let variants = variants.into();
    let mut sim = Sim::with_panic_decoder(config_on(cluster, seed, &schedule), cluster.decoder());
    let servers: Vec<NodeId> = (0..SERVERS as usize)
        .map(|i| sim.add_node_with_clock(schedule.skews[i], schedule.drifts[i]))
        .collect();
    let clients: Vec<NodeId> = (0..CLIENTS).map(|_| sim.add_node()).collect();
    let admin = sim.add_node();
    let stats: Vec<SharedStats> = (0..CLIENTS).map(|_| SharedStats::default()).collect();
    for id in 1..=SERVERS {
        cluster.spawn_on(
            engines(id),
            &sim,
            id,
            variants,
            node_variants,
            range_variants,
        );
    }
    for (i, &node) in clients.iter().enumerate() {
        let env = sim.env(node);
        let inner = env.clone();
        let stats = stats[i].clone();
        env.spawn(
            "client",
            client_on(cluster, inner, i as u64 + 1, SERVERS, stats, range_variants),
        );
    }
    let all_but = |server: u64, client: u64| -> (Vec<NodeId>, Vec<NodeId>) {
        let side: Vec<NodeId> = vec![servers[server as usize - 1], clients[client as usize - 1]];
        let rest: Vec<NodeId> = servers
            .iter()
            .chain(clients.iter())
            .chain(std::iter::once(&admin))
            .copied()
            .filter(|n| !side.contains(n))
            .collect();
        (side, rest)
    };
    let mut isolations = Vec::new();
    // Every leader-relative arm that fired, with the range it drew: what says the
    // draw reached the arm and not just the schedule (§11, env 8).
    // PROPOSED(D-082): a leader-relative arm resolves its leader per range.
    let mut aimed: Vec<(u64, u64, Instant)> = Vec::new();
    // The range layer's checks fold on the node cluster, which traces descriptors;
    // one group traces none and is checked with an inactive checker.
    // D-097
    let mut watch = Watch {
        shard: ananke_shard::invariants::Checker::new(cluster == Cluster::Node),
        ..Watch::of(variants)
    };
    advance(&mut sim, schedule.warmup, &mut watch);
    let restart = |sim: &mut Sim, server: u64| {
        sim.restart(node_of_server(server));
        cluster.spawn_on(
            engines(server),
            sim,
            server,
            variants,
            node_variants,
            range_variants,
        );
    };
    // The lease trials: the operator hands leadership to the slowest clock, which
    // leads for a while and is then cut off with client 1; twice, so the variant's
    // catch rate is not one window's noise.
    let slowest = schedule.slowest();
    let ranges = cluster.ranges();
    let mut trials_led_by_slowest = 0;
    let mut last_heal = sim.now();
    for (n, trial) in schedule.trials.iter().enumerate() {
        if watch.stopped.is_some() {
            break;
        }
        // The operator's sequence numbers and sockets run on from trial to trial,
        // whether or not a transfer was needed: one group asks for at most one a
        // trial and keeps the numbers it always had, 0 and 1 on sockets 1 and 2,
        // with [`TERM_RAISE_ADMIN`] still past them.
        let base = n * ranges.len();
        // Every range the cluster has is handed to the slowest clock, not one of
        // them: the trial is about a lease the slow server holds while it is cut
        // off, and a node that led one range of four would leave the reading
        // client asking the other three of whoever leads them. One group has one
        // range, so this is exactly the one transfer it always sent.
        // PROPOSED(D-082): the lease trial hands over every range the node holds.
        let mut asked = false;
        for (j, &range) in ranges.iter().enumerate() {
            let leader = leader_of_range(&sim, range);
            if leader == slowest {
                continue;
            }
            asked = true;
            let env = sim.env(admin);
            let inner = env.clone();
            let seq = u64::try_from(base + j).expect("small");
            let socket = seq + 1;
            env.spawn("admin", async move {
                let Ok(sock) = inner.net().bind(admin_addr(socket)).await else {
                    return;
                };
                let request = Request {
                    client: ADMIN,
                    seq,
                    command: Command::Transfer { to: slowest },
                };
                let _ = sock
                    .send(
                        server_addr(leader),
                        cluster.encode(range, FIRST_GENERATION, request),
                    )
                    .await;
            });
        }
        if asked {
            advance(&mut sim, TRANSFER_WAIT, &mut watch);
        }
        advance(&mut sim, trial.settle, &mut watch);
        let leader = leader_of_the_cluster(&sim, cluster);
        trials_led_by_slowest += usize::from(leader == slowest);
        let (side, rest) = all_but(leader, 1);
        let from = sim.now();
        sim.partition(&side, &rest);
        advance(&mut sim, trial.isolate, &mut watch);
        sim.heal();
        isolations.push((leader, from, sim.now()));
        last_heal = sim.now();
        advance(&mut sim, TRIAL_GAP, &mut watch);
    }
    let mut bursts = 0u64;
    // The split arms' admins and what they record (D-100).
    let split_stats: Arc<Mutex<SplitStats>> = Arc::default();
    let mut splits_asked = 0u64;
    let mut fills = 0u64;
    let mut aimed_streams = 0usize;
    // How many `Fault::CrashInstalling` arms got as far as the final chunk of the
    // range they **aimed at** and crashed their victim there: the arm's firing, which
    // `SnapshotWithoutCurrentLast`'s test asserts so that a sweep which passes is
    // known to have injected the fault (PROPOSED D-086). The range was the one the
    // schedule drew beside the victim until PROPOSED D-089 aimed it at one the victim
    // lags, which is what took this from 0 of 100 seeds to a rate that carries an
    // assertion.
    let mut aimed_installs = 0usize;
    // The range each of the two stream arms aimed at, resolved against the lag its
    // victim actually has rather than drawn beside it (PROPOSED D-089).
    let mut install_aims: Vec<(u64, u64)> = Vec::new();
    let mut stream_aims: Vec<(u64, u64)> = Vec::new();
    for (i, (fault, gap)) in schedule.faults.iter().zip(schedule.gaps.iter()).enumerate() {
        if watch.stopped.is_some() {
            break;
        }
        // Which range this arm aims at (§11, env 8): its own draw on the node, and
        // the only range there is on one group. Every `leader` below is the leader
        // *of this range*, so an arm that cuts off "the leader" cuts off the one it
        // drew and not whichever range elected last.
        let aimed_range = schedule.range_of(cluster, i);
        let leader_now = |sim: &Sim| leader_of_range(sim, aimed_range);
        match fault {
            Fault::Isolate {
                server,
                client,
                for_,
            } => {
                let (side, rest) = all_but(*server, *client);
                let from = sim.now();
                sim.partition(&side, &rest);
                advance(&mut sim, *for_, &mut watch);
                sim.heal();
                isolations.push((*server, from, sim.now()));
            }
            Fault::IsolateLeader { for_ } => {
                let leader = leader_now(&sim);
                let (side, rest) = all_but(leader, 1);
                let from = sim.now();
                aimed.push((aimed_range, leader, from));
                sim.partition(&side, &rest);
                advance(&mut sim, *for_, &mut watch);
                sim.heal();
                isolations.push((leader, from, sim.now()));
            }
            Fault::OneWay { from, to, for_ } => {
                sim.block(node_of_server(*from), node_of_server(*to));
                advance(&mut sim, *for_, &mut watch);
                sim.heal();
            }
            Fault::Crash { server, down } => {
                sim.crash(node_of_server(*server));
                advance(&mut sim, *down, &mut watch);
                restart(&mut sim, *server);
            }
            Fault::CrashLeader { down } => {
                let leader = leader_now(&sim);
                aimed.push((aimed_range, leader, sim.now()));
                sim.crash(node_of_server(leader));
                advance(&mut sim, *down, &mut watch);
                restart(&mut sim, leader);
            }
            Fault::CrashInstalling {
                server,
                isolate,
                grace,
                down,
            } => {
                // The victim first falls behind the threshold and goes quiet past
                // the designation, so a stream follows the heal.
                let leader = leader_now(&sim);
                let victim = if *server == leader {
                    server % SERVERS + 1
                } else {
                    *server
                };
                let side = vec![servers[victim as usize - 1]];
                let rest: Vec<NodeId> = servers
                    .iter()
                    .chain(clients.iter())
                    .chain(std::iter::once(&admin))
                    .copied()
                    .filter(|n| *n != side[0])
                    .collect();
                let from = sim.now();
                sim.partition(&side, &rest);
                advance(&mut sim, *isolate, &mut watch);
                sim.heal();
                isolations.push((victim, from, sim.now()));
                // The aim, now the lag exists (PROPOSED D-089): a range this victim
                // is behind the leader's compacted prefix of, the drawn one where it
                // is behind that. Aiming at a range it is merely *behind* on would
                // not do — the leader feeds that follower entries and no stream ever
                // opens — and aiming at the drawn range regardless is what left this
                // arm reaching its situation on 0 of 100 seeds.
                let drawn_range = aimed_range;
                let aimed_range =
                    lagging_range(&sim, cluster, victim, schedule.range_pick(i), aimed_range);
                install_aims.push((drawn_range, aimed_range));
                if install_landing(&mut sim, &mut watch, victim, aimed_range) {
                    aimed_installs += 1;
                    advance(&mut sim, *grace, &mut watch);
                    sim.crash(node_of_server(victim));
                    advance(&mut sim, *down, &mut watch);
                    restart(&mut sim, victim);
                }
            }
            Fault::CrashAdopting {
                server,
                isolate,
                down,
                crashes,
            } => {
                // D-041: the install crash's setup, then the crashes
                // aimed at the adoption the completed install starts, each at the
                // adoption's first durable change to the store directory.
                let leader = leader_now(&sim);
                let victim = if *server == leader {
                    server % SERVERS + 1
                } else {
                    *server
                };
                let side = vec![servers[victim as usize - 1]];
                let rest: Vec<NodeId> = servers
                    .iter()
                    .chain(clients.iter())
                    .chain(std::iter::once(&admin))
                    .copied()
                    .filter(|n| *n != side[0])
                    .collect();
                let from = sim.now();
                sim.partition(&side, &rest);
                advance(&mut sim, *isolate, &mut watch);
                sim.heal();
                isolations.push((victim, from, sim.now()));
                if install_completed(&mut sim, &mut watch, victim) {
                    for _ in 0..*crashes {
                        adoption_change(&mut sim, &mut watch, victim);
                        sim.crash(node_of_server(victim));
                        advance(&mut sim, *down, &mut watch);
                        restart(&mut sim, victim);
                    }
                }
            }
            Fault::CrashRefused {
                server,
                down,
                grace,
                crashes,
            } => {
                // D-044: each round crashes the victim inside a flush
                // it has begun and not finished, so a restart that is refused
                // replays more than a memtable and the engine as built flushes
                // over the loss; a victim already sitting refused is crashed
                // after the grace instead, which is the shape seed 687 hit.
                // Every crash is another roll of the disk's dice.
                let leader = leader_now(&sim);
                let victim = if *server == leader {
                    server % SERVERS + 1
                } else {
                    *server
                };
                let mut scanned = 0;
                let mut refused: BTreeSet<u64> = BTreeSet::new();
                for _ in 0..*crashes {
                    if watch.stopped.is_some() {
                        break;
                    }
                    refreshed_refused(&sim, &mut scanned, &mut refused);
                    if refused.contains(&victim) {
                        advance(&mut sim, *grace, &mut watch);
                    } else {
                        flush_in_flight(&mut sim, &mut watch, victim);
                    }
                    sim.crash(node_of_server(victim));
                    advance(&mut sim, *down, &mut watch);
                    restart(&mut sim, victim);
                }
            }
            Fault::RetakeUnderStream {
                follower,
                fill,
                settle,
                isolate,
                freeze,
                hold,
            } => {
                // D-043: a state machine worth streaming, then the
                // install crash's setup, then the freeze that holds the leader's
                // applied index at the index the running stream is reading, then
                // both followers designated at once. See the fault's own
                // documentation for why each step is there.
                let leader = leader_now(&sim);
                fills += 1;
                {
                    let env = sim.env(admin);
                    let inner = env.clone();
                    let (n, target, puts) = (fills, leader, *fill);
                    env.spawn("spread", async move {
                        spread_on(cluster, inner, n, target, aimed_range, puts).await;
                    });
                }
                advance(&mut sim, *settle, &mut watch);
                let leader = leader_now(&sim);
                let fed = if *follower == leader {
                    follower % SERVERS + 1
                } else {
                    *follower
                };
                let alone = |server: u64| -> (Vec<NodeId>, Vec<NodeId>) {
                    let side = vec![servers[server as usize - 1]];
                    let rest: Vec<NodeId> = servers
                        .iter()
                        .chain(clients.iter())
                        .chain(std::iter::once(&admin))
                        .copied()
                        .filter(|n| *n != side[0])
                        .collect();
                    (side, rest)
                };
                let (side, rest) = alone(fed);
                let from = sim.now();
                sim.partition(&side, &rest);
                advance(&mut sim, *isolate, &mut watch);
                sim.heal();
                isolations.push((fed, from, sim.now()));
                // The same aim as the install crash's (PROPOSED D-089). The filling
                // puts above went to the drawn range, and that range wins wherever
                // the fed follower is behind its compacted prefix — which the fill
                // and the isolation together usually make true, and which is the
                // whole arm when it is. Where they did not, the arm's alternative is
                // not a smaller checkpoint but *no stream at all*, so it re-aims at
                // a range the follower does lag rather than waiting out its budget.
                let drawn_range = aimed_range;
                let aimed_range =
                    lagging_range(&sim, cluster, fed, schedule.range_pick(i), aimed_range);
                stream_aims.push((drawn_range, aimed_range));
                if stream_opened(&mut sim, &mut watch, fed, aimed_range) {
                    aimed_streams += 1;
                    // The leader's other follower away: the fed one keeps the
                    // leader's quorum alive by answering heartbeats, and there
                    // is nobody left to count.
                    let leader = leader_now(&sim);
                    let other = (1..=SERVERS)
                        .find(|&s| s != leader && s != fed)
                        .unwrap_or_else(|| fed % SERVERS + 1);
                    let (side, rest) = alone(other);
                    let from = sim.now();
                    sim.partition(&side, &rest);
                    advance(&mut sim, *freeze, &mut watch);
                    sim.heal();
                    isolations.push((other, from, sim.now()));
                    advance(&mut sim, *hold, &mut watch);
                }
            }
            Fault::StaleSender {
                server,
                one_way,
                crash_after,
                down,
            } => {
                let leader = leader_now(&sim);
                aimed.push((aimed_range, leader, sim.now()));
                let stale = if *server == leader {
                    server % SERVERS + 1
                } else {
                    *server
                };
                for other in (1..=SERVERS).filter(|&s| s != stale) {
                    sim.block(node_of_server(other), node_of_server(stale));
                }
                advance(&mut sim, *crash_after, &mut watch);
                let leader = leader_now(&sim);
                let crashed = if leader == stale { None } else { Some(leader) };
                if let Some(leader) = crashed {
                    sim.crash(node_of_server(leader));
                }
                advance(&mut sim, *down, &mut watch);
                if let Some(leader) = crashed {
                    restart(&mut sim, leader);
                }
                let spent = *crash_after + *down;
                if *one_way > spent {
                    advance(&mut sim, *one_way - spent, &mut watch);
                }
                sim.heal();
            }
            Fault::FigureEight {
                follower,
                client,
                settle,
                burst: count,
                crash_after,
                down,
                steer,
            } => {
                let leader = leader_now(&sim);
                aimed.push((aimed_range, leader, sim.now()));
                let behind = if *follower == leader {
                    follower % SERVERS + 1
                } else {
                    *follower
                };
                let (side, rest) = all_but(behind, *client);
                let from = sim.now();
                sim.partition(&side, &rest);
                advance(&mut sim, *settle, &mut watch);
                // The burst lands on whoever leads the majority side now; the
                // third server is the one kept mute after the crash.
                let leader = leader_now(&sim);
                let mute = (1..=SERVERS)
                    .find(|&s| s != leader && s != behind)
                    .expect("three servers");
                bursts += 1;
                let env = sim.env(admin);
                let inner = env.clone();
                let (n, target, puts) = (bursts, leader, *count);
                env.spawn("burst", async move {
                    burst(cluster, inner, n, target, aimed_range, puts).await;
                });
                advance(&mut sim, *crash_after, &mut watch);
                sim.crash(node_of_server(leader));
                sim.heal();
                isolations.push((behind, from, sim.now()));
                // The steering: with the mute server's sends blocked, it cannot
                // answer and the isolated follower, whose log is the shortest,
                // cannot be voted in; the restarted leader campaigns, the
                // isolated follower grants, and the backlog is re-sent to it in
                // batches.
                sim.block(node_of_server(mute), node_of_server(leader));
                sim.block(node_of_server(mute), node_of_server(behind));
                advance(&mut sim, *down, &mut watch);
                restart(&mut sim, leader);
                advance(&mut sim, *steer, &mut watch);
                sim.heal();
            }
            // D-100: a split of the aimed range, asked of its leader.
            Fault::Split { settle } => {
                let leader = leader_of_range(&sim, aimed_range);
                let key = split_key_of(aimed_range);
                let seq = SPLIT_ADMIN + splits_asked;
                splits_asked += 1;
                let stats = split_stats.clone();
                let env = sim.env(admin);
                let inner = env.clone();
                env.spawn("split", async move {
                    split_admin(cluster, inner, seq, leader, aimed_range, key, stats, false).await;
                });
                advance(&mut sim, *settle, &mut watch);
            }
            // D-100: §10's shape for `IdBlockResumed`. The node that proposed
            // the last split done, crashed and restarted, is handed the lead of a range
            // that split did not cut and asked, alone, to split it.
            Fault::SplitFromRestarted { down, settle } => {
                let (proposer, cut) = {
                    let stats = split_stats.lock().unwrap();
                    (stats.proposer, stats.range)
                };
                let (Some(proposer), Some(cut)) = (proposer, cut) else {
                    // No split is done yet, so there is no block a restart could
                    // resume from: the arm is a wait, counted as not reached.
                    //
                    // The `continue` skips `last_heal` and the gap **deliberately**
                    // (D-120, issue #147). The arm asks nothing of the cluster
                    // — no split, no crash, no transfer — so it has no moment of its own
                    // to date `last_heal` from, and a gap is the quiet after a fault,
                    // which this settle already was.
                    //
                    // What it is *not* is a return to the last real heal, and the reason
                    // for the `continue` must not pretend otherwise (#196's review, B2).
                    // `Schedule::draw_on_the_node` inserts `Fault::Split` at `at` and
                    // this arm at `after >= at + 1`, so every node schedule carries a
                    // split arm before this one and the loop reaches this one only by
                    // having run it; on 377 of the first thousand node schedules that
                    // split arm is the one immediately before: `last_heal` is then its
                    // end, set at the loop's foot whether its split was done, refused or
                    // unanswered, and a split is no heal. That imprecision is the split
                    // arm's, it is not #147's question, and nothing here changes it.
                    //
                    // What this `continue` keeps out is only this arm's own gap and
                    // settle *on top of* that. Setting `last_heal` here, as the arms
                    // that ask something of the cluster do below, can only start the
                    // liveness readings' clock later than the arm before it already
                    // starts it, with no fault of this arm's to answer for the
                    // allowance, leaving the first of the recovery unread. So the kept
                    // reading is the nearer of the two to the last real heal, never the
                    // further. D-102 measured the move at ten thousand node seeds as
                    // losing 47 of `SharedSnapshotDir`'s uniform liveness catches and
                    // winning 2 — it is not a superset either way — and moving no verdict
                    // of the correct node. A looser reading, not a fix.
                    // D-120: the no-split branch is the arm's settle alone.
                    advance(&mut sim, *settle, &mut watch);
                    continue;
                };
                sim.crash(node_of_server(proposer));
                advance(&mut sim, *down, &mut watch);
                restart(&mut sim, proposer);
                let range = if aimed_range == cut {
                    cluster
                        .ranges()
                        .into_iter()
                        .find(|r| *r != cut)
                        .expect("a second user range")
                } else {
                    aimed_range
                };
                // Asks whoever leads the range to hand it to the proposer, and says whether it
                // asked: not where the proposer leads.
                let ask = |sim: &mut Sim, asked: &mut u64| {
                    let leader = leader_of_range(sim, range);
                    if leader == proposer {
                        return false;
                    }
                    let seq = SPLIT_ADMIN + *asked;
                    *asked += 1;
                    let env = sim.env(admin);
                    let inner = env.clone();
                    env.spawn("transfer", async move {
                        let Ok(sock) = inner.net().bind(admin_addr(seq)).await else {
                            return;
                        };
                        let request = Request {
                            client: ADMIN,
                            seq,
                            command: Command::Transfer { to: proposer },
                        };
                        let _ = sock
                            .send(
                                server_addr(leader),
                                cluster.encode(range, FIRST_GENERATION, request),
                            )
                            .await;
                    });
                    true
                };
                // A leader gives a hand-over up after one election timeout, and a server that
                // has just come back seldom has the whole log by then. So the operator asks
                // again, until the proposer has led once. A leader as found kept at it for as
                // long as it led, and there the operator asks once.
                // D-250: a leader takes no new write while it hands over.
                let once = variants.contains(Variant::WritesDuringAHandOver);
                let mut wanted = leader_of_range(&sim, range) != proposer;
                if wanted && once {
                    wanted = false;
                    ask(&mut sim, &mut splits_asked);
                    advance(&mut sim, TRANSFER_WAIT, &mut watch);
                }
                if wanted {
                    advance_asking(&mut sim, TRANSFER_WAIT, &mut watch, &mut wanted, |sim| {
                        ask(sim, &mut splits_asked)
                    });
                }
                let key = split_key_of(range);
                let seq = SPLIT_ADMIN + splits_asked;
                splits_asked += 1;
                let stats = split_stats.clone();
                let env = sim.env(admin);
                let inner = env.clone();
                env.spawn("split", async move {
                    split_admin(cluster, inner, seq, proposer, range, key, stats, true).await;
                });
                advance_asking(&mut sim, *settle, &mut watch, &mut wanted, |sim| {
                    ask(sim, &mut splits_asked)
                });
            }
            Fault::IsolateOnTermRaise {
                tries,
                isolate,
                quiet,
            } => {
                // PROPOSED(D-050): a transfer's campaign raises the third
                // server's term, and the isolation starts at the end of the slice
                // its message was delivered in, inside whatever persist the
                // server was running.
                for n in 0..*tries {
                    if watch.stopped.is_some() {
                        break;
                    }
                    let leader = leader_now(&sim);
                    let target = leader % SERVERS + 1;
                    let third = target % SERVERS + 1;
                    {
                        let env = sim.env(admin);
                        let inner = env.clone();
                        let seq = TERM_RAISE_ADMIN + n;
                        env.spawn("admin", async move {
                            let Ok(sock) = inner.net().bind(admin_addr(seq)).await else {
                                return;
                            };
                            let request = Request {
                                client: ADMIN,
                                seq,
                                command: Command::Transfer { to: target },
                            };
                            let _ = sock
                                .send(
                                    server_addr(leader),
                                    cluster.encode(aimed_range, FIRST_GENERATION, request),
                                )
                                .await;
                        });
                    }
                    if term_raise_delivered(&mut sim, &mut watch, third) {
                        let side = vec![servers[third as usize - 1]];
                        let rest: Vec<NodeId> = servers
                            .iter()
                            .chain(clients.iter())
                            .chain(std::iter::once(&admin))
                            .copied()
                            .filter(|n| *n != side[0])
                            .collect();
                        let from = sim.now();
                        sim.partition(&side, &rest);
                        advance(&mut sim, *isolate, &mut watch);
                        sim.heal();
                        isolations.push((third, from, sim.now()));
                    }
                    advance(&mut sim, *quiet, &mut watch);
                }
            }
        }
        last_heal = sim.now();
        advance(&mut sim, *gap, &mut watch);
    }
    if watch.stopped.is_none() {
        advance(&mut sim, schedule.settle, &mut watch);
    }
    // Where the run stopped, read off the simulator: each budgeted wait above returns
    // when its event lands, and an arm skips its tail when its wait ran out, so the
    // schedule's total is not this (D-102).
    let ended = sim.now();
    let records = sim.trace();
    let refused: Vec<(u64, String)> = records
        .iter()
        .filter_map(|r| match &r.event {
            TraceEvent::RaftRefused { server, reason } => Some((*server, reason.clone())),
            _ => None,
        })
        .collect();
    let history = History::from_trace(&records);
    let mut clients_total = ClientStats::default();
    for s in &stats {
        clients_total.add(&s.lock().unwrap());
    }
    Report {
        seed,
        variants,
        policy: sim.policy(),
        schedule,
        run: sim.run_header(),
        records,
        last_heal,
        ended,
        isolations,
        trials_led_by_slowest,
        aimed_streams,
        aimed_installs,
        install_aims,
        stream_aims,
        refused,
        stopped: watch.stopped,
        history,
        clients: clients_total,
        ranges: cluster.hosted(),
        key_range: cluster.key_range(),
        cluster,
        aimed,
        splits: split_stats.lock().unwrap().clone(),
    }
}

/// What the sliced advance watches for.
pub(crate) struct Watch {
    slices: u32,
    pub(crate) stopped: Option<String>,
    /// Whether the checkers fold at all, and so whether a violation can stop the run: off
    /// for a run taken to its end, so that a check about time can be read of a variant
    /// another check would have stopped first (`shard::run_to_the_end`).
    // D-113
    pub(crate) stops: bool,
    /// The safety checks, one checker for the whole run with the state of each
    /// check kept across looks, so a look costs only the records since the last
    /// one (D-046).
    checker: invariants::Checker,
    /// The range layer's checks — SHARD.md §8's 7 to 10 and 14 to 25, of them 15 only in a
    /// watch from [`Watch::for_moves`] — fed the same records at the same looks (Q40).
    /// Inactive on one group.
    // D-097
    shard: ananke_shard::invariants::Checker,
    /// How many trace records the checker has been fed.
    checked: usize,
}

impl Watch {
    /// A watch over a run whose cores carry `variants`, which say what the commit check asks
    /// ([`crate::judging`]). The range layer's checks do not fold.
    // D-212
    pub(crate) fn of(variants: Variants) -> Self {
        Self {
            slices: 0,
            stopped: None,
            stops: true,
            checker: crate::judging(invariants::Checker::new(SERVERS as usize), variants),
            shard: ananke_shard::invariants::Checker::new(false),
            checked: 0,
        }
    }

    /// [`Self::of`] with the range layer's checks folding, as the node's traces need, check 15
    /// among them: the sharded sweep's.
    // D-168
    pub(crate) fn for_moves(variants: Variants) -> Self {
        Self {
            shard: ananke_shard::invariants::Checker::for_moves(),
            ..Self::of(variants)
        }
    }

    /// Folds what the trace holds past the last look, handing it to `read` first, and stops
    /// the run at a violation.
    pub(crate) fn look(&mut self, sim: &Sim, read: impl FnOnce(&[TraceRecord])) {
        let records = sim.trace_from(self.checked);
        self.checked += records.len();
        read(&records);
        if !self.stops {
            return;
        }
        self.checker.extend(crate::traced(&records));
        if let Err(violation) = self.checker.verdict() {
            self.stopped = Some(format!("{violation} (at {:?})", sim.now()));
            return;
        }
        self.shard.extend(&records);
        if let Err(violation) = self.shard.verdict() {
            self.stopped = Some(format!("{violation} (at {:?})", sim.now()));
        }
    }
}

/// Advances the run in small slices until `victim` receives the final chunk of a
/// snapshot stream, or [`INSTALL_WAIT_BUDGET`] runs out: the moment
/// [`Fault::CrashInstalling`] aims its crash at. The safety checks are skipped
/// inside the small slices — the next ordinary [`advance`] feeds them everything
/// since its last look — but the trace cap still stops a runaway. The watch reads
/// the records since its own last look rather than a copy of the whole trace, for
/// the reason the checker keeps its state (D-046).
fn install_landing(sim: &mut Sim, watch: &mut Watch, victim: u64, of: u64) -> bool {
    if watch.stopped.is_some() {
        return false;
    }
    let step = Duration::from_millis(5);
    let mut payloads: BTreeMap<ananke_env::MessageId, Bytes> = BTreeMap::new();
    // Only deliveries from here on count: a done-chunk of some earlier stream
    // must not draw the crash. Sends are scanned a slice further back, so a
    // chunk sent just before the watch began still decodes when it lands.
    let mut scanned = sim.trace_len();
    for record in sim.trace_from(scanned.saturating_sub(2000)).iter().rev() {
        if let TraceEvent::MessageSent { id, payload, .. } = &record.event {
            payloads.entry(*id).or_insert_with(|| payload.clone());
        }
    }
    let mut waited = Duration::ZERO;
    while waited < INSTALL_WAIT_BUDGET {
        sim.run_for(step);
        waited += step;
        let len = sim.trace_len();
        if len > TRACE_CAP {
            watch.stopped = Some(format!(
                "runaway: {len} trace records by {:?}, over the cap of {TRACE_CAP}",
                sim.now()
            ));
            return false;
        }
        let records = sim.trace_from(scanned);
        scanned += records.len();
        for record in &records {
            match &record.event {
                TraceEvent::MessageSent { id, payload, .. } => {
                    payloads.insert(*id, payload.clone());
                }
                TraceEvent::MessageDelivered { id, to, .. } => {
                    // The final chunk **of the range this arm drew**, not of whichever
                    // range's stream landed first. A node feeds four ranges to one
                    // follower at once, so a range-blind watch would crash the victim
                    // at some other range's install and the arm would be aiming at
                    // nothing (PROPOSED D-086). On one group `of` is the only range
                    // there is and this is the watch it always was.
                    if server_of(*to) == Some(victim)
                        && let Some(payload) = payloads.get(id)
                        && messages_of(payload).into_iter().any(|(range, message)| {
                            range == of
                                && matches!(message, Message::InstallSnapshot { done: true, .. })
                        })
                    {
                        return true;
                    }
                }
                _ => {}
            }
        }
    }
    false
}

/// Advances the run in small slices until `victim` traces a snapshot install
/// complete (`RaftSnapshot { taken: false }`, the event that precedes the
/// adoption at its next incarnation's start), or [`INSTALL_WAIT_BUDGET`] runs
/// out: the moment [`Fault::CrashAdopting`] measures its crash from. Only records
/// from here on count: the victim was not restarted since the heal, so no
/// restart's restatement can stand in for the completion. As with
/// [`install_landing`], the safety checks are skipped inside the small slices, the
/// watch reads only the records since its last look (D-046) and the trace
/// cap still stops a runaway. (D-041).
fn install_completed(sim: &mut Sim, watch: &mut Watch, victim: u64) -> bool {
    if watch.stopped.is_some() {
        return false;
    }
    let step = Duration::from_millis(5);
    let mut scanned = sim.trace_len();
    let mut waited = Duration::ZERO;
    while waited < INSTALL_WAIT_BUDGET {
        sim.run_for(step);
        waited += step;
        let len = sim.trace_len();
        if len > TRACE_CAP {
            watch.stopped = Some(format!(
                "runaway: {len} trace records by {:?}, over the cap of {TRACE_CAP}",
                sim.now()
            ));
            return false;
        }
        let records = sim.trace_from(scanned);
        scanned += records.len();
        if records.iter().any(|r| {
            matches!(
                &r.event,
                TraceEvent::RaftSnapshot {
                    server,
                    taken: false,
                    ..
                } if *server == victim
            )
        }) {
            return true;
        }
    }
    false
}

/// Advances the run in small slices until a leader opens a snapshot stream to
/// `victim` ([`TraceEvent::RaftSnapshotStreams`]), or [`STREAM_WAIT_BUDGET`]
/// runs out: the moment [`Fault::RetakeUnderStream`] freezes the leader's
/// applied index at. Only openings from here on count — the victim was cut off
/// until the heal just before, so no earlier stream of the run can stand in for
/// this one. As with [`install_landing`], the safety folds are skipped inside
/// the small slices and the trace cap still stops a runaway. (D-043).
fn stream_opened(sim: &mut Sim, watch: &mut Watch, victim: u64, of: u64) -> bool {
    if watch.stopped.is_some() {
        return false;
    }
    let step = Duration::from_millis(5);
    let mut scanned = sim.trace_len();
    let mut waited = Duration::ZERO;
    while waited < STREAM_WAIT_BUDGET {
        sim.run_for(step);
        waited += step;
        let len = sim.trace_len();
        if len > TRACE_CAP {
            watch.stopped = Some(format!(
                "runaway: {len} trace records by {:?}, over the cap of {TRACE_CAP}",
                sim.now()
            ));
            return false;
        }
        let records = sim.trace_from(scanned);
        scanned += records.len();
        // The opening of a stream **of the range this arm drew** (PROPOSED D-086):
        // the freeze that follows holds the leader's applied index of *that* range at
        // the index the running stream is reading, and a stream of another range is
        // not the one it is about.
        if records.iter().any(|r| {
            matches!(
                &r.event,
                TraceEvent::RaftSnapshotStreams { to, range, .. } if *to == victim && *range == of
            )
        }) {
            return true;
        }
    }
    false
}

/// Advances the run in slices of [`TERM_RAISE_STEP`] until a message from a server
/// carrying a term above `victim`'s last traced term is delivered to `victim`, or
/// [`TERM_RAISE_WAIT_BUDGET`] runs out: the moment [`Fault::IsolateOnTermRaise`]
/// cuts it off at. A term the victim adopted but has not yet traced still reads as
/// above, which costs a round its aim and nothing else. As with [`install_landing`],
/// the safety folds are skipped inside the small slices, the watch reads only the
/// records since its last look (D-046) and the trace cap still stops a runaway.
// PROPOSED(D-050): a term's record carries when the message its step took was
// received.
fn term_raise_delivered(sim: &mut Sim, watch: &mut Watch, victim: u64) -> bool {
    if watch.stopped.is_some() {
        return false;
    }
    let mut term = sim
        .trace()
        .iter()
        .rev()
        .find_map(|r| match &r.event {
            TraceEvent::RaftTerm { server, term, .. } if *server == victim => Some(*term),
            _ => None,
        })
        .unwrap_or(0);
    let mut payloads: BTreeMap<ananke_env::MessageId, Bytes> = BTreeMap::new();
    let mut scanned = sim.trace_len();
    for record in sim.trace_from(scanned.saturating_sub(2000)).iter().rev() {
        if let TraceEvent::MessageSent { id, payload, .. } = &record.event {
            payloads.entry(*id).or_insert_with(|| payload.clone());
        }
    }
    let mut waited = Duration::ZERO;
    while waited < TERM_RAISE_WAIT_BUDGET {
        sim.run_for(TERM_RAISE_STEP);
        waited += TERM_RAISE_STEP;
        let len = sim.trace_len();
        if len > TRACE_CAP {
            watch.stopped = Some(format!(
                "runaway: {len} trace records by {:?}, over the cap of {TRACE_CAP}",
                sim.now()
            ));
            return false;
        }
        let records = sim.trace_from(scanned);
        scanned += records.len();
        for record in &records {
            match &record.event {
                TraceEvent::MessageSent { id, payload, .. } => {
                    payloads.insert(*id, payload.clone());
                }
                TraceEvent::RaftTerm {
                    server, term: now, ..
                } if *server == victim => term = *now,
                TraceEvent::MessageDelivered { id, from, to, .. }
                    if server_of(*to) == Some(victim) && server_of(*from).is_some() =>
                {
                    if let Some(payload) = payloads.get(id)
                        && let Ok(frame) = Frame::decode(payload.clone())
                        && frame.message.term() > term
                    {
                        return true;
                    }
                }
                _ => {}
            }
        }
    }
    false
}

/// Reads the trace from `scanned` on into `refused`, the servers sitting refused
/// for lost state: refused ([`TraceEvent::RaftRefused`]) with no restatement
/// since, however long ago, since a refused server comes back only through an
/// install (RAFT.md §3). What [`Fault::CrashRefused`] asks of its victim before
/// each round. (D-044).
fn refreshed_refused(sim: &Sim, scanned: &mut usize, refused: &mut BTreeSet<u64>) {
    let records = sim.trace_from(*scanned);
    *scanned += records.len();
    for record in &records {
        match &record.event {
            TraceEvent::RaftRefused { server, .. } => {
                refused.insert(*server);
            }
            TraceEvent::RaftRecovered { server, .. } => {
                refused.remove(server);
            }
            _ => {}
        }
    }
}

/// Advances the run in small slices until `victim` has rotated a memtable and
/// not yet flushed it, or [`FLUSH_WAIT_BUDGET`] runs out: the moment
/// [`Fault::CrashRefused`] crashes it. A flush writes and syncs its table, then
/// the manifest that lists it, then switches `CURRENT`; until that switch the
/// manifest in force is the older one, so a crash inside the flush leaves a log
/// tail of two memtables rather than one, and the open after it replays enough
/// to fill a memtable and rotate it. That rotation is what gives the engine as
/// built something to flush over a refusal with, which is the laundering
/// D-044 stops. The safety folds are skipped inside the small slices,
/// as in [`install_landing`], and the trace cap still stops a runaway.
/// (D-044).
fn flush_in_flight(sim: &mut Sim, watch: &mut Watch, victim: u64) {
    if watch.stopped.is_some() {
        return;
    }
    let node = node_of_server(victim);
    let step = Duration::from_millis(5);
    let mut scanned = sim.trace_len();
    let mut pending: BTreeSet<u64> = BTreeSet::new();
    let mut waited = Duration::ZERO;
    while waited < FLUSH_WAIT_BUDGET {
        sim.run_for(step);
        waited += step;
        let len = sim.trace_len();
        if len > TRACE_CAP {
            watch.stopped = Some(format!(
                "runaway: {len} trace records by {:?}, over the cap of {TRACE_CAP}",
                sim.now()
            ));
            return;
        }
        let records = sim.trace_from(scanned);
        scanned += records.len();
        for record in &records {
            if record.node != Some(node) {
                continue;
            }
            match &record.event {
                TraceEvent::MemtableRotated { memtable, .. } => {
                    pending.insert(*memtable);
                }
                TraceEvent::MemtableFlushed { memtable, .. } => {
                    pending.remove(memtable);
                }
                _ => {}
            }
        }
        if !pending.is_empty() {
            return;
        }
    }
}

/// A name the store proper is made of, as the adoption sees it: `CURRENT`, a
/// table, a log segment or a manifest — not the marker, not a checkpoint or the
/// staging directory. (D-041).
fn store_name(name: &std::path::Path) -> bool {
    name.to_str().is_some_and(|n| {
        n == "CURRENT" || n.ends_with(".sst") || n.ends_with(".wal") || n.starts_with("MANIFEST-")
    })
}

/// Advances the run in small slices until the adoption running on `victim`
/// makes its first durable change to the server's store directory — every store
/// file that was durable when the watch began gone, or one that was not there
/// synced in, whichever comes first — or [`ADOPTION_WAIT_BUDGET`] runs out: the
/// moment [`Fault::CrashAdopting`] crashes it. A directory with no store file
/// durable at all, which only the as-built adoption leaves behind, is given
/// [`EMPTY_STORE_DELAY`] instead. The safety folds are skipped inside the small
/// slices, as in [`install_landing`], and the trace cap still stops a runaway.
/// (D-041).
fn adoption_change(sim: &mut Sim, watch: &mut Watch, victim: u64) {
    if watch.stopped.is_some() {
        return;
    }
    let node = node_of_server(victim);
    let dir = std::path::Path::new(DIR);
    let durable = |sim: &Sim| -> BTreeSet<PathBuf> {
        sim.durable_names(node, dir)
            .into_iter()
            .filter(|n| store_name(n))
            .collect()
    };
    let before = durable(sim);
    // PROPOSED(D-052): the namespace is read again only once it may have changed;
    // between two equal versions it is the namespace this watch last looked at,
    // which did not end the watch.
    let mut seen = sim.durable_version(node);
    let step = Duration::from_micros(250);
    let budget = if before.is_empty() {
        EMPTY_STORE_DELAY
    } else {
        ADOPTION_WAIT_BUDGET
    };
    let mut waited = Duration::ZERO;
    while waited < budget {
        sim.run_for(step);
        waited += step;
        let len = sim.trace_len();
        if len > TRACE_CAP {
            watch.stopped = Some(format!(
                "runaway: {len} trace records by {:?}, over the cap of {TRACE_CAP}",
                sim.now()
            ));
            return;
        }
        if before.is_empty() {
            continue;
        }
        let version = sim.durable_version(node);
        if version == seen {
            continue;
        }
        seen = version;
        let now = durable(sim);
        let old_gone = before.iter().all(|n| !now.contains(n));
        let new_synced = now.iter().any(|n| !before.contains(n));
        if old_gone || new_synced {
            return;
        }
    }
}

/// Runs the simulation for `duration` in slices of [`SLICE`], running the safety
/// checks every [`CHECK_EVERY`] slices and stopping at the first violation, or at
/// [`TRACE_CAP`] records. A buggy server can make the cluster do unbounded work, a
/// follower that truncates on every append re-fetching its tail forever, and a run
/// must still end with a verdict.
///
/// One [`invariants::Checker`] serves the whole run and is fed only the records
/// since the last look, so a look costs its own new events and a run costs its
/// trace once rather than once per look (D-046). What it reports is what
/// folding every check over the whole trace reports, in the same words:
/// `the_incremental_checker_agrees_with_the_fold_over_the_whole_trace` asserts it
/// over a hundred seeds, and [`Report::check`] folds from the first record again at
/// the end of every run.
fn advance(sim: &mut Sim, duration: Duration, watch: &mut Watch) {
    advance_with(sim, duration, watch, |watch, sim| watch.look(sim, |_| {}));
}

/// Advances by `duration`. While something is `wanted`, `ask` is called at the start and after each
/// [`SPLIT_RETRY`] of it. It says whether it had anything left to ask for, and the first time that it
/// had not ends the asking.
// D-250: a leader takes no new write while it hands over.
fn advance_asking(
    sim: &mut Sim,
    duration: Duration,
    watch: &mut Watch,
    wanted: &mut bool,
    mut ask: impl FnMut(&mut Sim) -> bool,
) {
    let mut left = duration;
    while !left.is_zero() {
        *wanted = *wanted && ask(sim);
        let step = if *wanted { left.min(SPLIT_RETRY) } else { left };
        advance(sim, step, watch);
        left -= step;
    }
}

/// The sliced advance, with `look` as what every [`CHECK_EVERY`] slices do.
pub(crate) fn advance_with(
    sim: &mut Sim,
    duration: Duration,
    watch: &mut Watch,
    mut look: impl FnMut(&mut Watch, &Sim),
) {
    if watch.stopped.is_some() {
        return;
    }
    let mut left = duration;
    while left > Duration::ZERO {
        let step = left.min(SLICE);
        sim.run_for(step);
        left -= step;
        watch.slices += 1;
        let len = sim.trace_len();
        if len > TRACE_CAP {
            watch.stopped = Some(format!(
                "runaway: {len} trace records by {:?}, over the cap of {TRACE_CAP}",
                sim.now()
            ));
            return;
        }
        if watch.slices.is_multiple_of(CHECK_EVERY) {
            look(watch, sim);
            if watch.stopped.is_some() {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    //! The checks' reasoning on records written by hand: each shape a removal can
    //! take, and the "every" in D-050's excuse.

    use super::*;
    use ananke_env::Decision;
    use ananke_raft::node::SINGLE_GROUP;
    use ananke_raft::{Configuration, Entry, Input, Output, Payload, Raft, Role};
    use std::collections::VecDeque;

    fn ms(n: u64) -> Instant {
        Instant::from_nanos(n * 1_000_000)
    }

    fn record(at: Instant, decided: Instant, node: Option<u64>, event: TraceEvent) -> TraceRecord {
        TraceRecord {
            at,
            decided,
            node: node.map(|n| NodeId::new(u32::try_from(n).expect("small"))),
            event,
        }
    }

    fn term(server: u64, term: u64, role: &'static str, received: Option<Decision>) -> TraceEvent {
        TraceEvent::RaftTerm {
            server,
            range: SINGLE_GROUP,
            term,
            role,
            received,
        }
    }

    /// A stamp at `at`, taken the only way code outside `ananke-env` can: from a
    /// simulated node at that instant.
    fn stamp(at: Instant) -> Decision {
        let mut sim = Sim::new(SimConfig::new(0));
        let node = sim.add_node();
        sim.run_until(at);
        sim.env(node).decision()
    }

    /// [`server_of`] reads [`server_addr`] backwards for every server that a run can have, and
    /// takes no address of a client, an operator or a driver for a server's.
    // D-166
    #[test]
    fn an_address_names_its_server_however_many_there_are() {
        for id in 1..=u64::from(u8::MAX) {
            assert_eq!(server_of(server_addr(id)), Some(id));
        }
        for n in [1, 4, u64::from(u8::MAX)] {
            for addr in [client_addr(n), admin_addr(n), burst_addr(n), spread_addr(n)] {
                assert_eq!(server_of(addr), None, "{addr}");
            }
        }
        let mut elsewhere = server_addr(4);
        elsewhere.set_port(7001);
        assert_eq!(server_of(elsewhere), None);
        assert_eq!(server_of(SocketAddr::from(([10, 0, 0, 0], 7000))), None);
        assert_eq!(server_of(SocketAddr::from(([0_u8; 16], 7000))), None);
    }

    /// A report around `records` and `isolations`, three servers whose clocks run
    /// true, so each server's timer bound is 400 ms.
    /// The cross-range hold fold, on records built by hand: it counts a wait across
    /// ranges, it counts nothing across a crash, and it counts nothing at all within
    /// one range.
    ///
    /// Both clauses were mutated and only one was caught by the sweeps. Dropping the
    /// crash windows moved the maximum this fold reports from 572.9 ms to 178.6 ms —
    /// the figure §12 sends to the owner — and dropping `of != range` moved the count
    /// from 5 317 waits to 54 808 and the median from 2.07 ms to 2.50 ms **with every
    /// test still green**, because both figures are printed and neither is asserted.
    /// A number that goes to the owner needs an oracle of its own, and a sweep cannot
    /// be it: this is that oracle.
    // PROPOSED(D-082): how long one range's applies hold the node's others.
    #[test]
    fn the_hold_fold_counts_a_wait_across_ranges_and_nothing_across_a_crash() {
        let commit = |server, range, index| TraceEvent::RaftCommit {
            server,
            range,
            term: 1,
            index,
        };
        let apply = |server, range, index| TraceEvent::RaftApply {
            server,
            range,
            index,
            entry_term: 1,
            hash: 0,
            key: None,
            effect: ApplyEffect::None,
        };
        let held = |records: Vec<TraceRecord>| {
            let (holds, dropped) = report(records, Vec::new()).cross_range_apply_holds_counted();
            (holds, dropped)
        };

        // Range 3's index 1 is committed at 10 ms; range 2 applies at 20 ms and again
        // at 40 ms; range 3 applies at 60 ms. Its wait ran through the job that ended
        // at 40 ms, so the hold is 40 − 20 = 20 ms.
        let across = vec![
            record(ms(10), ms(10), Some(1), commit(1, 3, 1)),
            record(ms(20), ms(20), Some(1), apply(1, 2, 1)),
            record(ms(40), ms(40), Some(1), apply(1, 2, 2)),
            record(ms(60), ms(60), Some(1), apply(1, 3, 1)),
        ];
        let (holds, dropped) = held(across.clone());
        assert_eq!(
            (holds.as_slice(), dropped),
            (&[Duration::from_millis(20)][..], 0),
            "a wait across ranges is one hold of the job it waited through"
        );

        // The same trace with the node crashing inside the window: not a hold at all,
        // and counted as dropped rather than passed over.
        let mut crashed = across.clone();
        crashed.insert(
            2,
            record(
                ms(25),
                ms(25),
                Some(1),
                TraceEvent::NodeCrashed {
                    node: NodeId::new(1),
                },
            ),
        );
        let (holds, dropped) = held(crashed);
        assert_eq!(
            (holds.as_slice(), dropped),
            (&[][..], 1),
            "a window the node spent crashed in is not one range holding another"
        );

        // One range applying three times in a row holds nothing: there is no other
        // range's job in the window, and a fold that counted this would report a
        // range's own apply latency as a cross-range hold.
        let alone = vec![
            record(ms(10), ms(10), Some(1), commit(1, 2, 3)),
            record(ms(20), ms(20), Some(1), apply(1, 2, 1)),
            record(ms(40), ms(40), Some(1), apply(1, 2, 2)),
            record(ms(60), ms(60), Some(1), apply(1, 2, 3)),
        ];
        let (holds, dropped) = held(alone);
        assert_eq!(
            (holds.as_slice(), dropped),
            (&[][..], 0),
            "one range's own applies are not a hold by another range"
        );

        // And a wait on another *node* is not this node's: the fold is per node.
        let elsewhere = vec![
            record(ms(10), ms(10), Some(2), commit(2, 3, 1)),
            record(ms(20), ms(20), Some(1), apply(1, 2, 1)),
            record(ms(40), ms(40), Some(1), apply(1, 2, 2)),
            record(ms(60), ms(60), Some(2), apply(2, 3, 1)),
        ];
        let (holds, dropped) = held(elsewhere);
        assert_eq!(
            (holds.as_slice(), dropped),
            (&[][..], 0),
            "a hold is one node's apply task holding its own ranges"
        );
    }

    fn report(records: Vec<TraceRecord>, isolations: Vec<(u64, Instant, Instant)>) -> Report {
        let sim = Sim::new(SimConfig::new(0));
        let schedule = Schedule::term_raise_behind_a_step(0);
        // A hand-built run stops where its schedule's total says, 3.9 s: what every
        // case below was written against while the end was read off the schedule
        // (D-102). A case about the two differing sets `ended` itself.
        let ended = Instant::default() + schedule.total();
        Report {
            seed: 0,
            variants: Variants::from(Variant::Correct),
            policy: Policy::Uniform,
            schedule,
            records,
            run: sim.run_header(),
            last_heal: Instant::from_nanos(0),
            ended,
            isolations,
            trials_led_by_slowest: 0,
            aimed_streams: 0,
            aimed_installs: 0,
            install_aims: Vec::new(),
            stream_aims: Vec::new(),
            refused: Vec::new(),
            stopped: None,
            history: History::default(),
            clients: ClientStats::default(),
            ranges: (SINGLE_GROUP..SINGLE_GROUP + 4).collect(),
            key_range: range_of_key,
            cluster: Cluster::OneGroup,
            aimed: Vec::new(),
            splits: SplitStats::default(),
        }
    }

    fn refused(server: u64) -> TraceEvent {
        TraceEvent::RaftRefused {
            server,
            reason: "a table the manifest names is gone".to_owned(),
        }
    }

    fn replica_refused(server: u64, range: u64) -> TraceEvent {
        TraceEvent::RaftReplicaRefused { server, range }
    }

    fn vote(server: u64) -> TraceEvent {
        TraceEvent::RaftVote {
            server,
            range: SINGLE_GROUP,
            term: 1,
            candidate: 2,
            granted: true,
            pre: false,
        }
    }

    /// The durability replay's first gap, which the decision replay must not make.
    fn removed_gap(report: &Report) -> TimerGap {
        assert!(report.timers_fire_by(RecordTime::Decided).is_ok());
        let gap = report
            .timer_gaps_by(TimerResets::ALL, RecordTime::Durable)
            .first()
            .copied()
            .expect("a gap by durability time");
        assert_eq!(
            report.timers_fire_by(RecordTime::Durable),
            Err(gap.violation())
        );
        gap
    }

    /// Where the node takes a core for a live install of the one range, at `at`.
    fn install_hold(at: Instant) -> TraceRecord {
        let event = TraceEvent::RaftSnapshotHeld {
            server: 1,
            range: SINGLE_GROUP,
        };
        record(at, at, Some(1), event)
    }

    /// Where it lets that core go with no switch, a hold taken at `from`.
    fn install_released(from: Instant, at: Instant) -> TraceRecord {
        let event = TraceEvent::RaftSnapshotReleased {
            server: 1,
            range: SINGLE_GROUP,
        };
        record(at, from, Some(1), event)
    }

    /// A hold of an install may last [`INSTALL_HOLD_TIMEOUTS`] and no longer, however it ends: at
    /// the switch, let go with no switch, in a crash, or with the run. A node that takes it a second
    /// time and never said that it had let it go has held the core all the while. Until a hold's
    /// start had a record, a hold that a crash or the run's end cut was read as a core that runs,
    /// and the check named a correct node (#376).
    // D-237
    #[test]
    fn a_hold_of_an_install_is_asked_for_its_length_however_it_ends() {
        let (from, bound) = (ms(100), election_max() * INSTALL_HOLD_TIMEOUTS);
        let crash = |at| {
            let node = NodeId::new(1);
            record(at, at, Some(1), TraceEvent::NodeCrashed { node })
        };
        /// The records with which a hold ends at an instant.
        type EndsAt<'a> = &'a dyn Fn(Instant) -> Vec<TraceRecord>;
        // Whether the check before this one named such a hold, at any length.
        const NAMED: bool = true;
        const UNNAMED: bool = false;
        let again = from + bound / 2;
        let ends: [(HoldEnd, bool, EndsAt<'_>); 5] = [
            (HoldEnd::Switched, UNNAMED, &|at| {
                live_install(from, at, 1, SINGLE_GROUP)
            }),
            (HoldEnd::Released, UNNAMED, &|at| {
                vec![install_released(from, at)]
            }),
            // Taken a second time halfway, with no word that the node had let it go.
            (HoldEnd::Released, NAMED, &|at| {
                vec![install_hold(again), install_released(again, at)]
            }),
            (HoldEnd::Crashed, NAMED, &|at| vec![crash(at)]),
            (HoldEnd::RunEnded, NAMED, &|at| vec![silence(at)]),
        ];
        for (end, named, ends_at) in ends {
            for over in [Duration::ZERO, Duration::from_millis(1)] {
                let mut records = vec![
                    record(ms(0), ms(0), Some(1), term(1, 1, "follower", None)),
                    install_hold(from),
                    silence(ms(450)),
                    silence(ms(900)),
                ];
                records.extend(ends_at(from + bound + over));
                let run = report(records, Vec::new());
                let holds = run.install_holds();
                assert_eq!(holds.len(), 1, "{holds:?}");
                assert_eq!((holds[0].lasted(), holds[0].end), (bound + over, end));
                let verdict = run.timers_fire();
                if over.is_zero() {
                    assert_eq!(verdict, Ok(()), "{end:?}, within the bound");
                } else {
                    let why = verdict.expect_err("a hold past its bound");
                    assert!(
                        why.contains("held the core of its replica")
                            && why.contains(&format!("{end:?}")),
                        "{why}"
                    );
                }
                // The check before names the cut holds, at any length, and none that ended.
                let before = run.timer_gaps(TimerResets::WITHOUT_INSTALL_HOLD);
                assert_eq!(!before.is_empty(), named, "{end:?}: {before:?}");
            }
        }
    }

    /// The removal of a replica ends its hold, and the crash of another node ends none.
    // D-237
    #[test]
    fn a_removal_ends_its_own_hold_and_the_crash_of_another_node_ends_none() {
        let follower = record(ms(0), ms(0), Some(1), term(1, 1, "follower", None));
        let removed = TraceEvent::RangeRemoved {
            range: SINGLE_GROUP,
            generation: 1,
            incarnation: 2,
            cause: ananke_env::RangeRemovedCause::Collected,
            kept: None,
        };
        let run = report(
            vec![
                follower.clone(),
                install_hold(ms(100)),
                record(ms(300), ms(300), Some(1), removed),
                silence(ms(3_000)),
            ],
            Vec::new(),
        );
        let hold = run.install_holds()[0];
        assert_eq!(
            (hold.lasted(), hold.end),
            (Duration::from_millis(200), HoldEnd::Removed)
        );
        assert_eq!(run.timers_fire(), Ok(()));

        let node = NodeId::new(2);
        let run = report(
            vec![
                follower,
                install_hold(ms(100)),
                record(ms(300), ms(300), Some(2), TraceEvent::NodeCrashed { node }),
                silence(ms(3_000)),
            ],
            Vec::new(),
        );
        assert_eq!(run.install_holds()[0].end, HoldEnd::RunEnded);
        assert!(run.timers_fire().is_err());
    }

    /// A term that the core decided in the instant at which it was held is traced after its sync,
    /// inside the hold, and says nothing of the core since. One that it decides later says that the
    /// core runs, whatever the node says of the hold, so its silence counts from there.
    // D-237
    #[test]
    fn a_term_decided_as_a_hold_began_does_not_end_it_and_a_later_one_does() {
        let run = |decided| {
            let records = vec![
                record(ms(0), ms(0), Some(1), term(1, 1, "follower", None)),
                install_hold(ms(100)),
                record(ms(153), decided, Some(1), term(1, 2, "follower", None)),
                silence(ms(700)),
            ];
            report(records, Vec::new())
        };
        assert_eq!(run(ms(100)).timers_fire(), Ok(()));
        let gaps = run(ms(150)).timer_gaps(TimerResets::ALL);
        assert_eq!((gaps.len(), gaps[0].since), (1, ms(150)), "{gaps:?}");
    }

    /// Holds that follow each other at once are one hold. The first case is a correct node: two
    /// leaders have each sent it a whole state, it gives the first up at 140 ms and takes the hold
    /// for the second one, and a crash cuts that. The others are a node that lets the core go after
    /// 250 ms and takes it again, over and over: eight such holds last as long as one may, and nine
    /// last longer. With the minimum election timeout between them the core could have stood for
    /// election, so each is a hold of its own.
    // D-237
    #[test]
    fn holds_of_an_install_that_follow_each_other_at_once_are_one() {
        let crash = |at| {
            let node = NodeId::new(1);
            record(at, at, Some(1), TraceEvent::NodeCrashed { node })
        };
        let follower = record(ms(0), ms(0), Some(1), term(1, 1, "follower", None));
        let two_streams = vec![
            follower.clone(),
            install_hold(ms(100)),
            install_released(ms(100), ms(140)),
            install_hold(ms(140)),
            crash(ms(600)),
        ];
        assert_eq!(report(two_streams, Vec::new()).timers_fire(), Ok(()));

        let again_and_again = |times: u32, between: Duration| {
            let mut records = vec![follower.clone()];
            let mut at = ms(100);
            for _ in 0..times {
                let until = at + Duration::from_millis(250);
                records.extend([install_hold(at), install_released(at, until)]);
                at = until + between;
            }
            report(records, Vec::new())
        };
        let bound = election_max() * INSTALL_HOLD_TIMEOUTS;
        assert_eq!(bound, Duration::from_millis(8 * 250));
        assert_eq!(again_and_again(8, Duration::ZERO).timers_fire(), Ok(()));
        let long = again_and_again(9, Duration::ZERO);
        let why = long.timers_fire().unwrap_err();
        assert!(why.contains("for 2.25s and over 2s"), "{why}");
        assert_eq!(
            (long.install_holds().len(), long.install_holds()[0].end),
            (1, HoldEnd::Released)
        );
        assert_eq!(again_and_again(9, ELECTION_MIN).timers_fire(), Ok(()));
        assert_eq!(again_and_again(9, ELECTION_MIN).install_holds().len(), 9);
        // And a node that never says that it lets the core go: one hold, whatever number it takes.
        let mut records = vec![follower.clone()];
        records.extend((0..9).map(|n| install_hold(ms(100 + 250 * n))));
        records.push(silence(ms(2_350)));
        let never_let_go = report(records, Vec::new());
        let why = never_let_go.timers_fire().unwrap_err();
        assert!(why.contains("for 2.25s and over 2s (RunEnded)"), "{why}");
        assert_eq!(never_let_go.install_holds().len(), 1);
        // Each of them had its start all the same.
        assert_eq!(long.install_holds_have_their_start(), Ok(()));
    }

    /// The replica that a switch restores leads nothing, whatever the core that it replaces did
    /// when the node held it, so it owes an election from the switch on.
    // D-237
    #[test]
    fn a_replica_that_a_switch_restored_leads_nothing() {
        let mut records = vec![
            record(ms(0), ms(0), Some(1), term(1, 1, "leader", None)),
            install_hold(ms(100)),
        ];
        records.extend(live_install(ms(100), ms(300), 1, SINGLE_GROUP));
        records.push(silence(ms(701)));
        let gaps = report(records, Vec::new()).timer_gaps(TimerResets::ALL);
        assert_eq!((gaps.len(), gaps[0].since), (1, ms(300)), "{gaps:?}");
    }

    /// Two shapes for which `timer_removal` had no reason (#376), and the second one's twin at a
    /// switch. In the first the gap shows at the record that a switch traces before its
    /// completion, and the completion was decided long before. In the others it shows at a record
    /// that was decided inside a hold and traced after its end.
    // D-237
    #[test]
    fn a_gap_at_a_switch_or_at_a_record_decided_inside_a_hold_is_given_its_reason() {
        let commit = TraceEvent::RaftCommit {
            server: 1,
            range: SINGLE_GROUP,
            term: 1,
            index: 1,
        };
        let late = record(ms(542), ms(121), Some(1), commit);
        let released = vec![install_released(ms(111), ms(141)), late.clone()];
        let mut switched = live_install(ms(111), ms(141), 1, SINGLE_GROUP);
        switched.push(late);
        for (records, flag, moved) in [
            (live_install(ms(150), ms(570), 1, SINGLE_GROUP), 1, 2),
            (released, 2, 1),
            (switched, 4, 3),
        ] {
            let start = record(ms(0), ms(0), Some(1), term(1, 1, "follower", None));
            let run = report([vec![start], records].concat(), Vec::new());
            let gap = removed_gap(&run);
            assert_eq!(gap.record, flag, "{gap:?}");
            assert_eq!(
                run.timer_removal(&gap),
                Ok(vec![TimerRemoval::StatusMoved { record: moved }])
            );
        }
    }

    /// A reset decided before the flag record and traced after it: server 1's
    /// granted vote, decided at 399 ms and traced at 402 ms, against a flag at 401 ms.
    // PROPOSED(D-051): a removed catch is asserted against the isolation or the flag it
    // names.
    #[test]
    fn a_timer_catch_removed_by_a_reset_decided_before_the_flag() {
        let report = report(
            vec![
                record(ms(0), ms(0), Some(1), term(1, 1, "follower", None)),
                record(
                    ms(401),
                    ms(401),
                    None,
                    TraceEvent::TimeAdvanced { to: ms(401) },
                ),
                record(ms(402), ms(399), Some(1), vote(1)),
            ],
            Vec::new(),
        );
        let gap = removed_gap(&report);
        assert_eq!((gap.server, gap.since, gap.record), (1, ms(0), 1));
        assert_eq!(
            report.timer_removal(&gap),
            Ok(vec![TimerRemoval::ResetMovedBack { reset: 2 }])
        );
    }

    /// The flag record itself decided within the bound (the review's shape): a
    /// record decided at 399 ms and traced at 401 ms, and server 1's next reset at
    /// 500 ms, decided as it is traced, with nothing decided in between. No reset of
    /// server 1 straddles the flag, which the assertion before this entry required.
    // PROPOSED(D-051): a removed catch is asserted against the isolation or the flag it
    // names.
    #[test]
    fn a_timer_catch_removed_by_the_flag_record_decided_within_the_bound() {
        let report = report(
            vec![
                record(ms(0), ms(0), Some(1), term(1, 1, "follower", None)),
                record(
                    ms(401),
                    ms(399),
                    Some(2),
                    TraceEvent::RaftCommit {
                        server: 2,
                        range: SINGLE_GROUP,
                        term: 1,
                        index: 1,
                    },
                ),
                record(ms(500), ms(500), Some(1), vote(1)),
            ],
            Vec::new(),
        );
        let gap = removed_gap(&report);
        assert_eq!((gap.server, gap.since, gap.record), (1, ms(0), 1));
        assert!(
            report.records[2].decided > gap.at,
            "the only later reset is decided after the flag"
        );
        assert_eq!(
            report.timer_removal(&gap),
            Ok(vec![TimerRemoval::FlagMovedBack { flag: 1 }])
        );
    }

    /// The hold for a deletion that a silence is measured without (D-166) is no reason itself: both
    /// readings see the same holds. Server 1 is silent since 0 ms and is held from 100 ms on.
    // D-047, D-166
    #[test]
    fn a_timer_catch_is_given_its_reason_where_a_hold_is_left_out() {
        let (server, range) = (1, SINGLE_GROUP);
        let on = |at: u64, event| record(ms(at), ms(at), Some(1), event);
        let hold = |at| on(at, TraceEvent::RangeCollectionHeld { server, range });
        let let_go = |at| on(at, TraceEvent::RangeCollectionReleased { server, range });
        let flag = |at, decided| {
            let commits = TraceEvent::RaftCommit {
                server: 2,
                range,
                term: 1,
                index: 1,
            };
            record(ms(at), ms(decided), Some(2), commits)
        };
        let votes = |at, decided| record(ms(at), ms(decided), Some(1), vote(1));
        let removal = |rest: Vec<TraceRecord>| {
            let mut records = vec![on(0, term(1, 1, "follower", None)), hold(100)];
            records.extend(rest);
            let run = report(records, Vec::new());
            let gap = removed_gap(&run);
            assert_eq!((gap.server, gap.since), (1, ms(0)));
            (gap.record, run.timer_removal(&gap))
        };

        // Past its bound at 601 ms, and not at 450 ms, where the flag record was decided. That is
        // 450 ms after its last sign of life, and 250 ms of them count.
        assert_eq!(
            removal(vec![let_go(300), flag(601, 450)]),
            (3, Ok(vec![TimerRemoval::FlagMovedBack { flag: 3 }]))
        );
        // Decided in the hold.
        assert_eq!(
            removal(vec![let_go(300), flag(601, 200)]),
            (3, Ok(vec![TimerRemoval::FlagMovedBack { flag: 3 }]))
        );
        // Decided before a second hold, with which nothing is left out. The vote is decided later.
        assert_eq!(
            removal(vec![
                let_go(200),
                hold(350),
                flag(401, 300),
                votes(402, 399),
                let_go(420),
            ]),
            (4, Ok(vec![TimerRemoval::FlagMovedBack { flag: 4 }]))
        );
        // A vote behind the flag that was decided before the hold.
        assert_eq!(
            removal(vec![let_go(200), silence(ms(501)), votes(510, 50)]),
            (3, Ok(vec![TimerRemoval::ResetMovedBack { reset: 4 }]))
        );
        // The flag was decided 420 ms after the last sign of life that the trace had then, less the
        // hold, so it alone is no reason. The vote was decided in the hold.
        assert_eq!(
            removal(vec![let_go(200), flag(601, 520), votes(610, 130)]),
            (3, Ok(vec![TimerRemoval::ResetMovedBack { reset: 4 }]))
        );
    }

    /// Leadership decided before the flag record and traced after it, which is no
    /// reset: server 1, a candidate since 0 ms, wins at 399 ms and is traced leading
    /// at 402 ms, against a flag at 401 ms.
    // PROPOSED(D-051): a removed catch is asserted against the isolation or the flag it
    // names.
    #[test]
    fn a_timer_catch_removed_by_leadership_decided_before_the_flag() {
        let report = report(
            vec![
                record(ms(0), ms(0), Some(1), term(1, 1, "candidate", None)),
                record(
                    ms(401),
                    ms(401),
                    None,
                    TraceEvent::TimeAdvanced { to: ms(401) },
                ),
                record(
                    ms(402),
                    ms(399),
                    Some(1),
                    TraceEvent::RaftLeader {
                        server: 1,
                        range: SINGLE_GROUP,
                        term: 1,
                        last_index: 0,
                    },
                ),
            ],
            Vec::new(),
        );
        let gap = removed_gap(&report);
        assert_eq!((gap.server, gap.since, gap.record), (1, ms(0), 1));
        assert_eq!(
            report.timer_removal(&gap),
            Ok(vec![TimerRemoval::StatusMoved { record: 2 }])
        );
    }

    /// What says that a replica may not campaign, decided before the flag record and traced
    /// after it, is a change of status like the leadership above. By durability time server
    /// 1 is a silent follower flagged at 401 ms. By decision time each record below had
    /// already taken its election away at 399 ms.
    // D-174: only a replica that may campaign owes an election.
    #[test]
    fn a_timer_catch_removed_by_the_loss_of_its_election_decided_before_the_flag() {
        let mut learner = range_created(SINGLE_GROUP, 1);
        if let TraceEvent::RangeCreated { voters, .. } = &mut learner {
            *voters = vec![2, 3];
        }
        let placeholder = TraceEvent::RangeReplicaCreated {
            range: SINGLE_GROUP,
        };
        for (why, event) in [
            (
                "a configuration without it",
                config_in(SINGLE_GROUP, 1, &[2, 3], &[]),
            ),
            ("its removal", range_removed(SINGLE_GROUP)),
            ("its creation as a learner", learner),
            ("a placeholder in its place", placeholder),
        ] {
            let report = report(
                vec![
                    record(ms(0), ms(0), Some(1), term(1, 1, "follower", None)),
                    record(
                        ms(401),
                        ms(401),
                        None,
                        TraceEvent::TimeAdvanced { to: ms(401) },
                    ),
                    record(ms(402), ms(399), Some(1), event),
                ],
                Vec::new(),
            );
            let gap = removed_gap(&report);
            assert_eq!((gap.server, gap.since, gap.record), (1, ms(0), 1), "{why}");
            assert_eq!(
                report.timer_removal(&gap),
                Ok(vec![TimerRemoval::StatusMoved { record: 2 }]),
                "{why}"
            );
        }
        // What tells the server that it is out is its status too. It learns of the commit at
        // 399 ms, and the record of that is traced after the flag (D-213).
        let mut left_out = config_in(SINGLE_GROUP, 1, &[2, 3], &[]);
        if let TraceEvent::RaftConfig { index, .. } = &mut left_out {
            *index = 7;
        }
        let commits = TraceEvent::RaftCommit {
            server: 1,
            range: SINGLE_GROUP,
            term: 1,
            index: 7,
        };
        let run = report(
            vec![
                record(ms(0), ms(0), Some(1), term(1, 1, "follower", None)),
                record(ms(100), ms(100), Some(1), left_out),
                record(
                    ms(401),
                    ms(401),
                    None,
                    TraceEvent::TimeAdvanced { to: ms(401) },
                ),
                record(ms(402), ms(399), Some(1), commits),
            ],
            Vec::new(),
        );
        let gap = removed_gap(&run);
        assert_eq!((gap.server, gap.since, gap.record), (1, ms(0), 2));
        assert_eq!(
            run.timer_removal(&gap),
            Ok(vec![TimerRemoval::StatusMoved { record: 3 }])
        );
        // Where something else took the check off the server, a commit is no reason. This one
        // committed and then won, and both records are traced after the flag.
        let commits = TraceEvent::RaftCommit {
            server: 1,
            range: SINGLE_GROUP,
            term: 1,
            index: 7,
        };
        let leads = TraceEvent::RaftLeader {
            server: 1,
            range: SINGLE_GROUP,
            term: 1,
            last_index: 7,
        };
        let run = report(
            vec![
                record(ms(0), ms(0), Some(1), term(1, 1, "candidate", None)),
                record(
                    ms(401),
                    ms(401),
                    None,
                    TraceEvent::TimeAdvanced { to: ms(401) },
                ),
                record(ms(402), ms(398), Some(1), commits),
                record(ms(402), ms(399), Some(1), leads),
            ],
            Vec::new(),
        );
        assert_eq!(
            run.timer_removal(&removed_gap(&run)),
            Ok(vec![TimerRemoval::StatusMoved { record: 3 }])
        );
        // And the statement that ends a removal, the other way round: the node says at 300
        // ms that it holds the replica, and the flag record, traced at 601 ms, was decided
        // at 200 ms, when the replica was still removed.
        let report = report(
            vec![
                record(ms(0), ms(0), Some(1), term(1, 1, "follower", None)),
                record(ms(100), ms(100), Some(1), range_removed(SINGLE_GROUP)),
                record(ms(150), ms(150), Some(1), term(1, 1, "follower", None)),
                record(
                    ms(300),
                    ms(300),
                    Some(1),
                    TraceEvent::RangesRestated {
                        ranges: vec![SINGLE_GROUP],
                        run: 1,
                        departed: Vec::new(),
                    },
                ),
                record(
                    ms(601),
                    ms(200),
                    Some(2),
                    TraceEvent::RaftCommit {
                        server: 2,
                        range: SINGLE_GROUP,
                        term: 1,
                        index: 1,
                    },
                ),
            ],
            Vec::new(),
        );
        let gap = removed_gap(&report);
        assert_eq!((gap.server, gap.since, gap.record), (1, ms(150), 4));
        assert_eq!(
            report.timer_removal(&gap),
            Ok(vec![TimerRemoval::StatusMoved { record: 3 }])
        );
    }

    /// The other direction: a gap nothing moved is flagged under both readings, and
    /// no reason is given for a removal that did not happen.
    // PROPOSED(D-051): a removed catch is asserted against the isolation or the flag it
    // names.
    #[test]
    fn a_timer_catch_both_readings_make_has_no_removal_reason() {
        let report = report(
            vec![
                record(ms(0), ms(0), Some(1), term(1, 1, "follower", None)),
                record(
                    ms(401),
                    ms(401),
                    None,
                    TraceEvent::TimeAdvanced { to: ms(401) },
                ),
                record(ms(402), ms(402), Some(1), vote(1)),
            ],
            Vec::new(),
        );
        assert!(report.timers_fire_by(RecordTime::Decided).is_err());
        let gap = report.timer_gaps_by(TimerResets::ALL, RecordTime::Durable)[0];
        assert!(report.timer_removal(&gap).is_err());
    }

    /// An install's creation traced before an isolation and its restatement inside it
    /// (D-112): seeds 1817 and 248 of the node's nightly. The switch wrote the
    /// replica's term before the window and its core first states it inside, so the
    /// term the window began with is the restatement's, taken only where it equals the
    /// term of the stream the install completed. Four cases on one server:
    ///
    /// - restated at the stream's term and kept: no violation, where the fold before
    ///   D-112 read "from 0 to 5";
    /// - the same, then a candidacy at 6 inside the window: the raise is still caught;
    /// - a first term record after the creation that is no restatement (a candidacy, no
    ///   `RaftRecovered`): nothing is taken from it, and the window reads "from 0";
    /// - a restatement of a term above the stream's: not the creation's term, "from 0".
    // D-112: an install's creation is a term source, tied to its stream.
    #[test]
    fn an_installs_creation_before_an_isolation_is_read_at_the_term_its_stream_carried() {
        let isolation = (1, ms(100), ms(500));
        let range = SINGLE_GROUP;
        let addr = |port: u16| SocketAddr::from(([127, 0, 0, 1], port));
        let chunk = |stream: u64| {
            Frame {
                from: ServerId(2),
                message: Message::InstallSnapshot {
                    term: stream,
                    last_index: 72,
                    last_term: 2,
                    take: 0,
                    file: bytes::Bytes::from_static(b"snapshot"),
                    offset: 0,
                    total: 1,
                    done: true,
                    data: bytes::Bytes::from_static(b"x"),
                },
            }
            .encode()
        };
        let sent = record(
            ms(80),
            ms(80),
            Some(2),
            TraceEvent::MessageSent {
                id: ananke_env::MessageId::new(7),
                from: addr(2),
                to: addr(1),
                payload: chunk(5),
            },
        );
        let delivered = record(
            ms(85),
            ms(85),
            Some(1),
            TraceEvent::MessageDelivered {
                id: ananke_env::MessageId::new(7),
                from: addr(2),
                to: addr(1),
                len: 1,
                dup: false,
            },
        );
        let created = record(
            ms(95),
            ms(90),
            Some(1),
            TraceEvent::RangeCreated {
                range,
                cause: ananke_env::RangeCause::Snapshot,
                parent: None,
                start: bytes::Bytes::from_static(b"a"),
                end: bytes::Bytes::from_static(b"z"),
                generation: 2,
                voters: vec![1, 2, 3],
                floor_index: 72,
                floor_term: 2,
                incarnation: 9,
            },
        );
        let recovered = |at: u64| {
            record(
                ms(110),
                ms(110),
                Some(1),
                TraceEvent::RaftRecovered {
                    server: 1,
                    range,
                    term: at,
                    applied: 72,
                    last_index: 72,
                    incarnation: 9,
                    state: ananke_env::RecoveredAs::Neither,
                },
            )
        };
        let restated = |at: u64| record(ms(110), ms(110), Some(1), term(1, at, "follower", None));
        let pre = record(ms(200), ms(200), Some(1), term(1, 5, "pre-candidate", None));
        let base = vec![sent, delivered, created];
        let run = |tail: Vec<TraceRecord>| {
            let mut records = base.clone();
            records.extend(tail);
            report(records, vec![isolation])
        };
        let words = |before: u64, after: u64| {
            Err(format!(
                "pre-vote: server 1 raised its term from {before} to {after} while isolated from \
                 Instant(100ms) to Instant(500ms)"
            ))
        };
        let kept = run(vec![recovered(5), restated(5), pre.clone()]);
        assert_eq!(
            kept.install_stream_terms().len(),
            1,
            "the stream's term is found"
        );
        assert_eq!(kept.isolation_keeps_the_term_by_cause(), Ok(()));
        assert_eq!(
            kept.isolation_keeps_the_term_by(RecordTime::Decided),
            Ok(())
        );
        let raised = run(vec![
            recovered(5),
            restated(5),
            pre.clone(),
            record(ms(300), ms(300), Some(1), term(1, 6, "candidate", None)),
        ]);
        assert_eq!(raised.isolation_keeps_the_term_by_cause(), words(5, 6));
        let campaigned = run(vec![record(
            ms(110),
            ms(110),
            Some(1),
            term(1, 5, "candidate", None),
        )]);
        assert_eq!(campaigned.isolation_keeps_the_term_by_cause(), words(0, 5));
        let above = run(vec![recovered(6), restated(6)]);
        assert_eq!(above.isolation_keeps_the_term_by_cause(), words(0, 6));
    }

    /// What the pairing and the restatement's shape each refuse (#184's review, N1, N2,
    /// N4; D-112), one case per condition, each on one server whose replica an
    /// install created at 95 ms, its switch decided at 90 ms, before an isolation from
    /// 100 ms; the install's stream is a done chunk of the checkpoint (72, 2) at term 5,
    /// delivered at 85 ms, and the restatement is at 110 ms. Each case fails under the
    /// plant that drops its condition:
    ///
    /// - **a done chunk of the same checkpoint at term 6 delivered at 92 ms**, after the
    ///   switch was decided and before its creation was traced: not the stream the
    ///   switch installed, so the term stays 5 (dropping the bound to the decision pairs
    ///   6, and the restatement at 5 is flagged);
    /// - **a follower `RaftTerm` with no `RaftRecovered` before it**: no restatement,
    ///   "from 0 to 5";
    /// - **a restatement that carries a receipt** taken after the window began: no
    ///   restatement either, "from 0 to 5";
    /// - **beside the stream, a later chunk at term 6 that is not done**, **one of
    ///   another range** and **one of another checkpoint**: none is the stream, and the
    ///   term stays 5;
    /// - **a second creation of the replica, after the first and unpaired**: the fold
    ///   falls back past it to the first, whose restatement is looked for only up to the
    ///   second, so nothing is taken and the window reads "from 0 to 5", as before
    ///   D-112.
    // D-112: the pairing's and the restatement's conditions, one case each.
    #[test]
    fn an_installs_pairing_and_restatement_refuse_what_is_not_the_switchs_stream() {
        let isolation = (1, ms(100), ms(500));
        let range = SINGLE_GROUP;
        let addr = |port: u16| SocketAddr::from(([127, 0, 0, 1], port));
        let snapshot = |stream: u64, last_index: u64, done: bool| Message::InstallSnapshot {
            term: stream,
            last_index,
            last_term: 2,
            take: 0,
            file: bytes::Bytes::from_static(b"snapshot"),
            offset: 0,
            total: 1,
            done,
            data: bytes::Bytes::from_static(b"x"),
        };
        let one_group = |message: Message| {
            Frame {
                from: ServerId(2),
                message,
            }
            .encode()
        };
        // A node's batch frame of one message about `group`.
        let batched = |group: u64, message: Message| {
            let encoded = Frame {
                from: ServerId(2),
                message,
            }
            .encode();
            let mut builder = ananke_shard::frame::Builder::new(1 << 16);
            builder.push(RangeId(group), &encoded);
            builder.finish()
        };
        // A message sent at `sent` and delivered to server 1 at `delivered`.
        let chunk = |id: u64, sent: u64, delivered: u64, payload: bytes::Bytes| {
            vec![
                record(
                    ms(sent),
                    ms(sent),
                    Some(2),
                    TraceEvent::MessageSent {
                        id: ananke_env::MessageId::new(id),
                        from: addr(2),
                        to: addr(1),
                        payload,
                    },
                ),
                record(
                    ms(delivered),
                    ms(delivered),
                    Some(1),
                    TraceEvent::MessageDelivered {
                        id: ananke_env::MessageId::new(id),
                        from: addr(2),
                        to: addr(1),
                        len: 1,
                        dup: false,
                    },
                ),
            ]
        };
        let created = |at: u64, decided: u64, floor_index: u64| {
            record(
                ms(at),
                ms(decided),
                Some(1),
                TraceEvent::RangeCreated {
                    range,
                    cause: ananke_env::RangeCause::Snapshot,
                    parent: None,
                    start: bytes::Bytes::from_static(b"a"),
                    end: bytes::Bytes::from_static(b"z"),
                    generation: 2,
                    voters: vec![1, 2, 3],
                    floor_index,
                    floor_term: 2,
                    incarnation: 9,
                },
            )
        };
        let recovered = |at: u64| {
            record(
                ms(110),
                ms(110),
                Some(1),
                TraceEvent::RaftRecovered {
                    server: 1,
                    range,
                    term: at,
                    applied: 72,
                    last_index: 72,
                    incarnation: 9,
                    state: ananke_env::RecoveredAs::Neither,
                },
            )
        };
        let restated = |at: u64| record(ms(110), ms(110), Some(1), term(1, at, "follower", None));
        let stream = chunk(7, 80, 85, one_group(snapshot(5, 72, true)));
        let run = |records: Vec<Vec<TraceRecord>>| {
            let mut records: Vec<TraceRecord> = records.into_iter().flatten().collect();
            records.sort_by_key(|record| record.at);
            report(records, vec![isolation])
        };
        let words = |before: u64, after: u64| {
            Err(format!(
                "pre-vote: server 1 raised its term from {before} to {after} while isolated from \
                 Instant(100ms) to Instant(500ms)"
            ))
        };
        let paired = |report: &Report| {
            report
                .install_stream_terms()
                .values()
                .copied()
                .collect::<Vec<u64>>()
        };
        let restatement = || vec![recovered(5), restated(5)];
        // N1: a done chunk of the checkpoint delivered after the switch was decided.
        let late = run(vec![
            stream.clone(),
            chunk(8, 86, 92, one_group(snapshot(6, 72, true))),
            vec![created(95, 90, 72)],
            restatement(),
        ]);
        assert_eq!(
            paired(&late),
            vec![5],
            "a chunk delivered after the decision is paired"
        );
        assert_eq!(late.isolation_keeps_the_term_by_cause(), Ok(()));
        // N2: the restatement's shape.
        let unrecovered = run(vec![stream.clone(), vec![created(95, 90, 72), restated(5)]]);
        assert_eq!(unrecovered.isolation_keeps_the_term_by_cause(), words(0, 5));
        let receipted = run(vec![
            stream.clone(),
            vec![
                created(95, 90, 72),
                recovered(5),
                record(
                    ms(110),
                    ms(110),
                    Some(1),
                    term(1, 5, "follower", Some(stamp(ms(105)))),
                ),
            ],
        ]);
        assert_eq!(receipted.isolation_keeps_the_term_by_cause(), words(0, 5));
        // N2: the pairing's filters, each against a later chunk at term 6.
        for (what, decoy) in [
            (
                "a chunk that is not done",
                one_group(snapshot(6, 72, false)),
            ),
            ("another range's chunk", batched(99, snapshot(6, 72, true))),
            (
                "another checkpoint's chunk",
                one_group(snapshot(6, 71, true)),
            ),
        ] {
            let beside = run(vec![
                stream.clone(),
                chunk(8, 86, 88, decoy),
                vec![created(95, 90, 72)],
                restatement(),
            ]);
            assert_eq!(paired(&beside), vec![5], "{what} is paired");
            assert_eq!(beside.isolation_keeps_the_term_by_cause(), Ok(()), "{what}");
        }
        // N4: an unpaired creation after a paired one falls back to the reading before
        // D-112.
        let again = run(vec![
            stream,
            vec![created(95, 90, 72), created(98, 97, 999)],
            restatement(),
        ]);
        assert_eq!(again.isolation_keeps_the_term_by_cause(), words(0, 5));
    }

    /// A replica created inside an isolation by the decided reading's clock begins the
    /// window at the term its creation wrote (PROPOSED D-127): shard seed 2147 on the
    /// plain schedule. Server 1's replica led at term 4, its node was refused at 50 ms,
    /// and an install of a term-5 stream, its done chunk delivered at 85 ms, before the
    /// isolation from 100 ms to 500 ms, was decided at 300 ms and traced at 520 ms,
    /// restated at 540 ms. Four cases:
    ///
    /// - that shape: no violation, where the reading before read the start from the
    ///   term-4 replica the refusal took away and the end from the install, "from 4 to
    ///   5"; by trace time the creation falls past the window and the reading is 4 at both
    ///   ends;
    /// - a creation decided and restated inside the window and a candidacy at 6 after it:
    ///   the raise is caught, from the creation's term, "from 5 to 6";
    /// - no creation and a candidacy at 5 inside the window: "from 4 to 5", which the
    ///   creation alone excuses;
    /// - a creation inside the window restated at 6, above its stream's 5: not tied to
    ///   the stream, so its term is not read and the window is read as before, 4 at both
    ///   ends (`a_range_created_under_an_isolation_starts_at_its_creations_term` holds
    ///   the same fallback where the reading before is the creation clause's floor term).
    // PROPOSED(D-127): a creation inside the window, by the reading's clock, starts it.
    #[test]
    fn an_install_decided_inside_an_isolation_begins_the_window_at_the_term_it_wrote() {
        let isolation = (1, ms(100), ms(500));
        let range = SINGLE_GROUP;
        let addr = |port: u16| SocketAddr::from(([127, 0, 0, 1], port));
        let payload = Frame {
            from: ServerId(2),
            message: Message::InstallSnapshot {
                term: 5,
                last_index: 72,
                last_term: 2,
                take: 0,
                file: bytes::Bytes::from_static(b"snapshot"),
                offset: 0,
                total: 1,
                done: true,
                data: bytes::Bytes::from_static(b"x"),
            },
        }
        .encode();
        let id = ananke_env::MessageId::new(7);
        let led = record(ms(10), ms(10), Some(1), term(1, 4, "leader", None));
        let refused = record(
            ms(50),
            ms(50),
            Some(1),
            TraceEvent::RaftRefused {
                server: 1,
                reason: "the log's head is missing".to_owned(),
            },
        );
        let sent = record(
            ms(80),
            ms(80),
            Some(2),
            TraceEvent::MessageSent {
                id,
                from: addr(2),
                to: addr(1),
                payload,
            },
        );
        let delivered = record(
            ms(85),
            ms(85),
            Some(1),
            TraceEvent::MessageDelivered {
                id,
                from: addr(2),
                to: addr(1),
                len: 1,
                dup: false,
            },
        );
        let created = |at: u64, decided: u64| {
            record(
                ms(at),
                ms(decided),
                Some(1),
                TraceEvent::RangeCreated {
                    range,
                    cause: ananke_env::RangeCause::Snapshot,
                    parent: None,
                    start: bytes::Bytes::from_static(b"a"),
                    end: bytes::Bytes::from_static(b"z"),
                    generation: 2,
                    voters: vec![1, 2, 3],
                    floor_index: 72,
                    floor_term: 2,
                    incarnation: 9,
                },
            )
        };
        let restated = |at: u64, term_of: u64| {
            vec![
                record(
                    ms(at),
                    ms(at),
                    Some(1),
                    TraceEvent::RaftRecovered {
                        server: 1,
                        range,
                        term: term_of,
                        applied: 72,
                        last_index: 72,
                        incarnation: 9,
                        state: ananke_env::RecoveredAs::Neither,
                    },
                ),
                record(ms(at), ms(at), Some(1), term(1, term_of, "follower", None)),
            ]
        };
        let run = |tail: Vec<TraceRecord>| {
            let mut records = vec![
                led.clone(),
                refused.clone(),
                sent.clone(),
                delivered.clone(),
            ];
            records.extend(tail);
            report(records, vec![isolation])
        };
        let words = |before: u64, after: u64| {
            Err(format!(
                "pre-vote: server 1 raised its term from {before} to {after} while isolated from \
                 Instant(100ms) to Instant(500ms)"
            ))
        };

        let mut tail = vec![
            created(520, 300),
            record(
                ms(530),
                ms(300),
                Some(1),
                TraceEvent::RaftSnapshot {
                    server: 1,
                    range,
                    last_index: 72,
                    last_term: 2,
                    taken: false,
                },
            ),
        ];
        tail.extend(restated(540, 5));
        let straddled = run(tail);
        assert_eq!(
            straddled.install_stream_terms().len(),
            1,
            "the stream's term is found"
        );
        assert_eq!(
            straddled.isolation_keeps_the_term_by(RecordTime::Decided),
            Ok(())
        );
        assert_eq!(straddled.isolation_keeps_the_term_by_cause(), Ok(()));
        assert_eq!(
            straddled.isolation_keeps_the_term_by(RecordTime::Durable),
            Ok(()),
            "by trace time the creation is past the window"
        );

        let mut tail = vec![created(210, 200)];
        tail.extend(restated(220, 5));
        tail.push(record(
            ms(300),
            ms(300),
            Some(1),
            term(1, 6, "candidate", None),
        ));
        assert_eq!(run(tail).isolation_keeps_the_term_by_cause(), words(5, 6));

        let campaigned = run(vec![record(
            ms(300),
            ms(300),
            Some(1),
            term(1, 5, "candidate", None),
        )]);
        assert_eq!(campaigned.isolation_keeps_the_term_by_cause(), words(4, 5));

        let mut tail = vec![created(520, 300)];
        tail.extend(restated(540, 6));
        assert_eq!(run(tail).isolation_keeps_the_term_by_cause(), Ok(()));
    }

    /// D-050's excuse needs every change of the window's term to be taken from a
    /// message received by its start: one received before it beside a campaign with no
    /// receipt is flagged, and the same change alone is not.
    // PROPOSED(D-050): a term's record carries when the message its step took was
    // received.
    #[test]
    fn a_window_with_one_change_received_before_it_and_one_without_is_flagged() {
        let isolation = (1, ms(100), ms(500));
        let received = record(
            ms(111),
            ms(110),
            Some(1),
            term(1, 2, "follower", Some(stamp(ms(90)))),
        );
        let campaign = record(ms(201), ms(200), Some(1), term(1, 3, "candidate", None));
        let start = record(ms(0), ms(0), Some(1), term(1, 1, "follower", None));
        let mixed = report(
            vec![start.clone(), received.clone(), campaign],
            vec![isolation],
        );
        assert_eq!(mixed.isolation_received_straddles().len(), 1);
        assert_eq!(
            mixed.isolation_keeps_the_term_by_cause(),
            Err(
                "pre-vote: server 1 raised its term from 1 to 3 while isolated from Instant(100ms) to Instant(500ms)"
                    .to_owned()
            )
        );
        let alone = report(vec![start, received], vec![isolation]);
        assert!(
            alone
                .isolation_keeps_the_term_by(RecordTime::Decided)
                .is_err()
        );
        assert_eq!(alone.isolation_keeps_the_term_by_cause(), Ok(()));
    }

    /// A `RaftSnapshot` on `server` at `at`: an install it completed, which ends the
    /// incarnation, or a snapshot it took of its own accord, which ends nothing.
    // PROPOSED(D-063): a server adopting a completed install has no election timer.
    fn snapshot(at: Instant, server: u64, taken: bool) -> TraceRecord {
        record(
            at,
            at,
            Some(server),
            TraceEvent::RaftSnapshot {
                server,
                range: SINGLE_GROUP,
                last_index: 374,
                last_term: 1,
                taken,
            },
        )
    }

    /// The records a restatement traces at one instant, in `start_store`'s stable
    /// order (D-029): the store's snapshot re-traced, the recovery — which is what
    /// tells that re-trace from an install's completion — and the `RaftTerm` the new
    /// incarnation resumes in, whose first tick arms its election timer.
    // PROPOSED(D-063): a server adopting a completed install has no election timer.
    fn restatement(at: Instant, server: u64) -> Vec<TraceRecord> {
        vec![
            snapshot(at, server, false),
            record(
                at,
                at,
                Some(server),
                TraceEvent::RaftRecovered {
                    server,
                    range: SINGLE_GROUP,
                    term: 1,
                    applied: 374,
                    last_index: 374,
                    incarnation: 1,
                    state: ananke_env::RecoveredAs::Neither,
                },
            ),
            record(at, at, Some(server), term(server, 1, "follower", None)),
        ]
    }

    /// Nothing happening at `at`: a record for the replay to read the bound at, as a
    /// run's own trace always has one.
    // PROPOSED(D-063): a server adopting a completed install has no election timer.
    fn silence(at: Instant) -> TraceRecord {
        record(at, at, None, TraceEvent::TimeAdvanced { to: at })
    }

    /// An empty append of term 1 that server 2 sends to server 1, sent and delivered at `at`.
    // D-166
    fn append_at(at: Instant) -> [TraceRecord; 2] {
        let id = ananke_env::MessageId::new(1);
        let (from, to) = (server_addr(2), server_addr(1));
        let append = Frame {
            from: ServerId(2),
            message: Message::AppendEntries {
                term: 1,
                prev_index: 0,
                prev_term: 0,
                entries: Vec::new(),
                commit: 0,
                sent: 0,
                settled: false,
            },
        };
        let sent = TraceEvent::MessageSent {
            id,
            from,
            to,
            payload: append.encode(),
        };
        let delivered = TraceEvent::MessageDelivered {
            id,
            from,
            to,
            len: 1,
            dup: false,
        };
        [
            record(at, at, Some(2), sent),
            record(at, at, Some(1), delivered),
        ]
    }

    /// What the exemption covers, in both directions — issue #65's first hole, which
    /// no seed holds. The arm is written for a *completed install*, which ends the
    /// incarnation (`Next::Reinstall`, `crates/ananke-raft/src/node.rs`) and leaves
    /// the server with no core and no election timer until its restatement. A
    /// snapshot a server takes of its own accord ends nothing: its core is still
    /// there and still counting, so a stretch holding one is still a gap. Widening
    /// the arm to fire on every `RaftSnapshot` leaves seed 2605's pin green, the raft
    /// binary green at a hundred seeds and all three catch rates unchanged; it fails
    /// on this test's first case.
    // PROPOSED(D-063): a server adopting a completed install has no election timer.
    #[test]
    fn a_snapshot_a_server_took_itself_leaves_its_election_timer_running() {
        // Server 1 starts at 0 ms and hears from no one after it. At 200 ms it takes
        // a snapshot of its own accord; nothing restates it, because nothing ended.
        let took = report(
            vec![
                record(ms(0), ms(0), Some(1), term(1, 1, "follower", None)),
                snapshot(ms(200), 1, true),
                silence(ms(450)),
            ],
            Vec::new(),
        );
        assert_eq!(
            took.timer_gaps(TimerResets::ALL),
            vec![TimerGap {
                range: SINGLE_GROUP,
                server: 1,
                since: ms(0),
                at: ms(450),
                record: 2,
                installs: 0,
                restatements: 0,
                adoptions: 0,
                live_installs: 0,
                held: false,
            }],
            "a snapshot the server took is not a completed install and excuses nothing",
        );
        assert_eq!(
            took.timers_fire(),
            Err(took.timer_gaps(TimerResets::ALL)[0].violation())
        );

        // The same silence with the take replaced by an install the server
        // completed, and the restatement that ends the adoption: excused, and the
        // check as it stood on 1a1cad2 reports it — the mechanism both ways.
        let mut records = vec![
            record(ms(0), ms(0), Some(1), term(1, 1, "follower", None)),
            snapshot(ms(200), 1, false),
            silence(ms(450)),
        ];
        records.extend(restatement(ms(500), 1));
        let completed = report(records.clone(), Vec::new());
        let gaps = completed.timer_gaps(TimerResets::ALL);
        assert!(
            gaps.is_empty(),
            "the adoption is not measured against the bound: {gaps:?}",
        );
        assert_eq!(
            completed.timer_gaps_rescued_by_adoption(),
            vec![TimerGap {
                range: SINGLE_GROUP,
                server: 1,
                since: ms(0),
                at: ms(450),
                record: 2,
                installs: 0,
                restatements: 0,
                adoptions: 1,
                live_installs: 0,
                held: false,
            }],
        );

        // And the exemption ends at the restatement, which re-admits the server with
        // a fresh clock: the next stretch past the bound is a gap since 500 ms.
        records.push(silence(ms(950)));
        assert_eq!(
            report(records, Vec::new()).timer_gaps(TimerResets::ALL),
            vec![TimerGap {
                range: SINGLE_GROUP,
                server: 1,
                since: ms(500),
                at: ms(950),
                record: 6,
                installs: 0,
                restatements: 0,
                adoptions: 0,
                live_installs: 0,
                held: false,
            }],
            "a restated server is running again and measured again",
        );
    }

    /// Why a completed install takes the server out of the replay's running set
    /// rather than resetting its clock — the alternative this entry rejects, which
    /// seed 2605's pin does not tell apart (issue #65's second hole). The honest
    /// case is one where the coreless window *alone* outlasts the bound: the install
    /// completes at 100 ms and the restatement lands at 700 ms, 600 ms against a
    /// 400 ms bound, so a clock reset at the completion would still flag the window
    /// at 650 ms — measuring a server that has no incarnation to campaign with
    /// against a timer that does not exist. Removal reports nothing, and the
    /// restatement's `RaftTerm` starts the next incarnation's count at 700 ms.
    // PROPOSED(D-063): a server adopting a completed install has no election timer.
    #[test]
    fn a_coreless_window_longer_than_the_bound_is_removed_not_measured_from_the_completion() {
        let mut records = vec![
            record(ms(0), ms(0), Some(1), term(1, 1, "follower", None)),
            snapshot(ms(100), 1, false),
            silence(ms(650)),
        ];
        records.extend(restatement(ms(700), 1));
        records.push(silence(ms(1000)));
        let report = report(records, Vec::new());
        assert!(
            ms(700).duration_since(ms(100)) > report.timer_bound(1),
            "the window from the completion to the restatement outlasts the bound by \
             itself, so a reset at the completion measures past it",
        );
        let gaps = report.timer_gaps(TimerResets::ALL);
        assert!(
            gaps.is_empty(),
            "a server with no incarnation is not measured: {gaps:?}",
        );
        assert_eq!(
            report.timer_gaps_rescued_by_adoption(),
            vec![TimerGap {
                range: SINGLE_GROUP,
                server: 1,
                since: ms(0),
                at: ms(650),
                record: 2,
                installs: 0,
                restatements: 0,
                adoptions: 1,
                live_installs: 0,
                held: false,
            }],
            "the check as it stood on 1a1cad2 flags the window",
        );
    }

    /// The records the node's **live install** traces at its switch, in
    /// `install.rs`'s stable order: the read-back of what landed, paired with the
    /// completion by `(range, last_index, last_term)` (PROPOSED D-083), the
    /// completion itself — decided when the `raft` task handed the repair over and
    /// took the hold, traced when the manifest switch is durable — and the restored
    /// replica's restatement.
    ///
    /// There is **no `RaftTerm`**: an install into a live store keeps its
    /// incarnation (D-042, D-066), which is exactly what tells this from D-063's
    /// staged install and from a start's re-trace.
    // PROPOSED(D-091): the node's live install holds one range, and the replay does
    // not measure a replica whose core is held.
    fn live_install(decided: Instant, at: Instant, server: u64, range: u64) -> Vec<TraceRecord> {
        vec![
            record(
                at,
                at,
                Some(server),
                TraceEvent::RaftSnapshotState {
                    server,
                    range,
                    last_index: 377,
                    last_term: 13,
                    applied: 377,
                    user_keys: 2,
                    user_digest: 0,
                    log_keys: 0,
                },
            ),
            record(
                at,
                decided,
                Some(server),
                TraceEvent::RaftSnapshot {
                    server,
                    range,
                    last_index: 377,
                    last_term: 13,
                    taken: false,
                },
            ),
            record(
                at,
                at,
                Some(server),
                TraceEvent::RaftRecovered {
                    server,
                    range,
                    term: 13,
                    applied: 377,
                    last_index: 377,
                    incarnation: 1,
                    state: ananke_env::RecoveredAs::Neither,
                },
            ),
        ]
    }

    /// The fourth arm's extent, in both directions, and the two fences it is held
    /// between — the shape D-063's own two tests have, on records written by hand so
    /// that a wrong rule is a different **answer** and not a different rate.
    ///
    /// The node holds the one range it is installing from the repair's capture to
    /// the manifest switch (D-066; `CoreWork::Hold`, PROPOSED D-083), and a core
    /// that takes no tick has no election timer to fire. So the **open fence** is the
    /// install's decision, which the completion record carries, and the **close
    /// fence** is the replica's restatement, which the restored core traces at the
    /// switch. Here the install is decided at 300 ms and its switch is durable at
    /// 520 ms, against a 400 ms bound: the stretch from the replica's start to 450 ms
    /// is past the bound and 150 ms of it is inside the hold.
    // PROPOSED(D-091): the node's live install holds one range, and the replay does
    // not measure a replica whose core is held.
    #[test]
    fn a_live_install_that_keeps_its_incarnation_is_held_between_its_decision_and_its_restatement()
    {
        let mut records = vec![
            record(ms(0), ms(0), Some(1), term(1, 1, "follower", None)),
            silence(ms(450)),
        ];
        records.extend(live_install(ms(300), ms(520), 1, SINGLE_GROUP));
        let held = report(records.clone(), Vec::new());
        let gaps = held.timer_gaps(TimerResets::ALL);
        assert!(
            gaps.is_empty(),
            "a replica whose core the node is holding for a live install of its range is not \
             measured against a timer that cannot fire: {gaps:?}",
        );
        assert_eq!(held.timers_fire(), Ok(()));
        // The mechanism the other way: the check exactly as it stood on 1d17dcc —
        // every arm but this one — flags the stretch, and the gap carries the hold
        // that excuses it. This is the shape seeds 272 and 516 pin.
        assert_eq!(
            held.timer_gaps_held_by_a_live_install(),
            vec![TimerGap {
                range: SINGLE_GROUP,
                server: 1,
                since: ms(0),
                at: ms(450),
                record: 1,
                installs: 0,
                restatements: 0,
                adoptions: 0,
                live_installs: 1,
                held: false,
            }],
            "the check as it stood on 1d17dcc flags the stretch the hold runs through",
        );
        // And the exemption **closes** where it opens: the restatement puts the
        // replica back in the running set with a fresh clock, as the new replica's
        // first tick does, so 450 ms of silence after it is a gap again — since the
        // restatement, not since the start.
        records.push(silence(ms(970)));
        assert_eq!(
            report(records, Vec::new()).timer_gaps(TimerResets::ALL),
            vec![TimerGap {
                range: SINGLE_GROUP,
                server: 1,
                since: ms(520),
                at: ms(970),
                record: 5,
                installs: 0,
                restatements: 0,
                adoptions: 0,
                live_installs: 0,
                held: false,
            }],
            "a restated replica is running again and measured again, from its restatement",
        );
    }

    /// **What the arm does not exempt**, which is the whole of it: an exemption that
    /// hides a genuine gap is strictly worse than the false catches it replaces, so
    /// each of the four things it must keep measuring is asserted here rather than
    /// left to a sweep.
    ///
    /// 1. *The stretch before the hold opens.* A replica whose core is live and
    ///    counting is measured, and an install decided after the flag excuses
    ///    nothing before it.
    /// 2. *The node's other ranges.* The hold is one range's (PROPOSED D-083,
    ///    `hold_for_install`) — the node's other three go on running — so the arm
    ///    takes the replica out of the running set and never the node.
    /// 3. *A take.* The node reads a take back and traces it with the same event
    ///    (`crates/ananke-shard/src/server.rs`), so the read-back alone is not the
    ///    rule: a snapshot the replica took of its own accord is the live core's own
    ///    work and excuses nothing, as D-063's first test says of the one-group
    ///    server.
    /// 4. *A completed install with no read-back.* That is D-063's staged
    ///    whole-store install, which ends the incarnation, and it keeps D-063's arm
    ///    and D-063's fences. This arm answers for none of it.
    // PROPOSED(D-091): the node's live install holds one range, and the replay does
    // not measure a replica whose core is held.
    #[test]
    fn the_live_installs_hold_exempts_the_hold_and_nothing_else() {
        const OTHER_RANGE: u64 = SINGLE_GROUP + 1;

        // 1. The flag falls at 450 ms and the install is decided at 460 ms: the
        //    replica was running with a core of its own for every millisecond the
        //    bound was measured over.
        let mut records = vec![
            record(ms(0), ms(0), Some(1), term(1, 1, "follower", None)),
            silence(ms(450)),
        ];
        records.extend(live_install(ms(460), ms(600), 1, SINGLE_GROUP));
        let after = report(records, Vec::new());
        assert_eq!(
            after
                .timer_gaps(TimerResets::ALL)
                .iter()
                .map(|gap| (gap.since, gap.at))
                .collect::<Vec<_>>(),
            vec![(ms(0), ms(450))],
            "an install decided after the flag fell excuses nothing before it: the replica's \
             own core was counting the whole way",
        );

        // 2. Server 1 runs two ranges. It is holding `SINGLE_GROUP` for a live
        //    install; its replica of `OTHER_RANGE` is silent throughout and is still
        //    flagged, because that core takes ticks and that timer can fire.
        let mut records = vec![
            record(ms(0), ms(0), Some(1), term(1, 1, "follower", None)),
            record(
                ms(0),
                ms(0),
                Some(1),
                term_of(1, OTHER_RANGE, 1, "follower"),
            ),
            silence(ms(450)),
        ];
        records.extend(live_install(ms(300), ms(520), 1, SINGLE_GROUP));
        let one_range = report(records, Vec::new());
        assert_eq!(
            one_range
                .timer_gaps(TimerResets::ALL)
                .iter()
                .map(|gap| (gap.range, gap.since, gap.at))
                .collect::<Vec<_>>(),
            vec![(OTHER_RANGE, ms(0), ms(450))],
            "the hold is the installed range's alone: the node's other replicas keep their \
             timers and are measured",
        );

        // 3. A take, read back the same way: the live core's own work, and a gap.
        let mut records = vec![
            record(ms(0), ms(0), Some(1), term(1, 1, "follower", None)),
            silence(ms(450)),
        ];
        records.extend(live_install(ms(300), ms(520), 1, SINGLE_GROUP));
        let taken = records.len() - 2;
        if let TraceEvent::RaftSnapshot { taken, .. } = &mut records[taken].event {
            *taken = true;
        }
        let took = report(records, Vec::new());
        assert_eq!(
            took.timer_gaps(TimerResets::ALL)
                .iter()
                .map(|gap| (gap.since, gap.at))
                .collect::<Vec<_>>(),
            vec![(ms(0), ms(450))],
            "a snapshot the replica took itself is not a live install and excuses nothing, \
             read back or not",
        );

        // 4. A completed install with no read-back before it: D-063's staged
        //    whole-store install, on D-063's arm and D-063's fences. This arm's
        //    predicate answers nothing for it.
        let mut records = vec![
            record(ms(0), ms(0), Some(1), term(1, 1, "follower", None)),
            snapshot(ms(200), 1, false),
            silence(ms(450)),
        ];
        records.extend(restatement(ms(500), 1));
        let staged = report(records, Vec::new());
        assert!(
            staged.timer_gaps_held_by_a_live_install().is_empty(),
            "a completed install with no read-back is D-063's staged install, not the node's \
             live one: {:?}",
            staged.timer_gaps_held_by_a_live_install(),
        );
        assert_eq!(
            staged
                .timer_gaps_rescued_by_adoption()
                .iter()
                .map(|gap| (gap.since, gap.at, gap.adoptions))
                .collect::<Vec<_>>(),
            vec![(ms(0), ms(450), 1)],
            "D-063's arm still answers for the staged install, and says so in its own words",
        );
    }

    /// The record the node traces where a live install lets its range's hold go with
    /// no switch (`server.rs`, `released`): decided at the install's decision, which
    /// took the hold, and traced at the release, so it carries both ends of the hold.
    // PROPOSED(D-134): the timer check exempts a hold however it ends.
    fn released(decided: Instant, at: Instant, server: u64, range: u64) -> TraceRecord {
        record(
            at,
            decided,
            Some(server),
            TraceEvent::RaftSnapshotReleased { server, range },
        )
    }

    /// Seed 16725's shape (issue #227), and its pair: a hold that ends with **no
    /// switch** is held from its decision to its release, and the replica the
    /// release gives its core back to is measured again from there, so one that
    /// never campaigns is caught.
    ///
    /// The install is decided at 300 ms, which takes the hold, and is let go at
    /// 520 ms with no switch, against a 400 ms bound: the stretch from the start to
    /// 450 ms is past the bound and 150 ms of it is inside the hold. Written by hand,
    /// so a wrong rule is a different answer and not a different rate.
    // PROPOSED(D-134): the timer check exempts a hold however it ends.
    #[test]
    fn a_hold_let_go_with_no_switch_is_held_between_its_decision_and_its_release() {
        let mut records = vec![
            record(ms(0), ms(0), Some(1), term(1, 1, "follower", None)),
            silence(ms(450)),
            released(ms(300), ms(520), 1, SINGLE_GROUP),
        ];
        let held = report(records.clone(), Vec::new());
        assert_eq!(
            held.timer_gaps(TimerResets::ALL),
            Vec::new(),
            "a replica whose core the node held for an install that ended with no switch is \
             not measured over the hold",
        );
        assert_eq!(held.timers_fire(), Ok(()));
        // The mechanism the other way: the check exactly as it stood on 0d67f99, whose
        // exemption opened only on a switch's read-back, flags the stretch.
        assert_eq!(
            held.timer_gaps(TimerResets::WITHOUT_RELEASED_HOLD)
                .iter()
                .map(|gap| (gap.since, gap.at, gap.record))
                .collect::<Vec<_>>(),
            vec![(ms(0), ms(450), 1)],
            "the check as it stood on 0d67f99 measures the hold as a running core",
        );
        // Read by durability time the record's two places are one and the exemption
        // is empty: the narrower reading, which can hide nothing.
        assert_eq!(
            held.timer_gaps_by(TimerResets::ALL, RecordTime::Durable)
                .iter()
                .map(|gap| (gap.since, gap.at))
                .collect::<Vec<_>>(),
            vec![(ms(0), ms(450))],
            "by durability time the hold has no extent",
        );

        // The pair. A released replica that campaigns within its bound of the release
        // passes: its pre-vote at 900 ms is 380 ms after it.
        let mut campaigned = records.clone();
        campaigned.push(record(
            ms(900),
            ms(900),
            Some(1),
            term(1, 1, "pre-candidate", None),
        ));
        campaigned.push(silence(ms(970)));
        assert_eq!(
            report(campaigned, Vec::new()).timer_gaps(TimerResets::ALL),
            Vec::new(),
            "a released replica that campaigns within its bound of the release is correct",
        );
        // And one that never campaigns is caught, measured from the release and not
        // from the start: the release is where its core took ticks again.
        records.push(silence(ms(970)));
        assert_eq!(
            report(records, Vec::new())
                .timer_gaps(TimerResets::ALL)
                .iter()
                .map(|gap| (gap.server, gap.range, gap.since, gap.at))
                .collect::<Vec<_>>(),
            vec![(1, SINGLE_GROUP, ms(520), ms(970))],
            "a replica released by an abandoned install that never campaigns is caught, \
             from its release",
        );
    }

    /// **What the released hold does not exempt**, as D-091's own test asks of the
    /// switch's hold, and the close it gives a hold D-091's arm opened.
    ///
    /// 1. *The stretch before the hold opens.* An install decided after the flag fell
    ///    excuses nothing before it.
    /// 2. *The node's other ranges.* The hold is one range's, so the arm takes the
    ///    replica out of the running set and never the node.
    /// 3. *A switch that rebuilt no replica.* Its completion opened D-091's hold, and
    ///    nothing closed it but the replica's next `RaftTerm`, so a replica that never
    ///    campaigned was never measured again. The release it traces closes it now.
    /// 4. *Who leads.* The core a released range keeps is the one it had: a leader
    ///    held and let go still leads, and is not measured as a silent follower.
    // PROPOSED(D-134): the timer check exempts a hold however it ends.
    #[test]
    fn the_released_hold_exempts_the_hold_and_nothing_else() {
        const OTHER_RANGE: u64 = SINGLE_GROUP + 1;

        // 1. The flag falls at 450 ms and the install is decided at 460 ms.
        let records = vec![
            record(ms(0), ms(0), Some(1), term(1, 1, "follower", None)),
            silence(ms(450)),
            released(ms(460), ms(600), 1, SINGLE_GROUP),
        ];
        assert_eq!(
            report(records, Vec::new())
                .timer_gaps(TimerResets::ALL)
                .iter()
                .map(|gap| (gap.since, gap.at))
                .collect::<Vec<_>>(),
            vec![(ms(0), ms(450))],
            "an install decided after the flag fell excuses nothing before it",
        );

        // 2. Server 1 holds `SINGLE_GROUP`; its replica of `OTHER_RANGE` is silent
        //    throughout and is still flagged.
        let records = vec![
            record(ms(0), ms(0), Some(1), term(1, 1, "follower", None)),
            record(
                ms(0),
                ms(0),
                Some(1),
                term_of(1, OTHER_RANGE, 1, "follower"),
            ),
            silence(ms(450)),
            released(ms(300), ms(520), 1, SINGLE_GROUP),
        ];
        assert_eq!(
            report(records, Vec::new())
                .timer_gaps(TimerResets::ALL)
                .iter()
                .map(|gap| (gap.range, gap.since, gap.at))
                .collect::<Vec<_>>(),
            vec![(OTHER_RANGE, ms(0), ms(450))],
            "the hold is the released range's alone: the node's other replicas are measured",
        );

        // 3. A switch whose host rebuilt no replica: the read-back and the completion,
        //    decided at 300 ms and durable at 520 ms, with no restatement, and the
        //    release at the same instant. Silent to 970 ms, it is caught from the
        //    release; the check as it stood left it out of the running set for good.
        let mut records = vec![
            record(ms(0), ms(0), Some(1), term(1, 1, "follower", None)),
            silence(ms(450)),
        ];
        records.extend(live_install(ms(300), ms(520), 1, SINGLE_GROUP));
        records.pop();
        records.push(released(ms(300), ms(520), 1, SINGLE_GROUP));
        records.push(silence(ms(970)));
        let rebuilt_none = report(records, Vec::new());
        assert_eq!(
            rebuilt_none
                .timer_gaps(TimerResets::ALL)
                .iter()
                .map(|gap| (gap.since, gap.at))
                .collect::<Vec<_>>(),
            vec![(ms(520), ms(970))],
            "a switch that rebuilt no replica closes its hold at the release",
        );
        assert_eq!(
            rebuilt_none.timer_gaps(TimerResets::WITHOUT_RELEASED_HOLD),
            Vec::new(),
            "the check as it stood on 0d67f99 never closed that hold",
        );

        // 4. A leader held and let go keeps its role: no gap, though it is silent.
        let records = vec![
            record(ms(0), ms(0), Some(1), term(1, 1, "leader", None)),
            released(ms(300), ms(520), 1, SINGLE_GROUP),
            silence(ms(970)),
        ];
        assert_eq!(
            report(records, Vec::new()).timer_gaps(TimerResets::ALL),
            Vec::new(),
            "a released range keeps the core it had, and a leader's timer is not checked",
        );
    }

    /// A node that holds its replica to delete it stops the core's ticks, so no election is due
    /// from the hold on (D-166). Here the replica heard a leader last at 0 ms, its node holds it
    /// at 300 ms, and its bound is 400 ms. The deletion that ends the hold leaves nothing to
    /// measure. Where the node lets the hold go with nothing deleted, at 520 ms, the check leaves
    /// the hold out, and 100 ms of the bound are left: a core that campaigns in them is
    /// correct, and one that never does is caught. A hold that a crash or the end of the run cuts
    /// has no end, and excuses nothing. The core that the next start makes is measured from there.
    // D-166
    #[test]
    fn a_core_held_for_its_deletion_owes_no_election_until_the_hold_ends() {
        let replica = (1, SINGLE_GROUP);
        let (server, range) = replica;
        let on = |millis: u64, event: TraceEvent| record(ms(millis), ms(millis), Some(1), event);
        let held = [
            on(0, term(1, 1, "follower", None)),
            on(300, TraceEvent::RangeCollectionHeld { server, range }),
            silence(ms(450)),
        ];
        let gaps = |resets: TimerResets, rest: &[TraceRecord]| -> Vec<(Instant, Instant)> {
            report([&held[..], rest].concat(), Vec::new())
                .timer_gaps(resets)
                .iter()
                .map(|gap| {
                    assert_eq!((gap.server, gap.range), replica);
                    (gap.since, gap.at)
                })
                .collect()
        };
        let released = on(520, TraceEvent::RangeCollectionReleased { server, range });
        let removed = on(520, range_removed(SINGLE_GROUP));
        let crashed = [
            record(
                ms(520),
                ms(520),
                None,
                TraceEvent::NodeCrashed {
                    node: ananke_env::NodeId::new(1),
                },
            ),
            silence(ms(1000)),
            on(1100, term(1, 1, "follower", None)),
        ];

        let deleted = [removed, silence(ms(2000))];
        assert_eq!(gaps(TimerResets::ALL, &deleted), Vec::new());
        let in_the_hold = (ms(0), ms(450));
        assert_eq!(
            gaps(TimerResets::WITHOUT_COLLECTION_HOLD, &deleted),
            [in_the_hold],
            "the check before it knew of the hold measures the held core"
        );
        assert_eq!(gaps(TimerResets::ALL, &[]), [in_the_hold]);

        let campaigns = on(620, term(1, 1, "pre-candidate", None));
        let in_time = [released.clone(), campaigns, silence(ms(1020))];
        assert_eq!(gaps(TimerResets::ALL, &in_time), Vec::new());
        let quiet = |millis: u64| [released.clone(), silence(ms(millis))];
        assert_eq!(gaps(TimerResets::ALL, &quiet(620)), Vec::new());
        assert_eq!(
            gaps(TimerResets::ALL, &quiet(621)),
            [(ms(0), ms(621))],
            "let go, it owes an election by what its bound had left at the hold"
        );

        let started = [&crashed[..], &[silence(ms(1490))]].concat();
        assert_eq!(gaps(TimerResets::ALL, &started), [in_the_hold]);
        let silent = [&crashed[..], &[silence(ms(1510))]].concat();
        let after = (ms(1100), ms(1510));
        assert_eq!(gaps(TimerResets::ALL, &silent), [in_the_hold, after]);
    }

    /// The exemption of a held core is that one replica's and begins at the hold (D-166). A
    /// silence that passed the bound before it is a gap. So is one of the node's replica of
    /// another range, and of another node's replica of the same range. A release of a replica
    /// that no hold took changes nothing: it gives a silent core no new bound. Nor does a second
    /// release of the same hold, which was over with the first.
    // D-166
    #[test]
    fn the_hold_of_a_collection_exempts_one_replica_and_nothing_before_it() {
        const OTHER_RANGE: u64 = SINGLE_GROUP + 1;
        let on = |millis: u64, node: u64, event: TraceEvent| {
            record(ms(millis), ms(millis), Some(node), event)
        };
        let held = |server, range| TraceEvent::RangeCollectionHeld { server, range };
        let gaps = |records: Vec<TraceRecord>| -> Vec<(u64, u64, Instant, Instant)> {
            report(records, Vec::new())
                .timer_gaps(TimerResets::ALL)
                .iter()
                .map(|gap| (gap.server, gap.range, gap.since, gap.at))
                .collect()
        };
        let followers = [
            on(0, 1, term_of(1, SINGLE_GROUP, 1, "follower")),
            on(0, 1, term_of(1, OTHER_RANGE, 1, "follower")),
            on(0, 2, term_of(2, SINGLE_GROUP, 1, "follower")),
        ];

        let mut late = followers[..1].to_vec();
        late.push(silence(ms(410)));
        late.push(on(420, 1, held(1, SINGLE_GROUP)));
        late.push(on(800, 1, range_removed(SINGLE_GROUP)));
        late.push(silence(ms(2000)));
        assert_eq!(gaps(late), [(1, SINGLE_GROUP, ms(0), ms(410))]);

        let mut beside = followers.to_vec();
        beside.push(on(300, 1, held(1, SINGLE_GROUP)));
        beside.push(silence(ms(410)));
        beside.push(on(420, 1, range_removed(SINGLE_GROUP)));
        assert_eq!(
            gaps(beside),
            [
                (2, SINGLE_GROUP, ms(0), ms(410)),
                (1, OTHER_RANGE, ms(0), ms(410)),
            ]
        );

        let mut never_held = followers[..1].to_vec();
        never_held.push(on(
            300,
            1,
            TraceEvent::RangeCollectionReleased {
                server: 1,
                range: SINGLE_GROUP,
            },
        ));
        never_held.push(silence(ms(410)));
        assert_eq!(gaps(never_held), [(1, SINGLE_GROUP, ms(0), ms(410))]);

        let let_go = |millis: u64| {
            let (server, range) = (1, SINGLE_GROUP);
            let released = TraceEvent::RangeCollectionReleased { server, range };
            on(millis, 1, released)
        };
        let mut twice_let_go = followers[..1].to_vec();
        twice_let_go.push(on(100, 1, held(1, SINGLE_GROUP)));
        twice_let_go.extend([let_go(200), let_go(350), silence(ms(501))]);
        assert_eq!(gaps(twice_let_go), [(1, SINGLE_GROUP, ms(0), ms(501))]);
    }

    /// A hold that nothing ends is a gap itself once it has lasted longer than the bound of the
    /// check, 400 ms. Here it begins at 300 ms. Such a hold is too long to excuse its replica
    /// either, which heard a leader last at 0 ms, so the silence of the core is a gap beside it.
    /// An end takes the hold's own gap away, at the deletion or at the release, and leaves the
    /// silence. The end of another replica's hold does not end it. An append of the leader starts
    /// the clock of the silence again, and does not put the hold's gap off, since a held core
    /// takes none. That the replica is a learner excuses it from the silence and not from the
    /// hold. A crash cuts the hold and does not end it: one of 400 ms by then is no gap, and a
    /// longer one is, whatever becomes of the next hold. A crash of another node does neither.
    // D-166
    #[test]
    fn a_collections_hold_that_nothing_ends_is_a_gap_past_the_bound() {
        const OTHER_RANGE: u64 = SINGLE_GROUP + 1;
        let on = |millis: u64, node: u64, event: TraceEvent| {
            record(ms(millis), ms(millis), Some(node), event)
        };
        let quiet = |millis: u64| silence(ms(millis));
        let hold = |millis: u64| {
            let (server, range) = (1, SINGLE_GROUP);
            on(millis, 1, TraceEvent::RangeCollectionHeld { server, range })
        };
        let let_go = |server, range| TraceEvent::RangeCollectionReleased { server, range };
        let gaps = |rest: Vec<TraceRecord>| -> Vec<TimerGap> {
            let mut records = vec![on(0, 1, term(1, 1, "follower", None))];
            records.extend(rest);
            report(records, Vec::new()).timer_gaps(TimerResets::ALL)
        };
        let times = |rest: Vec<TraceRecord>| -> Vec<(Instant, Instant, bool)> {
            let found = gaps(rest);
            found
                .iter()
                .map(|gap| (gap.since, gap.at, gap.held))
                .collect()
        };
        let silent = |by: u64| (ms(0), ms(by), false);
        let endless = (ms(300), ms(710), true);

        assert_eq!(times(vec![hold(300), quiet(700)]), [silent(700)]);
        assert_eq!(
            times(vec![hold(300), quiet(710), quiet(2000)]),
            [silent(710), endless]
        );
        assert_eq!(times(vec![quiet(410)]), [silent(410)]);
        let both = gaps(vec![hold(300), quiet(710)]);
        assert_eq!(
            both.iter().map(TimerGap::violation).collect::<Vec<_>>(),
            [
                format!(
                    "timers: server 1's replica of range {SINGLE_GROUP} heard from no leader of \
                     its term and granted no vote since Instant(0ns) and had not campaigned by \
                     Instant(710ms)"
                ),
                format!(
                    "timers: server 1 has held the core of its replica of range {SINGLE_GROUP} \
                     since Instant(300ms) to delete it, and had neither deleted the replica nor \
                     let the core go by Instant(710ms)"
                ),
            ]
        );

        for end in [range_removed(SINGLE_GROUP), let_go(1, SINGLE_GROUP)] {
            let ended = vec![hold(300), quiet(710), on(900, 1, end), quiet(950)];
            assert_eq!(times(ended), [silent(710)]);
        }
        for (node, end) in [
            (1, range_removed(OTHER_RANGE)),
            (2, range_removed(SINGLE_GROUP)),
            (1, let_go(1, OTHER_RANGE)),
            (2, let_go(2, SINGLE_GROUP)),
        ] {
            let another = vec![hold(300), on(500, node, end), quiet(710)];
            assert_eq!(times(another), [silent(500), endless]);
        }

        let [sent, delivered] = append_at(ms(395));
        assert_eq!(
            times(vec![hold(300), sent, delivered, quiet(710)]),
            [endless]
        );
        // It knows that entry to be committed, so it owes no election (D-213).
        let learner = [
            on(
                0,
                1,
                TraceEvent::RaftConfig {
                    server: 1,
                    range: SINGLE_GROUP,
                    index: 1,
                    old: vec![2, 3],
                    new: Vec::new(),
                    joint: false,
                    learners: vec![1],
                },
            ),
            on(
                0,
                1,
                TraceEvent::RaftCommit {
                    server: 1,
                    range: SINGLE_GROUP,
                    term: 1,
                    index: 1,
                },
            ),
        ];
        assert_eq!(times([&learner[..], &[quiet(710)]].concat()), []);
        assert_eq!(
            times([&learner[..], &[hold(300), quiet(710)]].concat()),
            [endless]
        );

        let crash = |millis: u64, node: u32| {
            let node = ananke_env::NodeId::new(node);
            record(
                ms(millis),
                ms(millis),
                None,
                TraceEvent::NodeCrashed { node },
            )
        };
        let next = || {
            vec![
                on(1100, 1, term(1, 1, "follower", None)),
                hold(1200),
                on(1210, 1, range_removed(SINGLE_GROUP)),
                quiet(2000),
            ]
        };
        let within = [vec![hold(300), quiet(700), crash(700, 1)], next()].concat();
        assert_eq!(times(within), [silent(700)]);
        let past = [vec![hold(300), quiet(710), crash(710, 1)], next()].concat();
        assert_eq!(times(past), [silent(710), endless]);
        let mut beside = vec![hold(300), crash(350, 2), quiet(710)];
        assert_eq!(times(beside.clone()), [silent(710), endless]);
        beside.push(on(800, 1, range_removed(SINGLE_GROUP)));
        assert_eq!(times(beside), [silent(710)]);
    }

    /// A hold that nothing ends is a gap whatever its replica was before. One that leads, one that
    /// was re-seeded and one whose term the trace has not told owe no election. A hold of theirs is
    /// asked for its length all the same. The bound goes by the clock of the node that holds, and
    /// the other nodes run true here: it is 320 ms where that clock runs a quarter fast, and 500 ms
    /// where it runs a fifth slow. A follower's silence is a gap beside each.
    ///
    /// The next hold of the replica cuts such a hold, as a crash does. The first hold is a gap if
    /// it was past the bound by then, although the next one ends. If it was not, only the next
    /// one is asked for its length, from where it began. A follower that the first one excused,
    /// and that has given no sign of life, is silent since before it all the same. A hold of
    /// another replica cuts nothing.
    // D-166
    #[test]
    fn a_hold_without_an_end_is_a_gap_on_any_replica_and_until_its_next_hold() {
        const OTHER_RANGE: u64 = SINGLE_GROUP + 1;
        let on = |millis: u64, node: u64, event: TraceEvent| {
            record(ms(millis), ms(millis), Some(node), event)
        };
        let quiet = |millis: u64| silence(ms(millis));
        let hold = |millis: u64, server: u64, range: u64| {
            let held = TraceEvent::RangeCollectionHeld { server, range };
            on(millis, server, held)
        };
        let mine = |millis: u64| hold(millis, 1, SINGLE_GROUP);
        let let_go = |server, range| TraceEvent::RangeCollectionReleased { server, range };
        let starts = |role| on(0, 1, term(1, 1, role, None));
        let by_clock = |ppm: i64, records: Vec<TraceRecord>| -> Vec<(Instant, Instant, bool)> {
            let mut report = report(records, Vec::new());
            report.schedule.drifts.fill(0);
            report.schedule.drifts[0] = ppm;
            let found = report.timer_gaps(TimerResets::ALL);
            found
                .iter()
                .map(|gap| (gap.since, gap.at, gap.held))
                .collect()
        };
        let times = |records: Vec<TraceRecord>| by_clock(0, records);
        let silent = |by: u64| (ms(0), ms(by), false);
        let endless = [(ms(300), ms(710), true)];

        for (ppm, bound) in [(250_000, 320), (0, 400), (-200_000, 500)] {
            let after = |role, millis: u64| {
                let records = vec![starts(role), mine(300), quiet(300 + millis)];
                by_clock(ppm, records)
            };
            let past = (ms(300), ms(301 + bound), true);
            assert_eq!(after("leader", bound), [], "{ppm} ppm");
            assert_eq!(after("leader", bound + 1), [past], "{ppm} ppm");
            assert_eq!(after("follower", bound), [silent(300 + bound)], "{ppm} ppm");
            assert_eq!(
                after("follower", bound + 1),
                [silent(301 + bound), past],
                "{ppm} ppm"
            );
        }

        let reseeded = TraceEvent::RaftReseeded {
            server: 1,
            range: SINGLE_GROUP,
        };
        for (what, before) in [
            ("it leads", vec![starts("leader")]),
            (
                "it was re-seeded",
                vec![starts("follower"), on(0, 1, reseeded)],
            ),
            ("the trace has no term of it", Vec::new()),
        ] {
            let runs = [before.clone(), vec![quiet(710)]].concat();
            assert_eq!(times(runs), [], "{what}, and its core runs");
            let held = [before, vec![mine(300), quiet(710)]].concat();
            assert_eq!(times(held), endless, "{what}");
        }

        let with_silence = |by: u64, holds: &[(Instant, Instant, bool)]| -> Vec<_> {
            [&[silent(by)][..], holds].concat()
        };
        for end in [range_removed(SINGLE_GROUP), let_go(1, SINGLE_GROUP)] {
            let past = |role| {
                times(vec![
                    starts(role),
                    mine(300),
                    quiet(710),
                    mine(50_000),
                    on(50_010, 1, end.clone()),
                    quiet(50_020),
                ])
            };
            assert_eq!(past("leader"), endless, "the next hold ends at {end:?}");
            assert_eq!(past("follower"), with_silence(710, &endless), "{end:?}");
            let within = |role| {
                times(vec![
                    starts(role),
                    mine(300),
                    mine(600),
                    on(610, 1, end.clone()),
                    quiet(990),
                ])
            };
            assert_eq!(within("leader"), [], "the next hold ends at {end:?}");
            assert_eq!(within("follower"), with_silence(600, &[]), "{end:?}");
        }
        let neither = |role| {
            times(vec![
                starts(role),
                mine(300),
                mine(600),
                quiet(1000),
                quiet(1001),
            ])
        };
        let next = [(ms(600), ms(1001), true)];
        assert_eq!(neither("leader"), next);
        assert_eq!(neither("follower"), with_silence(600, &next));
        for (server, range) in [(1, OTHER_RANGE), (2, SINGLE_GROUP)] {
            let another = vec![
                starts("follower"),
                mine(300),
                hold(400, server, range),
                on(450, server, let_go(server, range)),
                quiet(590),
                on(600, 1, range_removed(SINGLE_GROUP)),
                quiet(1300),
            ];
            let what = format!("a hold of server {server}'s replica of range {range}");
            assert_eq!(times(another), [], "{what}");
        }
    }

    /// A hold to delete a replica excuses it for as long as three minimum election timeouts of its
    /// node's clock, and one that lasts longer excuses nothing. That is 300 ms by a true clock,
    /// 240 ms by one that runs a quarter fast, and 375 ms by one that runs a fifth slow. The other
    /// nodes run true here.
    ///
    /// The replica heard a leader last at 0 ms, and its node holds it at 250 ms. The hold ends at
    /// the deletion or at the release. At the bound the replica owes no election until then. One
    /// millisecond past it the replica is silent since 0 ms, as if there were no hold. A hold that
    /// a crash of the node cuts, or the end of the run, excuses nothing at any length.
    ///
    /// The release of a hold that excuses lets the clock go on: the replica was silent for 90 ms
    /// before a hold of 300 ms, so it owes its election 310 ms after the release. An append that
    /// comes in the hold is a sign of life. Its silence begins there, and what is left of the hold
    /// does not count.
    // D-166
    #[test]
    fn a_hold_excuses_its_replica_up_to_its_bound_and_not_at_all_past_it() {
        let (server, range) = (1, SINGLE_GROUP);
        let on = |millis: u64, event: TraceEvent| record(ms(millis), ms(millis), Some(1), event);
        let starts = || on(0, term(1, 1, "follower", None));
        let hold = |millis: u64| on(millis, TraceEvent::RangeCollectionHeld { server, range });
        let let_go = TraceEvent::RangeCollectionReleased { server, range };
        let crash = TraceEvent::NodeCrashed {
            node: ananke_env::NodeId::new(1),
        };
        let gaps = |ppm: i64, resets: TimerResets, records: Vec<TraceRecord>| -> Vec<_> {
            let mut report = report(records, Vec::new());
            report.schedule.drifts.fill(0);
            report.schedule.drifts[0] = ppm;
            let found = report.timer_gaps(resets);
            found
                .iter()
                .map(|gap| (gap.since, gap.at, gap.held))
                .collect()
        };

        let ends = [
            ("the deletion", range_removed(SINGLE_GROUP)),
            ("the release", let_go.clone()),
        ];
        for (ppm, bound) in [(250_000, 240), (0, 300), (-200_000, 375)] {
            for (what, end) in &ends {
                let lasts = |millis: u64| {
                    let until = 250 + millis;
                    let quiet = silence(ms(until - 1));
                    vec![starts(), hold(250), quiet, on(until, end.clone())]
                };
                let what = format!("ended by {what}, by a clock of {ppm} ppm");
                let at_the_bound = gaps(ppm, TimerResets::ALL, lasts(bound));
                assert_eq!(at_the_bound, [], "{what}");
                let past = [(ms(0), ms(250 + bound), false)];
                let one_more = gaps(ppm, TimerResets::ALL, lasts(bound + 1));
                assert_eq!(one_more, past, "{what}");
                let unknown = gaps(ppm, TimerResets::WITHOUT_COLLECTION_HOLD, lasts(bound + 1));
                assert_eq!(unknown, past, "{what}");
            }
        }

        for (what, cut) in [
            ("the run's end", silence(ms(402))),
            ("a crash", on(402, crash)),
        ] {
            let held = |quiet: u64| vec![starts(), hold(250), silence(ms(quiet)), cut.clone()];
            let past = [(ms(0), ms(401), false)];
            assert_eq!(gaps(0, TimerResets::ALL, held(401)), past, "{what}");
        }

        let released = |at: u64, rest: &[u64]| {
            let mut records = vec![starts(), hold(90), on(at, let_go.clone())];
            records.extend(rest.iter().map(|&millis| silence(ms(millis))));
            gaps(0, TimerResets::ALL, records)
        };
        assert_eq!(released(390, &[401, 700]), []);
        assert_eq!(released(390, &[701]), [(ms(0), ms(701), false)]);
        assert_eq!(released(391, &[400]), []);
        assert_eq!(released(391, &[401]), [(ms(0), ms(401), false)]);

        let heard = |last: u64| {
            let [sent, delivered] = append_at(ms(190));
            let end = [on(390, let_go.clone()), silence(ms(last))];
            let records = [vec![starts(), hold(90), sent, delivered], end.to_vec()].concat();
            gaps(0, TimerResets::ALL, records)
        };
        assert_eq!(heard(790), []);
        assert_eq!(heard(791), [(ms(190), ms(791), false)]);
    }

    /// Both lengths are by the node's own clock: 300 ms from the deletion's turn, and 2 s in all.
    /// The replica is held at 250 ms, and an install of another range ends in the hold.
    // D-247
    #[test]
    fn both_lengths_of_a_hold_for_a_deletion_are_by_the_nodes_clock() {
        let (server, range) = (1, SINGLE_GROUP);
        let on = |millis: u64, event: TraceEvent| record(ms(millis), ms(millis), Some(1), event);
        let named = |ppm: i64, installed: u64, removed: u64| {
            let install = TraceEvent::RaftSnapshot {
                server,
                range: 7,
                last_index: 9,
                last_term: 1,
                taken: false,
            };
            let records = vec![
                on(0, term(1, 1, "follower", None)),
                on(250, TraceEvent::RangeCollectionHeld { server, range }),
                record(ms(installed), ms(0), Some(server), install),
                silence(ms(removed - 1)),
                on(removed, range_removed(range)),
            ];
            let mut report = report(records, Vec::new());
            report.schedule.drifts.fill(ppm);
            !report.timer_gaps(TimerResets::ALL).is_empty()
        };
        // A clock that is right, one a quarter fast, one a fifth slow, and one that stands almost.
        for (ppm, turn, whole) in [
            (0, 300, 2000),
            (250_000, 240, 1600),
            (-200_000, 375, 2500),
            (-750_000, 1200, 8000),
        ] {
            for (late, is_named) in [(0, false), (1, true)] {
                let from_its_turn = named(ppm, 500, 500 + turn + late);
                assert_eq!(from_its_turn, is_named, "{ppm}, from its turn, {late}");
                let in_all = named(ppm, 240 + whole, 250 + whole + late);
                assert_eq!(in_all, is_named, "{ppm}, in all, {late}");
            }
        }
    }

    /// A hold is measured from the deletion's turn: from where the node last ended an install of
    /// another range in the hold, or a take of one that it had begun before the hold. The whole
    /// hold may be no longer than an install's.
    ///
    /// The replica heard a leader last at 0 ms and is held at 250 ms. The deletion excuses it if it
    /// comes by 300 ms after its turn and by 2 s after 250 ms. One millisecond later, and the
    /// replica is silent since 0 ms. A hold that nothing ends is a gap 400 ms after its turn, or
    /// after 2 s in all, whether the run ends in it or a crash cuts it.
    ///
    /// The turn is where the last of the installs and takes ends that stood before the deletion.
    /// Nothing else moves it: no install and no take that ended before the hold, none of another
    /// node, none of the replica's own range, no snapshot that is stated again as it happens, no
    /// take that began with the hold or in it, and no deletion of another range, wherever an install
    /// or a take stands beside it.
    // D-247
    #[test]
    fn a_hold_for_a_deletion_is_measured_from_its_turn_and_in_all() {
        let (server, range) = (1, SINGLE_GROUP);
        let on = |millis: u64, event: TraceEvent| record(ms(millis), ms(millis), Some(1), event);
        // The end of an install, and of a take, is dated back to where the node began it.
        let of = |server: u64, range: u64, taken: bool, began: u64, ended: u64| {
            let event = TraceEvent::RaftSnapshot {
                server,
                range,
                last_index: 9,
                last_term: 1,
                taken,
            };
            record(ms(ended), ms(began), Some(server), event)
        };
        let install = |range: u64, ended: u64| of(server, range, false, 0, ended);
        let take = |range: u64, began: u64, ended: u64| of(server, range, true, began, ended);
        let removed = |range: u64, at: u64| on(at, range_removed(range));
        let crash = |millis: u64| {
            let node = ananke_env::NodeId::new(1);
            on(millis, TraceEvent::NodeCrashed { node })
        };
        let gaps = |jobs: &[&TraceRecord], rest: Vec<TraceRecord>, of_the_hold: bool| -> Vec<_> {
            let held = TraceEvent::RangeCollectionHeld { server, range };
            let mut records = vec![on(0, term(1, 1, "follower", None)), on(250, held)];
            records.extend(jobs.iter().copied().cloned());
            records.extend(rest);
            records.sort_by_key(|record| record.at);
            let mut report = report(records, Vec::new());
            report.schedule.drifts.fill(0);
            let found = report.timer_gaps(TimerResets::ALL).into_iter();
            let found = found.filter(|gap| gap.held == of_the_hold);
            found.map(|gap| (gap.since, gap.at)).collect()
        };
        let without_an_end = |what: &str, jobs: &[&TraceRecord], turn: u64| {
            let last = (turn + 400).min(2250);
            for cut in [false, true] {
                let end = |at: u64| vec![if cut { crash(at) } else { silence(ms(at)) }];
                assert_eq!(gaps(jobs, end(last), true), [], "{what}, {cut}");
                let past = [(ms(250), ms(last + 1))];
                assert_eq!(gaps(jobs, end(last + 1), true), past, "{what}, {cut}");
            }
        };

        let (one, two, early) = (install(7, 400), install(8, 600), install(8, 300));
        let (begun, late) = (take(7, 249, 400), take(8, 260, 500));
        let (sooner, later) = (removed(9, 300), removed(9, 500));
        let short: Vec<_> = (1..=7).map(|n| install(7 + n, 250 + 250 * n)).collect();
        for (turn, what, jobs) in [
            (400, "an install", vec![&one]),
            (400, "a take that had begun", vec![&begun]),
            (600, "two installs", vec![&one, &two]),
            (600, "a take, an install", vec![&begun, &two]),
            (400, "an install, a take", vec![&early, &begun]),
            (400, "an install, a deletion", vec![&one, &later]),
            (400, "a deletion, an install", vec![&sooner, &one]),
            (400, "a take, a deletion", vec![&begun, &later]),
            (400, "a deletion, a take", vec![&sooner, &begun]),
            (400, "an install, a late take", vec![&one, &late]),
            (400, "a take, a late one", vec![&begun, &late]),
            (2000, "installs without an end", short.iter().collect()),
            (250, "nothing", vec![]),
            (250, "a late take", vec![&late]),
            (250, "a take from 250 ms on", vec![&take(7, 250, 400)]),
            (250, "deletions", vec![&sooner, &later]),
            (250, "an install before the hold", vec![&install(7, 240)]),
            (250, "a take before the hold", vec![&take(7, 200, 240)]),
            (250, "node 2's install", vec![&of(2, 7, false, 0, 400)]),
            (250, "node 2's take", vec![&of(2, 7, true, 249, 400)]),
            (250, "its own range's take", vec![&take(range, 249, 400)]),
            (250, "an install, again", vec![&of(1, 7, false, 400, 400)]),
            (250, "a take, again", vec![&of(1, 7, true, 400, 400)]),
        ] {
            let deleted = |at: u64| {
                let end = vec![silence(ms(at - 1)), removed(range, at)];
                gaps(&jobs, end, false)
            };
            let last = (turn + 300).min(2250);
            assert_eq!(deleted(last), [], "{what}");
            // Past 400 ms every record asks for the silence, where the node decided it.
            let asked = jobs.iter().map(|job| job.decided);
            let asked = asked.chain([ms(last)]).filter(|at| *at > ms(400));
            assert_eq!(deleted(last + 1), [(ms(0), asked.min().unwrap())], "{what}");
            without_an_end(what, &jobs, turn);
        }
        // An install of its own range excuses the replica itself. It moves no turn either.
        without_an_end("its own range's install", &[&install(range, 400)], 250);
        // What the node does after a crash is no turn.
        let cut = [&crash(500), &install(7, 640)];
        assert_eq!(gaps(&cut, vec![silence(ms(3000))], true), []);
    }

    /// Only a hold that is alone in a silence excuses its replica. A node that let its core go and
    /// holds it again before the replica gave a sign of life puts the check off no more: the second
    /// hold takes the excuse of the first back, and the replica is silent since before both. It
    /// makes no difference whether anything says that the first one ended, nor how often the node
    /// does it. A campaign is a sign of life, and the next hold after it excuses again.
    // D-166
    #[test]
    fn a_second_hold_in_one_silence_excuses_nothing() {
        let (server, range) = (1, SINGLE_GROUP);
        let on = |millis: u64, event: TraceEvent| record(ms(millis), ms(millis), Some(1), event);
        let hold = |millis: u64| on(millis, TraceEvent::RangeCollectionHeld { server, range });
        let let_go = |millis: u64| {
            let released = TraceEvent::RangeCollectionReleased { server, range };
            on(millis, released)
        };
        let removed = |millis: u64| on(millis, range_removed(SINGLE_GROUP));
        let quiet = |millis: u64| silence(ms(millis));
        let gaps = |rest: Vec<TraceRecord>| -> Vec<(Instant, Instant, bool)> {
            let mut records = vec![on(0, term(1, 1, "follower", None))];
            records.extend(rest);
            let found = report(records, Vec::new()).timer_gaps(TimerResets::ALL);
            found
                .iter()
                .map(|gap| (gap.since, gap.at, gap.held))
                .collect()
        };

        let since_0 = |by: u64| [(ms(0), ms(by), false)];
        let once = vec![hold(100), let_go(200), quiet(500)];
        assert_eq!(gaps(once), []);
        let again = |second: u64| {
            let mut records = vec![hold(100), let_go(200), hold(second)];
            records.extend([400, 401].into_iter().filter(|&t| t > second).map(quiet));
            records.push(removed(550));
            gaps(records)
        };
        assert_eq!(again(200), since_0(401));
        assert_eq!(again(350), since_0(401));
        assert_eq!(again(450), since_0(450));
        // Each of the two is shorter than the bound of a hold, and together they are not.
        let halves = vec![hold(250), let_go(500), hold(500), quiet(740), removed(750)];
        assert_eq!(gaps(halves), since_0(500));
        let unsaid = vec![hold(100), hold(250), quiet(400), quiet(401), removed(450)];
        assert_eq!(gaps(unsaid), since_0(401));
        let over_and_over: Vec<_> = (0..10)
            .flat_map(|turn| [hold(100 + turn * 100), let_go(199 + turn * 100)])
            .collect();
        assert_eq!(gaps(over_and_over), since_0(499));

        let campaigns = on(500, term(1, 1, "pre-candidate", None));
        let alive = vec![
            hold(100),
            let_go(200),
            quiet(450),
            campaigns,
            hold(850),
            quiet(1100),
            removed(1150),
        ];
        assert_eq!(gaps(alive), []);
        // The core steps the ticks that it missed as it is let go, and campaigns in that instant.
        let at_once = on(200, term(1, 1, "pre-candidate", None));
        let campaigned = |second: u64| {
            let end = second + 290;
            let holds = [hold(100), let_go(200), at_once.clone(), hold(second)];
            [&holds[..], &[quiet(end), removed(end)]].concat()
        };
        assert_eq!(gaps(campaigned(600)), []);
        assert_eq!(gaps(campaigned(601)), [(ms(200), ms(601), false)]);
        // One that still ran then is in the silence, and the next hold is the second one in it.
        let in_the_hold = on(150, term(1, 1, "pre-candidate", None));
        let ran = vec![hold(100), in_the_hold, let_go(200), hold(500), quiet(551)];
        assert_eq!(
            gaps([ran, vec![removed(600)]].concat()),
            [(ms(150), ms(551), false)]
        );
    }

    /// A term that a node states of a replica while it holds it to delete it is no start of the
    /// replica, and no sign of life (D-166). A node states one if it builds the core again to give
    /// it back, or if it makes the core a follower as it holds it. The check says the same with
    /// that term as without it: a hold that is alone excuses the replica, and two in one silence
    /// excuse nothing. A candidate's term in a hold is a sign of life. Its silence begins there, and
    /// the rest of the hold does not count.
    // D-166
    #[test]
    fn a_term_that_is_stated_in_a_hold_is_no_start() {
        let (server, range) = (1, SINGLE_GROUP);
        let on = |millis: u64, event: TraceEvent| record(ms(millis), ms(millis), Some(1), event);
        let hold = |millis: u64| on(millis, TraceEvent::RangeCollectionHeld { server, range });
        let let_go = |millis: u64| {
            let released = TraceEvent::RangeCollectionReleased { server, range };
            on(millis, released)
        };
        let removed = |millis: u64| on(millis, range_removed(SINGLE_GROUP));
        let quiet = |millis: u64| silence(ms(millis));
        let states = |millis: u64| on(millis, term(1, 1, "follower", None));
        let gaps = |rest: Vec<TraceRecord>| -> Vec<(Instant, Instant, bool)> {
            let mut records = vec![states(0)];
            records.extend(rest);
            let found = report(records, Vec::new()).timer_gaps(TimerResets::ALL);
            found
                .iter()
                .map(|gap| (gap.since, gap.at, gap.held))
                .collect()
        };
        let since_0 = |by: u64| [(ms(0), ms(by), false)];

        // Two holds of 250 ms in one silence. The term comes as the first begins, or as it ends.
        for at in [250, 500] {
            let twice = vec![
                hold(250),
                states(at),
                let_go(500),
                hold(500),
                quiet(740),
                removed(750),
            ];
            assert_eq!(gaps(twice), since_0(500), "a term at {at} ms");
        }
        // Twenty holds of 290 ms, each with the term at its end, are 5.8 s of silence.
        let over_and_over: Vec<_> = (0..20)
            .map(|turn| 100 + turn * 290)
            .flat_map(|from| {
                let ends = from + 290;
                [hold(from), quiet(ends - 1), states(ends), let_go(ends)]
            })
            .collect();
        assert_eq!(gaps(over_and_over), since_0(679));

        // One hold with the term in it, and then the deletion or the release.
        let deleted = vec![
            hold(300),
            states(420),
            quiet(450),
            removed(590),
            quiet(2000),
        ];
        assert_eq!(gaps(deleted), []);
        let released = |last: u64| vec![hold(300), states(420), let_go(520), quiet(last)];
        assert_eq!(gaps(released(620)), []);
        assert_eq!(gaps(released(621)), [(ms(0), ms(621), false)]);

        let campaigns = on(400, term(1, 1, "pre-candidate", None));
        let alive = |last: u64| vec![hold(250), campaigns.clone(), let_go(500), quiet(last)];
        assert_eq!(gaps(alive(900)), []);
        assert_eq!(gaps(alive(901)), [(ms(400), ms(901), false)]);
    }

    /// The end of a hold for a deletion ends no hold of an install (D-166). The node holds the core
    /// for an install from 300 to 520 ms, and between them says that it gave up a deletion. The core
    /// is held all the same, so nothing is due before 520 ms, nor for 400 ms after it.
    // D-166
    #[test]
    fn the_release_of_a_collection_ends_no_hold_of_an_install() {
        let (server, range) = (1, SINGLE_GROUP);
        let given_up = TraceEvent::RangeCollectionReleased { server, range };
        let gaps = |last: u64| -> Vec<(Instant, Instant)> {
            let records = vec![
                record(ms(0), ms(0), Some(1), term(1, 1, "follower", None)),
                record(ms(400), ms(400), Some(1), given_up.clone()),
                silence(ms(515)),
                released(ms(300), ms(520), server, range),
                silence(ms(last)),
            ];
            let found = report(records, Vec::new()).timer_gaps(TimerResets::ALL);
            found.iter().map(|gap| (gap.since, gap.at)).collect()
        };
        assert_eq!(gaps(920), []);
        assert_eq!(gaps(921), [(ms(520), ms(921))]);
    }

    /// A hold is read from where the node took it to where it ended it, also if the node wrote
    /// either down later (D-047). A node that writes its hold down as it deletes had held the replica
    /// all the while, so a long hold does not look short. The end is asked twice: the hold is over
    /// where the end was decided, and it was as long as up to where that was durable.
    // D-166
    #[test]
    fn a_hold_is_as_long_as_the_node_held_whenever_it_wrote_that_down() {
        let (server, range) = (1, SINGLE_GROUP);
        let own = |at: u64, decided: u64, event| record(ms(at), ms(decided), Some(1), event);
        let hold = |at, decided| {
            let held = TraceEvent::RangeCollectionHeld { server, range };
            own(at, decided, held)
        };
        let let_go = |at, decided| {
            let released = TraceEvent::RangeCollectionReleased { server, range };
            own(at, decided, released)
        };
        let removed = |at| own(at, at, range_removed(range));
        let quiet = |at: u64| silence(ms(at));
        let gaps = |rest: Vec<TraceRecord>| -> Vec<(Instant, Instant, bool)> {
            let mut records = vec![own(0, 0, term(1, 1, "follower", None))];
            records.extend(rest);
            let found = report(records, Vec::new()).timer_gaps(TimerResets::ALL);
            found
                .iter()
                .map(|gap| (gap.since, gap.at, gap.held))
                .collect()
        };
        let since_0 = |by: u64| [(ms(0), ms(by), false)];

        // Taken at 100 ms and written down a second later, a millisecond before its end.
        let late = |end| vec![quiet(450), hold(1100, 100), end];
        assert_eq!(gaps(late(removed(1101))), since_0(450));
        assert_eq!(gaps(late(let_go(1101, 1101))), since_0(450));
        // Of 300 ms, which is the bound, and of one more.
        let ends = |at: u64| vec![hold(at - 1, 150), quiet(449), removed(at), quiet(900)];
        assert_eq!(gaps(ends(450)), []);
        assert_eq!(gaps(ends(451)), since_0(449));

        // Let go at 200 ms, and written down at 300. The hold is over at 200.
        let released = |last: u64| vec![hold(100, 100), let_go(300, 200), quiet(last)];
        assert_eq!(gaps(released(500)), []);
        assert_eq!(gaps(released(501)), since_0(501));
        // Durable 350 ms after the hold was taken, so it is too long to excuse.
        assert_eq!(
            gaps(vec![hold(100, 100), quiet(401), let_go(450, 390)]),
            since_0(401)
        );
        // An end that was decided before the hold leaves nothing of it.
        assert_eq!(
            gaps(vec![hold(100, 100), let_go(200, 90), quiet(401)]),
            since_0(401)
        );
    }

    /// Whatever the timer check's replay reads of a replica means in a hold for its deletion what it
    /// means outside (D-166). So the check with the excuse and the one without know the same of the
    /// replica at every record, and only the length of a silence tells them apart. Here one record of
    /// each kind comes before a hold, in it and after it, on a replica that follows and on one that
    /// leads.
    // D-166
    #[test]
    fn a_hold_for_a_deletion_changes_nothing_that_the_timer_replay_knows() {
        let (server, range) = (1, SINGLE_GROUP);
        let on = |at: u64, event: TraceEvent| record(ms(at), ms(at), Some(1), event);
        let config = |old: Vec<u64>| TraceEvent::RaftConfig {
            server,
            range,
            index: 1,
            old,
            new: Vec::new(),
            joint: false,
            learners: Vec::new(),
        };
        let commit = TraceEvent::RaftCommit {
            server,
            range,
            term: 1,
            index: 1,
        };
        let one = |at: u64| -> Vec<(&str, Vec<TraceRecord>)> {
            let stated = |role| vec![on(at, term(1, 1, role, None))];
            vec![
                ("a follower's term", stated("follower")),
                ("a pre-candidate's term", stated("pre-candidate")),
                ("a candidate's term", stated("candidate")),
                ("a leader's term", stated("leader")),
                (
                    "it leads",
                    vec![on(
                        at,
                        TraceEvent::RaftLeader {
                            server,
                            range,
                            term: 1,
                            last_index: 0,
                        },
                    )],
                ),
                ("a vote", vec![on(at, vote(1))]),
                ("an append", append_at(ms(at)).to_vec()),
                ("its creation", vec![on(at, range_created(range, 0))]),
                (
                    "a change leaves it out",
                    vec![on(at, config(vec![2, 3])), on(at, commit.clone())],
                ),
                ("its configuration", vec![on(at, config(vec![1, 2, 3]))]),
                (
                    "a placeholder",
                    vec![on(at, TraceEvent::RangeReplicaCreated { range })],
                ),
                ("its removal", vec![on(at, range_removed(range))]),
                (
                    "an install",
                    live_install(ms(at - 30), ms(at), server, range),
                ),
                (
                    "an install that is given up",
                    vec![released(ms(at - 30), ms(at), server, range)],
                ),
                ("a staged install", vec![snapshot(ms(at), 1, false)]),
                ("a restatement", restatement(ms(at), 1)),
                (
                    "a new store",
                    vec![on(at, TraceEvent::RaftReseeded { server, range })],
                ),
                (
                    "a crash",
                    vec![on(
                        at,
                        TraceEvent::NodeCrashed {
                            node: ananke_env::NodeId::new(1),
                        },
                    )],
                ),
            ]
        };
        for role in ["follower", "leader"] {
            for (what, records) in [50, 180, 250].into_iter().flat_map(one) {
                let mut all = vec![
                    on(0, term(1, 1, role, None)),
                    on(100, TraceEvent::RangeCollectionHeld { server, range }),
                    on(200, TraceEvent::RangeCollectionReleased { server, range }),
                    silence(ms(190)),
                    silence(ms(300)),
                    silence(ms(700)),
                ];
                let at = records[0].at;
                all.extend(records);
                all.sort_by_key(|record| record.at);
                let run = report(all, Vec::new());
                for index in 0..run.records.len() {
                    let known = |resets| {
                        let probe = Some((index, range, server));
                        let go_on = |_| ControlFlow::Continue(());
                        let replay = run.replay_timers(resets, RecordTime::Decided, go_on, probe);
                        let state = replay.probed.expect("the record was replayed");
                        TimerState {
                            flagged: false,
                            ..state
                        }
                    };
                    assert_eq!(
                        known(TimerResets::ALL),
                        known(TimerResets::WITHOUT_COLLECTION_HOLD),
                        "{what} at {at:?} on a {role}, at record {index}"
                    );
                }
            }
        }

        // And none of them but the removal ends the hold. This one lasts 350 ms, which is too long to
        // excuse, so the silence that it began in is a gap whatever comes next.
        for (what, records) in one(440) {
            if what == "its removal" {
                continue;
            }
            let mut all = vec![
                on(0, term(1, 1, "follower", None)),
                on(350, TraceEvent::RangeCollectionHeld { server, range }),
                silence(ms(405)),
            ];
            all.extend(records);
            all.push(on(
                700,
                TraceEvent::RangeCollectionReleased { server, range },
            ));
            let found = report(all, Vec::new()).timer_gaps(TimerResets::ALL);
            let first = found.first().map(|gap| (gap.since, gap.at));
            assert_eq!(first, Some((ms(0), ms(405))), "{what} in a long hold");
        }
    }

    /// A silence that was past the bound before a hold is a gap, also where the hold's own record is
    /// the first after that (D-166). A replica that leads is asked for no silence, and one whose
    /// leading an install ends in the hold is, from there on. What is left of the hold does not count.
    // D-166
    #[test]
    fn a_hold_hides_no_silence_that_was_past_the_bound_and_none_after_leading() {
        let (server, range) = (1, SINGLE_GROUP);
        let on = |at: u64, event| record(ms(at), ms(at), Some(1), event);
        let hold = |at| on(at, TraceEvent::RangeCollectionHeld { server, range });
        let let_go = |at| on(at, TraceEvent::RangeCollectionReleased { server, range });
        let gaps = |rest: Vec<TraceRecord>| -> Vec<(Instant, Instant)> {
            let mut records = vec![on(0, term(1, 1, "follower", None))];
            records.extend(rest);
            let found = report(records, Vec::new()).timer_gaps(TimerResets::ALL);
            found.iter().map(|gap| (gap.since, gap.at)).collect()
        };
        let removed = |at| on(at, range_removed(range));
        assert_eq!(gaps(vec![hold(400), removed(450)]), []);
        assert_eq!(gaps(vec![hold(401), removed(450)]), [(ms(0), ms(401))]);

        let leads = || vec![on(10, term(1, 1, "leader", None)), hold(100)];
        let led = [leads(), vec![let_go(200), silence(ms(900))]].concat();
        assert_eq!(gaps(led), []);
        let switched = |last: u64| {
            let mut records = leads();
            records.extend(live_install(ms(150), ms(200), server, range));
            records.extend([let_go(210), silence(ms(last))]);
            records
        };
        assert_eq!(gaps(switched(610)), []);
        assert_eq!(gaps(switched(611)), [(ms(200), ms(611))]);
    }

    /// The timer check reads every server that the run has, and not this scenario's three
    /// (D-166). In a run of five nodes node 5's replica follows node 4's. An append from there
    /// resets its clock, so a stretch past the bound since its start is no gap, and one past
    /// the bound since the append is. The bound is by node 5's own clock, which the run's
    /// header has: a fifth slow, it takes 500 ms and not 400 ms.
    // D-166
    #[test]
    fn a_follower_on_node_5_is_measured_from_what_node_4_sends_it() {
        let id = ananke_env::MessageId::new(1);
        let (from, to) = (server_addr(4), server_addr(5));
        let append = Frame {
            from: ServerId(4),
            message: Message::AppendEntries {
                term: 1,
                prev_index: 0,
                prev_term: 0,
                entries: Vec::new(),
                commit: 0,
                sent: 0,
                settled: false,
            },
        };
        let mut records = vec![
            record(ms(0), ms(0), Some(4), term(4, 1, "leader", None)),
            record(ms(0), ms(0), Some(5), term(5, 1, "follower", None)),
            record(
                ms(295),
                ms(295),
                Some(4),
                TraceEvent::MessageSent {
                    id,
                    from,
                    to,
                    payload: append.encode(),
                },
            ),
            record(
                ms(300),
                ms(300),
                Some(5),
                TraceEvent::MessageDelivered {
                    id,
                    from,
                    to,
                    len: 1,
                    dup: false,
                },
            ),
            silence(ms(650)),
        ];
        let over = |drift: i64, records: Vec<TraceRecord>| {
            let mut sim = Sim::new(SimConfig::new(0));
            for drift in [0, 0, 0, 0, drift] {
                sim.add_node_with_clock(0, drift);
            }
            let ended = records.last().expect("the trace has records").at;
            Report::over_a_run(Run {
                seed: 0,
                variants: Variants::default(),
                policy: Policy::Uniform,
                header: sim.run_header(),
                records,
                last_heal: ended,
                ended,
                isolations: Vec::new(),
                history: History::default(),
                clients: ClientStats::default(),
                ranges: vec![SINGLE_GROUP],
                key_range: range_of_key,
                stopped: None,
            })
        };
        let gaps = |report: &Report| -> Vec<(u64, Instant, Instant)> {
            report
                .timer_gaps(TimerResets::ALL)
                .iter()
                .map(|gap| (gap.server, gap.since, gap.at))
                .collect()
        };
        assert_eq!(
            gaps(&over(0, records.clone())),
            Vec::new(),
            "650 ms after its start and 350 ms after node 4's append"
        );
        records.push(silence(ms(710)));
        assert_eq!(gaps(&over(0, records.clone())), [(5, ms(300), ms(710))]);
        assert_eq!(gaps(&over(-200_000, records.clone())), Vec::new());
        records.push(silence(ms(810)));
        assert_eq!(gaps(&over(-200_000, records)), [(5, ms(300), ms(810))]);
    }

    /// A change decided at the very instant an isolation began and traced after it is
    /// before the window by decision time and inside it by durability time, so it is
    /// a straddle: the boundaries the two readings draw (D-051).
    // PROPOSED(D-051): a removed catch is asserted against the isolation or the flag it
    // names.
    #[test]
    fn a_change_decided_at_the_isolations_start_and_traced_inside_it_straddles_it() {
        let isolation = (1, ms(100), ms(500));
        let report = report(
            vec![
                record(ms(0), ms(0), Some(1), term(1, 1, "follower", None)),
                record(ms(102), ms(100), Some(1), term(1, 2, "follower", None)),
            ],
            vec![isolation],
        );
        assert!(
            report
                .isolation_keeps_the_term_by(RecordTime::Durable)
                .is_err()
        );
        assert_eq!(
            report.isolation_keeps_the_term_by(RecordTime::Decided),
            Ok(())
        );
        let straddles = report.isolation_term_straddles();
        assert_eq!(straddles.len(), 1, "{straddles:?}");
        assert_eq!((straddles[0].decided, straddles[0].at), (ms(100), ms(102)));
    }

    // --- What the range key decides in the checks of `sim/` (SHARD.md §8) ---
    //
    // Every event of every sweep in this tree carries one range, so a check keyed
    // by the server alone says exactly what one keyed by (range, server) says on
    // every seed at every tier. These are the records that tell them apart, in the
    // shape the folds above are tested in: a trace of two ranges the keyed check
    // reads one way and a check without the key reads another.

    /// The other range a two-range case uses: the next id after the one a server
    /// runs today.
    const OTHER: u64 = SINGLE_GROUP + 1;

    fn term_of(server: u64, range: u64, term: u64, role: &'static str) -> TraceEvent {
        TraceEvent::RaftTerm {
            server,
            range,
            term,
            role,
            received: None,
        }
    }

    fn vote_in(server: u64, range: u64) -> TraceEvent {
        TraceEvent::RaftVote {
            server,
            range,
            term: 1,
            candidate: 2,
            granted: true,
            pre: false,
        }
    }

    fn range_created(range: u64, floor_term: u64) -> TraceEvent {
        TraceEvent::RangeCreated {
            range,
            cause: ananke_env::RangeCause::Snapshot,
            parent: None,
            start: Bytes::from_static(b""),
            end: Bytes::from_static(b"\xff"),
            generation: 1,
            voters: vec![1, 2, 3],
            floor_index: 0,
            floor_term,
            incarnation: 2,
        }
    }

    fn range_removed(range: u64) -> TraceEvent {
        TraceEvent::RangeRemoved {
            range,
            generation: 1,
            incarnation: 2,
            cause: ananke_env::RangeRemovedCause::Collected,
            kept: None,
        }
    }

    /// Server 1 holds two ranges. It grants a vote in one of them at 300 ms, which
    /// resets that replica's timer and no other's: at 500 ms the replica of the
    /// other range has heard nothing for 500 ms, past its 400 ms bound, and is the
    /// gap. A check keyed by the server alone reads the vote as the node's and sees
    /// no gap at all — the wedged range beside the live one of SHARD.md §8.
    #[test]
    fn one_ranges_reset_does_not_stand_in_for_anothers_silence() {
        let report = report(
            vec![
                record(
                    ms(0),
                    ms(0),
                    Some(1),
                    term_of(1, SINGLE_GROUP, 1, "follower"),
                ),
                record(ms(0), ms(0), Some(1), term_of(1, OTHER, 1, "follower")),
                record(ms(300), ms(300), Some(1), vote_in(1, SINGLE_GROUP)),
                record(
                    ms(500),
                    ms(500),
                    None,
                    TraceEvent::TimeAdvanced { to: ms(500) },
                ),
            ],
            Vec::new(),
        );
        let gaps = report.timer_gaps(TimerResets::ALL);
        assert_eq!(gaps.len(), 1, "{gaps:?}");
        assert_eq!((gaps[0].range, gaps[0].server), (OTHER, 1));
        assert_eq!(
            report.timers_fire_by(RecordTime::Decided),
            Err(gaps[0].violation())
        );
    }

    /// And the keying has not made every quiet range a gap: with both replicas
    /// reset within the bound there is none.
    #[test]
    fn each_ranges_own_reset_keeps_its_own_timer() {
        let report = report(
            vec![
                record(
                    ms(0),
                    ms(0),
                    Some(1),
                    term_of(1, SINGLE_GROUP, 1, "follower"),
                ),
                record(ms(0), ms(0), Some(1), term_of(1, OTHER, 1, "follower")),
                record(ms(300), ms(300), Some(1), vote_in(1, SINGLE_GROUP)),
                record(ms(300), ms(300), Some(1), vote_in(1, OTHER)),
                record(
                    ms(500),
                    ms(500),
                    None,
                    TraceEvent::TimeAdvanced { to: ms(500) },
                ),
            ],
            Vec::new(),
        );
        assert_eq!(report.timer_gaps(TimerResets::ALL), Vec::new());
        assert_eq!(report.timers_fire_by(RecordTime::Decided), Ok(()));
    }

    /// A server that its configuration leaves out owes an election until it knows that entry
    /// to be committed (SHARD.md §8, D-213). Every case is server 1's, whose bound is 400 ms:
    /// at 100 ms an entry at index 7 leaves it out.
    // D-213: a server that its configuration leaves out stands until it knows that it is out.
    #[test]
    fn a_left_out_server_owes_an_election_until_it_knows_it_is_out() {
        let on_1 = |at, event| record(ms(at), ms(at), Some(1), event);
        let follows = |at| on_1(at, term_of(1, SINGLE_GROUP, 1, "follower"));
        let time = |at| {
            record(
                ms(at),
                ms(at),
                None,
                TraceEvent::TimeAdvanced { to: ms(at) },
            )
        };
        let left_out = |at, entry| {
            let mut event = config_in(SINGLE_GROUP, 1, &[2, 3], &[]);
            if let TraceEvent::RaftConfig { index, .. } = &mut event {
                *index = entry;
            }
            on_1(at, event)
        };
        let commits = |at, index| {
            let (server, range, term) = (1, SINGLE_GROUP, 1);
            let event = TraceEvent::RaftCommit {
                server,
                range,
                term,
                index,
            };
            on_1(at, event)
        };
        let starts = |at, applied| {
            let event = TraceEvent::RaftRecovered {
                server: 1,
                range: SINGLE_GROUP,
                term: 1,
                applied,
                last_index: 7,
                incarnation: 1,
                state: ananke_env::RecoveredAs::Neither,
            };
            on_1(at, event)
        };
        let since = |rest: &[TraceRecord]| {
            let mut records = vec![follows(0), left_out(100, 7)];
            records.extend_from_slice(rest);
            report(records, Vec::new())
                .timer_gaps(TimerResets::ALL)
                .iter()
                .map(|gap| gap.since)
                .collect::<Vec<_>>()
        };
        assert_eq!(since(&[time(401)]), [ms(0)], "it knows of no commit");
        assert_eq!(
            since(&[commits(200, 6), time(401)]),
            [ms(0)],
            "it knows of the entry before"
        );
        assert_eq!(
            since(&[commits(200, 7), time(401), time(1_000)]),
            Vec::new(),
            "it knows that it is out"
        );
        // A crash forgets the commit index and keeps the applied one.
        let crash = || {
            let node = NodeId::new(1);
            on_1(300, TraceEvent::NodeCrashed { node })
        };
        assert_eq!(
            since(&[
                commits(200, 7),
                crash(),
                left_out(350, 7),
                starts(350, 6),
                follows(350),
                time(751),
            ]),
            [ms(350)],
            "a start that has not applied the entry"
        );
        assert_eq!(
            since(&[
                commits(200, 7),
                crash(),
                left_out(350, 7),
                starts(350, 7),
                follows(350),
                time(751),
            ]),
            Vec::new(),
            "a start that has"
        );
        // What a replica is created from is committed.
        let mut created = range_created(SINGLE_GROUP, 1);
        if let TraceEvent::RangeCreated {
            voters,
            floor_index,
            ..
        } = &mut created
        {
            *voters = vec![2, 3];
            *floor_index = 7;
        }
        let learner = report(vec![on_1(0, created), follows(0), time(401)], Vec::new());
        assert_eq!(
            learner.timer_gaps(TimerResets::ALL),
            Vec::new(),
            "a creation that leaves it out"
        );
        // One that knew it was out, and that takes a later entry that leaves it out too, is
        // measured from there.
        assert_eq!(
            since(&[commits(200, 7), left_out(500, 9), time(900), time(901)]),
            [ms(500)],
            "a later entry that it does not know to be committed"
        );
    }

    /// Only a replica that may campaign owes an election: a voter of its own configuration
    /// in force, on either side of it while it is joint (SHARD.md §8). Every case is server
    /// 1's, whose bound is 400 ms, and every configuration is the one its range began with,
    /// which is committed.
    // D-174: only a replica that may campaign owes an election.
    #[test]
    fn only_a_voter_in_either_half_of_its_configuration_owes_an_election() {
        let follows = |range| record(ms(0), ms(0), Some(1), term_of(1, range, 1, "follower"));
        let config = |at, old: &[u64], new: &[u64]| {
            record(
                ms(at),
                ms(at),
                Some(1),
                config_in(SINGLE_GROUP, 1, old, new),
            )
        };
        let time = |at| {
            record(
                ms(at),
                ms(at),
                None,
                TraceEvent::TimeAdvanced { to: ms(at) },
            )
        };
        let gaps = |records: &[TraceRecord]| {
            report(records.to_vec(), Vec::new())
                .timer_gaps(TimerResets::ALL)
                .iter()
                .map(|gap| (gap.range, gap.since))
                .collect::<Vec<_>>()
        };

        // Dropped from one range at 100 ms and a voter of the other throughout, it owes the
        // other an election at 550 ms and the first none.
        let mut history = vec![
            follows(SINGLE_GROUP),
            follows(OTHER),
            config(100, &[2, 3], &[]),
            time(550),
        ];
        assert_eq!(gaps(&history), [(OTHER, ms(0))], "a non-voter");

        // On the new side of a joint configuration at 700 ms it votes again, and has a whole
        // bound from there. The same configuration stated again at 920 ms gives it no more.
        history.extend([
            config(700, &[2, 3], &[1, 2, 3]),
            config(920, &[2, 3], &[1, 2, 3]),
            time(1_150),
        ]);
        assert_eq!(
            gaps(&history),
            [(OTHER, ms(0)), (SINGLE_GROUP, ms(700))],
            "a voter on the new side"
        );

        // On the old side alone it votes until the change's last entry.
        let leaving = [
            follows(SINGLE_GROUP),
            config(100, &[1, 2, 3], &[2, 3]),
            time(500),
        ];
        assert_eq!(
            gaps(&leaving),
            [(SINGLE_GROUP, ms(0))],
            "a voter on the old side"
        );

        // A creation names the voters the replica starts under. A learner's names others,
        // and it owes nothing until a configuration of its own takes it in.
        let mut created = range_created(SINGLE_GROUP, 1);
        if let TraceEvent::RangeCreated { voters, .. } = &mut created {
            *voters = vec![2, 3];
        }
        let learner = [
            record(ms(0), ms(0), Some(1), created),
            follows(SINGLE_GROUP),
            time(550),
            config(700, &[1, 2, 3], &[]),
            time(1_150),
        ];
        assert_eq!(
            gaps(&learner),
            [(SINGLE_GROUP, ms(700))],
            "a learner, then a voter"
        );
    }

    /// A removed replica owes no election until its node holds the range again (SHARD.md
    /// §8). A term or a configuration traced after the removal does not say that it does. A
    /// `RangeCreated` does, and so does a start that names the range, where a crash cut the
    /// creation between the switch that made the replica and its trace.
    // D-174: only a replica that may campaign owes an election.
    #[test]
    fn a_retired_replica_has_no_timer_until_a_new_replica_is_created() {
        let on_1 = |at, event| record(ms(at), ms(at), Some(1), event);
        let follows = |at| on_1(at, term_of(1, SINGLE_GROUP, 1, "follower"));
        let states = |at| on_1(at, config_in(SINGLE_GROUP, 1, &[1, 2, 3], &[]));
        let time = |at| {
            record(
                ms(at),
                ms(at),
                None,
                TraceEvent::TimeAdvanced { to: ms(at) },
            )
        };
        let since = |rest: Vec<TraceRecord>| {
            let mut records = vec![
                follows(0),
                on_1(100, range_removed(SINGLE_GROUP)),
                follows(150),
                states(175),
                time(650),
            ];
            records.extend(rest);
            report(records, Vec::new())
                .timer_gaps(TimerResets::ALL)
                .iter()
                .map(|gap| gap.since)
                .collect::<Vec<_>>()
        };
        assert_eq!(since(Vec::new()), Vec::new(), "removed");
        assert_eq!(
            since(vec![
                on_1(700, range_created(SINGLE_GROUP, 2)),
                follows(700),
                time(1_200),
            ]),
            [ms(700)],
            "created again"
        );
        let restarted = |ranges| {
            since(vec![
                on_1(
                    750,
                    TraceEvent::NodeCrashed {
                        node: NodeId::new(1),
                    },
                ),
                states(800),
                follows(800),
                on_1(
                    800,
                    TraceEvent::RangesRestated {
                        ranges,
                        run: 2,
                        departed: Vec::new(),
                    },
                ),
                time(1_300),
            ])
        };
        assert_eq!(
            restarted(vec![SINGLE_GROUP]),
            [ms(800)],
            "its creation cut by a crash, and named by the start after it"
        );
        assert_eq!(
            restarted(vec![OTHER]),
            Vec::new(),
            "a start that names another range says nothing of this one"
        );
    }

    /// The replicas the timer check asked no election of, by why, as the sweeps print them.
    /// Server 1 holds a learner's replica and a removed one, which are counted. The others
    /// are not: a voter's, one that led when a change dropped it, and a learner's on a
    /// re-seeded store, which was exempt before this skip.
    // D-174: only a replica that may campaign owes an election.
    #[test]
    fn the_timer_checks_skips_are_counted_by_replica() {
        const VOTER: u64 = SINGLE_GROUP + 2;
        const LED: u64 = SINGLE_GROUP + 3;
        const RESEEDED: u64 = SINGLE_GROUP + 4;
        let records = |events: Vec<TraceEvent>| {
            events
                .into_iter()
                .map(|event| record(ms(0), ms(0), Some(1), event))
                .collect::<Vec<_>>()
        };
        let all = records(vec![
            term_of(1, SINGLE_GROUP, 1, "follower"),
            config_in(SINGLE_GROUP, 1, &[2, 3], &[]),
            term_of(1, OTHER, 1, "follower"),
            range_removed(OTHER),
            term_of(1, VOTER, 1, "follower"),
            config_in(VOTER, 1, &[2, 3], &[1, 2, 3]),
            term_of(1, LED, 1, "leader"),
            config_in(LED, 1, &[2, 3], &[]),
            term_of(1, RESEEDED, 1, "follower"),
            TraceEvent::RaftReseeded {
                server: 1,
                range: RESEEDED,
            },
            config_in(RESEEDED, 1, &[2, 3], &[]),
        ]);
        let expected = TimerSkips {
            non_voters: BTreeSet::from([(SINGLE_GROUP, 1)]),
            removed: BTreeSet::from([(OTHER, 1)]),
        };
        assert_eq!(report(all.clone(), Vec::new()).timer_skips(), expected);
        // A trace with a record of any one kind is replayed for the count.
        let one = BTreeSet::from([(SINGLE_GROUP, 1)]);
        let mut learner = range_created(SINGLE_GROUP, 1);
        if let TraceEvent::RangeCreated { voters, .. } = &mut learner {
            *voters = vec![2, 3];
        }
        let removed = TimerSkips {
            removed: one.clone(),
            ..TimerSkips::default()
        };
        let non_voter = TimerSkips {
            non_voters: one,
            ..TimerSkips::default()
        };
        for (alone, event, expected) in [
            ("a removal", range_removed(SINGLE_GROUP), &removed),
            ("a creation without the node", learner, &non_voter),
            (
                "a configuration without it",
                config_in(SINGLE_GROUP, 1, &[2, 3], &[]),
                &non_voter,
            ),
        ] {
            let follows = term_of(1, SINGLE_GROUP, 1, "follower");
            let run = report(records(vec![event, follows]), Vec::new());
            assert_eq!(&run.timer_skips(), expected, "{alone}, and nothing else");
        }
        // The check is asked of a uniform run alone.
        let unfair = Report {
            policy: Policy::Pct { depth: 2 },
            ..report(all, Vec::new())
        };
        assert_eq!(unfair.timer_skips(), TimerSkips::default());
        // And with every replica a voter there is nobody to skip.
        let voters = records(vec![
            range_created(VOTER, 1),
            term_of(1, VOTER, 1, "follower"),
            config_in(VOTER, 1, &[1, 2, 3], &[]),
        ]);
        assert_eq!(
            report(voters, Vec::new()).timer_skips(),
            TimerSkips::default()
        );
    }

    /// A replica's `RangeCreated` arms its election timer, and its `RangeRemoved`
    /// ends it (SHARD.md §8): the replica installed at 300 ms is 200 ms from its
    /// creation at 500 ms, and the one removed at 300 ms has no timer to fire.
    /// Without either arm both are 500 ms past a reset and flagged.
    #[test]
    fn a_creation_arms_a_replicas_timer_and_a_removal_ends_it() {
        let report = report(
            vec![
                record(
                    ms(0),
                    ms(0),
                    Some(1),
                    term_of(1, SINGLE_GROUP, 1, "follower"),
                ),
                record(ms(0), ms(0), Some(1), term_of(1, OTHER, 1, "follower")),
                record(ms(300), ms(300), Some(1), range_created(SINGLE_GROUP, 1)),
                record(ms(300), ms(300), Some(1), range_removed(OTHER)),
                record(
                    ms(500),
                    ms(500),
                    None,
                    TraceEvent::TimeAdvanced { to: ms(500) },
                ),
            ],
            Vec::new(),
        );
        assert_eq!(report.timer_gaps(TimerResets::ALL), Vec::new());
    }

    /// A placeholder is no replica, and the timer check skips it (SHARD.md §8): from
    /// its `RangeReplicaCreated` to its range's `RangeCreated` on the node nothing is
    /// measured of it, and the replica the creation makes is measured from there. Here
    /// server 1's replica of `OTHER` is in the running set from its term at 0 and its
    /// node makes a placeholder of the range at 100 ms — a shape no node of this stage
    /// reaches, since a placeholder is made only where the node holds no replica, which
    /// is why the skip is asked of it directly: at 500 ms, 500 ms past its last reset and
    /// past the 400 ms bound, it is no gap. The install creates the replica at 600 ms and
    /// states its term, as `created_by_install` does, and at 1 100 ms, 500 ms past that,
    /// it is one. Without the skip the first stretch is a gap too.
    // D-109: the timer check skips a placeholder.
    #[test]
    fn a_placeholder_is_not_measured_and_the_replica_its_install_creates_is() {
        let report = report(
            vec![
                record(
                    ms(0),
                    ms(0),
                    Some(1),
                    term_of(1, SINGLE_GROUP, 1, "follower"),
                ),
                record(ms(0), ms(0), Some(1), term_of(1, OTHER, 1, "follower")),
                record(
                    ms(100),
                    ms(100),
                    Some(1),
                    TraceEvent::RangeReplicaCreated { range: OTHER },
                ),
                record(ms(300), ms(300), Some(1), vote_in(1, SINGLE_GROUP)),
                record(
                    ms(500),
                    ms(500),
                    None,
                    TraceEvent::TimeAdvanced { to: ms(500) },
                ),
                record(ms(600), ms(600), Some(1), range_created(OTHER, 1)),
                record(ms(600), ms(600), Some(1), term_of(1, OTHER, 1, "follower")),
                record(ms(650), ms(650), Some(1), vote_in(1, SINGLE_GROUP)),
                record(ms(1_000), ms(1_000), Some(1), vote_in(1, SINGLE_GROUP)),
                record(
                    ms(1_100),
                    ms(1_100),
                    None,
                    TraceEvent::TimeAdvanced { to: ms(1_100) },
                ),
            ],
            Vec::new(),
        );
        let gaps = report.timer_gaps(TimerResets::ALL);
        assert_eq!(gaps.len(), 1, "{gaps:?}");
        assert_eq!((gaps[0].range, gaps[0].server), (OTHER, 1));
        assert_eq!(
            gaps[0].since,
            ms(600),
            "measured from the creation: {gaps:?}"
        );
    }

    /// Pre-vote's property is per (range, server) (SHARD.md §8). Server 1 leads one
    /// range at term 5 and follows the other at term 2; inside the isolation it
    /// steps down in the range it led, at the term it already had. No replica's
    /// term moved. A check that reads the server's terms as one sequence sees the
    /// last record before the window (the follower's term 2) and the last record in
    /// it (the leader's term 5) and reports a raise that never happened.
    #[test]
    fn one_servers_two_ranges_keep_their_terms_apart() {
        let report = report(
            vec![
                record(
                    ms(50),
                    ms(50),
                    Some(1),
                    term_of(1, SINGLE_GROUP, 5, "leader"),
                ),
                record(ms(80), ms(80), Some(1), term_of(1, OTHER, 2, "follower")),
                record(
                    ms(200),
                    ms(200),
                    Some(1),
                    term_of(1, SINGLE_GROUP, 5, "follower"),
                ),
            ],
            vec![(1, ms(100), ms(500))],
        );
        assert_eq!(
            report.isolation_keeps_the_term_by(RecordTime::Decided),
            Ok(())
        );
        assert_eq!(report.isolation_keeps_the_term_by_cause(), Ok(()));
    }

    /// And a replica that does raise its own range's term while its node is cut off
    /// is the violation it always was.
    #[test]
    fn a_replica_that_raises_its_own_ranges_term_while_isolated_is_caught() {
        let report = report(
            vec![
                record(
                    ms(50),
                    ms(50),
                    Some(1),
                    term_of(1, SINGLE_GROUP, 5, "leader"),
                ),
                record(ms(80), ms(80), Some(1), term_of(1, OTHER, 2, "follower")),
                record(ms(200), ms(200), Some(1), term_of(1, OTHER, 3, "candidate")),
            ],
            vec![(1, ms(100), ms(500))],
        );
        assert_eq!(
            report.isolation_keeps_the_term_by(RecordTime::Decided),
            Err(
                "pre-vote: server 1 raised its term from 2 to 3 while isolated from Instant(100ms) to Instant(500ms)"
                    .to_owned()
            )
        );
    }

    /// A range created on the isolated node during the isolation takes the term of
    /// its `RangeCreated` as the term the isolation began with (SHARD.md §8): the
    /// replica did not exist at the start, and the term its creation names is no
    /// election of its own. Without that clause its term reads as a raise from 0.
    #[test]
    fn a_range_created_under_an_isolation_starts_at_its_creations_term() {
        let report = report(
            vec![
                record(
                    ms(50),
                    ms(50),
                    Some(1),
                    term_of(1, SINGLE_GROUP, 4, "follower"),
                ),
                record(ms(200), ms(200), Some(1), range_created(OTHER, 4)),
                record(ms(210), ms(210), Some(1), term_of(1, OTHER, 4, "follower")),
            ],
            vec![(1, ms(100), ms(500))],
        );
        assert_eq!(
            report.isolation_keeps_the_term_by(RecordTime::Decided),
            Ok(())
        );
    }

    /// The checks about time are asked only of a range whose unimpaired replicas
    /// form a majority (SHARD.md §8), where RAFT.md §2 asked it of the cluster: two
    /// of one range's three replicas quarantined by a re-seed leave that range with
    /// no majority, and say nothing about the range beside it. A node's refusal is
    /// its whole store's and impairs every range **on it**, which its per-replica
    /// refusals name (D-077).
    #[test]
    fn a_majority_is_asked_of_each_range_and_a_refusal_is_the_whole_nodes() {
        let quarantined = |server, range| TraceEvent::RaftReseeded { server, range };
        let one_range = report(
            vec![
                record(
                    ms(0),
                    ms(0),
                    Some(1),
                    term_of(1, SINGLE_GROUP, 1, "follower"),
                ),
                record(ms(0), ms(0), Some(1), term_of(1, OTHER, 1, "follower")),
                record(ms(1), ms(1), Some(1), quarantined(1, SINGLE_GROUP)),
                record(ms(2), ms(2), Some(2), quarantined(2, SINGLE_GROUP)),
            ],
            Vec::new(),
        );
        assert_eq!(
            one_range.ranges_with_a_majority_up(),
            BTreeSet::from([OTHER]),
            "one range short of a majority, the other not"
        );
        // A node refused while holding both ranges takes both of its replicas down,
        // and two such nodes leave neither range a majority. The refusal says the
        // node; the per-replica events say which replicas went with it.
        let whole_node = report(
            vec![
                record(
                    ms(0),
                    ms(0),
                    Some(1),
                    term_of(1, SINGLE_GROUP, 1, "follower"),
                ),
                record(ms(0), ms(0), Some(1), term_of(1, OTHER, 1, "follower")),
                record(ms(1), ms(1), Some(1), refused(1)),
                record(ms(1), ms(1), Some(1), replica_refused(1, SINGLE_GROUP)),
                record(ms(1), ms(1), Some(1), replica_refused(1, OTHER)),
                record(ms(2), ms(2), Some(2), refused(2)),
                record(ms(2), ms(2), Some(2), replica_refused(2, SINGLE_GROUP)),
                record(ms(2), ms(2), Some(2), replica_refused(2, OTHER)),
            ],
            Vec::new(),
        );
        assert_eq!(whole_node.ranges_with_a_majority_up(), BTreeSet::new());
    }

    /// The case the old reading got wrong, and the reason D-077 changed it.
    ///
    /// Before D-077 a `RaftRefused` marked its node down for *every range in the run*.
    /// At one group per server that was the same sentence; with four ranges on a node
    /// it is not. Here two nodes are refused holding one range each, and the ranges
    /// they never held — one that existed all along, one created after they were
    /// refused — are untouched by the refusal and must still be asked the checks about
    /// time. Under the old reading every one of them was marked down on both servers,
    /// dropped from this set, and so exempted from the bound, the recovery margin and
    /// every other tooth §8 has: the checks passed because they were never asked.
    ///
    /// The assertion below is the fix's evidence in both directions: the range the
    /// nodes *did* hold is short of a majority and correctly dropped, and the two they
    /// did not are kept. On the old code the expected set was empty.
    // PROPOSED(D-077): a refusal marks down the ranges its node held.
    #[test]
    fn a_refusal_marks_down_only_the_ranges_its_node_held() {
        const LATER: u64 = SINGLE_GROUP + 2;
        let report = report(
            vec![
                record(
                    ms(0),
                    ms(0),
                    Some(1),
                    term_of(1, SINGLE_GROUP, 1, "follower"),
                ),
                // A range that existed all along on other nodes, never on 1 or 2.
                record(ms(0), ms(0), Some(3), term_of(3, OTHER, 1, "follower")),
                // Both nodes hold SINGLE_GROUP alone, and are refused holding it.
                record(ms(1), ms(1), Some(1), refused(1)),
                record(ms(1), ms(1), Some(1), replica_refused(1, SINGLE_GROUP)),
                record(ms(2), ms(2), Some(2), refused(2)),
                record(ms(2), ms(2), Some(2), replica_refused(2, SINGLE_GROUP)),
                // A range created after both refusals, on a node that was not refused.
                record(ms(3), ms(3), Some(3), term_of(3, LATER, 1, "follower")),
            ],
            Vec::new(),
        );
        assert_eq!(
            report.ranges_with_a_majority_up(),
            BTreeSet::from([OTHER, LATER]),
            "a refusal takes down the ranges its node held, and no others"
        );
    }

    /// The other half of the same reading: a replica that comes back is *lifted* out
    /// of the down set, so its range is asked the checks about time again.
    ///
    /// Nothing asserted this half until the review of D-077 planted it. Making the
    /// `RaftRecovered` arm a no-op — every refused replica down for the rest of its
    /// run — passes the whole tree, sweeps included, and it has to: a down set that is
    /// too *large* drops ranges from [`Report::ranges_with_a_majority_up`], and a range
    /// not in that set is one the checks about time are never asked about. The failure
    /// direction is green. That is the same silent exemption D-077 exists to close, one
    /// event along, so the lifting is asserted here rather than left to a sweep that
    /// cannot fail on it.
    // PROPOSED(D-077): a refusal marks down the ranges its node held.
    #[test]
    fn a_recovered_replica_is_lifted_out_and_its_range_is_asked_again() {
        let recovered = |server, range| TraceEvent::RaftRecovered {
            server,
            range,
            term: 1,
            applied: 0,
            last_index: 0,
            incarnation: 2,
            // The replica this test lifts is one a re-seed marked and no install has
            // filled: the state a restatement after Q15's refusal says (D-067).
            state: ananke_env::RecoveredAs::Refused,
        };
        let with = |lift: Vec<TraceRecord>| {
            let mut all = vec![
                record(
                    ms(0),
                    ms(0),
                    Some(1),
                    term_of(1, SINGLE_GROUP, 1, "follower"),
                ),
                record(ms(1), ms(1), Some(1), refused(1)),
                record(ms(1), ms(1), Some(1), replica_refused(1, SINGLE_GROUP)),
                record(ms(2), ms(2), Some(2), refused(2)),
                record(ms(2), ms(2), Some(2), replica_refused(2, SINGLE_GROUP)),
            ];
            all.extend(lift);
            report(all, Vec::new())
        };

        // Two of the three replicas down: the range is not asked.
        assert_eq!(
            with(Vec::new()).ranges_with_a_majority_up(),
            BTreeSet::new(),
            "two replicas down leaves the range short of a majority"
        );

        // One of them re-seeded and restated: one replica down, a majority again.
        assert_eq!(
            with(vec![record(
                ms(3),
                ms(3),
                Some(1),
                recovered(1, SINGLE_GROUP)
            )])
            .ranges_with_a_majority_up(),
            BTreeSet::from([SINGLE_GROUP]),
            "a recovered replica is no longer down, and its range is asked again"
        );

        // A recovery of another range on the same server lifts nothing here: the set
        // is keyed by replica, not by server. That range is one of the run's, and
        // nothing took it down, so it is up — and this one is still short.
        assert_eq!(
            with(vec![record(ms(3), ms(3), Some(1), recovered(1, OTHER))])
                .ranges_with_a_majority_up(),
            BTreeSet::from([OTHER]),
            "a recovery names one replica, and server 1's replica of this range is not it"
        );
    }

    /// And the carve-out is read where it is *used*, not only where it is
    /// computed: the check about time asks it of the gap's own range. Server 1
    /// holds two ranges; both replicas of the other range are quarantined by a
    /// re-seed, so that range has no majority and the range beside it does. The
    /// live range's replica then hears nothing for 500 ms, past its 400 ms bound,
    /// and is the violation. A check that asked the cluster-wide
    /// [`Report::majority_up`] — false here, since one range is short — would skip
    /// every gap of the run and pass: the wedged range beside a live one of
    /// SHARD.md §8, seen from the consuming end.
    #[test]
    fn a_live_ranges_gap_is_flagged_though_the_range_beside_it_has_no_majority() {
        let quarantined = |server, range| TraceEvent::RaftReseeded { server, range };
        let report = report(
            vec![
                record(
                    ms(0),
                    ms(0),
                    Some(1),
                    term_of(1, SINGLE_GROUP, 1, "follower"),
                ),
                record(ms(0), ms(0), Some(1), term_of(1, OTHER, 1, "follower")),
                record(ms(1), ms(1), Some(1), quarantined(1, OTHER)),
                record(ms(2), ms(2), Some(2), quarantined(2, OTHER)),
                record(
                    ms(500),
                    ms(500),
                    None,
                    TraceEvent::TimeAdvanced { to: ms(500) },
                ),
            ],
            Vec::new(),
        );
        assert_eq!(
            report.ranges_with_a_majority_up(),
            BTreeSet::from([SINGLE_GROUP])
        );
        assert!(!report.majority_up(), "the cluster-wide reading is false");
        let gaps = report.timer_gaps(TimerResets::ALL);
        let live_gap = gaps
            .iter()
            .find(|gap| gap.range == SINGLE_GROUP)
            .expect("the live range's replica is past its bound");
        assert_eq!(
            report.timers_fire_by(RecordTime::Decided),
            Err(live_gap.violation())
        );
    }

    /// The write bound is asked per key (SHARD.md §8): one key's write completing
    /// says nothing of the key beside it, which a minimum over every write would
    /// let stand.
    #[test]
    fn the_write_bound_is_asked_of_every_key_written_after_the_heal() {
        let write = |key: &str, ret: Option<u64>| lin::Op {
            process: 1,
            seq: 0,
            call: ms(1),
            ret: ret.map(ms),
            op: ClientOp::Put {
                key: Bytes::from(key.to_owned()),
                value: Bytes::from_static(b"v"),
            },
            result: ret.map(|_| ananke_env::ClientResult::Done),
        };
        let live = vec![record(
            ms(0),
            ms(0),
            Some(1),
            term_of(1, SINGLE_GROUP, 1, "follower"),
        )];
        let with = |ops| Report {
            history: History {
                ops,
                ..History::default()
            },
            ..report(live.clone(), Vec::new())
        };
        // Both keys written and completed: the bound holds of each.
        with(vec![write("k0", Some(100)), write("k1", Some(200))])
            .liveness()
            .unwrap();
        // The second key's writes never completed: the wedge, which the minimum
        // over every write — 99 ms here — would have passed.
        let wedged = with(vec![write("k0", Some(100)), write("k1", None)]);
        assert_eq!(
            wedged.time_to_write_after_heal(),
            Some(Duration::from_millis(100))
        );
        assert_eq!(
            wedged.liveness(),
            Err(
                "liveness: no client write to k1 completed after the last heal at Instant(0ns)"
                    .to_owned()
            )
        );
    }

    /// Records of leader 3 in term 2, one event a millisecond in the order given.
    fn led_by_three(events: Vec<TraceEvent>) -> Vec<TraceRecord> {
        traced_by(events.into_iter().map(|event| (3, event)).collect())
    }

    /// The same, with the node that traced each record named: the maps this fold
    /// keeps are a *replica's*, so a second server's records are what tells them
    /// from one map held for the cluster.
    fn traced_by(events: Vec<(u64, TraceEvent)>) -> Vec<TraceRecord> {
        let start = record(ms(0), ms(0), Some(3), term_of(3, SINGLE_GROUP, 2, "leader"));
        std::iter::once(start)
            .chain(events.into_iter().enumerate().map(|(i, (node, event))| {
                let at = ms(u64::try_from(i).expect("few") + 1);
                record(at, at, Some(node), event)
            }))
            .collect()
    }

    /// A server's record of the configuration in force: joint where `new` is given.
    fn config_of(server: u64, old: &[u64], new: &[u64]) -> TraceEvent {
        config_in(SINGLE_GROUP, server, old, new)
    }

    fn config_in(range: u64, server: u64, old: &[u64], new: &[u64]) -> TraceEvent {
        TraceEvent::RaftConfig {
            server,
            range,
            index: 0,
            old: old.to_vec(),
            new: new.to_vec(),
            joint: !new.is_empty(),
            learners: Vec::new(),
        }
    }

    fn change_accepted(voters: &[u64]) -> TraceEvent {
        change_accepted_in(SINGLE_GROUP, voters)
    }

    fn change_accepted_in(range: u64, voters: &[u64]) -> TraceEvent {
        TraceEvent::RaftChangeAccepted {
            range,
            voters: voters.to_vec(),
            applied: 0,
            term: 2,
        }
    }

    fn match_started(follower: u64, incarnation: u64, matched: u64) -> TraceEvent {
        match_started_in(SINGLE_GROUP, follower, incarnation, matched)
    }

    fn match_started_in(range: u64, follower: u64, incarnation: u64, matched: u64) -> TraceEvent {
        TraceEvent::RaftMatchStarted {
            range,
            follower,
            incarnation,
            matched,
        }
    }

    fn progress_reset(server: u64, follower: u64, incarnation: u64) -> TraceEvent {
        TraceEvent::RaftProgressReset {
            server,
            range: SINGLE_GROUP,
            follower,
            incarnation,
        }
    }

    /// The violation names the leader, its term, the follower and the incarnation.
    fn a_second_first_rise(records: &[TraceRecord], of: &str) -> bool {
        match_starts_are_first_rises(records).is_err_and(|violation| {
            violation.contains("leader 3 of term 2") && violation.contains(of)
        })
    }

    /// Issue #81: a voter removed and re-added inside one leadership is tracked
    /// afresh — `on_change` re-inserts its `Progress` with `match_started: false`
    /// — so its match rises from zero again under the incarnation it never left,
    /// and that rise is a first rise. Two rises inside one window are not, which
    /// is what the check is for: this is the pair, and the membership scenario's
    /// seed 7205 is the run that made the first half of it.
    // PROPOSED(D-079): a first rise per tracking window.
    #[test]
    fn a_voter_re_added_inside_one_term_starts_its_match_afresh() {
        let re_added = led_by_three(vec![
            config_of(3, &[1, 2, 3], &[]),
            change_accepted(&[1, 2, 3, 4]),
            match_started(4, 1, 10),
            config_of(3, &[1, 2, 3, 4], &[]),
            // The shrink drops 4; the grow after it tracks 4 from nothing again.
            change_accepted(&[1, 2, 3]),
            config_of(3, &[1, 2, 3], &[]),
            change_accepted(&[1, 2, 3, 4]),
            match_started(4, 1, 20),
        ]);
        assert_eq!(match_starts_are_first_rises(&re_added), Ok(()));

        let continuous = led_by_three(vec![
            config_of(3, &[1, 2, 3, 4], &[]),
            match_started(4, 1, 10),
            match_started(4, 1, 20),
        ]);
        assert!(
            a_second_first_rise(&continuous, "4's match under incarnation 1"),
            "one continuous rise traced as two first rises must fail the check"
        );
    }

    /// A re-add opens the window of the server re-added and of no other: 5
    /// rejoining excuses nothing of 4's, which the leader never stopped tracking.
    // PROPOSED(D-079): a first rise per tracking window.
    #[test]
    fn a_re_add_opens_the_window_of_the_server_re_added_alone() {
        let records = led_by_three(vec![
            config_of(3, &[1, 2, 3, 4], &[]),
            match_started(4, 1, 10),
            change_accepted(&[1, 2, 3, 4, 5]),
            match_started(5, 1, 15),
            match_started(4, 1, 20),
        ]);
        assert!(
            a_second_first_rise(&records, "4's match under incarnation 1"),
            "5's re-add must not excuse a second first rise of 4's match"
        );
    }

    /// One catch-up phase is one window. The operator repeats its request while
    /// the change is in flight and the leader accepts it again (D-029), holding
    /// the change it already has and tracking nothing afresh: only a
    /// configuration of the leader's own ends the phase.
    // PROPOSED(D-079): a first rise per tracking window.
    #[test]
    fn a_request_repeated_inside_one_catch_up_phase_is_one_window() {
        let records = led_by_three(vec![
            config_of(3, &[1, 2, 3], &[]),
            change_accepted(&[1, 2, 3, 4]),
            match_started(4, 1, 10),
            change_accepted(&[1, 2, 3, 4]),
            match_started(4, 1, 20),
        ]);
        assert!(
            a_second_first_rise(&records, "4's match under incarnation 1"),
            "a repeat of the change in flight tracks nothing afresh"
        );
    }

    /// A change accepted while a joint configuration is in force tracks nothing
    /// afresh either: `on_change` answers from its `new_voters` branch and
    /// returns before it reaches the learners.
    // PROPOSED(D-079): a first rise per tracking window.
    #[test]
    fn a_change_accepted_under_a_joint_configuration_opens_no_window() {
        let records = led_by_three(vec![
            config_of(3, &[1, 2, 3], &[1, 2, 3, 4]),
            match_started(4, 1, 10),
            change_accepted(&[1, 2, 3, 4]),
            match_started(4, 1, 20),
        ]);
        assert!(
            a_second_first_rise(&records, "4's match under incarnation 1"),
            "a change accepted under the joint configuration tracks nothing afresh"
        );
    }

    /// A store's number carried back is a second first rise and stays one, reset or
    /// no reset. A leader forgets a follower's progress at every change of its
    /// incarnation (D-042), so the core does trace a first rise after one; but the
    /// incarnation is in the key, and no store of the correct system takes a number
    /// already used — a fresh store is 1 and a re-seed draws above it. A repeat
    /// from one store's number straight to another's and back is therefore D-042's
    /// one-message window, which SHARD.md §8 asks to be shown rather than allowed.
    /// A 0 between the two is read by the cases after this one.
    // PROPOSED(D-079): a first rise per tracking window.
    #[test]
    fn an_incarnation_carried_back_is_a_second_first_rise() {
        let there_and_back = led_by_three(vec![
            config_of(3, &[1, 2, 3, 4], &[]),
            match_started(4, 1, 10),
            progress_reset(3, 4, 2),
            match_started(4, 2, 20),
            progress_reset(3, 4, 1),
            match_started(4, 1, 30),
        ]);
        assert!(
            a_second_first_rise(&there_and_back, "4's match under incarnation 1"),
            "an incarnation the leader had already retired came back: D-042's case, not a window"
        );
    }

    /// A replica's store opening at a restart, carrying its number.
    fn store_recovered(server: u64, incarnation: u64) -> TraceEvent {
        TraceEvent::RaftRecovered {
            server,
            range: SINGLE_GROUP,
            term: 2,
            applied: 0,
            last_index: 0,
            incarnation,
            state: ananke_env::RecoveredAs::Neither,
        }
    }

    fn store_refused(server: u64) -> TraceEvent {
        TraceEvent::RaftRefused {
            server,
            reason: "lost state".to_owned(),
        }
    }

    /// Leader 3 reads a rise under `incarnation`, a 0 from 4, then the same number
    /// and a rise again: the leader's half of every shape below.
    fn a_rise_a_zero_and_a_rise(incarnation: u64) -> Vec<(u64, TraceEvent)> {
        vec![
            (3, match_started(4, incarnation, 10)),
            (3, progress_reset(3, 4, 0)),
            (3, progress_reset(3, 4, incarnation)),
            (3, match_started(4, incarnation, 10)),
        ]
    }

    /// Seed 8934's shape: the follower holds a store when the leader reads the 0, so
    /// the 0 is older than the store, and the leader tracks the follower afresh. The
    /// old reading took the two rises as a retired number coming back.
    // D-113
    #[test]
    fn a_zero_read_while_the_follower_holds_a_store_is_a_delayed_answer_and_opens_a_window() {
        let mut delayed = vec![(4, store_recovered(4, 7))];
        delayed.extend(a_rise_a_zero_and_a_rise(7));
        assert_eq!(match_starts_are_first_rises(&traced_by(delayed)), Ok(()));

        // The window is the 0's: a rise after the same number with no 0 between is
        // still a second first rise.
        let mut no_zero = vec![
            (4, store_recovered(4, 7)),
            (3, match_started(4, 7, 10)),
            (3, progress_reset(3, 4, 7)),
            (3, match_started(4, 7, 10)),
        ];
        assert!(
            a_second_first_rise(&traced_by(no_zero.clone()), "4's match under incarnation 7"),
            "only a 0 opens a window"
        );
        // And another number's change opens none, where the store is held all along.
        no_zero.insert(2, (3, progress_reset(3, 4, 9)));
        assert!(
            a_second_first_rise(&traced_by(no_zero), "4's match under incarnation 7"),
            "a store's number is no 0"
        );
    }

    /// `RefusalNotDurable`'s shape, the fold's catch: the follower refused its store
    /// and answered 0, and the same number came back when it opened again. Nothing
    /// replaced what it lost, so the 0 opens no window.
    // D-113
    #[test]
    fn a_zero_from_a_refused_follower_opens_no_window() {
        let events = vec![
            (4, store_recovered(4, 1)),
            (3, match_started(4, 1, 10)),
            (4, store_refused(4)),
            (3, progress_reset(3, 4, 0)),
            (4, store_recovered(4, 1)),
            (3, progress_reset(3, 4, 1)),
            (3, match_started(4, 1, 10)),
        ];
        assert!(
            a_second_first_rise(&traced_by(events), "4's match under incarnation 1"),
            "a store that lost its state and opened again as if whole"
        );
    }

    /// With no store of the follower in the trace at all the 0 explains nothing.
    // D-113
    #[test]
    fn a_zero_with_no_store_traced_opens_no_window() {
        assert!(
            a_second_first_rise(
                &traced_by(a_rise_a_zero_and_a_rise(7)),
                "4's match under incarnation 7"
            ),
            "no record says follower 4 holds a store"
        );
    }

    /// D-042's own consequence, "a rejection stamped 0 that is delayed past the
    /// install": the refusal ended one store and the install's `RaftSnapshot`, traced
    /// before its answer goes, is the store the leader read a rise from.
    // D-113
    #[test]
    fn a_refused_followers_zero_delayed_past_its_install_opens_a_window() {
        let mut installed = vec![
            (4, store_recovered(4, 1)),
            (4, store_refused(4)),
            (
                4,
                TraceEvent::RaftSnapshot {
                    server: 4,
                    range: SINGLE_GROUP,
                    last_index: 10,
                    last_term: 2,
                    taken: false,
                },
            ),
        ];
        installed.extend(a_rise_a_zero_and_a_rise(7));
        assert_eq!(match_starts_are_first_rises(&traced_by(installed)), Ok(()));

        // A checkpoint a store took is no install: `taken` is the store's own.
        let mut taken = vec![
            (4, store_recovered(4, 1)),
            (4, store_refused(4)),
            (
                4,
                TraceEvent::RaftSnapshot {
                    server: 4,
                    range: SINGLE_GROUP,
                    last_index: 10,
                    last_term: 2,
                    taken: true,
                },
            ),
        ];
        taken.extend(a_rise_a_zero_and_a_rise(7));
        assert!(a_second_first_rise(
            &traced_by(taken),
            "4's match under incarnation 7"
        ));
    }

    /// A store is the replica's, in its range and on its node: a split's creation
    /// opens one, a removal ends it, and neither says anything of another replica.
    // D-113
    #[test]
    fn a_store_held_is_read_per_range_and_per_node() {
        let created = |range: u64| TraceEvent::RangeCreated {
            range,
            cause: ananke_env::RangeCause::Split,
            parent: Some(SINGLE_GROUP),
            start: Bytes::new(),
            end: Bytes::new(),
            generation: 2,
            voters: vec![3, 4, 5],
            floor_index: 0,
            floor_term: 0,
            incarnation: 7,
        };
        let removed = TraceEvent::RangeRemoved {
            range: SINGLE_GROUP,
            generation: 2,
            incarnation: 7,
            cause: ananke_env::RangeRemovedCause::Collected,
            kept: None,
        };
        let mut held = vec![(4, created(SINGLE_GROUP))];
        held.extend(a_rise_a_zero_and_a_rise(7));
        assert_eq!(match_starts_are_first_rises(&traced_by(held)), Ok(()));

        let mut another_range = vec![(4, created(SINGLE_GROUP + 1))];
        another_range.extend(a_rise_a_zero_and_a_rise(7));
        assert!(a_second_first_rise(
            &traced_by(another_range),
            "4's match under incarnation 7"
        ));

        let mut another_node = vec![(5, created(SINGLE_GROUP))];
        another_node.extend(a_rise_a_zero_and_a_rise(7));
        assert!(a_second_first_rise(
            &traced_by(another_node),
            "4's match under incarnation 7"
        ));

        let mut gone = vec![(4, created(SINGLE_GROUP)), (4, removed)];
        gone.extend(a_rise_a_zero_and_a_rise(7));
        assert!(a_second_first_rise(
            &traced_by(gone),
            "4's match under incarnation 7"
        ));
    }

    /// A delayed 0 opens the window of the follower it is about and of the leader
    /// that read it: follower 5's rises are in no window of 4's.
    // D-113
    #[test]
    fn a_delayed_zero_opens_the_window_of_its_follower_alone() {
        let records = traced_by(vec![
            (4, store_recovered(4, 7)),
            (5, store_recovered(5, 8)),
            (3, match_started(5, 8, 10)),
            (3, progress_reset(3, 4, 0)),
            (3, match_started(5, 8, 20)),
        ]);
        assert!(a_second_first_rise(
            &records,
            "5's match under incarnation 8"
        ));
    }

    /// A term record of the leader's own ends the catch-up phase, as a
    /// configuration of its own does. `become_leader` and `become_follower` clear
    /// the core's change (core.rs:1680, core.rs:1410) and trace a role, not a
    /// configuration, so a leader that accepts a grow, loses the lead and takes it
    /// again re-tracks the same followers with no `RaftConfig` of its own between
    /// the two accepts. Reading only the configuration made the fold open one
    /// window where the core made two, on **2 of 11 220** re-tracks over seeds 0 to
    /// 3 000 (seeds 659 and 7123).
    ///
    /// That staleness was in the strict direction — fewer windows are more
    /// collisions — and the real shape carries a term rise with it, so the key's
    /// own term already told the two rises apart and no verdict was ever wrong.
    /// The case therefore holds the term still, with a restatement rather than an
    /// election, so that the clearing is asserted at all rather than masked by the
    /// term in the key.
    // PROPOSED(D-079): a first rise per tracking window.
    #[test]
    fn a_term_record_of_the_leaders_own_ends_the_catch_up_phase() {
        let restated = led_by_three(vec![
            config_of(3, &[1, 2, 3], &[]),
            change_accepted(&[1, 2, 3, 4]),
            match_started(4, 1, 10),
            // The core this leader runs on is rebuilt and restates its term: its
            // change went with it, so the accept that follows tracks 4 afresh.
            TraceEvent::RaftRecovered {
                server: 3,
                range: SINGLE_GROUP,
                term: 2,
                applied: 0,
                last_index: 0,
                incarnation: 1,
                // Nothing refused this replica: the rebuild is of the core alone, so
                // its store carries no mark (D-081's `state` on a restatement).
                state: ananke_env::RecoveredAs::Neither,
            },
            change_accepted(&[1, 2, 3, 4]),
            match_started(4, 1, 20),
        ]);
        assert_eq!(match_starts_are_first_rises(&restated), Ok(()));
    }

    /// The configuration a window is read against is the *leader's own*. A
    /// follower restating a configuration the leader has left behind must not open
    /// the leader's window: 4 is a voter of leader 3's configuration throughout, so
    /// the accept that names it tracks nothing afresh and the second rise is a
    /// second first rise.
    // PROPOSED(D-079): a first rise per tracking window.
    #[test]
    fn a_followers_configuration_opens_no_window_of_the_leaders() {
        let records = traced_by(vec![
            (3, config_of(3, &[1, 2, 3, 4], &[])),
            (3, match_started(4, 1, 10)),
            // Server 1 is behind and still says {1, 2, 3}. It is not the leader.
            (1, config_of(1, &[1, 2, 3], &[])),
            (3, change_accepted(&[1, 2, 3, 4])),
            (3, match_started(4, 1, 20)),
        ]);
        assert!(
            a_second_first_rise(&records, "4's match under incarnation 1"),
            "a follower's stale configuration must not open the leader's window"
        );
    }

    /// The catch-up phase a repeat falls in is the *leader's own* too: another
    /// server's configuration is not the end of it, so the leader's repeat of the
    /// change it already holds still tracks nothing afresh.
    // PROPOSED(D-079): a first rise per tracking window.
    #[test]
    fn a_followers_configuration_does_not_end_the_leaders_catch_up_phase() {
        let records = traced_by(vec![
            (3, config_of(3, &[1, 2, 3], &[])),
            (3, change_accepted(&[1, 2, 3, 4])),
            (3, match_started(4, 1, 10)),
            // Server 1 takes the joint entry and traces its own configuration.
            (1, config_of(1, &[1, 2, 3], &[1, 2, 3, 4])),
            (3, change_accepted(&[1, 2, 3, 4])),
            (3, match_started(4, 1, 20)),
        ]);
        assert!(
            a_second_first_rise(&records, "4's match under incarnation 1"),
            "another server's configuration must not end the leader's catch-up phase"
        );
    }

    /// Every map here is a replica's, the windows included: a change accepted in
    /// one range tracks nothing afresh in another, and must not forgive a repeat
    /// there. D-069's key was range-blind in the *strict* direction — one node's
    /// four ranges collapsed into one key — and D-076 fixed that; window state
    /// keyed by the node alone would be range-blind in the *lax* direction, which
    /// is the one that lets a repeat through.
    // PROPOSED(D-079): a first rise per tracking window.
    #[test]
    fn a_change_accepted_in_one_range_opens_no_window_in_another() {
        let records = led_by_three(vec![
            config_of(3, &[1, 2, 3, 4], &[]),
            config_in(OTHER, 3, &[1, 2, 3], &[]),
            match_started(4, 1, 10),
            // A genuine re-add of 4, in the other range and in that range alone.
            change_accepted_in(OTHER, &[1, 2, 3, 4]),
            match_started_in(OTHER, 4, 1, 15),
            match_started(4, 1, 20),
        ]);
        assert!(
            a_second_first_rise(&records, &format!("of group {SINGLE_GROUP} traced")),
            "a window opened in one range must not forgive a repeat in another"
        );
    }

    /// The model error the nightly found on the node scenario (D-076): with eight
    /// keys and two clients, the first post-heal write to one key may not be
    /// *issued* for two seconds, and reading it as `ret − last_heal` charged that
    /// idle time to a cluster that served the key in 25 ms when it was finally
    /// asked. Measured from the write's own call the run passes, and the tooth the
    /// old reading carried — a range that is slow to become writable — moves to the
    /// per-range reading, where no client's choice of key can lengthen it.
    ///
    /// The pair (CLAUDE.md:52-57) is the second history here: a range that takes
    /// 2.5 s after the heal to complete any write, while every *individual* write
    /// that completes is quick, passes the per-key reading and is caught by the
    /// per-range one. Neither bound is widened: both are `election_max() * 10`.
    // PROPOSED(D-076): a post-heal write is measured from its own call, and the
    // recovery time proper is asked per range.
    #[test]
    fn a_post_heal_write_is_measured_from_its_own_call_and_the_range_from_the_heal() {
        let write = |key: &str, call: u64, ret: Option<u64>| lin::Op {
            process: 1,
            seq: 0,
            call: ms(call),
            ret: ret.map(ms),
            op: ClientOp::Put {
                key: Bytes::from(key.to_owned()),
                value: Bytes::from_static(b"v"),
            },
            result: ret.map(|_| ananke_env::ClientResult::Done),
        };
        let live = vec![record(
            ms(0),
            ms(0),
            Some(1),
            term_of(1, SINGLE_GROUP, 1, "follower"),
        )];
        let with = |ops| Report {
            history: History {
                ops,
                ..History::default()
            },
            ..report(live.clone(), Vec::new())
        };
        let bound = election_max() * LIVENESS_TIMEOUTS;
        assert_eq!(
            bound,
            Duration::from_secs(2),
            "the bound this case is about"
        );
        // Seed 2400's shape: k0 served all along, k1 asked for the first time
        // 2.400 s after the heal and served in 24 ms. The cluster was never slow.
        let idle = with(vec![
            write("k0", 5, Some(30)),
            write("k1", 2400, Some(2424)),
        ]);
        assert_eq!(
            idle.writes_after_heal_by_key()[&Bytes::from_static(b"k1")],
            Some(Duration::from_millis(24))
        );
        idle.liveness()
            .expect("the client's idleness is not the cluster's");
        // The reading it replaces would have failed this run at 2.424 s, which is
        // what the nightly failed on six seeds of ten thousand.
        assert!(
            idle.history.ops.iter().any(|op| op
                .ret
                .expect("returned")
                .duration_since(idle.last_heal)
                > bound),
            "the run this case is built from is one the old reading failed"
        );
        // The pair: every write that completes is quick, and the range still took
        // 2.5 s after the heal to complete one. The per-key reading passes it.
        let slow = with(vec![
            write("k0", 10, None),
            write("k0", 800, None),
            write("k0", 2495, Some(2505)),
        ]);
        assert_eq!(
            slow.writes_after_heal_by_key()[&Bytes::from_static(b"k0")],
            Some(Duration::from_millis(10))
        );
        assert_eq!(
            slow.liveness(),
            Err(format!(
                "liveness: range {SINGLE_GROUP} took 2.505s after the last heal to \
                 complete a client write, over 2s"
            ))
        );
    }

    /// The bound is asked of the *slowest* post-heal write to a key, not the
    /// quickest (D-076's review). Reading each write from its own call made the
    /// per-key fold's minimum mean "the fastest write to this key", which one quick
    /// write hides every slow one behind; the maximum is what asks the bound of
    /// every post-heal write there is.
    ///
    /// The pair (CLAUDE.md:52-57) is the history the review planted: a key asked
    /// for 10 ms after the heal and served at 2.9 s, with a second write to it
    /// served in 10 ms, beside a key of the same range served throughout. The
    /// quickest reading passes it at 10 ms and the per-range reading passes it at
    /// 30 ms — the live key's own completion — so the per-key maximum is the only
    /// thing in the tree that fails it, and this asserts both halves.
    // PROPOSED(D-076): the write bound is asked of every post-heal write.
    #[test]
    fn the_write_bound_is_asked_of_the_slowest_write_to_a_key_not_the_quickest() {
        let write = |key: &str, call: u64, ret: Option<u64>| lin::Op {
            process: 1,
            seq: 0,
            call: ms(call),
            ret: ret.map(ms),
            op: ClientOp::Put {
                key: Bytes::from(key.to_owned()),
                value: Bytes::from_static(b"v"),
            },
            result: ret.map(|_| ananke_env::ClientResult::Done),
        };
        let live = vec![record(
            ms(0),
            ms(0),
            Some(1),
            term_of(1, SINGLE_GROUP, 1, "follower"),
        )];
        let hidden = Report {
            history: History {
                ops: vec![
                    write("k1", 5, Some(30)),
                    write("k0", 10, Some(2900)),
                    write("k0", 2950, Some(2960)),
                ],
                ..History::default()
            },
            ..report(live, Vec::new())
        };
        let bound = election_max() * LIVENESS_TIMEOUTS;
        assert_eq!(
            bound,
            Duration::from_secs(2),
            "the bound this case is about"
        );
        // The buggy half, written out: the quickest post-heal write to k0 is the
        // second one, 10 ms, and nothing about it is evidence of the first.
        let quickest = hidden
            .history
            .ops
            .iter()
            .filter(|op| op.op.key() == &Bytes::from_static(b"k0"))
            .filter_map(|op| {
                op.ret
                    .map(|ret| ret.duration_since(op.call.max(hidden.last_heal)))
            })
            .min();
        assert_eq!(quickest, Some(Duration::from_millis(10)));
        // What the check reads, and what it says.
        assert_eq!(
            hidden.writes_after_heal_by_key()[&Bytes::from_static(b"k0")],
            Some(Duration::from_millis(2890))
        );
        assert_eq!(
            hidden.liveness(),
            Err(
                "liveness: the slowest client write to k0 after the last heal took 2.89s \
                 from its own call, over 2s"
                    .to_owned()
            )
        );
        // And the range's own reading passes it: the range completed a write 30 ms
        // after the heal, so this one is the per-key check's to catch or nobody's.
        assert_eq!(
            hidden.writes_after_heal_by_starting_range()[&SINGLE_GROUP],
            Some(Duration::from_millis(30))
        );
    }

    /// The liveness half of the majority carve-out, which D-071 owed a case of its
    /// own: "the stage that gives `range_of_key` a map owes the liveness half its
    /// own two-range case in the same PR" (D-071, item 6). With every key in one
    /// range no history could put a live range and a range without a majority on two
    /// different keys, so `Report::liveness`'s per-range reading could not be told
    /// from the cluster-wide one by any test. The node scenario's map can
    /// (`ranges::range_of_key`), and this is that case: the wedged range's key is
    /// not asked of, and the live range's is.
    // PROPOSED(D-076): the liveness half of the carve-out, keyed by the run's map.
    #[test]
    fn a_wedged_ranges_key_is_not_asked_of_while_the_range_beside_it_is_live() {
        fn two_ranges(key: &Bytes) -> u64 {
            if key.as_ref() == b"k0" {
                SINGLE_GROUP
            } else {
                OTHER
            }
        }
        let write = |key: &str, ret: Option<u64>| lin::Op {
            process: 1,
            seq: 0,
            call: ms(1),
            ret: ret.map(ms),
            op: ClientOp::Put {
                key: Bytes::from(key.to_owned()),
                value: Bytes::from_static(b"v"),
            },
            result: ret.map(|_| ananke_env::ClientResult::Done),
        };
        let quarantined = |server, range| TraceEvent::RaftReseeded { server, range };
        // `OTHER` is one replica short of a majority; `SINGLE_GROUP` is whole.
        let records = vec![
            record(
                ms(0),
                ms(0),
                Some(1),
                term_of(1, SINGLE_GROUP, 1, "follower"),
            ),
            record(ms(0), ms(0), Some(1), term_of(1, OTHER, 1, "follower")),
            record(ms(1), ms(1), Some(1), quarantined(1, OTHER)),
            record(ms(2), ms(2), Some(2), quarantined(2, OTHER)),
        ];
        let with = |ops| Report {
            history: History {
                ops,
                ..History::default()
            },
            key_range: two_ranges,
            ..report(records.clone(), Vec::new())
        };
        let wedged = with(vec![write("k0", Some(100)), write("k1", None)]);
        assert_eq!(
            wedged.ranges_with_a_majority_up(),
            BTreeSet::from([SINGLE_GROUP])
        );
        // The wedged range's key never completed a write, and the check does not
        // ask: RAFT.md §2 withholds liveness from a range without a majority. Read
        // cluster-wide — `live.contains` replaced by `true`, which is the mutation
        // this case exists for — the same history fails on k1.
        wedged
            .liveness()
            .expect("the wedged range's key is not asked of");
        // And the live range's key is asked of: keying has not widened the check
        // into a check of nothing.
        let live_wedged = with(vec![write("k0", None), write("k1", Some(100))]);
        assert_eq!(
            live_wedged.liveness(),
            Err(
                "liveness: no client write to k0 completed after the last heal at Instant(0ns)"
                    .to_owned()
            )
        );
    }

    /// A post-heal write to `key` called at `call` ms, returned at `ret` ms or still
    /// pending.
    fn put_at(key: &str, call: u64, ret: Option<u64>) -> lin::Op {
        lin::Op {
            process: 1,
            seq: call,
            call: ms(call),
            ret: ret.map(ms),
            op: ClientOp::Put {
                key: Bytes::from(key.to_owned()),
                value: Bytes::from_static(b"v"),
            },
            result: ret.map(|_| ananke_env::ClientResult::Done),
        }
    }

    /// A write still pending where the run **stopped** is judged against that
    /// instant, not against the schedule's total (D-102). A run whose
    /// budgeted waits ended early stops before its schedule's total: seed 8885 of
    /// `main`'s nightly on 6c54705 stopped 2.714 s before it, and a put to `k5` called
    /// 11 ms before the end — on a range whose other key wrote throughout — was read
    /// as a wedge, because 2.725 s separated its call from the total.
    ///
    /// The shape here is that one, scaled to the hand-built schedule's 3.9 s: the run
    /// stops at 2.5 s, `k0` of the same range completes a write after `k1`'s call, and
    /// `k1`'s only write is pending. Called 1.0 s before the end it is no evidence
    /// either way, though 2.4 s separate it from the total — and read against the
    /// total, as D-086 read it, it is the wedge, which is the half that says the end
    /// is what moved the verdict. Called 2.1 s before the end it stays the wedge.
    // D-102: the run's end is where the simulation stopped.
    #[test]
    fn a_write_pending_where_the_run_stopped_is_judged_against_that_instant() {
        let live = vec![record(
            ms(0),
            ms(0),
            Some(1),
            term_of(1, SINGLE_GROUP, 1, "follower"),
        )];
        let with = |ops, ended| Report {
            history: History {
                ops,
                ..History::default()
            },
            ended,
            ..report(live.clone(), Vec::new())
        };
        let total = Instant::default() + Schedule::term_raise_behind_a_step(0).total();
        assert_eq!(total, ms(3900), "the schedule this case is about");
        let tail = vec![put_at("k1", 1500, None), put_at("k0", 1600, Some(1700))];
        // Where the run stopped: no evidence either way.
        with(tail.clone(), ms(2500)).liveness().unwrap();
        // Read against the schedule's total: the artefact.
        assert_eq!(
            with(tail, total).liveness(),
            Err(
                "liveness: no client write to k1 completed after the last heal at Instant(0ns)"
                    .to_owned()
            )
        );
        // Called 2.1 s before the run stopped and still pending: the wedge.
        assert_eq!(
            with(
                vec![put_at("k0", 1, Some(100)), put_at("k1", 400, None)],
                ms(2500)
            )
            .liveness(),
            Err(
                "liveness: no client write to k1 completed after the last heal at Instant(0ns)"
                    .to_owned()
            )
        );
    }

    /// [`Fault::SplitFromRestarted`] with no split done is a wait of its settle and
    /// nothing else, **by design** (D-120, issue #147). The arm asks nothing of
    /// the cluster, so it has no moment of its own to date `last_heal` from and leaves the
    /// field where the arm before it left it; and no gap follows it, because a gap is "the
    /// quiet after a fault" and the arm's settle, longer than any gap the node schedule
    /// draws, was that quiet already. The other end of the pair is the same arm after a
    /// split done: there it crashes the proposer, and `last_heal` is the arm's end with its
    /// gap after it, as every arm that asks something of the cluster sets it.
    ///
    /// What the no-split parts guard is a reading, not a schedule, and the reading they
    /// keep is not "the last real heal": [`Fault::Split`] sets `last_heal` at its own end
    /// whether its split was done, refused or unanswered, and the node draw puts that arm
    /// immediately before this one on 377 of the first thousand schedules (#196's review,
    /// B2). The field is the arm-before's end either way. Moving it to *this* arm's end
    /// would add this arm's gap and settle on top, starting the liveness readings' clock
    /// later still with no fault of its own to answer for it and leaving the first of the
    /// recovery unread: D-102 measured that at ten thousand node seeds as moving no verdict
    /// of the correct node, turning 47 of `SharedSnapshotDir`'s uniform liveness catches
    /// into passes and 2 passes into catches. Spending the gap would redraw every node run
    /// that takes the branch before another arm, for nothing anything reads.
    ///
    /// The schedule is built by hand: a 1.2 s warmup, no lease trial, the arms with a gap
    /// of 200 ms each and the liveness window, every clock true. Three parts, each
    /// asserting `uniform()` so the liveness fold is known to be asked of it (#196's
    /// review, N3):
    ///
    /// 1. After a 500 ms **isolation**, seed 5: no split asked at all. The plainest
    ///    reading of "injects nothing", but not a shape the sweep can produce.
    /// 2. After a **`Split` not done**, seed 20: the sweep's own shape, and the only one it
    ///    reaches the branch with, since [`Schedule::draw_on_the_node`] inserts
    ///    `Fault::Split` at `at` and this arm at `after >= at + 1` on every seed. Part 1
    ///    cannot tell a `last_heal` keyed on the split *asked* from one keyed on the split
    ///    *done*; this part can (#196's review, B3). Seed 20's split goes unanswered within
    ///    the admin's round, an ordinary outcome of a split asked (361 of 1 941 at D-100's
    ///    thousand).
    /// 3. After a **`Split` done**, seed 5: the arm fires.
    ///
    /// Seed 5 is pinned for part 3 because its split is done and seed 20 for part 2 because
    /// its is not. Should a change redraw either the other way, that part's first assertion
    /// says so and another seed is to be pinned. Part 2 stood on seed 0 until D-209 and D-210:
    /// with either of them the split of that run is done. Seed 20 is the first whose split is
    /// not, and 19 of seeds 0..300 are so.
    // D-120: the no-split branch is the arm's settle alone, by design.
    // D-221: part 2 on seed 20.
    #[test]
    fn a_split_from_restarted_with_no_split_done_is_its_settle_alone() {
        const SEED: u64 = 5;
        const UNANSWERED: u64 = 20;
        let origin = Instant::default();
        let warmup = Duration::from_millis(1200);
        let quiet = election_max() * LIVENESS_TIMEOUTS + Duration::from_millis(200);
        let gap = Duration::from_millis(200);
        let isolated = Duration::from_millis(500);
        let settle = Duration::from_millis(1000);
        let asked_for = Duration::from_millis(600);
        let arm = Fault::SplitFromRestarted {
            down: Duration::from_millis(300),
            settle,
        };
        let run = |seed: u64, faults: Vec<Fault>| {
            let arms = faults.len();
            let schedule = Schedule {
                warmup,
                trials: Vec::new(),
                faults,
                gaps: vec![gap; arms],
                settle: quiet,
                drifts: vec![0; SERVERS as usize],
                skews: vec![0; SERVERS as usize],
                range_picks: vec![0; arms],
            };
            run_on(
                Cluster::Node,
                seed,
                schedule,
                Variants::default(),
                NodeVariants::correct(),
                RangeVariants::correct(),
            )
        };
        let crashes = |report: &Report| {
            report
                .records
                .iter()
                .filter(|r| matches!(r.event, TraceEvent::NodeCrashed { .. }))
                .count()
        };

        // No split asked before it at all: the arm is its settle alone, and counted
        // unreached. Not the sweep's shape — the sweep always asks a split before the
        // arm (below) — but the plainest reading of "injects nothing".
        let waited = run(
            SEED,
            vec![
                Fault::Isolate {
                    server: 1,
                    client: 1,
                    for_: isolated,
                },
                arm.clone(),
            ],
        );
        assert_eq!(waited.stopped, None, "the correct node stopped early");
        assert!(
            waited.uniform(),
            "seed {SEED} is a uniform run, so liveness is asked"
        );
        assert_eq!(
            (
                waited.splits.asked,
                waited.splits.from_restarted,
                crashes(&waited)
            ),
            (0, 0, 0),
            "with no split done the arm asked a split or crashed a server"
        );
        let healed = origin + warmup + isolated;
        assert_eq!(
            waited.last_heal, healed,
            "the no-split arm moved last_heal off the isolation's heal: it healed nothing, so \
             the liveness readings' clock would start late with no fault to answer for it and \
             the first of the recovery would go unread (PROPOSED D-120)"
        );
        assert_eq!(
            waited.ended,
            healed + gap + settle + quiet,
            "the no-split arm did not spend its settle alone, the isolation's gap before it: \
             a gap is the quiet after a fault, and it injected none (PROPOSED D-120)"
        );
        assert_eq!(
            waited.check().err(),
            None,
            "the correct node fails the isolation and the wait"
        );

        // A split asked and not done before it: the sweep's own shape, the only one it
        // can reach the branch with, because `Schedule::draw_on_the_node` inserts
        // `Fault::Split` at `at` and this arm at `after >= at + 1` on every seed. Part 1
        // above cannot tell a `last_heal` keyed on the split *asked* from one keyed on
        // the split *done*; this part can, and the sweep's ~59 seeds in a thousand are
        // all of this kind.
        let unanswered = run(
            UNANSWERED,
            vec![Fault::Split { settle: asked_for }, arm.clone()],
        );
        assert_eq!(unanswered.stopped, None, "the correct node stopped early");
        assert!(
            unanswered.uniform(),
            "seed {UNANSWERED} is a uniform run, so liveness is asked"
        );
        assert_eq!(
            (
                unanswered.splits.asked,
                unanswered.splits.done,
                unanswered.splits.from_restarted,
                crashes(&unanswered)
            ),
            (1, 0, 0, 0),
            "seed {UNANSWERED}'s split before the arm was answered done, or the arm fired: \
             the sweep's shape for the branch is a split asked and not done, and another \
             seed is to be pinned: {:?}",
            unanswered.splits
        );
        let asked = origin + warmup + asked_for;
        assert_eq!(
            unanswered.last_heal, asked,
            "the no-split arm moved last_heal off the end of the split arm before it: the arm \
             heals nothing and crashes no one, and moving the field here can only start the \
             liveness readings' clock later than the split arm already starts it, dropping the \
             first of the recovery with no fault to answer for the allowance (PROPOSED D-120)"
        );
        assert_eq!(
            unanswered.ended,
            asked + gap + settle + quiet,
            "the no-split arm did not spend its settle alone, the split arm's gap before it: \
             a gap is the quiet after a fault, and it injected none (PROPOSED D-120)"
        );
        assert_eq!(
            unanswered.check().err(),
            None,
            "the correct node fails the unanswered split and the wait"
        );

        // After a split done: the arm crashes the proposer and asks again, and last_heal
        // is its end, with its gap and the settle after it.
        let after = run(SEED, vec![Fault::Split { settle: asked_for }, arm]);
        assert_eq!(after.stopped, None, "the correct node stopped early");
        assert!(
            after.uniform(),
            "seed {SEED} is a uniform run on this shape, so liveness is asked: without it \
             `check()` folds no liveness and this part would pass on nothing"
        );
        assert_eq!(
            (after.splits.from_restarted, crashes(&after)),
            (1, 1),
            "the arm did not fire after seed {SEED}'s split: either no split was done by the \
             time the arm came (`done` 0 below, or done during the arm's own wait), so the \
             pair's other half is not reached and another seed is to be pinned, or the arm \
             skipped a split that was done: {:?}",
            after.splits
        );
        assert_eq!(
            after.last_heal + gap + quiet,
            after.ended,
            "the arm that fired did not set last_heal at its end"
        );
        assert_eq!(after.check().err(), None, "the correct node fails the arm");
    }

    /// A write pending inside the bound of the end is excused only on a range some
    /// post-heal write **completed** on (PROPOSED D-102). The true end alone excused
    /// the only post-heal writes of ranges `SharedSnapshotDir` had wedged for 6.5 to
    /// 18.4 s, on 33 of 2 000 node seeds, because each was called inside the bound
    /// of the end; a range that completed none has shown nothing, and its pending
    /// writes are all the evidence there is.
    ///
    /// The mutation a single-range world could not catch is the evidence asked of
    /// the cluster instead of the range — "some post-heal write completed somewhere".
    /// With one range the two are one, so the pair is two maps of the same history:
    /// `k1`'s only write is pending 1.0 s before the end, and `k0` completes a write
    /// after it was called. With both keys in one range `k0` shows `k1`'s range live
    /// and the write is excused; with each key its own range, nothing shows `k1`'s
    /// range live and it is the wedge.
    /// A right half restated before any node has traced its split: a node crashed with the
    /// split's batch durable and its `RangeSplit` not yet traced restates it, log first and
    /// descriptor last. Its range is the run's though nothing has named it yet, and a range
    /// the run names nowhere is still a stamp from nowhere.
    // D-113
    #[test]
    fn the_payload_oracle_takes_a_right_half_its_split_has_not_been_traced_for() {
        const RIGHT: u64 = 28;
        let truncate = |range| TraceEvent::RaftTruncate {
            server: 1,
            range,
            from_index: 74,
        };
        let descriptor = TraceEvent::RangeDescriptor {
            range: RIGHT,
            index: 73,
            applied: 73,
            start: Bytes::new(),
            end: Bytes::new(),
            generation: 3,
            voters: vec![1, 2, 3],
            state: RangeState::Live,
        };
        let hosted = [SINGLE_GROUP];
        payload_is_well_formed(
            &[
                record(ms(1), ms(1), Some(1), truncate(RIGHT)),
                record(ms(1), ms(1), Some(1), descriptor),
            ],
            &hosted,
        )
        .expect("the restatement names it");
        let named_nowhere =
            payload_is_well_formed(&[record(ms(1), ms(1), Some(1), truncate(RIGHT))], &hosted);
        assert!(
            named_nowhere.is_err_and(|why| why.contains("carries range 28")),
            "a range no record of the run names is a stamp from nowhere"
        );
    }

    /// Server 4's answer to node 2's collector: `range`'s descriptor, confirmed at 9 and read
    /// from an engine version at `applied`.
    // D-166
    fn answered_a_collector(range: u64, lease: bool, applied: u64) -> TraceEvent {
        TraceEvent::RangeCollectionAnswered {
            server: 4,
            range,
            asker: 2,
            seq: 18,
            index: 9,
            lease,
            applied,
            generation: Some(3),
            voters: vec![1, 4, 5],
        }
    }

    /// Whoever asked: an operator's descriptor read and a collector's are one read, and the
    /// engine version either was served from has reached the index the read was confirmed at.
    #[test]
    fn the_payload_oracle_checks_the_serving_index_of_a_descriptor_read() {
        let range = crate::ranges::FIRST_RANGE;
        for lease in [true, false] {
            let operators = |applied| TraceEvent::RangeDescriptorRead {
                server: 4,
                range,
                index: 9,
                applied,
                lease,
                generation: Some(3),
                voters: vec![1, 4, 5],
            };
            let collectors = |applied| answered_a_collector(range, lease, applied);
            for read in [&operators as &dyn Fn(u64) -> TraceEvent, &collectors] {
                let check = |applied| {
                    let read = record(ms(1), ms(1), Some(4), read(applied));
                    payload_is_well_formed(&[read], &[range])
                };
                check(9).expect("the engine reached the confirmed index");
                assert_eq!(
                    check(8).unwrap_err(),
                    format!(
                        "the trace's payload: server 4 served range {range}'s descriptor at index 9 from applied index 8"
                    )
                );
            }
        }
    }

    /// What a leader answers a collector and what it refuses one are records of its own
    /// replica, so the two lists that read a record's replica hold both. So are the two ends
    /// of the hold that a collection takes. [`Restating::saw`] reads the record's node beside
    /// the first list, so no count shows a kind missing there.
    // D-166
    #[test]
    fn a_collections_records_are_of_the_replica_that_answered_or_was_held() {
        let range = crate::ranges::FIRST_RANGE;
        let refused = TraceEvent::RangeCollectionRefused {
            server: 4,
            range,
            asker: 2,
            cause: ananke_env::CollectionRefusal::Voided,
        };
        let held = TraceEvent::RangeCollectionHeld { server: 4, range };
        let let_go = TraceEvent::RangeCollectionReleased { server: 4, range };
        for event in [answered_a_collector(range, false, 9), refused, held, let_go] {
            assert_eq!(replica_of(&event), Some(4), "{event:?}");
            assert_eq!(range_of(&event), Some(range), "{event:?}");
            let named_nowhere = payload_is_well_formed(
                &[record(ms(1), ms(1), Some(4), event.clone())],
                &[range + 1],
            );
            assert!(
                named_nowhere.is_err_and(|why| why.contains(&format!("carries range {range}"))),
                "{event:?}: a range the run does not host is a stamp from nowhere"
            );
        }
    }

    /// A replica's creation on `server`'s node, for the cases below.
    // D-113
    fn created_on(server: u64, at: u64, range: u64, cause: ananke_env::RangeCause) -> TraceRecord {
        record(
            ms(at),
            ms(at),
            Some(server),
            TraceEvent::RangeCreated {
                range,
                cause,
                parent: None,
                start: Bytes::new(),
                end: Bytes::new(),
                generation: 2,
                voters: vec![1, 2, 3],
                floor_index: 0,
                floor_term: 0,
                incarnation: 2,
            },
        )
    }

    /// The one range's descriptor of `voters`, as a move leaves it.
    // D-186
    fn placement(generation: u64, voters: &[u64]) -> TraceEvent {
        TraceEvent::RangeDescriptor {
            range: SINGLE_GROUP,
            index: generation,
            applied: generation,
            start: Bytes::new(),
            end: Bytes::new(),
            generation,
            voters: voters.to_vec(),
            state: RangeState::Live,
        }
    }

    /// `server`'s append of the one range's entry at `index`, in term 1.
    // D-186
    fn appended(server: u64, index: u64) -> TraceEvent {
        TraceEvent::RaftAppend {
            server,
            range: SINGLE_GROUP,
            index,
            entry_term: 1,
            hash: index,
        }
    }

    /// A move of the one range from `old` to `new` as its servers trace it: the joint entry
    /// at `index` on every voter of either side, then the final one on the new side's, the
    /// only ones a leader still sends it to.
    // D-186
    fn moved(index: u64, old: &[u64], new: &[u64]) -> Vec<(u64, TraceEvent)> {
        let either: BTreeSet<u64> = old.iter().chain(new).copied().collect();
        let mut events = Vec::new();
        for server in either {
            events.push((server, appended(server, index)));
            events.push((server, config_of(server, old, new)));
        }
        for &server in new {
            events.push((server, appended(server, index + 1)));
            events.push((server, config_of(server, new, &[])));
        }
        events
    }

    /// What the majority rule finds of the one range of `events`: its impaired voters, and
    /// whether it is live.
    // D-186
    fn electorate_of(events: &[(u64, TraceEvent)]) -> (BTreeSet<u64>, bool) {
        let run = report(traced_by(events.to_vec()), Vec::new());
        (
            run.impaired_voters()[&SINGLE_GROUP].clone(),
            run.ranges_with_a_majority_up().contains(&SINGLE_GROUP),
        )
    }

    /// A range that moved is read by the voters it has now. The refusal of the server it
    /// left costs it nothing, whatever older configuration that server states afterwards,
    /// and the refusal of the one it went to does.
    // D-186
    #[test]
    fn a_moved_ranges_majority_uses_its_latest_voters() {
        let mut events = vec![
            (1, replica_refused(1, SINGLE_GROUP)),
            (3, replica_refused(3, SINGLE_GROUP)),
        ];
        assert_eq!(
            electorate_of(&events),
            (BTreeSet::from([1, 3]), false),
            "a trace that states no voters is read under the cluster's"
        );
        events = (1..=3)
            .map(|server| (server, config_of(server, &[1, 2, 3], &[])))
            .collect();
        events.push((1, replica_refused(1, SINGLE_GROUP)));
        events.extend(
            moved(1, &[1, 2, 3], &[2, 3, 4])
                .into_iter()
                .filter(|e| e.0 != 1),
        );
        events.push((2, placement(2, &[2, 3, 4])));
        events.push((3, replica_refused(3, SINGLE_GROUP)));
        assert_eq!(
            electorate_of(&events),
            (BTreeSet::from([3]), true),
            "a former voter's refusal excuses nothing"
        );
        // The former voter comes back on a re-seeded engine, with the voters its node's own
        // configuration names.
        events.extend([
            (
                1,
                TraceEvent::RaftReseeded {
                    server: 1,
                    range: SINGLE_GROUP,
                },
            ),
            (1, config_of(1, &[1, 2, 3], &[])),
            (1, placement(1, &[1, 2, 3])),
        ]);
        assert_eq!(
            electorate_of(&events),
            (BTreeSet::from([3]), true),
            "the last configuration traced is not the range's"
        );
        events.push((4, replica_refused(4, SINGLE_GROUP)));
        assert_eq!(
            electorate_of(&events),
            (BTreeSet::from([3, 4]), false),
            "two of its voters are refused"
        );
    }

    /// While a configuration is joint an election needs a majority on each side, and so does
    /// a live range. The joint entry of a move from {1, 2, 3} to {1, 2, 4} is in force
    /// everywhere when servers 2 and 4 lose their stores and are quarantined, and the range
    /// has no leader. Servers 1 and 3 are two of the old three, but 1 is alone of the new
    /// three, so nobody can be elected. The descriptor names the old side until `C_new`
    /// applies, and read by it alone the range is live and is asked for writes nobody can
    /// take. With 3 and 4 lost each side keeps two of its three.
    // D-186
    #[test]
    fn a_joint_configurations_range_needs_a_majority_on_each_side() {
        let without = |lost: [u64; 2]| {
            let mut events = vec![(1, placement(1, &[1, 2, 3]))];
            for server in 1..=4 {
                events.push((server, appended(server, 1)));
                events.push((server, config_of(server, &[1, 2, 3], &[1, 2, 4])));
            }
            for server in lost {
                let range = SINGLE_GROUP;
                events.push((server, refused(server)));
                events.push((server, replica_refused(server, range)));
                events.push((server, TraceEvent::RaftReseeded { server, range }));
            }
            electorate_of(&events)
        };
        assert_eq!(
            without([2, 4]),
            (BTreeSet::from([2, 4]), false),
            "one voter of three on the new side"
        );
        assert_eq!(
            without([3, 4]),
            (BTreeSet::from([3, 4]), true),
            "two voters of three on each side"
        );
    }

    /// Half of a side is no majority of it: a range of four voters is live with one of them
    /// lost and not with two.
    // D-186
    #[test]
    fn two_voters_of_four_are_no_majority() {
        let without = |lost: &[u64]| {
            let mut events: Vec<_> = (1..=4)
                .map(|server| (server, config_of(server, &[1, 2, 3, 4], &[])))
                .collect();
            for &server in lost {
                events.push((server, replica_refused(server, SINGLE_GROUP)));
            }
            electorate_of(&events)
        };
        assert_eq!(without(&[4]), (BTreeSet::from([4]), true));
        assert_eq!(without(&[3, 4]), (BTreeSet::from([3, 4]), false));
    }

    /// Servers can hold different configurations, since one is in force from its append. The
    /// same move, each server's log given by how many of three entries it holds: a no-op,
    /// the joint entry and the final one.
    // D-186
    #[test]
    fn a_range_whose_servers_disagree_on_its_voters_is_read_as_an_election_reads_it() {
        let judge = |held: [u64; 4], lost: [u64; 2]| {
            let mut events = vec![(1, placement(1, &[1, 2, 3]))];
            for (server, held) in (1..).zip(held) {
                events.push((server, config_of(server, &[1, 2, 3], &[])));
                events.extend((1..=held).map(|index| (server, appended(server, index))));
                match held {
                    2 => events.push((server, config_of(server, &[1, 2, 3], &[1, 2, 4]))),
                    3 => events.push((server, config_of(server, &[1, 2, 4], &[]))),
                    _ => {}
                }
            }
            for server in lost {
                events.push((server, replica_refused(server, SINGLE_GROUP)));
            }
            electorate_of(&events)
        };
        assert_eq!(
            judge([2, 1, 1, 1], [2, 4]),
            (BTreeSet::from([2, 4]), false),
            "server 1 is alone on the new side, and its log is ahead of server 3's, whom \
             the old side would do"
        );
        assert_eq!(
            judge([1, 2, 1, 2], [2, 4]),
            (BTreeSet::from([2]), true),
            "the joint entry was lost with the servers that had it, and 1 and 3 are two of \
             the old three"
        );
        assert_eq!(
            judge([2, 3, 2, 2], [2, 3]),
            (BTreeSet::from([2, 3]), false),
            "the final entry was lost with the server that had it, and the joint one wants \
             the old side too"
        );
        assert_eq!(
            judge([3, 2, 2, 2], [2, 3]),
            (BTreeSet::from([2]), true),
            "server 1 has the final entry, and with server 4 two of the new three"
        );
        // A split's right half states no configuration before its first change, and starts
        // under the voters its creation names. Server 3 heard nothing of the move, and is
        // the one left: the voters it asks are those, whatever the descriptor names since.
        let split = ananke_env::RangeCause::Split;
        let made = |node| (node, created_on(node, 0, SINGLE_GROUP, split).event);
        let mut events: Vec<_> = (1..=3).map(made).collect();
        let change = moved(1, &[1, 2, 3], &[1, 2, 4]);
        events.extend(change.into_iter().filter(|event| event.0 != 3));
        events.push((1, placement(3, &[1, 2, 4])));
        for server in [1, 2, 4] {
            events.push((server, replica_refused(server, SINGLE_GROUP)));
        }
        assert_eq!(
            electorate_of(&events),
            (BTreeSet::from([1, 2]), false),
            "server 3 asks the voters its creation named"
        );
    }

    /// The configuration in force while a range moves from `old` to `new`.
    // D-186
    fn joint(old: [u64; 3], new: [u64; 3]) -> Configuration {
        Configuration {
            new_voters: Some(new.map(ServerId).to_vec()),
            ..Configuration::of(&old.map(ServerId))
        }
    }

    // D-186
    fn entry(term: u64, index: u64, payload: Payload) -> Entry {
        Entry {
            term,
            index,
            payload,
        }
    }

    /// The core of `server` as a start finds it: in `term`, with `log`, in a group whose
    /// bootstrap made it of servers 1 to 3. The promise that a start keeps has run out
    /// (D-215), since these tests ask who can be elected and not when.
    // D-186
    fn core_on(server: u64, term: u64, log: Vec<Entry>, quarantined: bool) -> Raft {
        core_with(Variant::Correct, server, term, log, quarantined)
    }

    /// [`core_on`] with `variant` compiled in.
    // D-213
    fn core_with(
        variant: Variant,
        server: u64,
        term: u64,
        log: Vec<Entry>,
        quarantined: bool,
    ) -> Raft {
        Raft::restore_compacted(
            ServerId(server),
            Configuration::of(&[1, 2, 3].map(ServerId)),
            RaftConfig {
                variants: variant.into(),
                ..RaftConfig::default()
            },
            server,
            term,
            None,
            0,
            0,
            None,
            log,
            quarantined,
        )
        .promised_nothing()
    }

    /// The records that leave a replica of `range` where `core` is: its log, its
    /// configuration in force, and its term and role.
    // D-186
    fn stated_by(core: &Raft, range: u64) -> Vec<(u64, TraceEvent)> {
        let server = core.id().0;
        let ids = |set: &[ServerId]| set.iter().map(|id| id.0).collect::<Vec<_>>();
        let in_force = core.membership();
        let new = ids(in_force.new_voters.as_deref().unwrap_or_default());
        let role = match core.role() {
            Role::Leader => "leader",
            _ => "follower",
        };
        let appended = core.log().iter().map(|entry| TraceEvent::RaftAppend {
            server,
            range,
            index: entry.index,
            entry_term: entry.term,
            hash: entry.payload.hash(),
        });
        appended
            .chain([
                config_in(range, server, &ids(&in_force.voters), &new),
                term_of(server, range, core.term(), role),
            ])
            .map(|event| (server, event))
            .collect()
    }

    /// Steps `server`'s core with `input`, and puts what it sends to another of `cores` in
    /// `inbox`. What it sends to any other server is lost.
    // D-186
    fn step(
        cores: &mut BTreeMap<u64, Raft>,
        inbox: &mut VecDeque<(u64, Input)>,
        server: u64,
        input: Input,
    ) {
        let from = ServerId(server);
        for output in cores.get_mut(&server).expect("a core").step(input) {
            if let Output::Send { to, message } = output
                && cores.contains_key(&to.0)
            {
                let now = 0;
                inbox.push_back((to.0, Input::Message { from, message, now }));
            }
        }
    }

    /// The rule against the core itself. Four servers of a range that moves from {1, 2, 3}
    /// to {1, 2, 4}, each with one of four logs, and every set of them lost: 4,096 states.
    /// In each the range is live exactly where one of the cores can be elected, which is
    /// asked by starting its election and carrying the messages until it leads or none is
    /// left. A lost server of an even number answers nothing, and one of an odd number is up
    /// on a re-seeded store.
    // D-186
    #[test]
    fn a_range_is_live_exactly_where_a_core_can_still_be_elected() {
        let first = entry(1, 1, Payload::Noop);
        let second = entry(1, 2, Payload::Config(joint([1, 2, 3], [1, 2, 4])));
        let new = Configuration::of(&[1, 2, 4].map(ServerId));
        let logs = [
            vec![first.clone()],
            vec![first.clone(), second.clone()],
            vec![first.clone(), second, entry(1, 3, Payload::Config(new))],
            vec![first, entry(2, 2, Payload::Noop)],
        ];
        // A state is two bits a server for its log, then one a server for whether it is lost.
        let held = |state: u64, server: u64| ((state >> (2 * server - 2)) & 3) as usize;
        let lost = |state: u64, server: u64| (state >> (7 + server)) & 1 == 1;
        let silent = |state: u64, server: u64| server.is_multiple_of(2) && lost(state, server);
        let core = |state: u64, server: u64| {
            let log = logs[held(state, server)].clone();
            core_on(server, 2, log, lost(state, server))
        };
        let elected = |state: u64, candidate: u64| {
            let mut cores: BTreeMap<u64, Raft> = (1..=4)
                .filter(|&server| !silent(state, server))
                .map(|server| (server, core(state, server)))
                .collect();
            let mut inbox = VecDeque::from([(candidate, Input::Campaign)]);
            while let Some((server, input)) = inbox.pop_front() {
                step(&mut cores, &mut inbox, server, input);
                if cores[&candidate].role() == Role::Leader {
                    return true;
                }
            }
            false
        };

        // Each state is a range of its own, and its records are a start's of each server.
        let states = 0..4_096_u64;
        let mut events = Vec::new();
        for state in states.clone() {
            let range = state + 1;
            for server in 1..=4 {
                events.extend(stated_by(&core(state, server), range));
                if silent(state, server) {
                    events.push((server, replica_refused(server, range)));
                } else if lost(state, server) {
                    events.push((server, TraceEvent::RaftReseeded { server, range }));
                }
            }
        }
        let live = report(traced_by(events), Vec::new()).ranges_with_a_majority_up();
        for state in states {
            let servers: Vec<_> = (1..=4)
                .map(|server| (server, held(state, server), lost(state, server)))
                .collect();
            assert_eq!(
                live.contains(&(state + 1)),
                (1..=4).any(|server| !silent(state, server) && elected(state, server)),
                "live, against whether a core is elected, with each server's log of the four \
                 and whether it is lost: {servers:?}"
            );
        }
        assert_eq!(live.len(), 1_952, "live, of 4,096 states");
    }

    /// Whether `core` is in the middle of a change.
    // D-186
    fn moving(core: &Raft) -> bool {
        core.membership().new_voters.is_some()
    }

    /// Runs the cores on for twenty election timeouts, every message carried within its tick,
    /// and says whether a voter of its own configuration came to lead.
    // D-186
    fn served(mut cores: BTreeMap<u64, Raft>, mut inbox: VecDeque<(u64, Input)>) -> bool {
        for _ in 0..20 * RaftConfig::default().election_ticks.1 {
            while let Some((server, input)) = inbox.pop_front() {
                step(&mut cores, &mut inbox, server, input);
            }
            let leads =
                |core: &Raft| core.role() == Role::Leader && core.membership().is_voter(core.id());
            if cores.values().any(leads) {
                return true;
            }
            inbox.extend(cores.keys().map(|&server| (server, Input::Tick)));
        }
        false
    }

    /// The rule against the core where a leader's own configuration leaves it out. Server 1
    /// leads its range's move from {1, 2, 3} to {2, 3, 4} with server 3 lost. It has
    /// committed the joint entry and appended the final one, which no other server has yet.
    /// Its log is then ahead of every other, so nobody is elected without its vote. While it
    /// leads it hands the entry on. Once it does not, it campaigns, wins and hands the entry
    /// on then (D-213), so the range is live either way. A core that never campaigns outside
    /// its configuration leaves the range with nobody, and the rule still calls it live: the
    /// checks about time ask it for the writes it cannot complete.
    // D-186, D-213
    #[test]
    fn a_leader_its_new_configuration_leaves_out_still_hands_it_on() {
        let log = vec![
            entry(1, 1, Payload::Noop),
            entry(1, 2, Payload::Config(joint([1, 2, 3], [2, 3, 4]))),
        ];
        let mut cores: BTreeMap<u64, Raft> = [1, 2, 4]
            .map(|server| (server, core_on(server, 1, log.clone(), false)))
            .into();
        let mut inbox = VecDeque::from([(1, Input::Campaign)]);
        while moving(&cores[&1]) {
            let (server, input) = inbox.pop_front().expect("the change goes on");
            step(&mut cores, &mut inbox, server, input);
        }
        assert_eq!(cores[&1].role(), Role::Leader);
        assert!(moving(&cores[&2]) && moving(&cores[&4]));

        let term = cores[&1].term();
        // `silent` is whether a core that never campaigns outside its configuration, as before
        // D-213, leaves the range with nobody.
        for (why, later, crashed, silent) in [
            ("server 1 leads", vec![], false, false),
            ("server 4 is in a later term", vec![4], false, false),
            ("both voters are in a later term", vec![2, 4], false, true),
            ("server 1 has crashed", vec![], true, true),
        ] {
            for variant in [Variant::Correct, Variant::LeftOutNeverStands] {
                let (mut cores, mut inbox) = (cores.clone(), inbox.clone());
                // Server 1's core is made again where the variant matters: once it leads no
                // more it is what a start finds.
                let again = |server: u64, term: u64| {
                    let log = cores[&server].log().to_vec();
                    core_with(variant, server, term, log, false)
                };
                let ahead: Vec<_> = later.iter().map(|&s| (s, again(s, term + 1))).collect();
                let fallen = again(1, term);
                cores.extend(ahead);
                let mut events = vec![(3, replica_refused(3, SINGLE_GROUP))];
                for core in cores.values() {
                    events.extend(stated_by(core, SINGLE_GROUP));
                }
                if crashed {
                    let node = NodeId::new(1);
                    events.push((1, TraceEvent::NodeCrashed { node }));
                    inbox.clear();
                }
                if silent {
                    // Its office ends at a crash, or at the first answer of a later term.
                    cores.insert(1, fallen);
                }
                assert_eq!(
                    electorate_of(&events),
                    (BTreeSet::from([3]), true),
                    "the rule, where {why}"
                );
                assert_eq!(
                    served(cores, inbox),
                    variant == Variant::Correct || !silent,
                    "the cores under {variant:?}, where {why}"
                );
            }
        }
    }

    /// The shape of #349, on the cores and in the rule. Server 3 leads its range's move
    /// from {1, 3, 4} to {1, 5, 6}. Server 4's answers are late, and server 3 commits the joint
    /// entry without them and appends the final one. The first late answer has it send that
    /// entry to server 4. Every other copy is lost, and then server 3 hears from nobody for an
    /// election timeout and leaves office. The two servers whose logs are ahead are now no
    /// voters of their own configuration, and the others need the vote of one of them for the
    /// old side. No server crashed and no store was lost. One of the two stands, wins and hands
    /// the last configuration on (D-213), and the rule asks the range for its writes. With the
    /// core as built before D-213 nobody can be elected again, and the rule asks all the same.
    // D-186, D-213
    #[test]
    fn a_change_that_stops_with_every_voter_up_is_finished_by_a_server_it_leaves_out() {
        let log = vec![
            entry(1, 1, Payload::Noop),
            entry(1, 2, Payload::Config(joint([1, 3, 4], [1, 5, 6]))),
        ];
        let mut cores: BTreeMap<u64, Raft> = [1, 3, 4, 5, 6]
            .map(|server| (server, core_on(server, 1, log.clone(), false)))
            .into();
        let mut inbox = VecDeque::from([(3, Input::Campaign)]);
        let late = |input: &Input| matches!(input, Input::Message { from, .. } if from.0 == 4);
        while moving(&cores[&3]) {
            let next = inbox.iter().position(|(_, input)| !late(input));
            let next = next.expect("the change goes on without server 4's answers");
            let (server, input) = inbox.remove(next).expect("the message found");
            step(&mut cores, &mut inbox, server, input);
        }
        inbox.retain(|(_, input)| late(input));
        while let Some((server, input)) = inbox.pop_front() {
            step(&mut cores, &mut inbox, server, input);
            inbox.retain(|(to, _)| [3, 4].contains(to));
        }
        assert!(!moving(&cores[&4]) && [1, 5, 6].iter().all(|server| moving(&cores[server])));

        // Whether the rule calls the range live.
        let judged = |cores: &BTreeMap<u64, Raft>, lost: &[u64]| {
            let stated = |core| stated_by(core, SINGLE_GROUP);
            let mut events: Vec<_> = cores.values().flat_map(stated).collect();
            for &server in lost {
                events.push((server, replica_refused(server, SINGLE_GROUP)));
            }
            electorate_of(&events).1
        };
        assert!(judged(&cores, &[]), "server 3 leads");
        assert!(served(cores.clone(), VecDeque::new()), "server 3 leads");

        while cores[&3].role() == Role::Leader {
            step(&mut cores, &mut inbox, 3, Input::Tick);
            inbox.clear();
        }
        assert!(judged(&cores, &[]), "nobody leads");
        assert!(served(cores.clone(), VecDeque::new()), "nobody leads");
        let silent = |(&server, core): (&u64, &Raft)| {
            let log = core.log().to_vec();
            let variant = Variant::LeftOutNeverStands;
            (server, core_with(variant, server, core.term(), log, false))
        };
        assert!(
            !served(cores.iter().map(silent).collect(), VecDeque::new()),
            "nobody leads, and nobody stands outside its configuration"
        );
        assert!(
            !judged(&cores, &[5, 6]),
            "the new side has lost its majority"
        );

        let log = cores[&3].log().to_vec();
        cores.insert(5, core_on(5, cores[&5].term(), log, false));
        let why = "server 5 has the final entry, and with server 1 two of the new three";
        assert!(judged(&cores, &[]), "{why}");
        assert!(served(cores, VecDeque::new()), "{why}");
    }

    /// A log's end is folded from the records that move it: an append, a truncation, a start's
    /// restatement, an install over a log that holds the snapshot's last entry and over one
    /// that does not, a creation and a removal.
    // D-186
    #[test]
    fn a_replicas_log_ends_where_its_records_leave_it() {
        let (server, range) = (1, SINGLE_GROUP);
        let append = |index, entry_term| TraceEvent::RaftAppend {
            server,
            range,
            index,
            entry_term,
            hash: index,
        };
        let installed = |last_index, last_term| TraceEvent::RaftSnapshot {
            server,
            range,
            last_index,
            last_term,
            taken: false,
        };
        let restated = |last_index| TraceEvent::RaftRecovered {
            server,
            range,
            term: 3,
            applied: 0,
            last_index,
            incarnation: 1,
            state: ananke_env::RecoveredAs::Neither,
        };
        let truncated = |from_index| TraceEvent::RaftTruncate {
            server,
            range,
            from_index,
        };
        // Each record, and the term and index of the last entry after it.
        let steps = [
            (append(1, 1), Some((1, 1))),
            (append(2, 1), Some((1, 2))),
            (append(3, 1), Some((1, 3))),
            (truncated(2), Some((1, 1))),
            (append(2, 2), Some((2, 2))),
            (append(3, 2), Some((2, 3))),
            (installed(2, 2), Some((2, 3))),
            (restated(2), Some((2, 2))),
            (installed(9, 3), Some((3, 9))),
            (append(10, 3), Some((3, 10))),
            (range_removed(range), None),
            (range_created(range, 4), Some((4, 0))),
            (append(1, 5), Some((5, 1))),
        ];
        let mut events = Vec::new();
        for (step, (event, end)) in steps.into_iter().enumerate() {
            events.push((server, event));
            let run = report(traced_by(events.clone()), Vec::new());
            let ends = Report::log_ends(&run.records, &BTreeSet::from([range]));
            assert_eq!(ends.get(&(range, server)).copied(), end, "step {step}");
        }
    }

    /// Configuration's placement of a replica ends when its node removes it (D-187). A range
    /// the bootstrap made on nodes 1 to 3 moves to {2, 3, 4}, node 1 collects its replica,
    /// and a later move puts the range back there. No refusal names that replica, so node 1's
    /// alone takes it down. Node 2 still holds the bootstrap's, which its refusal names: one
    /// that names nothing must stay visible (`RefuseOneRangeOnly`).
    // D-187
    #[test]
    fn collection_ends_a_replicas_bootstrap_placement_on_that_node() {
        use ananke_env::RangeCause::{Bootstrap, Snapshot};
        let made = |node, cause| (node, created_on(node, 0, SINGLE_GROUP, cause).event);
        let mut events: Vec<_> = (1..=3).map(|node| made(node, Bootstrap)).collect();
        events.push(made(4, Snapshot));
        events.extend(moved(1, &[1, 2, 3], &[2, 3, 4]));
        events.push((1, range_removed(SINGLE_GROUP)));
        events.push(made(1, Snapshot));
        events.extend(moved(3, &[2, 3, 4], &[1, 2, 3]));
        assert_eq!(electorate_of(&events), (BTreeSet::new(), true));
        events.push((1, refused(1)));
        assert_eq!(
            electorate_of(&events),
            (BTreeSet::from([1]), true),
            "the replica the move put back is down with its node's store"
        );
        events.push((2, refused(2)));
        assert_eq!(
            electorate_of(&events),
            (BTreeSet::from([1]), true),
            "the bootstrap's is read from the node's own record of it"
        );
        events.push((2, replica_refused(2, SINGLE_GROUP)));
        assert_eq!(electorate_of(&events), (BTreeSet::from([1, 2]), false));
    }

    /// A replica a move put on a node is not configuration's there, though the bootstrap made
    /// the range on other nodes, and its node's refusal names no such replica (D-187). Read by
    /// range alone it stayed up, and the range was live with one voter of three left.
    // D-187
    #[test]
    fn a_replica_a_move_placed_is_down_when_its_node_loses_its_store() {
        use ananke_env::RangeCause::{Bootstrap, Snapshot};
        let made = |node, cause| (node, created_on(node, 0, SINGLE_GROUP, cause).event);
        let mut events: Vec<_> = (1..=3).map(|node| made(node, Bootstrap)).collect();
        events.push(made(4, Snapshot));
        events.extend(moved(1, &[1, 2, 3], &[1, 2, 4]));
        events.push((2, refused(2)));
        events.push((2, replica_refused(2, SINGLE_GROUP)));
        assert_eq!(electorate_of(&events), (BTreeSet::from([2]), true));
        events.push((4, refused(4)));
        assert_eq!(electorate_of(&events), (BTreeSet::from([2, 4]), false));
    }

    /// A node that removed its replica grants nothing for the range, though a server that has
    /// not heard of the move still counts it a voter (D-187). Servers 1, 3 and 4 moved the
    /// range off node 3 while server 2 heard nothing. Node 3 collected its replica, and 1 and
    /// 4 lose their stores. Server 2 asks 1 and 3, and neither grants. Once node 3 holds a
    /// replica again its vote counts, and a restatement says so where a crash cut the record
    /// of its creation.
    // D-187
    #[test]
    fn a_replica_its_node_removed_helps_elect_nobody() {
        use ananke_env::RangeCause::{Bootstrap, Snapshot};
        let made = |node, cause| (node, created_on(node, 0, SINGLE_GROUP, cause).event);
        let mut events: Vec<_> = (1..=3).map(|node| made(node, Bootstrap)).collect();
        events.push(made(4, Snapshot));
        events.extend(
            moved(1, &[1, 2, 3], &[1, 2, 4])
                .into_iter()
                .filter(|e| e.0 != 2),
        );
        events.push((3, range_removed(SINGLE_GROUP)));
        events.push((1, replica_refused(1, SINGLE_GROUP)));
        events.push((4, refused(4)));
        assert_eq!(electorate_of(&events), (BTreeSet::from([1, 3]), false));
        events.push((
            3,
            TraceEvent::RaftRecovered {
                server: 3,
                range: SINGLE_GROUP,
                term: 1,
                applied: 0,
                last_index: 0,
                incarnation: 3,
                state: ananke_env::RecoveredAs::Neither,
            },
        ));
        assert_eq!(electorate_of(&events), (BTreeSet::from([1]), true));
    }

    /// SHARD.md §8: every replica on a refused node counts as refused in the per-range
    /// majority rule. A right half is named by no `RaftReplicaRefused`, since configuration
    /// never names it (#178), so it is read from the node's own creations; configuration's
    /// ranges go on being read from the events the node traces of them, which a node that
    /// names too few (`RefuseOneRangeOnly`) gets wrong and this must not paper over.
    // D-113
    #[test]
    fn a_refused_nodes_right_half_is_refused_though_no_event_names_it() {
        use ananke_env::RangeCause::{Bootstrap, Snapshot, Split};
        const RIGHT: u64 = 19;
        let refusal = |server: u64, at: u64| record(ms(at), ms(at), Some(server), refused(server));
        let live =
            |records: Vec<TraceRecord>| report(records, Vec::new()).ranges_with_a_majority_up();
        let on_all = || {
            (1..=3)
                .map(|server| created_on(server, 1, RIGHT, Split))
                .collect::<Vec<_>>()
        };
        assert_eq!(live(on_all()), BTreeSet::from([RIGHT]), "whole");
        // One node refused: one replica impaired, a majority left.
        let mut records = on_all();
        records.push(refusal(1, 2));
        assert_eq!(live(records), BTreeSet::from([RIGHT]), "one refused node");
        // Two: no majority, with no per-replica event naming either. This is what the
        // reading of the per-replica events alone counted live (#178), and what the write
        // bound then asked of a range that could not elect.
        let mut records = on_all();
        records.extend([refusal(1, 2), refusal(2, 3)]);
        assert_eq!(live(records), BTreeSet::new(), "two refused nodes");
        // A voter on a re-seeded engine that holds nothing of the range: a placeholder
        // grants no vote (Q22), and the install that ends it quarantines (D-109).
        let records = vec![
            refusal(1, 1),
            created_on(2, 2, RIGHT, Split),
            created_on(3, 2, RIGHT, Split),
            refusal(2, 3),
        ];
        assert_eq!(live(records), BTreeSet::new(), "refused, then never held");
        // But one that made the range by its own apply after its refusal holds it, and
        // no quarantine comes with a split unless its parent is quarantined, which a split's
        // apply then states (Q26, D-130), and this trace states none.
        let records = vec![
            refusal(1, 1),
            created_on(1, 2, RIGHT, Split),
            created_on(2, 2, RIGHT, Split),
            created_on(3, 2, RIGHT, Split),
            refusal(2, 3),
        ];
        assert_eq!(live(records), BTreeSet::from([RIGHT]), "its own apply");
        // A refused replica that comes back by an install is lifted, as any is, and stays
        // impaired only by the quarantine that install states.
        let back = |server: u64, at: u64| {
            record(
                ms(at),
                ms(at),
                Some(server),
                TraceEvent::RaftRecovered {
                    server,
                    range: RIGHT,
                    term: 1,
                    applied: 1,
                    last_index: 1,
                    incarnation: 3,
                    state: ananke_env::RecoveredAs::Neither,
                },
            )
        };
        let mut records = on_all();
        records.extend([
            refusal(1, 2),
            refusal(2, 3),
            created_on(1, 4, RIGHT, Snapshot),
            back(1, 5),
        ]);
        assert_eq!(live(records), BTreeSet::from([RIGHT]), "one came back");
        // Configuration's range is not read this way: refused without its per-replica
        // events it is what `RefuseOneRangeOnly` traces, and it stays asked of.
        let records = vec![
            created_on(1, 1, SINGLE_GROUP, Bootstrap),
            created_on(2, 1, SINGLE_GROUP, Bootstrap),
            created_on(3, 1, SINGLE_GROUP, Bootstrap),
            refusal(1, 2),
            refusal(2, 3),
        ];
        assert_eq!(
            live(records),
            BTreeSet::from([SINGLE_GROUP]),
            "configuration's range reads the node's own events"
        );
    }

    /// The write bound per range the run ended with (SHARD.md §8).
    // D-113
    #[test]
    fn the_write_bound_is_asked_of_the_range_serving_a_key_where_the_run_stopped() {
        use ananke_env::RangeCause::{Bootstrap, Split};
        const RIGHT: u64 = 19;
        let split = record(
            ms(1),
            ms(1),
            Some(1),
            TraceEvent::RangeSplit {
                range: SINGLE_GROUP,
                right: RIGHT,
                key: user_key(b"k5"),
                index: 1,
            },
        );
        let mut records = Vec::new();
        for server in 1..=3 {
            records.push(created_on(server, 0, SINGLE_GROUP, Bootstrap));
            records.push(created_on(server, 1, RIGHT, Split));
        }
        records.push(split);
        let with = |records: &Vec<TraceRecord>, ops| Report {
            history: History {
                ops,
                ..History::default()
            },
            ended: ms(9000),
            ..report(records.clone(), Vec::new())
        };
        let run = with(
            &records,
            vec![put_at("k1", 100, Some(110)), put_at("k7", 100, Some(110))],
        );
        assert_eq!(run.final_range_of(&Bytes::from_static(b"k1")), SINGLE_GROUP);
        assert_eq!(run.final_range_of(&Bytes::from_static(b"k7")), RIGHT);
        run.liveness_by_final_range().expect("both halves answer");
        // A wedged right half beside a live left half: every post-heal write to its key
        // stays pending.
        assert_eq!(
            with(
                &records,
                vec![put_at("k1", 100, Some(110)), put_at("k7", 100, None)]
            )
            .liveness_by_final_range(),
            Err(
                "liveness: no client write to k7 completed after the last heal at Instant(0ns)"
                    .to_owned()
            )
        );
        // The per-range reading sees what the per-key one reads past: a key with one quick
        // write and one left pending, on a log that completed nothing for over the bound
        // after that write was called.
        let late = with(
            &records,
            vec![
                put_at("k1", 100, Some(110)),
                put_at("k7", 100, None),
                put_at("k7", 2500, Some(2510)),
            ],
        );
        assert_eq!(
            late.writes_after_heal_by_key()[&Bytes::from_static(b"k7")],
            Some(Duration::from_millis(10))
        );
        assert_eq!(
            late.liveness_by_final_range(),
            Err(format!(
                "liveness: range {RIGHT} took 2.41s from its first client write after the last \
                 heal to complete one, over {:?}",
                election_max() * LIVENESS_TIMEOUTS
            ))
        );
        // And it is read from the range's first call, not from the heal: a right half no
        // client wrote until 2.5 s after the heal answered at once.
        with(
            &records,
            vec![put_at("k1", 100, Some(110)), put_at("k7", 2500, Some(2510))],
        )
        .liveness_by_final_range()
        .expect("the time until a client's write reaches a leader is not the cluster's");
        // The keyspace is read from the heal beside it (D-076's recovery time proper): no
        // write anywhere completed until 2.1 s after the heal. Each final range's first call
        // is 2.09 s after the heal, so the arm from the first call is satisfied, 10 ms each,
        // and only this one says so.
        let stalled = with(
            &records,
            vec![
                put_at("k1", 2090, Some(2100)),
                put_at("k7", 2090, Some(2100)),
            ],
        );
        for (range, recovery) in stalled.recoveries_by_final_range() {
            assert_eq!(
                recovery
                    .first_completed
                    .map(|at| at.duration_since(recovery.first_call)),
                Some(Duration::from_millis(10)),
                "range {range} is quick from its first call"
            );
        }
        assert_eq!(
            stalled.liveness_by_final_range(),
            Err(format!(
                "liveness: range {SINGLE_GROUP} took 2.1s after the last heal to complete a \
                 client write, over {:?}",
                election_max() * LIVENESS_TIMEOUTS
            ))
        );
        // And the first completion anywhere is what it asks: one range answering in time
        // says the keyspace came back, however late the other's first write was.
        with(
            &records,
            vec![
                put_at("k1", 1990, Some(2000)),
                put_at("k7", 2500, Some(2510)),
            ],
        )
        .liveness_by_final_range()
        .expect("the keyspace's first completion is within the bound of the heal");
        // A range without a majority is asked nothing: two refused nodes hold it.
        let refusal = |server: u64, at: u64| record(ms(at), ms(at), Some(server), refused(server));
        let mut wedged = records.clone();
        wedged.extend([refusal(1, 50), refusal(2, 60)]);
        for server in [1, 2] {
            wedged.push(record(
                ms(60),
                ms(60),
                Some(server),
                TraceEvent::RaftReseeded {
                    server,
                    range: SINGLE_GROUP,
                },
            ));
        }
        let none = with(
            &wedged,
            vec![put_at("k1", 100, None), put_at("k7", 100, None)],
        );
        assert_eq!(none.ranges_with_a_majority_up(), BTreeSet::new());
        none.liveness_by_final_range()
            .expect("the keys of a range with no majority are not asked of");
        // Every range live and nothing written after the heal is the clients stopped.
        let idle = with(&records, Vec::new());
        assert_eq!(
            idle.liveness_by_final_range(),
            Err(
                "liveness: no client write completed after the last heal at Instant(0ns)"
                    .to_owned()
            )
        );
        // Some live, no write of theirs in the history: a live range with none says nothing,
        // whether no client drew its keys or no leader proposed what they asked (#197). The
        // first range's replicas are gone; the right half, made by the nodes' own applies
        // after their refusals, is whole.
        let mut after = Vec::new();
        for server in 1..=3 {
            after.push(created_on(server, 0, SINGLE_GROUP, Bootstrap));
        }
        after.extend([refusal(1, 1), refusal(2, 1)]);
        for server in [1, 2] {
            after.push(record(
                ms(1),
                ms(1),
                Some(server),
                TraceEvent::RaftReseeded {
                    server,
                    range: SINGLE_GROUP,
                },
            ));
        }
        for server in 1..=3 {
            after.push(created_on(server, 2, RIGHT, Split));
        }
        after.push(record(
            ms(2),
            ms(2),
            Some(3),
            TraceEvent::RangeSplit {
                range: SINGLE_GROUP,
                right: RIGHT,
                key: user_key(b"k5"),
                index: 1,
            },
        ));
        let some = with(&after, vec![put_at("k1", 100, None)]);
        assert_eq!(some.ranges_with_a_majority_up(), BTreeSet::from([RIGHT]));
        some.liveness_by_final_range()
            .expect("no key of a live range was written");
    }

    /// Each check of a report asks its own reading of the write bound: [`Report::check`] asks
    /// [`Report::liveness`], and [`Report::check_by_final_range`], the sharded sweep's, asks
    /// [`Report::liveness_by_final_range`]. Both readings fail a run whose first write after
    /// the heal stays pending and whose next one, 2.4 s later, is quick. Each says so in words
    /// of its own, so a check that is handed the other's reading fails here.
    // D-113, D-168
    #[test]
    fn each_check_of_a_report_asks_its_own_reading_of_the_write_bound() {
        let late = Report {
            history: History {
                ops: vec![put_at("k1", 100, None), put_at("k1", 2500, Some(2510))],
                ..History::default()
            },
            ended: ms(9000),
            ..report(
                vec![record(
                    ms(0),
                    ms(0),
                    Some(1),
                    term_of(1, SINGLE_GROUP, 1, "follower"),
                )],
                Vec::new(),
            )
        };
        let bound = election_max() * LIVENESS_TIMEOUTS;
        assert_eq!(
            late.check(),
            Err(format!(
                "seed 0: liveness: range {SINGLE_GROUP} took 2.51s after the last heal to \
                 complete a client write, over {bound:?}"
            ))
        );
        assert_eq!(
            late.check_by_final_range(),
            Err(format!(
                "seed 0: liveness: range {SINGLE_GROUP} took 2.41s from its first client write \
                 after the last heal to complete one, over {bound:?}"
            ))
        );
    }

    /// A read of `k1` by client 2, refused with a descriptor at generation 2 and sent again at
    /// `generation`.
    // D-235
    fn sent_again_after_a_refusal(at: u64, generation: u64) -> Vec<TraceRecord> {
        let (client, range) = (2, SINGLE_GROUP);
        let send = |seq, generation| TraceEvent::ClientSend {
            client,
            seq,
            range,
            generation,
            to: 1,
            invoked: 1,
        };
        let key = Bytes::from_static(b"k1");
        let everything = (range, 2, Bytes::new(), Bytes::from_static(&[0xff]));
        let events = vec![
            TraceEvent::ClientInvoke {
                client,
                seq: 1,
                op: ClientOp::Get { key },
            },
            send(1, 1),
            TraceEvent::ClientMismatch {
                client,
                seq: 1,
                descriptors: vec![everything],
            },
            send(2, generation),
        ];
        let records = events
            .into_iter()
            .map(|event| record(ms(at), ms(at), None, event));
        records.collect()
    }

    /// One operation on `k0` as the clients' records tell it: its call at `at`, its request to
    /// server 1, the request's delivery unless the network lost it, and the answer if one came.
    fn asked_for(at: u64, write: bool, delivered: bool, returned: Option<u64>) -> Vec<TraceRecord> {
        let key = Bytes::from_static(b"k0");
        let op = if write {
            ClientOp::Put {
                key,
                value: Bytes::from_static(b"v"),
            }
        } else {
            ClientOp::Get { key }
        };
        let (client, seq, id) = (1, at, MessageId::new(at));
        let (from, to) = (client_addr(1), server_addr(1));
        let payload = Cluster::OneGroup.encode(
            SINGLE_GROUP,
            1,
            Request {
                client,
                seq,
                command: to_command(&op),
            },
        );
        let len = payload.len();
        let mut events = vec![
            (at, TraceEvent::ClientInvoke { client, seq, op }),
            (
                at,
                TraceEvent::ClientSend {
                    client,
                    seq,
                    range: SINGLE_GROUP,
                    generation: 1,
                    to: 1,
                    invoked: seq,
                },
            ),
            (
                at,
                TraceEvent::MessageSent {
                    id,
                    from,
                    to,
                    payload,
                },
            ),
        ];
        if delivered {
            let dup = false;
            events.push((
                at + 5,
                TraceEvent::MessageDelivered {
                    id,
                    from,
                    to,
                    len,
                    dup,
                },
            ));
        }
        if let Some(returned) = returned {
            let result = if write {
                ClientResult::Done
            } else {
                ClientResult::Value(None)
            };
            events.push((
                returned,
                TraceEvent::ClientReturn {
                    client,
                    seq,
                    result,
                },
            ));
        }
        events
            .into_iter()
            .map(|(at, event)| record(ms(at), ms(at), None, event))
            .collect()
    }

    /// The recovery time is the range's and not the clients' (D-076). A range that is asked for
    /// its first write late, and answers what it is asked until then, is judged from that write.
    /// In each run here the range completes its first write 2.14 s after the heal, 40 ms after
    /// the call, which is over the bound of 2 s from the heal. What differs is what the clients
    /// asked before, and whether they were answered.
    // D-235
    #[test]
    fn a_first_write_that_is_asked_for_late_is_not_the_ranges_delay() {
        // Not at the start of the run, so that a time read from there is not the time from the heal.
        const HEAL: u64 = 3000;
        const READ: bool = false;
        const WRITE: bool = true;
        const HEARD: bool = true;
        const LOST: bool = false;
        let run = |before: &[(u64, bool, bool, Option<u64>)], call: u64, ret: u64| {
            let mut records = vec![record(
                ms(0),
                ms(0),
                Some(1),
                term_of(1, SINGLE_GROUP, 1, "follower"),
            )];
            for &(at, write, delivered, returned) in before {
                records.extend(asked_for(
                    at + HEAL,
                    write,
                    delivered,
                    returned.map(|at| at + HEAL),
                ));
            }
            records.extend(asked_for(call + HEAL, WRITE, HEARD, Some(ret + HEAL)));
            records.sort_by_key(|record| record.at);
            Report {
                history: History {
                    ops: vec![put_at("k0", call + HEAL, Some(ret + HEAL))],
                    ..History::default()
                },
                last_heal: ms(HEAL),
                ended: ms(9000 + HEAL),
                ..report(records, Vec::new())
            }
        };
        let read = |at: u64| (at, READ, HEARD, Some(at + 20));
        let took = Duration::from_millis(2140);
        // Nobody asks for a write in 2.1 s, or the network loses the only one.
        for before in [
            vec![read(100), read(1500)],
            vec![(60, WRITE, LOST, None), read(100), read(1500)],
            vec![read(100), (300, READ, HEARD, None), read(1500)],
            // The first one that a server hears comes in the last quarter of the bound.
            vec![read(100), read(1200), (1500, WRITE, HEARD, None)],
        ] {
            let asked_late = run(&before, 2100, 2140);
            assert_eq!(asked_late.liveness(), Ok(()), "{before:?}");
            assert_eq!(asked_late.liveness_by_final_range(), Ok(()), "{before:?}");
            assert_eq!(
                asked_late.first_writes_asked_late(),
                [(SINGLE_GROUP, took)],
                "{before:?}"
            );
        }
        // Each of these is the range's own delay, and fails as it did.
        let own = [
            // A server heard a write, and nobody answered it: over the bound from there, and
            // twice within the bound of it, but asked for in good time.
            vec![(60, WRITE, HEARD, None), read(100), read(1500)],
            vec![(200, WRITE, HEARD, None), read(100), read(1500)],
            vec![(1499, WRITE, HEARD, None), read(100), read(1500)],
            // The range answers nothing until the write.
            vec![(100, READ, HEARD, None), (1500, READ, HEARD, None)],
            // It answers once, right after the heal, by a lease that outlives it.
            vec![
                read(10),
                (300, READ, HEARD, None),
                (1500, READ, HEARD, None),
            ],
            // Nobody asks it for anything, so nothing shows that it came back.
            vec![],
        ];
        let bound = election_max() * LIVENESS_TIMEOUTS;
        let says = Err(format!(
            "liveness: range {SINGLE_GROUP} took {took:?} after the last heal to complete a \
             client write, over {bound:?}"
        ));
        for before in own {
            let late = run(&before, 2100, 2140);
            assert_eq!(late.liveness(), says, "{before:?}");
            assert_eq!(late.liveness_by_final_range(), says, "{before:?}");
            assert!(late.first_writes_asked_late().is_empty(), "{before:?}");
        }
        // Nobody asks for a write in time, and another client was refused an operation meanwhile.
        // One that sends it again as it was is at fault for the delay. One that learned the
        // descriptor of the refusal is not.
        for (generation, verdict) in [(1, says), (2, Ok(()))] {
            let mut busy = run(&[read(100), read(1500)], 2100, 2140);
            busy.records
                .extend(sent_again_after_a_refusal(HEAL + 50, generation));
            busy.records.sort_by_key(|record| record.at);
            assert_eq!(busy.liveness(), verdict, "generation {generation}");
            assert_eq!(
                busy.liveness_by_final_range(),
                verdict,
                "generation {generation}"
            );
        }
        // And a write that takes over the bound by itself, on a range that answers its reads.
        let slow = run(&[read(100), read(1500), read(3000)], 2100, 4150);
        assert_eq!(
            slow.liveness_of_the_ranges(),
            Err(format!(
                "liveness: range {SINGLE_GROUP} took 4.15s after the last heal to complete a \
                 client write, over {bound:?}"
            ))
        );
        assert!(slow.first_writes_asked_late().is_empty());
    }

    // PROPOSED(D-102): the exemption asks for the range shown live.
    #[test]
    fn a_write_pending_at_the_end_is_excused_only_on_a_range_shown_live() {
        fn two_ranges(key: &Bytes) -> u64 {
            if key.as_ref() == b"k0" {
                SINGLE_GROUP
            } else {
                OTHER
            }
        }
        let records = vec![
            record(
                ms(0),
                ms(0),
                Some(1),
                term_of(1, SINGLE_GROUP, 1, "follower"),
            ),
            record(ms(0), ms(0), Some(1), term_of(1, OTHER, 1, "follower")),
        ];
        let tail = || History {
            ops: vec![put_at("k1", 1500, None), put_at("k0", 1600, Some(1700))],
            ..History::default()
        };
        let one_range = Report {
            history: tail(),
            ended: ms(2500),
            ..report(records.clone(), Vec::new())
        };
        let two = Report {
            history: tail(),
            ended: ms(2500),
            key_range: two_ranges,
            ..report(records, Vec::new())
        };
        assert_eq!(
            two.ranges_with_a_majority_up(),
            BTreeSet::from([SINGLE_GROUP, OTHER]),
            "both ranges are asked of"
        );
        one_range.liveness().unwrap();
        assert_eq!(
            two.liveness(),
            Err(
                "liveness: no client write to k1 completed after the last heal at Instant(0ns)"
                    .to_owned()
            )
        );
    }

    /// A range shows a pending write's range live only by a completion **after that
    /// write's call** (PROPOSED D-102, after #157's review). The clause as first merged
    /// asked for any completion after the heal, and `ApplyWaitsForEveryRange`, whose
    /// apply task stalls behind its quietest range, showed what that excuses: on
    /// eleven of its ten thousand uniform node runs, writes called inside the bound
    /// of the end were never answered in a 4 s extension of the run, each excused by
    /// a completion on its range from before it was called. Seed 613 is pinned
    /// (`sim/tests/node.rs`): range 4's last completed write came 2.432 s before the
    /// end, and k4's three writes, called 0.785 to 1.359 s before it, were never
    /// answered.
    ///
    /// One range, both keys: `k1`'s only write is pending 1.0 s before the end. A
    /// write to `k0` completed before it was called is no evidence, and it is the
    /// wedge; one completed after it was called shows the log committing while it
    /// waited, and it is excused. The mutation a single-range world could not catch is
    /// the previous case's; this one is about time, and with one range it is the same.
    // PROPOSED(D-102): the exemption asks for the range shown live after the call.
    #[test]
    fn a_completion_before_a_pending_writes_call_shows_nothing_of_it() {
        let live = vec![record(
            ms(0),
            ms(0),
            Some(1),
            term_of(1, SINGLE_GROUP, 1, "follower"),
        )];
        let with = |ops| Report {
            history: History {
                ops,
                ..History::default()
            },
            ended: ms(2500),
            ..report(live.clone(), Vec::new())
        };
        let before = with(vec![put_at("k0", 1, Some(100)), put_at("k1", 1500, None)]);
        assert_eq!(
            before.liveness(),
            Err(
                "liveness: no client write to k1 completed after the last heal at Instant(0ns)"
                    .to_owned()
            ),
            "a completion before the call excused the pending write"
        );
        // Completed just before the call, and just after it.
        assert!(
            with(vec![
                put_at("k0", 1400, Some(1499)),
                put_at("k1", 1500, None)
            ])
            .liveness()
            .is_err()
        );
        with(vec![
            put_at("k0", 1450, Some(1501)),
            put_at("k1", 1500, None),
        ])
        .liveness()
        .unwrap();
    }

    /// The range that shows a pending write's range live is the range **serving** its
    /// key where the run stopped, not [`Report::key_range`]'s, which is the map the
    /// run started with and which no split changes (PROPOSED D-102). Seeds 8 and 54
    /// of the node's sweep under `SharedSnapshotDir` are this shape on `main` at
    /// fdc5fc0: a range split at its second key, the left half wedged for 6.7 and
    /// 5.9 s by the run's end with its key's post-heal writes pending inside the
    /// bound, and the right half live — its key's writes completing, which the
    /// starting map counts as the left half's own.
    ///
    /// Built here as the trace says it: `k0`'s only write is pending 1.0 s before the
    /// end and `k1`'s completes after it was called. With no split both keys are one
    /// range's and the write is excused; with the range split at `k1` the right half
    /// serves `k1`, the left half has shown nothing, and it is the wedge.
    // PROPOSED(D-102): the exemption's evidence is the serving range's.
    #[test]
    fn the_range_shown_live_is_the_range_serving_the_key_after_a_split() {
        let right = SINGLE_GROUP + 40;
        let term = record(
            ms(0),
            ms(0),
            Some(1),
            term_of(1, SINGLE_GROUP, 1, "follower"),
        );
        let split = record(
            ms(0),
            ms(0),
            Some(1),
            TraceEvent::RangeSplit {
                range: SINGLE_GROUP,
                right,
                key: user_key(b"k1"),
                index: 5,
            },
        );
        let with = |records| Report {
            history: History {
                ops: vec![put_at("k0", 1500, None), put_at("k1", 1600, Some(1700))],
                ..History::default()
            },
            ended: ms(2500),
            ..report(records, Vec::new())
        };
        let unsplit = with(vec![term.clone()]);
        let split = with(vec![term, split]);
        let splits = split.splits_taken();
        assert_eq!(
            (
                split.serving_at(&splits, &Bytes::from_static(b"k0"), split.ended),
                split.serving_at(&splits, &Bytes::from_static(b"k1"), split.ended)
            ),
            (SINGLE_GROUP, right),
            "the split moves the keys at or above its key, and only those"
        );
        unsplit.liveness().unwrap();
        assert_eq!(
            split.liveness(),
            Err(
                "liveness: no client write to k0 completed after the last heal at Instant(0ns)"
                    .to_owned()
            )
        );
    }

    /// A completion is the evidence of the range that served its key **when it
    /// completed**, not where the run stopped (PROPOSED D-102, after #157's review). A
    /// split traced after a write completed moves the write's key to the right half by
    /// the end, but the write was the parent's to commit: read at the end, a parent's
    /// commit before the split vouches for a right half whose log did not exist yet,
    /// and the left half, which keeps the parent's log, loses it.
    ///
    /// One range of three keys split at `k1` at 2.0 s; `k1`'s write completes at
    /// 1.7 s, before the split, after the pending write's call at 1.5 s. Pending on
    /// `k0`, the left half's, it is excused: the parent's log, which the left half
    /// keeps, committed after its call. Pending on `k2`, the right half's, it is the
    /// wedge: nothing the right half committed shows it live. Split at 0.5 s instead,
    /// before the completion, the two swap.
    // PROPOSED(D-102): the exemption's evidence is the serving range's.
    #[test]
    fn a_completion_is_the_evidence_of_the_range_serving_its_key_when_it_completed() {
        let right = SINGLE_GROUP + 40;
        let term = record(
            ms(0),
            ms(0),
            Some(1),
            term_of(1, SINGLE_GROUP, 1, "follower"),
        );
        // The right half has a replica, as a real split's `RangeCreated` says: since
        // PROPOSED D-121 a key is asked of on the majority of the range serving it, and a
        // right half no record names is in no live set.
        // PROPOSED(D-121): a key is asked of on the range serving it.
        let right_term = record(ms(0), ms(0), Some(1), term_of(1, right, 1, "follower"));
        let split_at = |at| {
            record(
                ms(at),
                ms(at),
                Some(1),
                TraceEvent::RangeSplit {
                    range: SINGLE_GROUP,
                    right,
                    key: user_key(b"k1"),
                    index: 5,
                },
            )
        };
        let with = |split: u64, pending: &str| Report {
            history: History {
                ops: vec![put_at(pending, 1500, None), put_at("k1", 1600, Some(1700))],
                ..History::default()
            },
            ended: ms(2500),
            ..report(
                vec![term.clone(), right_term.clone(), split_at(split)],
                Vec::new(),
            )
        };
        let wedge = |key: &str| {
            Err(format!(
                "liveness: no client write to {key} completed after the last heal at Instant(0ns)"
            ))
        };
        // Split after the completion: the completion is the parent's, the left half's.
        with(2000, "k0").liveness().unwrap();
        assert_eq!(with(2000, "k2").liveness(), wedge("k2"));
        // Split before it: the completion is the right half's.
        assert_eq!(with(500, "k0").liveness(), wedge("k0"));
        with(500, "k2").liveness().unwrap();
    }

    /// The right half of [`split_run`]'s split.
    const SPLIT_RIGHT: u64 = SINGLE_GROUP + 40;

    /// A run of one range holding `k0`, `k1` and above, split at `k1` at `split` ms, or
    /// not split at all, with the last heal at 0 and the run's end the hand-built 3.9 s.
    /// Both halves have a replica, as a real split's `RangeCreated` says. `ops` is the
    /// history, and each op's `ClientInvoke` is traced as a real run's is; `lost` is the
    /// writes clients asked for and no leader proposed, (key, when): traced, and not in
    /// the history (`lin::History::from_trace`).
    // PROPOSED(D-121): the per-range readings of a split's halves, on records written by hand.
    fn split_run(split: Option<u64>, lost: &[(&str, u64)], ops: Vec<lin::Op>) -> Report {
        let put = |key: &[u8]| ClientOp::Put {
            key: Bytes::copy_from_slice(key),
            value: Bytes::from_static(b"v"),
        };
        let asked = |at: u64, seq: u64, op: ClientOp| {
            record(
                ms(at),
                ms(at),
                None,
                TraceEvent::ClientInvoke { client: 1, seq, op },
            )
        };
        let mut records = vec![
            record(
                ms(0),
                ms(0),
                Some(1),
                term_of(1, SINGLE_GROUP, 1, "follower"),
            ),
            record(
                ms(0),
                ms(0),
                Some(1),
                term_of(1, SPLIT_RIGHT, 1, "follower"),
            ),
        ];
        if let Some(at) = split {
            records.push(record(
                ms(at),
                ms(at),
                Some(1),
                TraceEvent::RangeSplit {
                    range: SINGLE_GROUP,
                    right: SPLIT_RIGHT,
                    key: user_key(b"k1"),
                    index: 5,
                },
            ));
        }
        for op in &ops {
            let at = u64::try_from(op.call.duration_since(ms(0)).as_millis()).expect("small");
            records.push(asked(at, op.seq, op.op.clone()));
        }
        for (key, at) in lost {
            records.push(asked(*at, 1_000_000 + *at, put(key.as_bytes())));
        }
        records.sort_by_key(|record| record.at);
        Report {
            history: History {
                ops,
                ..History::default()
            },
            ..report(records, Vec::new())
        }
    }

    /// A [`Recovery`] at `first_call` ms, first completed at `first_completed` ms.
    // PROPOSED(D-121)
    fn recovery(first_call: u64, first_completed: Option<u64>) -> Recovery {
        Recovery {
            first_call: ms(first_call),
            first_completed: first_completed.map(ms),
        }
    }

    /// **The defect (#148): a wedged half beside a live sibling.** Every post-heal write
    /// to `k0`, the left half's key, is pending; the right half serves `k1` in 50 ms. The
    /// map the run started with reads the two logs as one range, whose first completion
    /// is the sibling's; the range serving the key reads the left half as what it is. The
    /// per-key reading reports this run first, so the readings are what is compared.
    // PROPOSED(D-121): the per-range readings key a write by the range serving its key.
    #[test]
    fn a_wedged_half_beside_a_live_sibling_is_read_as_wedged_and_the_starting_map_reads_it_live() {
        let ops = vec![put_at("k0", 500, None), put_at("k1", 600, Some(650))];
        let split = split_run(Some(0), &[], ops.clone());
        assert_eq!(
            split.writes_after_heal_by_starting_range(),
            BTreeMap::from([(SINGLE_GROUP, Some(Duration::from_millis(650)))]),
            "the starting map's reading: the sibling's completion stands for the wedged half"
        );
        assert_eq!(
            split.recoveries_by_final_range(),
            BTreeMap::from([
                (SINGLE_GROUP, recovery(500, None)),
                (SPLIT_RIGHT, recovery(600, Some(650))),
            ]),
            "the serving reading: two logs, one of them wedged"
        );
        let wedge = Err(
            "liveness: no client write to k0 completed after the last heal at Instant(0ns)"
                .to_owned(),
        );
        assert_eq!(split.liveness(), wedge);
        assert_eq!(split.liveness_by_final_range(), wedge);
        // `liveness` names the key; its per-range answer names the half.
        assert_eq!(
            split.liveness_of_the_ranges(),
            Err(format!(
                "liveness: no client write to range {SINGLE_GROUP} completed after the last \
                 heal at Instant(0ns)"
            ))
        );
        // The pair: no split, one log, and that log's completion does stand for it.
        let unsplit = split_run(None, &[], ops);
        assert_eq!(
            unsplit.recoveries_by_final_range(),
            BTreeMap::from([(SINGLE_GROUP, recovery(500, Some(650)))])
        );
        unsplit.liveness_of_the_ranges().unwrap();
    }

    /// **The catch only the halves' reading has (#148).** `k0`'s half proposes a write at
    /// 100 ms that never commits, and completes nothing until a second write, called at
    /// 2.49 s, returns at 2.51 s. The per-key reading folds `k0` into that write's 20 ms
    /// (#158). The starting map's minimum is the sibling's 250 ms. Read from the half's
    /// first post-heal write it is 2.41 s against the bound of 2 s, and it fails; before
    /// PROPOSED D-121 `liveness` passed it.
    ///
    /// The pair is the same history without the write that never committed: nobody wrote
    /// to that half until 2.49 s, it answered in 20 ms, and it passes. That is the
    /// client's idleness, which read from the heal would fail a live half (D-076).
    // PROPOSED(D-121): a half's recovery is read from its first post-heal write.
    #[test]
    fn a_half_slow_to_answer_its_first_write_fails_and_a_half_written_late_does_not() {
        let answered = || vec![put_at("k1", 200, Some(250)), put_at("k0", 2490, Some(2510))];
        let mut ops = answered();
        ops.insert(0, put_at("k0", 100, None));
        let slow = split_run(Some(0), &[], ops.clone());
        assert_eq!(
            slow.writes_after_heal_by_key()[&Bytes::from_static(b"k0")],
            Some(Duration::from_millis(20)),
            "the per-key reading sees a quick write"
        );
        assert_eq!(
            slow.writes_after_heal_by_starting_range(),
            BTreeMap::from([(SINGLE_GROUP, Some(Duration::from_millis(250)))]),
            "the starting map's reading sees the sibling"
        );
        assert_eq!(
            slow.time_to_write_after_heal(),
            Some(Duration::from_millis(250)),
            "the first write after the heal is still measured from the heal"
        );
        let over = Err(format!(
            "liveness: range {SINGLE_GROUP} took 2.41s from its first client write after the \
             last heal to complete one, over 2s"
        ));
        assert_eq!(slow.liveness(), over);
        assert_eq!(slow.liveness_by_final_range(), over);

        let late = split_run(Some(0), &[], answered());
        assert_eq!(
            late.recoveries_by_final_range()[&SINGLE_GROUP],
            recovery(2490, Some(2510)),
            "the half answered 20 ms after it was first written to"
        );
        late.liveness().unwrap();

        // With no split there is one log and no draw to wait on, and the history that
        // fails split is that one range's, read from the heal, as ever.
        split_run(None, &[], ops).liveness().unwrap();
    }

    /// **A write no leader proposed starts no clock (PROPOSED D-121).** A half asked for
    /// writes at 100 ms and 1.5 s, proposed neither time, and answering in 20 ms when next
    /// written to at 2.49 s, passes. Read from the invocations it would read 2.41 s and
    /// fail a range nothing showed slow: a write no leader proposed leaves no operation
    /// (`lin.rs`), and on this reading it says nothing of the range.
    // PROPOSED(D-121): a half's recovery is read from its first post-heal write.
    #[test]
    fn a_write_no_leader_proposed_starts_no_halfs_clock() {
        let run = split_run(
            Some(0),
            &[("k0", 100), ("k0", 1500)],
            vec![put_at("k1", 200, Some(250)), put_at("k0", 2490, Some(2510))],
        );
        let invoked = run
            .records
            .iter()
            .filter_map(|r| match &r.event {
                TraceEvent::ClientInvoke { op, .. } => Some(op.key()),
                _ => None,
            })
            .filter(|key| key.as_ref() == b"k0")
            .count();
        assert_eq!(invoked, 3, "the two lost writes are traced");
        assert_eq!(
            run.recoveries_by_final_range()[&SINGLE_GROUP],
            recovery(2490, Some(2510))
        );
        run.liveness().unwrap();
    }

    /// **What the halves' reading must not lose (PROPOSED D-121).** Both halves are slow:
    /// neither completes a write until past the bound of the heal, and each is first
    /// written to late enough to answer inside the bound of that write. Read per half
    /// that passes, and the starting map's reading from the heal, D-076's, is still what
    /// fails it, with the words it failed it with before: no verdict it failed moves to a
    /// pass.
    // PROPOSED(D-121): the span's recovery is still read from the heal.
    #[test]
    fn a_span_slow_from_the_heal_still_fails_though_each_half_answers_inside_the_bound_of_its_first_write()
     {
        let run = split_run(
            Some(0),
            &[],
            vec![put_at("k0", 400, Some(2200)), put_at("k1", 500, Some(2300))],
        );
        assert_eq!(
            run.recoveries_by_final_range(),
            BTreeMap::from([
                (SINGLE_GROUP, recovery(400, Some(2200))),
                (SPLIT_RIGHT, recovery(500, Some(2300))),
            ])
        );
        assert_eq!(
            run.liveness(),
            Err(format!(
                "liveness: range {SINGLE_GROUP} took 2.2s after the last heal to complete a \
                 client write, over 2s"
            ))
        );
    }

    /// A split after the heal, whose right half did not exist until the split (PROPOSED
    /// D-121). The split is traced at 2.2 s. A write to `k1` called at 2.19 s and answered
    /// at 2.21 s is the right half's evidence (D-102), and its own clock: 20 ms, where read
    /// from the heal it would be 2.21 s against the bound of 2 s, for a log 10 ms old. A
    /// write to `k1` that returned before the split is the parent's, which the left half
    /// keeps, though its key is the right half's where the run stopped.
    // PROPOSED(D-121): each write keyed by the range serving its key when it completed.
    #[test]
    fn a_right_half_born_after_the_heal_is_not_charged_the_time_before_it() {
        let across = split_run(
            Some(2200),
            &[],
            vec![put_at("k0", 50, Some(60)), put_at("k1", 2190, Some(2210))],
        );
        assert_eq!(
            across.recoveries_by_final_range()[&SPLIT_RIGHT],
            recovery(2190, Some(2210))
        );
        across.liveness().unwrap();
        across.liveness_by_final_range().unwrap();

        let before = split_run(
            Some(2200),
            &[],
            vec![put_at("k1", 50, Some(60)), put_at("k1", 2300, Some(2320))],
        );
        assert_eq!(
            before.recoveries_by_final_range(),
            BTreeMap::from([
                (SINGLE_GROUP, recovery(50, Some(60))),
                (SPLIT_RIGHT, recovery(2300, Some(2320))),
            ])
        );
    }

    /// **A right half passed on its parent's completion, by the map the run ended with
    /// (PROPOSED D-121).** A split after the heal, at 1 s. `k1`'s write completes on the
    /// parent at 60 ms, so the key has a completed post-heal write, the per-key reading
    /// folds it into that, and the parent's span reads as recovered. Its next write,
    /// called on the right half at 2.5 s, is still pending 1.4 s later where the run stops:
    /// past its client's wait, inside the bound, on a half that has completed nothing.
    /// Read where the run stopped, as `recoveries_by_final_range` read it until this
    /// entry, the parent's completion was the right half's and both readings passed; read
    /// by the range serving the key when the write completed, the right half has
    /// completed nothing, and both fail. The pair is the same run with that write answered
    /// in 20 ms.
    // PROPOSED(D-121): each write keyed by the range serving its key when it completed.
    #[test]
    fn a_right_half_that_completes_nothing_fails_though_its_key_completed_on_the_parent() {
        let wedged = split_run(
            Some(1000),
            &[],
            vec![put_at("k1", 50, Some(60)), put_at("k1", 2500, None)],
        );
        assert_eq!(
            wedged.writes_after_heal_by_key()[&Bytes::from_static(b"k1")],
            Some(Duration::from_millis(10)),
            "the per-key reading sees the write the parent completed"
        );
        assert_eq!(
            wedged.writes_after_heal_by_starting_range(),
            BTreeMap::from([(SINGLE_GROUP, Some(Duration::from_millis(60)))]),
            "the starting map's reading sees the same write"
        );
        assert_eq!(
            wedged.recoveries_by_final_range(),
            BTreeMap::from([
                (SINGLE_GROUP, recovery(50, Some(60))),
                (SPLIT_RIGHT, recovery(2500, None)),
            ])
        );
        let wedge = Err(format!(
            "liveness: no client write to range {SPLIT_RIGHT} completed after the last heal at \
             Instant(0ns)"
        ));
        assert_eq!(wedged.liveness(), wedge);
        assert_eq!(wedged.liveness_by_final_range(), wedge);

        let answered = split_run(
            Some(1000),
            &[],
            vec![put_at("k1", 50, Some(60)), put_at("k1", 2500, Some(2520))],
        );
        assert_eq!(
            answered.recoveries_by_final_range()[&SPLIT_RIGHT],
            recovery(2500, Some(2520))
        );
        answered.liveness().unwrap();
        answered.liveness_by_final_range().unwrap();
    }

    /// **The direction in which the keying by completion passes a run D-113's arm failed
    /// (PROPOSED D-121, from its review).** A split at 1 s. The parent, which goes on as
    /// the left half, proposes a write to `k0` at 100 ms that never commits, and answers
    /// `k0` next at 2.51 s, for a write called at 2.49 s; the per-key reading folds `k0`
    /// into that write's 20 ms (#158). A write to `k1`, called at 200 ms, completes at
    /// 250 ms, before the split, on the parent's log. That completion is the parent's
    /// evidence (D-102), and a parent goes on as its left half, so the left half reads
    /// 150 ms from its first write and both readings pass. Read where the run stopped, as
    /// D-113's arm read it, the completion was the right half's, whose log did not exist
    /// at 250 ms, the left half read 2.41 s and `liveness_by_final_range` failed the run.
    /// The pair is the same run with `k1`'s write completed after the split, on the right
    /// half's log: the left half's own first completion is then the one at 2.51 s, and
    /// both readings fail it.
    // PROPOSED(D-121): each write keyed by the range serving its key when it completed.
    #[test]
    fn a_completion_before_a_split_is_the_left_halfs_and_one_after_it_the_right_halfs() {
        let with_k1 = |call: u64, ret: u64| {
            split_run(
                Some(1000),
                &[],
                vec![
                    put_at("k0", 100, None),
                    put_at("k1", call, Some(ret)),
                    put_at("k0", 2490, Some(2510)),
                ],
            )
        };
        let before = with_k1(200, 250);
        assert_eq!(
            before.recoveries_by_final_range(),
            BTreeMap::from([(SINGLE_GROUP, recovery(100, Some(250)))]),
            "the parent's completion is the left half's, and the right half was asked nothing"
        );
        before.liveness().unwrap();
        before.liveness_by_final_range().unwrap();

        let after = with_k1(1200, 1250);
        assert_eq!(
            after.recoveries_by_final_range(),
            BTreeMap::from([
                (SINGLE_GROUP, recovery(100, Some(2510))),
                (SPLIT_RIGHT, recovery(1200, Some(1250))),
            ]),
            "a completion after the split is the right half's"
        );
        let over = Err(format!(
            "liveness: range {SINGLE_GROUP} took 2.41s from its first client write after the \
             last heal to complete one, over 2s"
        ));
        assert_eq!(after.liveness(), over);
        assert_eq!(after.liveness_by_final_range(), over);
    }

    /// The majority is asked of the range serving the key (#148; SHARD.md §8 withholds
    /// liveness from a range without one). `k1`'s write is pending and its half, the
    /// right, is two replicas short: not asked, though the range the run started with is
    /// whole. Quarantine the left half's replicas instead and the same pending write is on
    /// a whole range, and is the wedge, though the starting map's range is short.
    // PROPOSED(D-121): a key is asked of on the range serving it.
    #[test]
    fn a_keys_majority_is_the_one_of_the_range_serving_it_after_a_split() {
        let with_quarantined = |range: u64| {
            let mut run = split_run(
                Some(0),
                &[],
                vec![put_at("k0", 100, Some(150)), put_at("k1", 200, None)],
            );
            for server in 1..=2 {
                run.records.push(record(
                    ms(300),
                    ms(300),
                    Some(server),
                    TraceEvent::RaftReseeded { server, range },
                ));
            }
            run
        };
        let right_short = with_quarantined(SPLIT_RIGHT);
        assert_eq!(
            right_short.ranges_with_a_majority_up(),
            BTreeSet::from([SINGLE_GROUP])
        );
        right_short.liveness().unwrap();

        let left_short = with_quarantined(SINGLE_GROUP);
        assert_eq!(
            left_short.ranges_with_a_majority_up(),
            BTreeSet::from([SPLIT_RIGHT])
        );
        assert_eq!(
            left_short.liveness(),
            Err(
                "liveness: no client write to k1 completed after the last heal at Instant(0ns)"
                    .to_owned()
            )
        );
    }

    /// A write its client is still waiting for when the run stops — called less than
    /// [`WRITE_TIMEOUT`] before the end — is no evidence on **any** range, shown live
    /// or not (PROPOSED D-102). A split half serves one key in the node's sweep, so
    /// its evidence is that key's own, and seed 2809 of the correct node on fdc5fc0 is
    /// the left half of range 4 whose one key is written once after the heal, 21 ms
    /// before the run stops: no other write of the half could show it live.
    ///
    /// Each key here is its own range, as each half is. `k1`'s only write, called
    /// 20 ms before the end, is excused; called 100 ms before it — past its client's
    /// wait, on a range that completed nothing — it is the wedge.
    // PROPOSED(D-102): inside the client's own wait, on any range.
    #[test]
    fn a_write_its_client_still_waits_for_at_the_end_is_no_evidence_on_any_range() {
        fn two_ranges(key: &Bytes) -> u64 {
            if key.as_ref() == b"k0" {
                SINGLE_GROUP
            } else {
                OTHER
            }
        }
        let records = vec![
            record(
                ms(0),
                ms(0),
                Some(1),
                term_of(1, SINGLE_GROUP, 1, "follower"),
            ),
            record(ms(0), ms(0), Some(1), term_of(1, OTHER, 1, "follower")),
        ];
        let with = |call| Report {
            history: History {
                ops: vec![put_at("k0", 1, Some(100)), put_at("k1", call, None)],
                ..History::default()
            },
            ended: ms(2500),
            key_range: two_ranges,
            ..report(records.clone(), Vec::new())
        };
        assert_eq!(
            WRITE_TIMEOUT,
            Duration::from_millis(60),
            "the wait this case is about"
        );
        with(2480).liveness().unwrap();
        assert_eq!(
            with(2400).liveness(),
            Err(
                "liveness: no client write to k1 completed after the last heal at Instant(0ns)"
                    .to_owned()
            )
        );
    }

    /// The two stream arms' aim, on inputs built by hand: which range a victim lags,
    /// and which of those the arm's own draw spends itself on.
    ///
    /// [`lagging_range`] resolves the range against the trace and three properties of
    /// the rule are load-bearing (PROPOSED D-089). Only the **first** — the compacted
    /// prefix and not the log — has a mutation behind it in the sweeps: that one, and a
    /// range-blind scan beside it, each take the install arm's firing to 0 of 100 and
    /// fail two checks. The other two had none, and the review of this slice showed why
    /// they can have none. It planted **the highest prefix *any* server compacted of
    /// that range, in place of that range's leader's**, and the whole tree stayed green
    /// below the nightly: the arm fired 12 of 100 against 14, the correct node's sweep
    /// was green at every tier, the aims still spread over all four ranges. A two-point
    /// difference in a rate is not a test. Dropping the drawn range's preference (the
    /// entry's N4) hides the same way at 13 of 100, and `>=` for `>` at 15 of 100.
    ///
    /// So the rule is stated **here**, where a wrong rule is a different answer and not
    /// a different rate: deterministic, at every tier, and costing a sweep nothing. Each
    /// assertion names the wrong rule it rejects. Every one of them is a no-op on one
    /// group, where the drawn range is the only range and [`lagging_range`]
    /// short-circuits before this is reached at all.
    // PROPOSED(D-089): the stream arms aim their victim at a range it lags.
    #[test]
    fn the_aim_is_that_ranges_leaders_prefix_and_prefers_the_draw() {
        let ranges = Cluster::Node.ranges();
        assert_eq!(
            ranges,
            [2, 3, 4, 5],
            "the node's ranges have moved: re-read this test's fixtures against them"
        );
        // Each range led by a different server, and the victim has appended through
        // index 50 of every one of them.
        let leaders: BTreeMap<u64, u64> = [(2, 1), (3, 2), (4, 3), (5, 4)].into_iter().collect();
        let appended: BTreeMap<u64, u64> = ranges.iter().map(|range| (*range, 50)).collect();
        let aim = |compacted: &BTreeMap<(u64, u64), u64>, pick: u64, drawn: u64| {
            aim_among_lagging(&ranges, &leaders, &appended, compacted, pick, drawn)
        };

        // **That range's leader's prefix, and not any server's.** Range 2's leader has
        // compacted nothing; a follower of range 2 has compacted through 100, well past
        // the victim's 50. The leader can still serve every entry the victim needs out
        // of its own log, so it is fed entries and no stream ever opens: the range does
        // not qualify, and with nothing else qualifying the aim is the drawn range.
        let a_follower_ran_ahead: BTreeMap<(u64, u64), u64> =
            [((1, 2), 0), ((5, 2), 100)].into_iter().collect();
        for pick in 0..4u64 {
            assert_eq!(
                aim(&a_follower_ran_ahead, pick, 3),
                3,
                "a range whose *follower* compacted past the victim was aimed at: the \
                 prefix the victim has to be behind is that range's leader's, because the \
                 leader is who designates and who streams"
            );
        }

        // **Strictly behind.** The leader of range 2 has compacted through exactly the
        // victim's own highest append, so the next entry the victim needs is still in
        // that leader's log and it is fed rather than streamed.
        let compacted_to_the_same_index: BTreeMap<(u64, u64), u64> =
            [((1, 2), 50)].into_iter().collect();
        assert_eq!(
            aim(&compacted_to_the_same_index, 0, 3),
            3,
            "a range whose leader compacted through the victim's own highest append was \
             aimed at: the victim has to be behind the prefix, not level with it"
        );

        // Ranges 2 and 3 both qualify now: each one's leader has compacted past 50.
        let two_and_three_lag: BTreeMap<(u64, u64), u64> =
            [((1, 2), 100), ((2, 3), 100)].into_iter().collect();
        // **The drawn range wins where it qualifies**, whatever the pick — the arm's own
        // range draw stays spent, `Fault::RetakeUnderStream`'s filling puts and its watch
        // stay on one range, and a seed already aimed right stays aimed the same way.
        for pick in 0..4u64 {
            assert_eq!(
                aim(&two_and_three_lag, pick, 3),
                3,
                "the aim left a drawn range the victim lags: the draw is spent there and \
                 the arm's fill and watch part from the range it aims at"
            );
        }
        // **Where the drawn range does not qualify, the pick chooses among those that
        // do** — and it is the pick that chooses. An aim that answered the first
        // candidate every time would fire as often and leave the node's other ranges'
        // streams never crashed at and never re-taken under.
        assert_eq!(
            [0, 1, 2, 3].map(|pick| aim(&two_and_three_lag, pick, 4)),
            [2u64, 3, 2, 3],
            "the aim over a drawn range that does not qualify is not the arm's own draw \
             spread over the ranges that do"
        );
        // **Where no range qualifies the drawn range comes back unchanged**, and the arm
        // reduces to the isolation it already was: this can make an arm fire where it did
        // not, never the reverse.
        assert_eq!(
            aim(&BTreeMap::new(), 1, 5),
            5,
            "an arm whose victim lags no range lost the range it drew: the fallback is \
             that range, so an aim can only add a firing and never remove one"
        );
        // A range nobody leads opens no stream, so it cannot be aimed at however far
        // behind the victim is. `leaders` is built from the cluster's own ranges, so this
        // is the branch that keeps a gap in it from inventing a candidate.
        let led_by_nobody: BTreeMap<u64, u64> = [(2, 1), (3, 2), (4, 3)].into_iter().collect();
        let range_five_is_far_behind: BTreeMap<(u64, u64), u64> =
            [((4, 5), 100)].into_iter().collect();
        assert_eq!(
            aim_among_lagging(
                &ranges,
                &led_by_nobody,
                &appended,
                &range_five_is_far_behind,
                0,
                3
            ),
            3,
            "a range with no leader was aimed at: there is no stream for the arm to reach"
        );
    }
}

/// The two folds D-065 added, on records written by hand.
///
/// Both read a trace positionally, and both were found by the review of this
/// slice to be defensible by nothing: a sweep cannot see a fold that under-reads,
/// because the bound is never near-tripped on the correct system, and it cannot
/// see a measure that counts the wrong thing, because nothing asserts the count.
/// These tests are that defence, and each names the wrong shape it rejects.
// PROPOSED(D-078): a follower compacts its log to its own applied index.
#[cfg(test)]
mod compaction_folds {
    use super::*;
    use ananke_raft::node::SINGLE_GROUP;

    fn at(n: u64) -> Instant {
        Instant::from_nanos(n * 1_000_000)
    }

    /// A record of `server`'s, emitted by the node of the same number — which is
    /// how the simulator numbers them, and what [`Restating`] reads as the second
    /// half of "nothing of that server's in between".
    fn of(n: u64, server: u64, event: TraceEvent) -> TraceRecord {
        TraceRecord {
            at: at(n),
            decided: at(n),
            node: Some(NodeId::new(u32::try_from(server).expect("small"))),
            event,
        }
    }

    fn append(server: u64, index: u64) -> TraceEvent {
        TraceEvent::RaftAppend {
            server,
            range: SINGLE_GROUP,
            index,
            entry_term: 1,
            hash: 0,
        }
    }

    fn truncate(server: u64, from_index: u64) -> TraceEvent {
        TraceEvent::RaftTruncate {
            server,
            range: SINGLE_GROUP,
            from_index,
        }
    }

    fn snapshot(server: u64, last_index: u64, taken: bool) -> TraceEvent {
        TraceEvent::RaftSnapshot {
            server,
            range: SINGLE_GROUP,
            last_index,
            last_term: 1,
            taken,
        }
    }

    fn compacted(server: u64, through: u64) -> TraceEvent {
        TraceEvent::RaftCompacted {
            server,
            range: SINGLE_GROUP,
            through,
        }
    }

    fn config(server: u64, index: u64) -> TraceEvent {
        TraceEvent::RaftConfig {
            server,
            range: SINGLE_GROUP,
            index,
            old: vec![1, 2, 3],
            new: Vec::new(),
            joint: false,
            learners: Vec::new(),
        }
    }

    fn following(server: u64) -> TraceEvent {
        TraceEvent::RaftTerm {
            server,
            range: SINGLE_GROUP,
            term: 1,
            role: "follower",
            received: None,
        }
    }

    /// The largest follower log, over a trace whose every shape is known.
    fn longest(records: &[TraceRecord]) -> u64 {
        let mut worst = 0;
        fold_logs(records, |_, shape| {
            worst = worst.max(if shape.leading { 0 } else { shape.len() });
            Ok(())
        })
        .expect("the fold decides nothing");
        worst
    }

    /// The log the fold holds after the last record of the trace.
    fn ends_at(records: &[TraceRecord]) -> u64 {
        let mut last = 0;
        fold_logs(records, |_, shape| {
            last = shape.len();
            Ok(())
        })
        .expect("the fold decides nothing");
        last
    }

    /// A **live take** leaves the log where it was; an install and a re-statement
    /// stand in for a prefix that is gone. The whole Stage B exit measurement
    /// rests on this one distinction, and reading a take as moving the prefix
    /// under-reads every follower log that has a take outstanding — the wrong
    /// direction for a bound, and invisible to any sweep, since a bound that is
    /// never near-tripped cannot fail on a log read too short.
    ///
    /// The shape rejected: `TraceEvent::RaftSnapshot { .. } => true` in
    /// [`Restating::moves_the_prefix`], which is what this fold did before the
    /// first review of this slice. It reads the log below as 10 entries, not 30.
    #[test]
    fn a_live_take_does_not_move_the_folds_prefix_and_an_install_does() {
        let mut records: Vec<TraceRecord> = vec![of(0, 1, following(1))];
        for index in 1..=30 {
            records.push(of(index, 1, append(1, index)));
        }
        assert_eq!(ends_at(&records), 30, "thirty entries, no prefix");

        // A take at 20, with no compaction under it yet: the core still holds
        // every entry from 1, so the log is *still* 30 entries. This is the
        // assertion the mutation fails, and it has to be read after the take
        // rather than as a maximum over the run — the maximum was already 30
        // before the take, so a maximum cannot see the take shorten it.
        records.push(of(31, 1, snapshot(1, 20, true)));
        assert_eq!(
            ends_at(&records),
            30,
            "a take writes a checkpoint and leaves the log alone"
        );
        assert_eq!(longest(&records), 30);

        // The compaction is what drops the prefix.
        records.push(of(32, 1, compacted(1, 20)));
        assert_eq!(longest(&records), 30, "the maximum stands at 30");
        assert_eq!(
            ends_at(&records),
            10,
            "after the compaction the log is the 10 entries past the prefix"
        );

        // A restart: the durable log re-stated as a truncation to one past its
        // end and then the prefix's snapshot — a *re-stated take*, which does
        // move the prefix, because the prefix it names is already gone.
        let mut restarted = records.clone();
        restarted.push(of(33, 1, truncate(1, 31)));
        restarted.push(of(34, 1, snapshot(1, 20, true)));
        assert_eq!(
            longest(&restarted),
            30,
            "a re-statement restores the shape the compaction left, no more"
        );

        // An install replaces the log under the snapshot at once, take or no take.
        let mut installed = records.clone();
        installed.push(of(33, 1, snapshot(1, 28, false)));
        assert_eq!(
            ends_at(&installed),
            2,
            "an install's prefix leaves 29 and 30"
        );
    }

    #[test]
    fn split_coverage_distinguishes_live_installs_from_reopened_snapshots() {
        let split = TraceEvent::RangeSplit {
            range: 2,
            right: 28,
            key: user_key(b"k1"),
            index: 4,
        };
        let snap = |range, taken| TraceEvent::RaftSnapshot {
            server: 1,
            range,
            last_index: 6,
            last_term: 1,
            taken,
        };
        let reopening = TraceEvent::RaftTruncate {
            server: 1,
            range: 28,
            from_index: 7,
        };
        let mut records = vec![
            of(0, 1, snap(2, false)),
            of(1, 2, split),
            of(2, 1, reopening),
            // Activity on another server does not interrupt this restatement.
            of(2, 2, append(2, 9)),
            of(2, 1, snap(28, false)),
            of(3, 1, snap(2, true)),
            of(4, 1, snap(19, false)),
        ];
        let counts = |records: &[TraceRecord]| {
            let split = splits_of(records);
            (split.halves_installed, split.live_half_installs)
        };
        assert_eq!(counts(&records), (1, 0));
        records.push(of(5, 1, snap(2, false)));
        records.push(of(6, 1, snap(28, false)));
        assert_eq!(counts(&records), (3, 2));
    }

    /// The positional rule is "nothing of that server's between its truncation and
    /// the snapshot". [`replica_of`] is a list of event kinds, and a list is what
    /// falls behind: seven kinds that carry a server were missing from it, and any
    /// one of them landing in that window would have turned a real install into a
    /// re-statement — which moves the asserted follower-log bound, since a
    /// re-stated take moves the prefix where a live take does not.
    ///
    /// The shape rejected: `RaftRefused` (one of the seven) not clearing the
    /// window. With it missing, the take below is read as a re-statement.
    #[test]
    fn any_record_of_a_server_closes_its_restatement_window() {
        let take = |between: Option<TraceEvent>| {
            let mut records = vec![of(0, 1, following(1)), of(1, 1, append(1, 1))];
            records.push(of(2, 1, truncate(1, 2)));
            if let Some(event) = between {
                records.push(of(3, 1, event));
            }
            records.push(of(4, 1, snapshot(1, 1, true)));
            let mut restating = Restating::default();
            let mut moved = false;
            for record in &records {
                restating.saw(record);
                if matches!(record.event, TraceEvent::RaftSnapshot { .. }) {
                    moved = restating.moves_the_prefix(&record.event);
                }
            }
            moved
        };
        assert!(
            take(None),
            "a take's snapshot straight after that server's truncation is the \
             restatement's, and it moves the prefix"
        );
        for between in [
            TraceEvent::RaftRefused {
                server: 1,
                reason: "lost state".to_owned(),
            },
            append(1, 2),
            compacted(1, 1),
        ] {
            assert!(
                !take(Some(between.clone())),
                "a record of server 1's closes the window, so what follows is a \
                 live take, not a re-statement: {between:?}"
            );
        }
    }

    /// D-029's revert floor, observed rather than inferred: a follower's
    /// compaction swallowed the configuration entry in force only when that entry
    /// sits *strictly inside* the step the prefix took.
    ///
    /// The shape rejected: asking whether the server's last configuration index is
    /// at or below `through`, which holds for every compaction by construction and
    /// so counts the total under another name. It reads the trace below as 2 of 2;
    /// the truth is 1 of 2.
    #[test]
    fn a_swallowed_configuration_is_the_one_inside_the_step() {
        let mut records = vec![of(0, 1, following(1)), of(1, 1, config(1, 5))];
        for index in 1..=12 {
            records.push(of(1 + index, 1, append(1, index)));
        }
        records.push(of(20, 1, compacted(1, 8)));
        records.push(of(21, 1, compacted(1, 12)));
        assert_eq!(
            follower_compactions(&records),
            (2, 1),
            "two compactions by a replica that is not leading; the configuration at \
             5 is inside the first step and behind the second"
        );

        // Index 0 is the initial configuration, which is no entry: it can be
        // swallowed by nothing.
        let initial = vec![
            of(0, 2, following(2)),
            of(1, 2, config(2, 0)),
            of(2, 2, append(2, 1)),
            of(3, 2, compacted(2, 1)),
        ];
        assert_eq!(
            follower_compactions(&initial),
            (1, 0),
            "the initial configuration is no log entry"
        );

        // A leader's compaction is not a follower's.
        let leading = vec![
            of(
                0,
                3,
                TraceEvent::RaftLeader {
                    server: 3,
                    range: SINGLE_GROUP,
                    term: 1,
                    last_index: 0,
                },
            ),
            of(1, 3, config(3, 5)),
            of(2, 3, append(3, 8)),
            of(3, 3, compacted(3, 8)),
        ];
        assert_eq!(follower_compactions(&leading), (0, 0));
    }
}

/// [`right_half_late`]'s reading on waits written by hand: the measurement the sweeps print
/// against the installed voter's candidate bound, which no test asserts (PROPOSED D-141).
// PROPOSED(D-141)
#[cfg(test)]
mod right_half_arrival {
    use ananke_shard::invariants::{InstalledVoter, WaitEnded};

    use super::*;

    fn at(n: u64) -> Instant {
        Instant::from_nanos(n * 1_000_000)
    }

    fn waited(since: u64, ended: Option<(u64, WaitEnded)>) -> InstalledVoter {
        InstalledVoter {
            node: 2,
            parent: 4,
            index: 165,
            right: 14,
            installed_at: 165,
            since: at(since),
            ended: ended.map(|(ms, how)| (at(ms), how)),
        }
    }

    /// A right half created within the bound, restated within it, a refusal within it, and
    /// a run that ends before the bound runs out are no violation; a creation, a
    /// restatement or a refusal after it, and a run that ends past it with the voter still
    /// waiting, are, each in its own words; the first late voter is the one named.
    #[test]
    fn an_installed_voter_is_late_only_past_the_bound() {
        let bound = Duration::from_millis(1_000);
        let late =
            |voters: &[InstalledVoter], ended: u64| right_half_late(voters, at(ended), bound);
        assert_eq!(
            late(&[waited(100, Some((1_100, WaitEnded::Created)))], 5_000),
            None
        );
        assert_eq!(
            late(&[waited(100, Some((1_100, WaitEnded::Restated)))], 5_000),
            None
        );
        assert_eq!(
            late(&[waited(100, Some((1_100, WaitEnded::Refused)))], 5_000),
            None
        );
        // PROPOSED(D-141), round 3: a restatement holding R past the bound is late too.
        let restated = late(&[waited(100, Some((1_101, WaitEnded::Restated)))], 5_000)
            .expect("restated after the bound");
        assert!(
            restated.contains("its restatement at") && restated.contains("held it"),
            "{restated}"
        );
        assert_eq!(late(&[waited(100, None)], 1_100), None);
        let created = late(&[waited(100, Some((1_101, WaitEnded::Created)))], 5_000)
            .expect("created after the bound");
        assert!(
            created.starts_with("right half's arrival: node 2"),
            "{created}"
        );
        assert!(
            created.contains("right half 14") && created.contains("it was created at"),
            "{created}"
        );
        let refused = late(&[waited(100, Some((1_101, WaitEnded::Refused)))], 5_000)
            .expect("refused after the bound");
        assert!(refused.contains("its store was refused at"), "{refused}");
        let open = late(&[waited(100, None)], 1_101).expect("still waiting past the bound");
        assert!(open.contains("none was when the run ended"), "{open}");
        let mut second = waited(0, None);
        second.node = 3;
        let first = late(
            &[waited(100, Some((200, WaitEnded::Created))), second],
            5_000,
        )
        .expect("the second is late");
        assert!(first.starts_with("right half's arrival: node 3"), "{first}");
    }
}

/// A run that passed, with one more thing wrong at its end: check 16's clause for a run's
/// end (D-192), which every check of a whole run must ask and a
/// [`ananke_shard::invariants::Checker::verdict`] does not, and check 15, which the checks of
/// the runs that move or place replicas must ask.
// D-168
#[cfg(test)]
pub(crate) mod run_end {
    use ananke_env::{MetaDescriptor, RangeCause};

    use super::*;

    /// The clause's words.
    pub(crate) const STILL_WAITS: &str =
        "which no apply traced by the run's end; only a statement held it";

    /// `records` with a descriptor left waiting at their end. A node that never held the
    /// first range installs it one generation past the run's last, and meta applies that
    /// descriptor. No apply traces the generation, so nothing but a statement holds it.
    pub(crate) fn left_waiting(records: &[TraceRecord]) -> Vec<TraceRecord> {
        let range = ananke_shard::system::FIRST_USER_RANGE;
        let checker = ananke_shard::invariants::folded(records);
        let last = checker
            .descriptors()
            .at(range, u64::MAX)
            .expect("the range has a descriptor");
        let generation = last.generation + 1;
        let index = records
            .iter()
            .filter_map(|record| match record.event {
                TraceEvent::MetaApplied { index, .. } => Some(index),
                _ => None,
            })
            .max()
            .expect("the bootstrap's meta apply");
        let at = records.last().expect("a run").at;
        let of = |node: u32, event: TraceEvent| TraceRecord {
            at,
            decided: at,
            node: Some(NodeId::new(node)),
            event,
        };
        let mut waiting = records.to_vec();
        waiting.push(of(
            9,
            TraceEvent::RangeCreated {
                range,
                cause: RangeCause::Snapshot,
                parent: None,
                start: last.start.clone(),
                end: last.end.clone(),
                generation,
                voters: last.voters.clone(),
                floor_index: u64::MAX - 1,
                floor_term: 1,
                incarnation: u64::MAX,
            },
        ));
        waiting.push(of(
            1,
            TraceEvent::MetaApplied {
                index: index + 1,
                descriptors: vec![MetaDescriptor {
                    range,
                    start: last.start.clone(),
                    end: last.end.clone(),
                    generation,
                    voters: last.voters.clone(),
                    won: vec![(last.start.clone(), last.end.clone())],
                }],
            },
        ));
        waiting
    }

    /// `records` with a configuration of two voters in force at their end, on the last leader
    /// of the first range. Only check 15 judges the size of a configuration.
    pub(crate) fn two_voters_in_force(records: &[TraceRecord]) -> Vec<TraceRecord> {
        let range = ananke_shard::system::FIRST_USER_RANGE;
        let last = records.last().expect("a run");
        let (node, server) = records
            .iter()
            .rev()
            .find_map(|record| match record.event {
                TraceEvent::RaftLeader {
                    range: led, server, ..
                } if led == range => Some((record.node, server)),
                _ => None,
            })
            .expect("the range has a leader");
        let short = TraceRecord {
            at: last.at,
            decided: last.at,
            node,
            event: TraceEvent::RaftConfig {
                server,
                range,
                index: u64::MAX,
                old: vec![1, 2],
                new: Vec::new(),
                joint: false,
                learners: Vec::new(),
            },
        };
        [records, &[short]].concat()
    }

    /// The node sweep's check and the sharded sweep's both ask the clause: each passes its
    /// own run, and fails it with a descriptor left waiting, in the clause's words. The
    /// sharded sweep's asks check 15 too, and fails its run with two voters in force.
    #[test]
    fn both_checks_of_a_report_ask_the_clause_for_a_runs_end() {
        let mut node = run_on_the_node(
            0,
            Variants::default(),
            NodeVariants::correct(),
            RangeVariants::correct(),
        );
        // Without moves: seed 0 is a single seed here, and its run is the one it was written on.
        let mut sharded = crate::shard::run_without_moves(
            0,
            Variants::default(),
            NodeVariants::correct(),
            RangeVariants::correct(),
        );
        assert_eq!(node.check(), Ok(()));
        assert_eq!(sharded.check(), Ok(()));
        let records = sharded.checked.records.clone();
        node.records = left_waiting(&node.records);
        sharded.checked.records = left_waiting(&records);
        for why in [node.check(), sharded.check()] {
            let why = why.expect_err("a descriptor still waits");
            assert!(
                why.starts_with("seed 0: ") && why.contains(STILL_WAITS),
                "{why}"
            );
        }
        sharded.checked.records = two_voters_in_force(&records);
        let why = sharded.check().expect_err("two voters are too few");
        assert!(why.starts_with("seed 0: replication factor: "), "{why}");
    }
}

#[cfg(test)]
mod refusers {
    //! D-195's client rules on hand-made state: where an operation goes after a node
    //! with no replica refuses it (K4), and what counts as such a refusal (K2).

    use super::*;

    fn descriptor(range: u64, voters: &[u64]) -> RangeDescriptor {
        RangeDescriptor {
            range: RangeId(range),
            start: user_key(b"k0"),
            end: user_key(b"k9"),
            generation: 2,
            voters: voters.iter().map(|v| ServerId(*v)).collect(),
            state: RangeState::Live,
        }
    }

    /// The next target skips every refuser of the range, takes the cached voters before
    /// the other servers, each from the one after the current target, and is `None` once
    /// every server has refused; a refusal of another range bars nothing here.
    #[test]
    fn the_next_target_is_a_voter_not_yet_refused_and_none_once_all_have() {
        let cache = Cache::seeded(&[descriptor(4, &[1, 2, 3])]);
        let mut refusers = Refusers::default();
        assert!(!refusers.met());
        refusers.refused.insert((4, 4));
        assert!(refusers.met());
        assert_eq!(refusers.next(&cache, 4, 5, 4), Some(1));
        refusers.refused.insert((1, 4));
        assert_eq!(refusers.next(&cache, 4, 5, 1), Some(2));
        refusers.refused.insert((2, 9));
        assert_eq!(refusers.next(&cache, 4, 5, 1), Some(2));
        refusers.refused.insert((2, 4));
        refusers.refused.insert((3, 4));
        assert_eq!(refusers.next(&cache, 4, 5, 3), Some(5));
        refusers.refused.insert((5, 4));
        assert_eq!(refusers.next(&cache, 4, 5, 5), None);
        // A range the cache does not hold: every server in turn after the target.
        let empty = Refusers::default();
        assert_eq!(empty.next(&Cache::new(), 7, 3, 2), Some(3));
        assert_eq!(empty.next(&Cache::new(), 7, 3, 3), Some(1));
    }

    /// A `RangeMismatch` that carries the send's range is a replica's; one that does not,
    /// empty or naming others, is a node's with no replica; nothing else is a refusal.
    #[test]
    fn a_refusal_from_a_node_with_no_replica_carries_no_descriptor_of_the_range() {
        let carrying = |ranges: &[u64]| Reply::RangeMismatch {
            descriptors: ranges
                .iter()
                .map(|range| descriptor(*range, &[1, 2, 3]).encode())
                .collect(),
        };
        assert!(unheld_refusal(&carrying(&[]), 4));
        assert!(unheld_refusal(&carrying(&[5]), 4));
        assert!(!unheld_refusal(&carrying(&[4, 5]), 4));
        assert!(!unheld_refusal(&carrying(&[5, 4]), 4));
        assert!(!unheld_refusal(&Reply::NotLeader { leader: None }, 4));
        assert!(!unheld_refusal(&Reply::Outcome(Outcome::Done), 4));
    }

    /// K4: a `NotLeader` hint naming a server that refused the range with no replica is
    /// followed the first time in the operation and never again, whichever refuser it names
    /// then; a hint naming any other server, or the refuser for another range, is always
    /// followed.
    #[test]
    fn a_hint_naming_a_refuser_is_followed_once() {
        let mut refusers = Refusers::default();
        assert!(refusers.follows(4, 2), "no refuser yet");
        refusers.refused.insert((4, 2));
        assert!(refusers.follows(1, 2), "not a refuser of the range");
        assert!(refusers.follows(4, 3), "a refuser of another range only");
        assert!(refusers.follows(4, 2), "the refuser, the first time");
        assert!(!refusers.follows(4, 2), "the refuser, the second time");
        assert!(!refusers.follows(4, 2), "and every time after");
        assert!(
            refusers.follows(1, 2),
            "a server that did not refuse, still"
        );
        refusers.refused.insert((1, 2));
        assert!(
            !refusers.follows(1, 2),
            "another refuser: the operation has followed its one hint"
        );
        refusers.refused.insert((4, 3));
        assert!(
            !refusers.follows(4, 3),
            "the refuser of another range: the operation has followed its one hint"
        );
    }

    /// K3's question, asked at a refusal from a node with no replica: whether such a node
    /// refused every send of the number so far. A send answered otherwise, or not at all, is
    /// enough to end the write's sends, and each new number starts the count again.
    #[test]
    fn a_number_is_clean_only_while_every_send_of_it_was_refused_with_no_replica() {
        let mut refusers = Refusers::default();
        refusers.sending(0, 1);
        refusers.refused_unheld();
        assert!(
            refusers.every_send_refused(),
            "one send, refused with no replica"
        );
        refusers.sending(0, 1);
        assert!(
            !refusers.every_send_refused(),
            "a second send, not yet refused"
        );
        refusers.refused_unheld();
        assert!(
            refusers.every_send_refused(),
            "both refused with no replica"
        );
        refusers.sending(0, 1);
        refusers.sending(0, 1);
        refusers.refused_unheld();
        assert!(
            !refusers.every_send_refused(),
            "one of the two later sends was answered otherwise"
        );
        refusers.sending(1, 1);
        refusers.refused_unheld();
        assert!(
            refusers.every_send_refused(),
            "a fresh number counts afresh"
        );
        let mut held = Refusers::default();
        held.sending(5, 1);
        held.sending(5, 1);
        held.refused_unheld();
        assert!(
            !held.every_send_refused(),
            "a NotLeader, then a refusal with no replica: a replica has the first"
        );
    }

    /// K1, as amended: an `Outcome` counts from any server; a refusal or a `NotLeader`
    /// from another server than the target, or for another range, counts only until the
    /// operation's first refusal from a node with no replica and is never such a refusal
    /// itself; the client as built counts every reply.
    #[test]
    fn an_outcome_counts_from_any_server_and_a_refusal_only_from_the_target() {
        let done = Reply::Outcome(Outcome::Done);
        let redirect = Reply::NotLeader { leader: None };
        let unheld = Reply::RangeMismatch {
            descriptors: Vec::new(),
        };
        let replica = Reply::RangeMismatch {
            descriptors: vec![descriptor(4, &[1, 2, 3]).encode()],
        };
        for met in [false, true] {
            assert!(
                counts_as_found(&done, false, met, 4, false),
                "an outcome, met {met}"
            );
            assert!(counts_as_found(&redirect, true, met, 4, false));
            assert!(counts_as_found(&unheld, true, met, 4, false));
            assert!(counts_as_found(&replica, true, met, 4, false));
        }
        assert!(counts_as_found(&redirect, false, false, 4, false));
        assert!(counts_as_found(&replica, false, false, 4, false));
        assert!(!counts_as_found(&unheld, false, false, 4, false));
        assert!(!counts_as_found(&redirect, false, true, 4, false));
        assert!(!counts_as_found(&replica, false, true, 4, false));
        assert!(!counts_as_found(&unheld, false, true, 4, false));
        assert!(counts_as_found(&unheld, false, true, 4, true), "as built");
        assert!(counts_as_found(&redirect, false, true, 4, true), "as built");
    }

    /// A record of `event`; the trace checks read the records' order alone.
    fn made(event: TraceEvent) -> TraceRecord {
        TraceRecord {
            at: Instant::ZERO,
            decided: Instant::ZERO,
            node: None,
            event,
        }
    }

    /// Client 7's invocation of operation `seq`, a put or a get.
    fn invoke(seq: u64, write: bool) -> TraceRecord {
        let key = Bytes::from_static(b"k0");
        made(TraceEvent::ClientInvoke {
            client: 7,
            seq,
            op: if write {
                ClientOp::Put {
                    key,
                    value: Bytes::from_static(b"v"),
                }
            } else {
                ClientOp::Get { key }
            },
        })
    }

    /// Client 7's send of operation `invoked` to server `to` for `range`, under `seq`.
    fn send(seq: u64, to: u64, range: u64, invoked: u64) -> TraceRecord {
        made(TraceEvent::ClientSend {
            client: 7,
            seq,
            range,
            generation: 1,
            to,
            invoked,
        })
    }

    /// The refusal client 7 counted under `seq`, carrying the descriptors of `ranges`.
    fn refused(seq: u64, ranges: &[u64]) -> TraceRecord {
        made(TraceEvent::ClientMismatch {
            client: 7,
            seq,
            descriptors: ranges
                .iter()
                .map(|range| (*range, 2, Bytes::new(), Bytes::new()))
                .collect(),
        })
    }

    /// The K3 read off the trace, its first clause: from the first refusal from a node with
    /// no replica a write's client counted, every later send of it keeps the number and the
    /// range; a replica's refusal holds it to nothing, and neither does a get's.
    #[test]
    fn the_trace_holds_a_write_to_its_number_and_range_from_the_refusal_on() {
        let kept = [
            invoke(0, true),
            send(0, 4, 2, 0),
            refused(0, &[]),
            send(0, 1, 2, 0),
            send(0, 3, 2, 0),
        ];
        assert_eq!(writes_keep_their_seq(&kept), Ok(()));
        let fresh = [
            invoke(0, true),
            send(0, 4, 2, 0),
            refused(0, &[5]),
            send(1, 1, 2, 0),
        ];
        assert!(writes_keep_their_seq(&fresh).is_err(), "a fresh number");
        let moved = [
            invoke(0, true),
            send(0, 4, 2, 0),
            refused(0, &[5]),
            send(0, 1, 5, 0),
        ];
        assert!(writes_keep_their_seq(&moved).is_err(), "another range");
        let replica = [
            invoke(0, true),
            send(0, 1, 2, 0),
            refused(0, &[2, 5]),
            send(1, 1, 5, 0),
        ];
        assert_eq!(
            writes_keep_their_seq(&replica),
            Ok(()),
            "a replica's refusal moves the write on"
        );
        let get = [
            invoke(0, false),
            send(0, 4, 2, 0),
            refused(0, &[]),
            send(1, 1, 2, 0),
        ];
        assert_eq!(writes_keep_their_seq(&get), Ok(()), "a get moves on");
        let later = [
            invoke(0, true),
            send(0, 1, 2, 0),
            refused(0, &[2]),
            send(1, 4, 2, 0),
            refused(1, &[]),
            send(1, 3, 2, 0),
            send(2, 1, 2, 0),
        ];
        assert!(
            writes_keep_their_seq(&later).is_err(),
            "held from the refusal with no replica, under the number it refused"
        );
    }

    /// The K3 read off the trace, its second clause: at a refusal from a node with no replica
    /// a write goes on only if such a node refused every send of its number so far.
    /// Otherwise no send of it follows, as none does once a replica refuses it after such a
    /// node had. A `NotLeader`, which leaves no record of the client's, ends nothing by
    /// itself: the write sends on after one, as T7's does, until the next refusal.
    #[test]
    fn the_trace_ends_a_writes_sends_at_a_refusal_that_not_every_send_of_its_number_met() {
        let ends = |records: &[TraceRecord]| {
            writes_keep_their_seq(records)
                .expect_err("a send after the write's sends ended")
                .contains("sends nothing more")
        };
        // Two servers with no replica refuse it, then a follower and the leader take it.
        let clean = [
            invoke(0, true),
            send(0, 4, 2, 0),
            refused(0, &[]),
            send(0, 3, 2, 0),
            refused(0, &[5]),
            send(0, 1, 2, 0),
            send(0, 2, 2, 0),
        ];
        assert_eq!(writes_keep_their_seq(&clean), Ok(()));
        // Server 3 answers `NotLeader`, then server 4 refuses it with no replica: T6.
        let mut held = vec![
            invoke(0, true),
            send(0, 3, 2, 0),
            send(0, 4, 2, 0),
            refused(0, &[]),
        ];
        assert_eq!(
            writes_keep_their_seq(&held),
            Ok(()),
            "it sends nothing more"
        );
        held.push(send(0, 1, 2, 0));
        assert!(ends(&held), "a send after the refusal, as K3 first ruled");
        // Refused, a follower's `NotLeader`, and refused again by another such node.
        let again = [
            invoke(0, true),
            send(0, 4, 2, 0),
            refused(0, &[]),
            send(0, 1, 2, 0),
            send(0, 5, 2, 0),
            refused(0, &[]),
            send(0, 2, 2, 0),
        ];
        assert!(ends(&again), "the second refusal finds a send answered");
        // Refused with no replica, then by a replica: the key has moved.
        let replica = [
            invoke(0, true),
            send(0, 4, 2, 0),
            refused(0, &[]),
            send(0, 1, 2, 0),
            refused(0, &[2, 5]),
            send(0, 2, 2, 0),
        ];
        assert!(ends(&replica), "a send after the replica's refusal");
        // The client's next operation is another one, under a number of its own.
        held.pop();
        held.extend([invoke(1, true), send(1, 1, 2, 1)]);
        assert_eq!(writes_keep_their_seq(&held), Ok(()), "the next operation");
    }

    /// The K4 read off the trace: a second send of an operation to servers that had refused
    /// it the range with no replica is an error, and the first is counted; a send there for
    /// another range is no return, and each operation counts its own.
    #[test]
    fn the_trace_counts_one_send_back_to_a_refuser_and_refuses_a_second() {
        let once = vec![
            invoke(0, false),
            send(0, 4, 2, 0),
            refused(0, &[]),
            send(1, 1, 2, 0),
            send(1, 4, 2, 0),
            refused(1, &[]),
            send(2, 1, 2, 0),
            send(2, 4, 3, 0),
        ];
        assert_eq!(sends_back_to_a_refuser(&once), Ok(1));
        let mut twice = once.clone();
        twice.push(send(3, 4, 2, 0));
        assert!(sends_back_to_a_refuser(&twice).is_err());
        let mut next = once;
        next.extend([
            invoke(3, false),
            send(3, 4, 2, 3),
            refused(3, &[]),
            send(4, 4, 2, 3),
        ]);
        assert_eq!(sends_back_to_a_refuser(&next), Ok(2), "an operation each");
        let replica = [
            invoke(0, false),
            send(0, 1, 2, 0),
            refused(0, &[2]),
            send(1, 1, 2, 0),
        ];
        assert_eq!(
            sends_back_to_a_refuser(&replica),
            Ok(0),
            "a replica's refusal bars nothing"
        );
    }

    /// The range the scripted servers are asked for, and what the scripted client writes and
    /// reads in it.
    const ASKED: u64 = 4;
    const KEY: &[u8] = b"k1";

    /// What scripted server `server` answers the `nth` request it takes, counted from 0:
    /// each reply with how many milliseconds after the request's arrival it is sent. None is
    /// silence.
    type Answers = fn(server: u64, nth: usize) -> Vec<(u64, Reply)>;

    /// A refusal from a node with no replica, which holds nothing over the key.
    fn no_replica() -> Reply {
        Reply::RangeMismatch {
            descriptors: Vec::new(),
        }
    }

    /// One scripted server: it answers what it is told to, late answers among them, and
    /// holds nothing.
    async fn scripted_server<E: Environment>(env: E, id: u64, answers: Answers) {
        let sock = Arc::new(env.net().bind(server_addr(id)).await.expect("bound"));
        let mut taken = 0;
        while let Ok((from, bytes)) = sock.recv().await {
            let asked = RangedRequest::decode(bytes).expect("a ranged request");
            for (after, reply) in answers(id, taken) {
                let answer = RangedResponse {
                    range: asked.range,
                    response: Response {
                        client: asked.request.client,
                        seq: asked.request.seq,
                        reply,
                    },
                };
                let (inner, sock) = (env.clone(), sock.clone());
                env.spawn("scripted-answer", async move {
                    inner.clock().sleep(Duration::from_millis(after)).await;
                    let _ = sock.send(from, answer.encode()).await;
                });
            }
            taken += 1;
        }
    }

    /// Four scripted servers on a network that loses nothing and takes a millisecond a
    /// message, every clock exact, and a node beside them for whoever asks. `seed` is what the
    /// client's draws come from.
    fn scripted(seed: u64, answers: Answers) -> (Sim, NodeId) {
        let mut sim = Sim::new(SimConfig::new(seed));
        for id in 1..=4 {
            let node = sim.add_node_with_clock(0, 0);
            let env = sim.env(node);
            env.clone()
                .spawn("scripted-server", scripted_server(env, id, answers));
        }
        let asker = sim.add_node_with_clock(0, 0);
        (sim, asker)
    }

    /// The sweeps' client on `script`, its cache holding the range with voters 1 to 3 and
    /// `hint` as its leader, against servers that answer by `answers`: the run's records and
    /// the client's counts.
    fn client_against(
        answers: Answers,
        hint: Option<u64>,
        script: Script,
    ) -> (Vec<TraceRecord>, ClientStats) {
        client_from(7, holding_the_range(hint), answers, script)
    }

    /// A cache that holds the range with voters 1 to 3, and `hint` as its leader.
    fn holding_the_range(hint: Option<u64>) -> Cache {
        let mut cache = Cache::seeded(&[descriptor(ASKED, &[1, 2, 3])]);
        if let Some(leader) = hint {
            cache.set_hint(RangeId(ASKED), ServerId(leader));
        }
        cache
    }

    /// [`client_against`], with its draws from `seed` and `cache` as its first cache.
    fn client_from(
        seed: u64,
        cache: Cache,
        answers: Answers,
        script: Script,
    ) -> (Vec<TraceRecord>, ClientStats) {
        let (mut sim, at) = scripted(seed, answers);
        let stats = SharedStats::default();
        let env = sim.env(at);
        env.clone().spawn(
            "client",
            client_with(
                Cluster::Node,
                env,
                (1, 4),
                stats.clone(),
                RangeVariants::correct(),
                ClientKeys {
                    count: 1,
                    name: |_| Bytes::from_static(KEY),
                    fallback: node_range_of_key,
                },
                cache,
                Some(script),
            ),
        );
        sim.run_for(Duration::from_secs(1));
        let counted = stats.lock().unwrap().clone();
        (sim.trace(), counted)
    }

    /// The scripted client's put, first sent to `first`.
    fn put_first_to(first: u64) -> Scripted {
        Scripted {
            op: ClientOp::Put {
                key: Bytes::from_static(KEY),
                value: Bytes::from_static(b"v"),
            },
            first: Some(first),
        }
    }

    /// The scripted client's get.
    fn get() -> ClientOp {
        ClientOp::Get {
            key: Bytes::from_static(KEY),
        }
    }

    /// The range that holds the key once the asked one has split there, in the tests where a
    /// refusal says so.
    const MOVED_TO: u64 = 9;

    /// The descriptors that split made, at a generation above the client's: what is left of
    /// the asked range, without the key, and [`MOVED_TO`], with it.
    fn split_at_the_key() -> (Bytes, Bytes) {
        let left = RangeDescriptor {
            generation: 3,
            end: user_key(KEY),
            ..descriptor(ASKED, &[1, 2, 3])
        };
        let right = RangeDescriptor {
            generation: 3,
            start: user_key(KEY),
            ..descriptor(MOVED_TO, &[1, 2, 3])
        };
        (left.encode(), right.encode())
    }

    /// Every send of `records` in order: its number counted from the first send's, its range
    /// and its server.
    fn sends(records: &[TraceRecord]) -> Vec<(u64, u64, u64)> {
        let sent: Vec<(u64, u64, u64)> = records
            .iter()
            .filter_map(|record| match record.event {
                TraceEvent::ClientSend { seq, range, to, .. } => Some((seq, range, to)),
                _ => None,
            })
            .collect();
        sent.iter()
            .map(|(seq, range, to)| (seq - sent[0].0, *range, *to))
            .collect()
    }

    /// When each operation of `records` was invoked, and the servers it was sent to in order.
    fn operations(records: &[TraceRecord]) -> Vec<(Instant, Vec<u64>)> {
        let mut found: Vec<((u64, u64), Instant, Vec<u64>)> = Vec::new();
        for record in records {
            match &record.event {
                TraceEvent::ClientInvoke { client, seq, .. } => {
                    found.push(((*client, *seq), record.at, Vec::new()));
                }
                TraceEvent::ClientSend {
                    client,
                    to,
                    invoked,
                    ..
                } => {
                    let (.., sends) = found
                        .iter_mut()
                        .find(|(operation, ..)| *operation == (*client, *invoked))
                        .expect("a send of an operation invoked before it");
                    sends.push(*to);
                }
                _ => {}
            }
        }
        found
            .into_iter()
            .map(|(_, at, sends)| (at, sends))
            .collect()
    }

    /// What T6's servers answer a write inside its deadline: server 3 answers `NotLeader`
    /// with no leader, server 4 refuses it with no replica, and the network brings each
    /// answer a second time while the write waits.
    fn a_follower_then_no_replica(server: u64, nth: usize) -> Vec<(u64, Reply)> {
        match (server, nth) {
            (3, 0) => vec![
                (0, Reply::NotLeader { leader: None }),
                (30, Reply::NotLeader { leader: None }),
            ],
            (4, 0) => vec![(0, no_replica()), (4, no_replica())],
            _ => vec![(0, Reply::Outcome(Outcome::Value(None)))],
        }
    }

    /// The same, and server 3 comes to lead and proposes the network's copy of the write,
    /// so its outcome reaches the client before the deadline.
    fn a_follower_that_answers_in_the_wait(server: u64, nth: usize) -> Vec<(u64, Reply)> {
        let mut answers = a_follower_then_no_replica(server, nth);
        if (server, nth) == (3, 0) {
            answers.push((35, Reply::Outcome(Outcome::Done)));
        }
        answers
    }

    /// **K3's wait on its own** (SHARD.md §3; D-195, K1 and K3; the scope ruling's test of
    /// it): the write's `Outcome` ends it whichever server sent it, server 3's here, where the
    /// last send went to server 4. The refusal from server 4 itself, the `NotLeader` from
    /// server 3 and another number's `Outcome` from server 2 do not. Without the outcome the
    /// wait ends at the write's deadline and no sooner.
    #[test]
    fn a_wait_ends_at_the_writes_outcome_from_any_server_and_otherwise_at_its_deadline() {
        type Ended = Arc<Mutex<Option<(Result<Option<Outcome>, ()>, Duration)>>>;
        const WAITED_FOR: u64 = 5;
        let wait = |answers: Answers| {
            let (mut sim, at) = scripted(7, answers);
            let ended = Ended::default();
            let env = sim.env(at);
            let (inner, out) = (env.clone(), ended.clone());
            env.spawn("waiter", async move {
                let env = inner;
                let sock = env.net().bind(client_addr(1)).await.expect("bound");
                let process = 1 << 32;
                for (server, seq) in [(3, WAITED_FOR), (4, WAITED_FOR), (2, WAITED_FOR + 1)] {
                    let request = Request {
                        client: process,
                        seq,
                        command: to_command(&put_first_to(server).op),
                    };
                    sock.send(server_addr(server), Cluster::Node.encode(ASKED, 2, request))
                        .await
                        .expect("sent");
                }
                let begun = env.clock().now();
                let got = wait_out(
                    Cluster::Node,
                    &env,
                    &sock,
                    (process, WAITED_FOR),
                    (4, ASKED),
                    begun + WRITE_TIMEOUT,
                )
                .await;
                *out.lock().unwrap() = Some((got, env.clock().now().duration_since(begun)));
            });
            sim.run_for(Duration::from_secs(1));
            ended.lock().unwrap().take().expect("the wait ended")
        };
        let (got, took) = wait(a_follower_that_answers_in_the_wait);
        assert_eq!(got, Ok(Some(Outcome::Done)));
        assert!(
            took > Duration::from_millis(35) && took < WRITE_TIMEOUT,
            "server 3's outcome ends the wait as it arrives: {took:?}"
        );
        let (got, took) = wait(a_follower_then_no_replica);
        assert_eq!(got, Ok(None), "no outcome of the write's number arrived");
        assert_eq!(took, WRITE_TIMEOUT, "and the wait lasted to the deadline");
    }

    /// **The wait where the client uses it** (SHARD.md §3; D-195, K3): server 3 answers the put
    /// `NotLeader`, server 4 refuses it with no replica, and the client sends nothing more.
    /// - Server 3's outcome arrives while it waits: the put returns, counted a wait that an
    ///   outcome ended, and the leader hint is still the cache's. The wait's target was
    ///   server 4, which refused the range, so it is no hint, and the get goes to server 2.
    /// - The same where the hint names server 4 itself (K4): the refusal cleared it, so the get's
    ///   first server is drawn, and not every seed draws server 4.
    /// - Nothing arrives: the put is abandoned at its deadline and not before, so the client's
    ///   next operation starts one `OP_GAP` after it, and the wait counts as one that lasted.
    #[test]
    fn a_held_write_returns_on_an_outcome_from_another_server_and_is_abandoned_at_its_deadline() {
        let script = || vec![put_first_to(3), Scripted::op(get())];
        let (records, counted) =
            client_against(a_follower_that_answers_in_the_wait, Some(2), script());
        let ran = operations(&records);
        assert_eq!(ran.len(), 2, "the put and the get: {ran:?}");
        assert_eq!(ran[0].1, [3, 4], "the put sends nothing after the refusal");
        assert_eq!(
            ran[1].1,
            [2],
            "the get goes to the hint the put left, not to the server that refused it"
        );
        assert_eq!(
            (counted.returned_waiting, counted.waited_out),
            (1, 0),
            "one wait, ended by the outcome: {counted:?}"
        );
        assert_eq!((counted.completed, counted.abandoned), (2, 0));
        assert_eq!(writes_keep_their_seq(&records), Ok(()));

        let answers = a_follower_that_answers_in_the_wait;
        let drawn: Vec<u64> = (0..8)
            .map(|seed| client_from(seed, holding_the_range(Some(4)), answers, script()).0)
            .map(|records| operations(&records)[1].1[0])
            .collect();
        assert_ne!(
            drawn, [4; 8],
            "the get's first server on each seed, with the hint that named server 4 cleared"
        );

        let (records, counted) = client_against(a_follower_then_no_replica, Some(2), script());
        let ran = operations(&records);
        assert_eq!(ran.len(), 2, "the put and the get: {ran:?}");
        assert_eq!(ran[0].1, [3, 4], "the put sends nothing after the refusal");
        assert_eq!(
            ran[1].0.duration_since(ran[0].0),
            WRITE_TIMEOUT + OP_GAP,
            "the put waited to its deadline"
        );
        assert_eq!(
            (counted.returned_waiting, counted.waited_out),
            (0, 1),
            "one wait, which lasted: {counted:?}"
        );
        assert_eq!((counted.completed, counted.abandoned), (1, 1));
        assert_eq!(writes_keep_their_seq(&records), Ok(()));
    }

    /// **K3's one range, where the client uses it** (SHARD.md §3; D-195, K3): server 4 refuses
    /// the operation with no replica of the range it names, and carries the descriptor of the
    /// range the key has moved to.
    /// - A put's number stays on the range it was sent for, so the put is sent nowhere else. A
    ///   node with no replica refused its one send, so it is abandoned as pending with no wait.
    /// - A get goes on to the range its key moved to, under a fresh number.
    ///
    /// No sweep has met such a refusal of a write, so this is what fails if the client takes a
    /// write's number across ranges (#341).
    #[test]
    fn a_write_whose_key_moved_by_a_refusers_descriptor_is_sent_nowhere_else() {
        fn answers(server: u64, _: usize) -> Vec<(u64, Reply)> {
            let reply = match server {
                4 => Reply::RangeMismatch {
                    descriptors: vec![split_at_the_key().1],
                },
                _ => Reply::Outcome(Outcome::Value(None)),
            };
            vec![(0, reply)]
        }
        let (records, counted) = client_against(answers, None, vec![put_first_to(4)]);
        assert_eq!(
            sends(&records),
            [(0, ASKED, 4)],
            "the put is sent nowhere else"
        );
        assert_eq!(
            (counted.completed, counted.abandoned),
            (0, 1),
            "and is abandoned: {counted:?}"
        );
        assert_eq!(
            (counted.returned_waiting, counted.waited_out),
            (0, 0),
            "with no wait: {counted:?}"
        );
        assert_eq!(writes_keep_their_seq(&records), Ok(()));

        let first = vec![Scripted {
            op: get(),
            first: Some(4),
        }];
        let (records, counted) = client_against(answers, None, first);
        assert_eq!(
            sends(&records),
            [(0, ASKED, 4), (1, MOVED_TO, 1)],
            "the get follows its key"
        );
        assert_eq!((counted.completed, counted.abandoned), (1, 0));
    }

    /// **K4's one hint, where the client uses it** (SHARD.md §3; D-195, K4): server 4 refuses
    /// the get with no replica each time and server 1 names it as the leader each time. The
    /// client follows server 1's hint back to server 4 once. The second time it goes on to
    /// server 2 instead, which answers. No sweep has reached a second such hint, so this is
    /// what fails if the client stops asking.
    ///
    /// It is so where the range's own hint names server 1 too: after a hint that is not
    /// followed the next target is the next server, and not the range's hint, which would send
    /// the get to server 1 until its deadline. Each refusal from server 4 leaves the get on its
    /// range under a fresh number.
    #[test]
    fn a_get_follows_a_hint_back_to_a_refuser_once_and_then_goes_on() {
        fn answers(server: u64, _: usize) -> Vec<(u64, Reply)> {
            let reply = match server {
                4 => no_replica(),
                1 => Reply::NotLeader {
                    leader: Some(ServerId(4)),
                },
                _ => Reply::Outcome(Outcome::Value(None)),
            };
            vec![(0, reply)]
        }
        for hint in [None, Some(1)] {
            let (records, counted) = client_against(
                answers,
                hint,
                vec![Scripted {
                    op: get(),
                    first: Some(4),
                }],
            );
            let ran = operations(&records);
            assert_eq!(ran.len(), 1, "hint {hint:?}, one get: {ran:?}");
            assert_eq!(
                sends(&records),
                [
                    (0, ASKED, 4),
                    (1, ASKED, 1),
                    (1, ASKED, 4),
                    (2, ASKED, 1),
                    (2, ASKED, 2)
                ],
                "hint {hint:?}"
            );
            assert_eq!(sends_back_to_a_refuser(&records), Ok(1), "hint {hint:?}");
            assert_eq!(
                (counted.resent_to_refuser, counted.completed),
                (1, 1),
                "hint {hint:?}: one send back, and the get returned: {counted:?}"
            );
        }
    }

    /// **K4's one hint is the operation's, and not one for each refuser** (SHARD.md §3;
    /// D-195, K4): servers 4 and 1 refuse the get with no replica each time. Server 2 names
    /// server 4 as the leader the first time it is asked, and the client follows that hint
    /// back. The second time it names server 1, which no hint has named yet, and the client
    /// goes on to server 3 instead, which answers. No sweep has reached a second such hint, so
    /// this is what fails if each refuser is given one.
    #[test]
    fn a_second_hint_naming_another_refuser_is_not_followed() {
        fn answers(server: u64, nth: usize) -> Vec<(u64, Reply)> {
            let names = |leader| Reply::NotLeader {
                leader: Some(ServerId(leader)),
            };
            let reply = match (server, nth) {
                (4 | 1, _) => no_replica(),
                (2, 0) => names(4),
                (2, 1) => names(1),
                _ => Reply::Outcome(Outcome::Value(None)),
            };
            vec![(0, reply)]
        }
        let (records, counted) = client_against(
            answers,
            None,
            vec![Scripted {
                op: get(),
                first: Some(4),
            }],
        );
        let ran = operations(&records);
        assert_eq!(ran.len(), 1, "one get: {ran:?}");
        assert_eq!(ran[0].1, [4, 1, 2, 4, 2, 3]);
        assert_eq!(sends_back_to_a_refuser(&records), Ok(1));
        assert_eq!(
            (counted.resent_to_refuser, counted.completed),
            (1, 1),
            "one send back, and the get returned: {counted:?}"
        );
    }

    /// **The wait where the key has moved** (SHARD.md §3; D-195, K3): a replica answered a
    /// send of the put, whose late copy can still take effect, and the key has left the range
    /// the put names. The put sends nothing more, waits out its deadline and is abandoned.
    /// - Server 4 refuses it with no replica, and then server 1 refuses it as a replica, whose
    ///   own descriptor no longer holds the key.
    /// - Server 1 answers it `NotLeader`, and then server 4 refuses it with no replica and
    ///   carries the range the key moved to.
    ///
    /// The get after it starts only once the deadline has come, and goes to that range. With
    /// either wait left out the sweeps still pass, so this is what fails.
    #[test]
    fn a_write_a_replica_answered_waits_out_its_deadline_where_its_key_has_moved() {
        fn refused_by_a_replica_last(server: u64, nth: usize) -> Vec<(u64, Reply)> {
            let (left, right) = split_at_the_key();
            let reply = match (server, nth) {
                (4, 0) => no_replica(),
                (1, 0) => Reply::RangeMismatch {
                    descriptors: vec![left, right],
                },
                _ => Reply::Outcome(Outcome::Value(None)),
            };
            vec![(0, reply)]
        }
        fn refused_with_no_replica_last(server: u64, nth: usize) -> Vec<(u64, Reply)> {
            let reply = match (server, nth) {
                (1, 0) => Reply::NotLeader {
                    leader: Some(ServerId(4)),
                },
                (4, 0) => Reply::RangeMismatch {
                    descriptors: vec![split_at_the_key().1],
                },
                _ => Reply::Outcome(Outcome::Value(None)),
            };
            vec![(0, reply)]
        }
        let cases: [(Answers, [u64; 2]); 2] = [
            (refused_by_a_replica_last, [4, 1]),
            (refused_with_no_replica_last, [1, 4]),
        ];
        for (answers, [first, last]) in cases {
            let (records, counted) = client_against(
                answers,
                None,
                vec![put_first_to(first), Scripted::op(get())],
            );
            let sent = sends(&records);
            assert_eq!(
                sent[..2],
                [(0, ASKED, first), (0, ASKED, last)],
                "the put: {sent:?}"
            );
            let then: Vec<(u64, u64)> = sent[2..].iter().map(|send| (send.0, send.1)).collect();
            assert_eq!(
                then,
                [(1, MOVED_TO)],
                "the put sends nothing after server {last}'s refusal, and the get goes to the \
                 range the key moved to: {sent:?}"
            );
            let ran = operations(&records);
            assert_eq!(
                ran[1].0.duration_since(ran[0].0),
                WRITE_TIMEOUT + OP_GAP,
                "the put waited to its deadline after server {last}'s refusal"
            );
            assert_eq!(
                (counted.returned_waiting, counted.waited_out),
                (0, 1),
                "one wait, which lasted: {counted:?}"
            );
            assert_eq!((counted.completed, counted.abandoned), (1, 1));
            assert_eq!(writes_keep_their_seq(&records), Ok(()));
        }
    }

    /// **K4's deadline** (SHARD.md §3; D-195, K4): once a node with no replica has refused an
    /// operation, no send of it comes at or after its deadline, and no lookup outlives it. A
    /// `NotLeader` that names no leader has the client pause 20 ms before its next send, and
    /// here the pause ends past the deadline.
    /// - A put, which has 60 ms: server 4 refuses it, and server 1's `NotLeader` arrives at
    ///   49 ms.
    /// - A get, which has 250 ms: server 4 refuses it, each voter is silent for a try, and
    ///   server 3's `NotLeader` to its second try arrives at 234 ms.
    /// - A get that every server refuses with no replica looks the range up at once, and no
    ///   server answers the lookup, whose tries would run for 320 ms.
    /// - A get of a client that knows no range. Server 4 refuses it, and then server 1, a replica
    ///   that does not hold the key and names no range that does. The get looks the key up in the
    ///   same way, and no server answers.
    /// - The same put sent first to server 1, which no such node has refused, is sent on past
    ///   its deadline, as it was before D-195.
    ///
    /// Without this rule the sweeps still pass, so this is what fails.
    #[test]
    fn nothing_of_an_operation_a_node_with_no_replica_refused_goes_past_its_deadline() {
        fn late_not_leader_to_a_put(server: u64, nth: usize) -> Vec<(u64, Reply)> {
            match (server, nth) {
                (4, 0) => vec![(0, no_replica())],
                (1, 0) => vec![(45, Reply::NotLeader { leader: None })],
                _ => vec![(0, Reply::Outcome(Outcome::Value(None)))],
            }
        }
        fn late_not_leader_to_a_get(server: u64, nth: usize) -> Vec<(u64, Reply)> {
            match (server, nth) {
                (4, 0) => vec![(0, no_replica())],
                (3, 1) => vec![(30, Reply::NotLeader { leader: None })],
                _ => Vec::new(),
            }
        }
        fn no_replica_and_then_silence(_: u64, nth: usize) -> Vec<(u64, Reply)> {
            if nth == 0 {
                vec![(0, no_replica())]
            } else {
                Vec::new()
            }
        }
        // Silent to the client's first lookup too, two tries a server, after which the get goes
        // to the range the fixed map names.
        fn no_range_is_known(server: u64, nth: usize) -> Vec<(u64, Reply)> {
            let without_the_key = RangeDescriptor {
                end: user_key(KEY),
                ..descriptor(node_range_of_key(&Bytes::from_static(KEY)), &[1, 2, 3])
            };
            let reply = match (server, nth) {
                (4, 2) => no_replica(),
                (1, 2) => Reply::RangeMismatch {
                    descriptors: vec![without_the_key.encode()],
                },
                _ => return Vec::new(),
            };
            vec![(0, reply)]
        }
        // The servers `first` was sent to, each with how long after it was invoked, and how
        // long it took, which the next operation follows by an `OP_GAP`.
        let run = |answers: Answers, first: Scripted| {
            let (records, counted) =
                client_against(answers, None, vec![first, Scripted::op(get())]);
            let ran = operations(&records);
            let (invoked, next) = (ran[0].0, ran[1].0);
            let sent: Vec<(u64, Duration)> = records
                .iter()
                .filter(|record| record.at < next)
                .filter_map(|record| match record.event {
                    TraceEvent::ClientSend { to, .. } => {
                        Some((to, record.at.duration_since(invoked)))
                    }
                    _ => None,
                })
                .collect();
            (sent, next.duration_since(invoked) - OP_GAP, counted)
        };
        let get_first_to_4 = || Scripted {
            op: get(),
            first: Some(4),
        };
        let ms = Duration::from_millis;
        let cases: [(Answers, Scripted, Duration, &[u64], Duration); 3] = [
            (
                late_not_leader_to_a_put,
                put_first_to(4),
                WRITE_TIMEOUT,
                &[4, 1],
                ms(69),
            ),
            (
                late_not_leader_to_a_get,
                get_first_to_4(),
                OP_TIMEOUT,
                &[4, 1, 2, 3, 1, 2, 3],
                ms(254),
            ),
            (
                no_replica_and_then_silence,
                get_first_to_4(),
                OP_TIMEOUT,
                &[4, 1, 2, 3],
                OP_TIMEOUT,
            ),
        ];
        for (answers, first, timeout, servers, ends) in cases {
            let (sent, took, counted) = run(answers, first);
            let to: Vec<u64> = sent.iter().map(|send| send.0).collect();
            assert_eq!(to, servers, "each send, and how long after: {sent:?}");
            assert!(
                sent.iter().all(|(_, after)| *after < timeout),
                "a send at or after the deadline of {timeout:?}: {sent:?}"
            );
            assert!(
                took >= ends && took < ends + ms(1),
                "the operation took {took:?}, where it ends at {ends:?}"
            );
            assert_eq!(
                (counted.returned_waiting, counted.waited_out),
                (0, 0),
                "with no wait: {counted:?}"
            );
        }
        // The next operation would look the key up again, so this get is alone, and the last try
        // of its lookup is read off the network.
        let (records, counted) =
            client_from(7, Cache::new(), no_range_is_known, vec![get_first_to_4()]);
        let ran = operations(&records);
        assert_eq!(ran[0].1, [4, 1], "the get, and no send after its lookup");
        assert_eq!(
            counted.lookups, 2,
            "one before the get and its own: {counted:?}"
        );
        let last = records
            .iter()
            .filter_map(|record| match record.event {
                TraceEvent::MessageSent { from, .. } if from == client_addr(1) => {
                    Some(record.at.duration_since(ran[0].0))
                }
                _ => None,
            })
            .max();
        assert!(
            last.is_some_and(|last| last > OP_TIMEOUT - TRY_TIMEOUT && last < OP_TIMEOUT),
            "the lookup's last try, after the get was invoked: {last:?}"
        );

        let (sent, ..) = run(late_not_leader_to_a_put, put_first_to(1));
        let to: Vec<u64> = sent.iter().map(|send| send.0).collect();
        assert_eq!(to, [1, 2], "with no such refusal the put is sent on");
        assert!(sent[1].1 > WRITE_TIMEOUT, "past its deadline: {sent:?}");
    }

    /// **K4's next target, where the client uses it** (SHARD.md §3; D-195, K4 and K5): server
    /// 4 refuses the get with no replica, and the next send goes to the range's hint, server 3,
    /// though server 1 is the first voter. Server 3 serves it, or it does not:
    /// - it answers `NotLeader` with no leader;
    /// - it answers nothing;
    /// - it refuses it as a replica whose descriptor no longer holds the key, and the get moves
    ///   to the range that does.
    ///
    /// The get then goes to server 1, the voter after server 3, and not to server 4, where the
    /// rotation a client uses before such a refusal would take it. Server 4's refusal carried
    /// nothing and evicts nothing, so no operation looks the range up.
    #[test]
    fn after_a_refusal_a_get_goes_to_the_hint_and_then_to_a_voter_past_the_refuser() {
        fn hint_serves(server: u64, _: usize) -> Vec<(u64, Reply)> {
            match server {
                4 => vec![(0, no_replica())],
                _ => vec![(0, Reply::Outcome(Outcome::Value(None)))],
            }
        }
        fn hint_does_not_lead(server: u64, nth: usize) -> Vec<(u64, Reply)> {
            match server {
                3 => vec![(0, Reply::NotLeader { leader: None })],
                _ => hint_serves(server, nth),
            }
        }
        fn hint_is_silent(server: u64, nth: usize) -> Vec<(u64, Reply)> {
            match server {
                3 => Vec::new(),
                _ => hint_serves(server, nth),
            }
        }
        fn hint_has_split(server: u64, nth: usize) -> Vec<(u64, Reply)> {
            let (left, right) = split_at_the_key();
            match server {
                3 => vec![(
                    0,
                    Reply::RangeMismatch {
                        descriptors: vec![left, right],
                    },
                )],
                _ => hint_serves(server, nth),
            }
        }
        let cases: [(Answers, &[u64]); 4] = [
            (hint_serves, &[4, 3]),
            (hint_does_not_lead, &[4, 3, 1]),
            (hint_is_silent, &[4, 3, 1]),
            (hint_has_split, &[4, 3, 1]),
        ];
        for (answers, servers) in cases {
            let first = Scripted {
                op: get(),
                first: Some(4),
            };
            let (records, counted) =
                client_against(answers, Some(3), vec![first, Scripted::op(get())]);
            let ran = operations(&records);
            assert_eq!(ran[0].1, servers, "the get that server 4 refused");
            assert_eq!(
                ran[1].1,
                servers[servers.len() - 1..],
                "the next goes to the server that served it"
            );
            assert_eq!((counted.completed, counted.lookups), (2, 0), "{counted:?}");
        }
    }
}

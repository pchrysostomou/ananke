//! `sim/shard.rs`, the sharded sweep (SHARD.md §10; §12, Stage C): the correct system
//! on five nodes, three of them the bootstrap nodes, with its ranges made by the splits
//! its driver draws.
//!
//! **The cluster.** Nodes 1 to 3 are the bootstrap nodes (SHARD.md §2; Q7, Q9, Q32):
//! each writes the initial state from configuration in one synced batch — ranges 0, 1
//! and 2, range 2 over the whole user keyspace the clients write, `[k, l)` — and every
//! range starts on those three. Nodes 4 and 5 join and hold nothing but what a move brings:
//! the range that it moved, and what a split cuts from that one while they are its voters. The
//! sweep asserts it on every seed ([`moves::placements`]). A node with no replica of a range
//! answers a request for it with a `RangeMismatch` that names nothing (§3), and a client that
//! tries one passes it over for the cached voters, then every other server (D-195).
//!
//! **The driver** (SHARD.md §10; Q18), on stream `shard`, draws its actions before the
//! run starts and resolves each against the trace when it fires, so the stream's
//! consumption never depends on what the run did (D-031). Each action is either:
//!
//! - a **split of a current span**: a user range whose latest descriptor holds at least
//!   [`MIN_KEYS`] of the clients' keys on each side of some key strictly inside it,
//!   split at one such key, asked of the range's leader by an admin that follows
//!   `NotLeader` round the bootstrap nodes. So a range splits again after it split, and
//!   a left half and a right half both split, which the node sweep's split arms never
//!   draw (D-104);
//! - a **leadership transfer** (`Command::Transfer`, thesis §3.10) of any range, the two
//!   system ranges included, to one of its other voters.
//!
//! **The moves** (SHARD.md §7; §12, Stage D), on stream `shard-moves`: one on every seed that
//! draws a shape, of one replica of a user range onto node 4 or 5 ([`moves`]). A pinned seed runs
//! the schedule on which it was found, without them ([`Schedule::without_moves`]).
//!
//! **The merges** (SHARD.md §6; §12, Stage E), on stream `shard-merges`: one on a part of the seeds that
//! draw a shape, of two neighbours that the run's splits made, each over by the last heal ([`merges`]).
//! Every seed that was pinned before them runs without them ([`Schedule::without_merges`]).
//!
//! **The workload's shapes** (SHARD.md §10, §12's Stage C; D-131), each aimed at the
//! window one of §10's variants breaks and each drawn from the seed, so a shape is a schedule
//! the sweep can take. Stream `shard-load` gives each of the driver's splits a [`Load`]: the
//! clients' traffic alone (§10's "any split with load"), a burst of right-half writes pending
//! on the parent's leader around the split, a burst of right-half gets waiting on that
//! leader's read-index round around it, or a client whose cache still names the parent reading
//! the right half through it while another client writes that key through the right half.
//! Stream `shard-restart` adds one [`Fault::SplitFromRestarted`]: a node that has taken an id
//! from its block is crashed and restarted, handed the lead of a range and asked to split it.
//! One seed in [`PLAIN_ONE_IN`] draws none of it ([`Schedule::plain`]), which is the schedule
//! the sweep was before them and the schedule most pinned seeds were found on.
//!
//! **`Fault::MetaReorder`** (SHARD.md §10; PROPOSED D-135), on stream `meta-reorder`, one on every
//! seed that draws a shape, in the first half of the faults: a range that can split twice, led off
//! the meta range's leader's node, is split with its leader's link to that node blocked one way;
//! its left half's lead goes to the third node, which splits it again over an open link, so the
//! first split's update, resent until acknowledged, reaches meta after the second's. That is the
//! order `MetaOverwritesByArrival` breaks on, which the correct meta range takes nothing from.
//!
//! **The clients**: [`CLIENTS`] of them over [`KEYS`] keys, `k00` to `k15`, so a range
//! keeps at least [`MIN_KEYS`] of them however the driver splits. They are the node
//! sweep's client (`raft::client_over`), routing by a cache merged from `RangeMismatch`
//! and lookups through ranges 0 and 1 (§3), and starting, by thirds, stale, knowing the
//! root alone, or knowing the bootstrap descriptor. Every one of them is stale after the
//! first split.
//!
//! **The faults** are Phase 2's (SPEC.md §3; RAFT.md §2): drops, duplicates and delays
//! on the network, every node's clock skewed and drifting — within the lease's bound on
//! half the seeds, one bootstrap node slow and the others fast on the rest, as the raft
//! sweep draws them — partitions of one node with a client beside it, the leader of a
//! drawn range cut off, one-way blocks, crashes and leader crashes, each healed before
//! the next; and the disk's bit rot and torn writes under crashes, with `fsync`
//! honoured. A rotted table refuses its node's whole engine and re-seeds every replica
//! on it (Q15, D-077), which the sweep counts by the loss that made it (#45). The
//! directed arms of the raft sweep — the lease trials, Figure 8, the crash storms —
//! are not drawn here: they are the node sweep's (`sim/raft.rs`, D-082), which re-asserts
//! Phase 2's variants on the node.
//!
//! **The checks** ([`Report::check`]): the raft sweep's, over this run's trace
//! (`raft::Report::over_a_run`) — checks 1 to 4 keyed by range; the range layer's folds,
//! checks 7 to 10 and 14 to 25, and the bound on a move — in one incremental checker that stops the run at its first
//! violation and again over the whole trace (D-046); linearizability of
//! every key across every split (§9), which with the drifting clocks is check 6, lease
//! safety under drift, as Phase 2 built it; pre-vote's property per (range, server);
//! and, on uniformly scheduled seeds, the timer check and the write bound, per key and
//! per range the run ended with (`raft::Report::liveness_by_final_range`), where a range
//! whose replicas on refused nodes leave it no majority is asked nothing (§8) — then this
//! sweep's own: the meta convergence bound (§8), less the right halves the owner's ruling of
//! 2026-11-09 excuses from it and from nothing else (#220), a replica quarantined under D-130
//! counting there as a voter that cannot vote by the owner's ruling of 2026-11-15 (D-142), the
//! shape (nodes 4 and 5 hold what moves brought; every bootstrap node created ranges 0, 1 and 2), and
//! D-092's per-seed assertion wherever a split was refused for want of a range id. Check 19,
//! the ranges tile the keyspace, is S7's and among the folds since the owner's ruling on
//! D-093, its instrument `SplitLeavesGap` (PROPOSED D-140).
// D-113: `sim/shard.rs`, Stage C's sharded sweep.
// D-239: and the moves of Stage D.

mod changing;
pub mod merges;
pub mod moves;
pub mod reached;
mod waiting;

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use ananke_env::sim::{Sim, SimConfig, TraceRecord};
use ananke_env::{
    ClientOp, Clock, Either, Environment, Instant, MismatchAt, Network, NodeId, RangeCause,
    RangeState, RecoveredAs, Socket, TraceEvent, race,
};
use ananke_raft::ServerId;
use ananke_raft::apply::{Command, Outcome, SplitRefusal, user_key};
use ananke_raft::client::{Reply, Request};
use ananke_raft::core::{RaftConfig, Variants};
use ananke_raft::invariants::{Checker, IncomingJudged};
use ananke_raft::store::KeyPrefix;
use ananke_shard::client::{Cache, RangedRequest, RangedResponse};
use ananke_shard::descriptor::{FIRST_GENERATION, RangeDescriptor};
use ananke_shard::invariants::MOVE_BOUND;
use ananke_shard::invariants::merge::merges as merges_of;
use ananke_shard::invariants::merge::proposals::proposals;
use ananke_shard::range::RangeId;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::{READS_OUTSTANDING, Range, ServerConfig};
use ananke_shard::variant::NodeVariants;
use ananke_storage::EngineConfig;
use bytes::Bytes;

use crate::lin::History;
use crate::merge::coordinated::WAIT;
use crate::raft::{
    self, ClientKeys, ClientStats, DRIFT_BOUND_PPM, LIVENESS_TIMEOUTS, SLICE, SharedStats, TICK,
    admin_addr, burst_addr, election_max, server_addr,
};
use crate::ranges::{DIR, FIRST_RANGE, ID_BLOCK, INBOX_BYTES, META_RANGE, REFILL_AT, ROOT_RANGE};

/// The nodes: three bootstrap nodes and two that join and hold what moves bring them
/// (SHARD.md §2, §10; Q39).
pub const NODES: u64 = 5;
/// The bootstrap nodes, `1..=BOOTSTRAP`: the voters of ranges 0 and 1, and range 2's first ones.
pub const BOOTSTRAP: u64 = 3;
/// The clients.
pub const CLIENTS: u64 = 4;
/// The keys the clients draw from, `k00` to `k15`.
pub const KEYS: u64 = 16;
/// The fewest of the clients' keys a split leaves on either side: several keys per
/// range however the driver splits (SHARD.md §9's "splits need several keys per range").
pub const MIN_KEYS: u64 = 2;
/// The first key of the user range the bootstrap writes, and the key past its last:
/// every key the clients write is `k` and two digits, so `[k, l)` holds them all.
pub const SPAN: (&str, &str) = ("k", "l");
/// The cores' snapshot threshold: the node sweep's (`raft::NODE_SNAPSHOT_THRESHOLD`), so
/// followers compact and a follower cut off long enough is fed a snapshot, a split half's
/// included.
pub const SNAPSHOT_THRESHOLD: u64 = raft::NODE_SNAPSHOT_THRESHOLD;
/// The node's cap on snapshot streams received at once (Q14, D-075): at or above the
/// most replicas a node holds here, the two system ranges and at most
/// `KEYS / MIN_KEYS` user ranges, so no stream waits by accident.
pub const SNAPSHOT_CAP: usize = (2 + KEYS / MIN_KEYS) as usize;
/// How likely a disk block is to rot: Phase 2's figure, the raft sweep's
/// (`raft::config`).
pub const BITROT: f64 = 0.02;
/// The driver's admins' client process id in requests, one sequence number per action.
const DRIVER: u64 = 96 << 32;
/// How long a split's admin waits for each answer before it tries the next node.
const SPLIT_WAIT: Duration = Duration::from_millis(600);
/// How long the split's admin waits before asking again after `NoRangeId`, and inside its window
/// after `configuration-changing` (D-092's A: the asker retries; D-237): the node sweep's
/// `SPLIT_RETRY`.
const SPLIT_RETRY: Duration = Duration::from_millis(150);
/// How long a transfer's admin waits for its answer.
const TRANSFER_WAIT: Duration = Duration::from_millis(300);
/// How long the run waits after the last fault for the driver's admins still asking.
const DRIVER_DRAIN: Duration = Duration::from_secs(5);
/// One seed in this many draws no shape at all and runs [`Schedule::plain`]: the sweep as it
/// was before the shapes, kept among the schedules it can take (PROPOSED D-131).
pub const PLAIN_ONE_IN: u64 = 8;
/// The process the shapes' own clients trace under, beside the sweep's clients: a split's
/// burst as `LOAD | j`, the stale-cache shape's writer as `LOAD | WRITER | j` and its reader as
/// `LOAD | READER | j`, where `j` is the action's number from 1 (D-131).
const LOAD: u64 = 95 << 32;
/// See [`LOAD`].
const WRITER: u64 = 1 << 16;
/// See [`LOAD`].
const READER: u64 = 2 << 16;
/// How long a shape's client waits for its answers past its last send.
const LOAD_WAIT: Duration = Duration::from_millis(400);
/// How long the stale-cache shape's clients wait for each answer.
const STALE_WAIT: Duration = Duration::from_millis(150);
/// The admin numbers a [`Fault::SplitFromRestarted`] takes: `RESTART_ADMIN + 2i` for its
/// transfer and one more for its split, past every action's number.
const RESTART_ADMIN: u64 = 100;
/// The admin number [`Load::StaleCache`]'s transfer takes, `STALE_ADMIN + j` for action `j`.
const STALE_ADMIN: u64 = 200;
/// What a split's asker adds to its request's number when it asks anew, past every admin
/// number (PROPOSED D-131).
const ASK_ANEW: u64 = 1 << 16;
/// How many times a split's asker asks before its first `NoRangeId`: round the bootstrap nodes
/// four times (D-131). From that refusal on it asks until its window closes, not by a count
/// ([`window_closes`]; D-143, amending D-131 after #259).
const ASKS: u64 = BOOTSTRAP * 4;
/// How long a split's asker waits for each answer once a `NoRangeId` has opened its window, before
/// it tries the next node and asks anew: [`SPLIT_RETRY`], where it waits [`SPLIT_WAIT`] before the
/// window opens, so that one lost answer costs it one short wait and cannot carry it over D-092's
/// bound. Also the one wait [`window_closes`] adds for the last ask's answer (D-143).
// PROPOSED(D-143): the ruling's "about `SPLIT_RETRY`" read as `SPLIT_RETRY` itself.
const RETRY_WAIT: Duration = SPLIT_RETRY;
/// The meta convergence bound (SHARD.md §8), in maximum election timeouts; measured on the
/// correct system before it is asserted (Q39; D-113 §6).
pub const META_CONVERGENCE_TIMEOUTS: u32 = 10;
/// [`Fault::MetaReorder`]'s hold (SHARD.md §10): how long the link from the first split's
/// leader's node to the meta range's leader's node stays blocked. Measured on the correct
/// system before it is asserted (Q39; PROPOSED D-135).
pub const META_REORDER_HOLD: Duration = Duration::from_millis(700);
/// The admin numbers a [`Fault::MetaReorder`] takes: `META_ADMIN + 3i` for its first split,
/// `+ 1` for its transfer and `+ 2` for its second split, `i` the fault's index (PROPOSED
/// D-135). Past the restart arm's and short of the stale-cache shape's.
const META_ADMIN: u64 = 150;

/// The meta convergence bound: how long past the last fault's heal (PROPOSED D-150), or past a
/// descriptor's first statement if that is later, meta may take to name a live range's descriptor.
#[must_use]
pub fn meta_convergence_bound() -> Duration {
    election_max() * META_CONVERGENCE_TIMEOUTS
}

/// One fault of the schedule. Every fault heals before the next starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// `node` and client `client` on one side, everyone else on the other.
    Isolate {
        /// The node cut off.
        node: u64,
        /// The client on its side (1-based).
        client: u64,
        /// For how long.
        for_: Duration,
    },
    /// The leader of the range the arm's pick names, cut off with client 1.
    IsolateLeader {
        /// For how long.
        for_: Duration,
    },
    /// One direction of one link between nodes blocked.
    OneWay {
        /// Messages from this node...
        from: u64,
        /// ...to this one are dropped.
        to: u64,
        /// For how long.
        for_: Duration,
    },
    /// A node crashes and restarts after `down`.
    Crash {
        /// Which.
        node: u64,
        /// How long it stays down.
        down: Duration,
    },
    /// The leader of the range the arm's pick names crashes, and restarts after `down`.
    CrashLeader {
        /// How long it stays down.
        down: Duration,
    },
    /// §10's shape for `IdBlockResumed` (SHARD.md §5, Q17; D-131): a node some split has
    /// taken an id from, picked among them when the arm fires, crashes and restarts after
    /// `down`. Then `transfer_after` later it is handed the lead of a user range that can still
    /// split, and `split_after` after that it is asked to split it. A correct node's new run
    /// waits for a block of its own (§5's second rule); the variant's resumes its record's and
    /// takes the same ids again. Where no split has taken an id yet the arm does nothing: no
    /// crash, no transfer and no split.
    // D-131: §12, Stage C's fourth shape.
    SplitFromRestarted {
        /// How long the node stays down.
        down: Duration,
        /// From the restart to the transfer.
        transfer_after: Duration,
        /// From the transfer to the split.
        split_after: Duration,
    },
    /// §10's `Fault::MetaReorder` (stream `meta-reorder`; SHARD.md §1, §10; PROPOSED D-135): a
    /// user range that can split twice, led on a node `a` other than the meta range's leader's
    /// node `m`, picked among them when the arm fires. The link from `a` to `m` is blocked one
    /// way for [`META_REORDER_HOLD`], and the range is asked to split at once, so `a`'s update
    /// of the first split cannot reach meta. `transfer_after` later the left half's lead is
    /// handed to the third node `c` (`TimeoutNow`, D-028), and `split_after` after that `c` is
    /// asked to split the left half again; its updates reach meta by an unblocked link. `a`
    /// resends the first update until it is acknowledged (§1), so it arrives after the second
    /// wherever the second split's update applies within the hold. The block also stalls `a`'s
    /// sends to `m` of every range `a` leads, which is why it is held for a bound. Where no range
    /// can split twice, or every one is led on `m`'s node, the arm does nothing.
    // PROPOSED(D-135): §12, Stage C's `Fault::MetaReorder`.
    MetaReorder {
        /// From the block and the first split's ask to the transfer.
        transfer_after: Duration,
        /// From the transfer to the second split's ask.
        split_after: Duration,
    },
    /// The crash of a range's leader while the node that a move brings catches up (SHARD.md §12,
    /// Stage D; stream `shard-moves`). The arm begins as its move fires ([`moves::Kind::LeaderLost`]).
    /// The move's operator says which node it sent the change to, and `after` that this node
    /// crashes. It is down until the arm ends, for `down` at the least. Where the operator has sent
    /// no change within half a second, nothing crashes.
    // PROPOSED(D-253): §12, Stage D's crash of the leader.
    CrashFeeding {
        /// From the operator's word to the crash.
        after: Duration,
        /// The least time that the node is down.
        down: Duration,
    },
}

impl Fault {
    /// How long the fault lasts.
    #[must_use]
    pub fn length(&self) -> Duration {
        match self {
            Self::Isolate { for_, .. }
            | Self::IsolateLeader { for_ }
            | Self::OneWay { for_, .. } => *for_,
            Self::Crash { down, .. }
            | Self::CrashLeader { down }
            | Self::SplitFromRestarted { down, .. } => *down,
            Self::MetaReorder { .. } => META_REORDER_HOLD,
            Self::CrashFeeding { after, down } => moves::SENT_WITHIN + *after + *down,
        }
    }
}

/// What a driver's action does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActionKind {
    /// A split of a current span.
    Split,
    /// A leadership transfer of a range to another of its voters.
    Transfer,
}

/// The load a driver's split is drawn under (SHARD.md §10, "the workload itself";
/// D-131): which of §10's shapes it is. A transfer's is always [`Load::Clients`].
// D-131: §12, Stage C's shapes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Load {
    /// The clients' traffic and nothing beside it: §10's "any split with load".
    Clients,
    /// A burst of `count` writes of right-half keys at the parent's leader, one every `every`,
    /// answered as they come, and the split asked after the first `lead` of them: the writes
    /// proposed after the split and before its apply are what §3's apply check refuses
    /// (`ApplyIgnoresSpan`).
    WriteBurst {
        /// How many writes.
        count: u64,
        /// The time between two sends.
        every: Duration,
        /// How many go before the split is asked.
        lead: u64,
    },
    /// A burst of `count` gets of right-half keys at the parent's leader, as
    /// [`Load::WriteBurst`]: a get let through at receipt and still waiting on its read-index
    /// round when the split applies is what §3's check at serving refuses
    /// (`ReadCheckAtReceiptOnly`).
    ReadBurst {
        /// How many gets.
        count: u64,
        /// The time between two sends.
        every: Duration,
        /// How many go before the split is asked.
        lead: u64,
    },
    /// The split, then `transfer_after` later the right half's lead moved off the parent's
    /// leader's node, and `ask_after` after that one client writes a right-half key through
    /// the right half and another, whose cache still names the parent, reads that key through
    /// the parent (`TrustStaleDescriptor`).
    StaleCache {
        /// From the split to the transfer.
        transfer_after: Duration,
        /// From the transfer to the two clients.
        ask_after: Duration,
    },
}

/// One action of the driver, drawn before the run and resolved when it fires.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Action {
    /// When it fires, after the faults begin.
    pub at: Duration,
    /// What it does.
    pub kind: ActionKind,
    /// The draw that picks its range among the candidates at the firing.
    pub range: u64,
    /// The draw that picks a split's key, or a transfer's target.
    pub pick: u64,
    /// What a split is drawn under, from stream `shard-load`.
    pub load: Load,
}

/// The faults and the driver's actions one seed runs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Schedule {
    /// All links up, the ranges electing and the clients starting.
    pub warmup: Duration,
    /// The faults, each healed before the next, with `gaps[i]` of quiet after it.
    pub faults: Vec<Fault>,
    /// The quiet after each fault.
    pub gaps: Vec<Duration>,
    /// Per fault, the draw that picks the range a leader-relative arm aims at among the
    /// ranges when it fires, from a stream of its own (§11, env 8).
    pub picks: Vec<u64>,
    /// The driver's actions, in time order, from stream `shard`.
    pub actions: Vec<Action>,
    /// The moves, each drawn on a stream of its own.
    // D-239
    pub moves: Vec<moves::Move>,
    /// The merges, each drawn on streams of their own.
    // D-280
    pub merges: Vec<merges::Merge>,
    /// The quiet after the last fault and the driver's last admin: the liveness window.
    pub settle: Duration,
    /// Each node's clock rate error in parts per million, by node index.
    pub drifts: Vec<i64>,
    /// Each node's clock offset in nanoseconds, by node index.
    pub skews: Vec<i64>,
    /// How long after the liveness window opens the clients stay cut off from every node,
    /// the window's start not moved and its length not changed: what a cluster nothing can
    /// write to for that long looks like to the write bound read from the heal
    /// (D-113 §5). `None` in every schedule [`Schedule::draw`] draws, so no run of the sweep
    /// has one; a test sets it.
    pub clients_held_off: Option<Duration>,
    /// Whether an operator adds the node that a move brings as it did before D-277: it does not read the
    /// node's record first, and its command names no count. False in every schedule that is drawn. A pin
    /// whose seed was found before then sets it.
    // D-277
    pub registers_uncounted: bool,
}

impl Schedule {
    /// The schedule the sweep runs for `seed`: [`Schedule::without_merges`] and, on some of the seeds
    /// that draw its shapes, one merge from stream `shard-merges`.
    // D-280
    #[must_use]
    pub fn draw(seed: u64) -> Self {
        let mut schedule = Self::without_merges(seed);
        if !Self::draws_no_shape(seed) {
            merges::draw(seed, &mut schedule);
        }
        schedule
    }

    /// How many reads of one range may wait on a server of this run before [`Report::check`] names it:
    /// as many as D-076 measured for the clients, and every read of a burst beside them
    /// ([`Load::ReadBurst`]), which sends each once. A leader keeps them all while the link to the only
    /// follower that could confirm one is cut (D-129). Where more wait than the clients can have in flight,
    /// [`Report::check`] asks for their answers.
    // D-289
    #[must_use]
    pub fn reads_outstanding(&self) -> usize {
        let of_a_burst = |action: &Action| match action.load {
            Load::ReadBurst { count, .. } => usize::try_from(count).expect("small"),
            Load::Clients | Load::WriteBurst { .. } | Load::StaleCache { .. } => 0,
        };
        READS_OUTSTANDING + self.actions.iter().map(of_a_burst).sum::<usize>()
    }

    /// The schedule the sweep ran before it merged ranges: [`Schedule::without_moves`] and, on every seed
    /// that draws its shapes, one move of a replica from stream `shard-moves` at an instant in the
    /// faults' span. The one seed in [`PLAIN_ONE_IN`] that draws no shape moves nothing either. The pins
    /// found on it run it.
    // D-280: the name.
    #[must_use]
    pub fn without_merges(seed: u64) -> Self {
        let mut schedule = Self::without_moves(seed);
        if !Self::draws_no_shape(seed) {
            moves::draw(seed, &mut schedule);
        }
        schedule
    }

    /// The schedule of a sweep whose only move is the plain one: [`Schedule::without_moves`] and, on
    /// every seed that draws its shapes, one move of a replica ([`moves::Kind::Replace`]). The pin
    /// found on it runs it.
    // D-239: §12, Stage D's moves.
    #[must_use]
    pub fn moving_plainly(seed: u64) -> Self {
        let mut schedule = Self::without_moves(seed);
        if !Self::draws_no_shape(seed) {
            moves::draw_plain(seed, &mut schedule);
        }
        schedule
    }

    /// The schedule the sweep ran before it moved replicas: [`Schedule::shaped`] and, on every seed that
    /// draws its shapes, one [`Fault::MetaReorder`] from stream `meta-reorder` (D-031) in the
    /// first half of the faults, where a range can still split twice. On the one seed in
    /// [`PLAIN_ONE_IN`] that draws no shape it adds nothing, so that seed runs
    /// [`Schedule::plain`] as before. The driver's actions keep the times the plain schedule
    /// gave them, against faults the arms may have moved later. The pins found on it run it.
    // PROPOSED(D-135): §12, Stage C's `Fault::MetaReorder`.
    // D-239: the name.
    #[must_use]
    pub fn without_moves(seed: u64) -> Self {
        let ms = |rng: &mut moirae_sched::Pcg32, lo: u64, hi: u64| {
            Duration::from_millis(lo + rng.below(hi - lo + 1))
        };
        let mut schedule = Self::shaped(seed);
        if Self::draws_no_shape(seed) {
            return schedule;
        }
        let mut reorder = moirae_sched::stream(seed, "meta-reorder");
        let half = schedule.faults.len() / 2;
        let at = usize::try_from(reorder.below(half as u64 + 1)).expect("small");
        let transfer_after = ms(&mut reorder, 100, 200);
        let split_after = ms(&mut reorder, 100, 200);
        let quiet = ms(&mut reorder, 450, 700);
        schedule.faults.insert(
            at,
            Fault::MetaReorder {
                transfer_after,
                split_after,
            },
        );
        schedule.gaps.insert(at, quiet);
        schedule.picks.insert(at, reorder.below(1 << 16));
        schedule
    }

    /// Whether `seed` is the one in [`PLAIN_ONE_IN`] that draws no shape and no arm, and runs
    /// [`Schedule::plain`].
    fn draws_no_shape(seed: u64) -> bool {
        moirae_sched::stream(seed, "shard-load").below(PLAIN_ONE_IN) == 0
    }

    /// The schedule the sweep ran before [`Fault::MetaReorder`] (D-131): [`Schedule::plain`]
    /// and, on all but one seed in [`PLAIN_ONE_IN`], the shapes of SHARD.md §10 and §12's Stage C
    /// over it. Each from a stream of its own (D-031), so every draw of the plain schedule falls
    /// where it fell: stream `shard-load` gives each of the driver's splits a [`Load`], one each
    /// of the three shaped loads and the clients' traffic alone by quarters, and stream
    /// `shard-restart` adds one [`Fault::SplitFromRestarted`] in the second half of the faults,
    /// where a split has had its chance to take an id. The pins found on it run it (PROPOSED
    /// D-135).
    // D-131: §12, Stage C's shapes.
    #[must_use]
    pub fn shaped(seed: u64) -> Self {
        let ms = |rng: &mut moirae_sched::Pcg32, lo: u64, hi: u64| {
            Duration::from_millis(lo + rng.below(hi - lo + 1))
        };
        let mut schedule = Self::plain(seed);
        let mut load = moirae_sched::stream(seed, "shard-load");
        if load.below(PLAIN_ONE_IN) == 0 {
            return schedule;
        }
        for action in &mut schedule.actions {
            if action.kind != ActionKind::Split {
                continue;
            }
            let count = 6 + load.below(9);
            let every = Duration::from_millis(1 + load.below(3));
            let lead = load.below(count / 2 + 1);
            action.load = match load.below(4) {
                0 => Load::Clients,
                1 => Load::WriteBurst { count, every, lead },
                2 => Load::ReadBurst { count, every, lead },
                _ => Load::StaleCache {
                    transfer_after: ms(&mut load, 120, 240),
                    ask_after: ms(&mut load, 80, 160),
                },
            };
        }
        let mut restart = moirae_sched::stream(seed, "shard-restart");
        let half = schedule.faults.len() / 2;
        let at = half
            + usize::try_from(restart.below((schedule.faults.len() - half + 1) as u64))
                .expect("small");
        let down = ms(&mut restart, 50, 400);
        let transfer_after = ms(&mut restart, 150, 300);
        let split_after = ms(&mut restart, 150, 300);
        let quiet = ms(&mut restart, 450, 700);
        schedule.faults.insert(
            at,
            Fault::SplitFromRestarted {
                down,
                transfer_after,
                split_after,
            },
        );
        schedule
            .gaps
            .insert(at, transfer_after + split_after + quiet);
        schedule.picks.insert(at, restart.below(1 << 16));
        schedule
    }

    /// The schedule with no shape on it: four to seven faults from stream
    /// `shard-faults`, each followed by a quiet of 450 to 700 ms; the arms' range picks
    /// from `shard-arm-range`; the clocks from `shard-clocks`; and four to eight driver
    /// actions from `shard`, at times spread over the faults, two in three a split, each under
    /// [`Load::Clients`]. The sweep runs it on one seed in [`PLAIN_ONE_IN`], and every pinned
    /// seed runs it, being the schedule it was found on (PROPOSED D-131).
    #[must_use]
    pub fn plain(seed: u64) -> Self {
        let ms = |rng: &mut moirae_sched::Pcg32, lo: u64, hi: u64| {
            Duration::from_millis(lo + rng.below(hi - lo + 1))
        };
        let mut rng = moirae_sched::stream(seed, "shard-faults");
        let count = 4 + rng.below(4);
        let mut faults = Vec::new();
        let mut gaps = Vec::new();
        for _ in 0..count {
            let fault = match rng.below(5) {
                0 => Fault::Isolate {
                    node: 1 + rng.below(NODES),
                    client: 1 + rng.below(CLIENTS),
                    for_: ms(&mut rng, 300, 900),
                },
                1 => Fault::IsolateLeader {
                    for_: ms(&mut rng, 300, 900),
                },
                2 => {
                    let from = 1 + rng.below(NODES);
                    let to = 1 + (from - 1 + 1 + rng.below(NODES - 1)) % NODES;
                    Fault::OneWay {
                        from,
                        to,
                        for_: ms(&mut rng, 300, 900),
                    }
                }
                3 => Fault::Crash {
                    node: 1 + rng.below(NODES),
                    down: ms(&mut rng, 50, 400),
                },
                _ => Fault::CrashLeader {
                    down: ms(&mut rng, 50, 400),
                },
            };
            faults.push(fault);
            gaps.push(ms(&mut rng, 450, 700));
        }
        let mut arm = moirae_sched::stream(seed, "shard-arm-range");
        let picks = faults.iter().map(|_| arm.below(1 << 16)).collect();
        // The driver's actions, spread over the faults' span and stopping short of its
        // end, so the last one is asked while the last fault is still on.
        let span: Duration = faults
            .iter()
            .zip(&gaps)
            .map(|(fault, gap)| fault.length() + *gap)
            .sum();
        let span_ms = u64::try_from(span.as_millis()).expect("small");
        let mut driver = moirae_sched::stream(seed, "shard");
        let actions_count = 4 + driver.below(5);
        let mut actions: Vec<Action> = (0..actions_count)
            .map(|_| Action {
                at: Duration::from_millis(driver.below(span_ms.saturating_sub(300).max(1))),
                kind: if driver.below(3) < 2 {
                    ActionKind::Split
                } else {
                    ActionKind::Transfer
                },
                range: driver.below(1 << 16),
                pick: driver.below(1 << 16),
                load: Load::Clients,
            })
            .collect();
        actions.sort_by_key(|action| action.at);
        let (drifts, skews) = clocks(seed);
        Self {
            warmup: Duration::from_millis(1200),
            faults,
            gaps,
            picks,
            actions,
            moves: Vec::new(),
            merges: Vec::new(),
            settle: election_max() * LIVENESS_TIMEOUTS + Duration::from_millis(200),
            drifts,
            skews,
            clients_held_off: None,
            registers_uncounted: false,
        }
    }

    /// The faults' span: every fault and the quiet after it.
    #[must_use]
    pub fn faults_span(&self) -> Duration {
        self.faults
            .iter()
            .zip(&self.gaps)
            .map(|(fault, gap)| fault.length() + *gap)
            .sum()
    }

    /// When the last fault heals, after the faults begin.
    #[must_use]
    pub fn last_heal(&self) -> Duration {
        self.faults_span() - self.gaps.last().copied().unwrap_or_default()
    }

    /// Whether what each merge's last request begins is over when the last fault heals: the order of the
    /// bounds ([`merges`]).
    // D-280
    #[must_use]
    pub fn merges_end_before_the_heal(&self) -> bool {
        let over = |merge: &merges::Merge| merge.last + merges::OVER_WITHIN;
        let heal = self.last_heal();
        (self.merges.iter()).all(|merge| merge.at <= merge.last && over(merge) <= heal)
    }

    /// The whole run's virtual duration at most: the warmup, the faults, the driver's
    /// drain at its whole budget and the settle.
    #[must_use]
    pub fn total(&self) -> Duration {
        self.warmup + self.faults_span() + DRIVER_DRAIN + self.settle
    }

    /// Whether some pair of nodes drifts apart faster than the lease assumes.
    #[must_use]
    pub fn drift_exceeded(&self) -> bool {
        let mut max = 0;
        for a in &self.drifts {
            for b in &self.drifts {
                max = max.max((a - b).unsigned_abs());
            }
        }
        max > DRIFT_BOUND_PPM
    }
}

/// Every node's clock, drawn as the raft sweep draws its servers' (`raft::Schedule::draw`):
/// on half the seeds every rate error is within a third of the lease's bound; on the
/// other half one bootstrap node runs slow and every other node fast, moderately (two
/// thousand to a hundred thousand parts per million) or severely (the slow one at a
/// quarter to a third of true rate, the fast ones a quarter to a third fast). The slow
/// node is a bootstrap node because only those lead anything here. Offsets are within
/// fifty milliseconds either way.
fn clocks(seed: u64) -> (Vec<i64>, Vec<i64>) {
    raft::draw_clocks(
        &mut moirae_sched::stream(seed, "shard-clocks"),
        BOOTSTRAP,
        NODES,
    )
}

/// The key the clients draw as `i`: `k` and two digits, so the keys sort as their
/// numbers do and a split between two of them is a split between two numbers.
#[must_use]
pub fn key(i: u64) -> Bytes {
    Bytes::from(format!("k{i:02}"))
}

/// The user range the bootstrap writes: range 2 over [`SPAN`].
#[must_use]
pub fn bootstrap_range() -> Range {
    Range {
        id: RangeId(FIRST_RANGE),
        start: Bytes::from(SPAN.0),
        end: Bytes::from(SPAN.1),
    }
}

/// Every key's first range, which the run's checks of `raft::Report` read as the key's
/// range: range 2, from which every user range here descends with its voters
/// (D-113). [`Report::check`] asks the write bound again per range the run
/// ended with.
#[must_use]
pub fn first_range_of_key(_key: &Bytes) -> u64 {
    FIRST_RANGE
}

/// What the clients draw: [`KEYS`] keys named by [`key`], sent to range 2 where neither
/// the cache nor a lookup places one.
#[must_use]
pub fn client_keys() -> ClientKeys {
    ClientKeys {
        count: KEYS,
        name: key,
        fallback: first_range_of_key,
    }
}

/// The bootstrap's descriptor of range 2 at `generation`, as a client's cache holds it.
fn bootstrap_descriptor(generation: u64) -> RangeDescriptor {
    let span = bootstrap_range().span();
    RangeDescriptor {
        range: RangeId(FIRST_RANGE),
        start: span.start,
        end: span.end,
        generation,
        voters: (1..=BOOTSTRAP).map(ServerId).collect(),
        state: RangeState::Live,
        since: 0,
    }
}

/// Client `n`'s cache at its start, by thirds as the node sweep's
/// (`raft::Cluster::initial_cache`): range 2 at generation 0, a client that knew the
/// cluster before it was bootstrapped; the root's descriptor alone, a client that looks
/// everything up through ranges 0 and 1; and the bootstrap's own descriptor of range 2.
#[must_use]
pub fn initial_cache(n: u64) -> Cache {
    match n % 3 {
        1 => Cache::seeded(&[bootstrap_descriptor(0)]),
        2 => Cache::seeded(&[raft::root_descriptor()]),
        _ => Cache::seeded(&[bootstrap_descriptor(FIRST_GENERATION)]),
    }
}

/// One node's configuration: five nodes, the three bootstrap nodes named, range 2 alone
/// among the user ranges, the node sweep's tick, drift bound and threshold, and the
/// range-id block D-092 has measured here (D-113).
#[must_use]
pub fn server_config(
    id: u64,
    variants: Variants,
    node: NodeVariants,
    range_variants: RangeVariants,
) -> ServerConfig {
    let mut engine = EngineConfig::new(PathBuf::from(DIR));
    engine.memtable_bytes = 16 * 1024;
    engine.segment_bytes = 16 * 1024;
    engine.background_compaction = true;
    ServerConfig {
        id: ServerId(id),
        listen: server_addr(id),
        servers: (1..=NODES).map(|s| (ServerId(s), server_addr(s))).collect(),
        ranges: vec![bootstrap_range()],
        bootstrap: (1..=BOOTSTRAP).map(ServerId).collect(),
        raft: RaftConfig {
            variants,
            tick_nanos: u64::try_from(TICK.as_nanos()).expect("small"),
            drift_bound_ppm: DRIFT_BOUND_PPM,
            snapshot_threshold: SNAPSHOT_THRESHOLD,
            ..RaftConfig::default()
        },
        engine,
        inbox_bytes: INBOX_BYTES,
        snapshot_cap: SNAPSHOT_CAP,
        id_block: ID_BLOCK,
        refill_at: REFILL_AT,
        merge_wait: None,
        merge_without: None,
        // D-295: the number is the run's to judge.
        reads_outstanding: crate::reads::NO_BOUND,
        lease_reads: true,
        node,
        range_variants,
        rebalance: None,
        trace_rounds: false,
        identity: None,
    }
}

/// The simulator for `seed`: the raft sweep's network, disk and clocks
/// (`raft::config`), Phase 2's bit rot, and a run-length hint for the schedule.
#[must_use]
pub fn config(seed: u64, schedule: &Schedule) -> SimConfig {
    let mut config = raft::faults_config(seed, BITROT);
    config.run_length_hint = SimConfig::run_length_hint_for(
        u32::try_from(NODES + CLIENTS).expect("small"),
        schedule.total(),
    );
    config
}

/// A range's descriptor as the trace last stated it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Span {
    /// The span's first key, encoded.
    pub start: Bytes,
    /// The key past its last, encoded.
    pub end: Bytes,
    /// The generation.
    pub generation: u64,
    /// The voters.
    pub voters: Vec<u64>,
    /// When the trace first stated the range at this generation.
    pub since: Instant,
}

/// Every range's latest descriptor, folded from `RangeCreated` and `RangeDescriptor`
/// by generation: what the driver draws its splits and transfers from, and the
/// descriptors the meta convergence bound asks meta to name.
#[derive(Clone, Debug, Default)]
pub struct Spans {
    latest: BTreeMap<u64, Span>,
    /// Every block of range ids granted, by its first id: its last, and the node it went to.
    blocks: BTreeMap<u64, (u64, u64)>,
    /// The nodes some split took a right half's id from a block of.
    takers: BTreeSet<u64>,
}

impl Spans {
    /// Folds one record.
    pub fn push(&mut self, record: &TraceRecord) {
        let (range, start, end, generation, voters) = match &record.event {
            // D-131: who has taken an id, what the restart arm picks from.
            TraceEvent::RangeIdsLeased {
                node, first, last, ..
            } => {
                self.blocks.entry(*first).or_insert((*last, *node));
                return;
            }
            TraceEvent::RangeSplit { right, .. } => {
                if let Some((_, (last, node))) = self.blocks.range(..=*right).next_back()
                    && right <= last
                {
                    self.takers.insert(*node);
                }
                return;
            }
            TraceEvent::RangeCreated {
                range,
                start,
                end,
                generation,
                voters,
                ..
            }
            | TraceEvent::RangeDescriptor {
                range,
                start,
                end,
                generation,
                voters,
                ..
            } => (*range, start, end, *generation, voters),
            _ => return,
        };
        let newer = self
            .latest
            .get(&range)
            .is_none_or(|held| generation > held.generation);
        if newer {
            self.latest.insert(
                range,
                Span {
                    start: start.clone(),
                    end: end.clone(),
                    generation,
                    voters: voters.clone(),
                    since: record.at,
                },
            );
        }
    }

    /// Folds records in order.
    pub fn extend<'a>(&mut self, records: impl IntoIterator<Item = &'a TraceRecord>) {
        for record in records {
            self.push(record);
        }
    }

    /// Every range's latest descriptor.
    #[must_use]
    pub fn latest(&self) -> &BTreeMap<u64, Span> {
        &self.latest
    }

    /// The nodes some split took a right half's id from a block of, in order.
    #[must_use]
    pub fn takers(&self) -> Vec<u64> {
        self.takers.iter().copied().collect()
    }

    /// The range whose latest descriptor starts at `start`, if any.
    #[must_use]
    pub fn starting_at(&self, start: &Bytes) -> Option<(u64, &Span)> {
        self.user().find(|(_, span)| span.start == *start)
    }

    /// The user ranges' latest descriptors.
    pub fn user(&self) -> impl Iterator<Item = (u64, &Span)> {
        self.latest
            .iter()
            .filter(|(range, _)| !RangeId(**range).is_system())
            .map(|(range, span)| (*range, span))
    }
}

/// The clients' keys a span holds, in order.
fn keys_in(span: &Span) -> Vec<u64> {
    (0..KEYS)
        .filter(|&i| {
            let encoded = user_key(&key(i));
            span.start <= encoded && encoded < span.end
        })
        .collect()
}

/// The keys a split of `span` may cut at: those that leave [`MIN_KEYS`] of the clients'
/// keys on each side.
fn split_keys(span: &Span) -> Vec<u64> {
    let held = keys_in(span);
    let min = usize::try_from(MIN_KEYS).expect("small");
    if held.len() < 2 * min {
        return Vec::new();
    }
    held[min..=held.len() - min].to_vec()
}

/// What the driver did over a run (D-113).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DriverStats {
    /// Splits asked.
    pub splits_asked: u64,
    /// Answered done: proposed, and applied on the leader that answered.
    pub splits_done: u64,
    /// Refused, by the reason's name, every answer counted: one split refused
    /// `NoRangeId` twice and then done counts two here and one in `splits_done`.
    pub refused: BTreeMap<&'static str, u64>,
    /// Every `NoRangeId` answer, as (the node that answered, when).
    pub no_range_id: Vec<(u64, Instant)>,
    /// Every `configuration-changing` answer, as the range, the node asked and the time on the
    /// asker's clock.
    pub while_changing: Vec<(u64, u64, Instant)>,
    /// Every split a `NoRangeId` answered at least once: what its asker's retries came to
    /// (D-092's per-seed assertion).
    pub retried: Vec<Retried>,
    /// Splits asked of every node in turn and answered by none in time.
    pub splits_unanswered: u64,
    /// Split actions that found no span holding enough keys to split.
    pub splits_skipped: u64,
    /// Transfers asked.
    pub transfers_asked: u64,
    /// Transfers answered done.
    pub transfers_done: u64,
    /// What became of each drawn move, as its operator saw it, in the order in which they ended.
    // D-239
    pub moves: Vec<moves::Fate>,
    /// What became of each drawn merge, as its operator saw it.
    // D-280
    pub merges: Vec<merges::Fate>,
    /// What came of each change or split that was sent beside a merge.
    // D-280
    pub beside_merges: Vec<merges::Asked>,
    /// The ranges of which a mover on the driver's node has a move open, or is about to begin one
    /// (`moves::begin_alone`).
    // D-280
    pub moving: BTreeSet<u64>,
    /// Where the drawn move's operator sent the change when it first began it: the range's leader.
    // PROPOSED(D-253)
    pub sent_to: Option<SocketAddr>,
    /// Admins still asking.
    pub outstanding: u64,
    /// Operators of a move or a merge still at work. The liveness window does not wait for them: a range takes
    /// a write while a replica of it moves, as at any other time. The run's end does.
    // D-239
    pub operating: u64,
}

/// One `NoRangeId` read against the trace: what emptied the node's block
/// (D-092's figures).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NoRangeId {
    /// The node that answered it.
    pub node: u64,
    /// When.
    pub at: Instant,
    /// The node's last restart before it, if it restarted.
    pub restarted: Option<Instant>,
    /// Whether a block was granted to the node since that restart. Where none was, the
    /// block is empty because the run is new, whatever the block's size: a new run holds
    /// no id until its refill lands (SHARD.md §5's second rule).
    pub leased_since_restart: bool,
    /// Whether a block was granted to the node within a minimum election timeout after
    /// the answer: D-092's split of the figure.
    pub leased_within: bool,
    /// How many ids splits had taken from the latest block granted since that restart.
    pub taken: usize,
}

/// A split `NoRangeId` answered at least once, and what its asker's retries came to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Retried {
    /// The range asked of.
    pub range: u64,
    /// The key the split was asked at, as the asker sent it.
    // PROPOSED(D-137): what the retry was to take effect as.
    pub key: Bytes,
    /// When the first `NoRangeId` came.
    pub refused: Instant,
    /// When the asker stopped asking.
    pub ended: Instant,
    /// Whether it stopped on an answer: done, or refused for a reason it does not retry.
    pub answered: bool,
    /// The refusal it stopped on, where it stopped on one; `None` where it was answered done,
    /// or not answered.
    // PROPOSED(D-137): what the retry was answered.
    pub refusal: Option<SplitRefusal>,
    /// When each retry came back refused `configuration-changing`: a change of the range's voters
    /// was under way at its leader. Such a refusal ends with the change, so the asker asked again
    /// after each one, inside the window that `NoRangeId` had opened. The last of them says how long
    /// it asked ([`stops_asking`]). An asker without one is let go nothing, and how much one with
    /// some is let go is read off the trace ([`SplitFate::changing`]).
    // D-237: a change of the voters ends by itself, as an empty block does.
    pub changing: Vec<Instant>,
}

impl Retried {
    /// Whether it was still asking when the last fault healed at `heal`, so that some retry
    /// of its came after the heal.
    // PROPOSED(D-137): `ended` is on the asker's clock and `heal` is global, here and in
    // `took`; reading the heal on the asker's clock too is #245.
    #[must_use]
    pub fn asking_at(&self, heal: Instant) -> bool {
        self.ended >= heal
    }

    /// How long it took, read from `heal`, or from its first refusal if that came later.
    #[must_use]
    pub fn took(&self, heal: Instant) -> Duration {
        self.ended.duration_since(self.refused.max(heal))
    }

    /// What D-092 asks of this asker, where the last fault healed at `heal`, the bound is
    /// `bound`, and `fate` is what the trace says became of the split it asked for: "the same
    /// asker's retry after the heal takes effect within the liveness bound". One that stopped
    /// before the heal made no retry after it and is asked nothing. Any other is asked for an
    /// answer by which the split had taken effect — a replica applied it, whether the answer
    /// was done or a refusal that follows from it, such as `KeyOutsideSpan` to an asker that
    /// asks anew after the split landed — or, answered `KeyOutsideSpan`, by which its range had
    /// left its key outside its span, a split of that range at another key having landed
    /// first, so that the split it asked for can no longer take effect and the answer is the
    /// true one; and for the answer within the bound of the heal, or of its first refusal if
    /// that came after the heal. The violation, in words, if it did not.
    ///
    /// An answer alone was enough until #222: a retry refused for another reason, the split
    /// never applied, passed. A refusal while a change of the range's voters is under way is no
    /// answer in this sense since #365: the asker asks again after it. The time in which the trace
    /// shows such a change under way ([`SplitFate::changing`]) is not counted against the bound of
    /// an asker that was refused so, for a leader has to refuse every split in it (Q23). It is let
    /// go for at most [`MOVE_BOUND`], the time in which a move has to end. An asker with no answer is
    /// let go nothing: it asked for a whole bound after the last such refusal, or past the end of
    /// all that could be let go.
    // D-092: answer A; the asker retries.
    // D-113: read from the heal, §8.
    // PROPOSED(D-137): the retry takes effect, not only gets an answer.
    // D-143: the asker asks until its window closes, so "no answer" is past the bound.
    #[must_use]
    pub fn took_no_effect(
        &self,
        heal: Instant,
        bound: Duration,
        fate: SplitFate,
    ) -> Option<String> {
        if !self.asking_at(heal) {
            return None;
        }
        let took = self.took(heal);
        if !self.answered {
            // D-237: a change that never ends is reported by its own name.
            let changing = self.changing.last().map_or_else(String::new, |last| {
                format!(
                    "; {} of its retries were refused `configuration-changing`, the last at {last:?}",
                    self.changing.len()
                )
            });
            return Some(format!(
                "the split of range {} refused at {:?} stopped asking at {:?}, {took:?} past the \
                 last heal at {heal:?}, with no answer{changing}",
                self.range, self.refused, self.ended
            ));
        }
        let by_the_answer = |at: Option<Instant>| at.is_some_and(|at| at <= self.ended);
        let took_effect = by_the_answer(fate.applied);
        let superseded =
            self.refusal == Some(SplitRefusal::KeyOutsideSpan) && by_the_answer(fate.outside);
        if !took_effect && !superseded {
            let answer = self.refusal.map_or("done", SplitRefusal::name);
            return Some(format!(
                "the split of range {} at {:?} refused at {:?} was answered `{answer}` at {:?}, \
                 {took:?} past the last heal at {heal:?}, and took no effect: no replica had \
                 applied it by then ({fate:?})",
                self.range, self.key, self.refused, self.ended
            ));
        }
        // D-237: no split of the range can be taken while its voters change. Nothing is let go to
        // an asker that was never refused for that: such a change did not hold it up.
        let let_go = if self.changing.is_empty() {
            Duration::ZERO
        } else {
            fate.changing.min(MOVE_BOUND)
        };
        let counted = took.saturating_sub(let_go);
        (counted > bound).then(|| {
            let changing = if let_go.is_zero() {
                String::new()
            } else {
                format!(", {counted:?} of it with no change of the range's voters let go")
            };
            format!(
                "the split of range {} refused at {:?} was answered {took:?} past the last heal \
                 at {heal:?}{changing}, over {bound:?}",
                self.range, self.refused
            )
        })
    }
}

/// What the trace says became of the split an asker asked for, each time read on the clock of
/// the node the driver's admins run on, the clock [`Retried`]'s times are on
/// ([`Report::split_fate`]).
// PROPOSED(D-137): the retry takes effect, not only gets an answer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SplitFate {
    /// When it first applied, on any replica: its first `RangeSplit`.
    pub applied: Option<Instant>,
    /// When a value of its range first left its key outside the range's span: its own split's
    /// apply does, and so does a split of that range at another key below it. From then no split
    /// of that range at that key can take effect, since Stage C has no merge, and
    /// `KeyOutsideSpan` is the true answer to it.
    pub outside: Option<Instant>,
    /// For how long, from the last fault's heal or the asker's first refusal if that came later to
    /// the asker's end, a change of the range's voters was under way.
    // D-237
    pub changing: Duration,
}

type Driver = Arc<Mutex<DriverStats>>;

fn lock<T>(what: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    what.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// When a split's asker stops asking, once its first `NoRangeId`, at `refused`, has opened its
/// window: D-092's bound, `election_max() * LIVENESS_TIMEOUTS`, past the last fault's heal,
/// `heal`, or past `refused` if that came later, and one wait more for the last ask's answer, the
/// asker's `RETRY_WAIT` once refused, `SPLIT_RETRY`. Both times are read on the admins' clock,
/// where the asker reads its own; the heal is known from the schedule before the run. The wait is
/// also longer than the admins' clock's offset from the global heal D-092's check reads (#245),
/// so an asker that stops here with no answer has asked past the bound by the check's own reading
/// (D-143).
#[must_use]
pub fn window_closes(heal: Instant, refused: Instant) -> Instant {
    heal.max(refused) + election_max() * LIVENESS_TIMEOUTS + RETRY_WAIT
}

/// When a split's asker stops asking: when its window closes ([`window_closes`]), or later where
/// `changing`, the last of its retries that was refused `configuration-changing`, says that a change
/// of the range's voters was under way. Then it asks for one bound more past that refusal, and in
/// all for at most [`MOVE_BOUND`] past the window. It reads no trace, so it cannot know when the
/// change ended or whether there was one. That is the check's to find ([`SplitFate::changing`]).
// D-237
#[must_use]
pub fn stops_asking(heal: Instant, refused: Instant, changing: Option<Instant>) -> Instant {
    let closes = window_closes(heal, refused);
    let told = changing.map_or(closes, |last| window_closes(last, last));
    closes.max(told.min(closes + MOVE_BOUND))
}

/// Whether a split's asker asks again after a refusal for `reason`, its window open (`opened`) or
/// not. Two reasons end by themselves: the node's block of range ids is refilled, and a change of
/// the range's voters is over once its last configuration is committed (Q23). `NoRangeId` is
/// asked again wherever it comes, since the first one opens the window. `configuration-changing`
/// is asked again inside the window alone: before it nothing is asked of the asker's retries, and
/// the refusal ends it as any other does.
// D-092: answer A; the asker retries.
// D-237: and it retries after a change of the voters too.
fn asks_again(reason: SplitRefusal, opened: bool) -> bool {
    match reason {
        SplitRefusal::NoRangeId => true,
        SplitRefusal::ConfigurationChanging => opened,
        SplitRefusal::KeyOutsideSpan
        | SplitRefusal::NotLive
        | SplitRefusal::SystemRange
        | SplitRefusal::NoMergeWait
        | SplitRefusal::SplitOpen
        | SplitRefusal::TooLarge
        | SplitRefusal::AnotherCluster
        | SplitRefusal::NoMemberYet => false,
    }
}

/// How an answer ended a split's asker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Answered {
    /// Done: proposed, and applied on the leader that answered.
    Done,
    /// Refused for a reason the asker does not retry.
    Refused(SplitRefusal),
}

/// The reply in `bytes`, where it answers split `n`'s asker: under its number, or one it asked
/// anew under.
fn reply_to(n: u64, bytes: Bytes) -> Option<Reply> {
    let answer = RangedResponse::decode(bytes).ok()?;
    (answer.response.seq % ASK_ANEW == n).then_some(answer.response.reply)
}

/// What an answer that the asker does not ask again after ([`asks_again`]) does to it, counted in
/// the driver's figures: done or a refusal ends it; `NotLeader` and `RangeMismatch` move its target
/// on.
fn answered(reply: Reply, target: &mut u64, stats: &Driver) -> Option<Answered> {
    match reply {
        Reply::Outcome(Outcome::Refused(reason)) => {
            *lock(stats).refused.entry(reason.name()).or_default() += 1;
            Some(Answered::Refused(reason))
        }
        Reply::Outcome(_) => {
            lock(stats).splits_done += 1;
            Some(Answered::Done)
        }
        Reply::NotLeader { leader } => {
            *target = leader.map_or(*target % BOOTSTRAP + 1, |leader| leader.0);
            None
        }
        Reply::RangeMismatch { .. } => {
            *target = *target % BOOTSTRAP + 1;
            None
        }
    }
}

/// The datagrams already on `sock`, taken without waiting for one (D-143).
fn queued(sock: &impl Socket) -> Vec<Bytes> {
    let mut held = Vec::new();
    let mut cx = Context::from_waker(Waker::noop());
    while let Poll::Ready(Ok((_, bytes))) = pin!(sock.recv()).poll(&mut cx) {
        held.push(bytes);
    }
    held
}

/// The split's admin: asks `range`'s leader, `target` first, to split at `key`, follows
/// `NotLeader` round the bootstrap nodes, retries after `NoRangeId` (D-092's A), and records
/// every answer it reads. Under a burst it asks `delay` after the action fired (D-131).
///
/// A leader answers a split's copy with silence once its entry is in the log, and answers the
/// entry once, at its apply (SHARD.md §5): an asker that heard `NoRangeId`, then asked again,
/// and whose answer was lost to the network would otherwise hear nothing more until its copy
/// was forgotten. So after a silent wait such an asker asks anew, under a number the leader has
/// not seen, which the leader answers at once: the split done, or refused `KeyOutsideSpan`
/// where it has already landed. Seed 992 found it: the split took effect 130 ms after its
/// first refusal and its asker was answered 3.2 s later (PROPOSED D-131).
///
/// The asks before the first `NoRangeId` and the retries after it are told apart. Before it, the
/// asker asks [`ASKS`] times, round the bootstrap nodes four times, waiting [`SPLIT_WAIT`] for
/// each answer. Its first `NoRangeId` opens D-092's window, and from then it asks until the window
/// closes ([`window_closes`], from `heal`, the last fault's heal on its own clock), waiting
/// [`RETRY_WAIT`] for each answer. D-092's check reports an asker still asking at the last heal
/// that ends with no answer, and the window makes that a report of the system: an asker stops
/// with no answer only past the bound the check holds it to. Until D-143 the retries were
/// counted too, [`ASKS`] again from the first refusal (D-131, seed 18925, whose asks went on
/// `NotLeader` bounces and whose first `NoRangeId` came on its last). Seed 781 found that count
/// short in #259's nightly: its asker spent 5 of its 12 retries inside the fault and stopped
/// 1.15 s past the heal with no answer, 91 ms after the id it waited for had landed.
///
/// It never reads an answer queued before an ask as that ask's answer: before each ask, and
/// before it stops, it takes what its socket already holds ([`queued`]). Retries share one
/// number, so the number cannot tell a network duplicate or a late answer of an earlier ask from
/// the answer to the next one, and read as that answer a stale `NoRangeId` can hide a lost ask.
/// A queued `NoRangeId` is dropped, the ask about to go being its retry; any other answer is
/// taken as one read after an ask is (D-143).
///
/// Inside its window it asks again after `configuration-changing` as it does after `NoRangeId`,
/// and drops a queued copy the same way: a change of the range's voters was under way at the
/// leader, and that ends by itself. A correct move can last longer than the window, so while it is
/// refused so it asks on, past the window too ([`stops_asking`]). A change that never ends leaves it
/// with no answer, which D-092's check reports. Seed 896
/// of a workload that moves replicas found it: the asker stopped 143 ms past the heal, on a move
/// that was under way (#365; D-237).
// D-092: answer A; the asker retries.
// D-143: the asker asks until its window closes.
// D-237: and it asks again after `configuration-changing` inside the window.
#[allow(clippy::too_many_arguments)]
async fn split_admin<E: Environment>(
    env: E,
    n: u64,
    mut target: u64,
    range: u64,
    generation: u64,
    key: Bytes,
    stats: Driver,
    delay: Duration,
    heal: Instant,
) {
    let Ok(sock) = env.net().bind(admin_addr(n)).await else {
        lock(&stats).outstanding -= 1;
        return;
    };
    if !delay.is_zero() {
        env.clock().sleep(delay).await;
    }
    let mut tries = ASKS;
    // How an answer ended the asker, where one did.
    // PROPOSED(D-137): the refusal the asker stopped on, if it stopped on one, is kept here.
    let mut ended_on: Option<Answered> = None;
    let mut first_refused: Option<Instant> = None;
    // D-237: when each retry was refused because the range's voters were changing.
    let mut changing: Vec<Instant> = Vec::new();
    let mut seq = n;
    loop {
        // D-143: what the socket already holds answers an earlier ask, never the next one.
        // PROPOSED(D-143): a queued `NoRangeId` dropped and not counted, any other answer taken
        // as after an ask, and the queue read before the asker stops as well as before each ask.
        for bytes in queued(&sock) {
            match reply_to(n, bytes) {
                None => {}
                // D-237: and so is a queued `configuration-changing`, inside the window.
                Some(Reply::Outcome(Outcome::Refused(reason)))
                    if asks_again(reason, first_refused.is_some()) => {}
                Some(reply) => ended_on = answered(reply, &mut target, &stats),
            }
            if ended_on.is_some() {
                break;
            }
        }
        if ended_on.is_some() {
            break;
        }
        match first_refused {
            None if tries == 0 => break,
            None => tries -= 1,
            // D-143: the retries ask until the window closes; see above.
            // PROPOSED(D-143): the window gates asks only; the last answer may be awaited past
            // it (P6).
            // D-237: and longer while the range's voters change.
            Some(refused)
                if env.clock().now() >= stops_asking(heal, refused, changing.last().copied()) =>
            {
                break;
            }
            Some(_) => {}
        }
        let request = RangedRequest {
            range: RangeId(range),
            generation,
            request: Request {
                client: DRIVER,
                seq,
                command: Command::Split {
                    key: key.clone(),
                    right: 0,
                },
            },
        };
        if sock
            .send(server_addr(target), request.encode())
            .await
            .is_err()
        {
            break;
        }
        let wait = if first_refused.is_some() {
            RETRY_WAIT
        } else {
            SPLIT_WAIT
        };
        let answer = {
            let recv = pin!(sock.recv());
            let timer = pin!(env.clock().sleep(wait));
            race(&env, recv, timer).await
        };
        let Either::Left(Ok((_, bytes))) = answer else {
            // PROPOSED(D-143): once refused, a silent wait still moves the asker to the next node.
            target = target % BOOTSTRAP + 1;
            // PROPOSED(D-131): the copy of a split the log holds is answered once; see above.
            if first_refused.is_some() {
                seq += ASK_ANEW;
            }
            continue;
        };
        let Some(reply) = reply_to(n, bytes) else {
            continue;
        };
        if let Reply::Outcome(Outcome::Refused(SplitRefusal::ConfigurationChanging)) = &reply {
            let answer = (range, target, env.clock().now());
            lock(&stats).while_changing.push(answer);
        }
        match reply {
            Reply::Outcome(Outcome::Refused(reason))
                if asks_again(reason, first_refused.is_some()) =>
            {
                let now = env.clock().now();
                {
                    let mut stats = lock(&stats);
                    *stats.refused.entry(reason.name()).or_default() += 1;
                    if reason == SplitRefusal::NoRangeId {
                        stats.no_range_id.push((target, now));
                    }
                }
                if reason == SplitRefusal::NoRangeId {
                    // D-143: the first opens the window the retries ask in; see above.
                    first_refused.get_or_insert(now);
                } else {
                    changing.push(now);
                }
                env.clock().sleep(SPLIT_RETRY).await;
            }
            // PROPOSED(D-143): inside the window a bounce is asked again at once, as before it, its
            // asks bounded by the window's time and not by a count (P7).
            reply => ended_on = answered(reply, &mut target, &stats),
        }
    }
    let ended = env.clock().now();
    let mut stats = lock(&stats);
    if ended_on.is_none() {
        stats.splits_unanswered += 1;
    }
    if let Some(refused) = first_refused {
        stats.retried.push(Retried {
            range,
            key,
            refused,
            ended,
            answered: ended_on.is_some(),
            refusal: match ended_on {
                Some(Answered::Refused(reason)) => Some(reason),
                Some(Answered::Done) | None => None,
            },
            changing,
        });
    }
    stats.outstanding -= 1;
}

/// The transfer's admin: asks `range`'s leader, `target`, to hand over to `to`, once
/// more where the answer names another leader.
async fn transfer_admin<E: Environment>(
    env: E,
    n: u64,
    mut target: u64,
    range: u64,
    generation: u64,
    to: u64,
    stats: Driver,
) {
    let Ok(sock) = env.net().bind(admin_addr(n)).await else {
        lock(&stats).outstanding -= 1;
        return;
    };
    for _ in 0..2 {
        let request = RangedRequest {
            range: RangeId(range),
            generation,
            request: Request {
                client: DRIVER,
                seq: n,
                command: Command::Transfer { to },
            },
        };
        if sock
            .send(server_addr(target), request.encode())
            .await
            .is_err()
        {
            break;
        }
        let answer = {
            let recv = pin!(sock.recv());
            let timer = pin!(env.clock().sleep(TRANSFER_WAIT));
            race(&env, recv, timer).await
        };
        let Either::Left(Ok((_, bytes))) = answer else {
            break;
        };
        let Ok(answer) = RangedResponse::decode(bytes) else {
            break;
        };
        match answer.response.reply {
            Reply::Outcome(_) => {
                lock(&stats).transfers_done += 1;
                break;
            }
            Reply::NotLeader {
                leader: Some(leader),
            } if leader.0 != to => target = leader.0,
            _ => break,
        }
    }
    lock(&stats).outstanding -= 1;
}

/// The process a burst of action `j` (from 1) traces under.
#[must_use]
fn burst_process(j: u64) -> u64 {
    LOAD | j
}

/// The burst of [`Load::WriteBurst`] and [`Load::ReadBurst`]: `ops`, one every `every`, at the
/// parent's leader `target`, under the parent's range and generation, each answered as it comes
/// (D-131). Unlike the Figure 8 driver's burst (`raft::burst`, D-031), which only
/// needs its appends, this one takes its answers, so a write a variant acknowledges and a read
/// it serves are in the history. Each is sent once: a write it hears nothing of, or is told is
/// not this range's, stays pending or leaves the history at its apply, as a client's does
/// (SHARD.md §9).
// D-131: the workload's bursts (D-031's shape for a driver).
async fn load_burst<E: Environment>(
    env: E,
    j: u64,
    target: u64,
    range: u64,
    generation: u64,
    ops: Vec<ClientOp>,
    every: Duration,
) {
    let Ok(sock) = env.net().bind(burst_addr(j)).await else {
        return;
    };
    let process = burst_process(j);
    let mut next = 0usize;
    let mut wake = env.clock().now();
    let mut answered: BTreeSet<u64> = BTreeSet::new();
    loop {
        let recv = pin!(sock.recv());
        let timer = pin!(env.clock().sleep_until(wake));
        match race(&env, recv, timer).await {
            Either::Left(Ok((_, bytes))) => {
                let Ok(answer) = RangedResponse::decode(bytes) else {
                    continue;
                };
                let (seq, reply) = (answer.response.seq, answer.response.reply);
                if let Reply::Outcome(result) = reply
                    && answered.insert(seq)
                {
                    env.trace(TraceEvent::ClientReturn {
                        client: process,
                        seq,
                        result: raft::to_result(result),
                    });
                }
            }
            Either::Left(Err(_)) => return,
            Either::Right(()) => {
                let Some(op) = ops.get(next) else {
                    return;
                };
                let seq = u64::try_from(next).expect("small");
                env.trace(TraceEvent::ClientInvoke {
                    client: process,
                    seq,
                    op: op.clone(),
                });
                let request = RangedRequest {
                    range: RangeId(range),
                    generation,
                    request: Request {
                        client: process,
                        seq,
                        command: raft::to_command(op),
                    },
                };
                if sock
                    .send(server_addr(target), request.encode())
                    .await
                    .is_err()
                {
                    return;
                }
                next += 1;
                wake = if next == ops.len() {
                    env.clock().now() + LOAD_WAIT
                } else {
                    wake + every
                };
            }
        }
    }
}

/// One of the two stale-cache shape's clients (D-131): asks `op` of `range` at
/// `generation` through `target`, following `NotLeader` round the bootstrap nodes, and traces
/// its call and its answer as a client's. Whether it was answered with an outcome.
///
/// `NotLeader` is a refusal at the step, so the operation goes on to the next node. A silence
/// is not: a get can be asked again elsewhere, and a write cannot, as the sweep's own client
/// has it (`raft::client_over`). The node that went silent may have proposed it, and a leader's
/// record of (client, seq) is that leader's alone, so a second leader would propose it again
/// and it would apply twice, while the history closes the call at its first apply. A write
/// that hears nothing stays open in the history (Q10). Seed 16725 found it.
async fn ask_once<E: Environment, S: Socket>(
    env: &E,
    sock: &S,
    process: u64,
    mut target: u64,
    range: u64,
    generation: u64,
    op: ClientOp,
) -> bool {
    env.trace(TraceEvent::ClientInvoke {
        client: process,
        seq: 0,
        op: op.clone(),
    });
    let command = raft::to_command(&op);
    for _ in 0..BOOTSTRAP {
        let request = RangedRequest {
            range: RangeId(range),
            generation,
            request: Request {
                client: process,
                seq: 0,
                command: command.clone(),
            },
        };
        if sock
            .send(server_addr(target), request.encode())
            .await
            .is_err()
        {
            return false;
        }
        let deadline = env.clock().now() + STALE_WAIT;
        let reply = loop {
            let recv = pin!(sock.recv());
            let timer = pin!(env.clock().sleep_until(deadline));
            match race(env, recv, timer).await {
                Either::Left(Ok((_, bytes))) => {
                    let Ok(answer) = RangedResponse::decode(bytes) else {
                        continue;
                    };
                    if answer.response.client == process {
                        break Some(answer.response.reply);
                    }
                }
                Either::Left(Err(_)) | Either::Right(()) => break None,
            }
        };
        match reply {
            Some(Reply::Outcome(result)) => {
                env.trace(TraceEvent::ClientReturn {
                    client: process,
                    seq: 0,
                    result: raft::to_result(result),
                });
                return true;
            }
            Some(Reply::NotLeader {
                leader: Some(leader),
            }) => target = leader.0,
            // A `RangeMismatch` is the correct server's answer to the reader, and its call
            // leaves the history as one never proposed (SHARD.md §9).
            Some(Reply::RangeMismatch { .. }) => return false,
            // D-131: one try for a write, as above.
            None if op.is_write() => return false,
            Some(Reply::NotLeader { leader: None }) | None => target = target % BOOTSTRAP + 1,
        }
    }
    false
}

/// [`Load::StaleCache`]'s two clients, as action `j`'s (D-131): the writer puts a
/// right-half key through the right half, and once it has its answer the reader, whose cache
/// still names the parent, gets that key through the parent at the generation it had.
async fn stale_clients<E: Environment>(
    env: E,
    j: u64,
    key: Bytes,
    right: (u64, u64, u64),
    parent: (u64, u64, u64),
) {
    let Ok(sock) = env.net().bind(burst_addr(j)).await else {
        return;
    };
    let (range, generation, target) = right;
    let value = Bytes::from(format!("l{j}"));
    let done = ask_once(
        &env,
        &sock,
        LOAD | WRITER | j,
        target,
        range,
        generation,
        ClientOp::Put {
            key: key.clone(),
            value,
        },
    )
    .await;
    if !done {
        return;
    }
    let (range, generation, target) = parent;
    let _ = ask_once(
        &env,
        &sock,
        LOAD | READER | j,
        target,
        range,
        generation,
        ClientOp::Get { key },
    )
    .await;
}

/// What the sliced advance watches for: the raft sweep's watch over the incremental
/// checkers, which stops the run at the first violation (D-046), and the latest descriptors
/// the driver draws from.
struct Watch {
    checks: raft::Watch,
    spans: Spans,
    /// What the run's merges froze, and until when.
    // D-280
    freezes: merges::Freezes,
}

impl Watch {
    /// A watch over a run whose cores carry `variants`. Its checkers stop the run, or, for
    /// [`run_to_the_end`], fold nothing.
    fn new(variants: Variants, stops: bool) -> Self {
        let mut checks = raft::Watch::for_moves(variants);
        checks.stops = stops;
        Self {
            checks,
            spans: Spans::default(),
            freezes: merges::Freezes::default(),
        }
    }

    /// Folds what the trace holds past the last look, and stops the run at a violation.
    fn look(&mut self, sim: &Sim) {
        let (spans, freezes) = (&mut self.spans, &mut self.freezes);
        self.checks.look(sim, |records| {
            spans.extend(records);
            freezes.extend(records);
        });
    }
}

/// Advances the run by `duration`, as the raft sweep's advance does.
fn advance(sim: &mut Sim, duration: Duration, watch: &mut Watch) {
    let Watch {
        checks,
        spans,
        freezes,
    } = watch;
    raft::advance_with(sim, duration, checks, |checks, sim| {
        checks.look(sim, |records| {
            spans.extend(records);
            freezes.extend(records);
        });
    });
}

/// An open [`Fault::CrashFeeding`].
#[derive(Clone, Copy, Debug)]
enum Feeding {
    /// The operator has not said where it sent the change, and may take until then.
    Waits(Instant),
    /// This node crashes at that time.
    Takes(u64, Instant),
    /// Its node has crashed, or nothing was sent in time.
    Over,
}

/// Goes on to `at` as [`advance_to`] does, and crashes the node that took the drawn move's change
/// when its time has come. Says which one, if it does.
// PROPOSED(D-253)
fn advance_feeding(
    sim: &mut Sim,
    at: Instant,
    watch: &mut Watch,
    feeding: &mut Feeding,
    after: Duration,
    driver: &Driver,
) -> Option<u64> {
    while sim.now() < at && watch.checks.stopped.is_none() {
        match *feeding {
            Feeding::Waits(until) if sim.now() >= until => *feeding = Feeding::Over,
            Feeding::Waits(until) => {
                advance_to(sim, at.min(until).min(sim.now() + TICK), watch);
                let sent = lock(driver).sent_to;
                if let Some(node) = (1..=NODES).find(|id| sent == Some(server_addr(*id))) {
                    *feeding = Feeding::Takes(node, sim.now() + after);
                }
            }
            Feeding::Takes(node, crash) => {
                advance_to(sim, at.min(crash), watch);
                if sim.now() >= crash && watch.checks.stopped.is_none() {
                    sim.crash(node_id(node));
                    *feeding = Feeding::Over;
                    return Some(node);
                }
            }
            Feeding::Over => advance_to(sim, at, watch),
        }
    }
    None
}

/// Advances the run to `at`, if it is ahead.
fn advance_to(sim: &mut Sim, at: Instant, watch: &mut Watch) {
    let now = sim.now();
    if at > now {
        advance(sim, at.duration_since(now), watch);
    }
}

fn node_id(id: u64) -> NodeId {
    NodeId::new(u32::try_from(id).expect("small"))
}

/// Starts node `config.id`.
fn spawn(sim: &Sim, config: ServerConfig) {
    let env = sim.env(node_id(config.id.0));
    let inner = env.clone();
    env.spawn("node", async move {
        let _ = ananke_shard::server::run(inner, config).await;
    });
}

/// One step of the run's timeline.
#[derive(Clone, Copy, Debug)]
enum Step {
    /// Fault `i` begins.
    Begin(usize),
    /// Fault `i` heals.
    End(usize),
    /// The driver's action `j` fires.
    Act(usize),
    /// Action `j`'s stale-cache shape moves the right half's lead off the parent's leader's
    /// node.
    StaleTransfer(usize),
    /// Action `j`'s stale-cache shape's two clients ask.
    StaleAsk(usize),
    /// Fault `i`'s [`Fault::SplitFromRestarted`] hands its restarted node a range's lead.
    RestartTransfer(usize),
    /// Fault `i`'s [`Fault::SplitFromRestarted`] asks its restarted node to split the range.
    RestartSplit(usize),
    /// Fault `i`'s [`Fault::MetaReorder`] hands the left half's lead to the third node.
    MetaTransfer(usize),
    /// Fault `i`'s [`Fault::MetaReorder`] asks the third node to split the left half again.
    MetaSplit(usize),
    /// The drawn move `i` fires.
    Move(usize),
    /// The operator of drawn merge `i` begins.
    // D-280
    Merge(usize),
}

/// What a shape resolved to when it fired, as a split's [`Load`] and a restart arm do not
/// know until then (D-131).
#[derive(Clone, Debug)]
struct Aimed {
    /// The parent.
    parent: u64,
    /// The parent's generation when the split was asked.
    generation: u64,
    /// The key the split cuts at.
    cut: u64,
}

/// The arm [`Fault::SplitFromRestarted`] as it fired, read against the trace (D-131).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RestartArm {
    /// The node crashed and restarted.
    pub victim: u64,
    /// The range handed to it, where one could still split.
    pub range: Option<u64>,
    /// The sequence number of the split its admin asked, where it asked one.
    pub seq: Option<u64>,
}

/// The arm [`Fault::MetaReorder`] as it fired, read against the trace (PROPOSED D-135).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MetaArm {
    /// When the block began and the first split was asked.
    pub at: Instant,
    /// The node `a` leading the range when the arm fired, whose link to `to` was blocked.
    pub from: u64,
    /// The meta range's leader's node `m` when the arm fired.
    pub to: u64,
    /// The third voter `c`, handed the left half's lead and asked the second split.
    pub third: u64,
    /// The range split twice.
    pub range: u64,
    /// Its generation when the first split was asked.
    pub generation: u64,
    /// The key the first split cuts at.
    pub first_cut: u64,
    /// Whether the first split had landed at the transfer's step, so the lead was handed on.
    pub transferred: bool,
    /// The key the second split cuts at, where it was asked.
    pub second_cut: Option<u64>,
}

/// What one run produced.
#[derive(Debug)]
pub struct Report {
    /// The seed.
    pub seed: u64,
    /// The cores' known-buggy variants (D-045).
    pub variants: Variants,
    /// The node's own.
    pub node_variants: NodeVariants,
    /// The range layer's (Q37).
    pub range_variants: RangeVariants,
    /// The faults and the driver's actions it ran.
    pub schedule: Schedule,
    /// What the driver did.
    pub driver: DriverStats,
    /// The trace under the raft sweep's checks (`raft::Report::over_a_run`).
    pub checked: raft::Report,
    /// When the last fault healed: the heal D-092 reads its asker's retry from, where
    /// `checked.last_heal`, the liveness window's start, is past the driver's drain and so
    /// past every asker the drain saw finish (D-113 §8); and the heal the meta convergence
    /// bound owes each descriptor from (PROPOSED D-150, #231).
    pub last_fault_healed: Instant,
    /// Each [`Fault::SplitFromRestarted`] that found a node to crash.
    pub restart_arms: Vec<RestartArm>,
    /// Each [`Fault::MetaReorder`] that found a range to split twice (PROPOSED D-135).
    pub meta_arms: Vec<MetaArm>,
    /// The node the driver's admins run on, on whose clock [`Retried`]'s times are read.
    // PROPOSED(D-137)
    pub admin: NodeId,
}

/// Runs the correct system on `seed`.
#[must_use]
pub fn run(seed: u64) -> Report {
    run_with(
        seed,
        Schedule::draw(seed),
        Variants::default(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    )
}

/// [`run_of`] on the schedule that moves nothing ([`Schedule::without_moves`]): what a seed that
/// was pinned before the sweep moved replicas runs.
// D-239
#[must_use]
pub fn run_without_moves(
    seed: u64,
    variants: impl Into<Variants>,
    node_variants: NodeVariants,
    range_variants: RangeVariants,
) -> Report {
    run_with(
        seed,
        Schedule::without_moves(seed),
        variants.into(),
        node_variants,
        range_variants,
    )
}

/// Runs `seed` with the cores carrying `variants`, the node `node_variants` and the
/// range layer `range_variants` (Q37), on the schedule that merges nothing
/// ([`Schedule::without_merges`]): every seed that a test names was found on it.
// D-280
#[must_use]
pub fn run_of(
    seed: u64,
    variants: impl Into<Variants>,
    node_variants: NodeVariants,
    range_variants: RangeVariants,
) -> Report {
    run_with(
        seed,
        Schedule::without_merges(seed),
        variants.into(),
        node_variants,
        range_variants,
    )
}

/// [`run_of`] with no violation stopping it: the same run for as long as the sweep's
/// would have lasted, and past that to its schedule's end, so a check about time can be read
/// of a variant another check would have stopped first (D-113).
#[must_use]
pub fn run_to_the_end(
    seed: u64,
    variants: impl Into<Variants>,
    node_variants: NodeVariants,
    range_variants: RangeVariants,
) -> Report {
    run_to_the_end_with(
        seed,
        Schedule::without_merges(seed),
        variants.into(),
        node_variants,
        range_variants,
    )
}

/// [`run`], judged as if no more than `reads` reads of a range may wait on a server, whatever the schedule's
/// bursts send ([`Schedule::reads_outstanding`]): how the sweep ran before it allowed them.
// D-289
#[must_use]
pub fn run_held_to(seed: u64, reads: usize) -> Report {
    run_watched(
        seed,
        Schedule::draw(seed),
        reads,
        Variants::default(),
        NodeVariants::correct(),
        RangeVariants::correct(),
        Watch::new(Variants::default(), true),
    )
}

/// [`run_to_the_end`] on a schedule the caller names (D-131).
#[must_use]
pub fn run_to_the_end_with(
    seed: u64,
    schedule: Schedule,
    variants: Variants,
    node_variants: NodeVariants,
    range_variants: RangeVariants,
) -> Report {
    let reads = schedule.reads_outstanding();
    run_watched(
        seed,
        schedule,
        reads,
        variants,
        node_variants,
        range_variants,
        Watch::new(variants, false),
    )
}

/// Runs `schedule` on `seed`.
#[must_use]
pub fn run_with(
    seed: u64,
    schedule: Schedule,
    variants: Variants,
    node_variants: NodeVariants,
    range_variants: RangeVariants,
) -> Report {
    let reads = schedule.reads_outstanding();
    run_watched(
        seed,
        schedule,
        reads,
        variants,
        node_variants,
        range_variants,
        Watch::new(variants, true),
    )
}

fn run_watched(
    seed: u64,
    schedule: Schedule,
    reads: usize,
    variants: Variants,
    node_variants: NodeVariants,
    range_variants: RangeVariants,
    mut watch: Watch,
) -> Report {
    let mut sim = Sim::with_panic_decoder(config(seed, &schedule), &ananke_shard::frame::studio);
    let nodes: Vec<NodeId> = (0..NODES as usize)
        .map(|i| sim.add_node_with_clock(schedule.skews[i], schedule.drifts[i]))
        .collect();
    let clients: Vec<NodeId> = (0..CLIENTS).map(|_| sim.add_node()).collect();
    let admin = sim.add_node();
    let config_of = |id| {
        let mut config = server_config(id, variants, node_variants, range_variants);
        // D-280: a node begins a merge only if it was told how long a coordinator waits.
        config.merge_wait = (!schedule.merges.is_empty()).then_some(WAIT);
        if schedule.moves.is_empty() {
            config
        } else {
            moves::without_joiners(config)
        }
    };
    for id in 1..=NODES {
        spawn(&sim, config_of(id));
    }
    let stats: Vec<SharedStats> = (0..CLIENTS).map(|_| SharedStats::default()).collect();
    for (i, &at) in clients.iter().enumerate() {
        let n = i as u64 + 1;
        let env = sim.env(at);
        let inner = env.clone();
        env.spawn(
            "client",
            raft::client_over(
                raft::Cluster::Node,
                inner,
                n,
                NODES,
                stats[i].clone(),
                range_variants,
                client_keys(),
                initial_cache(n),
            ),
        );
    }
    let driver: Driver = Arc::default();
    advance(&mut sim, schedule.warmup, &mut watch);

    // The timeline: each fault's beginning and heal, and each action of the driver,
    // in time order; a fault's heal before an action at the same instant.
    let begin = sim.now();
    let mut steps: Vec<(Instant, u8, Step)> = Vec::new();
    let mut at = begin;
    for (i, (fault, gap)) in schedule.faults.iter().zip(&schedule.gaps).enumerate() {
        steps.push((at, 1, Step::Begin(i)));
        at += fault.length();
        steps.push((at, 0, Step::End(i)));
        if let Fault::SplitFromRestarted {
            transfer_after,
            split_after,
            ..
        } = fault
        {
            steps.push((at + *transfer_after, 2, Step::RestartTransfer(i)));
            steps.push((
                at + *transfer_after + *split_after,
                2,
                Step::RestartSplit(i),
            ));
        }
        // PROPOSED(D-135): the reorder arm's later steps fall inside its hold.
        if let Fault::MetaReorder {
            transfer_after,
            split_after,
        } = fault
        {
            let began = at - fault.length();
            steps.push((began + *transfer_after, 2, Step::MetaTransfer(i)));
            steps.push((
                began + *transfer_after + *split_after,
                2,
                Step::MetaSplit(i),
            ));
        }
        at += *gap;
    }
    for (j, action) in schedule.actions.iter().enumerate() {
        let fires = begin + action.at;
        steps.push((fires, 2, Step::Act(j)));
        if let Load::StaleCache {
            transfer_after,
            ask_after,
        } = action.load
        {
            steps.push((fires + transfer_after, 2, Step::StaleTransfer(j)));
            steps.push((fires + transfer_after + ask_after, 2, Step::StaleAsk(j)));
        }
    }
    for (i, drawn) in schedule.moves.iter().enumerate() {
        steps.push((begin + drawn.at, 2, Step::Move(i)));
    }
    for (i, drawn) in schedule.merges.iter().enumerate() {
        steps.push((begin + drawn.at, 2, Step::Merge(i)));
    }
    steps.sort_by_key(|(at, order, _)| (*at, *order));
    // D-143: where a split's asker's window opens, the last fault's heal, known from the schedule
    // before the run and read on the admins' clock, where the asker reads its own times.
    let heals = steps
        .iter()
        .filter(|(_, _, step)| matches!(step, Step::End(_)))
        .map(|(at, _, _)| *at)
        .max()
        .unwrap_or(begin);
    let heal = sim
        .run_header()
        .node_time(admin, heals)
        .expect("the admins' node is one of the run's");
    // The end of the driver's time on the same clock, where a move's operator stops.
    let last_step = steps.last().map_or(begin, |(at, _, _)| *at);
    let until = sim
        .run_header()
        .node_time(admin, last_step + DRIVER_DRAIN)
        .expect("the admins' node is one of the run's");
    // D-280: from when on a merge's operator asks for nothing more.
    let asks_until = |drawn: &merges::Merge| {
        let time = sim.run_header().node_time(admin, begin + drawn.last);
        time.expect("the admins' node is one of the run's")
    };
    let asks_until: Vec<Instant> = schedule.merges.iter().map(asks_until).collect();

    let all: Vec<NodeId> = nodes
        .iter()
        .chain(clients.iter())
        .chain(std::iter::once(&admin))
        .copied()
        .collect();
    let mut isolations: Vec<(u64, Instant, Instant)> = Vec::new();
    // The fault in force: its victim node, if it has one, and when it began.
    let mut open: Option<(u64, Instant)> = None;
    // What the shapes resolved to when they fired (D-131).
    let mut aimed: Vec<Option<Aimed>> = vec![None; schedule.actions.len()];
    let mut restart_arms: Vec<Option<RestartArm>> = vec![None; schedule.faults.len()];
    let mut meta_arms: Vec<Option<MetaArm>> = vec![None; schedule.faults.len()];
    let mut feeding: Option<(Feeding, Duration)> = None;
    let mut last_heal = sim.now();
    for (at, _, step) in steps {
        if let Some((arm, after)) = &mut feeding
            && let Some(node) = advance_feeding(&mut sim, at, &mut watch, arm, *after, &driver)
        {
            open = Some((node, sim.now()));
        }
        advance_to(&mut sim, at, &mut watch);
        if watch.checks.stopped.is_some() {
            break;
        }
        match step {
            Step::Begin(i) => {
                let fault = schedule.faults[i];
                let pick = schedule.picks[i];
                // A leader-relative arm aims at the leader of a range drawn among those
                // the trace holds when it fires (§11, env 8).
                let aimed = || {
                    let ranges: Vec<u64> = watch.spans.latest().keys().copied().collect();
                    let range = ranges
                        .get(usize::try_from(pick % ranges.len().max(1) as u64).expect("small"))
                        .copied()
                        .unwrap_or(FIRST_RANGE);
                    raft::leader_of_range(&sim, range)
                };
                match fault {
                    Fault::Isolate { node, client, .. } => {
                        let side = [nodes[node as usize - 1], clients[client as usize - 1]];
                        let rest: Vec<NodeId> =
                            all.iter().copied().filter(|n| !side.contains(n)).collect();
                        sim.partition(&side, &rest);
                        open = Some((node, sim.now()));
                    }
                    Fault::IsolateLeader { .. } => {
                        let leader = aimed();
                        let side = [nodes[leader as usize - 1], clients[0]];
                        let rest: Vec<NodeId> =
                            all.iter().copied().filter(|n| !side.contains(n)).collect();
                        sim.partition(&side, &rest);
                        open = Some((leader, sim.now()));
                    }
                    Fault::OneWay { from, to, .. } => {
                        sim.block(nodes[from as usize - 1], nodes[to as usize - 1]);
                        open = None;
                    }
                    Fault::Crash { node, .. } => {
                        sim.crash(nodes[node as usize - 1]);
                        open = Some((node, sim.now()));
                    }
                    Fault::CrashLeader { .. } => {
                        let leader = aimed();
                        sim.crash(nodes[leader as usize - 1]);
                        open = Some((leader, sim.now()));
                    }
                    // D-131: a node some split has taken an id from, as the trace
                    // says when the arm fires.
                    Fault::SplitFromRestarted { .. } => {
                        watch.look(&sim);
                        let takers = watch.spans.takers();
                        open = takers
                            .get(usize::try_from(pick % takers.len().max(1) as u64).expect("small"))
                            .map(|&victim| {
                                sim.crash(nodes[victim as usize - 1]);
                                restart_arms[i] = Some(RestartArm {
                                    victim,
                                    range: None,
                                    seq: None,
                                });
                                (victim, sim.now())
                            });
                    }
                    // PROPOSED(D-135): a range that can split twice, led off meta's leader's
                    // node, as the trace says when the arm fires.
                    Fault::MetaReorder { .. } => {
                        watch.look(&sim);
                        meta_arms[i] = block_meta_and_split(
                            &mut sim,
                            &nodes,
                            admin,
                            i,
                            pick,
                            &watch.spans,
                            &driver,
                            heal,
                        );
                        open = None;
                    }
                    // PROPOSED(D-253): the move's operator starts at this same instant.
                    Fault::CrashFeeding { after, .. } => {
                        feeding = Some((Feeding::Waits(sim.now() + moves::SENT_WITHIN), after));
                        open = None;
                    }
                }
            }
            Step::End(i) => {
                feeding = None;
                match schedule.faults[i] {
                    Fault::Isolate { .. } | Fault::IsolateLeader { .. } => {
                        sim.heal();
                        if let Some((node, from)) = open.take() {
                            isolations.push((node, from, sim.now()));
                        }
                    }
                    Fault::OneWay { .. } | Fault::MetaReorder { .. } => sim.heal(),
                    Fault::Crash { .. }
                    | Fault::CrashLeader { .. }
                    | Fault::SplitFromRestarted { .. }
                    | Fault::CrashFeeding { .. } => {
                        if let Some((node, _)) = open.take() {
                            sim.restart(nodes[node as usize - 1]);
                            spawn(&sim, config_of(node));
                        }
                    }
                }
                last_heal = sim.now();
            }
            Step::Act(j) => {
                // The action is resolved against the trace as it stands now, not as
                // the last look left it.
                watch.look(&sim);
                if watch.checks.stopped.is_some() {
                    break;
                }
                aimed[j] = act(
                    &sim,
                    admin,
                    j,
                    &schedule.actions[j],
                    &watch.spans,
                    &driver,
                    heal,
                );
            }
            // D-280
            Step::Merge(i) => {
                lock(&driver).operating += 1;
                let env = sim.env(admin);
                let operator = merges::operate(
                    env.clone(),
                    i as u64,
                    schedule.merges[i],
                    range_variants,
                    (asks_until[i], until),
                    driver.clone(),
                );
                env.spawn("merge-operator", operator);
            }
            Step::Move(i) => {
                lock(&driver).operating += 1;
                let env = sim.env(admin);
                let inner = env.clone();
                env.spawn(
                    "move-operator",
                    moves::operate(
                        inner,
                        i as u64,
                        (schedule.moves[i], schedule.registers_uncounted),
                        range_variants,
                        until,
                        heal,
                        driver.clone(),
                    ),
                );
            }
            // D-131: the shapes' later steps, each resolved against the trace as
            // it stands when it fires, each doing nothing where its split did not land.
            Step::StaleTransfer(j) => {
                watch.look(&sim);
                if watch.checks.stopped.is_some() {
                    break;
                }
                if let Some(aim) = &aimed[j] {
                    move_right_half_off(
                        &sim,
                        admin,
                        j,
                        aim,
                        schedule.actions[j].pick,
                        &watch.spans,
                        &driver,
                    );
                }
            }
            Step::StaleAsk(j) => {
                watch.look(&sim);
                if watch.checks.stopped.is_some() {
                    break;
                }
                if let Some(aim) = &aimed[j] {
                    ask_through_both(&sim, admin, j, aim, schedule.actions[j].pick, &watch.spans);
                }
            }
            Step::RestartTransfer(i) => {
                watch.look(&sim);
                if watch.checks.stopped.is_some() {
                    break;
                }
                if let Some(arm) = restart_arms[i].as_mut() {
                    hand_restarted_a_range(
                        &sim,
                        admin,
                        i,
                        arm,
                        schedule.picks[i],
                        &watch.spans,
                        &driver,
                    );
                }
            }
            Step::RestartSplit(i) => {
                watch.look(&sim);
                if watch.checks.stopped.is_some() {
                    break;
                }
                if let Some(arm) = restart_arms[i].as_mut() {
                    split_from_restarted(
                        &sim,
                        admin,
                        i,
                        arm,
                        schedule.picks[i],
                        &watch.spans,
                        &driver,
                        heal,
                    );
                }
            }
            // PROPOSED(D-135): the reorder arm's later steps, each resolved against the trace
            // as it stands when it fires, each doing nothing where the first split did not land.
            Step::MetaTransfer(i) => {
                watch.look(&sim);
                if watch.checks.stopped.is_some() {
                    break;
                }
                if let Some(arm) = meta_arms[i].as_mut() {
                    hand_the_left_half_to_the_third(&sim, admin, i, arm, &watch.spans, &driver);
                }
            }
            Step::MetaSplit(i) => {
                watch.look(&sim);
                if watch.checks.stopped.is_some() {
                    break;
                }
                if let Some(arm) = meta_arms[i].as_mut() {
                    split_the_left_half_through_the_third(
                        &sim,
                        admin,
                        i,
                        arm,
                        schedule.picks[i],
                        &watch.spans,
                        &driver,
                        heal,
                    );
                }
            }
        }
    }
    // The driver's admins still asking finish before the liveness window opens: the
    // window is about a cluster the adversary has stopped touching.
    let drain = sim.now() + DRIVER_DRAIN;
    while watch.checks.stopped.is_none() && lock(&driver).outstanding > 0 && sim.now() < drain {
        advance(&mut sim, SLICE, &mut watch);
    }
    let last_fault_healed = last_heal;
    // D-143: the asker's window opened at the heal D-092's check reads from.
    assert!(
        watch.checks.stopped.is_some() || last_fault_healed == heals,
        "the last fault healed at {last_fault_healed:?}, where the schedule said {heals:?}"
    );
    last_heal = last_heal.max(sim.now());
    // The instrument for the bound read from the heal (D-113 §5): the same window,
    // its first stretch with no client reaching any node. `last_heal` is not moved, as the
    // cluster's own slowness would not move it.
    if let Some(held) = schedule.clients_held_off {
        let held = held.min(schedule.settle);
        sim.partition(&clients, &nodes);
        advance(&mut sim, held, &mut watch);
        sim.heal();
        advance(&mut sim, schedule.settle - held, &mut watch);
    } else {
        advance(&mut sim, schedule.settle, &mut watch);
    }
    // A move that is open here has part of its bound to come, and a run that ended now would say
    // nothing of an operator that never says how its move ended. So the run goes on, its clients
    // too, until each operator has finished or its time is up (D-239). The window above has closed.
    let drain = (last_step + DRIVER_DRAIN).max(sim.now());
    // An asker whose range's voters change asks for up to `MOVE_BOUND` past its window. Nothing is
    // asked of one that the run does not see to its end, so the run waits for it too (D-237).
    let asked_out = window_closes(drain, drain) + MOVE_BOUND;
    while watch.checks.stopped.is_none() && {
        let driver = lock(&driver);
        (driver.operating > 0 && sim.now() < drain)
            || (driver.outstanding > 0 && sim.now() < asked_out)
    } {
        advance(&mut sim, SLICE, &mut watch);
    }
    // D-268: the two seconds are too short where only a server with a slow clock can win. D-280: and so is
    // the time for a freeze whose range such a server leads. A freeze that outlasts the last heal has its own
    // time under any clock, and the write to its keys has two seconds after that.
    let drawn = !schedule.merges.is_empty();
    let frozen = drawn && {
        let rest = sim.trace_from(watch.freezes.read());
        watch.freezes.outlast(&rest, last_fault_healed)
    };
    let went_on = raft::slow_clock::go_on(
        &mut sim,
        &schedule.drifts,
        frozen,
        watch.checks.stopped.is_some(),
        |sim, records| raft::Report::so_far(sim, records, last_heal, first_range_of_key),
        |run| {
            let mut late = Vec::new();
            if run.uniform() {
                late.extend(run.late_writes_by_final_range());
            }
            if drawn {
                late.extend(merges::late_thaws(run, last_fault_healed));
            }
            late
        },
        |sim, step| {
            advance(sim, step, &mut watch);
            watch.checks.stopped.is_none()
        },
    );
    let ended = sim.now();
    let (header, records) = sim.finish();
    let history = History::from_trace(&records);
    let mut clients_total = ClientStats::default();
    for s in &stats {
        clients_total.add(&lock(s));
    }
    let mut checked = raft::Report::over_a_run(raft::Run {
        seed,
        variants,
        policy: header.policy(),
        header,
        records,
        last_heal,
        ended,
        isolations,
        history,
        clients: clients_total,
        ranges: vec![ROOT_RANGE, META_RANGE, FIRST_RANGE],
        key_range: first_range_of_key,
        stopped: watch.checks.stopped,
    });
    // The timer check reads each server's clock rate from the schedule.
    checked.schedule.drifts.clone_from(&schedule.drifts);
    // D-289: the bursts' reads wait beside the clients'.
    checked.reads_allowed = reads;
    checked.schedule.skews.clone_from(&schedule.skews);
    checked.went_on = went_on;
    let driver = lock(&driver).clone();
    Report {
        seed,
        variants,
        node_variants,
        range_variants,
        schedule,
        driver,
        checked,
        last_fault_healed,
        restart_arms: restart_arms.into_iter().flatten().collect(),
        meta_arms: meta_arms.into_iter().flatten().collect(),
        admin,
    }
}

/// [`Load::StaleCache`]'s second step (D-131): where the right half is led from the
/// parent's leader's node, asks that its lead move to another voter, so that the right half's
/// writes commit on two nodes and the parent's leader may lag them. Leaves it alone where a
/// fault or a transfer already moved it, and where the split has not landed.
// D-131
fn move_right_half_off(
    sim: &Sim,
    admin: NodeId,
    j: usize,
    aim: &Aimed,
    pick: u64,
    spans: &Spans,
    driver: &Driver,
) {
    let Some((right, span)) = spans.starting_at(&user_key(&key(aim.cut))) else {
        return;
    };
    let parent_leader = raft::leader_of_range(sim, aim.parent);
    if raft::leader_of_range(sim, right) != parent_leader {
        return;
    }
    let others: Vec<u64> = span
        .voters
        .iter()
        .copied()
        .filter(|voter| *voter != parent_leader)
        .collect();
    let Some(&to) = others.get(usize::try_from(pick % others.len().max(1) as u64).expect("small"))
    else {
        return;
    };
    {
        let mut stats = lock(driver);
        stats.transfers_asked += 1;
        stats.outstanding += 1;
    }
    let n = STALE_ADMIN + u64::try_from(j).expect("small");
    let env = sim.env(admin);
    let inner = env.clone();
    env.spawn(
        "stale-transfer",
        transfer_admin(
            inner,
            n,
            parent_leader,
            right,
            span.generation,
            to,
            driver.clone(),
        ),
    );
}

/// [`Load::StaleCache`]'s last step (D-131): one client writes a right-half key
/// through the right half and another, whose cache still names the parent, reads it through
/// the parent.
// D-131
fn ask_through_both(sim: &Sim, admin: NodeId, j: usize, aim: &Aimed, pick: u64, spans: &Spans) {
    let Some((right, span)) = spans.starting_at(&user_key(&key(aim.cut))) else {
        return;
    };
    let held = keys_in(span);
    let Some(&at) = held.get(usize::try_from(pick % held.len().max(1) as u64).expect("small"))
    else {
        return;
    };
    let writes_through = (right, span.generation, raft::leader_of_range(sim, right));
    let reads_through = (
        aim.parent,
        aim.generation,
        raft::leader_of_range(sim, aim.parent),
    );
    let env = sim.env(admin);
    let inner = env.clone();
    env.spawn(
        "stale-clients",
        stale_clients(
            inner,
            u64::try_from(j).expect("small") + 1,
            key(at),
            writes_through,
            reads_through,
        ),
    );
}

/// [`Fault::SplitFromRestarted`]'s first step after the restart (D-131): picks a user
/// range that can still split, and asks its leader to hand it to the restarted node. No range
/// can, and the arm has only been a crash.
// D-131
fn hand_restarted_a_range(
    sim: &Sim,
    admin: NodeId,
    i: usize,
    arm: &mut RestartArm,
    pick: u64,
    spans: &Spans,
    driver: &Driver,
) {
    let candidates: Vec<(u64, &Span)> = spans
        .user()
        .filter(|(_, span)| !split_keys(span).is_empty())
        .collect();
    let Some(&(range, span)) =
        candidates.get(usize::try_from(pick % candidates.len().max(1) as u64).expect("small"))
    else {
        return;
    };
    arm.range = Some(range);
    let leader = raft::leader_of_range(sim, range);
    if leader == arm.victim {
        return;
    }
    {
        let mut stats = lock(driver);
        stats.transfers_asked += 1;
        stats.outstanding += 1;
    }
    let n = RESTART_ADMIN + 2 * u64::try_from(i).expect("small");
    let env = sim.env(admin);
    let inner = env.clone();
    env.spawn(
        "restart-transfer",
        transfer_admin(
            inner,
            n,
            leader,
            range,
            span.generation,
            arm.victim,
            driver.clone(),
        ),
    );
}

/// [`Fault::SplitFromRestarted`]'s last step (D-131): asks the restarted node to split
/// the range it was handed. `heal` is the last fault's on the admins' clock, where the asker's
/// window opens (D-143).
// D-131
#[allow(clippy::too_many_arguments)]
fn split_from_restarted(
    sim: &Sim,
    admin: NodeId,
    i: usize,
    arm: &mut RestartArm,
    pick: u64,
    spans: &Spans,
    driver: &Driver,
    heal: Instant,
) {
    let Some(range) = arm.range else {
        return;
    };
    let Some(span) = spans.latest().get(&range) else {
        return;
    };
    let keys = split_keys(span);
    let Some(&at) = keys.get(usize::try_from(pick % keys.len().max(1) as u64).expect("small"))
    else {
        return;
    };
    let n = RESTART_ADMIN + 2 * u64::try_from(i).expect("small") + 1;
    arm.seq = Some(n);
    {
        let mut stats = lock(driver);
        stats.splits_asked += 1;
        stats.outstanding += 1;
    }
    let env = sim.env(admin);
    let inner = env.clone();
    env.spawn(
        "restart-split",
        split_admin(
            inner,
            n,
            arm.victim,
            range,
            span.generation,
            key(at),
            driver.clone(),
            Duration::ZERO,
            heal,
        ),
    );
}

/// The keys a first split of `span` may cut at so that its left half can split again: those
/// that leave twice [`MIN_KEYS`] of the clients' keys on the left and [`MIN_KEYS`] on the right
/// (PROPOSED D-135).
fn twice_split_keys(span: &Span) -> Vec<u64> {
    let held = keys_in(span);
    let min = usize::try_from(MIN_KEYS).expect("small");
    if held.len() < 3 * min {
        return Vec::new();
    }
    held[2 * min..=held.len() - min].to_vec()
}

/// [`Fault::MetaReorder`]'s first step (SHARD.md §10; PROPOSED D-135): picks a user range that
/// can split twice and is led on a node other than the meta range's leader's, blocks that node's
/// link to meta's leader's node one way, and asks the range's leader to split it. No range
/// qualifies, and the arm does nothing. `heal` is the last fault's on the admins' clock, where the
/// asker's window opens (D-143).
// PROPOSED(D-135)
#[allow(clippy::too_many_arguments)]
fn block_meta_and_split(
    sim: &mut Sim,
    nodes: &[NodeId],
    admin: NodeId,
    i: usize,
    pick: u64,
    spans: &Spans,
    driver: &Driver,
    heal: Instant,
) -> Option<MetaArm> {
    let to = raft::leader_of_range(sim, META_RANGE);
    let candidates: Vec<(u64, &Span, u64, Vec<u64>)> = spans
        .user()
        .map(|(range, span)| {
            (
                range,
                span,
                raft::leader_of_range(sim, range),
                twice_split_keys(span),
            )
        })
        .filter(|(_, span, from, cuts)| {
            *from != to
                && !cuts.is_empty()
                && span.voters.contains(from)
                && span.voters.contains(&to)
        })
        .collect();
    let (range, span, from, cuts) =
        candidates.get(usize::try_from(pick % candidates.len().max(1) as u64).expect("small"))?;
    let third = span
        .voters
        .iter()
        .copied()
        .find(|voter| voter != from && *voter != to)?;
    let first_cut = cuts[usize::try_from(pick % cuts.len() as u64).expect("small")];
    sim.block(
        nodes[usize::try_from(*from).expect("small") - 1],
        nodes[usize::try_from(to).expect("small") - 1],
    );
    {
        let mut stats = lock(driver);
        stats.splits_asked += 1;
        stats.outstanding += 1;
    }
    let n = META_ADMIN + 3 * u64::try_from(i).expect("small");
    let env = sim.env(admin);
    let inner = env.clone();
    env.spawn(
        "reorder-split",
        split_admin(
            inner,
            n,
            *from,
            *range,
            span.generation,
            key(first_cut),
            driver.clone(),
            Duration::ZERO,
            heal,
        ),
    );
    Some(MetaArm {
        at: sim.now(),
        from: *from,
        to,
        third,
        range: *range,
        generation: span.generation,
        first_cut,
        transferred: false,
        second_cut: None,
    })
}

/// Whether the trace's latest descriptor of the arm's range is the first split's left half:
/// the first split landed and nothing has split the left half since.
fn left_half_of_the_first(arm: &MetaArm, spans: &Spans) -> Option<Span> {
    spans
        .latest()
        .get(&arm.range)
        .filter(|span| span.end == user_key(&key(arm.first_cut)))
        .cloned()
}

/// [`Fault::MetaReorder`]'s second step (PROPOSED D-135): where the first split has landed, asks
/// the left half's leader to hand it to the third node, whose link to meta's leader's node is
/// open.
// PROPOSED(D-135)
fn hand_the_left_half_to_the_third(
    sim: &Sim,
    admin: NodeId,
    i: usize,
    arm: &mut MetaArm,
    spans: &Spans,
    driver: &Driver,
) {
    let Some(span) = left_half_of_the_first(arm, spans) else {
        return;
    };
    arm.transferred = true;
    let leader = raft::leader_of_range(sim, arm.range);
    if leader == arm.third {
        return;
    }
    {
        let mut stats = lock(driver);
        stats.transfers_asked += 1;
        stats.outstanding += 1;
    }
    let n = META_ADMIN + 3 * u64::try_from(i).expect("small") + 1;
    let env = sim.env(admin);
    let inner = env.clone();
    env.spawn(
        "reorder-transfer",
        transfer_admin(
            inner,
            n,
            leader,
            arm.range,
            span.generation,
            arm.third,
            driver.clone(),
        ),
    );
}

/// [`Fault::MetaReorder`]'s last step (PROPOSED D-135): asks the third node to split the left
/// half again, where the lead was handed on and nothing has split the left half since. `heal` is
/// the last fault's on the admins' clock, where the asker's window opens (D-143).
// PROPOSED(D-135)
#[allow(clippy::too_many_arguments)]
fn split_the_left_half_through_the_third(
    sim: &Sim,
    admin: NodeId,
    i: usize,
    arm: &mut MetaArm,
    pick: u64,
    spans: &Spans,
    driver: &Driver,
    heal: Instant,
) {
    if !arm.transferred {
        return;
    }
    let Some(span) = left_half_of_the_first(arm, spans) else {
        return;
    };
    let keys = split_keys(&span);
    let Some(&at) = keys.get(usize::try_from(pick % keys.len().max(1) as u64).expect("small"))
    else {
        return;
    };
    arm.second_cut = Some(at);
    {
        let mut stats = lock(driver);
        stats.splits_asked += 1;
        stats.outstanding += 1;
    }
    let n = META_ADMIN + 3 * u64::try_from(i).expect("small") + 2;
    let env = sim.env(admin);
    let inner = env.clone();
    env.spawn(
        "reorder-split",
        split_admin(
            inner,
            n,
            arm.third,
            arm.range,
            span.generation,
            key(at),
            driver.clone(),
            Duration::ZERO,
            heal,
        ),
    );
}

/// The `count` operations of a burst of action `n`: right-half keys taken in turn from the
/// one `pick` names, puts under distinct values or gets (D-131).
fn burst_ops(n: u64, right: &[u64], count: u64, pick: u64, writes: bool) -> Vec<ClientOp> {
    let len = right.len() as u64;
    (0..count)
        .map(|i| {
            let at = usize::try_from((pick + i) % len).expect("small");
            let of = key(right[at]);
            if writes {
                ClientOp::Put {
                    key: of,
                    value: Bytes::from(format!("l{n}.{i}")),
                }
            } else {
                ClientOp::Get { key: of }
            }
        })
        .collect()
}

/// Fires the driver's action `j`, resolved against `spans` as they stand. What a split aimed at,
/// for the shape's later steps (D-131). `heal` is the last fault's on the admins' clock, where a
/// split's asker's window opens (D-143).
fn act(
    sim: &Sim,
    admin: NodeId,
    j: usize,
    action: &Action,
    spans: &Spans,
    driver: &Driver,
    heal: Instant,
) -> Option<Aimed> {
    let n = u64::try_from(j).expect("small") + 1;
    let env = sim.env(admin);
    let inner = env.clone();
    match action.kind {
        ActionKind::Split => {
            let candidates: Vec<(u64, &Span, Vec<u64>)> = spans
                .user()
                .map(|(range, span)| (range, span, split_keys(span)))
                .filter(|(_, _, keys)| !keys.is_empty())
                .collect();
            if candidates.is_empty() {
                lock(driver).splits_skipped += 1;
                return None;
            }
            let (range, span, keys) = &candidates
                [usize::try_from(action.range % candidates.len() as u64).expect("small")];
            let at = keys[usize::try_from(action.pick % keys.len() as u64).expect("small")];
            let target = raft::leader_of_range(sim, *range);
            {
                let mut stats = lock(driver);
                stats.splits_asked += 1;
                stats.outstanding += 1;
            }
            // D-131: a burst starts as the action fires, and the split goes after
            // the burst's first `lead`.
            let burst = match action.load {
                Load::WriteBurst { count, every, lead } => Some((true, count, every, lead)),
                Load::ReadBurst { count, every, lead } => Some((false, count, every, lead)),
                Load::Clients | Load::StaleCache { .. } => None,
            };
            let delay = burst.map_or(Duration::ZERO, |(_, _, every, lead)| {
                every * u32::try_from(lead).expect("small")
            });
            env.spawn(
                "split-admin",
                split_admin(
                    inner,
                    n,
                    target,
                    *range,
                    span.generation,
                    key(at),
                    driver.clone(),
                    delay,
                    heal,
                ),
            );
            if let Some((writes, count, every, _)) = burst {
                let right: Vec<u64> = keys_in(span).into_iter().filter(|i| *i >= at).collect();
                let ops = burst_ops(n, &right, count, action.pick, writes);
                let env = sim.env(admin);
                let inner = env.clone();
                env.spawn(
                    "load-burst",
                    load_burst(inner, n, target, *range, span.generation, ops, every),
                );
            }
            Some(Aimed {
                parent: *range,
                generation: span.generation,
                cut: at,
            })
        }
        ActionKind::Transfer => {
            let ranges: Vec<(u64, &Span)> = spans.latest().iter().map(|(r, s)| (*r, s)).collect();
            if ranges.is_empty() {
                return None;
            }
            let (range, span) =
                ranges[usize::try_from(action.range % ranges.len() as u64).expect("small")];
            let leader = raft::leader_of_range(sim, range);
            let others: Vec<u64> = span
                .voters
                .iter()
                .copied()
                .filter(|voter| *voter != leader)
                .collect();
            let &to = others
                .get(usize::try_from(action.pick % others.len().max(1) as u64).expect("small"))?;
            {
                let mut stats = lock(driver);
                stats.transfers_asked += 1;
                stats.outstanding += 1;
            }
            env.spawn(
                "transfer-admin",
                transfer_admin(inner, n, leader, range, span.generation, to, driver.clone()),
            );
            None
        }
    }
}

/// The kinds of loss a refusal names (#45), read off its reason's words: the display of
/// `ananke_raft::store::LostState`, `ananke_storage::wal::HeadGap` and
/// `ananke_storage::engine::OpenRefused`. #45 asks three figures, dropped tables, lost log
/// records and fallback manifests; the other two are what a sweep finds beside them. One
/// refusal may name several.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Loss {
    /// A table the manifest listed could not be read.
    DroppedTable,
    /// Log records are gone: a missing or discarded head, a log stopped at a bad checksum
    /// or a gap, or a corrupt record skipped in a segment the tables cover.
    LostLogRecords,
    /// The manifest in force could not be read, or `CURRENT` that names it: fallen back
    /// from, or no intact one to fall back to.
    Manifest,
    /// The store's directory was damaged before the engine opened.
    Damaged,
    /// None of these words: a reason this list has not met, which the sweep fails on, so
    /// a new way to lose state is read and named, never counted as nothing.
    Other,
}

impl Loss {
    /// Every kind a refusal's reason names.
    #[must_use]
    pub fn of(reason: &str) -> Vec<Self> {
        let mut kinds = Vec::new();
        for (words, kind) in [
            ("dropped tables", Self::DroppedTable),
            ("the log's head is missing", Self::LostLogRecords),
            ("the log is damaged", Self::LostLogRecords),
            ("discarded a log head", Self::LostLogRecords),
            ("stopped reading the log", Self::LostLogRecords),
            ("skipped the rest of log segment", Self::LostLogRecords),
            ("fell back from manifest", Self::Manifest),
            ("no manifest older than", Self::Manifest),
            ("CURRENT", Self::Manifest),
            ("MANIFEST-", Self::Manifest),
            ("the store is damaged", Self::Damaged),
        ] {
            if reason.contains(words) && !kinds.contains(&kind) {
                kinds.push(kind);
            }
        }
        if kinds.is_empty() {
            kinds.push(Self::Other);
        }
        kinds
    }
}

/// One dropped table and the replicas it touches (#45): a table's bounds attribute its
/// loss to the ranges whose keys lie inside them, which is what per-range refusal would
/// need to be worth building.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DroppedTable {
    /// The node.
    pub node: u64,
    /// The table's number.
    pub number: u64,
    /// The replicas the node held when it was dropped.
    pub held: usize,
    /// How many of them have a key inside the table's bounds: in their Raft interval, or
    /// in their user span.
    pub touched: usize,
}

/// One final descriptor's wait for the meta range (SHARD.md §8).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MetaLag {
    /// The range.
    pub range: u64,
    /// Its generation where the run stopped.
    pub generation: u64,
    /// When meta was owed it: the last fault's heal (PROPOSED D-150), or the descriptor's first
    /// statement if later.
    pub due: Instant,
    /// When meta came to name it over its whole span and went on naming it; `None` if it
    /// did not name it at the run's end.
    pub named: Option<Instant>,
}

impl MetaLag {
    /// How long meta took past when it was owed; zero where it named it by then.
    #[must_use]
    pub fn lag(&self) -> Option<Duration> {
        self.named
            .map(|named| named.checked_duration_since(self.due).unwrap_or_default())
    }
}

/// What meta names, by the first apply of each meta index, as `MetaApplied`'s won
/// sub-intervals say: keyed by end, each with its start, range and generation.
#[derive(Clone, Debug, Default)]
struct MetaNames {
    highest: Option<u64>,
    named: BTreeMap<Bytes, (Bytes, u64, u64)>,
}

impl MetaNames {
    /// Folds one `MetaApplied`; whether it changed anything.
    fn apply(&mut self, index: u64, descriptors: &[ananke_env::MetaDescriptor]) -> bool {
        if self.highest.is_some_and(|highest| index <= highest) {
            return false;
        }
        self.highest = Some(index);
        for descriptor in descriptors {
            for (start, end) in &descriptor.won {
                self.name(start, end, descriptor.range, descriptor.generation);
            }
        }
        true
    }

    fn name(&mut self, start: &Bytes, end: &Bytes, range: u64, generation: u64) {
        let overlapped: Vec<Bytes> = self
            .named
            .range::<[u8], _>((
                std::ops::Bound::Excluded(&start[..]),
                std::ops::Bound::Unbounded,
            ))
            .take_while(|(_, (from, ..))| from < end)
            .map(|(key, _)| key.clone())
            .collect();
        for key in overlapped {
            let (from, was, at) = self.named.remove(&key).expect("listed");
            if from < *start {
                self.named.insert(start.clone(), (from.clone(), was, at));
            }
            if key > *end {
                self.named.insert(key, (end.clone(), was, at));
            }
        }
        self.named
            .insert(end.clone(), (start.clone(), range, generation));
    }

    /// Whether meta names any key of `[start, end)` at `generation` or a newer one.
    fn holds_no_older(&self, start: &Bytes, end: &Bytes, generation: u64) -> bool {
        self.named
            .range::<[u8], _>((
                std::ops::Bound::Excluded(&start[..]),
                std::ops::Bound::Unbounded,
            ))
            .take_while(|(_, (from, ..))| from < end)
            .any(|(_, (.., at))| *at >= generation)
    }

    /// Whether meta names `[start, end)` wholly as `range` at `generation`.
    fn names(&self, start: &Bytes, end: &Bytes, range: u64, generation: u64) -> bool {
        let mut cursor = start.clone();
        for (to, (from, of, at)) in self.named.range::<[u8], _>((
            std::ops::Bound::Excluded(&start[..]),
            std::ops::Bound::Unbounded,
        )) {
            if *from > cursor || *of != range || *at != generation {
                return false;
            }
            cursor = to.clone();
            if cursor >= *end {
                return true;
            }
        }
        false
    }
}

/// Every dropped table in `records`, and how many of the replicas on its node it touches
/// (#45), from the spans the node held when the table was dropped: its Raft interval, or
/// its user span, lying within the table's bounds.
#[must_use]
pub fn dropped_tables_of(records: &[TraceRecord]) -> Vec<DroppedTable> {
    let mut held: BTreeMap<u64, BTreeMap<u64, (Bytes, Bytes)>> = BTreeMap::new();
    let mut tables = Vec::new();
    for record in records {
        let node = record.node.map_or(0, |node| u64::from(node.get()));
        match &record.event {
            TraceEvent::RangeCreated {
                range, start, end, ..
            }
            | TraceEvent::RangeDescriptor {
                range, start, end, ..
            } => {
                held.entry(node)
                    .or_default()
                    .insert(*range, (start.clone(), end.clone()));
            }
            TraceEvent::SstDropped {
                number,
                first_key,
                last_key,
                ..
            } => {
                let on = held.get(&node);
                let touched = on.map_or(0, |ranges| {
                    ranges
                        .iter()
                        .filter(|(range, (start, end))| {
                            let raft = KeyPrefix::group(**range).span();
                            (raft.start <= *last_key && *first_key < raft.end)
                                || (*start <= *last_key && *first_key < *end)
                        })
                        .count()
                });
                tables.push(DroppedTable {
                    node,
                    number: *number,
                    held: on.map_or(0, BTreeMap::len),
                    touched,
                });
            }
            TraceEvent::RaftRefused { .. } => {
                held.remove(&node);
            }
            _ => {}
        }
    }
    tables
}

/// When the meta range came to name each user range's descriptor at the end of `records`
/// (SHARD.md §8), by the first apply of each meta index, each owed from `heal`, the last
/// fault's ([`Report::meta_lags`]; PROPOSED D-150), or from its descriptor's first statement if
/// that is later. Meta names a descriptor from the apply after which it names it wholly and goes
/// on naming it, so an update that overwrites it later ends what came before.
#[must_use]
pub fn meta_lags_of(records: &[TraceRecord], heal: Instant) -> Vec<MetaLag> {
    let mut spans = Spans::default();
    spans.extend(records);
    let finals: Vec<(u64, Span)> = spans
        .user()
        .map(|(range, span)| (range, span.clone()))
        .collect();
    let mut names = MetaNames::default();
    let mut since: BTreeMap<u64, Option<Instant>> =
        finals.iter().map(|(range, _)| (*range, None)).collect();
    for record in records {
        let TraceEvent::MetaApplied { index, descriptors } = &record.event else {
            continue;
        };
        if !names.apply(*index, descriptors) {
            continue;
        }
        for (range, span) in &finals {
            let named = names.names(&span.start, &span.end, *range, span.generation);
            let at = since.get_mut(range).expect("listed");
            match (named, *at) {
                (true, None) => *at = Some(record.at),
                (false, Some(_)) => *at = None,
                _ => {}
            }
        }
    }
    finals
        .into_iter()
        .map(|(range, span)| MetaLag {
            range,
            generation: span.generation,
            due: heal.max(span.since),
            named: since.get(&range).copied().flatten(),
        })
        .collect()
}

/// Why a voter holding nothing of a right half can never be initialised by an apply: the second
/// half of what #220's owner ruling excuses from the meta convergence bound.
// D-113: §6, #220.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stuck {
    /// Its replica of the parent reached the split by an install, at this index, so it never
    /// applies the split, and only the right half's leader could install the right half.
    ParentPastTheSplit(u64),
    /// It holds no replica of the parent, so there is nothing there to apply the split: it lost
    /// its store, or it left the parent before it had applied the split.
    NoParent,
}

/// What a right half's voters and leaders had come to where the trace ends: the three conditions
/// under which the meta convergence bound excuses the range ([`RightHalf::excused`]).
// D-113: §6, #220.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RightHalf {
    /// The range it was split from, as the first `RangeSplit` naming it says.
    pub parent: u64,
    /// The split entry's index in the parent: the split point `s`.
    pub split: u64,
    /// The voters of its latest descriptor able to vote: each holds a replica on a store not
    /// refused since it was made, and is neither impaired nor quarantined.
    pub able: BTreeSet<u64>,
    /// The voters holding nothing of it that no apply can ever end, by why.
    pub stuck: BTreeMap<u64, Stuck>,
    /// The voters of `stuck` whose placeholder votes: their node's store was never refused, and
    /// the node never left the range, so its engine never held it. One of `beside_a_part` is never
    /// here. Its replica of the parent is quarantined, so its node has lost a store, and its
    /// placeholder votes for nobody.
    // D-251
    pub voting: BTreeSet<u64>,
    /// Every other voter of it: impaired while holding a replica, or holding nothing where an
    /// apply could still end that, or where it applied the split and that made none. A replica
    /// quarantined under D-130 is among them, as it was before D-142: every reading of this set
    /// but the exception's is as it was.
    pub others: BTreeSet<u64>,
    /// The voters of `others` holding a replica quarantined under D-130 where the trace ends,
    /// which #220's exception alone counts with the voters that cannot vote, as it counts a
    /// stuck placeholder (D-142, the owner's ruling of 2026-11-15). Under D-130 is D-130's rule
    /// and nothing wider: the replica was made by a split's apply on its node's replica of the
    /// parent while that replica was quarantined, by any route, read recursively. Its own
    /// statements, `RaftReseeded` and `RaftRecovered` stating it quarantined, carry that and
    /// make none: a replica quarantined only by its own re-seed (D-035) or by an install onto a
    /// re-seeded node's placeholder (D-109 §2) is not here and keeps the range asked. It ends at
    /// a restatement saying the disk carries no mark, after which the replica can vote, and at
    /// the replica's next creation, which a refusal leaves to whatever the node holds after it.
    pub quarantined: BTreeSet<u64>,
    /// The voters of `others` holding nothing of it that would hold a replica quarantined under
    /// D-130, had their node not held a range it had split into (D-214). A split's apply on a
    /// quarantined replica of the parent makes that replica, and beside such a range it makes
    /// none. No later apply makes one: only the right half's leader can, by a stream. #220's
    /// exception alone counts such a voter, as it counts that replica, with the voters that
    /// cannot vote. The node's refusal ends it, and it is not read while the node has a replica.
    // D-214
    pub beside_a_part: BTreeSet<u64>,
    /// The voters of `others` that would hold such a replica too, had their node not left the
    /// range since it was first made (D-211). The node was brought back into the group and has
    /// nothing of the range: a split's apply makes none from before a removal. #220's exception
    /// alone counts such a voter, as it counts one of `beside_a_part`, and it ends as that does.
    // D-211
    pub had_left: BTreeSet<u64>,
    /// How many `RaftLeader`s of it were traced at or after the heal the reading was given.
    pub led_since_heal: usize,
    /// The server that became its leader and had not left office where the trace ends.
    pub leader_at_end: Option<u64>,
}

impl RightHalf {
    /// Whether the meta convergence bound excuses the range (owner's ruling of 2026-11-09,
    /// #220): fewer than two voters able to vote, no leader traced since the last heal and none
    /// standing at the end, and every other voter one that cannot vote: a placeholder that no
    /// apply can ever end, or, by the owner's ruling of 2026-11-15 (D-142) and until #220 is
    /// fixed, a replica quarantined under D-130, or one that would be and that a split's apply
    /// did not make beside a part of the range (D-214) or on a node that had left it (D-211), so
    /// long as #220 is part of the wedge ([`RightHalf::a_majority_were_220_fixed`]). Any one of
    /// them missing and the bound asks of the range as it asks of any other.
    // D-142: the owner's ruling of 2026-11-15, in this exception alone.
    // D-211 and D-214: the replica that the apply did not make.
    #[must_use]
    pub fn excused(&self) -> bool {
        self.able.len() < 2
            && self.led_since_heal == 0
            && self.leader_at_end.is_none()
            && self.others_that_keep_it_asked().is_empty()
            && self.a_majority_were_220_fixed()
    }

    /// Whether one of the voters able to vote can be elected by them and by the placeholders that
    /// vote. Nothing then wedges the range, however long its other voters stay without a replica.
    // D-251
    #[must_use]
    pub fn can_elect(&self) -> bool {
        let voters = self.able.len() + self.stuck.len() + self.others.len();
        !self.able.is_empty() && 2 * (self.able.len() + self.voting.len()) > voters
    }

    /// Whether the meta convergence bound still excuses the range: [`RightHalf::excused`], which
    /// is how the owner's rulings read it while no placeholder voted, and no server of it can be
    /// elected with the votes of its placeholders either. So #220's own shape is asked again.
    // D-251
    #[must_use]
    pub fn still_excused(&self) -> bool {
        self.excused() && !self.can_elect()
    }

    /// Whether the voters able to vote and the placeholders no apply can end are a majority of
    /// the range's voters: whether the range could elect were #220 fixed, so that #220 is part of
    /// what wedges it. A range wedged by quarantined replicas alone lies outside the exception,
    /// which lasts until #220 is fixed and no longer (D-142). Where `others` is empty, as the
    /// exception before the owner's ruling of 2026-11-15 asked, every voter is one of the two, so
    /// this holds and that exception is as it was.
    // D-142
    #[must_use]
    pub fn a_majority_were_220_fixed(&self) -> bool {
        let could = self.able.len() + self.stuck.len();
        2 * could > could + self.others.len()
    }

    /// The voters of `others` that keep the range asked under condition three: all of them but
    /// the replicas quarantined under D-130, which the exception counts as unable to vote
    /// (D-142), and the voters of `beside_a_part` (D-214) and `had_left` (D-211), which it counts
    /// as such replicas. Only [`RightHalf::excused`] reads it this way.
    // D-142
    // D-211
    // D-214
    #[must_use]
    pub fn others_that_keep_it_asked(&self) -> BTreeSet<u64> {
        let not_made = &self.beside_a_part | &self.had_left;
        &(&self.others - &self.quarantined) - &not_made
    }

    /// Whether the range is excused only by D-142's reading: excused, with a replica in `others`
    /// that the exception before the owner's ruling of 2026-11-15 would have kept it asked by.
    // D-142
    #[must_use]
    pub fn excused_by_the_quarantine(&self) -> bool {
        self.excused() && !self.quarantined.is_empty()
    }

    /// Whether the range is excused only by D-214's reading: excused, with a voter in
    /// `beside_a_part`, which D-142's reading alone would keep the range asked by. Where
    /// `quarantined` has another voter, the exception needs both readings, and D-142's list has the
    /// range too.
    // D-214
    #[must_use]
    pub fn excused_beside_a_part(&self) -> bool {
        self.excused() && !self.beside_a_part.is_empty()
    }

    /// Whether the range is excused only by D-211's reading: excused, with a voter in `had_left`,
    /// which D-142's reading alone would keep the range asked by. A voter can be in `had_left` and
    /// in `beside_a_part` at once, and D-214's list then has the range too.
    // D-211
    #[must_use]
    pub fn excused_after_leaving(&self) -> bool {
        self.excused() && !self.had_left.is_empty()
    }
}

/// Every right half of the run's latest descriptors, read for #220's exception to the meta
/// convergence bound. `heal` is the last heal and `impaired` is the raft report's
/// `impaired_voters`, the majority rule's own reading, which this adds to and does not change.
/// A range no `RangeSplit` names is no right half and has no entry here, so the bound asks of it.
/// A refusal ends everything the node held: its replicas, its applies and its installs, and
/// since D-142 the quarantines it read for D-130's rule.
// D-113: §6, #220.
// D-142: the replicas quarantined under D-130, read for the exception alone.
// D-214: and those that a split's apply did not make beside a part of the range.
// D-211: or on a node that had left it.
#[must_use]
pub fn right_halves_of(
    records: &[TraceRecord],
    heal: Instant,
    impaired: &BTreeMap<u64, BTreeSet<u64>>,
) -> BTreeMap<u64, RightHalf> {
    let mut spans = Spans::default();
    spans.extend(records);
    let mut held: BTreeSet<(u64, u64)> = BTreeSet::new();
    let mut applied_the_split: BTreeSet<(u64, u64)> = BTreeSet::new();
    let mut installed: BTreeMap<(u64, u64), u64> = BTreeMap::new();
    let mut quarantined: BTreeSet<(u64, u64)> = BTreeSet::new();
    // D-142: the replicas quarantined by any route where the trace has come to, ended as the
    // quarantine ends: what D-130's rule reads of a parent. `quarantined` above, which `able`
    // reads, is left as it was.
    let mut under_quarantine: BTreeSet<(u64, u64)> = BTreeSet::new();
    // D-142: the replicas D-130's rule quarantined, made by a split's apply on a replica of their
    // parent in `under_quarantine`: what the exception counts. Only a creation puts one here, and
    // each creation decides it afresh.
    let mut made_quarantined: BTreeSet<(u64, u64)> = BTreeSet::new();
    // D-214: the replicas that a split's apply would have put in `made_quarantined`, and did not
    // make, because their node held a range that the right half had split into.
    let mut beside_a_part: BTreeSet<(u64, u64)> = BTreeSet::new();
    // D-211: and those that it did not make because their node had left them since they were
    // first made.
    let mut had_left: BTreeSet<(u64, u64)> = BTreeSet::new();
    // D-211: the generation at which each node left each range that it has left and has no replica
    // of. What says so is outside the node's store, so a refusal ends none.
    let mut left_at: BTreeMap<(u64, u64), u64> = BTreeMap::new();
    // D-214: the voters each right half was made with, which are the parent's at the split.
    // D-211: and the generation.
    let mut made_with: BTreeMap<u64, (u64, &[u64])> = BTreeMap::new();
    let mut split_of: BTreeMap<u64, (u64, u64)> = BTreeMap::new();
    let mut leader: BTreeMap<u64, u64> = BTreeMap::new();
    let mut led_since: BTreeMap<u64, usize> = BTreeMap::new();
    // D-251: the nodes whose store was refused once, whose placeholders vote for nobody.
    let mut rebuilt: BTreeSet<u64> = BTreeSet::new();
    for record in records {
        let node = record.node.map(|node| u64::from(node.get()));
        match &record.event {
            TraceEvent::RaftRefused { server, .. } => {
                rebuilt.insert(*server);
                held.retain(|(_, on)| on != server);
                applied_the_split.retain(|(_, on)| on != server);
                installed.retain(|(_, on), _| on != server);
                leader.retain(|_, by| by != server);
                // D-142: a quarantine is for the replica's life on its store (D-035), and the
                // refusal ends the store. What the node holds after it states its own, and a
                // replica it holds after it is held from a creation, which reads D-130's rule
                // afresh.
                under_quarantine.retain(|(_, on)| on != server);
                beside_a_part.retain(|(_, on)| on != server);
                had_left.retain(|(_, on)| on != server);
            }
            // D-211: a node's removals are told as they are done, and all of them at each start.
            TraceEvent::RangeRemoved {
                range,
                kept: Some(kept),
                ..
            } => {
                if let Some(node) = node {
                    left_at.insert((*range, node), kept.excluded_at);
                }
            }
            TraceEvent::RangesRestated {
                ranges, departed, ..
            } => {
                if let Some(node) = node {
                    left_at.retain(|(_, on), _| *on != node);
                    let without = departed.iter().filter(|(range, _)| !ranges.contains(range));
                    left_at.extend(without.map(|&(range, at)| ((range, node), at)));
                }
            }
            TraceEvent::RaftReseeded { server, range } => {
                quarantined.insert((*range, *server));
                under_quarantine.insert((*range, *server));
            }
            TraceEvent::RaftRecovered {
                server,
                range,
                state,
                ..
            } => match state {
                RecoveredAs::Quarantined => {
                    quarantined.insert((*range, *server));
                    under_quarantine.insert((*range, *server));
                }
                // D-142: the disk carries no mark, so the replica can vote from here. Only a
                // store that lost its mark says this of a quarantined replica.
                RecoveredAs::Neither => {
                    under_quarantine.remove(&(*range, *server));
                    made_quarantined.remove(&(*range, *server));
                }
                // Refused: the re-seed's mark is on the disk, which ends nothing.
                _ => {}
            },
            TraceEvent::RaftSnapshot {
                server,
                range,
                last_index,
                taken: false,
                ..
            } => {
                let to = installed.entry((*range, *server)).or_default();
                *to = (*to).max(*last_index);
            }
            TraceEvent::RangeCreated {
                range,
                cause,
                parent,
                generation,
                voters,
                ..
            } => {
                if *cause == RangeCause::Split {
                    made_with.entry(*range).or_insert((*generation, voters));
                }
                if let Some(node) = node {
                    held.insert((*range, node));
                    // D-211
                    left_at.remove(&(*range, node));
                    had_left.remove(&(*range, node));
                    // D-142: a right half a split's apply makes on a quarantined replica of its
                    // parent takes the quarantine in the split's own batch (D-130), before the
                    // statement, which a crash can leave to the next start. That is D-130's rule,
                    // and the only way into `made_quarantined`. A replica made any other way,
                    // its own install among them, is not D-130's, whatever it states after.
                    if *cause == RangeCause::Split
                        && parent.is_some_and(|parent| under_quarantine.contains(&(parent, node)))
                    {
                        under_quarantine.insert((*range, node));
                        made_quarantined.insert((*range, node));
                    } else {
                        made_quarantined.remove(&(*range, node));
                    }
                }
            }
            TraceEvent::RangeSplit {
                range,
                right,
                index,
                ..
            } => {
                split_of.entry(*right).or_insert((*range, *index));
                if let Some(node) = node {
                    applied_the_split.insert((*right, node));
                    // D-214: the apply makes no right half beside a part of it. On a voter of
                    // the parent it would have made one, with the parent's quarantine (D-130).
                    // A right half that is made here all the same, or later, is in `held`.
                    // D-211: nor on a node that left it later than it was first made.
                    if let Some((first, with)) = made_with.get(right)
                        && with.contains(&node)
                        && under_quarantine.contains(&(*range, node))
                    {
                        let parts = parts_of(*right, &split_of);
                        if parts
                            .iter()
                            .any(|part| holds_now(&held, &left_at, *part, node))
                        {
                            beside_a_part.insert((*right, node));
                        }
                        if left_at.get(&(*right, node)).is_some_and(|at| at > first) {
                            had_left.insert((*right, node));
                        }
                    }
                }
            }
            TraceEvent::RaftLeader { server, range, .. } => {
                leader.insert(*range, *server);
                if record.at >= heal {
                    *led_since.entry(*range).or_default() += 1;
                }
            }
            TraceEvent::RaftTerm {
                server,
                range,
                role,
                ..
            } if *role != "leader" && leader.get(range) == Some(server) => {
                leader.remove(range);
            }
            TraceEvent::NodeCrashed { node: gone } => {
                let gone = u64::from(gone.get());
                leader.retain(|_, by| *by != gone);
            }
            _ => {}
        }
    }
    let none = BTreeSet::new();
    spans
        .user()
        .filter_map(|(range, span)| {
            let &(parent, split) = split_of.get(&range)?;
            let hurt = impaired.get(&range).unwrap_or(&none);
            let mut half = RightHalf {
                parent,
                split,
                able: BTreeSet::new(),
                stuck: BTreeMap::new(),
                voting: BTreeSet::new(),
                others: BTreeSet::new(),
                quarantined: BTreeSet::new(),
                beside_a_part: BTreeSet::new(),
                had_left: BTreeSet::new(),
                led_since_heal: led_since.get(&range).copied().unwrap_or(0),
                leader_at_end: leader.get(&range).copied(),
            };
            for &voter in &span.voters {
                let holds = held.contains(&(range, voter));
                let stuck = if holds || applied_the_split.contains(&(range, voter)) {
                    None
                } else if let Some(&to) = installed.get(&(parent, voter)).filter(|&&to| to >= split)
                {
                    Some(Stuck::ParentPastTheSplit(to))
                } else if holds_now(&held, &left_at, parent, voter) {
                    None
                } else {
                    Some(Stuck::NoParent)
                };
                if holds && !hurt.contains(&voter) && !quarantined.contains(&(range, voter)) {
                    half.able.insert(voter);
                } else if let Some(stuck) = stuck {
                    half.stuck.insert(voter, stuck);
                    if !rebuilt.contains(&voter) && !left_at.contains_key(&(range, voter)) {
                        half.voting.insert(voter);
                    }
                } else {
                    half.others.insert(voter);
                    // D-142: a replica quarantined under D-130 is one the exception counts as
                    // unable to vote. It stays in `others` for every other reading. A node
                    // refused since the creation holds nothing it made before.
                    if holds && made_quarantined.contains(&(range, voter)) {
                        half.quarantined.insert(voter);
                    }
                    // D-214
                    if !holds && beside_a_part.contains(&(range, voter)) {
                        half.beside_a_part.insert(voter);
                    }
                    // D-211
                    if had_left.contains(&(range, voter)) {
                        half.had_left.insert(voter);
                    }
                }
            }
            Some((range, half))
        })
        .collect()
}

/// Whether `node` has a replica of `range` where the trace has come to: one that it has `held` on
/// this store, and has not left since. The right half itself is not read so. A voter whose node
/// removed its replica of it keeps the range asked: no node that is right removes the replica of a
/// voter, so the bound is not to excuse one that does.
// D-239: a node that leaves the parent before it applies the split applies it no more.
fn holds_now(
    held: &BTreeSet<(u64, u64)>,
    left_at: &BTreeMap<(u64, u64), u64>,
    range: u64,
    node: u64,
) -> bool {
    held.contains(&(range, node)) && !left_at.contains_key(&(range, node))
}

/// The ranges that `range` has split into, however often, by `split_of`: each right half's parent
/// and split.
// D-214
fn parts_of(range: u64, split_of: &BTreeMap<u64, (u64, u64)>) -> BTreeSet<u64> {
    let mut parts = BTreeSet::new();
    let mut split = vec![range];
    while let Some(range) = split.pop() {
        for (right, _) in split_of.iter().filter(|(_, (parent, _))| *parent == range) {
            if parts.insert(*right) {
                split.push(*right);
            }
        }
    }
    parts
}

/// How many descriptors a split made, by the first apply of each meta index, won a key meta
/// already named at their generation or a newer one: an update still being resent after the
/// update it repeats had landed. SHARD.md §1's maximum by generation leaves such an update alone,
/// so on the correct meta range this is none. `MetaOverwritesByArrival` stores it, and the
/// update of a parent's old descriptor that arrives this way is what check 16 and the meta
/// convergence bound then see. Generation one is left out: before the first split every update
/// names it and the variant has no path (D-098).
// D-113: §10's shape for `MetaOverwritesByArrival`, asserted at every tier (D-061).
#[must_use]
pub fn meta_resends_stored_of(records: &[TraceRecord]) -> usize {
    let mut names = MetaNames::default();
    let mut found = 0;
    for record in records {
        let TraceEvent::MetaApplied { index, descriptors } = &record.event else {
            continue;
        };
        if names.highest.is_none_or(|highest| *index > highest) {
            found += descriptors
                .iter()
                .filter(|descriptor| descriptor.generation > FIRST_GENERATION)
                .filter(|descriptor| {
                    descriptor
                        .won
                        .iter()
                        .any(|(start, end)| names.holds_no_older(start, end, descriptor.generation))
                })
                .count();
        }
        names.apply(*index, descriptors);
    }
    found
}

/// What one [`Fault::MetaReorder`] came to on the trace (SHARD.md §10; PROPOSED D-135).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MetaReorder {
    /// The arm as it fired.
    pub arm: MetaArm,
    /// How long after the block began meta first applied an update of the second split: its
    /// left half's or its right half's. `None` where it applied none, or none was asked.
    pub second_applied: Option<Duration>,
    /// Whether meta applied an update of the first split's left half after one of the second's:
    /// the order `MetaOverwritesByArrival` needs, a record of a lower generation arriving over
    /// one of a higher. The correct meta range takes nothing from it.
    pub reordered: bool,
}

/// What each [`Fault::MetaReorder`] of `arms` came to on the trace `records`, by the first apply
/// of each meta index, as the meta convergence bound reads them ([`MetaReorder`]). The first
/// split's update is its left half's, the range with the first cut as its end; the second's is
/// the range with the second cut as its end, or the right half from the second cut to the first.
// PROPOSED(D-135): §10, the seeds on which meta applied the second split's update first.
#[must_use]
pub fn meta_reorders_of(records: &[TraceRecord], arms: &[MetaArm]) -> Vec<MetaReorder> {
    arms.iter()
        .map(|arm| {
            let mut found = MetaReorder {
                arm: *arm,
                second_applied: None,
                reordered: false,
            };
            let Some(second_cut) = arm.second_cut else {
                return found;
            };
            let first = user_key(&key(arm.first_cut));
            let second = user_key(&key(second_cut));
            let mut highest: Option<u64> = None;
            let mut second_at: Option<u64> = None;
            for record in records {
                let TraceEvent::MetaApplied { index, descriptors } = &record.event else {
                    continue;
                };
                if highest.is_some_and(|highest| *index <= highest) {
                    continue;
                }
                highest = Some(*index);
                let of_first = descriptors
                    .iter()
                    .any(|d| d.range == arm.range && d.end == first);
                let of_second = descriptors.iter().any(|d| {
                    (d.range == arm.range && d.end == second)
                        || (d.start == second && d.end == first)
                });
                if of_second && second_at.is_none() {
                    second_at = Some(*index);
                    found.second_applied = record.at.checked_duration_since(arm.at);
                }
                if of_first && second_at.is_some_and(|at| *index > at) {
                    found.reordered = true;
                }
            }
            found
        })
        .collect()
}

/// How many splits, each by its first `RangeSplit`, took their right half's id from a block
/// granted before its holder's latest restart: `IdBlockResumed`'s shape (SHARD.md §5's second
/// rule, §10). A new run of the correct node holds no id until a grant of its own lands, so
/// there it can only be a split proposed before the restart and first applied after it.
// D-113: §10's shape for `IdBlockResumed`, asserted at every tier (D-061).
#[must_use]
pub fn splits_from_a_block_of_an_earlier_run_of(records: &[TraceRecord]) -> usize {
    // Each block by its first id: its last, its holder, whether the holder has restarted since.
    let mut blocks: BTreeMap<u64, (u64, u64, bool)> = BTreeMap::new();
    let mut seen: BTreeSet<(u64, u64)> = BTreeSet::new();
    let mut found = 0;
    for record in records {
        match &record.event {
            TraceEvent::RangeIdsLeased {
                node, first, last, ..
            } => {
                blocks.entry(*first).or_insert((*last, *node, false));
            }
            TraceEvent::NodeRestarted { node } => {
                let node = u64::from(node.get());
                for (_, holder, earlier) in blocks.values_mut() {
                    *earlier |= *holder == node;
                }
            }
            TraceEvent::RangeSplit {
                range,
                right,
                index,
                ..
            } if seen.insert((*range, *index)) => {
                found += usize::from(
                    blocks
                        .range(..=*right)
                        .next_back()
                        .is_some_and(|(_, (last, _, earlier))| *earlier && *right <= *last),
                );
            }
            _ => {}
        }
    }
    found
}

/// What the workload's shapes reached on one run, each read off the trace and each something
/// the correct system does only because the shape was reached (SHARD.md §10; D-131).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Shapes {
    /// A burst's write the split's apply check refused: `RangeMismatchSent { at: Apply }` to a
    /// burst's client. The window of `ApplyIgnoresSpan`.
    pub writes_refused_at_apply: usize,
    /// A burst's get the check at serving refused: `RangeMismatchSent { at: Read }` to a burst's
    /// client. The window of `ReadCheckAtReceiptOnly`.
    pub gets_refused_at_serving: usize,
    /// The stale-cache reader's get of a key the writer had just written through the right
    /// half, refused by the parent at receipt. The window of `TrustStaleDescriptor`.
    pub stale_reads_refused: usize,
    /// A split the restart arm asked of its restarted node that took effect, proposed there.
    /// The window of `IdBlockResumed`.
    pub splits_from_a_restarted_node: usize,
    /// A sweep client's request answered `RangeMismatch` by a range that had split: the
    /// window of `ClientIgnoresMismatch`, §10's "any split with load".
    pub clients_mismatched_by_a_split: usize,
}

impl Shapes {
    /// Whether any shape's window was reached.
    #[must_use]
    pub fn reached_any(&self) -> bool {
        *self != Self::default()
    }
}

/// What the shapes reached on the trace `records` of a run whose restart arms are `arms`
/// ([`Shapes`]).
// D-131
#[must_use]
pub fn shapes_of(records: &[TraceRecord], arms: &[RestartArm]) -> Shapes {
    let mut shapes = Shapes::default();
    let is_load = |client: u64| client >> 32 == LOAD >> 32;
    let mut split: BTreeSet<u64> = BTreeSet::new();
    // Each restart arm's split that was proposed on its restarted node, as (range, index).
    let mut proposed: BTreeSet<(u64, u64)> = BTreeSet::new();
    let mut done: BTreeSet<(u64, u64)> = BTreeSet::new();
    for record in records {
        match &record.event {
            TraceEvent::RangeMismatchSent {
                range, client, at, ..
            } => {
                let client = *client;
                if is_load(client) {
                    match at {
                        MismatchAt::Apply if client & (WRITER | READER) == 0 => {
                            shapes.writes_refused_at_apply += 1;
                        }
                        MismatchAt::Read if client & (WRITER | READER) == 0 => {
                            shapes.gets_refused_at_serving += 1;
                        }
                        MismatchAt::Receipt if client & READER != 0 => {
                            shapes.stale_reads_refused += 1;
                        }
                        _ => {}
                    }
                } else if client >> 32 >= 1 && client >> 32 <= CLIENTS && split.contains(range) {
                    shapes.clients_mismatched_by_a_split += 1;
                }
            }
            TraceEvent::RaftProposed {
                server,
                range,
                client,
                seq,
                index,
                ..
            } if *client == DRIVER => {
                if arms
                    .iter()
                    .any(|arm| arm.victim == *server && arm.seq == Some(*seq % ASK_ANEW))
                {
                    proposed.insert((*range, *index));
                }
            }
            TraceEvent::RangeSplit { range, index, .. } => {
                split.insert(*range);
                if proposed.contains(&(*range, *index)) && done.insert((*range, *index)) {
                    shapes.splits_from_a_restarted_node += 1;
                }
            }
            _ => {}
        }
    }
    shapes
}

/// How many of the stale-cache reader's gets the parent answered with a value: under the
/// correct server none, which refuses every one at receipt, and under `TrustStaleDescriptor`
/// the shape reached (D-131).
// D-131
#[must_use]
pub fn stale_reads_served_of(records: &[TraceRecord]) -> usize {
    records
        .iter()
        .filter(|record| {
            matches!(record.event, TraceEvent::ClientReturn { client, .. }
                if client >> 32 == LOAD >> 32 && client & READER != 0)
        })
        .count()
}

impl Report {
    /// What the workload's shapes reached ([`Shapes`]).
    // D-131
    #[must_use]
    pub fn shapes(&self) -> Shapes {
        shapes_of(self.records(), &self.restart_arms)
    }

    /// What each [`Fault::MetaReorder`] came to ([`meta_reorders_of`]).
    // PROPOSED(D-135)
    #[must_use]
    pub fn meta_reorders(&self) -> Vec<MetaReorder> {
        meta_reorders_of(self.records(), &self.meta_arms)
    }

    /// The trace as records.
    #[must_use]
    pub fn records(&self) -> &[TraceRecord] {
        &self.checked.records
    }

    /// The trace as moirae JSONL.
    #[must_use]
    pub fn jsonl(&self) -> String {
        self.checked.jsonl()
    }

    /// Every range's latest descriptor at the run's end.
    #[must_use]
    pub fn spans(&self) -> Spans {
        let mut spans = Spans::default();
        spans.extend(self.records());
        spans
    }

    /// The splits that took effect, by the first `RangeSplit` of each.
    #[must_use]
    pub fn splits(&self) -> usize {
        let mut seen: BTreeSet<(u64, u64)> = BTreeSet::new();
        self.records()
            .iter()
            .filter(|record| {
                matches!(&record.event, TraceEvent::RangeSplit { range, right, .. }
                    if seen.insert((*range, *right)))
            })
            .count()
    }

    /// The splits that took effect of a range that was itself born of a split: a
    /// second split of one lineage.
    #[must_use]
    pub fn splits_of_halves(&self) -> usize {
        let mut seen: BTreeSet<(u64, u64)> = BTreeSet::new();
        let mut born: BTreeSet<u64> = BTreeSet::new();
        let mut count = 0;
        for record in self.records() {
            if let TraceEvent::RangeSplit { range, right, .. } = &record.event
                && seen.insert((*range, *right))
            {
                if born.contains(range) || *range != FIRST_RANGE {
                    count += 1;
                }
                born.insert(*right);
            }
        }
        count
    }

    /// The refusals the run reached, as (node, reason).
    #[must_use]
    pub fn refusals(&self) -> Vec<(u64, String)> {
        self.checked.refused.clone()
    }

    /// The refusals counted by the kinds of loss their reasons name (#45).
    #[must_use]
    pub fn refusals_by_loss(&self) -> BTreeMap<Loss, usize> {
        let mut by: BTreeMap<Loss, usize> = BTreeMap::new();
        for (_, reason) in self.refusals() {
            for kind in Loss::of(&reason) {
                *by.entry(kind).or_default() += 1;
            }
        }
        by
    }

    /// Every dropped table the trace names ([`dropped_tables_of`]).
    #[must_use]
    pub fn dropped_tables(&self) -> Vec<DroppedTable> {
        dropped_tables_of(self.records())
    }

    /// When the meta range came to name each user range's descriptor at the run's end
    /// ([`meta_lags_of`]), each owed from [`Report::last_fault_healed`], the heal SHARD.md §8
    /// reads the bound from, or from its first statement if that is later.
    ///
    /// Until #231 it read `checked.last_heal`, the liveness window's start, which the schedule's
    /// steps after the heal and the driver's drain move past it. A descriptor meta named after
    /// the heal but before the window opened read as owed then and named at once, so the bound's
    /// lateness arm could trip only on a naming in the run's last 200 ms, past the bound and
    /// short of the settle's end: the shape `retries_take_effect` had before #216's review (B6).
    // PROPOSED(D-150): the lateness read from the last fault's heal, not the drain's end (#231).
    #[must_use]
    pub fn meta_lags(&self) -> Vec<MetaLag> {
        meta_lags_of(self.records(), self.last_fault_healed)
    }

    /// Every right half at the run's end, read for #220's exception ([`right_halves_of`]). "The
    /// last heal" is the last fault's, the earlier of the two this report holds, so a leader
    /// traced in the driver's drain counts against the exception.
    // D-113: §6, #220.
    #[must_use]
    pub fn right_halves(&self) -> BTreeMap<u64, RightHalf> {
        right_halves_of(
            self.records(),
            self.last_fault_healed,
            &self.checked.impaired_voters(),
        )
    }

    /// The lags of §8's asked set, before #220's exception: on a uniformly scheduled seed
    /// (D-016), with the meta range's unimpaired replicas a majority and the range's too,
    /// since each needs a leader to send or take the update.
    #[must_use]
    pub fn meta_lags_of_live_ranges(&self) -> Vec<MetaLag> {
        if !self.checked.uniform() {
            return Vec::new();
        }
        let live = self.checked.ranges_with_a_majority_up();
        if !live.contains(&META_RANGE) {
            return Vec::new();
        }
        self.meta_lags()
            .into_iter()
            .filter(|lag| live.contains(&lag.range))
            .collect()
    }

    /// The lags the meta convergence bound is asked of: [`Report::meta_lags_of_live_ranges`]
    /// less the ones #220's exception excuses ([`RightHalf::still_excused`]). The exception is this
    /// bound's alone; the majority rule means what it meant to every other check.
    // D-113: §6, #220.
    #[must_use]
    pub fn meta_lags_asked(&self) -> Vec<MetaLag> {
        let halves = self.right_halves();
        self.meta_lags_of_live_ranges()
            .into_iter()
            .filter(|lag| !halves.get(&lag.range).is_some_and(RightHalf::still_excused))
            .collect()
    }

    /// The lags #220's exception excuses from the bound: what the sweep prints.
    // D-113: §6, #220.
    #[must_use]
    pub fn meta_lags_excused(&self) -> Vec<MetaLag> {
        self.meta_lags_that(RightHalf::still_excused)
    }

    /// The lags of the live ranges that are right halves, still excused, for which `reading` holds.
    fn meta_lags_that(&self, reading: impl Fn(&RightHalf) -> bool) -> Vec<MetaLag> {
        let halves = self.right_halves();
        self.meta_lags_of_live_ranges()
            .into_iter()
            .filter(|lag| {
                let half = halves.get(&lag.range);
                half.is_some_and(|half| half.still_excused() && reading(half))
            })
            .collect()
    }

    /// The lags of [`Report::meta_lags_excused`] that only D-142's reading excuses: a right half
    /// with a replica quarantined under D-130 among its other voters, which the exception before
    /// the owner's ruling of 2026-11-15 kept asked ([`RightHalf::excused_by_the_quarantine`]).
    /// What the sweep prints of the ruling.
    // D-142
    #[must_use]
    pub fn meta_lags_excused_by_the_quarantine(&self) -> Vec<MetaLag> {
        self.meta_lags_that(RightHalf::excused_by_the_quarantine)
    }

    /// The lags of [`Report::meta_lags_excused`] that only D-214's reading excuses: a right half
    /// with a voter whose split's apply made no replica of it beside a part of it
    /// ([`RightHalf::excused_beside_a_part`]). What the sweep prints of that reading.
    // D-214
    #[must_use]
    pub fn meta_lags_excused_beside_a_part(&self) -> Vec<MetaLag> {
        self.meta_lags_that(RightHalf::excused_beside_a_part)
    }

    /// The lags of [`Report::meta_lags_excused`] that only D-211's reading excuses: a right half
    /// with a voter whose split's apply made no replica of it, since its node had left it
    /// ([`RightHalf::excused_after_leaving`]). What the sweep prints of that reading.
    // D-211
    #[must_use]
    pub fn meta_lags_excused_after_leaving(&self) -> Vec<MetaLag> {
        self.meta_lags_that(RightHalf::excused_after_leaving)
    }

    /// The ranges that the majority rule calls live when the run is over
    /// ([`raft::Report::ranges_with_a_majority_up`]) and that nobody can lead all the same: too few
    /// of their voters hold a replica or have a placeholder that votes (check 20). Beside each
    /// stands how many writes were called on its keys since the last heal. It is #220's wedge, which
    /// no check of a run names, so the sweep prints it.
    // D-239
    #[must_use]
    pub fn ranges_nobody_can_lead(&self) -> BTreeMap<u64, usize> {
        let live = self.checked.ranges_with_a_majority_up();
        let led_by_none = self.checked.ranges_without_a_leader(raft::Unheld::DoesNot);
        let spans = self.spans();
        spans
            .user()
            .filter(|(range, _)| live.contains(range) && led_by_none.contains(range))
            .map(|(range, span)| {
                let called = |record: &&TraceRecord| match &record.event {
                    TraceEvent::ClientInvoke { op, .. } => {
                        let key = user_key(op.key().as_ref());
                        op.is_write() && span.start <= key && key < span.end
                    }
                    _ => false,
                };
                let since = |record: &&TraceRecord| record.at >= self.checked.last_heal;
                let writes = self.records().iter().filter(since).filter(called).count();
                (range, writes)
            })
            .collect()
    }

    /// The meta convergence bound (SHARD.md §8): after the last fault's heal (PROPOSED D-150),
    /// meta names every key's current descriptor within [`meta_convergence_bound`], for every
    /// range of [`Report::meta_lags_asked`].
    ///
    /// # Errors
    ///
    /// The first range meta names late or not at all.
    pub fn meta_converges(&self) -> Result<(), String> {
        self.meta_converges_over(self.meta_lags_asked())
    }

    /// [`Report::meta_converges`] with #220's exception taken out: what it would have said of
    /// a right half it excuses. No check calls this; the pins and the plants read it.
    ///
    /// # Errors
    ///
    /// The first live range meta names late or not at all.
    // D-113: §6, #220.
    pub fn meta_converges_without_the_exception(&self) -> Result<(), String> {
        self.meta_converges_over(self.meta_lags_of_live_ranges())
    }

    fn meta_converges_over(&self, lags: Vec<MetaLag>) -> Result<(), String> {
        let seed = self.seed;
        let bound = meta_convergence_bound();
        for lag in lags {
            match lag.lag() {
                Some(took) if took <= bound => {}
                Some(took) => {
                    return Err(format!(
                        "seed {seed}: meta convergence: meta came to name range {} at generation \
                         {} {took:?} after it was owed at {:?}, over {bound:?}",
                        lag.range, lag.generation, lag.due
                    ));
                }
                None => {
                    return Err(format!(
                        "seed {seed}: meta convergence: meta does not name range {} at \
                         generation {} where the run stopped, owed since {:?}",
                        lag.range, lag.generation, lag.due
                    ));
                }
            }
        }
        Ok(())
    }

    /// The last fault's heal read on the admins' clock: where a split's asker's window opens
    /// (D-143), the asker reading its own times on that clock.
    // D-143
    #[must_use]
    pub fn heal_on_the_admins_clock(&self) -> Instant {
        self.checked
            .run
            .node_time(self.admin, self.last_fault_healed)
            .expect("the admins' node is one of the run's")
    }

    /// The askers refused `NoRangeId` that stopped with no answer before their window closed
    /// ([`stops_asking`]): none on any run, an asker refused asking until its window closes
    /// unless an answer ends it first (D-143). A run a check stopped has its heal read where it
    /// stopped, at or before the one the askers were given, so it can only find fewer.
    // D-143
    #[must_use]
    pub fn askers_short_of_their_window(&self) -> Vec<Retried> {
        let heal = self.heal_on_the_admins_clock();
        self.driver
            .retried
            .iter()
            .filter(|retried| {
                let last = retried.changing.last().copied();
                !retried.answered && retried.ended < stops_asking(heal, retried.refused, last)
            })
            .cloned()
            .collect()
    }

    /// The askers [`Report::retries_take_effect`] asks of: on a uniformly scheduled seed whose
    /// ranges 0 and the asked range have a majority, each still asking when the last fault
    /// healed.
    #[must_use]
    pub fn retries_asked(&self) -> Vec<Retried> {
        if !self.checked.uniform() {
            return Vec::new();
        }
        let live = self.checked.ranges_with_a_majority_up();
        if !live.contains(&ROOT_RANGE) {
            return Vec::new();
        }
        self.driver
            .retried
            .iter()
            .filter(|retried| {
                live.contains(&retried.range) && retried.asking_at(self.last_fault_healed)
            })
            .cloned()
            .collect()
    }

    /// What became of the split `retried` asked for ([`SplitFate`]), read off the trace, each
    /// time on the admins' clock, where the asker read its own times. The records' times are
    /// global and that node's clock is skewed and drifts like any other, by up to 50 ms on this
    /// sweep, so the two are compared on one clock: compared across them, 17 of the 76 askers the
    /// correct system's ten thousand seeds ask of read as answered done before their split
    /// applied, which a leader that answers after its own apply never does (PROPOSED D-137).
    // PROPOSED(D-137): the retry takes effect, not only gets an answer.
    #[must_use]
    pub fn split_fate(&self, retried: &Retried) -> SplitFate {
        let cut = user_key(&retried.key);
        let on_the_admins_clock = |at: Instant| {
            self.checked
                .run
                .node_time(self.admin, at)
                .expect("the admins' node is one of the run's")
        };
        let leaves_it_outside = |start: &Bytes, end: &Bytes| !(*start < cut && cut < *end);
        let mut fate = SplitFate::default();
        for record in self.records() {
            match &record.event {
                TraceEvent::RangeSplit { range, key, .. }
                    if *range == retried.range && *key == cut =>
                {
                    fate.applied.get_or_insert(on_the_admins_clock(record.at));
                }
                TraceEvent::RangeDescriptor {
                    range, start, end, ..
                }
                | TraceEvent::RangeCreated {
                    range, start, end, ..
                } if *range == retried.range && leaves_it_outside(start, end) => {
                    fate.outside.get_or_insert(on_the_admins_clock(record.at));
                }
                _ => {}
            }
        }
        // D-237: read from where the asker's time is ([`Retried::took`]).
        let from = retried.refused.max(self.last_fault_healed);
        fate.changing = changing::under_way(self.records(), retried.range)
            .into_iter()
            .map(|(began, over)| {
                let over = over.map_or(retried.ended, on_the_admins_clock);
                let began = on_the_admins_clock(began).max(from);
                over.min(retried.ended).duration_since(began)
            })
            .sum();
        fate
    }

    /// D-092's assertion where a split was refused for want of a range id, per seed: each of
    /// [`Report::retries_asked`] ends on an answer, by which the split it asked for took effect,
    /// or was answered `KeyOutsideSpan` once another split of its range had left its key outside
    /// ([`Report::split_fate`]), within the write bound of the last fault's heal
    /// ([`Retried::took_no_effect`]).
    ///
    /// Until #222 an answer was any but `NoRangeId`, so one that refused the split for another
    /// reason passed; the retry now has to take effect, which `RefusedAfterRefill` breaks
    /// (PROPOSED D-137).
    ///
    /// As first written this check could not fail, and the fix changed two things (#216's review,
    /// B6). The origin: it read `checked.last_heal`, which opens the liveness window past the
    /// driver's drain, so an asker the drain waited for had ended before it and nothing could be
    /// late of it; it now reads [`Report::last_fault_healed`]. The predicate: it asked only that
    /// an asker with no answer be over the bound, and an asker still asking at the heal now has
    /// to end on an answer, however soon it stops. Neither alone is enough: of the 382 seeds of
    /// a thousand that `RefillNotResent` trips by the two together, the new origin with the old
    /// predicate trips 101, and the new predicate with the old origin 96.
    ///
    /// # Errors
    ///
    /// The first asker whose retries took no effect.
    // D-092: answer A; the asker retries.
    // D-113: read from the heal, §8.
    // PROPOSED(D-137): the retry takes effect, not only gets an answer.
    // D-143: the asker asks until its window closes, so "no answer" is past the bound.
    pub fn retries_take_effect(&self) -> Result<(), String> {
        let seed = self.seed;
        let bound = election_max() * LIVENESS_TIMEOUTS;
        for retried in self.retries_asked() {
            let fate = self.split_fate(&retried);
            if let Some(why) = retried.took_no_effect(self.last_fault_healed, bound, fate) {
                return Err(format!("seed {seed}: NoRangeId: {why}"));
            }
        }
        Ok(())
    }

    /// Every `NoRangeId` of the run, read against the trace (D-092's figures).
    #[must_use]
    pub fn no_range_ids(&self) -> Vec<NoRangeId> {
        self.driver
            .no_range_id
            .iter()
            .map(|&(node, at)| {
                let mut restarted = None;
                let mut leased_since_restart = false;
                let mut leased_within = false;
                let mut taken = 0usize;
                let mut block: Option<(u64, u64)> = None;
                let mut seen: BTreeSet<u64> = BTreeSet::new();
                for record in self.records() {
                    match &record.event {
                        TraceEvent::NodeRestarted { node: of } if u64::from(of.get()) == node => {
                            if record.at <= at {
                                restarted = Some(record.at);
                                leased_since_restart = false;
                                taken = 0;
                                block = None;
                            }
                        }
                        TraceEvent::RangeIdsLeased {
                            node: of,
                            first,
                            last,
                            ..
                        } if *of == node => {
                            if record.at <= at {
                                leased_since_restart = true;
                                block = Some((*first, *last));
                            } else if record.at.duration_since(at) <= raft::ELECTION_MIN {
                                leased_within = true;
                            }
                        }
                        TraceEvent::RangeSplit { right, .. }
                            if record.at <= at
                                && seen.insert(*right)
                                && block.is_some_and(|(first, last)| {
                                    first <= *right && *right <= last
                                }) =>
                        {
                            taken += 1;
                        }
                        _ => {}
                    }
                }
                NoRangeId {
                    node,
                    at,
                    restarted,
                    leased_since_restart,
                    leased_within,
                    taken,
                }
            })
            .collect()
    }

    /// The most range ids one block granted over the run gave to splits that took effect:
    /// how near a run comes to spending a block ([`ID_BLOCK`]).
    #[must_use]
    pub fn most_ids_from_one_block(&self) -> usize {
        let mut blocks: Vec<(u64, u64, usize)> = Vec::new();
        let mut seen: BTreeSet<u64> = BTreeSet::new();
        for record in self.records() {
            match &record.event {
                TraceEvent::RangeIdsLeased { first, last, .. }
                    if !blocks.iter().any(|(f, ..)| f == first) =>
                {
                    blocks.push((*first, *last, 0));
                }
                TraceEvent::RangeSplit { right, .. } if seen.insert(*right) => {
                    if let Some(block) = blocks
                        .iter_mut()
                        .find(|(first, last, _)| first <= right && right <= last)
                    {
                        block.2 += 1;
                    }
                }
                _ => {}
            }
        }
        blocks.iter().map(|(.., taken)| *taken).max().unwrap_or(0)
    }

    /// Every refusal's reason names a loss this file knows (#45): one that names none is a
    /// new way to lose state, and is read and named rather than counted as nothing.
    ///
    /// # Errors
    ///
    /// The first reason [`Loss::of`] does not read.
    pub fn losses_are_named(&self) -> Result<(), String> {
        let seed = self.seed;
        for (node, reason) in self.refusals() {
            if Loss::of(&reason).contains(&Loss::Other) {
                return Err(format!(
                    "seed {seed}: node {node}'s refusal names a loss #45's kinds do not: {reason}"
                ));
            }
        }
        Ok(())
    }

    /// The shape, per seed: every bootstrap node created ranges 0, 1 and 2 at its first
    /// start (SHARD.md §2), and nodes 4 and 5 hold what a move brought and nothing else
    /// ([`moves::placements`]).
    ///
    /// # Errors
    ///
    /// What the run did otherwise.
    // D-239: what the two nodes that join may hold.
    pub fn shape(&self) -> Result<(), String> {
        let seed = self.seed;
        // D-280: a change that was sent beside a merge is no move, and brings a node all the same, unless
        // the range refused it.
        let beside = self.driver.beside_merges.iter();
        let changes: Vec<(Instant, u64, u64)> = beside
            .filter_map(|asked| {
                asked.may_have_taken(self.records(), |at| {
                    (self.checked.run.node_time(self.admin, at)).expect("a node of the run")
                })
            })
            .collect();
        moves::placements_with(self.records(), &changes)
            .map_err(|why| format!("seed {seed}: {why}"))?;
        let bootstrapped: BTreeSet<(u64, u64)> = self
            .records()
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::RangeCreated {
                    range,
                    cause: RangeCause::Bootstrap,
                    ..
                } => Some((record.node.map_or(0, |node| u64::from(node.get())), *range)),
                _ => None,
            })
            .collect();
        for node in 1..=BOOTSTRAP {
            for range in [ROOT_RANGE, META_RANGE, FIRST_RANGE] {
                if !bootstrapped.contains(&(node, range)) {
                    return Err(format!(
                        "seed {seed}: bootstrap node {node} traced no bootstrap creation of \
                         range {range}"
                    ));
                }
            }
        }
        Ok(())
    }

    /// Whether every operator of a move could do its work: its socket held, and what it read
    /// decoded. What became of the move is no matter of this ([`DriverStats::moves`]).
    ///
    /// # Errors
    ///
    /// The first that failed, and how.
    // D-239
    pub fn operators_worked(&self) -> Result<(), String> {
        let seed = self.seed;
        for fate in &self.driver.moves {
            if let moves::Last::Failed(why) = &fate.last {
                return Err(format!(
                    "seed {seed}: the operator of the move {:?} failed: {why}",
                    fate.drawn
                ));
            }
        }
        Ok(())
    }

    /// The drawn moves that have no end in this run, which was not stopped, each with its reason:
    /// too few voters of its range can elect a leader, or the run was over inside the bound on a
    /// move, or its operator had no time to begin it.
    ///
    /// # Errors
    ///
    /// The first that was begun and has no such reason.
    // D-239
    pub fn moves_without_an_end(&self) -> Result<Vec<moves::Unended>, String> {
        moves::unended(self).map_err(|why| format!("seed {}: {why}", self.seed))
    }

    /// What the run reached of the harder situations of SHARD.md §12 ([`reached::Reached`]), and
    /// how the change of its range's voters stood for each split that was refused for one.
    #[must_use]
    pub fn reached(&self) -> (reached::Reached, Vec<reached::Phase>) {
        let reached = reached::Reached::of(self.records());
        let clock = |at: Instant| {
            (self.checked.run.node_time(self.admin, at)).expect("the admins' node is the run's")
        };
        let refused = (self.driver.while_changing.iter())
            .map(|(range, node, at)| reached.phase_at(*range, *node, *at, clock))
            .collect();
        (reached, refused)
    }

    /// Whether a move of this run passes only because a voter that holds no replica of the range
    /// votes for nobody (#220): the bound on a move, or [`Report::moves_without_an_end`], would name
    /// it if that voter counted, as it does for the other checks about time. No check of a run reads
    /// this. A sweep holds the number of such seeds down, so that the reading hides no fault.
    ///
    /// # Errors
    ///
    /// The run's own violation, where a move of it does not pass.
    // D-239
    pub fn moves_let_go(&self) -> Result<bool, String> {
        let unended = self.moves_without_an_end()?;
        Ok(unended.contains(&moves::Unended::Placeholders)
            || ananke_shard::invariants::move_bound_counting_placeholders(self.records()).is_err())
    }

    /// Check 13 of SHARD.md §8 over the whole run: a leader counts a new voter only once the
    /// voter's store has its log. It goes by the answers that reached the leader's node
    /// ([`crate::answers::judged`]). The watch over the run is given none, so it does not ask this.
    /// Also how many new voters the check had to judge, and by how many answers.
    ///
    /// # Errors
    ///
    /// The first violation, naming the seed.
    // D-237: by the answers. D-239: of the voters that a move brings.
    pub fn new_voters(&self) -> Result<IncomingJudged, String> {
        let servers = usize::try_from(raft::SERVERS).expect("small");
        let checker = Checker::for_membership(servers, RaftConfig::default().election_ticks.0);
        let checker = crate::judging(checker, self.variants);
        let checker = crate::answers::judged(checker, self.records());
        match checker.verdict() {
            Ok(()) => Ok(checker.incoming_judged()),
            Err(violation) => Err(format!("seed {}: {violation}", self.seed)),
        }
    }

    /// The run's verdict: the raft sweep's checks over this trace, its write bound per
    /// range the run ended with (`raft::Report::check_by_final_range`), then the shape, the
    /// meta convergence bound, D-092's retries, a reason for each move without an end and #45's
    /// kinds, then that no server voted after it lost its store
    /// (`raft::Report::no_vote_after_a_loss`, D-212) or held more reads than its clients can have in
    /// flight with it and did not answer them (D-289), and last that every new voter had caught up
    /// ([`Self::new_voters`]).
    ///
    /// # Errors
    ///
    /// The first violation, naming the seed.
    pub fn check(&self) -> Result<(), String> {
        self.check_counting().map(|_| ())
    }

    /// What the directed runs hold a merge to (`sim/merge.rs`), over this run's trace: check 12 and check
    /// 22's clause on a merge, on each replica that took one, and the rule on who may end an attempt. And the
    /// run's half of the order of the bounds ([`merges::over_after_the_heal`]).
    // D-280
    fn merges_hold(&self) -> Result<(), String> {
        if self.schedule.merges.is_empty() {
            return Ok(());
        }
        let records = &self.checked.records;
        let taken = merges_of(records);
        taken
            .verdict()
            .and_then(|()| taken.change_verdict())
            .and_then(|()| proposals(records).verdict())
            .map_err(|violation| format!("seed {}: {violation}", self.seed))?;
        // A run that a check stopped did not come to its last heal.
        if self.checked.stopped.is_some() {
            return Ok(());
        }
        merges::over_after_the_heal(&self.checked, self.last_fault_healed)
            .map_err(|why| format!("seed {}: {why}", self.seed))
    }

    /// [`Self::check`], and what its last check had to judge ([`Self::new_voters`]).
    ///
    /// # Errors
    ///
    /// The first violation, naming the seed.
    // D-239
    pub fn check_counting(&self) -> Result<IncomingJudged, String> {
        self.checked.check_by_final_range()?;
        self.shape()?;
        self.operators_worked()?;
        if self.checked.stopped.is_none() {
            self.meta_converges()?;
            self.retries_take_effect()?;
            self.moves_without_an_end()?;
            // D-289: the run allows the reads of its bursts too. This keeps what the clients' number says.
            waiting::are_answered(&self.checked.records, READS_OUTSTANDING)
                .map_err(|violation| format!("seed {}: {violation}", self.seed))?;
        }
        self.merges_hold()?;
        self.losses_are_named()?;
        self.checked.no_vote_after_a_loss()?;
        // D-266
        crate::manifests_behind_the_log(&self.checked.records)
            .map_err(|violation| format!("seed {}: {violation}", self.seed))?;
        self.new_voters()
    }
}

#[cfg(test)]
mod tests {
    //! The readings' reasoning on records written by hand, one shape each.

    use ananke_env::{MetaDescriptor, RangeRemovedCause, RemovalKept};

    use super::*;

    fn at(ms: u64) -> Instant {
        Instant::from_nanos(ms * 1_000_000)
    }

    fn record(ms: u64, node: u32, event: TraceEvent) -> TraceRecord {
        TraceRecord {
            at: at(ms),
            decided: at(ms),
            node: Some(NodeId::new(node)),
            event,
        }
    }

    fn descriptor(ms: u64, range: u64, span: (&str, &str), generation: u64) -> TraceRecord {
        record(
            ms,
            1,
            TraceEvent::RangeDescriptor {
                range,
                index: ms,
                applied: ms,
                start: Bytes::copy_from_slice(span.0.as_bytes()),
                end: Bytes::copy_from_slice(span.1.as_bytes()),
                generation,
                voters: vec![1, 2, 3],
                state: RangeState::Live,
            },
        )
    }

    fn meta(ms: u64, index: u64, range: u64, span: (&str, &str), generation: u64) -> TraceRecord {
        let (start, end) = (
            Bytes::copy_from_slice(span.0.as_bytes()),
            Bytes::copy_from_slice(span.1.as_bytes()),
        );
        record(
            ms,
            1,
            TraceEvent::MetaApplied {
                index,
                descriptors: vec![MetaDescriptor {
                    range,
                    start: start.clone(),
                    end: end.clone(),
                    generation,
                    voters: vec![1, 2, 3],
                    won: vec![(start, end)],
                }],
            },
        )
    }

    /// The watch over a run asks check 15 at every look: a leader's three voters let the run go
    /// on, and two in their place stop it.
    // D-168
    #[test]
    fn the_watch_stops_a_run_whose_leader_is_left_with_two_voters() {
        let mut sim = Sim::new(SimConfig::new(0));
        let node = sim.add_node();
        let env = sim.env(node);
        let holds = |voters: &[u64]| {
            env.trace(TraceEvent::RaftConfig {
                server: 1,
                range: FIRST_RANGE,
                index: 1,
                old: voters.to_vec(),
                new: Vec::new(),
                joint: false,
                learners: Vec::new(),
            });
        };
        let mut watch = Watch::new(Variants::default(), true);
        holds(&[1, 2, 3]);
        env.trace(TraceEvent::RaftLeader {
            server: 1,
            range: FIRST_RANGE,
            term: 1,
            last_index: 1,
        });
        watch.look(&sim);
        assert_eq!(watch.checks.stopped, None);
        holds(&[1, 2]);
        watch.look(&sim);
        let why = watch.checks.stopped.expect("two voters are too few");
        assert!(why.starts_with("replication factor: "), "{why}");
    }

    /// D-092's asker read from the last fault's heal, on what #216's review found the check
    /// could not say when it was read from the liveness window's start.
    // D-113: read from the heal, §8.
    #[test]
    fn an_askers_retries_are_asked_of_from_the_heal() {
        let (heal, bound) = (at(5000), Duration::from_secs(2));
        let asker = |refused, ended, answered| Retried {
            range: 2,
            key: Bytes::from_static(b"k05"),
            refused: at(refused),
            ended: at(ended),
            answered,
            refusal: None,
            changing: Vec::new(),
        };
        // The split applied as its answer came, so what is read here is the answer and its
        // time (PROPOSED D-137).
        let no_effect = |of: Retried| {
            let fate = SplitFate {
                applied: Some(of.ended),
                outside: Some(of.ended),
                changing: Duration::ZERO,
            };
            of.took_no_effect(heal, bound, fate)
        };
        assert_eq!(no_effect(asker(4900, 5300, true)), None, "answered in time");
        assert_eq!(
            no_effect(asker(4900, 7000, true)),
            None,
            "the bound is inclusive"
        );
        // An asker that stopped before the heal made no retry after it, however it ended.
        assert_eq!(no_effect(asker(3000, 4900, false)), None);
        assert_eq!(no_effect(asker(3000, 4900, true)), None);
        // Still asking at the heal, and it stopped with no answer: the check's whole point.
        let why = no_effect(asker(4900, 5300, false)).expect("no answer");
        assert!(why.contains("with no answer"), "{why}");
        // Refused only after the heal, and it never got one.
        let why = no_effect(asker(5500, 5900, false)).expect("no answer");
        assert!(why.contains("with no answer"), "{why}");
        // Answered too late: from the heal for one refused before it...
        let why = no_effect(asker(4900, 7001, true)).expect("over the bound");
        assert!(why.contains("over 2s"), "{why}");
        // ...and from its refusal for one refused after it.
        assert_eq!(no_effect(asker(6000, 7900, true)), None);
        let why = no_effect(asker(6000, 8001, true)).expect("over the bound");
        assert!(why.contains("over 2s"), "{why}");
    }

    /// D-092's "the same asker's retry ... takes effect" (issue #222): an answer is not
    /// enough, the split it asked for has to have applied by then, or, answered
    /// `KeyOutsideSpan`, to have been left impossible by another split of its range. The
    /// reading that took any answer but `NoRangeId` passed each of the first three cases.
    // PROPOSED(D-137): the retry takes effect, not only gets an answer.
    #[test]
    fn an_askers_retry_has_to_take_effect_and_not_only_be_answered() {
        let (heal, bound) = (at(5000), Duration::from_secs(2));
        let asker = |ended, refusal| Retried {
            range: 2,
            key: Bytes::from_static(b"k05"),
            refused: at(4900),
            ended: at(ended),
            answered: true,
            refusal,
            changing: Vec::new(),
        };
        let fate = |applied: Option<u64>, outside: Option<u64>| SplitFate {
            applied: applied.map(at),
            outside: outside.map(at),
            changing: Duration::ZERO,
        };
        let not_live = asker(5300, Some(SplitRefusal::NotLive));
        let why = not_live
            .took_no_effect(heal, bound, fate(None, None))
            .expect("refused for another reason, the split never applied");
        assert!(
            why.contains("answered `not-live`") && why.contains("took no effect"),
            "{why}"
        );
        // A wrong reason stays wrong where another split had left the key outside: only the
        // true one, `KeyOutsideSpan`, is read as final.
        assert!(
            not_live
                .took_no_effect(heal, bound, fate(None, Some(5100)))
                .is_some()
        );
        // A split that applied only after the asker had its answer did not take effect by it.
        let done = asker(5300, None);
        let why = done
            .took_no_effect(heal, bound, fate(Some(5301), Some(5301)))
            .expect("applied after the answer");
        assert!(why.contains("answered `done`"), "{why}");
        // Done, the split applied before the answer: the retry took effect.
        assert_eq!(
            done.took_no_effect(heal, bound, fate(Some(5200), Some(5200))),
            None
        );
        // `KeyOutsideSpan` to an asker that asked anew after its split landed: an answer that
        // follows from the split's effect (seed 992).
        let outside = asker(5300, Some(SplitRefusal::KeyOutsideSpan));
        assert_eq!(
            outside.took_no_effect(heal, bound, fate(Some(5100), Some(5100))),
            None
        );
        // `KeyOutsideSpan` where a split of the range at another key landed first and left the
        // key outside: the split asked for can no longer take effect, and the answer is true
        // (seeds 1032 and 3181 of the correct system's ten thousand).
        assert_eq!(
            outside.took_no_effect(heal, bound, fate(None, Some(5250))),
            None
        );
        // The same refusal where the trace shows the key still inside, and no split, is none.
        assert!(
            outside
                .took_no_effect(heal, bound, fate(None, None))
                .is_some()
        );
        assert!(
            outside
                .took_no_effect(heal, bound, fate(None, Some(5301)))
                .is_some(),
            "left outside only after the answer"
        );
        // Still not asked: an asker that stopped before the heal, however it ended.
        assert_eq!(
            asker(4950, Some(SplitRefusal::NotLive)).took_no_effect(heal, bound, fate(None, None)),
            None
        );
        // And the bound still holds of one that took effect.
        let late = asker(7001, None);
        let why = late
            .took_no_effect(heal, bound, fate(Some(7000), Some(7000)))
            .expect("over the bound");
        assert!(why.contains("over 2s"), "{why}");
    }

    fn split_at_k04(ms: u64, index: u64) -> TraceRecord {
        record(
            ms,
            2,
            TraceEvent::RangeSplit {
                range: PARENT,
                right: RIGHT,
                key: user_key(b"k04"),
                index,
            },
        )
    }

    // PROPOSED(D-151): hold D-137's reading of a retry left outside its range.
    // PROPOSED(D-137)
    #[test]
    fn a_split_at_another_key_leaves_the_asker_outside_before_its_answer() {
        let left = |ms, end: &[u8], generation, index| {
            record(
                ms,
                2,
                TraceEvent::RangeDescriptor {
                    range: PARENT,
                    index,
                    applied: index,
                    start: user_key(b"k00"),
                    end: user_key(end),
                    generation,
                    voters: vec![1, 2, 3],
                    state: RangeState::Live,
                },
            )
        };
        let report = report_over(
            vec![
                left(1000, b"k09", 1, SPLIT_AT - 1),
                split_at_k04(1100, SPLIT_AT),
                left(1100, b"k04", 2, SPLIT_AT),
                left(1200, b"k03", 3, SPLIT_AT + 1),
            ],
            0,
        );
        let on_admin = |ms| report.checked.run.node_time(report.admin, at(ms)).unwrap();
        let asker = Retried {
            range: PARENT,
            key: Bytes::from_static(b"k05"),
            refused: on_admin(1050),
            ended: on_admin(1150),
            answered: true,
            refusal: Some(SplitRefusal::KeyOutsideSpan),
            changing: Vec::new(),
        };
        let fate = report.split_fate(&asker);
        assert_eq!(fate.applied, None, "the split at k05 never applied");
        assert_eq!(fate.outside, Some(on_admin(1100)));
        assert_eq!(
            asker.took_no_effect(
                report.last_fault_healed,
                election_max() * LIVENESS_TIMEOUTS,
                fate
            ),
            None
        );
    }

    // PROPOSED(D-151): a grant on range 0 can precede the refusal at its holder (D-113 §8).
    // PROPOSED(D-137): the retry applies before its answer.
    #[test]
    fn a_grant_can_precede_the_empty_block_refusal_and_the_retry_can_take_effect() {
        use ananke_shard::system::LeaseRecord;

        let lease = LeaseRecord {
            run: 7,
            first: RIGHT,
            last: RIGHT + ID_BLOCK - 1,
        };
        let answer = RangedResponse {
            range: RangeId(ROOT_RANGE),
            response: ananke_raft::client::Response {
                client: ananke_shard::server::meta_client(ServerId(2)),
                seq: lease.run + 1,
                reply: Reply::Outcome(Outcome::Value(Some(lease.encode()))),
            },
        }
        .encode();
        let len = answer.len();
        let id = ananke_env::MessageId::new(7);
        let mut report = report_over(
            vec![
                recovered(900, 1, ROOT_RANGE, RecoveredAs::Neither),
                record(
                    950,
                    2,
                    TraceEvent::NodeRestarted {
                        node: NodeId::new(2),
                    },
                ),
                recovered(970, 2, PARENT, RecoveredAs::Neither),
                record(
                    1050,
                    1,
                    TraceEvent::RangeIdsLeased {
                        node: 2,
                        run: lease.run,
                        first: lease.first,
                        last: lease.last,
                        index: SPLIT_AT + 1,
                    },
                ),
                record(
                    1070,
                    1,
                    TraceEvent::MessageSent {
                        id,
                        from: server_addr(1),
                        to: server_addr(2),
                        payload: answer.into(),
                    },
                ),
                record(
                    1250,
                    2,
                    TraceEvent::MessageDelivered {
                        id,
                        from: server_addr(1),
                        to: server_addr(2),
                        len,
                        dup: false,
                    },
                ),
                split_at_k04(1300, SPLIT_AT + 1),
            ],
            0,
        );
        let on_admin = |instant| report.checked.run.node_time(report.admin, instant).unwrap();
        let refused = on_admin(at(1150));
        let retry = Retried {
            range: PARENT,
            key: Bytes::from_static(b"k04"),
            refused,
            ended: on_admin(at(1350)),
            answered: true,
            refusal: None,
            changing: Vec::new(),
        };
        let delivery = report
            .records()
            .iter()
            .find(|record| {
                matches!(record.event, TraceEvent::MessageDelivered { id: got, to, .. }
                if got == id && to == server_addr(2))
            })
            .expect("node 2 receives the grant");
        let landed = on_admin(delivery.at);
        let applied = report
            .split_fate(&retry)
            .applied
            .expect("the retry splits at k04");
        assert!(
            refused < landed && landed < applied,
            "the grant must land after the refusal and before the retry splits"
        );
        report.driver.no_range_id = vec![(2, refused)];
        report.driver.retried = vec![retry.clone()];
        assert_eq!(
            report.no_range_ids(),
            vec![NoRangeId {
                node: 2,
                at: refused,
                restarted: Some(at(950)),
                leased_since_restart: true,
                leased_within: false,
                taken: 0,
            }]
        );
        assert_eq!(
            report.retries_asked(),
            vec![retry],
            "D-092 checks this asker"
        );
        report
            .retries_take_effect()
            .expect("the retry applied before its answer");
    }

    /// Range 2 over `[a, z)` split at `m`: 19 is `[m, z)`, both at generation 2.
    fn split() -> Vec<TraceRecord> {
        vec![
            descriptor(1, 2, ("a", "z"), 1),
            meta(1, 0, 2, ("a", "z"), 1),
            descriptor(100, 2, ("a", "m"), 2),
            descriptor(100, 19, ("m", "z"), 2),
        ]
    }

    fn lag_of(lags: &[MetaLag], range: u64) -> Option<Duration> {
        lags.iter()
            .find(|lag| lag.range == range)
            .expect("a lag")
            .lag()
    }

    #[test]
    fn meta_names_a_descriptor_from_the_apply_that_covers_its_whole_span() {
        let mut records = split();
        records.extend([
            meta(110, 1, 2, ("a", "m"), 2),
            meta(150, 2, 19, ("m", "z"), 2),
        ]);
        let lags = meta_lags_of(&records, at(120));
        // Named before it was owed is no lag; named after it is the difference.
        assert_eq!(lag_of(&lags, 2), Some(Duration::ZERO));
        assert_eq!(lag_of(&lags, 19), Some(Duration::from_millis(30)));
        // Owed from the descriptor's first statement where that is after the heal.
        let lags = meta_lags_of(&records, at(50));
        assert_eq!(lag_of(&lags, 19), Some(Duration::from_millis(50)));
    }

    #[test]
    fn meta_that_names_part_of_a_span_or_an_older_generation_does_not_name_it() {
        let mut records = split();
        records.push(meta(110, 1, 19, ("m", "t"), 2));
        assert_eq!(
            lag_of(&meta_lags_of(&records, at(100)), 19),
            None,
            "part of it"
        );
        let mut records = split();
        records.push(meta(110, 1, 19, ("m", "z"), 1));
        assert_eq!(lag_of(&meta_lags_of(&records, at(100)), 19), None, "older");
    }

    /// What `MetaOverwritesByArrival` does to meta: an update that wins a span a newer
    /// record held ends the naming, so the descriptor reads as not named where the run stops.
    #[test]
    fn an_update_that_overwrites_a_named_descriptor_ends_its_naming() {
        let mut records = split();
        records.extend([
            meta(110, 1, 2, ("a", "m"), 2),
            meta(120, 2, 19, ("m", "z"), 2),
            meta(130, 3, 2, ("a", "z"), 1),
        ]);
        let lags = meta_lags_of(&records, at(100));
        assert_eq!(lag_of(&lags, 2), None);
        assert_eq!(lag_of(&lags, 19), None);
        // And a later resend of the right update names it from there.
        records.push(meta(140, 4, 19, ("m", "z"), 2));
        assert_eq!(
            lag_of(&meta_lags_of(&records, at(100)), 19),
            Some(Duration::from_millis(40))
        );
    }

    /// A replica behind, applying an index already folded, moves nothing: first apply of
    /// each index, as check 16's fold reads it.
    #[test]
    fn a_lagging_replicas_apply_of_an_index_already_folded_moves_nothing() {
        let mut records = split();
        records.extend([
            meta(110, 1, 2, ("a", "m"), 2),
            meta(120, 2, 19, ("m", "z"), 2),
            meta(130, 0, 2, ("a", "z"), 1),
        ]);
        let lags = meta_lags_of(&records, at(100));
        assert_eq!(lag_of(&lags, 2), Some(Duration::from_millis(10)));
        assert_eq!(lag_of(&lags, 19), Some(Duration::from_millis(20)));
    }

    /// The bound's lateness arm, read from the last fault's heal (PROPOSED D-150, #231). Range 2
    /// splits into 2 and 19 before the heal at [`HEAL`]; meta names the left half 100 ms after
    /// the heal and the right half 2.5 s after it, over the 2 s bound. The driver's drain opens
    /// the liveness window 3 s past the heal, and read from there, as the bound read it until
    /// #231, meta named 19 before it was owed: a lag of zero, and the bound passes. One named at
    /// the bound itself is in time and one named a millisecond past it is late, so the threshold
    /// is held from both sides. A descriptor first stated after the heal, in the drain or once the
    /// window is open, is owed from its statement; named a millisecond past the bound, it is late.
    /// One run of seed 0 carries every case, its trace replaced each time.
    // PROPOSED(D-150): the lateness read from the last fault's heal, not the drain's end (#231).
    #[test]
    fn meta_naming_a_descriptor_over_the_bound_after_the_last_faults_heal_trips_the_bound() {
        const DRAIN: u64 = 3000;
        // Ranges 1, 2 and 19, each with a majority up: the bound asks of 2 and 19, if meta has one.
        let led = |ms, range| {
            record(
                ms,
                1,
                TraceEvent::RaftLeader {
                    server: 1,
                    range,
                    term: 1,
                    last_index: 0,
                },
            )
        };
        let mut before = vec![led(1, META_RANGE), led(1, 2), led(1, 19)];
        before.extend(split());
        before.push(meta(HEAL + 100, 1, 2, ("a", "m"), 2));
        let right_named_at = |named: u64| {
            let mut records = before.clone();
            records.push(meta(named, 2, 19, ("m", "z"), 2));
            records
        };
        let mut report = report_over(right_named_at(HEAL + 2500), DRAIN);
        assert!(report.checked.uniform(), "seed 0 is uniformly scheduled");
        assert_eq!(
            report.checked.last_heal,
            at(HEAL + DRAIN),
            "the window opens past the drain"
        );
        let asked: Vec<u64> = report.meta_lags_asked().iter().map(|l| l.range).collect();
        assert_eq!(asked, vec![2, 19], "both halves asked of");

        // From the last fault's heal: 19 named 2.5 s after it was owed, and the bound trips.
        let tripped = report
            .meta_converges()
            .expect_err("meta named range 19 2.5 s after the last fault's heal");
        assert!(
            tripped.contains("meta came to name range 19 at generation 2 2.5s after it was owed"),
            "the lateness arm: {tripped}"
        );
        let lags = report.meta_lags();
        assert_eq!(lag_of(&lags, 2), Some(Duration::from_millis(100)));
        assert_eq!(lag_of(&lags, 19), Some(Duration::from_millis(2500)));

        // From the drain's end, as before #231: named before it was owed, so no lag, and the
        // bound passes the same trace.
        let from_the_window = meta_lags_of(report.records(), report.checked.last_heal);
        assert_eq!(lag_of(&from_the_window, 19), Some(Duration::ZERO));
        assert_eq!(report.meta_converges_over(from_the_window), Ok(()));

        // Named at the bound itself, measured from the heal: in time.
        report.checked.records = right_named_at(HEAL + 2000).into();
        assert_eq!(
            lag_of(&report.meta_lags(), 19),
            Some(meta_convergence_bound())
        );
        assert_eq!(report.meta_converges(), Ok(()));

        // A millisecond past the bound: late. With the case above, this holds the threshold to
        // the millisecond: a tolerance of 1 ms or more added to the comparison fails here.
        report.checked.records = right_named_at(HEAL + 2001).into();
        let over = report
            .meta_converges()
            .expect_err("meta named range 19 a millisecond past the bound");
        assert!(
            over.contains("meta came to name range 19 at generation 2 2.001s after it was owed"),
            "the lateness arm: {over}"
        );

        // A right half first stated after the heal is owed from its statement, not the heal.
        let stated_at = |stated: u64, named: u64| {
            let mut records = before.clone();
            records.extend([
                descriptor(stated, 19, ("m", "t"), 3),
                descriptor(stated, 20, ("t", "z"), 3),
                led(stated + 1, 20),
                meta(stated + 100, 2, 19, ("m", "t"), 3),
                meta(named, 3, 20, ("t", "z"), 3),
            ]);
            records
        };
        report.checked.records = stated_at(HEAL + 1500, HEAL + 3200).into();
        assert_eq!(
            lag_of(&report.meta_lags(), 20),
            Some(Duration::from_millis(1700)),
            "named 3.2 s past the heal, 1.7 s past its first statement 1.5 s past the heal"
        );
        assert_eq!(report.meta_converges(), Ok(()));

        // Named a millisecond past the bound from its statement: late. The bound asks 20 though
        // it was first stated after the heal, so an asked set that left such a descriptor out
        // fails here, where the case above passes either way.
        report.checked.records = stated_at(HEAL + 1500, HEAL + 3501).into();
        let late = report
            .meta_converges()
            .expect_err("meta named range 20 a millisecond past the bound from its statement");
        assert!(
            late.contains("meta came to name range 20 at generation 3 2.001s after it was owed"),
            "the lateness arm: {late}"
        );

        // Stated 3.1 s past the heal, after the window opens, and named a millisecond past the
        // bound from there: late too. An asked set cut off between the two statements, as at the
        // heal plus the bound or at the window's start, keeps 20 above and fails here.
        report.checked.records = stated_at(HEAL + DRAIN + 100, HEAL + DRAIN + 2101).into();
        let late = report
            .meta_converges()
            .expect_err("meta named range 20 a millisecond past the bound, stated in the window");
        assert!(
            late.contains("meta came to name range 20 at generation 3 2.001s after it was owed"),
            "the lateness arm: {late}"
        );
    }

    // --- #220's exception to the meta convergence bound, one condition each. Range 2 splits at
    // index 50 into 19, and the heal is at 1 000 ms.

    const PARENT: u64 = 2;
    const SPLIT_AT: u64 = 50;
    const RIGHT: u64 = 19;
    const HEAL: u64 = 1000;

    fn created(ms: u64, node: u32, range: u64) -> TraceRecord {
        record(
            ms,
            node,
            TraceEvent::RangeCreated {
                range,
                cause: RangeCause::Split,
                parent: None,
                start: Bytes::from_static(b"m"),
                end: Bytes::from_static(b"z"),
                generation: 2,
                voters: vec![1, 2, 3],
                floor_index: 0,
                floor_term: 0,
                incarnation: 1,
            },
        )
    }

    fn applied_the_split(ms: u64, node: u32) -> TraceRecord {
        record(
            ms,
            node,
            TraceEvent::RangeSplit {
                range: PARENT,
                right: RIGHT,
                key: Bytes::from_static(b"m"),
                index: SPLIT_AT,
            },
        )
    }

    fn installed(ms: u64, node: u32, range: u64, last_index: u64) -> TraceRecord {
        record(
            ms,
            node,
            TraceEvent::RaftSnapshot {
                server: u64::from(node),
                range,
                last_index,
                last_term: 1,
                taken: false,
            },
        )
    }

    fn led(ms: u64, node: u32) -> TraceRecord {
        record(
            ms,
            node,
            TraceEvent::RaftLeader {
                server: u64::from(node),
                range: RIGHT,
                term: 2,
                last_index: 60,
            },
        )
    }

    fn stepped_down(ms: u64, node: u32) -> TraceRecord {
        record(
            ms,
            node,
            TraceEvent::RaftTerm {
                server: u64::from(node),
                range: RIGHT,
                term: 3,
                role: "follower",
                received: None,
            },
        )
    }

    fn refused(ms: u64, node: u32) -> TraceRecord {
        record(
            ms,
            node,
            TraceEvent::RaftRefused {
                server: u64::from(node),
                reason: "dropped tables [4]".to_owned(),
            },
        )
    }

    // D-142
    fn reseeded(ms: u64, node: u32, range: u64) -> TraceRecord {
        record(
            ms,
            node,
            TraceEvent::RaftReseeded {
                server: u64::from(node),
                range,
            },
        )
    }

    // D-142
    fn recovered(ms: u64, node: u32, range: u64, state: RecoveredAs) -> TraceRecord {
        record(
            ms,
            node,
            TraceEvent::RaftRecovered {
                server: u64::from(node),
                range,
                term: 1,
                applied: SPLIT_AT,
                last_index: SPLIT_AT,
                incarnation: 2,
                state,
            },
        )
    }

    /// The right half as a split's apply on `node` makes it, naming its parent, as the node
    /// traces it: what D-130's rule reads.
    // D-142
    fn made_by_the_split(ms: u64, node: u32) -> TraceRecord {
        let mut made = created(ms, node, RIGHT);
        if let TraceEvent::RangeCreated { parent, .. } = &mut made.event {
            *parent = Some(PARENT);
        }
        made
    }

    /// `range` as an install makes it on `node`, which was re-seeded: quarantined by its own
    /// statement (D-109 §2).
    // D-214
    fn given(ms: u64, node: u32, range: u64) -> [TraceRecord; 2] {
        let mut made = created(ms, node, range);
        if let TraceEvent::RangeCreated { cause, .. } = &mut made.event {
            *cause = RangeCause::Snapshot;
        }
        [made, reseeded(ms, node, range)]
    }

    /// D-130's shape on `node`: its replica of the parent re-seeded and so quarantined, the
    /// split's apply making the right half on it, and the right half stated quarantined after.
    // D-142
    fn made_under_d130(ms: u64, node: u32) -> [TraceRecord; 4] {
        [
            reseeded(ms, node, PARENT),
            applied_the_split(ms + 1, node),
            made_by_the_split(ms + 1, node),
            reseeded(ms + 2, node, RIGHT),
        ]
    }

    /// The right half's descriptor at a later generation, with `voters`.
    // D-142
    fn voters_of_the_right_half(ms: u64, voters: &[u64]) -> TraceRecord {
        record(
            ms,
            1,
            TraceEvent::RangeDescriptor {
                range: RIGHT,
                index: ms,
                applied: ms,
                start: Bytes::from_static(b"m"),
                end: Bytes::from_static(b"z"),
                generation: 3,
                voters: voters.to_vec(),
                state: RangeState::Live,
            },
        )
    }

    /// `node` was told that `range` has left it at generation `excluded_at`, and removed its
    /// replica.
    fn left(ms: u64, node: u32, range: u64, excluded_at: u64) -> TraceRecord {
        let event = TraceEvent::RangeRemoved {
            range,
            generation: 2,
            incarnation: 1,
            cause: RangeRemovedCause::Collected,
            kept: Some(RemovalKept {
                seq: 1,
                excluded_at,
                term: 2,
                vote: None,
            }),
        };
        record(ms, node, event)
    }

    /// `node` starts, and states the ranges that it holds and those that it has left, each with the
    /// generation at which it did.
    fn starts(ms: u64, node: u32, ranges: &[u64], departed: &[(u64, u64)]) -> TraceRecord {
        let event = TraceEvent::RangesRestated {
            ranges: ranges.to_vec(),
            run: 1,
            departed: departed.to_vec(),
        };
        record(ms, node, event)
    }

    /// The parent on every node; node 2 applied the split and alone holds the right half; and
    /// nodes 1 and 3 reached the split by an install, so they never apply it.
    fn wedged() -> Vec<TraceRecord> {
        vec![
            created(1, 1, PARENT),
            created(1, 2, PARENT),
            created(1, 3, PARENT),
            applied_the_split(10, 2),
            created(10, 2, RIGHT),
            installed(20, 1, PARENT, 60),
            installed(20, 3, PARENT, 60),
        ]
    }

    fn read_impaired(
        records: &[TraceRecord],
        impaired: &BTreeMap<u64, BTreeSet<u64>>,
    ) -> RightHalf {
        right_halves_of(records, at(HEAL), impaired)
            .remove(&RIGHT)
            .expect("a right half")
    }

    fn read(records: &[TraceRecord]) -> RightHalf {
        read_impaired(records, &BTreeMap::new())
    }

    fn past(to: u64) -> Stuck {
        Stuck::ParentPastTheSplit(to)
    }

    /// The shape the owner excused, each of its parts read: without this case the ones below
    /// could pass on a fold that excuses nothing. With no other voter the exception as it stood
    /// before the owner's ruling of 2026-11-15 excuses it, so D-142's reading is not what does.
    #[test]
    fn a_right_half_with_no_possible_majority_is_excused() {
        let half = read(&wedged());
        assert_eq!((half.parent, half.split), (PARENT, SPLIT_AT));
        assert_eq!(half.able, BTreeSet::from([2]));
        assert_eq!(half.stuck, BTreeMap::from([(1, past(60)), (3, past(60))]));
        assert!(half.others.is_empty());
        assert_eq!((half.led_since_heal, half.leader_at_end), (0, None));
        assert!(half.excused());
        // D-142
        assert!(
            !half.excused_by_the_quarantine(),
            "excused with no other voter, as before the ruling"
        );
    }

    /// #220's own shape is asked again, since each of its placeholders votes, and so it is where
    /// one of the two lost its store. Where both did, or where one did and the other had left the
    /// range, nobody can be elected and the exception stands. A range that nobody holds elects
    /// nobody, whoever votes.
    // D-251
    #[test]
    fn the_exception_ends_where_the_placeholders_votes_make_a_majority() {
        let with = |more: &[TraceRecord]| read(&[&wedged()[..], more].concat());
        let half = with(&[]);
        assert_eq!(half.voting, BTreeSet::from([1, 3]));
        assert!(half.excused() && half.can_elect() && !half.still_excused());
        let half = with(&[refused(30, 1)]);
        assert_eq!(half.voting, BTreeSet::from([3]));
        assert!(half.excused() && half.can_elect() && !half.still_excused());
        let half = with(&[refused(30, 1), refused(31, 3)]);
        assert_eq!((half.able.len(), half.voting.len()), (1, 0));
        assert!(half.still_excused(), "two stores lost");
        let half = with(&[refused(30, 1), left(31, 3, RIGHT, 9)]);
        assert!(half.voting.is_empty() && half.still_excused(), "it left");
        let half = with(&[refused(30, 2)]);
        assert_eq!(half.voting, BTreeSet::from([1, 3]));
        assert!(half.able.is_empty() && !half.can_elect(), "no replica left");
    }

    /// A child of a wedged parent: its voters hold no replica of the parent, so nothing there can
    /// apply the split that would initialise them. The install exactly at the split counts, and
    /// an install below it does not.
    #[test]
    fn a_placeholder_that_holds_no_parent_or_a_parent_at_the_split_by_an_install_is_stuck() {
        let records = [
            created(1, 2, PARENT),
            applied_the_split(10, 2),
            created(10, 2, RIGHT),
        ];
        let half = read(&records);
        assert_eq!(
            half.stuck,
            BTreeMap::from([(1, Stuck::NoParent), (3, Stuck::NoParent)])
        );
        assert!(half.excused());

        let mut records = wedged();
        records[5] = installed(20, 1, PARENT, SPLIT_AT);
        assert_eq!(read(&records).stuck[&1], past(SPLIT_AT));
        assert!(read(&records).excused());
        records[5] = installed(20, 1, PARENT, SPLIT_AT - 1);
        let half = read(&records);
        assert_eq!(half.others, BTreeSet::from([1]), "it will apply the split");
        assert!(!half.excused());
    }

    /// Condition two's first half. A leader before the heal whose office is over leaves the range
    /// excused, as seed 2272's did; one traced at the heal or after it does not.
    #[test]
    fn a_range_led_since_the_last_heal_is_not_excused() {
        let mut records = wedged();
        records.extend([led(HEAL - 1, 3), stepped_down(HEAL - 1, 3)]);
        assert!(read(&records).excused(), "led before the heal and gone");
        records.extend([led(HEAL, 2), stepped_down(HEAL + 5, 2)]);
        let half = read(&records);
        assert_eq!(
            (half.led_since_heal, half.leader_at_end),
            (1, None),
            "led at the heal itself, and no leader stands at the end"
        );
        assert!(!half.excused());
    }

    /// Condition two's second half: a leader elected before the heal and never gone, and each of
    /// the three things that end its office.
    #[test]
    fn a_range_with_a_leader_standing_at_the_end_is_not_excused() {
        let mut records = wedged();
        records.push(led(HEAL - 100, 2));
        let half = read(&records);
        assert_eq!((half.led_since_heal, half.leader_at_end), (0, Some(2)));
        assert!(!half.excused());
        let crashed = record(
            HEAL - 50,
            2,
            TraceEvent::NodeCrashed {
                node: NodeId::new(2),
            },
        );
        for (what, ended) in [
            ("its step down", stepped_down(HEAL - 50, 2)),
            ("its crash", crashed),
        ] {
            let mut gone = records.clone();
            gone.push(ended);
            assert_eq!(read(&gone).leader_at_end, None, "{what}");
            assert!(read(&gone).excused(), "{what}");
        }
        let mut gone = records.clone();
        gone.push(refused(HEAL - 50, 2));
        assert_eq!(read(&gone).leader_at_end, None, "its node's refusal");
        // Another server's step down ends nothing of it.
        let mut other = records.clone();
        other.push(stepped_down(HEAL - 50, 3));
        assert_eq!(read(&other).leader_at_end, Some(2));
    }

    /// Condition three, on "only node 1 creates R"'s shape: a voter whose parent applied the split
    /// and made no replica is a placeholder an apply should have ended, which is a bug and not
    /// the wedge, and the plain form of the exception hid it.
    #[test]
    fn a_placeholder_whose_parent_applied_the_split_is_not_excused() {
        let mut records = wedged();
        records.remove(5);
        let half = read(&records);
        assert_eq!(
            half.others,
            BTreeSet::from([1]),
            "its parent has no install"
        );
        assert_eq!(half.stuck, BTreeMap::from([(3, past(60))]));
        assert!(!half.excused());
        // And one that traced the split without an install of its parent, and one with both.
        let mut records = wedged();
        records.push(applied_the_split(15, 3));
        let half = read(&records);
        assert_eq!(half.others, BTreeSet::from([3]), "it applied the split");
        assert!(!half.excused());
    }

    /// Condition one: two voters able to vote can elect. And a replica that holds the range and
    /// cannot vote: impaired with no quarantine, or quarantined by its own re-seed and not by
    /// D-130's rule, it is not one of what condition three names and keeps the range asked; made
    /// on a quarantined replica of its parent and so quarantined under D-130, it is one, a voter
    /// that cannot vote, by the owner's ruling of 2026-11-15 (D-142), where until then it kept the
    /// range asked too.
    #[test]
    fn a_range_with_two_voters_able_to_vote_is_not_excused() {
        let mut records = wedged();
        records.push(created(30, 1, RIGHT));
        let half = read(&records);
        assert_eq!(half.able, BTreeSet::from([1, 2]));
        assert_eq!(half.stuck, BTreeMap::from([(3, past(60))]));
        assert!(!half.excused());

        let impaired = BTreeMap::from([(RIGHT, BTreeSet::from([1]))]);
        let half = read_impaired(&records, &impaired);
        assert_eq!(half.able, BTreeSet::from([2]));
        assert_eq!(half.others, BTreeSet::from([1]), "impaired, holding it");
        assert!(!half.excused());

        records.push(reseeded(31, 1, RIGHT));
        let half = read(&records);
        assert_eq!(half.able, BTreeSet::from([2]));
        assert_eq!(half.others, BTreeSet::from([1]), "quarantined, holding it");
        assert_eq!(
            half.quarantined,
            BTreeSet::new(),
            "by its own re-seed, which is not D-130's rule (D-142)"
        );
        assert!(!half.excused());

        // D-142: excused, where before the ruling it was not.
        let mut records = wedged();
        records.remove(5);
        records.extend(made_under_d130(30, 1));
        let half = read(&records);
        assert_eq!(half.able, BTreeSet::from([2]));
        assert_eq!(half.stuck, BTreeMap::from([(3, past(60))]));
        assert_eq!(half.others, BTreeSet::from([1]), "quarantined, holding it");
        assert_eq!(
            half.quarantined,
            BTreeSet::from([1]),
            "made on a quarantined parent, so under D-130 and a voter that cannot vote (D-142)"
        );
        assert!(half.excused(), "D-142");
        assert!(
            half.excused_by_the_quarantine(),
            "and by D-142's reading alone"
        );
    }

    /// A replica stated quarantined by `RaftRecovered` alone counts as quarantined, as one
    /// `RaftReseeded` names does: a restart states it that way, and with the arm gone it read
    /// as able to vote. The state the arm reads is the point, so a replica recovered with none
    /// stays able (#223). A statement makes no quarantine under D-130, so that replica keeps the
    /// range asked. A parent stated quarantined that way passes its quarantine on at the split's
    /// apply, and the right half that apply makes is one the exception counts as unable to vote
    /// (D-142).
    #[test]
    fn a_right_half_stated_quarantined_at_a_recovery_cannot_vote() {
        let mut records = wedged();
        records.extend([
            created(30, 1, RIGHT),
            recovered(31, 1, RIGHT, RecoveredAs::Neither),
        ]);
        assert_eq!(read(&records).able, BTreeSet::from([1, 2]), "no quarantine");

        let mut records = wedged();
        records.extend([
            created(30, 1, RIGHT),
            recovered(31, 1, RIGHT, RecoveredAs::Quarantined),
        ]);
        let half = read(&records);
        assert_eq!(half.able, BTreeSet::from([2]), "quarantined, and not able");
        assert_eq!(half.others, BTreeSet::from([1]), "and it holds the range");
        assert_eq!(
            half.quarantined,
            BTreeSet::new(),
            "not by D-130's rule (D-142)"
        );
        assert!(!half.excused());

        // D-142
        let mut records = wedged();
        records.remove(5);
        records.extend([
            recovered(25, 1, PARENT, RecoveredAs::Quarantined),
            applied_the_split(30, 1),
            made_by_the_split(30, 1),
            recovered(31, 1, RIGHT, RecoveredAs::Quarantined),
        ]);
        let half = read(&records);
        assert_eq!(half.able, BTreeSet::from([2]));
        assert_eq!(
            half.quarantined,
            BTreeSet::from([1]),
            "its parent stated quarantined by `RaftRecovered` alone (D-142)"
        );
        assert!(half.excused(), "D-142");
    }

    /// D-142 reads "quarantine (D-130)" as D-130's rule: a right half made by a split's apply on a
    /// quarantined replica of its parent. A replica of the right half quarantined by another
    /// route keeps the range asked, though the trace states it the same way: its own re-seed (in
    /// the two tests above), an install onto a re-seeded node's placeholder (D-109 §2), and such
    /// an install making it again after a replica D-130's rule quarantined was collected. Whether
    /// the exception should count those too is a question for the owner, and nothing here
    /// counts them.
    // D-142
    #[test]
    fn a_replica_quarantined_otherwise_than_by_d130s_rule_keeps_the_range_asked() {
        let installed_quarantined = |ms| {
            let mut made = created(ms, 3, RIGHT);
            if let TraceEvent::RangeCreated { cause, .. } = &mut made.event {
                *cause = RangeCause::Snapshot;
            }
            [
                made,
                reseeded(ms + 1, 3, RIGHT),
                recovered(ms + 1, 3, RIGHT, RecoveredAs::Quarantined),
            ]
        };
        let mut records = wedged();
        records.extend(installed_quarantined(30));
        let half = read(&records);
        assert_eq!(half.able, BTreeSet::from([2]));
        assert_eq!(half.stuck, BTreeMap::from([(1, past(60))]));
        assert_eq!(half.others, BTreeSet::from([3]), "quarantined, holding it");
        assert_eq!(
            half.quarantined,
            BTreeSet::new(),
            "by D-109's install, not by D-130's rule"
        );
        assert!(!half.excused());

        let mut records = wedged();
        records.remove(6);
        records.extend(made_under_d130(30, 3));
        assert_eq!(
            read(&records).quarantined,
            BTreeSet::from([3]),
            "the control"
        );
        records.push(record(
            39,
            3,
            TraceEvent::RangeRemoved {
                range: RIGHT,
                generation: 2,
                incarnation: 1,
                cause: RangeRemovedCause::Collected,
                kept: None,
            },
        ));
        records.extend(installed_quarantined(40));
        let half = read(&records);
        assert_eq!(half.others, BTreeSet::from([3]));
        assert_eq!(
            half.quarantined,
            BTreeSet::new(),
            "made again, by D-109's install"
        );
        assert!(!half.excused());
    }

    /// D-142 counts a replica quarantined under D-130 as unable to vote and nothing else: a voter
    /// that holds the range and is impaired with no quarantine keeps it asked, and so does a
    /// placeholder an apply should have ended beside a quarantined replica, which excuses only
    /// itself. Of three voters the majority were #220 fixed keeps that second shape asked as well,
    /// so five voters show condition three keeping it asked alone.
    // D-142
    #[test]
    fn an_other_voter_not_quarantined_still_keeps_the_range_asked() {
        let mut records = wedged();
        records.push(created(30, 1, RIGHT));
        let impaired = BTreeMap::from([(RIGHT, BTreeSet::from([1]))]);
        let half = read_impaired(&records, &impaired);
        assert_eq!(half.others, BTreeSet::from([1]), "impaired, holding it");
        assert_eq!(half.quarantined, BTreeSet::new(), "and not quarantined");
        assert_eq!(half.others_that_keep_it_asked(), BTreeSet::from([1]));
        assert!(half.a_majority_were_220_fixed());
        assert!(!half.excused());

        // Node 1 quarantined under D-130; node 3's parent has no install, so it should have
        // applied the split.
        let mut records = wedged();
        records.remove(6);
        records.remove(5);
        records.extend(made_under_d130(30, 1));
        let half = read(&records);
        assert_eq!(half.able, BTreeSet::from([2]));
        assert_eq!(half.others, BTreeSet::from([1, 3]));
        assert_eq!(half.quarantined, BTreeSet::from([1]));
        assert_eq!(half.others_that_keep_it_asked(), BTreeSet::from([3]));
        assert!(!half.excused());

        // Five voters: node 2 able, nodes 3 and 4 placeholders no apply can end, node 1
        // quarantined under D-130, and node 5 holding the parent with no install. Were #220
        // fixed three of five could elect, so node 5 alone keeps the range asked.
        let mut records = wedged();
        records.remove(5);
        records.extend(made_under_d130(30, 1));
        records.extend([
            created(40, 5, PARENT),
            voters_of_the_right_half(41, &[1, 2, 3, 4, 5]),
        ]);
        let half = read(&records);
        assert_eq!(half.able, BTreeSet::from([2]));
        assert_eq!(
            half.stuck,
            BTreeMap::from([(3, past(60)), (4, Stuck::NoParent)])
        );
        assert_eq!(half.others, BTreeSet::from([1, 5]));
        assert_eq!(half.quarantined, BTreeSet::from([1]));
        assert!(half.a_majority_were_220_fixed());
        assert_eq!(half.others_that_keep_it_asked(), BTreeSet::from([5]));
        assert!(!half.excused());
    }

    /// Condition one holds of a range with a quarantined replica as of any other: with two
    /// voters able to vote a majority was possible, so the range is asked whatever the third
    /// voter is (D-142).
    // D-142
    #[test]
    fn a_range_with_a_quarantined_replica_and_two_voters_able_to_vote_is_not_excused() {
        let mut records = wedged();
        records.remove(6);
        records.push(created(30, 1, RIGHT));
        records.extend(made_under_d130(30, 3));
        let half = read(&records);
        assert_eq!(half.able, BTreeSet::from([1, 2]), "a majority of three");
        assert_eq!(half.others, BTreeSet::from([3]));
        assert_eq!(
            half.quarantined,
            BTreeSet::from([3]),
            "quarantined under D-130, holding it"
        );
        assert!(half.others_that_keep_it_asked().is_empty());
        assert!(half.a_majority_were_220_fixed());
        assert!(!half.excused(), "condition one");
        assert!(!half.excused_by_the_quarantine());
    }

    /// A range wedged by quarantined replicas alone is not #220's wedge, and the exception lasts
    /// until #220 is fixed and no longer: whatever #220's fix did there, the range would still have
    /// no majority, so the bound asks of it (D-142). Here nodes 1 and 3 make the right half by the
    /// split's apply on a re-seeded parent and node 2 alone can vote, with no placeholder at all.
    /// Then node 1 is a placeholder and nodes 2 and 3 are quarantined, where the placeholder ended
    /// would leave no voter of three able.
    // D-142
    #[test]
    fn a_right_half_wedged_by_quarantine_alone_is_not_excused() {
        let mut records = wedged();
        records.remove(6);
        records.remove(5);
        records.extend(made_under_d130(30, 1));
        records.extend(made_under_d130(30, 3));
        let half = read(&records);
        assert_eq!(half.able, BTreeSet::from([2]));
        assert_eq!(half.stuck, BTreeMap::new(), "no placeholder");
        assert_eq!(half.quarantined, BTreeSet::from([1, 3]));
        assert!(
            half.others_that_keep_it_asked().is_empty(),
            "condition three holds"
        );
        assert!(!half.a_majority_were_220_fixed());
        assert!(!half.excused());

        let mut records = vec![
            created(1, 1, PARENT),
            created(1, 2, PARENT),
            created(1, 3, PARENT),
            installed(20, 1, PARENT, 60),
        ];
        records.extend(made_under_d130(30, 2));
        records.extend(made_under_d130(30, 3));
        let half = read(&records);
        assert_eq!(half.able, BTreeSet::new());
        assert_eq!(
            half.stuck,
            BTreeMap::from([(1, past(60))]),
            "one placeholder"
        );
        assert_eq!(half.quarantined, BTreeSet::from([2, 3]));
        assert!(
            half.others_that_keep_it_asked().is_empty(),
            "condition three holds"
        );
        assert!(
            !half.a_majority_were_220_fixed(),
            "one voter of three were #220 fixed"
        );
        assert!(!half.excused());
    }

    /// A quarantine lasts for the replica's life on its store (D-035), and the trace shows its
    /// ends. Its node's refusal ends the store, and what the node holds after it is read from its
    /// own creation: a replica made by the split's apply on a parent made after the refusal and
    /// not quarantined is not quarantined, though the majority rule's reading, which never
    /// forgets a `RaftReseeded`, still holds it unable to vote; and a node that holds only the
    /// parent after it holds no replica to count. A restatement saying the disk carries no mark
    /// ends it too, since the replica can vote from there, and a parent so restated passes no
    /// quarantine on. Each way the voter keeps the range asked (D-142).
    // D-142
    #[test]
    fn a_replica_whose_quarantine_ended_keeps_the_range_asked() {
        let mut quarantined = wedged();
        quarantined.remove(5);
        quarantined.extend(made_under_d130(30, 1));
        assert!(read(&quarantined).excused(), "quarantined, the control");

        // The refusal, then a replica made by the split's apply on a parent not quarantined.
        let mut records = quarantined.clone();
        records.extend([
            refused(40, 1),
            created(50, 1, PARENT),
            applied_the_split(55, 1),
            made_by_the_split(55, 1),
        ]);
        let half = read(&records);
        assert_eq!(
            half.others,
            BTreeSet::from([1]),
            "the reading `able` takes keeps the old quarantine"
        );
        assert_eq!(
            half.quarantined,
            BTreeSet::new(),
            "its store and its parent's ended at the refusal"
        );
        assert!(!half.excused(), "the refusal ended the quarantine");
        // The refusal, then the parent alone: node 1 holds no replica of the range.
        let mut records = quarantined.clone();
        records.extend([refused(40, 1), created(50, 1, PARENT)]);
        let half = read(&records);
        assert_eq!(half.others, BTreeSet::from([1]), "a parent, and no install");
        assert_eq!(
            half.quarantined,
            BTreeSet::new(),
            "it holds nothing it made before the refusal"
        );
        assert!(!half.excused());
        // A replica it makes on a parent re-seeded after the refusal is quarantined again.
        let mut again = quarantined.clone();
        again.extend([refused(40, 1), created(50, 1, PARENT)]);
        again.extend(made_under_d130(51, 1));
        assert_eq!(read(&again).quarantined, BTreeSet::from([1]));
        assert!(read(&again).excused());

        // A restatement with no mark.
        let mut records = quarantined.clone();
        records.push(recovered(60, 1, RIGHT, RecoveredAs::Neither));
        let half = read(&records);
        assert_eq!(half.others, BTreeSet::from([1]));
        assert_eq!(
            half.quarantined,
            BTreeSet::new(),
            "the disk carries no mark"
        );
        assert!(!half.excused(), "the restatement ended the quarantine");
        // And of the parent's: a split's apply after it makes a replica with no quarantine, which
        // the majority rule reads down here.
        let mut records = wedged();
        records.remove(5);
        records.extend([
            reseeded(25, 1, PARENT),
            recovered(26, 1, PARENT, RecoveredAs::Neither),
            applied_the_split(30, 1),
            made_by_the_split(30, 1),
        ]);
        let impaired = BTreeMap::from([(RIGHT, BTreeSet::from([1]))]);
        let half = read_impaired(&records, &impaired);
        assert_eq!(half.others, BTreeSet::from([1]));
        assert_eq!(
            half.quarantined,
            BTreeSet::new(),
            "its parent's disk carries no mark"
        );
        assert!(!half.excused());
    }

    /// A right half a split's apply makes on a quarantined replica of its parent is quarantined
    /// from its creation, in the split's own batch (D-130), before the statement a crash can leave
    /// to the next start. Here node 3, re-seeded, makes it and is read down by the majority rule,
    /// as a refused node's replay is until its restatement. With no quarantine of its parent the
    /// same replica keeps the range asked, and so it does with the parent quarantined on another
    /// node only, since D-130's rule reads the replica of the parent the split's apply is on
    /// (D-142).
    // D-142
    #[test]
    fn a_right_half_made_on_a_quarantined_parent_is_quarantined_before_its_statement() {
        let impaired = BTreeMap::from([(RIGHT, BTreeSet::from([3]))]);
        let mut records = vec![
            created(1, 1, PARENT),
            created(1, 2, PARENT),
            created(1, 3, PARENT),
            applied_the_split(10, 2),
            created(10, 2, RIGHT),
            installed(20, 1, PARENT, 60),
            applied_the_split(12, 3),
            made_by_the_split(12, 3),
        ];
        let half = read_impaired(&records, &impaired);
        assert_eq!(half.others, BTreeSet::from([3]));
        assert_eq!(
            half.quarantined,
            BTreeSet::new(),
            "its parent is not quarantined"
        );
        assert!(!half.excused());

        let mut elsewhere = records.clone();
        elsewhere.insert(3, reseeded(5, 1, PARENT));
        let half = read_impaired(&elsewhere, &impaired);
        assert_eq!(half.stuck, BTreeMap::from([(1, past(60))]));
        assert_eq!(half.others, BTreeSet::from([3]));
        assert_eq!(
            half.quarantined,
            BTreeSet::new(),
            "node 1's parent is quarantined, and node 3's is not"
        );
        assert!(!half.excused());

        records.insert(3, reseeded(5, 3, PARENT));
        let half = read_impaired(&records, &impaired);
        assert_eq!(half.able, BTreeSet::from([2]));
        assert_eq!(half.stuck, BTreeMap::from([(1, past(60))]));
        assert_eq!(half.others, BTreeSet::from([3]));
        assert_eq!(
            half.quarantined,
            BTreeSet::from([3]),
            "made on a quarantined parent, with no statement yet"
        );
        assert!(half.excused());

        // Read recursively: the right half's own split, applied on node 3 before any statement,
        // makes a range on a replica quarantined by the rule alone, and that one takes it too.
        const GRAND: u64 = 20;
        let split_of_the_right_half = |node| {
            record(
                70,
                node,
                TraceEvent::RangeSplit {
                    range: RIGHT,
                    right: GRAND,
                    key: Bytes::from_static(b"t"),
                    index: 70,
                },
            )
        };
        let mut made = created(70, 3, GRAND);
        if let TraceEvent::RangeCreated { parent, .. } = &mut made.event {
            *parent = Some(RIGHT);
        }
        records.extend([
            split_of_the_right_half(2),
            created(70, 2, GRAND),
            split_of_the_right_half(3),
            made,
        ]);
        let impaired = BTreeMap::from([(GRAND, BTreeSet::from([3]))]);
        let half = right_halves_of(&records, at(HEAL), &impaired)
            .remove(&GRAND)
            .expect("a right half");
        assert_eq!(half.able, BTreeSet::from([2]));
        assert_eq!(half.stuck, BTreeMap::from([(1, Stuck::NoParent)]));
        assert_eq!(
            half.quarantined,
            BTreeSet::from([3]),
            "made on a right half the rule quarantined, before either statement"
        );
        assert!(half.excused());
    }

    /// A voter that lost its store, and whose parent's log brought the split after a part of the
    /// right half had come (D-214). The apply made no right half there. Before D-214 it made one,
    /// quarantined under D-130, and the exception counts the voter as it counted that replica: with
    /// a placeholder beside it the range is excused, and with none it is asked, since then #220 is
    /// no part of the wedge. What a part has split into is a part too. The voter counts on after
    /// its node has started again, and the range is told apart from one that D-142's reading alone
    /// excuses.
    ///
    /// The range stays asked where the apply would have made no such replica, and where the state
    /// that it left has ended: the node's range is no part of the right half, the parent is not
    /// quarantined or no longer is, the node was no voter of the parent at the split, the node was
    /// refused again, or an install gave it the right half since, which D-142 leaves asked.
    // D-214
    #[test]
    fn a_voter_whose_split_made_nothing_beside_a_part_counts_as_one_that_cannot_vote() {
        const PART: u64 = 20;
        const DEEPER: u64 = 21;
        const APART: u64 = 30;
        let splits = |ms, range, right| {
            let event = TraceEvent::RangeSplit {
                range,
                right,
                key: Bytes::from_static(b"t"),
                index: 70,
            };
            record(ms, 2, event)
        };
        // `node` lost its store. It is given `here`, and then its parent applies the split.
        let applies_beside = |node, here| {
            let mut records = vec![refused(21, node), reseeded(22, node, PARENT)];
            records.extend(given(25, node, here));
            records.push(applied_the_split(30, node));
            records
        };
        // Node 2 alone can vote, node 1 is a placeholder that no apply ends, and node 3 is the
        // one that lost its store.
        let mut start = wedged();
        start.remove(6);
        start.extend([splits(20, RIGHT, PART), splits(20, PART, DEEPER)]);
        let of_node_3 = |records: Vec<TraceRecord>| [start.clone(), records].concat();
        let one = BTreeSet::from([3]);
        let none = BTreeSet::new();

        let beside = applies_beside(3, PART);
        let since = |records: &[TraceRecord]| [&beside[..], records].concat();
        // A node that has left the part is beside none when its parent applies the split.
        let mut left_the_part = beside.clone();
        left_the_part.insert(left_the_part.len() - 1, left(28, 3, PART, 4));
        let half = read(&of_node_3(left_the_part));
        assert_eq!((&half.others, &half.beside_a_part), (&one, &none));
        assert!(!half.excused(), "it left the part before the split");
        let node = NodeId::new(3);
        let starts_again = [
            record(40, 3, TraceEvent::NodeCrashed { node }),
            recovered(41, 3, PARENT, RecoveredAs::Quarantined),
            recovered(41, 3, PART, RecoveredAs::Quarantined),
        ];
        for (what, records) in [
            ("beside a part", beside.clone()),
            ("beside a part of a part", applies_beside(3, DEEPER)),
            ("and its node started again", since(&starts_again)),
        ] {
            let half = read(&of_node_3(records));
            assert_eq!(half.able, BTreeSet::from([2]), "{what}");
            assert_eq!(half.stuck, BTreeMap::from([(1, past(60))]), "{what}");
            assert_eq!(half.voting, BTreeSet::from([1]), "{what}: 3 lost its store");
            assert_eq!((&half.others, &half.beside_a_part), (&one, &one), "{what}");
            assert!(!half.excused_after_leaving(), "{what}: not by D-211's");
            assert_eq!(half.quarantined, none, "{what}: it holds no replica");
            assert!(half.excused() && half.excused_beside_a_part(), "{what}");
            assert!(!half.excused_by_the_quarantine(), "{what}: not by D-142's");
        }

        let mut unmarked = beside.clone();
        unmarked.remove(1);
        let mut ended = beside.clone();
        ended.insert(2, recovered(23, 3, PARENT, RecoveredAs::Neither));
        for (what, records) in [
            ("its range is no part", applies_beside(3, APART)),
            ("its parent is not quarantined", unmarked),
            ("its parent's quarantine had ended", ended),
            (
                "it was refused again",
                since(&[refused(40, 3), created(50, 3, PARENT)]),
            ),
            (
                "an install gave it the right half",
                since(&given(40, 3, RIGHT)),
            ),
        ] {
            let half = read(&of_node_3(records));
            assert_eq!(half.others, one, "{what}");
            assert_eq!(half.beside_a_part, none, "{what}");
            assert_eq!(half.quarantined, none, "{what}");
            assert!(!half.excused(), "{what}");
        }
        // The right half was made with other voters, and node 3 joined it since.
        let mut records = of_node_3(since(&[voters_of_the_right_half(40, &[1, 2, 3])]));
        if let TraceEvent::RangeCreated { voters, .. } = &mut records[4].event {
            *voters = vec![1, 2, 4];
        }
        let half = read(&records);
        assert_eq!((&half.others, &half.beside_a_part), (&one, &none));
        assert!(!half.excused(), "it was no voter at the split");

        // The apply before D-214, which made the right half over the part: D-142's reading.
        let built = [made_by_the_split(30, 3), reseeded(31, 3, RIGHT)];
        let half = read(&of_node_3(since(&built)));
        assert_eq!((&half.quarantined, &half.beside_a_part), (&one, &none));
        assert!(half.excused_by_the_quarantine() && !half.excused_beside_a_part());

        // Node 1 the same as node 3, so no placeholder is left.
        let mut records = start.clone();
        records.remove(5);
        records.extend([applies_beside(1, PART), applies_beside(3, PART)].concat());
        let half = read(&records);
        assert_eq!(half.beside_a_part, BTreeSet::from([1, 3]));
        assert!(half.others_that_keep_it_asked().is_empty());
        assert!(!half.a_majority_were_220_fixed());
        assert!(!half.excused(), "no placeholder");
        assert!(!half.excused_beside_a_part(), "no placeholder");
    }

    /// A voter that left the right half, was brought back into its group, and lost its store
    /// (D-211). Its parent's log brings the split, and the apply makes no right half from before
    /// the removal. Before D-211 it made one, quarantined under D-130, and the exception counts
    /// the voter as it counted that replica. The removal is read off its own record, and off the
    /// node's next start. The node can also have left it since it lost its store.
    ///
    /// The range stays asked where the apply does make the right half, where it would not have
    /// made such a replica before D-211 either, and where the state that it left has ended.
    // D-211
    #[test]
    fn a_voter_whose_split_made_nothing_after_a_removal_counts_as_one_that_cannot_vote() {
        let left = |ms, range, excluded_at| left(ms, 3, range, excluded_at);
        // Node 2 alone can vote, and node 1 is a placeholder that no apply ends. Node 3 loses its
        // store after `before`, and its parent applies the split after `between`.
        let replays = |before: &[TraceRecord], between: &[TraceRecord]| {
            let mut records = wedged();
            records.remove(6);
            let lost = [refused(21, 3), reseeded(22, 3, PARENT)];
            records.extend([before, &lost, between, &[applied_the_split(30, 3)]].concat());
            records
        };
        let one = BTreeSet::from([3]);
        let none = BTreeSet::new();
        let removed = [left(12, RIGHT, 3)];
        let since = |records: &[TraceRecord]| [&replays(&removed, &[])[..], records].concat();

        let [made, marked] = given(24, 3, RIGHT);
        for (what, records) in [
            ("its removal says so", since(&[])),
            (
                "its start says so",
                replays(&[], &[starts(23, 3, &[PARENT], &[(RIGHT, 3)])]),
            ),
            (
                "another node starts and says that it left nothing",
                replays(&removed, &[starts(25, 2, &[PARENT, RIGHT], &[])]),
            ),
            ("another node is refused", since(&[refused(40, 4)])),
            (
                "it was given the right half and left it since",
                replays(&[], &[made, marked, left(26, RIGHT, 3)]),
            ),
        ] {
            let half = read(&records);
            assert_eq!(half.able, BTreeSet::from([2]), "{what}");
            assert_eq!(half.stuck, BTreeMap::from([(1, past(60))]), "{what}");
            assert_eq!((&half.others, &half.had_left), (&one, &one), "{what}");
            assert_eq!(half.quarantined, none, "{what}: it has no replica");
            assert!(half.excused(), "{what}");
            assert!(!half.excused_by_the_quarantine(), "{what}: not by D-142's");
            assert!(half.excused_after_leaving(), "{what}: by D-211's");
            assert!(!half.excused_beside_a_part(), "{what}: not by D-214's");
        }

        let mut unmarked = since(&[]);
        unmarked.remove(unmarked.len() - 2);
        for (what, records) in [
            ("it left another range", replays(&[left(12, 30, 3)], &[])),
            (
                "it left the right half no later than that was made",
                replays(&[left(12, RIGHT, 2)], &[]),
            ),
            ("its parent is not quarantined", unmarked),
            (
                "it was refused again",
                since(&[refused(40, 3), created(50, 3, PARENT)]),
            ),
            (
                "an install gave it the right half before the split",
                replays(&removed, &given(25, 3, RIGHT)),
            ),
            (
                "a start shows the right half that an install gave it",
                replays(&removed, &[starts(25, 3, &[PARENT, RIGHT], &[(RIGHT, 3)])]),
            ),
            (
                "an install gave it the right half after the split",
                since(&given(40, 3, RIGHT)),
            ),
        ] {
            let half = read(&records);
            assert_eq!(half.others, one, "{what}");
            assert_eq!(half.had_left, none, "{what}");
            assert_eq!(half.quarantined, none, "{what}");
            assert!(!half.excused(), "{what}");
        }
        // The right half was made with other voters, and node 3 joined it since.
        let mut records = since(&[voters_of_the_right_half(40, &[1, 2, 3])]);
        if let TraceEvent::RangeCreated { voters, .. } = &mut records[4].event {
            *voters = vec![1, 2, 4];
        }
        let half = read(&records);
        assert_eq!((&half.others, &half.had_left), (&one, &none));
        assert!(!half.excused(), "it was no voter at the split");

        // The apply before D-211, which made the right half again: D-142's reading.
        let half = read(&since(&[made_by_the_split(30, 3), reseeded(31, 3, RIGHT)]));
        assert_eq!((&half.quarantined, &half.had_left), (&one, &none));
        assert!(half.excused_by_the_quarantine());
        assert!(!half.excused_after_leaving(), "by D-142's alone");
    }

    /// Node 3 has the parent and has not applied the split, so an apply could still give it the
    /// right half, and the range is asked. Once node 3 has left the parent no apply can: it is a
    /// placeholder as one without the parent is, and the exception excuses the range. The range is
    /// asked again where node 3 has the parent again, where it had applied the split before it left,
    /// and where another node left. A node that removed its replica of the right half itself while it
    /// is a voter keeps the range asked: no node that is right does that.
    // D-239, D-113: §6, #220
    #[test]
    fn a_voter_whose_node_left_the_parent_before_the_split_can_apply_it_no_more() {
        let mut asked = wedged();
        asked.remove(6);
        let and = |records: &[TraceRecord]| [&asked[..], records].concat();
        let one = BTreeSet::from([3]);
        let gone = BTreeMap::from([(1, past(60)), (3, Stuck::NoParent)]);
        for (what, records) in [
            ("its removal says so", and(&[left(30, 3, PARENT, 4)])),
            (
                "its start says so",
                and(&[starts(30, 3, &[], &[(PARENT, 4)])]),
            ),
        ] {
            let half = read(&records);
            assert_eq!(half.able, BTreeSet::from([2]), "{what}");
            assert_eq!(half.stuck, gone, "{what}");
            assert!(half.others.is_empty() && half.excused(), "{what}");
        }
        for (what, records) in [
            ("it has the parent", and(&[])),
            (
                "it has the parent again",
                and(&[left(30, 3, PARENT, 4), created(40, 3, PARENT)]),
            ),
            (
                "it had applied the split",
                and(&[applied_the_split(20, 3), left(30, 3, PARENT, 4)]),
            ),
            ("node 4 left the parent", and(&[left(30, 4, PARENT, 4)])),
            ("it left another range", and(&[left(30, 3, 30, 4)])),
        ] {
            let half = read(&records);
            assert_eq!(half.others, one, "{what}");
            assert!(!half.excused(), "{what}");
        }

        let mut removed = wedged();
        removed.extend([created(25, 3, RIGHT), left(30, 3, RIGHT, 4)]);
        let half = read_impaired(&removed, &BTreeMap::from([(RIGHT, one.clone())]));
        assert_eq!(half.others, one, "it removed the right half");
        assert!(!half.excused(), "it removed the right half");
    }

    /// A run's report with its trace replaced by `records`: the last fault healed at [`HEAL`],
    /// and the liveness window opening `later` ms past it, as the driver's drain leaves it.
    fn report_over(records: Vec<TraceRecord>, later: u64) -> Report {
        let mut report = run(0);
        report.last_fault_healed = at(HEAL);
        report.checked.last_heal = at(HEAL + later);
        report.checked.records = records.into();
        report
    }

    /// `right_halves` reads the last fault's heal and not the liveness window's start, which
    /// the driver's drain leaves later: a leader traced in between counts against the
    /// exception, and reading the window's start instead would have excused it (#223).
    #[test]
    fn right_halves_read_the_last_faults_heal_and_not_the_liveness_windows_start() {
        let mut records = wedged();
        records.extend([led(HEAL + 100, 2), stepped_down(HEAL + 200, 2)]);
        let report = report_over(records, 500);
        let halves = report.right_halves();
        let half = &halves[&RIGHT];
        assert_eq!(half.led_since_heal, 1, "led in the drain, past the heal");
        assert!(!half.excused());
        let impaired = report.checked.impaired_voters();
        let from_the_window =
            right_halves_of(report.records(), report.checked.last_heal, &impaired);
        assert_eq!(from_the_window[&RIGHT].led_since_heal, 0);
        assert!(
            from_the_window[&RIGHT].excused(),
            "the wider reading excuses what this one does not"
        );
    }

    /// `right_halves` hands the fold the majority rule's own impaired voters: a replica the run
    /// refused holds the range and is not able to vote, and with an empty map it read as able
    /// (#223).
    #[test]
    fn right_halves_read_the_majority_rules_impaired_voters() {
        let mut records = wedged();
        records.extend([
            created(30, 1, RIGHT),
            record(
                31,
                1,
                TraceEvent::RaftReplicaRefused {
                    server: 1,
                    range: RIGHT,
                },
            ),
        ]);
        let report = report_over(records, 0);
        assert_eq!(
            report.checked.impaired_voters()[&RIGHT],
            BTreeSet::from([1]),
            "the rule reads node 1 as impaired"
        );
        let halves = report.right_halves();
        assert_eq!(halves[&RIGHT].able, BTreeSet::from([2]), "not able to vote");
        assert_eq!(
            halves[&RIGHT].others,
            BTreeSet::from([1]),
            "impaired, holding it"
        );
        assert!(
            right_halves_of(report.records(), at(HEAL), &BTreeMap::new())[&RIGHT]
                .able
                .contains(&1),
            "the fold with an empty map reads it as able"
        );
    }

    /// A refusal ends what its node held, so it is its later history that counts. Node 1 loses
    /// its replicas and with them the install: it then holds no parent until one is made.
    #[test]
    fn a_refused_voter_reads_from_what_it_has_held_since() {
        let mut records = wedged();
        records.push(refused(40, 1));
        assert_eq!(read(&records).stuck[&1], Stuck::NoParent);
        records.push(created(50, 1, PARENT));
        let half = read(&records);
        assert_eq!(half.others, BTreeSet::from([1]), "a parent, and no install");
        records.push(installed(60, 1, PARENT, 70));
        assert_eq!(read(&records).stuck[&1], past(70));

        let mut records = wedged();
        records.push(refused(40, 2));
        let half = read(&records);
        assert_eq!(half.able, BTreeSet::new(), "the replica it held is gone");
        assert_eq!(half.stuck[&2], Stuck::NoParent);
    }

    /// Only a right half can be excused: a range no split made has no entry to excuse it by.
    #[test]
    fn a_range_no_split_named_has_no_reading() {
        let mut records = wedged();
        records.push(descriptor(30, 7, ("a", "m"), 2));
        let halves = right_halves_of(&records, at(HEAL), &BTreeMap::new());
        assert!(halves.contains_key(&RIGHT));
        assert!(!halves.contains_key(&7));
    }

    /// The shape of `MetaOverwritesByArrival`: a split's descriptor stored over a key meta
    /// already names at its generation or a newer one. A win over an older one is what the
    /// correct meta range makes, the first generation's resends have no older descriptor to
    /// bring back, and an index already folded is not read again.
    // D-113: §10's shape.
    #[test]
    fn a_resend_counts_only_where_it_repeats_a_split_meta_already_names() {
        let count = meta_resends_stored_of;
        let mut records = vec![meta(1, 0, 2, ("a", "z"), 1), meta(2, 1, 2, ("a", "z"), 1)];
        assert_eq!(count(&records), 0, "a resend of the first generation");
        records.extend([meta(3, 2, 2, ("a", "m"), 2), meta(4, 3, 19, ("m", "z"), 2)]);
        assert_eq!(count(&records), 0, "each over an older");
        records.push(meta(5, 3, 19, ("m", "z"), 2));
        assert_eq!(
            count(&records),
            0,
            "a lagging replica's apply of an index already folded"
        );
        records.push(meta(6, 4, 19, ("m", "z"), 2));
        assert_eq!(count(&records), 1, "a resend of the split's update");
        records.push(meta(7, 5, 19, ("m", "t"), 3));
        records.push(meta(8, 6, 19, ("m", "z"), 2));
        assert_eq!(count(&records), 2, "and one older than meta holds");
    }

    /// The shape of `IdBlockResumed`: a right half out of a block its holder was granted before
    /// it last restarted. Not a block of the new run, and not the other node's.
    // D-113: §10's shape.
    #[test]
    fn a_split_counts_only_from_a_block_granted_before_its_holders_latest_restart() {
        let leased = |ms, node, first, last| {
            record(
                ms,
                1,
                TraceEvent::RangeIdsLeased {
                    node,
                    run: ms,
                    first,
                    last,
                    index: ms,
                },
            )
        };
        let split = |ms, range, index, right| {
            record(
                ms,
                1,
                TraceEvent::RangeSplit {
                    range,
                    right,
                    key: Bytes::from_static(b"m"),
                    index,
                },
            )
        };
        let restarted = |ms, node| {
            record(
                ms,
                node,
                TraceEvent::NodeRestarted {
                    node: NodeId::new(node),
                },
            )
        };
        let count = splits_from_a_block_of_an_earlier_run_of;
        let mut records = vec![leased(1, 1, 10, 17), split(2, 2, 5, 10)];
        assert_eq!(count(&records), 0, "granted and taken in the one run");
        records.extend([leased(3, 2, 18, 25), restarted(4, 1), leased(5, 1, 26, 33)]);
        records.push(split(6, 2, 9, 26));
        assert_eq!(count(&records), 0, "from the new run's block");
        records.push(split(7, 2, 12, 18));
        assert_eq!(count(&records), 0, "from the other node's block");
        records.push(split(8, 2, 12, 10));
        assert_eq!(count(&records), 0, "that split was already read");
        records.push(split(9, 2, 15, 10));
        assert_eq!(count(&records), 1, "the id of the earlier run, taken again");
    }

    #[test]
    fn a_refusals_reason_is_read_for_every_loss_it_names() {
        assert_eq!(
            Loss::of("the engine's recovery lost state: dropped tables [4]"),
            vec![Loss::DroppedTable]
        );
        assert_eq!(
            Loss::of(
                "the engine's recovery lost state: dropped tables [4] fell back from manifest 7"
            ),
            vec![Loss::DroppedTable, Loss::Manifest]
        );
        assert_eq!(
            Loss::of("the log's head is missing: expected record 409, found 430"),
            vec![Loss::LostLogRecords]
        );
        assert_eq!(
            Loss::of(
                "the log is damaged: a record at segment 1 offset 9307 (bad-checksum) was skipped \
                 and the rest of the segment with it"
            ),
            vec![Loss::LostLogRecords]
        );
        assert_eq!(Loss::of("CURRENT cannot be read"), vec![Loss::Manifest]);
        assert_eq!(
            Loss::of("no manifest older than 9 has every table it lists on disk and intact"),
            vec![Loss::Manifest]
        );
        assert_eq!(Loss::of("something new"), vec![Loss::Other]);
    }

    /// A table's bounds attribute its loss: the replicas whose Raft interval or user span
    /// lie within them, and none past them.
    #[test]
    fn a_dropped_table_touches_the_replicas_within_its_bounds() {
        let held = [
            descriptor(1, 2, ("a", "m"), 2),
            descriptor(1, 19, ("m", "z"), 2),
        ];
        let dropped = |first: &[u8], last: &[u8]| {
            let mut records = held.to_vec();
            records.push(record(
                2,
                1,
                TraceEvent::SstDropped {
                    number: 7,
                    first_seq: 1,
                    max_seq: 2,
                    first_key: Bytes::copy_from_slice(first),
                    last_key: Bytes::copy_from_slice(last),
                    reason: "bad",
                },
            ));
            dropped_tables_of(&records)[0].clone()
        };
        let table = dropped(b"b", b"c");
        assert_eq!(
            (table.touched, table.held),
            (1, 2),
            "the left half's keys alone"
        );
        let table = dropped(b"b", b"p");
        assert_eq!(table.touched, 2, "across the two");
        let raft = KeyPrefix::group(19).span();
        let table = dropped(&raft.start, &raft.start);
        assert_eq!(table.touched, 1, "the right half's Raft interval");
    }

    #[test]
    fn a_split_leaves_at_least_the_fewest_keys_on_either_side() {
        let span = |start: &[u8], end: &[u8]| Span {
            start: user_key(start),
            end: user_key(end),
            generation: 1,
            voters: vec![1, 2, 3],
            since: at(0),
        };
        assert_eq!(split_keys(&span(b"k", b"l")), (2..=14).collect::<Vec<_>>());
        assert_eq!(split_keys(&span(b"k04", b"k08")), vec![6]);
        assert!(split_keys(&span(b"k04", b"k07")).is_empty());
    }

    fn mismatch(ms: u64, range: u64, client: u64, at: MismatchAt) -> TraceRecord {
        record(
            ms,
            1,
            TraceEvent::RangeMismatchSent {
                range,
                client,
                seq: 0,
                at,
                descriptors: Vec::new(),
            },
        )
    }

    fn split_record(ms: u64, range: u64, index: u64) -> TraceRecord {
        record(
            ms,
            1,
            TraceEvent::RangeSplit {
                range,
                right: range + 1,
                key: Bytes::from_static(b"k08"),
                index,
            },
        )
    }

    /// Each shape read off the trace, and what must not count for it. A shape's rate is only
    /// as good as this reading: a burst's refusal at receipt is the burst arriving after the
    /// split's apply, which reaches no window; a sweep client's mismatch from a range nothing
    /// has split is the bootstrap's stale caches; and a restart arm's split counts only where
    /// it was proposed on the restarted node, and only once however many replicas apply it.
    // D-131
    #[test]
    fn the_shapes_are_read_off_the_trace() {
        let burst = LOAD | 3;
        let reader = LOAD | READER | 3;
        let writer = LOAD | WRITER | 3;
        let sweep_client = 2 << 32;
        // Each window, at its own place.
        let records = [
            mismatch(1, 2, burst, MismatchAt::Apply),
            mismatch(2, 2, burst, MismatchAt::Read),
            mismatch(3, 2, reader, MismatchAt::Receipt),
        ];
        let shapes = shapes_of(&records, &[]);
        assert_eq!(shapes.writes_refused_at_apply, 1);
        assert_eq!(shapes.gets_refused_at_serving, 1);
        assert_eq!(shapes.stale_reads_refused, 1);
        assert!(shapes.reached_any());
        // A burst refused at receipt, or the writer's answer, is no window.
        let shapes = shapes_of(
            &[
                mismatch(1, 2, burst, MismatchAt::Receipt),
                mismatch(2, 2, writer, MismatchAt::Receipt),
                mismatch(3, 2, reader, MismatchAt::Read),
            ],
            &[],
        );
        assert!(!shapes.reached_any(), "{shapes:?}");
        // A sweep client's mismatch counts only from a range a split has cut.
        let before = mismatch(1, 2, sweep_client, MismatchAt::Receipt);
        let after = mismatch(3, 2, sweep_client, MismatchAt::Receipt);
        assert_eq!(
            shapes_of(&[before, split_record(2, 2, 5), after], &[]).clients_mismatched_by_a_split,
            1
        );
        // The restart arm's split: proposed on the restarted node, counted once.
        let arm = RestartArm {
            victim: 1,
            range: Some(2),
            seq: Some(101),
        };
        let proposed = |seq: u64, server: u64| {
            record(
                4,
                server as u32,
                TraceEvent::RaftProposed {
                    server,
                    range: 2,
                    client: DRIVER,
                    seq,
                    index: 7,
                    term: 2,
                },
            )
        };
        let split_at_seven = || split_record(5, 2, 7);
        let done = |p: TraceRecord| {
            shapes_of(&[p, split_at_seven(), split_at_seven()], &[arm]).splits_from_a_restarted_node
        };
        assert_eq!(done(proposed(101, 1)), 1);
        assert_eq!(
            done(proposed(101 + ASK_ANEW, 1)),
            1,
            "asked anew it is the same arm"
        );
        assert_eq!(done(proposed(101, 2)), 0, "proposed elsewhere: not from it");
        assert_eq!(done(proposed(102, 1)), 0, "another admin's split");
    }

    /// The reorder arm's reading (PROPOSED D-135): range 2 split first at `k08` and its left half
    /// again at `k04`, into `[.., k04)` and range 20 over `[k04, k08)`. Meta's order is read by
    /// the first apply of each index, as the meta convergence bound reads it.
    // PROPOSED(D-135)
    #[test]
    fn an_update_of_the_first_split_applied_after_one_of_the_second_is_the_reorder() {
        let arm = MetaArm {
            at: at(1000),
            from: 1,
            to: 2,
            third: 3,
            range: 2,
            generation: 1,
            first_cut: 8,
            transferred: true,
            second_cut: Some(4),
        };
        let applied = |ms: u64, index: u64, range: u64, from: u64, to: u64| {
            let (start, end) = (user_key(&key(from)), user_key(&key(to)));
            record(
                ms,
                2,
                TraceEvent::MetaApplied {
                    index,
                    descriptors: vec![MetaDescriptor {
                        range,
                        start: start.clone(),
                        end: end.clone(),
                        generation: 0,
                        voters: vec![1, 2, 3],
                        won: vec![(start, end)],
                    }],
                },
            )
        };
        let first = |ms, index| applied(ms, index, 2, 0, 8);
        let left = |ms, index| applied(ms, index, 2, 0, 4);
        let right = |ms, index| applied(ms, index, 20, 4, 8);
        let read = |records: &[TraceRecord]| meta_reorders_of(records, &[arm])[0];

        // In order: the first split's update, then the second's two.
        let in_order = [first(1100, 10), left(1300, 11), right(1310, 12)];
        let found = read(&in_order);
        assert_eq!(found.second_applied, Some(Duration::from_millis(300)));
        assert!(!found.reordered);
        // The first's update resent past the block and applied after the second's.
        let mut late = in_order.to_vec();
        late.push(first(1800, 13));
        assert!(read(&late).reordered);
        // The second's right half alone before it is the second's update too.
        let found = read(&[right(1300, 11), first(1400, 12)]);
        assert_eq!(found.second_applied, Some(Duration::from_millis(300)));
        assert!(found.reordered);
        // Another replica's apply of an earlier index is not a later update.
        assert!(!read(&[first(1100, 10), left(1300, 11), first(1320, 10)]).reordered);
        // No second split asked: nothing to read.
        let none = MetaArm {
            second_cut: None,
            ..arm
        };
        let found = meta_reorders_of(&late, &[none])[0];
        assert_eq!((found.second_applied, found.reordered), (None, false));
    }

    /// A merge changes no other draw of its seed. Its operator's last request falls so early that what it
    /// begins is over when the last fault heals, on every seed. A seed has a merge where it draws a shape,
    /// asks for one and has room for it, and there are enough of those.
    // D-280
    #[test]
    fn a_merge_is_drawn_beside_the_others_and_ends_before_the_last_heal() {
        let (mut merges, mut beside) = (0, 0);
        for seed in 0..4096 {
            let drawn = Schedule::draw(seed);
            assert!(drawn.merges_end_before_the_heal(), "seed {seed}");
            for merge in &drawn.merges {
                assert!(merge.last + merges::OVER_WITHIN <= drawn.last_heal());
                assert!(!Schedule::draws_no_shape(seed), "seed {seed}");
                merges += 1;
                beside += usize::from(merge.beside.is_some());
            }
            let mut others = drawn;
            others.merges.clear();
            assert_eq!(others, Schedule::without_merges(seed), "seed {seed}");
        }
        assert!(
            merges > 1000 && beside > 400,
            "{merges} merges, {beside} with a request beside"
        );
    }

    /// A shape is a schedule the sweep can take: a drawn schedule keeps every draw of the plain
    /// one (D-031's stream of its own), adds the shapes, and on one seed in [`PLAIN_ONE_IN`]
    /// adds nothing. Over the shaped schedule it adds the reorder arm and nothing else (PROPOSED
    /// D-135).
    // PROPOSED(D-131)
    #[test]
    fn a_harder_move_is_drawn_behind_the_plain_one() {
        let mut kinds: BTreeMap<&str, usize> = BTreeMap::new();
        for seed in 0..4096 {
            let plain = Schedule::moving_plainly(seed);
            let mut drawn = Schedule::without_merges(seed);
            let Some(moved) = drawn.moves.pop() else {
                assert_eq!(drawn, plain);
                continue;
            };
            let was = plain.moves[0];
            let numbers = |of: moves::Move| (of.key, of.from, of.to);
            assert_eq!(numbers(moved), numbers(was));
            let (kind, at) = match moved.kind {
                moves::Kind::Replace => ("plain", was.at),
                moves::Kind::Back(_) => ("back", was.at / 3),
                moves::Kind::AfterSplit(_) => ("split", was.at / 2),
                // The arm goes in as the other ones do, and its move fires as it begins.
                moves::Kind::LeaderLost => {
                    let arm = |fault: &Fault| matches!(fault, Fault::CrashFeeding { .. });
                    let i = drawn.faults.iter().position(arm).expect("the arm");
                    drawn.faults.remove(i);
                    drawn.gaps.remove(i);
                    drawn.picks.remove(i);
                    assert!(2 * i <= drawn.faults.len());
                    let before = drawn.faults.iter().zip(&drawn.gaps).take(i);
                    let at = before.map(|(fault, gap)| fault.length() + *gap).sum();
                    ("lost", at)
                }
            };
            assert_eq!(moved.at, at);
            assert_eq!(drawn, Schedule::without_moves(seed));
            *kinds.entry(kind).or_default() += 1;
        }
        let all: usize = kinds.values().sum();
        assert_eq!(kinds.len(), 4, "{kinds:?}");
        assert!(2 * kinds["plain"] > all, "{kinds:?}");
    }

    /// A run allows every read of its bursts beside the clients', and nothing for any other load.
    // D-289
    #[test]
    fn a_run_allows_the_reads_of_its_bursts_beside_the_clients() {
        let every = Duration::from_millis(1);
        let of = |loads: &[Load]| {
            let mut schedule = Schedule::plain(1);
            let action = schedule.actions[0];
            schedule.actions = loads
                .iter()
                .map(|&load| Action { load, ..action })
                .collect();
            schedule.reads_outstanding() - READS_OUTSTANDING
        };
        let burst = |count| Load::ReadBurst {
            count,
            every,
            lead: 3,
        };
        let writes = Load::WriteBurst {
            count: 9,
            every,
            lead: 3,
        };
        let stale = Load::StaleCache {
            transfer_after: every,
            ask_after: every,
        };
        assert_eq!(of(&[Load::Clients, writes, stale]), 0);
        assert_eq!(
            of(&[burst(14), writes, Load::Clients, burst(13), stale]),
            27
        );
    }

    #[test]
    fn the_shapes_are_drawn_over_the_plain_schedule_from_streams_of_their_own() {
        let mut none = 0;
        let (mut clients, mut writes, mut reads, mut stale, mut arms) = (0, 0, 0, 0, 0);
        let mut reorders = 0;
        for seed in 0..512 {
            let plain = Schedule::plain(seed);
            assert!(
                plain.actions.iter().all(|a| a.load == Load::Clients),
                "a plain schedule draws no load"
            );
            assert!(
                !plain
                    .faults
                    .iter()
                    .any(|f| matches!(f, Fault::SplitFromRestarted { .. }))
            );
            let mut drawn = Schedule::moving_plainly(seed);
            if drawn == plain {
                none += 1;
                assert_eq!(Schedule::draw(seed), plain);
                continue;
            }
            // D-239: one move over the schedule that has none, every other draw where it fell.
            let moved = drawn.moves.pop().expect("a shaped seed draws a move");
            assert!(
                moved.at < drawn.faults_span() && moved.key < KEYS,
                "{moved:?}"
            );
            assert_eq!(drawn, Schedule::without_moves(seed));
            assert_eq!(drawn.drifts, plain.drifts);
            assert_eq!(drawn.skews, plain.skews);
            assert_eq!(drawn.actions.len(), plain.actions.len());
            for (d, p) in drawn.actions.iter().zip(&plain.actions) {
                assert_eq!(
                    (d.at, d.kind, d.range, d.pick),
                    (p.at, p.kind, p.range, p.pick)
                );
                match d.load {
                    Load::Clients => clients += 1,
                    Load::WriteBurst { .. } => writes += 1,
                    Load::ReadBurst { .. } => reads += 1,
                    Load::StaleCache { .. } => stale += 1,
                }
            }
            let rest: Vec<Fault> = drawn
                .faults
                .iter()
                .copied()
                .filter(|f| {
                    !matches!(
                        f,
                        Fault::SplitFromRestarted { .. } | Fault::MetaReorder { .. }
                    )
                })
                .collect();
            assert_eq!(rest, plain.faults);
            let count = |want: fn(&Fault) -> bool| drawn.faults.iter().filter(|f| want(f)).count();
            arms += count(|f| matches!(f, Fault::SplitFromRestarted { .. }));
            // PROPOSED(D-135): one reorder arm in the first half of the faults, over the
            // schedule D-131 drew, every other draw where it fell.
            let at = drawn
                .faults
                .iter()
                .position(|f| matches!(f, Fault::MetaReorder { .. }))
                .expect("a shaped seed draws the reorder arm");
            assert_eq!(count(|f| matches!(f, Fault::MetaReorder { .. })), 1);
            assert!(
                at <= (drawn.faults.len() - 1) / 2,
                "in the first half: {at}"
            );
            let mut shaped = drawn.clone();
            shaped.faults.remove(at);
            shaped.gaps.remove(at);
            shaped.picks.remove(at);
            assert_eq!(shaped, Schedule::shaped(seed));
            reorders += 1;
        }
        assert!(
            none > 0 && none < 512 / 4,
            "about one seed in {PLAIN_ONE_IN} draws none: {none} of 512"
        );
        assert!(writes > 0 && reads > 0 && stale > 0 && clients > 0 && arms > 0);
        assert_eq!(
            reorders + none,
            512,
            "every shaped seed draws the reorder arm"
        );
    }

    /// What a scripted server answers the `k`th ask the asker sends, counted across the three
    /// servers from 0, under number `seq`: each reply sent after a wait in milliseconds, the waits
    /// one after another from the ask's arrival.
    type Script = dyn Fn(usize, u64) -> Vec<(u64, Reply)> + Send + Sync;

    /// The number the scripted asker asks under, and the range that it asks to split.
    const ASKER: u64 = 7;
    const ASKED: u64 = 20;

    /// One split's asker against three scripted servers on a network with neither drops nor
    /// duplicates, its window opened from a heal at `heal` ms (D-143): every ask the servers
    /// received, as (when, which server, under what number), and the driver's record.
    fn asker_against(heal: u64, script: Arc<Script>) -> (Vec<(Instant, u64, u64)>, DriverStats) {
        let mut sim = Sim::new(SimConfig::new(7));
        let asks: Arc<Mutex<Vec<(Instant, u64, u64)>>> = Arc::default();
        for id in 1..=BOOTSTRAP {
            let node = sim.add_node();
            let env = sim.env(node);
            let inner = env.clone();
            let (asks, script) = (asks.clone(), script.clone());
            env.spawn("scripted-server", async move {
                let sock = inner.net().bind(server_addr(id)).await.expect("bound");
                while let Ok((from, bytes)) = sock.recv().await {
                    let asked = RangedRequest::decode(bytes).expect("a ranged request");
                    let (client, seq) = (asked.request.client, asked.request.seq);
                    let k = {
                        let mut asks = lock(&asks);
                        asks.push((inner.clock().now(), id, seq));
                        asks.len() - 1
                    };
                    for (after, reply) in script(k, seq) {
                        inner.clock().sleep(Duration::from_millis(after)).await;
                        let answer = RangedResponse {
                            range: asked.range,
                            response: ananke_raft::client::Response { client, seq, reply },
                        };
                        let _ = sock.send(from, answer.encode()).await;
                    }
                }
            });
        }
        let admin = sim.add_node();
        let driver: Driver = Arc::default();
        lock(&driver).outstanding += 1;
        let env = sim.env(admin);
        let inner = env.clone();
        env.spawn(
            "split-admin",
            split_admin(
                inner,
                ASKER,
                1,
                ASKED,
                FIRST_GENERATION,
                key(5),
                driver.clone(),
                Duration::ZERO,
                at(heal),
            ),
        );
        sim.run_until(at(10_000));
        let stats = lock(&driver).clone();
        assert_eq!(stats.outstanding, 0, "the asker stopped");
        let asks = lock(&asks).clone();
        (asks, stats)
    }

    fn no_range_id() -> Reply {
        Reply::Outcome(Outcome::Refused(SplitRefusal::NoRangeId))
    }

    fn split_done() -> Reply {
        Reply::Outcome(Outcome::Done)
    }

    /// D-143's (2): from its first `NoRangeId` the asker asks until its window closes, D-092's
    /// bound past the heal or past that refusal, whichever is later, and one `RETRY_WAIT` more;
    /// not the thirteen asks D-131's count gave it. Against servers that refuse every split
    /// `NoRangeId` it stops with no answer at the window's close and asks nothing at or after it.
    // D-143
    #[test]
    fn the_asker_refused_asks_until_its_window_closes_and_not_by_a_count() {
        let bound = election_max() * LIVENESS_TIMEOUTS;
        assert_eq!(
            window_closes(at(3_000), at(2)),
            at(3_000) + bound + RETRY_WAIT
        );
        assert_eq!(window_closes(at(0), at(2)), at(2) + bound + RETRY_WAIT);
        for heal in [3_000, 0] {
            let (asks, stats) = asker_against(heal, Arc::new(|_, _| vec![(0, no_range_id())]));
            assert_eq!(stats.retried.len(), 1, "{stats:?}");
            let retried = &stats.retried[0];
            assert!(!retried.answered, "{retried:?}");
            let closes = window_closes(at(heal), retried.refused);
            assert!(
                asks.iter().all(|(when, _, _)| *when < closes),
                "an ask at or after the window closed at {closes:?}: {asks:?}"
            );
            assert!(
                retried.ended >= closes && retried.ended < closes + SPLIT_RETRY + RETRY_WAIT,
                "heal at {heal} ms: stopped at {:?}, the window closing at {closes:?}",
                retried.ended
            );
            let count = usize::try_from(ASKS).expect("small") + 1;
            assert!(
                asks.len() > count,
                "heal at {heal} ms: {} asks, no more than D-131's count",
                asks.len()
            );
            assert_eq!(stats.splits_unanswered, 1);
        }
    }

    /// D-143's (1): an answer already queued when the asker asks is not that ask's answer. Here
    /// the first ask's `NoRangeId` arrives twice, as a network duplicate would bring it, and the
    /// second ask is answered done 50 ms after it arrives. The copy is dropped, not read as the
    /// second ask's refusal; counted once; and the asker asks twice and ends on the done.
    // D-143
    #[test]
    fn the_asker_reads_no_queued_answer_as_the_answer_to_its_next_ask() {
        let (asks, stats) = asker_against(
            0,
            Arc::new(|k, _| match k {
                0 => vec![(0, no_range_id()), (0, no_range_id())],
                _ => vec![(50, split_done())],
            }),
        );
        assert_eq!(asks.len(), 2, "{asks:?}");
        assert_eq!(stats.refused.get("no-range-id"), Some(&1), "{stats:?}");
        assert_eq!(stats.no_range_id.len(), 1, "{stats:?}");
        assert_eq!(stats.splits_done, 1);
        let retried = &stats.retried[0];
        assert!(retried.answered && retried.refusal.is_none(), "{retried:?}");
        assert!(
            retried.ended >= asks[1].0 + Duration::from_millis(50),
            "ended on the second ask's own answer: {retried:?}, {asks:?}"
        );
    }

    /// D-143's (1), the other half: a done found queued is taken, not dropped. The first ask is
    /// refused `NoRangeId` and then answered done 100 ms later, inside the asker's
    /// `SPLIT_RETRY`, as where a copy of the split had been proposed; every later ask is met with
    /// silence. The asker ends on that done before it asks again.
    // D-143
    #[test]
    fn the_asker_takes_a_done_it_finds_queued() {
        let (asks, stats) = asker_against(
            0,
            Arc::new(|k, _| match k {
                0 => vec![(0, no_range_id()), (100, split_done())],
                _ => Vec::new(),
            }),
        );
        assert_eq!(asks.len(), 1, "{asks:?}");
        assert_eq!(stats.splits_done, 1, "{stats:?}");
        let retried = &stats.retried[0];
        assert!(retried.answered && retried.refusal.is_none(), "{retried:?}");
        assert!(
            retried.ended < retried.refused + SPLIT_RETRY + Duration::from_millis(5),
            "ended on the queued done, before asking again: {retried:?}"
        );
    }

    /// D-143's (3): once refused, the asker waits `RETRY_WAIT` for an answer, not `SPLIT_WAIT`,
    /// then tries the next node under a number the leader has not seen. Here the second ask is met
    /// with silence and the next node answers done.
    // D-143
    #[test]
    fn the_asker_refused_waits_a_short_while_for_an_answer_and_then_asks_anew() {
        let (asks, stats) = asker_against(
            0,
            Arc::new(|k, _| match k {
                0 => vec![(0, no_range_id())],
                1 => Vec::new(),
                _ => vec![(0, split_done())],
            }),
        );
        assert_eq!(asks.len(), 3, "{asks:?}");
        assert_eq!(
            (asks[1].1, asks[1].2, asks[2].1, asks[2].2),
            (1, ASKER, 2, ASKER + ASK_ANEW),
            "the silent ask's next goes to the next node under a new number: {asks:?}"
        );
        let silent = asks[2].0.duration_since(asks[1].0);
        assert!(
            silent >= SPLIT_RETRY && silent < SPLIT_RETRY + Duration::from_millis(5),
            "waited {silent:?} on the silent ask, where about `SPLIT_RETRY` is the wait"
        );
        assert!(stats.retried[0].answered, "{stats:?}");
    }

    /// Seed 18925's mechanism, D-131's fix, which D-143 keeps: an asker whose count went on
    /// bounces and whose first `NoRangeId` came on the count's last ask still opens its window and
    /// retries after it. Here every node answers `NotLeader` naming none to the count's first
    /// `ASKS - 1` asks, `NoRangeId` to its last and done to every ask after it: the asker asks
    /// `ASKS + 1` times, the last a retry `SPLIT_RETRY` after the refusal, and ends on its done.
    /// With the refusal on the count's last ask ending the asker, seed 18925's bug, it fails.
    // D-131
    // D-143
    #[test]
    fn the_asker_refused_on_the_last_ask_of_its_count_still_retries() {
        let count = usize::try_from(ASKS).expect("small");
        let (asks, stats) = asker_against(
            0,
            Arc::new(move |k, _| {
                if k + 1 < count {
                    vec![(0, Reply::NotLeader { leader: None })]
                } else if k + 1 == count {
                    vec![(0, no_range_id())]
                } else {
                    vec![(0, split_done())]
                }
            }),
        );
        assert_eq!(asks.len(), count + 1, "{asks:?}");
        assert_eq!(stats.no_range_id.len(), 1, "{stats:?}");
        assert_eq!(stats.retried.len(), 1, "{stats:?}");
        let retried = &stats.retried[0];
        assert!(retried.answered && retried.refusal.is_none(), "{retried:?}");
        assert!(
            asks[count - 1].0 <= retried.refused && asks[count].0 >= retried.refused + SPLIT_RETRY,
            "the refusal came on the count's last ask and the retry after it: {retried:?}, {asks:?}"
        );
        assert_eq!(stats.splits_done, 1, "{stats:?}");
        assert_eq!(stats.splits_unanswered, 0, "{stats:?}");
    }

    /// Before its first `NoRangeId` the asker still asks `ASKS` times and stops (D-131): an asker
    /// every node answers `NotLeader` naming none is no retry, opens no window and is not
    /// recorded as one.
    // D-131
    // D-143
    #[test]
    fn the_asker_never_refused_stops_after_its_count() {
        let (asks, stats) = asker_against(
            3_000,
            Arc::new(|_, _| vec![(0, Reply::NotLeader { leader: None })]),
        );
        assert_eq!(
            asks.len(),
            usize::try_from(ASKS).expect("small"),
            "{asks:?}"
        );
        assert!(stats.retried.is_empty(), "{stats:?}");
        assert_eq!(stats.splits_unanswered, 1);
    }

    /// The answer to a split while a change of the range's voters is under way at its leader.
    fn voters_changing() -> Reply {
        Reply::Outcome(Outcome::Refused(SplitRefusal::ConfigurationChanging))
    }

    /// What D-092's check says of the one asker in `stats`, on a run that healed at [`HEAL`], where
    /// the split it asked for applied at `applied`, if it did. The check has to ask of it, so that
    /// its silence means something.
    fn verdict_on(stats: &DriverStats, applied: Option<Instant>) -> Result<(), String> {
        verdict_beside(stats, applied, Vec::new())
    }

    /// [`verdict_on`], where the trace holds the records of `change` too.
    // D-237
    fn verdict_beside(
        stats: &DriverStats,
        applied: Option<Instant>,
        change: Vec<TraceRecord>,
    ) -> Result<(), String> {
        let retried = &stats.retried[0];
        let mut records = vec![
            recovered(100, 1, ROOT_RANGE, RecoveredAs::Neither),
            recovered(100, 2, retried.range, RecoveredAs::Neither),
        ];
        records.extend(applied.map(|at| {
            let split = TraceEvent::RangeSplit {
                range: retried.range,
                right: RIGHT,
                key: user_key(&retried.key),
                index: SPLIT_AT,
            };
            TraceRecord {
                at,
                ..record(0, 2, split)
            }
        }));
        records.extend(change);
        records.sort_by_key(|record| record.at);
        let mut report = report_over(records, 0);
        report.driver = stats.clone();
        assert_eq!(
            report.retries_asked(),
            stats.retried,
            "the check asks of it"
        );
        report.retries_take_effect()
    }

    /// #365: a change of the range's voters is under way when the asker retries, and it ends inside
    /// the window. The leader refuses the first ask `NoRangeId` and the ten after it
    /// `configuration-changing`, the last of them past the heal; then the change is over and the
    /// split is done. The asker asks the same server again after each refusal, `SPLIT_RETRY` later
    /// and under the same number. The refusals are counted apart, and D-092's check passes it.
    // D-237
    #[test]
    fn a_change_of_voters_that_ends_inside_the_window_lets_the_retry_take_effect() {
        let refusals = 10;
        let (asks, stats) = asker_against(
            HEAL,
            Arc::new(move |k, _| match k {
                0 => vec![(0, no_range_id())],
                k if k <= refusals => vec![(0, voters_changing())],
                _ => vec![(40, split_done())],
            }),
        );
        assert_eq!(asks.len(), refusals + 2, "{asks:?}");
        assert!(
            asks.iter().all(|ask| (ask.1, ask.2) == (1, ASKER)),
            "every retry goes to the leader that refused, under one number: {asks:?}"
        );
        assert!(
            asks.windows(2)
                .all(|two| two[1].0.duration_since(two[0].0) >= SPLIT_RETRY),
            "{asks:?}"
        );
        assert_eq!(
            stats.refused,
            BTreeMap::from([("configuration-changing", 10), ("no-range-id", 1)])
        );
        assert_eq!(
            (
                stats.no_range_id.len(),
                stats.splits_done,
                stats.splits_unanswered
            ),
            (1, 1, 0),
            "{stats:?}"
        );
        let retried = &stats.retried[0];
        assert_eq!(
            (retried.answered, retried.refusal, retried.changing.len()),
            (true, None, refusals),
            "{retried:?}"
        );
        let last = retried.changing[refusals - 1];
        assert!(
            retried.changing[0] < at(HEAL) && at(HEAL) < last,
            "the change is under way at the heal: {retried:?}"
        );
        let applied = retried.ended - Duration::from_millis(60);
        assert!(last < applied, "the split waits for the change's end");
        verdict_on(&stats, Some(applied)).unwrap();
    }

    /// `node`'s record that it holds the asker's range under `voters`, or that its configuration at
    /// `index` is that one, joint with `new` where that is not empty.
    fn configured(ms: u64, node: u32, index: u64, voters: &[u64], new: &[u64]) -> TraceRecord {
        let event = TraceEvent::RaftConfig {
            server: u64::from(node),
            range: ASKED,
            index,
            old: voters.to_vec(),
            new: new.to_vec(),
            joint: !new.is_empty(),
            learners: Vec::new(),
        };
        record(ms, node, event)
    }

    /// `node` takes office in the asker's range, or leaves it.
    fn office(ms: u64, node: u32, role: &'static str) -> TraceRecord {
        let event = TraceEvent::RaftTerm {
            server: u64::from(node),
            range: ASKED,
            term: 2,
            role,
            received: None,
        };
        record(ms, node, event)
    }

    fn accepted(ms: u64, node: u32, voters: &[u64]) -> TraceRecord {
        let event = TraceEvent::RaftChangeAccepted {
            range: ASKED,
            voters: voters.to_vec(),
            applied: 5,
            term: 2,
        };
        record(ms, node, event)
    }

    fn committed(ms: u64, node: u32, index: u64) -> TraceRecord {
        let event = TraceEvent::RaftCommit {
            server: u64::from(node),
            range: ASKED,
            term: 2,
            index,
        };
        record(ms, node, event)
    }

    /// Server 2 leads the asker's range and accepts at `began` that node 4 takes node 1's place. The
    /// change is committed at `over`, if it ends.
    fn a_change(began: u64, over: Option<u64>) -> Vec<TraceRecord> {
        let mut records = vec![
            configured(110, 2, 0, &[1, 2, 3], &[]),
            office(120, 2, "leader"),
            accepted(began, 2, &[2, 3, 4]),
            configured(began + 10, 2, 40, &[1, 2, 3], &[2, 3, 4]),
        ];
        if let Some(over) = over {
            records.push(configured(over - 10, 2, 41, &[2, 3, 4], &[]));
            records.push(committed(over, 2, 41));
        }
        records
    }

    fn ms_of(at: Instant) -> u64 {
        u64::try_from(at.duration_since(Instant::ZERO).as_millis()).expect("small")
    }

    /// The time in which a change of the voters is under way is not counted: a correct move can last
    /// longer than the bound on a retry. The leader refuses 24 retries `configuration-changing`, the
    /// last 2.5 s and more past the heal, and then the split is done. The asker asks past its window
    /// for it. With the change in the trace the check passes. The same answers fail it where the
    /// trace has no change, and where it has one that was over at the heal.
    // D-237
    #[test]
    fn a_change_of_voters_longer_than_the_bound_lets_the_retry_take_effect() {
        let refusals = 24;
        let (_, stats) = asker_against(
            HEAL,
            Arc::new(move |k, _| match k {
                0 => vec![(0, no_range_id())],
                k if k <= refusals => vec![(0, voters_changing())],
                _ => vec![(40, split_done())],
            }),
        );
        let retried = &stats.retried[0];
        let bound = election_max() * LIVENESS_TIMEOUTS;
        assert_eq!(
            (retried.answered, retried.changing.len()),
            (true, refusals),
            "{retried:?}"
        );
        let last = retried.changing[refusals - 1];
        assert!(
            last > window_closes(at(HEAL), retried.refused),
            "it is refused past its window: {retried:?}"
        );
        let applied = Some(retried.ended - Duration::from_millis(60));
        let while_it_lasts = a_change(200, Some(ms_of(last) + 1));
        verdict_beside(&stats, applied, while_it_lasts).unwrap();
        for change in [Vec::new(), a_change(200, Some(HEAL))] {
            let why =
                verdict_beside(&stats, applied, change).expect_err("late, and nothing let go");
            assert!(why.ends_with(&format!(", over {bound:?}")), "{why}");
        }
    }

    /// A leader that answers nothing once its change is over is reported, whatever the trace has of
    /// the change: the asker asks for a whole bound past the last refusal, and has no answer.
    // D-237
    #[test]
    fn silence_after_a_change_of_voters_is_reported() {
        let refusals = 24;
        let (_, stats) = asker_against(
            HEAL,
            Arc::new(move |k, _| match k {
                0 => vec![(0, no_range_id())],
                k if k <= refusals => vec![(0, voters_changing())],
                _ => Vec::new(),
            }),
        );
        let retried = &stats.retried[0];
        let last = retried.changing[refusals - 1];
        let asked = retried.ended.duration_since(last);
        let bound = election_max() * LIVENESS_TIMEOUTS;
        assert!(
            !retried.answered && asked > bound && asked < bound + 3 * RETRY_WAIT,
            "one bound past the last refusal: {asked:?}, {retried:?}"
        );
        for over in [Some(ms_of(last) + 1), None] {
            let why = verdict_beside(&stats, None, a_change(200, over)).expect_err("no answer");
            assert!(why.contains("with no answer"), "{why}");
        }
    }

    /// Whether an asker is late whose split took effect `took` past the heal, with a change of its
    /// range's voters under way for `changing` of that. `refused_for_it` says whether one of its
    /// retries was refused for that change.
    // D-237
    fn is_late(took: Duration, changing: Duration, refused_for_it: bool) -> bool {
        let heal = at(HEAL);
        let ended = heal + took;
        let asker = Retried {
            range: ASKED,
            key: key(4),
            refused: at(900),
            ended,
            answered: true,
            refusal: None,
            changing: refused_for_it.then_some(ended).into_iter().collect(),
        };
        let fate = SplitFate {
            applied: Some(ended),
            outside: None,
            changing,
        };
        let bound = election_max() * LIVENESS_TIMEOUTS;
        asker.took_no_effect(heal, bound, fate).is_some()
    }

    /// A change of the voters lets an asker go nothing that was refused `NoRangeId` alone, however
    /// long it was under way: it is not what held the split up.
    // D-237
    #[test]
    fn a_change_of_voters_lets_nothing_go_to_an_asker_it_did_not_refuse() {
        let bound = election_max() * LIVENESS_TIMEOUTS;
        let ms = Duration::from_millis;
        for changing in [Duration::ZERO, ms(1), ms(700), MOVE_BOUND] {
            assert!(!is_late(bound, changing, false), "{changing:?}");
            assert!(is_late(bound + ms(1), changing, false), "{changing:?}");
        }
        assert!(!is_late(bound + ms(1), ms(1), true), "refused for it once");
    }

    /// What a change of the voters lets go is its time in the trace and at most the bound on a move.
    // D-237
    #[test]
    fn a_change_of_voters_counts_for_at_most_the_bound_on_a_move() {
        let bound = election_max() * LIVENESS_TIMEOUTS;
        let ms = Duration::from_millis;
        for (changing, let_go) in [
            (Duration::ZERO, Duration::ZERO),
            (ms(700), ms(700)),
            (MOVE_BOUND, MOVE_BOUND),
            (MOVE_BOUND + ms(500), MOVE_BOUND),
        ] {
            assert!(!is_late(bound + let_go, changing, true), "{changing:?}");
            assert!(
                is_late(bound + let_go + ms(1), changing, true),
                "{changing:?}"
            );
        }
    }

    /// From which record to which a change of a range's voters is under way (`changing::under_way`),
    /// one shape each.
    // D-237
    #[test]
    fn a_change_of_voters_is_under_way_by_its_leaders_own_records() {
        let spans = |records: &[TraceRecord]| -> Vec<(u64, Option<u64>)> {
            let read = changing::under_way(records, ASKED).into_iter();
            read.map(|(began, over)| (ms_of(began), over.map(ms_of)))
                .collect()
        };
        let started = [
            configured(110, 2, 0, &[1, 2, 3], &[]),
            office(120, 2, "leader"),
        ];
        let with = |more: Vec<TraceRecord>| -> Vec<TraceRecord> {
            started.iter().cloned().chain(more).collect()
        };
        assert_eq!(spans(&a_change(200, Some(900))), [(200, Some(900))]);
        assert_eq!(spans(&a_change(200, None)), [(200, None)]);
        assert!(spans(&started).is_empty(), "a leader with no change");
        // A change that is not in the log yet goes with its leader's office, or with its node.
        let crash = TraceEvent::NodeCrashed {
            node: NodeId::new(2),
        };
        for end in [office(500, 2, "follower"), record(500, 2, crash)] {
            // Back in office it has no such change any more.
            let back = office(700, 2, "leader");
            let given_up = with(vec![accepted(200, 2, &[2, 3, 4]), end, back]);
            assert_eq!(spans(&given_up), [(200, Some(500))]);
        }
        // A leader that gives a change up has none from there on, and takes another one later.
        let gives_up = |range, voters: &[u64]| TraceEvent::RaftChangeGivenUp {
            range,
            voters: voters.to_vec(),
            silent: 4,
            term: 2,
        };
        let mut given_up = with(vec![
            accepted(200, 2, &[2, 3, 4]),
            record(500, 2, gives_up(ASKED, &[2, 3, 4])),
        ]);
        assert_eq!(spans(&given_up), [(200, Some(500))]);
        given_up.push(accepted(700, 2, &[1, 3, 4]));
        assert_eq!(spans(&given_up), [(200, Some(500)), (700, None)]);
        // One of another range, or by another node, is not this leader's.
        for (node, range) in [(2, RIGHT), (3, ASKED)] {
            let other = record(500, node, gives_up(range, &[2, 3, 4]));
            let goes_on = with(vec![accepted(200, 2, &[2, 3, 4]), other]);
            assert_eq!(spans(&goes_on), [(200, None)]);
        }
        // Asked for the voters that it has, a leader accepts that and changes nothing.
        let same = with(vec![accepted(200, 2, &[1, 2, 3])]);
        assert!(spans(&same).is_empty(), "{:?}", spans(&same));
        // The new configuration in the log is not enough: it has to be committed.
        let mut uncommitted = a_change(200, Some(900));
        uncommitted.pop();
        assert_eq!(spans(&uncommitted), [(200, None)]);
        // A server that does not lead refuses no split, joint or not. One that takes office with the
        // joint entry in its log does.
        let joint = configured(300, 3, 40, &[1, 2, 3], &[2, 3, 4]);
        let mut follows = vec![joint];
        assert!(spans(&follows).is_empty(), "{:?}", spans(&follows));
        follows.push(office(400, 3, "leader"));
        assert_eq!(spans(&follows), [(400, None)]);
        // Another range's change is no change of this one.
        assert!(changing::under_way(&a_change(200, None), RIGHT).is_empty());
    }

    /// #365, the other half: a change that never ends is still reported. Every retry is refused
    /// `configuration-changing`; the asker asks for the bound on a move past its window, stops with
    /// no answer, and D-092's check says so and names the refusals, whether the trace has a change
    /// or none.
    // D-237
    #[test]
    fn a_change_of_voters_that_never_ends_is_still_reported() {
        let (asks, stats) = asker_against(
            HEAL,
            Arc::new(|k, _| match k {
                0 => vec![(0, no_range_id())],
                _ => vec![(0, voters_changing())],
            }),
        );
        let retried = &stats.retried[0];
        assert!(!retried.answered, "{retried:?}");
        let closes = window_closes(at(HEAL), retried.refused) + MOVE_BOUND;
        assert!(
            asks.iter().all(|ask| ask.0 < closes) && retried.ended >= closes,
            "it asks until {closes:?} and no longer: {retried:?}, {asks:?}"
        );
        assert_eq!(retried.changing.len(), asks.len() - 1, "{retried:?}");
        assert_eq!(stats.splits_unanswered, 1, "{stats:?}");
        let why = verdict_on(&stats, None).expect_err("the retry never took effect");
        verdict_beside(&stats, None, a_change(200, None)).expect_err("the change never ends");
        let named = format!(
            "with no answer; {} of its retries were refused `configuration-changing`, the last at \
             {:?}",
            asks.len() - 1,
            retried.changing.last().expect("refused")
        );
        assert!(why.contains(&named), "{why}");
    }

    /// Inside the window a queued `configuration-changing` is no answer to the ask about to go, as a
    /// queued `NoRangeId` is none (D-143). The second ask's refusal arrives twice; the copy is
    /// dropped and not counted, and the third ask ends on its own answer, 50 ms after it arrives.
    // D-237
    #[test]
    fn the_asker_drops_a_queued_copy_of_a_refusal_while_the_voters_change() {
        let (asks, stats) = asker_against(
            0,
            Arc::new(|k, _| match k {
                0 => vec![(0, no_range_id())],
                1 => vec![(0, voters_changing()), (0, voters_changing())],
                _ => vec![(50, split_done())],
            }),
        );
        assert_eq!(asks.len(), 3, "{asks:?}");
        let retried = &stats.retried[0];
        assert_eq!(
            (
                retried.answered,
                retried.changing.len(),
                stats.refused.get("configuration-changing")
            ),
            (true, 1, Some(&1)),
            "{stats:?}"
        );
        assert!(
            retried.ended >= asks[2].0 + Duration::from_millis(50),
            "ended on the third ask's own answer: {retried:?}, {asks:?}"
        );
    }

    /// Before a `NoRangeId` has opened the window, `configuration-changing` ends the asker as any
    /// other refusal does: it asked once, and it is no retry that the check asks of.
    // D-237
    #[test]
    fn a_change_of_voters_before_the_window_ends_the_asker() {
        let (asks, stats) = asker_against(HEAL, Arc::new(|_, _| vec![(0, voters_changing())]));
        assert_eq!(asks.len(), 1, "{asks:?}");
        assert_eq!(
            stats.refused,
            BTreeMap::from([("configuration-changing", 1)])
        );
        assert!(stats.retried.is_empty(), "{stats:?}");
        assert_eq!(stats.splits_unanswered, 0, "{stats:?}");
    }
}

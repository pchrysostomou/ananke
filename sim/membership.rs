//! The membership scenario (SPEC §3, RAFT.md §1): 3 → 5 → 3 under partition.
//!
//! Five server nodes run from the start so trace node ids line up, but servers 4
//! and 5 begin with empty stores outside the initial configuration {1, 2, 3}: no
//! voters, no log, sitting quiet until a leader's entries reach them. An operator
//! asks for the change to {1, 2, 3, 4, 5}; a partition drawn from the seed lands
//! during the change and puts the leader in force on the minority side of the old
//! voters — either alone with client 1, or keeping servers 4 and 5, the shape
//! where a broken joint-majority rule commits against a disjoint majority. The
//! partition heals, the change completes (the operator asks again if the
//! partition killed it: the request is idempotent for the same voters, D-029),
//! leadership is handed to server 4 or 5 on some seeds, and the operator shrinks
//! back to {1, 2, 3} under another partition; a leader outside `C_new` completing
//! that change steps down.
//!
//! Membership changes and snapshots run on one schedule (issue #46, PROPOSED D-058).
//! The servers run the sweep's snapshot threshold of 12, so leaders take checkpoints
//! and compact routinely, and the operator asks for the grow only of a leader that has
//! compacted since it took office, and of that leader alone, following no hint: the
//! empty servers 4 and 5 are then behind its compacted prefix from the start, and the
//! first leader to catch them up as learners feeds them a snapshot. Every seed is asked
//! to show one in a joiner's learner phase ([`Report::snapshot_fed_joiners`]), and a
//! refusal for anything but lost state fails the run, so a configuration key an
//! install's repair wrote out of step with its log cannot pass as a re-seed.
//!
//! **Two clusters, one scenario** (PROPOSED D-084, following D-082). The driver above
//! is written once and driven against either of [`raft::Cluster`]'s two systems.
//! [`Cluster::OneGroup`] is `ananke_raft::run`, the five one-group servers this
//! scenario has always run, drawing from exactly the streams it drew from before the
//! enum existed, so seed 7's trace is byte for byte the trace it was pinned on.
//! [`Cluster::Node`] is SHARD.md §4's node: `ananke_shard::server::run`, **four ranges
//! on every one of the five nodes**, each range placed as today's one group is —
//! servers 1 to 3 its voters, servers 4 and 5 outside it. These two hold no replica of
//! it until its leader fills their placeholder with a snapshot (D-109). What
//! differs between them is small and is all on the enum and the four functions below:
//! how a server is spawned, which ranges it holds, which range a partition's leader is
//! read of, how a request is encoded, and whether a joining server is fed by snapshot.
//! Which change is asked for when, what the partition cuts and what the checks demand
//! is the same code either way, so the two cannot drift apart.
//!
//! **What four ranges make possible and one group could not** is the other half of
//! issue #46's extension: *a change of one range while another range on the same node
//! is changing*. **What produces it is that the grow, and later the shrink, is asked
//! of every range** — a node then carries several ranges' joint configurations at
//! once. The stagger interleaves the four requests rather than firing them as one,
//! which is a truer shape, but it is **not** the cause:
//! measured with the stagger set to zero, the overlap is still on 100 of 100 seeds.
//! [`Report::witnessed_joint_overlap`] is asked of every seed and names the node and
//! the two ranges. On one group there is one range and no overlap to have, which is
//! why this could not be asserted before.
//!
//! **What this scenario keeps unreached is asserted absent, with its reason, on every
//! seed** (CLAUDE.md): its node cluster runs at [`NODE_SNAPSHOT_THRESHOLD`], `1 << 30`,
//! so no replica reaches the threshold and no leader compacts its log. The raft-arms
//! sweep runs its node at 12 and measures that on every seed (PROPOSED D-086); this
//! scenario's rates and bounds were measured without it, and it keeps its own setting
//! rather than become a different scenario unmeasured (see the constant).
//! [`Report::check`] fails any seed on the node whose replicas reach the threshold: that
//! is the scenario's own configuration being held to, and the day it is changed the
//! sweep says so. A joiner is fed by a snapshot there all the same. It holds nothing of a
//! range, so the range's leader fills its placeholder with one (D-109), and the check asks
//! that of every joiner and every range where the grow completed. What issue #46 asks of a
//! joiner behind a compacted prefix stays asserted on [`Cluster::OneGroup`], unmoved and
//! unweakened.
//!
//! **On the node, servers 4 and 5 give their replicas up again** (D-166). A change back to
//! {1, 2, 3} drops them, or the change that was adding them is lost with its leader. They
//! hear no leader then, ask whether the range dropped them, and delete their replicas. So
//! this is the sweep that asks the election timer check and the majority rule of replicas
//! that their nodes removed ([`Report::judged`]).
//!
//! The checks are the sweep's (RAFT.md §2): the log invariants and rule folds,
//! commit majority against the configuration in force, linearizability, and, on
//! uniformly scheduled seeds, liveness after the last heal and the availability
//! criterion of SPEC §3: the longest gap in completed client operations, with the
//! time inside partition windows taken out — the partition itself may block
//! writes while the leader is on the minority side, so the clock for the bound
//! effectively starts at the heal. The bound is chosen so the correct server
//! never trips it (RAFT.md §5); at ten thousand seeds, on the schedule before D-058's
//! snapshots, the worst gap was 549 ms against its 2 s, and SPEC §3 states the
//! criterion as this bound.
//!
//! The pair rule (CLAUDE.md):
//! [`Variant::SingleMajorityInJointConsensus`](ananke_raft::core::Variant::SingleMajorityInJointConsensus)
//! must be
//! caught here on some seeds and the correct server must pass every one.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::moirae::Export;
use ananke_env::sim::{RunHeader, Sim, SimConfig, TraceRecord};
use ananke_env::{
    Clock, DropReason, Either, Environment, Instant, Network, NodeId, Socket, TraceEvent, race,
};
use ananke_raft::apply::Command;
use ananke_raft::client::{Reply, Request};
use ananke_raft::core::{RaftConfig, Variants};
use ananke_raft::store::LOST_STATE;
use ananke_raft::{NodeConfig, ServerId, invariants, run as run_server};
use ananke_storage::EngineConfig;
use moirae_sched::Policy;

use ananke_shard::descriptor::FIRST_GENERATION;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::ServerConfig;
use ananke_shard::variant::NodeVariants;

use crate::answers::Judge;
use crate::lin::{self, History};
use crate::raft::{
    self, CLIENTS, ClientStats, Cluster, DIR, DRIFT_BOUND_PPM, Judged, LIVENESS_TIMEOUTS, SLICE,
    TICK, admin_addr, client_on, election_max, leader_of_range, server_addr, server_of,
};

/// The raft sweep's snapshot threshold, which the membership servers run too, so that
/// leaders compact routinely and a server joining empty is fed a snapshot (D-030).
// PROPOSED(D-058): the membership scenario past the snapshot threshold.
pub const SNAPSHOT_THRESHOLD: u64 = 12;
/// The raft sweep's chunk size: an install takes several chunks.
// PROPOSED(D-058): the membership scenario past the snapshot threshold.
pub const SNAPSHOT_CHUNK: usize = 4096;
/// The **node** cluster's `snapshot_threshold`, `1 << 30`: far above what a run writes,
/// so no replica of the node cluster reaches it and no leader compacts its log. A take for
/// a joiner's placeholder asks for no threshold (D-109).
///
/// Until PROPOSED D-086 this was `raft::NODE_SNAPSHOT_THRESHOLD`, shared with the
/// raft-arms sweep, and the absence it produced had a different reason: the `snapshot`
/// task was not wired to the host. It is wired now (PROPOSED D-083), and the raft-arms
/// sweep runs its node at 12 and reaches the path on every seed. This scenario keeps
/// `1 << 30` as **its own** setting, because PROPOSED D-084's overlap, its rates and
/// tiers and its two per-range bounds were all measured with the path unreached, and a
/// threshold that reached it would be a different scenario — leaders that compact under a
/// change — with every figure re-measured. That is the owner's to take; D-086 records
/// it as not taken. The absence is still asserted on every seed, with this reason.
// PROPOSED(D-086): the threshold is this scenario's own, not the raft sweep's.
pub const NODE_SNAPSHOT_THRESHOLD: u64 = 1 << 30;
/// How long the operator waits, at most, for a leader that has compacted since it took
/// office before it asks for the grow: a fresh leader's first take waits two minimum
/// election timeouts (D-030), and the client writes fill a threshold of 12 in well under
/// a second. [`Schedule::total`] leaves the wait out (D-058).
// PROPOSED(D-058): the membership scenario past the snapshot threshold.
const COMPACTION_WAIT_BUDGET: Duration = Duration::from_millis(2000);

/// How many server nodes run, servers 4 and 5 outside the initial configuration.
pub const SERVERS: u64 = 5;
/// How many servers the initial configuration holds: servers 1 through 3.
pub const INITIAL_VOTERS: u64 = 3;
/// The longest gap in completed client operations, outside the partition
/// windows, that a uniformly scheduled seed may show, in maximum election
/// timeouts (SPEC §3, D-029): chosen so the correct server never trips it.
pub const AVAILABILITY_TIMEOUTS: u32 = 10;
/// The same, per range, in maximum election timeouts: the bound
/// [`range_availability_bound`] uses.
///
/// **Twenty-five and not ten**, and the difference is arithmetic before it is anything
/// else: the clients draw a key uniformly from the cluster's, so a range of four sees
/// about a quarter of the operations and the intervals between *its* completions are
/// about four times the cluster's. Reusing the cluster's ten would be asserting a
/// bound nobody measured, and a bound the correct system trips is a model error and
/// never a bound to widen (D-030, D-039).
///
/// Measured before it was asserted (D-061), on the correct node: the worst gap any
/// range showed was **996.309655 ms at 100 seeds** and **1.331587004 s at 1 000**,
/// against this bound's 5 s — a margin of 3.8× over the wider measurement. The
/// one-group scenario's own cluster bound keeps the same shape, 549 ms measured
/// against 2 s, a margin of 3.6×, so this is that margin and not a looser one.
///
/// Both figures are in **virtual time**, which the simulator's clock decides and the
/// host's load does not touch, so the thousand-seed one is exact and D-070's warning
/// about figures taken under load does not reach it. What the tier does bound is how
/// much of the schedule space was looked at, and that is stated with it.
// PROPOSED(D-084): an availability check of a node is a check of each of its ranges.
pub const RANGE_AVAILABILITY_TIMEOUTS: u32 = 25;
/// How long after the last heal a write **of each range's keys** may take, in maximum
/// election timeouts, where [`LIVENESS_TIMEOUTS`] bounds the cluster's first write.
///
/// The same arithmetic and the same discipline: measured on the correct node at a
/// worst of **1.129614604 s at 100 seeds** and **1.810368194 s at 1 000**, against
/// this bound's 6 s, a margin of 3.3× over the wider measurement. Virtual time, as
/// above.
///
/// **This bound cannot trip on this scenario as it stands**, and that is a model error
/// recorded for the owner, not a bound to move here (PROPOSED D-103). It is asked over
/// the window from the last heal to the end of the run — the shrink's completion polls
/// and then the settle, `election_max() * LIVENESS_TIMEOUTS + 200 ms`, which was sized
/// for one group — and that window is about 2.4 s, under the bound's 6 s on every seed
/// measured (D-103 has the figures). A range's first write after the heal lands inside
/// the window or not at all, so the per-range clause measures whether the clients drew
/// a write of the range in time, not how long the cluster took to serve one. What D-103
/// recommends, the owner's because it moves every node membership schedule: after the
/// heal, a write to each range from the driver, retried until answered, and a settle
/// long enough that the window exceeds this bound.
///
/// What catches a wedged range meanwhile is the clause beside the bound: that no write
/// of the range completed after the heal **although a server heard one** — read off the
/// clients' own records and their messages ([`Report::write_heard_after_heal_of`]), since
/// the history drops a write no leader proposed — or, where no server heard one, that the
/// servers heard operations of the range after the heal and answered none of them. A range
/// asked nothing after the heal is no evidence and passes, and so does one asked no write
/// that answered one operation and then served nothing — the residual
/// [`Report::longest_completion_gap_of`] states. This is not D-084's "nothing to
/// tune and no margin to get wrong": on 314ac8f seed 1969's range 5 was asked only
/// reads after the heal, served every one, and the clause as D-084 wrote it called it
/// wedged. Seed 4088's range 2 was asked for one write and the network lost it (D-222). A
/// client sends no write again that got no answer. A range whose only writes after the heal
/// reached a server, but not its leader, still fails it, correct as the range is: one kind
/// is the write abandoned between two servers a shrink removed (issue #146). The same
/// scenario change closes that (issue #145).
// PROPOSED(D-084): a liveness check of a node is a check of each of its ranges.
// PROPOSED(D-103): the bound cannot trip in a window of about 2.4 s; the owner's.
pub const RANGE_LIVENESS_TIMEOUTS: u32 = 30;
/// The most trace records a membership run may produce before it is stopped as
/// a runaway: five servers over about ten virtual seconds stay well under it.
///
/// Four ranges on five nodes hold more than one range on five servers, and the entry
/// records the measured figure per range per virtual second against this cap.
pub const TRACE_CAP: usize = 600_000;

/// The longest a range's change request may be held back behind the range before it,
/// on [`Cluster::Node`]: the stagger that makes the changes *interleave* rather than
/// fire as one, which is the half of issue #46's extension four ranges make possible.
///
/// It is small on purpose. A joint configuration with no partition over it lives for a
/// round trip or two — tens of milliseconds — so a stagger of the partition's own
/// scale serialises the four changes and leaves nothing to overlap.
///
/// **It is not what produces the overlap**, and that is worth saying because it would
/// be easy to assume: what produces it is that the change is asked of *every* range.
/// Set to zero, the overlap is still witnessed on 100 of 100 seeds. What the stagger
/// buys is that the four changes interleave rather than fire as one instant's work,
/// which is the truer shape of an operator driving four ranges.
///
/// **Four, and chosen on a measurement rather than an intuition.** The value shipped
/// first was 25 ms — the top of the range the paragraph above names — and the
/// ten-thousand-seed nightly found 3 seeds (6097, 7759, 7887) whose four changes it
/// serialised, tripping [`Report::witnessed_joint_overlap`] on the correct node. That
/// is a model error and the model is this constant, so the constant was fixed rather
/// than the clause relaxed (D-030, D-039).
///
/// The candidates were measured at **1 000 seeds** on the margin that matters — the
/// largest number of ranges any one node held jointly configured at once, where 1 is a
/// failure and 2 is one step from one:
///
/// | cap | seeds whose best is only 2 | mean total stagger | gate and CI on this base |
/// |---|---|---|---|
/// | 0 ms | 8 (0.8 %) | 0.0 ms | red, #81 on seed 10 |
/// | **2 ms — taken** | **0** | 4.0 ms | **green** |
/// | 4 ms | **0** | 8.0 ms | red, #81 on seed 8 |
/// | 6 ms | 1 (0.1 %) | 11.8 ms | red, #81 on seed 12 |
/// | 8 ms | 8 (0.8 %) | 15.9 ms | green |
/// | 10 ms | 15 (1.5 %) | 20.2 ms | — |
/// | 12 ms | 18 (1.8 %) | 23.4 ms | — |
/// | 15 ms | 44 (4.4 %) | 29.9 ms | — |
/// | 20 ms | 109 (10.9 %) | — | — |
/// | 25 ms (the one that failed) | 166 (16.6 %) | — | green, by luck |
///
/// Marginality rises monotonically from 2 ms up, and 25 ms left a sixth of all seeds
/// one step from failure, which is why three of ten thousand fell over it. **Two and
/// four are tied first: they are the only caps that leave no seed marginal at all.**
///
/// Zero is rejected on the scenario's own terms: it fires the four requests at the
/// same instant, which is not a stagger and is a different scenario from the one this
/// module describes — and it is not even best on the margin.
///
/// **Two is taken over four**, and the tie-break is recorded because it is not about
/// this scenario: at 4 ms the gate's twenty seeds and CI's hundred are red on issue
/// #81's fold (seed 8), which is not this branch's bug but does mean the branch could
/// not be gated green until PR #89 lands. Four staggers twice as widely and is the
/// better value on that count alone; if #89 lands first it is the one to take. The
/// wider fact the column records is that **whether this scenario's gate is green at
/// all is contingent on #81 missing seeds 0 to 19**, which it does not at three of the
/// five caps measured — an argument for #89 preceding this branch (PROPOSED D-084).
// PROPOSED(D-084): the membership scenario on the node, four ranges on every node.
const RANGE_STAGGER_MAX_MS: u64 = 2;

/// How long the operator's transfer gets before the shrink is asked for.
const TRANSFER_WAIT: Duration = Duration::from_millis(300);
/// The operator's client process in the trace.
const ADMIN: u64 = 98 << 32;
/// How often a change is asked for before the run gives up on it.
const ATTEMPTS: u32 = 4;
/// How many completion polls, [`POLL`] apart, each attempt gets.
const POLL_BUDGET: u32 = 10;
/// How long the driver advances between completion polls.
const POLL: Duration = Duration::from_millis(200);

/// One partition, as the driver made it: what it aimed at, and what it cut.
///
/// The side is here because the claim [`Report::partitions_hit_their_ranges`] makes is
/// not "the drawn range's leader was `server`" but "the drawn range's leader was cut
/// off", and only the set the driver handed `Sim::partition` can say the second. A
/// fold that read `server` alone against the trace's leaders would be blind to a
/// partition that isolated somebody else entirely, which is a mutation a single-range
/// world could not make and this one can (PROPOSED D-084).
// PROPOSED(D-084): a leader-relative fault resolves its leader per range.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Aimed {
    /// The range the phase drew, whose leader the partition means to cut off.
    pub range: u64,
    /// The server the driver read as that range's leader.
    pub server: u64,
    /// When the partition was made.
    pub at: Instant,
    /// The servers on the cut-off side, exactly as handed to `Sim::partition`.
    pub side: BTreeSet<u64>,
}

/// The partition drawn for one change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Phase {
    /// How long after the change request the partition starts.
    pub after: Duration,
    /// How long it lasts.
    pub for_: Duration,
    /// Whether the leader keeps servers 4 and 5 on its side — the shape where a
    /// merged majority is disjoint from the old voters' — or is cut off alone
    /// with client 1.
    pub with_movers: bool,
}

/// The plan of one run, in global virtual time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Schedule {
    /// All links up, {1, 2, 3} electing and the clients starting.
    pub warmup: Duration,
    /// The partition during the change to five voters.
    pub grow: Phase,
    /// The partition during the change back to three.
    pub shrink: Phase,
    /// The server leadership is handed to between the changes, when drawn: 4 or
    /// 5, so the shrink's leader is outside `C_new` on those seeds and the
    /// step-down is exercised.
    pub transfer_to: Option<u64>,
    /// The quiet after the last change: the liveness window.
    pub settle: Duration,
    /// Each server's clock rate error in parts per million, within the lease's
    /// bound: this scenario is about membership, not the lease.
    pub drifts: Vec<i64>,
    /// Each server's clock offset in nanoseconds.
    pub skews: Vec<i64>,
    /// The range each phase's partition reads its leader of, as an index into
    /// [`Cluster::ranges`]: the grow's, then the shrink's.
    ///
    /// "The leader" on a node of four ranges is a question about a range — node `a`
    /// leads one while node `b` leads the one beside it — so which range's leader the
    /// partition puts on the minority side is a draw of its own (SHARD.md §11, env 8),
    /// as D-082 gave the raft sweep's leader-relative arms. The other three ranges'
    /// changes run under the same partition wherever their leaders happen to sit,
    /// which is the multi-range situation and not a second scenario.
    ///
    /// Empty on a schedule drawn for [`Cluster::OneGroup`], where the cluster holds one
    /// range and [`Schedule::focus_of`] answers it: the draw is spent only on the node,
    /// which is why this scenario's one-group draws are the draws it always made.
    // PROPOSED(D-084): the membership scenario on the node, four ranges on every node.
    pub focus: Vec<u64>,
    /// How long each range's change request is held back behind the range before it,
    /// in [`Cluster::ranges`] order, so the four changes interleave.
    ///
    /// Empty on [`Cluster::OneGroup`], where [`Schedule::stagger_of`] answers zero and
    /// nothing is advanced between requests.
    // PROPOSED(D-084): the membership scenario on the node, four ranges on every node.
    pub stagger: Vec<Duration>,
}

impl Schedule {
    /// A schedule drawn from `seed`.
    #[must_use]
    pub fn draw(seed: u64) -> Self {
        let mut rng = moirae_sched::stream(seed, "membership");
        let ms = |rng: &mut moirae_sched::Pcg32, lo: u64, hi: u64| {
            Duration::from_millis(lo + rng.below(hi - lo + 1))
        };
        let phase = |rng: &mut moirae_sched::Pcg32| Phase {
            after: ms(rng, 20, 400),
            for_: ms(rng, 300, 800),
            with_movers: rng.below(3) < 2,
        };
        let grow = phase(&mut rng);
        let shrink = phase(&mut rng);
        let transfer_to = (rng.below(2) == 0).then(|| 4 + rng.below(2));
        let mut drifts = Vec::new();
        let mut skews = Vec::new();
        for _ in 0..SERVERS {
            let magnitude = i64::try_from(rng.below(DRIFT_BOUND_PPM / 3 + 1)).expect("small");
            drifts.push(if rng.below(2) == 0 {
                magnitude
            } else {
                -magnitude
            });
            let skew = i64::try_from(rng.below(50_000_000)).expect("small");
            skews.push(if rng.below(2) == 0 { skew } else { -skew });
        }
        Self {
            warmup: Duration::from_millis(1000),
            grow,
            shrink,
            transfer_to,
            settle: election_max() * LIVENESS_TIMEOUTS + Duration::from_millis(200),
            drifts,
            skews,
            focus: Vec::new(),
            stagger: Vec::new(),
        }
    }

    /// A schedule for [`Cluster::Node`] drawn from `seed`: [`Schedule::draw`]'s own
    /// draw, with the range each phase's partition reads its leader of, and the gap
    /// each range's change request waits behind the one before it, drawn from a stream
    /// of its own.
    ///
    /// The stream is its own for the reason D-082 gave `arm-range`: a draw taken from
    /// the `membership` stream would move every later draw of it and with it every
    /// one-group run of this scenario, and seed 7's pinned trace with them. Taken
    /// from `membership-range`, the one-group schedules are byte for byte the ones
    /// they were.
    // PROPOSED(D-084): the membership scenario on the node, four ranges on every node.
    #[must_use]
    pub fn draw_on_the_node(seed: u64) -> Self {
        let drawn = Self::draw(seed);
        let mut rng = moirae_sched::stream(seed, "membership-range");
        let focus = (0..2).map(|_| rng.below(crate::ranges::RANGES)).collect();
        let stagger = (0..crate::ranges::RANGES)
            .map(|_| Duration::from_millis(rng.below(RANGE_STAGGER_MAX_MS + 1)))
            .collect();
        Self {
            focus,
            stagger,
            ..drawn
        }
    }

    /// The range phase `phase` reads its leader of, on `cluster`: the grow is phase 0
    /// and the shrink phase 1.
    ///
    /// One group has one range and every phase reads it. A pick past the cluster's
    /// ranges — a schedule built by hand — falls back to the first, so the answer is
    /// always a range the cluster holds.
    // PROPOSED(D-084): the membership scenario on the node, four ranges on every node.
    #[must_use]
    pub fn focus_of(&self, cluster: Cluster, phase: usize) -> u64 {
        let ranges = cluster.ranges();
        let pick = usize::try_from(self.focus.get(phase).copied().unwrap_or(0)).expect("small");
        ranges
            .get(pick)
            .or_else(|| ranges.first())
            .copied()
            .unwrap_or(ananke_raft::node::SINGLE_GROUP)
    }

    /// How long the `i`th range's change request waits behind the one before it: zero
    /// on one group, where nothing is advanced between requests because there is one.
    // PROPOSED(D-084): the membership scenario on the node, four ranges on every node.
    #[must_use]
    pub fn stagger_of(&self, i: usize) -> Duration {
        self.stagger.get(i).copied().unwrap_or(Duration::ZERO)
    }

    /// A generous bound on the run's virtual duration, for the run-length hint:
    /// the changes' polls end early when a change completes. The operator's wait for a
    /// compacted leader is not counted: measured, it is a few milliseconds of a run, and
    /// counting its budget would lower PCT's change-point rate on every run for time no
    /// run spends (D-058).
    #[must_use]
    pub fn total(&self) -> Duration {
        let budget = POLL * POLL_BUDGET * ATTEMPTS;
        // Each attempt of each change walks the ranges, waiting each one's stagger
        // behind the range before it; on one group the sum is zero and this is the
        // hint the scenario always gave (PROPOSED D-084).
        let staggered: Duration = self.stagger.iter().sum();
        self.warmup
            + self.grow.after
            + self.grow.for_
            + self.shrink.after
            + self.shrink.for_
            + TRANSFER_WAIT
            + budget * 2
            + staggered * ATTEMPTS * 2
            + self.settle
    }
}

/// The bound the availability criterion uses.
#[must_use]
pub fn availability_bound() -> Duration {
    election_max() * AVAILABILITY_TIMEOUTS
}

/// The longest gap in completed operations **of one range's keys**, outside the
/// partition windows, that a uniformly scheduled seed may show
/// ([`Report::longest_completion_gap_of`]).
///
/// It is not [`availability_bound`], and the difference is arithmetic before it is
/// anything else: the clients draw a key uniformly from the cluster's keys, so a
/// range of four sees about a quarter of the operations and the intervals between
/// *its* completions are about four times the cluster's. Reusing the cluster's bound
/// would be asserting a bound nobody measured, which D-030 and D-039 forbid in both
/// directions — it would fail correct runs, and a bound the correct system trips is a
/// model error and never a bound to widen.
///
/// **Measured before it was asserted** (D-061), on the correct node, four ranges on
/// each of five nodes, 3 → 5 → 3 under the drawn partitions: the figures and the
/// multiplier over the measured worst are on [`RANGE_AVAILABILITY_TIMEOUTS`] and in
/// PROPOSED D-084.
// PROPOSED(D-084): an availability check of a node is a check of each of its ranges.
#[must_use]
pub fn range_availability_bound() -> Duration {
    election_max() * RANGE_AVAILABILITY_TIMEOUTS
}

/// The simulator configuration for `seed` and `schedule`: the sweep's network
/// and disk knobs (no crashes are scheduled, so the disk model only matters for
/// the running engines).
#[must_use]
pub fn config(seed: u64, schedule: &Schedule) -> SimConfig {
    config_on(Cluster::OneGroup, seed, schedule)
}

/// The simulator configuration for `cluster`'s run of `seed`.
///
/// The scenario's drops, duplicates, delays, clock skew and disk latencies whichever
/// cluster runs; what differs is the bit rot, and [`Cluster::bitrot`] says why — a
/// refused store stops a node, and Q15's whole-node refusal and its re-seed are
/// another slice's (PROPOSED D-084, following D-082).
// PROPOSED(D-084): the membership scenario on the node, four ranges on every node.
#[must_use]
pub fn config_on(cluster: Cluster, seed: u64, schedule: &Schedule) -> SimConfig {
    let mut config = SimConfig::new(seed);
    config.net.p_drop = 0.05;
    config.net.p_duplicate = 0.05;
    config.net.delay_min = Duration::from_millis(1);
    config.net.delay_max = Duration::from_millis(10);
    config.clock.max_skew = Duration::from_millis(50);
    config.clock.max_drift_ppm = 500;
    config.fs.p_durable = 1.0;
    config.fs.p_bitrot = cluster.bitrot();
    config.fs.latency_min = Duration::from_micros(100);
    config.fs.latency_max = Duration::from_millis(2);
    config.run_length_hint = SimConfig::run_length_hint_for(
        u32::try_from(SERVERS + CLIENTS).expect("small"),
        schedule.total(),
    );
    config
}

/// The server configuration for `id` under `variants`: the address book holds
/// all five servers, and only servers 1 through 3 start with voters.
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
        initial_voters: if id <= INITIAL_VOTERS {
            (1..=INITIAL_VOTERS).map(ServerId).collect()
        } else {
            Vec::new()
        },
        // One entry per message, as the sweep runs (D-026, issue #22).
        // PROPOSED(D-058): the sweep's snapshot threshold and chunk, so membership
        // changes and snapshots run on one schedule (issue #46).
        raft: RaftConfig {
            variants,
            max_batch: 1,
            tick_nanos: u64::try_from(TICK.as_nanos()).expect("small"),
            drift_bound_ppm: DRIFT_BOUND_PPM,
            snapshot_threshold: SNAPSHOT_THRESHOLD,
            snapshot_chunk: SNAPSHOT_CHUNK,
            ..RaftConfig::default()
        },
        engine,
        inbox_capacity: 128,
    }
}

/// One node of [`Cluster::Node`], configured as this scenario needs it: the
/// scenario's tick, drift bound and address book over [`crate::ranges`]'s four
/// ranges, with **each range placed as today's one group is** — servers 1 to
/// [`INITIAL_VOTERS`] its voters and servers 4 and 5 outside it, which hold no replica of
/// it until its leader fills their placeholder with a snapshot (D-109).
///
/// Two parameters are **not** the one-group server's, and each is an absence this
/// scenario asserts rather than leaves to be found (CLAUDE.md):
///
/// - `snapshot_threshold` is [`NODE_SNAPSHOT_THRESHOLD`], this scenario's own
///   `1 << 30`, far above what a run writes, where the one-group server's is
///   [`SNAPSHOT_THRESHOLD`], 12. The node's `snapshot` task is wired (PROPOSED D-083)
///   and the raft-arms sweep runs its node at 12 (PROPOSED D-086); a threshold of 12
///   here would be a scenario with leaders that compact, whose overlap, rates and
///   per-range bounds nobody has measured. [`Report::check`] asserts on every seed
///   that no replica reached the threshold, so the day the setting is changed the
///   sweep says so.
/// - the disk does not rot ([`Cluster::bitrot`]): a refusal here would be a crash's
///   doing, and this scenario's bounds were measured with no node re-seeded.
///
/// The half of issue #46 the first carries — a joining server fed by a snapshot in
/// its learner phase, and the configuration key an install's repair writes — keeps its
/// assertion on [`Cluster::OneGroup`], unmoved (PROPOSED D-084); the path itself is
/// measured on the node by the raft-arms sweep (PROPOSED D-086).
// PROPOSED(D-084): the membership scenario on the node, four ranges on every node.
#[must_use]
pub fn node_server_config(
    id: u64,
    variants: impl Into<Variants>,
    node: NodeVariants,
    range: RangeVariants,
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
        // SHARD.md §2: the bootstrap nodes are the same list on every node; a node not
        // among them starts with no replica of the ranges (D-096, D-109).
        bootstrap: (1..=INITIAL_VOTERS).map(ServerId).collect(),
        raft: RaftConfig {
            variants: variants.into(),
            max_batch: 1,
            tick_nanos: u64::try_from(TICK.as_nanos()).expect("small"),
            drift_bound_ppm: DRIFT_BOUND_PPM,
            snapshot_threshold: NODE_SNAPSHOT_THRESHOLD,
            snapshot_chunk: SNAPSHOT_CHUNK,
            ..RaftConfig::default()
        },
        engine,
        inbox_bytes: crate::ranges::INBOX_BYTES,
        // This scenario is not about the receive cap, so it sets it at the node's range
        // count and no stream waits by accident (D-075, as D-083's other scenarios do).
        snapshot_cap: crate::ranges::SNAPSHOT_CAP,
        id_block: crate::ranges::ID_BLOCK,
        refill_at: crate::ranges::REFILL_AT,
        merge_wait: None,
        node,
        // D-105: the range layer's set beside the node's.
        // PROPOSED(D-108): `AnyFreshNodeBootstraps` is the one range-layer variant this
        // scenario runs.
        range_variants: range,
    }
}

fn spawn_server(
    cluster: Cluster,
    sim: &Sim,
    id: u64,
    variants: Variants,
    node: NodeVariants,
    range: RangeVariants,
) {
    let env = sim.env(NodeId::new(u32::try_from(id).expect("small")));
    let inner = env.clone();
    match cluster {
        Cluster::OneGroup => {
            env.spawn("raft", async move {
                let _ = run_server(inner, node_config(id, variants)).await;
            });
        }
        Cluster::Node => {
            env.spawn("node", async move {
                let _ =
                    ananke_shard::server::run(inner, node_server_config(id, variants, node, range))
                        .await;
            });
        }
    }
}

/// Whether the operator asks `cluster`'s grow of a leader that has compacted since it
/// took office, so that the empty joiners start behind its compacted prefix and are
/// fed by a snapshot in their learner phase, which is the half of issue #46's extension
/// Stage A met (D-058).
///
/// True on the one-group server, whose leaders compact routinely at
/// [`SNAPSHOT_THRESHOLD`]. **False on the node**, whose cluster runs at
/// [`NODE_SNAPSHOT_THRESHOLD`], `1 << 30`, so no leader there compacts, and a driver
/// that waited for a compacted leader would wait out its two-second budget on every
/// attempt and then fall back. The node's joiners are fed by a snapshot all the same:
/// a node that joins holds nothing (SHARD.md §2), the leader's first message to it
/// makes it a placeholder of the range, and the placeholder's refused server's answer
/// has whichever leader it is take a snapshot and stream it (§5, Q22; D-109),
/// which [`Report::check`] asserts of every joiner and every range (until D-109 a
/// joiner here started with the configured ranges as replicas of an empty
/// configuration, D-076's interim, caught up by the log alone, and the snapshot path
/// was asserted absent here).
// PROPOSED(D-084): the one-group server's grow asks a compacted leader.
// D-109: the node's joiners are fed through their placeholders.
#[must_use]
pub fn feeds_joiners_by_snapshot(cluster: Cluster) -> bool {
    match cluster {
        Cluster::OneGroup => true,
        Cluster::Node => false,
    }
}

type SharedStats = Arc<Mutex<ClientStats>>;

/// What one run produced.
#[derive(Debug)]
pub struct Report {
    /// The seed.
    pub seed: u64,
    /// Which server ran: the set of known bugs it carried (D-045).
    // D-045: a variant is a set.
    pub variants: Variants,
    /// Which system ran it: the one-group servers or SHARD.md §4's node.
    // PROPOSED(D-084): the membership scenario on the node, four ranges on every node.
    pub cluster: Cluster,
    /// How the run was scheduled (D-016).
    pub policy: Policy,
    /// The plan it ran.
    pub schedule: Schedule,
    /// The trace as records.
    pub records: Vec<TraceRecord>,
    /// What the moirae export needs besides [`Report::records`]:
    /// [`Report::jsonl`] writes the trace from the two when it is asked for.
    // PROPOSED(D-052): a scenario's moirae JSONL is written when it is asked for.
    pub run: RunHeader,
    /// The partitions made, as (from, until).
    pub partitions: Vec<(Instant, Instant)>,
    /// What each partition aimed at and what it actually cut: the teeth of SHARD.md
    /// §11's env item 8 for this scenario, read by
    /// [`Report::partitions_hit_their_ranges`].
    // PROPOSED(D-084): a leader-relative fault resolves its leader per range.
    pub aimed: Vec<Aimed>,
    /// Every range a leadership transfer was asked for, as (range, the server asked
    /// for, when): the claim the driver's transfer makes, which nothing else records.
    // PROPOSED(D-084): the transfer hands over every range the node holds.
    pub transfers: Vec<(u64, u64, Instant)>,
    /// When the last partition healed.
    pub last_heal: Instant,
    /// Whether {1, 2, 3, 4, 5} took effect, non-joint, on a majority of it — on
    /// **every** range the cluster holds, not on one of them.
    pub grow_completed: bool,
    /// Whether {1, 2, 3} took effect again the same way, after the grow, on every
    /// range.
    pub shrink_completed: bool,
    /// When the operator first asked for the grow, and when the driver stopped driving
    /// it, completed or not.
    // PROPOSED(D-058): the membership scenario past the snapshot threshold.
    pub grow: Option<(Instant, Instant)>,
    /// How many times the operator found no leader that had compacted since it took
    /// office within the two-second budget and asked the leader in force instead.
    // PROPOSED(D-058): the membership scenario past the snapshot threshold.
    pub compaction_fallbacks: u32,
    /// How long the operator waited, in all, for a compacted leader.
    // PROPOSED(D-058): the membership scenario past the snapshot threshold.
    pub compaction_waited: Duration,
    /// Why the run stopped early, if it did.
    pub stopped: Option<String>,
    /// The clients' history.
    pub history: History,
    /// The clients' counts.
    pub clients: ClientStats,
}

impl Report {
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
        self.run
            .to_moirae(&self.records, &Export::new(self.cluster.decoder()))
            .expect("the membership trace exports to moirae v2")
    }

    /// The events, without their times.
    #[must_use]
    pub fn events(&self) -> Vec<TraceEvent> {
        self.records.iter().map(|r| r.event.clone()).collect()
    }

    /// How many records satisfy `f`.
    pub fn count(&self, f: impl Fn(&TraceEvent) -> bool) -> usize {
        self.records.iter().filter(|r| f(&r.event)).count()
    }

    /// Whether the run was scheduled uniformly, so liveness can be asked of it.
    #[must_use]
    pub fn uniform(&self) -> bool {
        self.policy == Policy::Uniform
    }

    /// Every snapshot a server joining the configuration installed while it was a
    /// learner, as (server, when the install completed, the snapshot's last index): what
    /// issue #46 asks every seed to show, a learner fed by a snapshot during a change.
    /// A joiner's learner phase runs from the operator's first request for the grow
    /// ([`Report::grow`]) until the first joint configuration naming it in `new` takes
    /// effect on any server — the entry that ends the catch-up (D-029, D-032) — or, when
    /// none ever does, until the driver stopped driving the grow. Installs after that,
    /// by a voter of the joint or new configuration, in the transfer's wait, the shrink or
    /// the settle, are not counted; nor is an install's restatement at the adoption that
    /// follows it, which is the same snapshot.
    ///
    /// Both bounds stated above — *which* servers may be counted and *when* — are held
    /// by the unit tests of `snapshot_fed_joiners_of`, the fold this delegates to, since
    /// every reader of this list only asks whether it is empty and so cannot see either
    /// bound widen.
    // PROPOSED(D-058): the membership scenario past the snapshot threshold.
    #[must_use]
    pub fn snapshot_fed_joiners(&self) -> Vec<(u64, Instant, u64)> {
        snapshot_fed_joiners_of(&self.records, self.grow)
    }

    /// The servers joining the configuration that the leader's log was outrunning when the
    /// driver stopped driving the grow (#382). Each had been fed at least two snapshots, the
    /// last less than a second before, and by the time it had installed either of the last two,
    /// the leader had compacted its log past that snapshot. So the next entry it needed was gone,
    /// and the leader gave it another snapshot.
    ///
    /// Nothing holds a server up there but the pace of the log, which the clients set. A joiner
    /// that is given nothing, or that nobody hears, is not among these.
    // D-236
    #[must_use]
    pub fn outrun_joiners(&self) -> Vec<u64> {
        outrun_joiners_of(&self.records, self.grow)
    }

    /// The ranges this run's cluster holds.
    // PROPOSED(D-084): the membership scenario on the node, four ranges on every node.
    #[must_use]
    pub fn ranges(&self) -> Vec<u64> {
        self.cluster.ranges()
    }

    /// How long after the last heal the first client write **of `range`'s keys**
    /// completed, if one did.
    ///
    /// Liveness on a node of four ranges is a property *of each range*. A cluster
    /// where one range never recovered and the other three wrote briskly satisfies
    /// "a write completed after the heal" on its first operation, and that is exactly
    /// the failure four ranges make possible: one range's replicas wedged while the
    /// node around them works. On one group the cluster has one range, every key is
    /// its, and this is [`Report::time_to_write_after_heal`] itself.
    // PROPOSED(D-084): a liveness check of a node is a check of each of its ranges.
    #[must_use]
    pub fn time_to_write_after_heal_of(&self, range: u64) -> Option<Duration> {
        let key_range = self.cluster.key_range();
        self.history
            .ops
            .iter()
            .filter(|op| op.op.is_write() && op.call >= self.last_heal)
            .filter(|op| key_range(op.op.key()) == range)
            .filter_map(|op| op.ret)
            .map(|ret| ret.duration_since(self.last_heal))
            .min()
    }

    /// Whether any client **asked** for a write of `range`'s keys at or after the last
    /// heal, read off the clients' own `ClientInvoke` records.
    ///
    /// The per-range liveness clause reads "no write of the range completed after the
    /// heal" as a wedge, and that is evidence only where a write was asked for. The
    /// clients draw a key uniformly and a range of four sees about a quarter of the
    /// operations, so in the couple of seconds after the heal a range can simply not be
    /// asked for one: on 314ac8f, seed 1969's range 5 was asked for eleven reads and no
    /// write after the heal at 2.95 s, its leader of term 3 served every read, and the
    /// clause called it wedged (nightly 38042926336, the only failure of ten thousand).
    ///
    /// Read from the invocations and **not from the history**, because the history
    /// leaves out a write no leader ever proposed ([`History::from_trace`]) — exactly
    /// what a range with no leader, or a leader that drops its writes, leaves behind,
    /// which is the wedge the clause is there to see. A planted wedge of range 5's
    /// writes showed it over ten thousand seeds: on each of the 3 626 runs it wedged, the
    /// history held no write of range 5 after the heal while the clients had asked for
    /// three to twenty-four (D-103). A history-based "asked" would have passed
    /// every one of them.
    ///
    /// Asked is not heard. The clause itself reads [`Report::write_heard_after_heal_of`].
    // D-103: a range no client asked for a write after the heal is no evidence.
    #[must_use]
    pub fn write_asked_after_heal_of(&self, range: u64) -> bool {
        let key_range = self.cluster.key_range();
        self.records.iter().any(|record| {
            record.at >= self.last_heal
                && matches!(
                    &record.event,
                    TraceEvent::ClientInvoke { op, .. }
                        if op.is_write() && key_range(op.key()) == range
                )
        })
    }

    /// Whether a server **heard** a client's write of `range`'s keys that was asked for at
    /// or after the last heal, and the client's wait for it was over when the run ended.
    ///
    /// This is what makes "no write of the range completed after the heal" evidence of a
    /// wedge. The network here drops a twentieth of the messages. A client that gets no answer
    /// to a write does not send it again, and gives it up after [`raft::WRITE_TIMEOUT`]. And a run
    /// can ask a range for a single write after the heal. Seed 4088 did: the network lost the
    /// request, range 2 went on answering reads, and the clause called the range wedged
    /// (nightly 51762051463, the only failure of ten thousand). A write whose client still
    /// waited when the run ended has no outcome either, as in the raft sweep (D-102).
    ///
    /// A range that drops the writes it hears still fails: they were delivered. So does one
    /// whose servers are gone, by [`Report::gone_after_heal`].
    // D-222: a write that no server heard is no evidence.
    #[must_use]
    pub fn write_heard_after_heal_of(&self, range: u64) -> bool {
        self.heard_after_heal_of(range).iter().any(|it| it.write)
    }

    /// How many client operations of `range`'s keys, reads and writes alike, a server heard
    /// of those asked for at or after the last heal, and how many of them returned: read off
    /// the clients' own records and not the history, for the reason
    /// [`Report::write_asked_after_heal_of`] gives — the history drops an operation that
    /// returned nothing and was never proposed, and every unanswered read is one.
    ///
    /// What a range that heard no write after the heal is still held to: having heard
    /// operations and answered none of them, it served nothing after the heal, which
    /// is a wedge whatever the operations were.
    // D-103: a range asked after the heal and answering nothing still fails.
    // D-222: asked, and heard by a server.
    #[must_use]
    pub fn operations_after_heal_of(&self, range: u64) -> (usize, usize) {
        let heard = self.heard_after_heal_of(range);
        let returned = heard.iter().filter(|it| it.returned.is_some()).count();
        (heard.len(), returned)
    }

    /// The operations of `range` asked for at or after the last heal that say something of it
    /// ([`raft::heard`]).
    ///
    /// A request that was dropped says nothing of the servers. The one drop that does, for a
    /// server that is not there, fails the run by itself ([`Report::gone_after_heal`]).
    // D-222
    fn heard_after_heal_of(&self, range: u64) -> Vec<raft::Heard> {
        let key_range = self.cluster.key_range();
        raft::heard(&self.records, self.cluster, self.last_heal, |key| {
            key_range(key) == range
        })
    }

    /// The first server that a message did not find after the last heal, and when: no socket was
    /// bound at its address. This scenario stops no server, so such a server has gone by itself,
    /// whatever its ranges still answer.
    ///
    /// Only a server's address counts. A client closes its socket when it has given a request
    /// up, and the operator when its own is answered, so an answer can find nobody. And only
    /// from the last heal on, since a server that starts has no socket until it has bound one.
    // D-222
    #[must_use]
    pub fn gone_after_heal(&self) -> Option<(u64, Instant)> {
        self.records.iter().find_map(|record| match &record.event {
            TraceEvent::MessageDropped {
                to,
                reason: DropReason::Unreachable,
                ..
            } if record.at >= self.last_heal => server_of(*to).map(|server| (server, record.at)),
            _ => None,
        })
    }

    /// How long after the last heal the first client write completed, if one did.
    #[must_use]
    pub fn time_to_write_after_heal(&self) -> Option<Duration> {
        self.history
            .ops
            .iter()
            .filter(|op| op.op.is_write() && op.call >= self.last_heal)
            .filter_map(|op| op.ret)
            .map(|ret| ret.duration_since(self.last_heal))
            .min()
    }

    /// The longest gap between consecutive completed client operations with the
    /// time spent inside partition windows taken out: SPEC §3's availability
    /// criterion, with the clock starting at the heal when a partition blocked
    /// the cluster (D-029). None with fewer than two completions.
    #[must_use]
    pub fn longest_completion_gap(&self) -> Option<Duration> {
        self.gap_over(
            &self
                .history
                .ops
                .iter()
                .filter_map(|op| op.ret)
                .collect::<Vec<_>>(),
        )
    }

    /// The same gap over the operations on **`range`'s keys alone**: SPEC §3's
    /// availability criterion asked of each range.
    ///
    /// A gap folded over every range at once is a gap in the *cluster's* service, and
    /// four ranges can hide a range's outage inside it: while one range serves
    /// nothing, the other three keep completing operations a few milliseconds apart
    /// and the whole-history gap never opens. On one group the whole history is the
    /// one range's and this is [`Report::longest_completion_gap`] itself.
    ///
    /// Its bound is [`range_availability_bound`], measured on the correct node before
    /// it was asserted (PROPOSED D-084): a range sees about a quarter of the clients'
    /// operations, so its gaps are wider than the cluster's by construction and the
    /// cluster's bound could not be reused without measuring.
    ///
    /// **What this does not catch**, and the liveness clause beside it does: a range
    /// wedged to nothing. With fewer than two completions there is no gap to measure
    /// and this answers `None`, so the range that served *least* is the one this says
    /// least about. The liveness clause fails such a range where it has evidence: a
    /// write of it asked after the heal and heard by a server, and none completed
    /// ([`Report::write_heard_after_heal_of`]), or operations of it heard
    /// after the heal and none answered. **A range asked no write after the heal that
    /// answered at least one operation after it passes both clauses, even if it served
    /// nothing after that answer**: the liveness clause asks no more of it, and this one
    /// measures gaps between completions, no later completion closes the one after the
    /// last answer, and its bound (5 s) is over the window after the heal (about 2.4 s)
    /// regardless. A range asked nothing at all after the heal passes too: nothing was
    /// asked, so nothing unanswered is evidence. That is a hole, not the "fails such a
    /// range outright" an earlier version of this comment said: on 314ac8f, seed 1969
    /// showed the outright reading failing a range that was asked only reads and served
    /// every one (D-103). The membership sweep's `ranges_not_asked_after_heal`
    /// coverage counts the runs that reach it, at every tier (none on the correct node
    /// at ten thousand seeds), and the driver write to each range after the heal that
    /// D-103 recommends to the owner is what would close it. This is still the weaker of
    /// the two clauses, and not, as an earlier draft of this comment had it, the one with
    /// the most to be wrong about.
    // PROPOSED(D-084): an availability check of a node is a check of each of its ranges.
    // D-103: a range asked no write that answered once passes both clauses.
    #[must_use]
    pub fn longest_completion_gap_of(&self, range: u64) -> Option<Duration> {
        let key_range = self.cluster.key_range();
        let returns: Vec<Instant> = self
            .history
            .ops
            .iter()
            .filter(|op| key_range(op.op.key()) == range)
            .filter_map(|op| op.ret)
            .collect();
        self.gap_over(&returns)
    }

    /// The longest gap between consecutive instants in `returns`, with the time spent
    /// inside this run's partition windows taken out. None with fewer than two.
    fn gap_over(&self, returns: &[Instant]) -> Option<Duration> {
        let mut returns = returns.to_vec();
        returns.sort_unstable();
        if returns.len() < 2 {
            return None;
        }
        let mut worst = Duration::ZERO;
        for pair in returns.windows(2) {
            let (a, b) = (pair[0], pair[1]);
            let mut gap = b.duration_since(a);
            for &(from, until) in &self.partitions {
                let lo = a.max(from);
                let hi = b.min(until);
                if hi > lo {
                    gap = gap.saturating_sub(hi.duration_since(lo));
                }
            }
            worst = worst.max(gap);
        }
        Some(worst)
    }

    /// Two ranges' joint configurations in force on **one node** at one instant, as
    /// (node, the earlier range, the later range, when the second took effect).
    ///
    /// This is the half of issue #46's extension that four ranges make possible and
    /// one group could not have: a change of a range while another range on the same
    /// node is changing. A replica is jointly configured from its own
    /// `RaftConfig { joint: true }` until its next `RaftConfig` of any kind, so the
    /// fold walks the trace keeping what each (server, range) is in, and reports the
    /// first instant a server is in two joint configurations of different ranges at
    /// once.
    ///
    /// **One node, not two.** Two nodes jointly configured on two ranges is the
    /// ordinary state of a cluster mid-change and says nothing about a node carrying
    /// several groups: what Q41's round, the one inbox, the one engine and the one
    /// apply task are asked to hold is *two of one node's ranges* changing together.
    ///
    /// **The answer this returns is not asserted on its own**, because a forward fold
    /// can be widened into always answering — drop the line that clears a range when
    /// its joint configuration ends and every pair of ranges ever joint on a node
    /// counts. [`Report::witnessed_joint_overlap`] is what the sweep asks, and it
    /// checks this answer against the same trace read backwards.
    // PROPOSED(D-084): #46's extension the node makes possible — one node, two ranges
    // changing at once.
    #[must_use]
    pub fn joint_overlap(&self) -> Option<(u64, u64, u64, Instant)> {
        self.joint_overlap_at()
            .map(|(server, first, second, at, _)| (server, first, second, at))
    }

    /// [`Report::joint_overlap`], with the index of the record the answer rests on, so
    /// the witness below can read the trace *up to that record* rather than up to that
    /// instant — several configurations can share an instant, and a witness that could
    /// not tell them apart would be answering a different question from the fold.
    // PROPOSED(D-084): #46's extension the node makes possible — one node, two ranges
    // changing at once.
    fn joint_overlap_at(&self) -> Option<(u64, u64, u64, Instant, usize)> {
        let mut joint: BTreeMap<u64, BTreeSet<u64>> = BTreeMap::new();
        for (i, record) in self.records.iter().enumerate() {
            let TraceEvent::RaftConfig {
                server,
                range,
                joint: is_joint,
                ..
            } = &record.event
            else {
                continue;
            };
            let on = joint.entry(*server).or_default();
            if !*is_joint {
                on.remove(range);
                continue;
            }
            if let Some(&other) = on.iter().find(|&&other| other != *range) {
                return Some((*server, other, *range, record.at, i));
            }
            on.insert(*range);
        }
        None
    }

    /// [`Report::joint_overlap`]'s answer, **witnessed by the trace read backwards**,
    /// or why it is not.
    ///
    /// The forward fold above produces the answer by carrying state; this asks the
    /// trace itself whether the answer is true, and asks it the other way round: at
    /// the record the fold stopped on, each of the two ranges' **last** `RaftConfig`
    /// for that server, at or before that record, must be joint. Nothing the forward
    /// fold does can satisfy that by construction — it is a different traversal of a
    /// trace the fold does not write — so it is a guard on the fold and not a restating
    /// of it.
    ///
    /// This is what the sweep asserts, and the reason it exists is the reason to write
    /// it down: `joint_overlap` is the one check this slice adds that had no guard
    /// against its own widening. A fold that never cleared a range would report an
    /// overlap on every seed of every tier, so no floor, count or bound could see it —
    /// **and it is not a bound, so no correct run can trip it.** Measured: the correct
    /// node is witnessed on 100 of 100 seeds and on 20 of 20; the never-clearing fold
    /// is unwitnessed on 13 of 100 and on 2 of 20 (PROPOSED D-084).
    ///
    /// # Errors
    ///
    /// That no overlap was found at all, or that one of the two ranges was not in fact
    /// jointly configured there.
    // PROPOSED(D-084): the answer is witnessed, which is what guards the fold.
    pub fn witnessed_joint_overlap(&self) -> Result<(u64, u64, u64, Instant), String> {
        let Some((server, first, second, at, upto)) = self.joint_overlap_at() else {
            return Err(
                "no node ever held two ranges' joint configurations at once, so the changes did \
                 not overlap and this run exercised nothing one group could not"
                    .to_owned(),
            );
        };
        for range in [first, second] {
            let last = self.records[..=upto]
                .iter()
                .rev()
                .find_map(|record| match &record.event {
                    TraceEvent::RaftConfig {
                        server: who,
                        range: of,
                        joint,
                        index,
                        ..
                    } if *who == server && *of == range => Some((*joint, *index)),
                    _ => None,
                });
            match last {
                Some((true, _)) => {}
                Some((false, index)) => {
                    return Err(format!(
                        "server {server} is reported jointly configured on ranges {first} and \
                         {second} at {at:?}, but its last configuration of range {range} there \
                         is the non-joint one at index {index}: the overlap is not witnessed by \
                         the trace"
                    ));
                }
                None => {
                    return Err(format!(
                        "server {server} is reported jointly configured on ranges {first} and \
                         {second} at {at:?}, but it had traced no configuration of range \
                         {range} by then: the overlap is not witnessed by the trace"
                    ));
                }
            }
        }
        Ok((server, first, second, at))
    }

    /// Every range a leadership transfer was asked for over the run.
    ///
    /// The driver's transfer hands over **every** range the node holds, so that the
    /// shrink's leader is outside `C_new` on each of them and the step-down is
    /// exercised there. That claim is the driver's alone: a transfer that reached one
    /// range of four still leaves the run passing every check, and the leaders it costs
    /// the other three are lost among the elections faults cause anyway. This is what
    /// says the claim was kept.
    // PROPOSED(D-084): the transfer hands over every range the node holds.
    #[must_use]
    pub fn transfer_ranges(&self) -> BTreeSet<u64> {
        self.transfers.iter().map(|&(range, _, _)| range).collect()
    }

    /// How many of this run's transfers were followed by the asked-for server leading
    /// that range, and how many were asked: what says the step-down the shrink needs
    /// was actually set up.
    ///
    /// Not asserted at one — a transfer is one shot and best effort, as the sweep's
    /// lease trial is — but at a floor measured on the correct node.
    // PROPOSED(D-084): the transfer hands over every range the node holds.
    #[must_use]
    pub fn transfers_landed(&self) -> (usize, usize) {
        let mut landed = 0;
        for &(range, to, at) in &self.transfers {
            let took = self.records.iter().any(|record| {
                record.at >= at
                    && matches!(
                        record.event,
                        TraceEvent::RaftLeader {
                            server, range: of, ..
                        } if server == to && of == range
                    )
            });
            landed += usize::from(took);
        }
        (landed, self.transfers.len())
    }

    /// Every range `joiner` became a voter of, as a non-joint configuration naming it
    /// took effect on some replica of that range.
    ///
    /// The grow admits servers 4 and 5 to **every** range, not to one. A run where
    /// one range admitted them and three did not has not done what the scenario says
    /// it does, and the whole-cluster reading — "a configuration holding 4 and 5 took
    /// effect somewhere" — cannot tell the two apart.
    // PROPOSED(D-084): the membership scenario on the node, four ranges on every node.
    #[must_use]
    pub fn ranges_admitting(&self, joiner: u64) -> BTreeSet<u64> {
        self.records
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::RaftConfig {
                    range,
                    old,
                    joint: false,
                    index,
                    ..
                } if *index > 0 && old.contains(&joiner) => Some(*range),
                _ => None,
            })
            .collect()
    }

    /// How many of this run's partitions cut off the leader of the range they drew,
    /// and how many were made.
    ///
    /// A partition on a node of four ranges draws a range and puts *that range's*
    /// leader on the minority side. A partition that resolved "the leader" without
    /// the range — the node leading most of them, say — would cut off a perfectly
    /// good server and no check of the run would report it, so this is what reports
    /// it.
    ///
    /// **Two things are asked of each partition, and the second is the one the name
    /// promises.** First, that the server the driver read really was that range's
    /// leader: a forward walk of the finished trace keeping the latest `RaftLeader`
    /// per range, which is not the backward windowed search the driver used. Second,
    /// that the partition **actually cut that server off** — that it is on the side
    /// [`Aimed::side`] recorded, and that that side is the minority of the servers.
    /// Without the second the fold reads the driver's own two variables against each
    /// other and a partition that isolated somebody else entirely passes it, which is
    /// a mutation this scenario can make and a single-range one cannot.
    ///
    /// It is not asserted at one: a leadership change between the driver's read and
    /// the partition is ordinary, and on one group every partition aims at the only
    /// range there is. What the sweep asserts is a floor measured on the correct
    /// system.
    // PROPOSED(D-084): a leader-relative fault resolves its leader per range, and is
    // seen to cut it off.
    #[must_use]
    pub fn partitions_hit_their_ranges(&self) -> (usize, usize) {
        let mut hit = 0;
        for aimed in &self.aimed {
            let mut leader = None;
            for record in &self.records {
                if record.at > aimed.at {
                    break;
                }
                if let TraceEvent::RaftLeader {
                    server: who,
                    range: of,
                    ..
                } = &record.event
                    && *of == aimed.range
                {
                    leader = Some(*who);
                }
            }
            // A minority **of the old voters**, which is this scenario's own meaning
            // and not a minority of all five servers: the side is either the leader
            // alone or the leader with servers 4 and 5, and the second is three of
            // five but still one of the three voters in force — the shape where a
            // broken joint-majority rule commits against a disjoint majority (the
            // module's own description). Counting all five here would call the
            // with-movers half of every schedule a miss, which is what the first run
            // of this fold did: 83 of 200 rather than 200 of 200.
            let voters_cut_off = aimed
                .side
                .iter()
                .filter(|&&server| server <= INITIAL_VOTERS)
                .count();
            let cut_off = aimed.side.contains(&aimed.server)
                && voters_cut_off * 2 < usize::try_from(INITIAL_VOTERS).expect("small");
            hit += usize::from(leader == Some(aimed.server) && cut_off);
        }
        (hit, self.aimed.len())
    }

    /// Snapshot actions traced: takes, records and installs, of any range.
    // PROPOSED(D-084): what the node cluster does not reach yet, asserted absent.
    #[must_use]
    pub fn snapshot_actions(&self) -> usize {
        self.count(|e| matches!(e, TraceEvent::RaftSnapshot { .. }))
    }

    /// Whether server `joiner`'s replica of `range` was created by an install into the
    /// placeholder it made of the range: a `RangeReplicaCreated` of the range on its
    /// node, and after it a `RangeCreated { cause: snapshot }` there (SHARD.md §5, Q22).
    // D-109: a node that joins gets every range through its placeholder.
    #[must_use]
    pub fn installed_into_a_placeholder(&self, joiner: u64, range: u64) -> bool {
        let on = |record: &TraceRecord| {
            record
                .node
                .is_some_and(|node| u64::from(node.get()) == joiner)
        };
        let Some(made) = self.records.iter().position(|record| {
            on(record)
                && matches!(&record.event, TraceEvent::RangeReplicaCreated { range: r } if *r == range)
        }) else {
            return false;
        };
        self.records[made..].iter().any(|record| {
            on(record)
                && matches!(
                    &record.event,
                    TraceEvent::RangeCreated { range: r, cause: ananke_env::RangeCause::Snapshot, .. }
                        if *r == range
                )
        })
    }

    /// The node's completed live installs, by (server, range). A restart that
    /// merely restates a snapshot does not open an install. A crash can interrupt
    /// the switch before the restored core becomes visible.
    ///
    /// # Errors
    ///
    /// A second live switch began on the same replica before recovery, recovery
    /// reported another floor or lacked its preceding membership statement, or a run
    /// that was not stopped ended between snapshot read-back and recovery.
    pub fn stated_installs(&self) -> Result<BTreeSet<(u64, u64)>, String> {
        let mut pending = BTreeMap::new();
        let mut completed = BTreeSet::new();
        let mut restating = raft::Restating::default();
        for (i, record) in self.records.iter().enumerate() {
            restating.saw(record);
            match record.event {
                TraceEvent::RaftSnapshot {
                    server,
                    range,
                    last_index,
                    taken: false,
                    ..
                } if !restating.restated() => {
                    if pending.insert((server, range), last_index).is_some() {
                        return Err(format!(
                            "seed {}: second switch before recovery of server {server} range {range}",
                            self.seed
                        ));
                    }
                }
                TraceEvent::NodeCrashed { node } => {
                    let server = u64::from(node.get());
                    pending.retain(|&(n, _), _| n != server);
                }
                TraceEvent::RaftRecovered {
                    server,
                    range,
                    applied,
                    ..
                } => {
                    if let Some(floor) = pending.remove(&(server, range)) {
                        let previous = i.checked_sub(1).map(|p| &self.records[p].event);
                        if floor != applied
                            || !matches!(previous,
                            Some(TraceEvent::RaftConfig { server: who, range: group, index, .. })
                                if *who == server && *group == range && *index >= floor)
                        {
                            return Err(format!(
                                "seed {}: server {server} recovered range {range} at {applied} without stating its installed configuration at floor {floor}",
                                self.seed
                            ));
                        }
                        completed.insert((server, range));
                    }
                }
                _ => {}
            }
        }
        if self.stopped.is_none() && !pending.is_empty() {
            return Err(format!(
                "seed {}: trace ended after snapshot read-back and before recovery; cannot verify installed membership for {pending:?}",
                self.seed
            ));
        }
        Ok(completed)
    }

    /// The highest index any replica of any range appended, committed or applied:
    /// the condition behind every snapshot action a core can ask for, which the node
    /// cluster asserts stayed below its threshold.
    // PROPOSED(D-084): what the node cluster does not reach yet, asserted absent.
    #[must_use]
    pub fn highest_index(&self) -> u64 {
        self.records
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

    /// The timer check and the majority rule, asked of this run ([`Judged`]), and what the two
    /// had to judge. No node loses its store here, so every voter is to be able to vote. Not in
    /// [`Report::check`], whose verdict the variant's test reads.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    // D-166
    pub fn judged(&self) -> Result<Judged, String> {
        raft::Report::over_the_trace(self.seed, self.run.clone(), self.records.clone())
            .judged(&BTreeSet::new())
    }

    /// Every property the run must satisfy, or the first violation.
    ///
    /// # Errors
    ///
    /// A message naming the seed and the violation.
    pub fn check(&self) -> Result<(), String> {
        self.checked().map(|_| ())
    }

    /// [`Report::check`], and how often check 13 had an incoming voter to judge.
    ///
    /// # Errors
    ///
    /// A message naming the seed and the violation.
    // D-216
    pub fn checked(&self) -> Result<invariants::IncomingJudged, String> {
        let seed = self.seed;
        let fail = |what: String| Err(format!("seed {seed}: {what}"));
        if let Some(why) = &self.stopped {
            return fail(why.clone());
        }
        let checker = crate::answers::judged(membership_checker(self.variants), &self.records);
        if let Err(violation) = checker.verdict() {
            return fail(violation);
        }
        // SHARD.md §8's checks 7, 9, 10, 16, 17 and 18 on the node cluster (Q40).
        // D-097
        if self.cluster == Cluster::Node
            && let Err(violation) = ananke_shard::invariants::all(&self.records)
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
        // D-222: a server that is gone without a word. The clauses of liveness below see one only
        // where a whole range stands still for it, and only in a uniform run.
        if let Some((server, at)) = self.gone_after_heal() {
            return fail(format!(
                "server {server} is gone: at {at:?}, after the last heal at {:?}, a message found \
                 no socket at its address, and this scenario stops no server",
                self.last_heal
            ));
        }
        // PROPOSED(D-069): the payload of SHARD.md §8's trace, and the rule
        // `RaftMatchStarted` states, folded here as in the raft sweep — this is the
        // scenario that drives changes, so it is where learners and re-tracked
        // followers raise a match.
        // D-096: the oracle holds a record's range to every range hosted, the
        // two system ranges included; the membership changes stay the user ranges'.
        if let Err(violation) = raft::payload_is_well_formed(&self.records, &self.cluster.hosted())
        {
            return fail(violation);
        }
        if let Err(violation) = raft::match_starts_are_first_rises(&self.records) {
            return fail(violation);
        }
        // PROPOSED(D-058): no crash is scheduled here, so a store refused at an open is
        // an install's adoption gone wrong — a configuration key its repair wrote out
        // of step with the log refuses the store and puts the server in re-seed mode,
        // which is not a failure — unless the refusal is for state lost below the
        // store, which fails nothing of the protocol's.
        if let Some((server, reason)) = self.records.iter().find_map(|r| match &r.event {
            TraceEvent::RaftRefused { server, reason }
                if !reason.starts_with(LOST_STATE) || !feeds_joiners_by_snapshot(self.cluster) =>
            {
                Some((server, reason))
            }
            _ => None,
        }) {
            // On the node a refusal of *any* kind fails the run, and the reason is
            // the node's own. Q15's whole-node refusal and re-seed are in the tree
            // (D-077): a node whose store is refused re-seeds every replica it holds
            // beside the refused directory and goes on. This scenario's disk does not
            // rot, so a refusal here would be a crash's doing, and its per-range
            // bounds were measured with no node re-seeded: the absence is asserted
            // with that cause, and D-077's fan-out is asserted where refusals are
            // reached, on the raft-arms sweep (`sim/tests/node.rs`).
            // PROPOSED(D-084): what the node cluster does not reach yet, asserted absent.
            // PROPOSED(D-086): the re-seed is in the tree; this scenario's bounds are not
            // measured over one.
            if !feeds_joiners_by_snapshot(self.cluster) {
                return fail(format!(
                    "server {server} refused its store ({reason}) and re-seeded (D-077), which \
                     this scenario's per-range bounds were measured without: re-measure them \
                     with it, or say why this seed's refusal is not the node's"
                ));
            }
            return fail(format!("server {server} refused its store: {reason}"));
        }
        // On the node a joiner holds nothing at its start (SHARD.md §2), so the grow's
        // leaders feed it each range's snapshot through its placeholder (§5, Q22): the
        // snapshot path is reached on every seed, and asserted reached, joiner by
        // joiner and range by range, wherever the grow completed — every one of them
        // created by an install into the placeholder its range's leader made of it. What
        // this scenario's threshold still keeps out is the leaders' compaction, and that
        // half of the absence stays asserted with its reason (PROPOSED D-086).
        // PROPOSED(D-084): the node's compaction asserted absent.
        // D-109: and its joiners fed through their placeholders, asserted.
        if self.cluster == Cluster::Node {
            let highest = self.highest_index();
            if highest >= NODE_SNAPSHOT_THRESHOLD {
                return fail(format!(
                    "a replica reached index {highest}, at or past the \
                     {NODE_SNAPSHOT_THRESHOLD} this scenario sets `snapshot_threshold` to, so \
                     a leader could compact and feed a joiner past its prefix: this \
                     scenario's own setting no longer keeps compaction out"
                ));
            }
            if self.grow_completed {
                for joiner in INITIAL_VOTERS + 1..=SERVERS {
                    for range in self.ranges() {
                        if !self.installed_into_a_placeholder(joiner, range) {
                            return fail(format!(
                                "the grow completed, and server {joiner}'s replica of range \
                                 {range} was not created by an install into its placeholder \
                                 of the range, where a node that joins holds nothing and gets \
                                 every range it is added to that way (SHARD.md §2, §5)"
                            ));
                        }
                    }
                }
            }
        }
        // Completion and availability are liveness: asked only of seeds the
        // scheduler cannot starve (D-016).
        if self.uniform() {
            if !self.grow_completed {
                return fail("the change to {1, 2, 3, 4, 5} never completed".to_owned());
            }
            if !self.shrink_completed {
                return fail("the change back to {1, 2, 3} never completed".to_owned());
            }
            let bound = election_max() * LIVENESS_TIMEOUTS;
            match self.time_to_write_after_heal() {
                Some(took) if took <= bound => {}
                Some(took) => {
                    return fail(format!(
                        "liveness: the first client write after the last heal took {took:?}, over {bound:?}"
                    ));
                }
                None => {
                    return fail(format!(
                        "liveness: no client write completed after the last heal at {:?}",
                        self.last_heal
                    ));
                }
            }
            // Liveness and availability, asked of **each range** as well as of the
            // cluster. A node of four ranges can serve three of them briskly with the
            // fourth's replicas wedged, and a check folded over the whole history
            // passes on the first operation of any range. On one group the cluster
            // holds one range, every key is its, and each clause below is the clause
            // this scenario has always made (PROPOSED D-084).
            let range_bound = election_max() * RANGE_LIVENESS_TIMEOUTS;
            for range in self.ranges() {
                match self.time_to_write_after_heal_of(range) {
                    Some(took) if took <= range_bound => {}
                    Some(took) => {
                        return fail(format!(
                            "liveness: range {range}'s first client write after the last heal \
                             took {took:?}, over {range_bound:?}"
                        ));
                    }
                    // No server heard a write of this range after the heal: no write of it
                    // completed because none was asked (seed 1969 on 314ac8f), or because
                    // the network lost each one that was (seed 4088), which is no evidence of
                    // a wedge. What the servers *did* hear still is: a range that heard
                    // operations after the heal and answered none of them
                    // served nothing, and fails here.
                    // D-103: a range not asked for a write after the heal is
                    // no evidence; one asked for anything and answering nothing still is.
                    // D-222: nor is a write that no server heard.
                    None if !self.write_heard_after_heal_of(range) => {
                        let (heard, returned) = self.operations_after_heal_of(range);
                        if heard > 0 && returned == 0 {
                            return fail(format!(
                                "liveness: range {range} completed no operation after the last \
                                 heal at {:?}, of {heard} that a server heard, none of them a \
                                 write",
                                self.last_heal
                            ));
                        }
                    }
                    None => {
                        return fail(format!(
                            "liveness: no client write of range {range} completed after the \
                             last heal at {:?}",
                            self.last_heal
                        ));
                    }
                }
                if let Some(gap) = self.longest_completion_gap_of(range)
                    && gap > range_availability_bound()
                {
                    return fail(format!(
                        "availability: range {range} went {gap:?} without a completed \
                         operation outside the partitions, over {:?}",
                        range_availability_bound()
                    ));
                }
            }
            if let Some(gap) = self.longest_completion_gap()
                && gap > availability_bound()
            {
                return fail(format!(
                    "availability: {gap:?} without a completed operation outside the partitions, over {:?}",
                    availability_bound()
                ));
            }
        }
        // D-212: last, so a run that breaks another check names that one.
        if let Err(violation) = invariants::settled_once(crate::traced(&self.records))
            .and_then(|()| invariants::no_vote_after_a_loss(crate::traced(&self.records)))
        {
            return fail(violation);
        }
        Ok(checker.incoming_judged())
    }
}

/// [`Report::snapshot_fed_joiners`] over a trace's records and the window the grow was
/// driven in, so the predicate can be asked of records built by hand: every snapshot a
/// server *joining* the configuration — one above [`INITIAL_VOTERS`], never an original
/// voter — installed *in its learner phase*, which runs from `from` until the first
/// joint configuration naming that server in `new` takes effect on any server, or, when
/// none ever does, until `grow_end`.
///
/// The sweep and the coverage read the list only for emptiness, so neither bound can be
/// seen to widen there; the mutation pass showed both widening unnoticed at every tier
/// (the count 80 → 93 with the learner phase dropped, 80 → 92 with the initial voters
/// counted as joiners). The tests below hold them.
// PROPOSED(D-058): the membership scenario past the snapshot threshold.
fn snapshot_fed_joiners_of(
    records: &[TraceRecord],
    grow: Option<(Instant, Instant)>,
) -> Vec<(u64, Instant, u64)> {
    let Some((from, grow_end)) = grow else {
        return Vec::new();
    };
    let learner_until = |joiner: u64| {
        records
            .iter()
            .find_map(|r| match &r.event {
                TraceEvent::RaftConfig {
                    joint: true, new, ..
                } if r.at >= from && new.contains(&joiner) => Some(r.at),
                _ => None,
            })
            .unwrap_or(grow_end)
    };
    let until: Vec<(u64, Instant)> = (INITIAL_VOTERS + 1..=SERVERS)
        .map(|joiner| (joiner, learner_until(joiner)))
        .collect();
    let mut joiners: Vec<(u64, Instant, u64)> = Vec::new();
    for record in records {
        if let TraceEvent::RaftSnapshot {
            server,
            last_index,
            taken: false,
            ..
        } = record.event
            && until
                .iter()
                .any(|&(joiner, end)| joiner == server && record.at >= from && record.at < end)
            && !joiners
                .iter()
                .any(|&(s, _, index)| s == server && index == last_index)
        {
            joiners.push((server, record.at, last_index));
        }
    }
    joiners
}

/// How long before the end of the grow a joiner's last install may have ended for the leader's
/// log to be outrunning it. A stream and its install take about 0.3 s in this scenario.
// D-236
const FED_LATELY: Duration = Duration::from_secs(1);

/// [`Report::outrun_joiners`] over a trace's records and the window the grow was driven in, so
/// that it can be asked of records built by hand.
// D-236
fn outrun_joiners_of(records: &[TraceRecord], grow: Option<(Instant, Instant)>) -> Vec<u64> {
    let Some((from, grow_end)) = grow else {
        return Vec::new();
    };
    let mut leader = None;
    let mut compacted: BTreeMap<u64, u64> = BTreeMap::new();
    // For each joiner its installs: when, of which index, and whether the leader's log began
    // past it by then.
    let mut fed: BTreeMap<u64, Vec<(Instant, u64, bool)>> = BTreeMap::new();
    for record in records.iter().take_while(|record| record.at <= grow_end) {
        match record.event {
            TraceEvent::RaftLeader { server, .. } => leader = Some(server),
            TraceEvent::RaftCompacted {
                server, through, ..
            } => {
                compacted.insert(server, through);
            }
            TraceEvent::RaftSnapshot {
                server,
                last_index,
                taken: false,
                ..
            } if server > INITIAL_VOTERS && record.at >= from => {
                let past = leader.and_then(|leader| compacted.get(&leader));
                let outrun = past.is_some_and(|through| *through > last_index);
                let installs = fed.entry(server).or_default();
                // The adoption after an install states the same snapshot again.
                if installs.last().is_none_or(|last| last.1 != last_index) {
                    installs.push((record.at, last_index, outrun));
                }
            }
            _ => {}
        }
    }
    let outrun = |installs: &[(Instant, u64, bool)]| {
        matches!(installs, [.., before, last]
            if before.2 && last.2 && grow_end.duration_since(last.0) < FED_LATELY)
    };
    fed.into_iter()
        .filter(|(_, installs)| outrun(installs))
        .map(|(joiner, _)| joiner)
        .collect()
}

/// What the sliced advance watches for, as the sweep's does.
struct Watch {
    slices: u32,
    stopped: Option<String>,
    /// The safety checks, one checker for the whole run with the state of each
    /// check kept across looks, as the sweep's advance does (D-046).
    // D-237: check 13 among them goes by the answers that the run delivered.
    checker: Judge,
    /// How many trace records the checker has been fed.
    checked: usize,
}

/// What the driver has read of leadership from the trace: the latest leader, and
/// whether it has compacted its log since it took office.
// PROPOSED(D-058): the membership scenario past the snapshot threshold.
#[derive(Default)]
struct Leadership {
    scanned: usize,
    /// The latest leader of each range, and whether it has compacted since it took
    /// office. Keyed by range because a leader is a leader *of a range*: on a node
    /// two ranges have two leaders and one entry would answer for both (D-082).
    // PROPOSED(D-084): the membership scenario on the node, four ranges on every node.
    leader: BTreeMap<u64, (u64, bool)>,
    /// Requests that found no compacted leader in time.
    fallbacks: u32,
    /// Time spent waiting for one.
    waited: Duration,
}

/// The Raft checks of a run whose cores carry `variants` ([`crate::judging`]).
fn membership_checker(variants: Variants) -> invariants::Checker {
    crate::judging(
        invariants::Checker::for_membership(
            INITIAL_VOTERS as usize,
            RaftConfig::default().election_ticks.0,
        ),
        variants,
    )
}

impl Watch {
    /// A watch over a run whose cores carry `variants`.
    fn of(variants: Variants) -> Self {
        Self {
            slices: 0,
            stopped: None,
            checker: Judge::new(membership_checker(variants)),
            checked: 0,
        }
    }
}

/// The run under way: the simulator and what the driver tracks about it.
struct Driver {
    cluster: Cluster,
    sim: Sim,
    watch: Watch,
    servers: Vec<NodeId>,
    clients: Vec<NodeId>,
    admin: NodeId,
    partitions: Vec<(Instant, Instant)>,
    aimed: Vec<Aimed>,
    transfers: Vec<(u64, u64, Instant)>,
    last_heal: Instant,
    admin_seq: u64,
    leadership: Leadership,
}

impl Driver {
    /// The leader in force, if it has compacted its log since it took office: the
    /// leader the operator asks for the grow, whose learners start behind its
    /// compacted prefix.
    // PROPOSED(D-058): the membership scenario past the snapshot threshold.
    fn compacted_leader(&mut self, range: u64) -> Option<u64> {
        let records = self.sim.trace_from(self.leadership.scanned);
        self.leadership.scanned += records.len();
        for record in &records {
            match record.event {
                TraceEvent::RaftLeader {
                    server, range: of, ..
                } => {
                    self.leadership.leader.insert(of, (server, false));
                }
                TraceEvent::RaftCompacted {
                    server, range: of, ..
                } => {
                    if let Some(entry) = self.leadership.leader.get_mut(&of)
                        && entry.0 == server
                    {
                        entry.1 = true;
                    }
                }
                _ => {}
            }
        }
        self.leadership
            .leader
            .get(&range)
            .filter(|(_, compacted)| *compacted)
            .map(|(server, _)| *server)
    }

    /// Waits, in slices and at most [`COMPACTION_WAIT_BUDGET`], for a leader that has
    /// compacted since it took office, and returns it; when none appears in time, the
    /// leader in force, so that the seed's missing snapshot is reported rather than
    /// hidden. Every fallback and every slice waited is counted in the report.
    // PROPOSED(D-058): the membership scenario past the snapshot threshold.
    fn await_compacted_leader(&mut self, range: u64) -> u64 {
        let mut waited = Duration::ZERO;
        loop {
            if let Some(leader) = self.compacted_leader(range) {
                return leader;
            }
            if waited >= COMPACTION_WAIT_BUDGET || self.watch.stopped.is_some() {
                self.leadership.fallbacks += 1;
                return leader_of_range(&self.sim, range);
            }
            self.advance(SLICE);
            waited += SLICE;
            self.leadership.waited += SLICE;
        }
    }

    /// Advances in slices with the safety folds run over the trace so far, the
    /// way the sweep does, so a violating variant stops with a verdict.
    fn advance(&mut self, duration: Duration) {
        if self.watch.stopped.is_some() {
            return;
        }
        let mut left = duration;
        while left > Duration::ZERO {
            let step = left.min(SLICE);
            self.sim.run_for(step);
            left -= step;
            self.watch.slices += 1;
            let len = self.sim.trace_len();
            if len > TRACE_CAP {
                self.watch.stopped = Some(format!(
                    "runaway: {len} trace records by {:?}, over the cap of {TRACE_CAP}",
                    self.sim.now()
                ));
                return;
            }
            if self.watch.slices.is_multiple_of(crate::raft::CHECK_EVERY) {
                let records = self.sim.trace_from(self.watch.checked);
                self.watch.checked += records.len();
                self.watch.checker.extend(&records);
                if let Err(violation) = self.watch.checker.checker().verdict() {
                    self.watch.stopped = Some(format!("{violation} (at {:?})", self.sim.now()));
                    return;
                }
            }
        }
    }

    /// Asks the leader in force for a change to `voters`, from a fresh operator
    /// socket, following NotLeader hints and retrying until a server accepts —
    /// asking again for the same voters is idempotent (D-029). Given `only`, asks that
    /// server alone, retrying it and following no hint, so that no other leader starts
    /// the change on this request.
    fn request_change(&mut self, range: u64, voters: &[u64], only: Option<u64>) {
        self.admin_seq += 1;
        let seq = self.admin_seq;
        let first = only.unwrap_or_else(|| leader_of_range(&self.sim, range));
        let cluster = self.cluster;
        let env = self.sim.env(self.admin);
        let inner = env.clone();
        let voters = voters.to_vec();
        env.spawn("admin", async move {
            let Ok(sock) = inner.net().bind(admin_addr(seq)).await else {
                return;
            };
            let mut target = first;
            for _ in 0..12 {
                let request = Request {
                    client: ADMIN,
                    seq,
                    command: Command::Change {
                        voters: voters.clone(),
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
                let deadline = inner.clock().now() + Duration::from_millis(150);
                let mut reply = None;
                loop {
                    let recv = pin!(sock.recv());
                    let timer = pin!(inner.clock().sleep_until(deadline));
                    match race(&inner, recv, timer).await {
                        Either::Left(Ok((_, bytes))) => {
                            if let Some(response) = cluster.decode(bytes)
                                && response.client == ADMIN
                                && response.seq == seq
                            {
                                reply = Some(response.reply);
                                break;
                            }
                        }
                        Either::Left(Err(_)) => return,
                        Either::Right(()) => break,
                    }
                }
                match reply {
                    Some(Reply::Outcome(_)) => return,
                    // PROPOSED(D-058): a request for one server alone ends where that
                    // server is not the leader; the driver asks again. A server with
                    // no replica of the range answers it `RangeMismatch`, and it ends
                    // there too, rather than going on to another server (D-195).
                    Some(Reply::NotLeader { .. } | Reply::RangeMismatch { .. })
                        if only.is_some() =>
                    {
                        return;
                    }
                    Some(Reply::NotLeader { leader: Some(l) }) => target = l.0,
                    None if only.is_some() => {
                        inner.clock().sleep(Duration::from_millis(25)).await;
                    }
                    // An operator's command names no key, so no replica answers it
                    // with a mismatch; a server with no replica of the range does,
                    // carrying nothing (D-195), and is passed over as one with no
                    // leader is.
                    // D-097
                    Some(Reply::NotLeader { leader: None } | Reply::RangeMismatch { .. })
                    | None => {
                        inner.clock().sleep(Duration::from_millis(25)).await;
                        target = target % SERVERS + 1;
                    }
                }
            }
        });
    }

    /// Hands leadership of **every range the cluster holds** to `to`, one shot each,
    /// the way the sweep's lease trial does.
    ///
    /// Every range and not one, for the reason D-082 gave the lease trial: the
    /// transfer is here so that the shrink's leader is outside `C_new` and the
    /// step-down is exercised, and a node that led one range of four would leave the
    /// other three led from inside `C_new` and the step-down unexercised on them. One
    /// group holds one range, so this is exactly the one transfer it always sent.
    // PROPOSED(D-084): the membership scenario on the node, four ranges on every node.
    fn transfer(&mut self, to: u64) {
        for range in self.cluster.ranges() {
            self.admin_seq += 1;
            let seq = self.admin_seq;
            let leader = leader_of_range(&self.sim, range);
            // PROPOSED(D-084): the transfer hands over every range the node holds, and
            // says which ranges it asked for so the claim can be checked.
            self.transfers.push((range, to, self.sim.now()));
            let cluster = self.cluster;
            let env = self.sim.env(self.admin);
            let inner = env.clone();
            env.spawn("admin", async move {
                let Ok(sock) = inner.net().bind(admin_addr(seq)).await else {
                    return;
                };
                let request = Request {
                    client: ADMIN,
                    seq,
                    command: Command::Transfer { to },
                };
                let _ = sock
                    .send(
                        server_addr(leader),
                        cluster.encode(range, FIRST_GENERATION, request),
                    )
                    .await;
            });
        }
    }

    /// Whether `voters` has taken effect, non-joint, on a majority of itself **for
    /// `range`**.
    ///
    /// The range is the point. A fold that ignored it would read four ranges' changes
    /// as one and answer "complete" as soon as *any* range had finished, which is the
    /// mistake a single-range world cannot make and cannot catch.
    // PROPOSED(D-084): a change is a change of a range.
    fn change_complete(&self, range: u64, voters: &[u64]) -> bool {
        let mut in_force: BTreeSet<u64> = BTreeSet::new();
        let records = self.sim.trace();
        let mut records = records.iter().peekable();
        while let Some(record) = records.next() {
            if let TraceEvent::RaftConfig {
                server,
                range: of,
                index,
                old,
                joint: false,
                ..
            } = &record.event
                && *of == range
                && *index > 0
                && old.as_slice() == voters
                // On the node, skip a statement that a recovery follows directly: it
                // restates a configuration and adopts no entry. A joiner's first
                // install states the initial voters, the shrink's target, at a
                // positive floor. Startup also states its voters before recovery.
                // Each node starts once at index zero here.
                // A compacted restart could state old voters at a positive floor.
                // A committed final change has adoption records from its quorum.
                // The driver can still count outsiders and truncation reverts (#202).
                && !(self.cluster == Cluster::Node && matches!(
                    records.peek().map(|next| &next.event),
                    Some(TraceEvent::RaftRecovered { server: who, range: which, .. })
                        if who == server && which == of
                ))
            {
                in_force.insert(*server);
            }
        }
        in_force.len() * 2 > voters.len()
    }

    /// Whether every range the cluster holds has completed the change to `voters`.
    // PROPOSED(D-084): a change is a change of a range.
    fn change_complete_everywhere(&self, voters: &[u64]) -> bool {
        self.cluster
            .ranges()
            .iter()
            .all(|&range| self.change_complete(range, voters))
    }

    /// Drives one change to completion: the request, the partition drawn for it
    /// with the leader on the minority side, the heal, and up to [`ATTEMPTS`]
    /// fresh requests should the partition have killed the change (a leadership
    /// change abandons the catch-up phase, D-032). When `snapshot_fed`, every request
    /// goes to a leader that has compacted since it took office, and to it alone.
    fn drive_change(
        &mut self,
        voters: &[u64],
        phase: &Phase,
        which: usize,
        schedule: &Schedule,
        snapshot_fed: bool,
    ) -> bool {
        let ranges = self.cluster.ranges();
        for attempt in 0..ATTEMPTS {
            if self.watch.stopped.is_some() {
                return false;
            }
            // The change is asked for of **every range**, each after its own drawn
            // stagger behind the one before it, so that a node carries several
            // ranges' joint configurations at once — the half of issue #46's
            // extension four ranges make possible and one group could not have. On
            // one group the loop runs once and the stagger is zero, so this is the
            // single request the scenario always sent.
            // PROPOSED(D-084): a change of a range while another range is changing.
            for (i, &range) in ranges.iter().enumerate() {
                if self.watch.stopped.is_some() {
                    return false;
                }
                // PROPOSED(D-058): the grow is asked of a compacted leader alone.
                let only = snapshot_fed.then(|| self.await_compacted_leader(range));
                if self.watch.stopped.is_some() {
                    return false;
                }
                self.request_change(range, voters, only);
                let stagger = schedule.stagger_of(i);
                if stagger > Duration::ZERO && i + 1 < ranges.len() {
                    self.advance(stagger);
                }
            }
            if attempt == 0 {
                self.advance(phase.after);
                if self.watch.stopped.is_some() {
                    return false;
                }
                // "The leader" a partition puts on the minority side is the leader
                // **of the range this phase drew** (SHARD.md §11, env 8): on a node
                // of four ranges node `a` leads one while node `b` leads the next,
                // and a partition that cut off "the leader" without saying of what
                // would cut off whichever range elected last. One group has one
                // range and this is the leader it always cut off.
                // PROPOSED(D-084): a leader-relative fault resolves its leader per range.
                let focus = schedule.focus_of(self.cluster, which);
                let leader = leader_of_range(&self.sim, focus);
                let mut side_servers: BTreeSet<u64> = BTreeSet::new();
                side_servers.insert(leader);
                if phase.with_movers {
                    side_servers.insert(4);
                    side_servers.insert(5);
                }
                // The side is recorded *after* it is built, from the set the partition
                // below is handed, so that what the fold reads is what the simulator
                // cut and not what the driver meant to cut.
                // PROPOSED(D-084): a leader-relative fault resolves its leader per range.
                self.aimed.push(Aimed {
                    range: focus,
                    server: leader,
                    at: self.sim.now(),
                    side: side_servers.clone(),
                });
                let side: Vec<NodeId> = side_servers
                    .iter()
                    .map(|&s| self.servers[s as usize - 1])
                    .chain(std::iter::once(self.clients[0]))
                    .collect();
                let rest: Vec<NodeId> = self
                    .servers
                    .iter()
                    .chain(self.clients.iter())
                    .chain(std::iter::once(&self.admin))
                    .copied()
                    .filter(|n| !side.contains(n))
                    .collect();
                let from = self.sim.now();
                self.sim.partition(&side, &rest);
                self.advance(phase.for_);
                self.sim.heal();
                self.partitions.push((from, self.sim.now()));
                self.last_heal = self.sim.now();
            }
            for _ in 0..POLL_BUDGET {
                if self.watch.stopped.is_some() {
                    return false;
                }
                self.advance(POLL);
                if self.change_complete_everywhere(voters) {
                    return true;
                }
            }
        }
        self.change_complete_everywhere(voters)
    }
}

/// Runs the scenario for `seed` with the schedule drawn from it, under the set
/// of bugs `variants` (D-045).
// D-045: a variant is a set.
#[must_use]
pub fn run(seed: u64, variants: impl Into<Variants>) -> Report {
    run_on(Cluster::OneGroup, seed, variants)
}

/// Runs the scenario for `seed` on `cluster`, with the schedule that cluster draws:
/// [`Schedule::draw`] for the one-group servers, whose draws are the ones this
/// scenario always made, and [`Schedule::draw_on_the_node`] for the node.
// PROPOSED(D-084): the membership scenario on the node, four ranges on every node.
#[must_use]
pub fn run_on(cluster: Cluster, seed: u64, variants: impl Into<Variants>) -> Report {
    run_on_node(
        cluster,
        seed,
        variants,
        NodeVariants::correct(),
        RangeVariants::correct(),
    )
}

/// The same, with the node's own variants and the range layer's (PROPOSED D-096,
/// D-108): the one-group server ignores both.
// PROPOSED(D-108): the range layer's set carried beside the node's.
#[must_use]
pub fn run_on_node(
    cluster: Cluster,
    seed: u64,
    variants: impl Into<Variants>,
    node: NodeVariants,
    range: RangeVariants,
) -> Report {
    let schedule = match cluster {
        Cluster::OneGroup => Schedule::draw(seed),
        Cluster::Node => Schedule::draw_on_the_node(seed),
    };
    run_on_with_node(cluster, seed, schedule, variants, node, range)
}

/// Runs the scenario for `seed` with an explicit schedule.
// D-045: a variant is a set.
#[must_use]
pub fn run_with(seed: u64, schedule: Schedule, variants: impl Into<Variants>) -> Report {
    run_on_with(Cluster::OneGroup, seed, schedule, variants)
}

/// Runs the scenario for `seed` on `cluster` with an explicit schedule.
// PROPOSED(D-084): the membership scenario on the node, four ranges on every node.
#[must_use]
pub fn run_on_with(
    cluster: Cluster,
    seed: u64,
    schedule: Schedule,
    variants: impl Into<Variants>,
) -> Report {
    run_on_with_node(
        cluster,
        seed,
        schedule,
        variants,
        NodeVariants::correct(),
        RangeVariants::correct(),
    )
}

/// Runs the scenario on `cluster` for `seed` with an explicit schedule, the node's own
/// variants and the range layer's (PROPOSED D-096, D-108).
// PROPOSED(D-108): the range layer's set carried beside the node's.
#[must_use]
pub fn run_on_with_node(
    cluster: Cluster,
    seed: u64,
    schedule: Schedule,
    variants: impl Into<Variants>,
    node: NodeVariants,
    range: RangeVariants,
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
        spawn_server(cluster, &sim, id, variants, node, range);
    }
    for (i, &client) in clients.iter().enumerate() {
        let env = sim.env(client);
        let inner = env.clone();
        let stats = stats[i].clone();
        env.spawn(
            "client",
            client_on(cluster, inner, i as u64 + 1, SERVERS, stats, range),
        );
    }
    let last_heal = sim.now();
    let mut driver = Driver {
        cluster,
        sim,
        watch: Watch::of(variants),
        servers,
        clients,
        admin,
        partitions: Vec::new(),
        aimed: Vec::new(),
        transfers: Vec::new(),
        last_heal,
        admin_seq: 0,
        leadership: Leadership::default(),
    };
    let snapshot_fed = feeds_joiners_by_snapshot(cluster);
    driver.advance(schedule.warmup);
    let grow_requested = driver.sim.now();
    let grow_completed =
        driver.drive_change(&[1, 2, 3, 4, 5], &schedule.grow, 0, &schedule, snapshot_fed);
    let grow = Some((grow_requested, driver.sim.now()));
    if let Some(to) = schedule.transfer_to
        && grow_completed
        && driver.watch.stopped.is_none()
    {
        driver.transfer(to);
        driver.advance(TRANSFER_WAIT);
    }
    let shrink_completed = driver.drive_change(&[1, 2, 3], &schedule.shrink, 1, &schedule, false);
    if driver.watch.stopped.is_none() {
        driver.advance(schedule.settle);
    }
    let records = driver.sim.trace();
    let history = History::from_trace(&records);
    let mut clients_total = ClientStats::default();
    for s in &stats {
        clients_total.add(&s.lock().unwrap());
    }
    Report {
        seed,
        variants,
        cluster,
        policy: driver.sim.policy(),
        schedule,
        run: driver.sim.run_header(),
        records,
        partitions: driver.partitions,
        aimed: driver.aimed,
        transfers: driver.transfers,
        last_heal: driver.last_heal,
        grow_completed,
        shrink_completed,
        grow,
        compaction_fallbacks: driver.leadership.fallbacks,
        compaction_waited: driver.leadership.waited,
        stopped: driver.watch.stopped,
        history,
        clients: clients_total,
    }
}

#[cfg(test)]
mod tests {
    //! The fold and the check that hold what the scenario claims, on records written
    //! by hand and on one seed's own run. The sweep and the coverage read
    //! [`Report::snapshot_fed_joiners`] only for emptiness and have never seen a
    //! refusal at any tier, so neither the fold's bounds nor the refusal clause is
    //! held by a sweep; both are held here.

    use ananke_env::MessageId;
    use ananke_raft::core::Variant;
    use ananke_raft::node::SINGLE_GROUP;
    use ananke_shard::range_variant::RangeVariant;

    use super::*;
    use crate::raft::{OP_TIMEOUT, WRITE_TIMEOUT, client_addr};

    fn at(millis: u64) -> Instant {
        Instant::from_nanos(millis * 1_000_000)
    }

    fn record(millis: u64, event: TraceEvent) -> TraceRecord {
        TraceRecord {
            at: at(millis),
            decided: at(millis),
            node: None,
            event,
        }
    }

    /// An install of `last_index` by `server`, as a joining server's feed traces.
    fn installed(millis: u64, server: u64, last_index: u64) -> TraceRecord {
        record(
            millis,
            TraceEvent::RaftSnapshot {
                server,
                range: SINGLE_GROUP,
                last_index,
                last_term: 1,
                taken: false,
            },
        )
    }

    /// The joint configuration that admits `joiner`, which ends its learner phase.
    fn joint_admitting(millis: u64, joiner: u64) -> TraceRecord {
        record(
            millis,
            TraceEvent::RaftConfig {
                server: 1,
                range: SINGLE_GROUP,
                index: 10,
                old: (1..=INITIAL_VOTERS).collect(),
                new: (1..=INITIAL_VOTERS).chain([joiner]).collect(),
                joint: true,
                learners: Vec::new(),
            },
        )
    }

    /// Issue #46 asks for a *learner* fed by a snapshot during the change, and both
    /// bounds of that are the fold's alone: the window (until the joint configuration
    /// naming the joiner takes effect) and the set (a server above `INITIAL_VOTERS`,
    /// never one of the original voters catching up behind a compacted leader). The
    /// mutation pass widened each in turn — the counted feeds went 80 → 93 over the
    /// gate's twenty seeds with the window dropped and 80 → 92 with the set widened —
    /// and every tier stayed green, because the sweep and the coverage ask only whether
    /// the list is empty. Here a trace holds one install of each kind.
    // PROPOSED(D-058): the membership scenario past the snapshot threshold.
    #[test]
    fn only_a_joiners_install_in_its_learner_phase_is_counted() {
        let grow = Some((at(100), at(900)));
        let records = vec![
            // Before the grow was asked for: not a feed of the change.
            installed(50, 4, 1),
            // An original voter catching up behind a compacted leader, inside the
            // window: never a joiner, whatever else it is.
            installed(200, 2, 2),
            // The joiner's own feed, in its learner phase: the one #46 asks for.
            installed(300, 4, 3),
            // The joiner is admitted to the configuration; its learner phase ends.
            joint_admitting(400, 4),
            // A voter of the joint configuration installing after that: not a
            // learner-phase feed.
            installed(500, 4, 4),
            // Another server's feed, whose own phase has not ended, is counted.
            installed(600, 5, 5),
            // A take is not a feed.
            record(
                650,
                TraceEvent::RaftSnapshot {
                    server: 5,
                    range: SINGLE_GROUP,
                    last_index: 6,
                    last_term: 1,
                    taken: true,
                },
            ),
            // The same install restated at the adoption that follows it.
            installed(700, 5, 5),
            // After the driver stopped driving the grow.
            installed(950, 5, 7),
        ];
        assert_eq!(
            snapshot_fed_joiners_of(&records, grow),
            vec![(4, at(300), 3), (5, at(600), 5)]
        );
        assert!(
            snapshot_fed_joiners_of(&records, None).is_empty(),
            "a run whose grow was never asked for feeds no joiner"
        );
    }

    /// A joiner is outrun by the leader's log only while it is fed one snapshot after another
    /// and each is behind that log once it is installed. Each case takes one part of that away.
    // D-236
    #[test]
    fn a_joiner_is_outrun_only_while_each_snapshot_it_gets_is_behind_the_log() {
        let leads = |millis, server| {
            let event = TraceEvent::RaftLeader {
                server,
                range: SINGLE_GROUP,
                term: 1,
                last_index: 1,
            };
            record(millis, event)
        };
        let compacts = |millis, server, through| {
            let event = TraceEvent::RaftCompacted {
                server,
                range: SINGLE_GROUP,
                through,
            };
            record(millis, event)
        };
        let until = |millis| Some((at(100), at(millis)));
        let outrun = |records: &[TraceRecord]| outrun_joiners_of(records, until(3_000));
        // Two snapshots, each behind the log by the time it is installed.
        let run = vec![
            leads(50, 1),
            compacts(1_900, 1, 20),
            installed(2_000, 4, 10),
            compacts(2_300, 1, 30),
            installed(2_400, 4, 20),
        ];
        assert_eq!(outrun(&run), [4]);
        assert!(outrun_joiners_of(&run, None).is_empty(), "no grow");
        let late = outrun_joiners_of(&run, until(3_400));
        assert!(late.is_empty(), "fed nothing in the last second");
        // The leader's log still has what follows the third.
        let caught = [&run[..], &[installed(2_700, 4, 30)]].concat();
        assert!(outrun(&caught).is_empty(), "the last is as new as the log");
        // One snapshot, stated again when it is adopted, is not two.
        let once = [&run[..3], &[installed(2_100, 4, 10)]].concat();
        assert!(outrun(&once).is_empty(), "one snapshot");
        // Server 1 compacted its log, and server 2 leads: that one has every entry.
        let another = [&run[..1], &[leads(1_800, 2)], &run[1..]].concat();
        assert!(outrun(&another).is_empty(), "not the leader's log");
        // An initial voter joins nothing.
        let voter = INITIAL_VOTERS;
        let of_a_voter = [
            run[0].clone(),
            run[1].clone(),
            installed(2_000, voter, 10),
            run[3].clone(),
            installed(2_400, voter, 20),
        ];
        assert!(outrun(&of_a_voter).is_empty(), "no joiner");
    }

    /// A store refused for anything but lost state fails the run (D-058): no crash is
    /// scheduled in this scenario, so such a refusal is an install's adoption gone
    /// wrong — a configuration key its repair wrote out of step with the log — and must
    /// not pass as a re-seed. No run has ever produced one (the coverage's `refusals` is
    /// empty at 20, 100 and 1 000 seeds), so the clause discriminates nowhere in the
    /// sweep: flipping its negation left every tier green. It is given a case here, on a
    /// seed's own passing run with one refusal record appended, both ways round.
    // PROPOSED(D-058): the membership scenario past the snapshot threshold.
    #[test]
    fn a_refusal_that_is_not_for_lost_state_fails_the_run() {
        let mut report = run(0, Variant::Correct);
        assert_eq!(
            report.check().err(),
            None,
            "seed 0 under the correct server passes as it runs"
        );
        let ran = report.records.clone();
        let end = ran.last().expect("a trace").at;
        let mut refused = |reason: &str| {
            report.records.clone_from(&ran);
            report.records.push(TraceRecord {
                at: end,
                decided: end,
                node: None,
                event: TraceEvent::RaftRefused {
                    server: 2,
                    reason: reason.to_owned(),
                },
            });
            report.check().err()
        };
        assert_eq!(
            refused(&format!("{LOST_STATE}: tables 29 and 31")),
            None,
            "a refusal for state lost below the store is a re-seed, not a failure"
        );
        assert_eq!(
            refused("the configuration key is out of step with the log"),
            Some(
                "seed 0: server 2 refused its store: the configuration key is out of step with \
                 the log"
                    .to_owned()
            ),
        );
    }

    /// The seed the node membership sweep failed on 314ac8f (nightly 38042926336, the one
    /// failure of its ten thousand): range 5 was asked for eleven reads and no write after
    /// the heal at 2.95 s, its leader of term 3 answered every read, and the per-range
    /// liveness clause called it wedged because no write of it completed.
    const SEED_1969: u64 = 1969;

    /// The seed whose run seed 1969's shape is built from: the first from 1969 on with a range
    /// asked reads, each answered, before its first write after the heal, with no other range
    /// owed a write where the shape is cut, just before that write, and with none of those reads
    /// answered by a write asked after the cut. It was 1969 itself until PROPOSED D-127 moved its
    /// schedule off the shape, then 1972 until D-195 did the same to that one, and then 1973
    /// until D-166. There client 1's read of `k3`, asked 150 ms after the heal, returns what
    /// client 2 put 113 ms later, and that put is the range's first write: cut before it, the
    /// history has an answer that nothing in it wrote. Seed 1972 has the whole shape again. On
    /// D-195's tree seed 1969's run has such a range again, range 2, cut 1.234 s after the heal,
    /// but range 5 returns the first write it was asked 1.257 s after it, so there range 5 fails
    /// the clause for itself, and it does so on D-166's.
    ///
    /// D-209 and D-213 moved seed 1972 off the shape together: the last heal is 400 ms later,
    /// and where range 5 is cut, range 4 is still owed the write that it was asked. Seed 1969
    /// has the whole shape again. So has about every third seed after it: 91 of the 300 from
    /// 1969 on.
    ///
    /// D-231 serves some reads earlier, which moved seed 1969 off the shape: where range 5 is cut,
    /// range 4 is still owed a write. The first from 1969 on that has the whole shape is seed 1972
    /// again. 327 of the 1,000 from 1969 on have it, where 329 did.
    // PROPOSED(D-127)
    // D-195: from seed 1972. D-166: back to it from seed 1973. D-221: to seed 1969. D-231: back
    // to seed 1972.
    const SHAPE_SEED: u64 = 1972;

    /// Seed 1969, pinned in CLAUDE.md's absence form: **on this tree no range of its run
    /// is left unasked for a write after the heal**, so the situation it was pinned for is
    /// absent, and this asserts the absence rather than a bare green.
    ///
    /// The reason is a moved schedule and not a changed reading. PRs #134 to #136 (the meta
    /// range, the range ids and the split's arms, D-098 to D-100) moved every node schedule,
    /// and the clients' draws after the heal moved with them; later changes moved it again.
    /// On D-195's tree the last heal is at 3.35 s, where it was at 2.95 s, and the last record
    /// at 5.75 s. Range 5 is asked for ten writes after the heal, and the first returns
    /// 1.257 s after it. The print below says what it does today. The day a schedule move
    /// brings a range of this seed back to no write asked, this fails, and the pin is
    /// upgraded to its mechanism — the run passes, and that range answered what it was
    /// asked — which the test below builds from another run's records meanwhile.
    // D-103: a range not asked for a write after the heal is no evidence.
    #[test]
    fn seed_1969_no_longer_leaves_a_range_unasked_for_a_write_after_the_heal() {
        let report = run_on(Cluster::Node, SEED_1969, Variant::Correct);
        assert!(report.uniform(), "seed 1969 is uniformly scheduled");
        assert_eq!(report.check().err(), None, "seed 1969 passes as it runs");
        for range in report.ranges() {
            assert!(
                report.write_asked_after_heal_of(range),
                "seed 1969's range {range} was asked for no write after the heal at {:?}: the \
                 situation this seed was pinned for is back on this tree, so upgrade the pin to \
                 assert its mechanism (PROPOSED D-103)",
                report.last_heal
            );
        }
        let key_range = Cluster::Node.key_range();
        let asked = |record: &&TraceRecord| {
            record.at >= report.last_heal
                && matches!(
                    &record.event,
                    TraceEvent::ClientInvoke { op, .. }
                        if op.is_write() && key_range(op.key()) == 5
                )
        };
        let first = report.time_to_write_after_heal_of(5);
        eprintln!(
            "seed 1969: healed at {:?}, its last record at {:?}; range 5 was asked for {} writes \
             after the heal, and the first to return did so {first:?} after it",
            report.last_heal,
            report.records.last().map(|record| record.at),
            report.records.iter().filter(asked).count()
        );
        assert!(
            first.is_some(),
            "seed 1969's range 5 completed a write after the heal"
        );
    }

    /// Seed 1969's shape, built from a run of this tree, and the clause's answer to it and
    /// to the wedges beside it (D-103). No record is invented: every case is the
    /// run's own records, cut short, with some left out or with one range's answers kept.
    ///
    /// The run was seed 1969's own until PROPOSED D-127, whose answers to the chunks a node
    /// holds moved its schedule so that no range of it was asked reads before its first write
    /// after the heal any more, and seed 1972's until D-195 moved that one's schedule off the
    /// shape. Then it was seed 1973's until D-166, seed 1972's again until D-209 and D-213, and
    /// seed 1969's own until D-231. It is seed 1972's once more, the first from 1969 on that
    /// carries it ([`SHAPE_SEED`]).
    ///
    /// On 314ac8f the seed's range 5 was asked for reads and no write after the heal, and
    /// answered every read. On this tree no range of the run is left so (the pin above),
    /// but a range whose first operations after the heal were reads, before its first
    /// write, is: the run is cut just before that write and the range's answers to those
    /// reads are kept, as if the run had ended once it gave them. Then:
    ///
    /// - **the shape passes**: no write was asked, so none completing is no evidence;
    /// - with those answers left out, it **fails**: a range that heard operations after the
    ///   heal and answered none of them served nothing;
    /// - with the reads left out too, it passes: a range asked nothing is no evidence;
    /// - with that write asked and its request delivered, and nothing after it until its client
    ///   has given it up, it **fails with the original message**: a server heard the write and
    ///   no leader proposed it, which is what a range with no leader leaves behind — and the
    ///   history holds no such write, which is why the clause reads the clients' own records;
    /// - the same with the delivery left out **passes**, which is seed 4088's shape: no server
    ///   heard the write (D-222). So it does with the request dropped, but for one reason: where
    ///   no server is at its address, that server is gone ([`Report::gone_after_heal`]);
    /// - the same delivered, and cut while the client still waits, passes too: the write has no
    ///   outcome yet;
    /// - cut just after the range's leader proposed one of its writes, with nothing more until
    ///   the clients have given up, it fails with the original message: proposed, and never
    ///   applied.
    ///
    /// Each case adds one record of its own, at its end: time that has passed.
    // D-103: a range not asked for a write after the heal is no evidence; one
    // asked for anything and answering nothing still is.
    // D-222: nor is a write that no server heard, or whose client still waits.
    // PROPOSED(D-127): built on seed 1972, since D-127 moved seed 1969 off the shape.
    // D-195: built on seed 1973, since D-195 moved seed 1972 off it.
    // D-166: built on seed 1972 again, since D-166 moved seed 1973 off it and 1972 back.
    // D-221: built on seed 1969 again, since D-209 and D-213 moved seed 1972 off it.
    // D-231: built on seed 1972 again, since D-231 moved seed 1969 off it.
    #[test]
    fn a_range_not_asked_for_a_write_after_the_heal_is_no_evidence_and_one_asked_still_is() {
        let mut report = run_on(Cluster::Node, SHAPE_SEED, Variant::Correct);
        assert!(report.uniform(), "seed {SHAPE_SEED} is uniformly scheduled");
        let ran = report.records.clone();
        let heal = report.last_heal;
        let key_range = Cluster::Node.key_range();
        let answer = |client: u64, seq: u64| {
            ran.iter().position(|record| {
                matches!(
                    record.event,
                    TraceEvent::ClientReturn { client: c, seq: s, .. } if c == client && s == seq
                )
            })
        };
        // For each range, the index of its first write asked after the heal and the reads
        // asked of it before that, as (client, seq): the shape is a range with at least one
        // such read, each answered in the run. The latest such cut is taken.
        let (range, cut, reads) = report
            .ranges()
            .into_iter()
            .filter_map(|range| {
                let mut reads = Vec::new();
                for (i, record) in ran.iter().enumerate() {
                    if let TraceEvent::ClientInvoke { client, seq, op } = &record.event
                        && record.at >= heal
                        && key_range(op.key()) == range
                    {
                        if op.is_write() {
                            let answered = reads.iter().all(|&(c, s)| answer(c, s).is_some());
                            return (!reads.is_empty() && answered).then_some((range, i, reads));
                        }
                        reads.push((*client, *seq));
                    }
                }
                None
            })
            .max_by_key(|&(_, cut, _)| cut)
            .unwrap_or_else(|| {
                panic!(
                    "some range of seed {SHAPE_SEED} was asked reads after the heal, each \
                     answered, before its first write: if the schedule has moved off it, build \
                     the shape on another seed"
                )
            });
        let wedged = Some(format!(
            "seed {SHAPE_SEED}: liveness: no client write of range {range} completed after the \
             last heal at {heal:?}"
        ));
        let is_answer = |record: &TraceRecord| {
            matches!(
                record.event,
                TraceEvent::ClientReturn { client, seq, .. } if reads.contains(&(client, seq))
            )
        };
        let is_read = |record: &TraceRecord| {
            matches!(
                record.event,
                TraceEvent::ClientInvoke { client, seq, .. } if reads.contains(&(client, seq))
            )
        };
        // The messages that carried an operation's requests: the one sent right after each of
        // its `ClientSend` records.
        let requests = |of: &[(u64, u64)]| {
            let mut ids: BTreeSet<MessageId> = BTreeSet::new();
            let mut sending = false;
            for record in &ran {
                match &record.event {
                    TraceEvent::ClientSend {
                        client, invoked, ..
                    } => sending = of.contains(&(*client, *invoked)),
                    TraceEvent::MessageSent { id, .. } if std::mem::take(&mut sending) => {
                        ids.insert(*id);
                    }
                    _ => {}
                }
            }
            ids
        };
        let delivers = |record: &TraceRecord, ids: &BTreeSet<MessageId>| matches!(&record.event, TraceEvent::MessageDelivered { id, .. } if ids.contains(id));
        // Nothing happens until a client that waits for `wait` has given up what it asked for:
        // `WRITE_TIMEOUT` for a write, and `OP_TIMEOUT`, which is longer, for a read.
        let stands_still = |mut records: Vec<TraceRecord>, wait: Duration| {
            let last = records.last().expect("a run has records").at;
            let at = last + wait + Duration::from_nanos(1);
            records.push(TraceRecord {
                at,
                decided: at,
                node: None,
                event: TraceEvent::TimeAdvanced { to: at },
            });
            records
        };

        // Seed 1969's shape: asked reads and no write after the heal, every read answered.
        let mut shape = ran[..cut].to_vec();
        shape.extend(
            ran[cut..]
                .iter()
                .filter(|record| is_answer(record))
                .cloned(),
        );
        assert_eq!(
            verdict(&mut report, shape),
            None,
            "range {range}'s shape passes"
        );
        assert!(!report.write_asked_after_heal_of(range));
        assert!(!report.write_heard_after_heal_of(range));
        assert_eq!(report.time_to_write_after_heal_of(range), None);
        assert_eq!(
            report.operations_after_heal_of(range),
            (reads.len(), reads.len()),
            "range {range} answered every read it was asked after the heal"
        );

        // The same reads, each heard by a server and unanswered.
        let carried = requests(&reads);
        let mut unanswered: Vec<TraceRecord> = ran[..cut]
            .iter()
            .filter(|record| !is_answer(record))
            .cloned()
            .collect();
        unanswered.extend(
            ran[cut..]
                .iter()
                .filter(|record| delivers(record, &carried))
                .cloned(),
        );
        let unanswered = stands_still(unanswered, OP_TIMEOUT);
        assert_eq!(
            verdict(&mut report, unanswered.clone()),
            Some(format!(
                "seed {SHAPE_SEED}: liveness: range {range} completed no operation after the last \
                 heal at {heal:?}, of {} that a server heard, none of them a write",
                reads.len()
            )),
            "a range asked after the heal and answering nothing"
        );

        // Nothing asked of the range at all.
        let unasked: Vec<TraceRecord> = unanswered
            .into_iter()
            .filter(|record| !is_read(record))
            .collect();
        assert_eq!(verdict(&mut report, unasked), None, "a range asked nothing");
        assert_eq!(report.operations_after_heal_of(range), (0, 0));

        // The range's first write after the heal asked and lost on the way (D-222).
        let write = match &ran[cut].event {
            TraceEvent::ClientInvoke { client, seq, .. } => (*client, *seq),
            other => panic!("the cut is before the write's own record, not {other:?}"),
        };
        let carried = requests(&[write]);
        let mut lost = ran[..=cut].to_vec();
        lost.extend(
            ran[cut..]
                .iter()
                .filter(|record| match &record.event {
                    TraceEvent::ClientSend {
                        client, invoked, ..
                    } => (*client, *invoked) == write,
                    TraceEvent::MessageSent { id, .. } => carried.contains(id),
                    _ => false,
                })
                .cloned(),
        );
        assert_eq!(
            verdict(&mut report, stands_still(lost.clone(), WRITE_TIMEOUT)),
            None,
            "asked, and no server heard it"
        );
        assert!(report.write_asked_after_heal_of(range));
        assert!(!report.write_heard_after_heal_of(range));

        // The same write heard by a server: no evidence while its client waits for it.
        let mut heard = lost.clone();
        heard.extend(
            ran[cut..]
                .iter()
                .find(|record| delivers(record, &carried))
                .cloned(),
        );
        assert_eq!(
            verdict(&mut report, heard.clone()),
            None,
            "heard, and its client still waits"
        );
        assert!(!report.write_heard_after_heal_of(range));

        // Its client has given it up, and nothing was proposed of it.
        assert_eq!(
            verdict(&mut report, stands_still(heard, WRITE_TIMEOUT)),
            wedged,
            "heard, never proposed"
        );
        assert!(report.write_heard_after_heal_of(range));

        let writes_in_the_history = |report: &Report| {
            report
                .history
                .ops
                .iter()
                .filter(|op| op.op.is_write() && op.call >= heal && key_range(op.op.key()) == range)
                .count()
        };
        assert_eq!(
            writes_in_the_history(&report),
            0,
            "the history leaves out the write no leader proposed, which is why the clause \
             reads the clients' own records"
        );

        // The same write dropped, for each reason there is. Only one is the servers' doing: that
        // no server is at the address.
        let sent = lost.last().expect("the write was sent").clone();
        let TraceEvent::MessageSent { id, from, to, .. } = sent.event else {
            panic!("the last record of the write is its message, not {sent:?}");
        };
        let gone = format!(
            "seed {SHAPE_SEED}: server {} is gone: at {:?}, after the last heal at {heal:?}, a message \
             found no socket at its address, and this scenario stops no server",
            server_of(to).expect("the write went to a server"),
            sent.at
        );
        for (reason, expected) in [
            (DropReason::Unreachable, Some(gone)),
            (DropReason::Injected, None),
            (DropReason::Partitioned, None),
            (DropReason::Oversized, None),
            (DropReason::QueueFull, None),
        ] {
            let mut dropped = lost.clone();
            let event = TraceEvent::MessageDropped {
                id,
                from,
                to,
                reason,
            };
            dropped.push(TraceRecord { event, ..sent });
            assert_eq!(
                verdict(&mut report, stands_still(dropped, WRITE_TIMEOUT)),
                expected,
                "asked, and dropped as {reason:?}"
            );
        }

        // A write of the range asked after the heal and proposed by its leader, cut before
        // it applied: the range's first proposal of a client write after the heal. A
        // proposal names the send's number, which the send maps to its operation's.
        let mut writes: BTreeSet<(u64, u64)> = BTreeSet::new();
        let mut sends: BTreeMap<(u64, u64), u64> = BTreeMap::new();
        let proposed = ran
            .iter()
            .enumerate()
            .find_map(|(i, record)| match &record.event {
                TraceEvent::ClientInvoke { client, seq, op }
                    if record.at >= heal && op.is_write() && key_range(op.key()) == range =>
                {
                    writes.insert((*client, *seq));
                    None
                }
                TraceEvent::ClientSend {
                    client,
                    seq,
                    invoked,
                    ..
                } => {
                    sends.insert((*client, *seq), *invoked);
                    None
                }
                TraceEvent::RaftProposed {
                    range: of,
                    client,
                    seq,
                    ..
                } if *of == range => {
                    let invoked = sends.get(&(*client, *seq)).copied().unwrap_or(*seq);
                    writes.contains(&(*client, invoked)).then_some(i)
                }
                _ => None,
            })
            .expect("the range's leader proposed a write of it after the heal");
        assert_eq!(
            verdict(
                &mut report,
                stands_still(ran[..=proposed].to_vec(), WRITE_TIMEOUT)
            ),
            wedged,
            "asked, proposed, never applied"
        );
        assert!(
            writes_in_the_history(&report) > 0,
            "the proposed write is in the history, pending"
        );
    }

    /// A server that a message does not find after the last heal fails the run, on both clusters
    /// and whether the run is uniform or not: the clause asks what happened, and not how long it
    /// took. Nothing else sees one server of three go, since the other two answer every range.
    ///
    /// The same drop passes where it is no server's doing: at the address of a client or the
    /// operator, whose socket is closed by then, for another reason, or before the last heal, as
    /// at a server's start.
    // D-222: this scenario stops no server.
    #[test]
    fn a_server_that_is_gone_after_the_last_heal_fails_the_run_and_no_other_drop_does() {
        for (cluster, uniform) in [
            (Cluster::OneGroup, true),
            (Cluster::OneGroup, false),
            (Cluster::Node, true),
            (Cluster::Node, false),
        ] {
            let mut report = (0..16)
                .map(|seed| run_on(cluster, seed, Variants::correct()))
                .find(|report| report.uniform() == uniform)
                .expect("the first seeds have runs of both kinds");
            assert_eq!(report.check(), Ok(()), "{cluster:?}, as it ran");
            assert_eq!(report.gone_after_heal(), None);
            let (seed, heal) = (report.seed, report.last_heal);
            let ran = report.records.clone();
            let sent = ran
                .iter()
                .find(|record| matches!(record.event, TraceEvent::MessageSent { .. }))
                .expect("a run sends messages");
            let TraceEvent::MessageSent { id, from, .. } = sent.event else {
                unreachable!("found as one");
            };
            let healed = ran.partition_point(|record| record.at < heal);
            let (before, end) = (ran[healed - 1].at, ran[ran.len() - 1].at);
            let gone = |server: u64, at: Instant| {
                Some(format!(
                    "seed {seed}: server {server} is gone: at {at:?}, after the last heal at \
                     {heal:?}, a message found no socket at its address, and this scenario stops \
                     no server"
                ))
            };
            let nobody = DropReason::Unreachable;
            for (place, at, to, reason, expected) in [
                (ran.len(), end, server_addr(3), nobody, gone(3, end)),
                (healed, heal, server_addr(5), nobody, gone(5, heal)),
                (healed, before, server_addr(3), nobody, None),
                (ran.len(), end, client_addr(1), nobody, None),
                (ran.len(), end, admin_addr(1), nobody, None),
                (ran.len(), end, server_addr(3), DropReason::Injected, None),
            ] {
                let mut records = ran.clone();
                let event = TraceEvent::MessageDropped {
                    id,
                    from,
                    to,
                    reason,
                };
                let dropped = TraceRecord {
                    at,
                    decided: at,
                    event,
                    ..sent.clone()
                };
                records.insert(place, dropped);
                assert_eq!(
                    verdict(&mut report, records),
                    expected,
                    "{cluster:?}, uniform {uniform}: {reason:?} at {to} at {at:?}, healed at {heal:?}"
                );
            }
        }
    }

    /// Seed 4088, pinned by its mechanism: after the heal its clients asked range 2 for one
    /// write, the network lost the request, and the range answered what it heard. The clause
    /// called that a wedge (nightly 51762051463, the only failure of its ten thousand). In
    /// thirty thousand uniform runs, half on the tree of D-209 to D-221 and half on `main`
    /// before it, this was the only range that completed no write after the heal.
    ///
    /// The nodes run as they did when the seed was found, which is what
    /// `EntryLeavesOutAddresses` and `UnroutedAnswerDropped` keep. Since D-223 a leader asks
    /// range 0 about servers 4 and 5 before they join, so every run of this scenario is another
    /// one, and none of a hundred thousand uniform ones has such a range. Since D-230 servers 4
    /// and 5 answer a leader that they have no address of.
    // D-222: a write that no server heard is no evidence. D-223, D-230: the run as it was found.
    #[test]
    fn seed_4088_loses_the_one_write_its_range_is_asked_for_after_the_heal() {
        const RANGE: u64 = 2;
        let report = run_on_node(
            Cluster::Node,
            4088,
            Variant::Correct,
            NodeVariants::correct(),
            RangeVariants::of(&[
                RangeVariant::EntryLeavesOutAddresses,
                RangeVariant::UnroutedAnswerDropped,
            ]),
        );
        assert!(report.uniform(), "seed 4088 is uniformly scheduled");
        let key_range = Cluster::Node.key_range();
        // Each write of the range asked for after the heal, with what became of each message
        // that carried it: the one sent right after each of its `ClientSend` records.
        let mut writes: BTreeMap<(u64, u64), Vec<Option<DropReason>>> = BTreeMap::new();
        let mut sending = None;
        let mut carried: BTreeMap<MessageId, (u64, u64)> = BTreeMap::new();
        for record in &report.records {
            match &record.event {
                TraceEvent::ClientInvoke { client, seq, op }
                    if record.at >= report.last_heal
                        && op.is_write()
                        && key_range(op.key()) == RANGE =>
                {
                    writes.insert((*client, *seq), Vec::new());
                }
                TraceEvent::ClientSend {
                    client, invoked, ..
                } => {
                    let operation = (*client, *invoked);
                    sending = writes.contains_key(&operation).then_some(operation);
                }
                TraceEvent::MessageSent { id, .. } => {
                    if let Some(operation) = sending.take() {
                        carried.insert(*id, operation);
                    }
                }
                TraceEvent::MessageDelivered { id, .. } => {
                    if let Some(operation) = carried.get(id) {
                        writes.entry(*operation).or_default().push(None);
                    }
                }
                TraceEvent::MessageDropped { id, reason, .. } => {
                    if let Some(operation) = carried.get(id) {
                        writes.entry(*operation).or_default().push(Some(*reason));
                    }
                }
                _ => {}
            }
        }
        let fates: Vec<_> = writes.values().cloned().collect();
        assert_eq!(
            fates,
            [[Some(DropReason::Injected)]],
            "seed 4088's range {RANGE} is no longer asked for one write after the heal that the \
             network loses: if its schedule has moved off that, pin a seed that has it"
        );
        assert!(report.write_asked_after_heal_of(RANGE));
        assert!(!report.write_heard_after_heal_of(RANGE));
        assert_eq!(report.time_to_write_after_heal_of(RANGE), None);
        let (heard, returned) = report.operations_after_heal_of(RANGE);
        eprintln!("seed 4088: range {RANGE} answered {returned} of {heard} operations it heard");
        assert!(returned > 0, "range {RANGE} answered nothing it heard");
        assert_eq!(report.check().err(), None, "seed 4088 passes");
    }

    /// `report`'s verdict with its trace replaced by `records` and its history read from
    /// them again.
    fn verdict(report: &mut Report, records: Vec<TraceRecord>) -> Option<String> {
        report.records = records;
        report.history = History::from_trace(&report.records);
        report.check().err()
    }
}

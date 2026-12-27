//! The check-quorum re-seed scenario (RAFT.md §1 and §3, D-049): three servers, one
//! of them refused for lost state and being re-seeded by the leader, the leader's
//! other follower cut off, and the question check quorum must answer — do the
//! refused follower's rejections keep the leader in office? — asked twice on every
//! seed:
//!
//! - [`Half::Blocked`]: the leader's re-seed stream to the refused follower is
//!   blocked, by a path-MTU black hole that loses every chunk and lets the
//!   heartbeats and their rejections through (`Sim::limit_frames`). No chunk is
//!   acknowledged, so the rejections count for nothing and the leader must step down
//!   within two check-quorum windows of the cut, naming the refused follower as the
//!   answer it did not count. `Variant::RefusedCountsForQuorum`, the leader as
//!   built, keeps its office on the rejections for as long as the stream stays
//!   blocked.
//! - [`Half::Open`]: the stream runs. Its acknowledgements keep the rejections
//!   counting, so the leader keeps its office until the install completes, and then
//!   commits through the re-seeded follower. `Variant::RefusedNeverCounts`, the
//!   alternative D-049 rejected, steps down mid-re-seed, and with a re-seeded server
//!   that never votes (D-035) and the third server away nothing commits.
//!
//! In both the cut waits until the leader has committed the refused follower's fence
//! ([`TraceEvent::RaftFenced`], D-212), which takes a round trip to the third server. Before
//! that the follower is in no majority at all. [`Half::Early`] cuts the third server off as
//! soon as the leader has heard of the loss, and shows what the fence costs there: the leader
//! leaves office, and nothing commits until the cut heals. `Variant::ReseededCountsAtOnce`,
//! the leader before D-212, stays and commits, with a follower whose lost store may have
//! voted for another leader.
//!
//! The refusal is aimed rather than waited for: the victim is crashed and its
//! restart first records in its store directory that the store lost state, which is
//! the mark every refusal leaves (D-044), so its open is refused on the mark and the
//! refusal lands on every seed instead of on the few where the disk's rot hits a
//! table in use. What the scenario leaves out is said with the reason: no message is
//! dropped at random and no bit rots, since a stream that stalls on loss for a window
//! is a step-down the rule asks for and the open half is about a stream that runs;
//! every seed is scheduled uniformly, since the halves are claims about time and
//! D-016 asks time only of uniform schedules; and the disk takes no time
//! ([`Disk::Instant`]). A refused server answers nothing at all while it verifies and
//! repairs its staged stream and while it adopts the install, and on the sweep's
//! disk that silence outlasts a check-quorum window: there the leader steps down in
//! it under every counting rule, the leader as built's included, which is the
//! re-seed's own cost and not the rule's ([`Disk::Sweep`] measures it).
//! Duplicates, delays and reordering stay.
//!
//! [`node_run`] is the same scenario **sharded**, on the node of SHARD.md §4 (PROPOSED
//! D-085): one `mark_store_lost` refuses a node and every replica it holds (D-077) — the
//! four user ranges' and, since D-096, the root's and the meta range's — and
//! check quorum is then asked separately of each range's own leader about that one
//! node, the system ranges' included (D-119). It is not D-049's two halves, which cut the
//! third server off while the stream to the refused one runs or is blocked. The refused node
//! makes its replicas of ranges 0 and 1 itself, and their leaders fill them from the log. Its
//! user ranges come back through placeholders, each by a snapshot (D-225). The cut waits until
//! all of them are back, so it falls into no stream, and [`NodeReport::check`] asserts both.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::moirae::Export;
use ananke_env::sim::{RunHeader, Sim, SimConfig, TraceRecord};
use ananke_env::{DropReason, Environment, Instant, NodeId, RangeCause, TraceEvent};
use ananke_raft::apply::Command;
use ananke_raft::core::{Variant, Variants};
use ananke_raft::message::{self, Frame, Message, SnapshotStatus};
use ananke_raft::node::SINGLE_GROUP;
use ananke_raft::store::mark_store_lost;
use ananke_raft::{invariants, run as run_server};
use ananke_shard::range::RangeId;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use moirae_sched::Policy;

use crate::lin::{self, History};
use crate::raft::{
    self, CLIENTS, ClientStats, Cluster, DIR, ELECTION_MIN, SERVERS, TICK, node_config,
    node_server_config, server_of,
};
/// The **node** cluster's `snapshot_threshold` for this scenario, `1 << 30`: far above
/// what a run writes, so no leader compacts its log of itself. The victim's replicas of ranges
/// 0 and 1 are then filled from the log, as PROPOSED D-085 and PROPOSED D-087 measured them,
/// and the only streams are the ones that the placeholders of its user ranges ask for (D-225).
/// [`NodeReport::check`] asserts both.
///
/// `sim/tests/node.rs`'s raft-arms sweep runs its node at 12 and measures the streams that a
/// compaction asks for (PROPOSED D-086).
// PROPOSED(D-086): the threshold is this scenario's own, not the raft sweep's.
pub const NODE_SNAPSHOT_THRESHOLD: u64 = 1 << 30;
/// The frames the blocked link direction still carries, in bytes: a heartbeat and a
/// rejection are a few dozen, a chunk of the sweep's snapshot four kilobytes and
/// more.
pub const MTU: usize = 1024;

/// How long the leader's other follower stays cut off, and the stream blocked in the
/// blocked half: fifteen check-quorum windows, several times what a re-seed of the
/// scenario's state machine takes. In the open half it stays cut off for [`OPEN_HOLD`].
pub const HOLD: Duration = Duration::from_millis(1500);

/// How long the leader's other follower stays cut off in the open half: twenty-five
/// check-quorum windows. The leader commits once the follower has its whole log, and that can
/// take [`MOST_INSTALLS`] snapshots one after another, of about five windows each. The slowest
/// commit in sixty thousand seeds came 2.021 s after the cut (D-222).
// D-222: fifteen windows were too few for three snapshots in a row.
pub const OPEN_HOLD: Duration = Duration::from_millis(2500);

/// The most snapshots that the refused follower installs after the cut before the leader
/// commits through it.
///
/// A leader compacts its log through a snapshot that it has taken, also while it streams an
/// older one (D-043), so a follower that has installed one snapshot can need the next. The
/// first is the one under way at the cut. The second is the newest that the leader has when
/// the follower has installed the first, and it can be from before the cut. A third is taken
/// after that, so it is at the leader's commit index at the cut. A fourth would need a later
/// index, and nothing is committed until the follower has everything.
// D-222
pub const MOST_INSTALLS: usize = 3;

/// How long after the cut the leader has to have committed, for a refused follower that
/// installed one snapshot until then, two, or three. With one it is the hold of before D-222.
/// [`OPEN_HOLD`] is as long as three take, and a run that needed fewer gets no more time for
/// that. The slowest commits in sixty thousand seeds came 1.209 s, 1.594 s and 2.021 s after the
/// cut.
// D-222
pub const COMMIT_AFTER_CUT: [Duration; MOST_INSTALLS] =
    [HOLD, Duration::from_millis(1750), OPEN_HOLD];

/// How long the re-seed may go without a step, from the cut to the follower's start on its last
/// snapshot. A step is an answer to a chunk that says what no answer before it said, when the
/// leader hears it, or a start on a store that an install built. The next chunk and its answer are
/// two messages of at most 10 ms each, and on [`Disk::Instant`] nothing else takes time. A tick is
/// room. This network loses nothing: a lost chunk is sent again only after five ticks.
// D-222: a stream that stands still is seen, however many snapshots there are.
pub const STEP_AFTER: Duration = Duration::from_millis(30);

/// The same from the last step of one snapshot to the first step of the next. The leader's next
/// heartbeat comes at most two ticks later. Then there are four messages: the heartbeat, the
/// follower's refusal, the next snapshot's first chunk and its answer.
// D-222
pub const NEXT_SNAPSHOT_AFTER: Duration = Duration::from_millis(60);

/// How long a client's write that reached the leader may wait for its entry in the leader's log.
/// On [`Disk::Instant`] a leader does nothing that takes time: in sixty thousand seeds each of
/// 207,989 writes had its entry at once. The bound is a tick.
// D-222: a leader that takes no write looks like clients that send none.
pub const TAKEN_AFTER: Duration = TICK;

/// How long the leader may take to commit through the refused follower once nothing else is
/// missing: the follower has started on its last snapshot, and the leader has an entry to
/// commit. It is one check-quorum window. Three messages of at most 10 ms each do it: the
/// follower's answer, the entry, and the answer to that. Where the leader has to find the end
/// of the follower's log first, it is two more. The slowest of forty thousand seeds took 51 ms.
///
/// The entry is part of it, since nothing makes a client write in time ([`TAKEN_AFTER`] has what
/// the leader does with a write). In 2 of the first ten
/// thousand seeds, and in 110 of the 729 of them that commit on the sweep's disk, the leader had
/// none past its commit index when the follower was ready. The commit waited for one, for up to
/// 0.8 s.
// D-222
pub const COMMIT_AFTER_INSTALL: Duration = ELECTION_MIN;

/// How long the scenario waits for the leader to open its stream to the refused
/// follower before it gives the seed up as a setup failure.
pub const STREAM_WAIT: Duration = Duration::from_millis(3000);

/// How many filling puts the leader takes before the refusal, each of
/// `raft::SPREAD_VALUE_BYTES`: enough that the checkpoint streams in some thirty
/// chunks rather than one, so the stream has acknowledgements to count.
pub const FILL: u64 = 300;

/// The filling driver's number, which picks its address.
const FILL_DRIVER: u64 = 1;

/// The disk the scenario's servers run on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disk {
    /// Every filesystem operation completes at the instant it is issued: what the
    /// halves are asked on. A refused server answers nothing while it verifies and
    /// repairs the stream it has staged, nor while it adopts the install and opens
    /// the store it built, and no check-quorum rule counts a follower that answers
    /// nothing; on this disk those take no time.
    Instant,
    /// The sweep's disk, every operation taking a tenth of a millisecond to two:
    /// the verification, the repair and the adoption then take over a check-quorum
    /// window, and a leader whose majority needs the re-seeded follower steps down
    /// in that silence under every counting rule.
    Sweep,
}

/// Which half of the scenario a run is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Half {
    /// The re-seed stream to the refused follower is blocked for the hold.
    Blocked,
    /// The re-seed stream runs.
    Open,
    /// The re-seed stream runs, and the other follower is cut off before the leader has
    /// committed the refused follower's fence: one loss more than three servers stand.
    // D-212
    Early,
}

/// What one run of the scenario produced.
#[derive(Debug)]
pub struct Report {
    /// The seed.
    pub seed: u64,
    /// Which server ran.
    pub variants: Variants,
    /// Which half.
    pub half: Half,
    /// Which disk.
    pub disk: Disk,
    /// The leader that opened the stream to the refused follower, the refused
    /// follower and the leader's other follower, once the setup got that far.
    pub cast: Option<Cast>,
    /// When the other follower was cut off, and in the blocked half the stream
    /// blocked; and when the hold ended.
    pub cut: Option<(Instant, Instant)>,
    /// Each server's clock rate error, in parts per million.
    pub drifts: Vec<i64>,
    /// The trace as records.
    pub records: Vec<TraceRecord>,
    /// What the moirae export needs besides [`Report::records`]:
    /// [`Report::jsonl`] writes the trace from the two when it is asked for.
    // PROPOSED(D-052): a scenario's moirae JSONL is written when it is asked for.
    pub run: RunHeader,
    /// The clients' history.
    pub history: History,
}

/// Who plays which part.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cast {
    /// The leader that streams to the refused follower.
    pub leader: u64,
    /// The follower refused for lost state.
    pub refused: u64,
    /// The leader's other follower, cut off for the hold.
    pub other: u64,
}

/// What happened in the hold, read from the trace.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Hold {
    /// The leader's term at the cut.
    pub term: u64,
    /// The leader's commit index at the cut.
    pub commit_at_cut: u64,
    /// The leader's check-quorum step-down in the hold, by decision time, with the
    /// followers it did not count.
    pub quorum_lost: Option<(Instant, Vec<u64>)>,
    /// The refused follower's start on the store its re-seed built, in the hold.
    pub reseeded: Option<Instant>,
    /// The leader's first commit of its term past its commit index at the cut,
    /// decided after the re-seeded start, in the hold.
    pub commit_after_install: Option<Instant>,
    /// The snapshots that the refused follower installed and started on in the hold, up to that
    /// commit.
    // D-222
    pub installs: Vec<Install>,
    /// The steps of the re-seed in the hold ([`STEP_AFTER`]): each answer of the refused follower
    /// that says what none before it said, when the leader hears it, and each of `installs`.
    // D-222
    pub steps: Vec<Install>,
    /// When the leader first had an entry of its term past its commit index at the cut.
    // D-222
    pub to_commit: Option<Instant>,
    /// The clients' writes that reached the leader in the hold, by client and operation: when the
    /// first copy did, and when the leader first made an entry of it.
    // D-222
    pub writes: BTreeMap<(u64, u64), (Instant, Option<Instant>)>,
    /// Chunk acknowledgements from the refused follower delivered to the leader in
    /// the hold, the install's answer included.
    pub chunk_acks: usize,
    /// Rejections stamped incarnation 0 from the refused follower delivered to the
    /// leader in the hold.
    pub refused_rejections: usize,
    /// Frames from the leader to the refused follower lost to the frame-length limit.
    pub oversized: usize,
    /// The first commit past the leader's commit index at the cut, by any server in any term,
    /// in the hold.
    // D-212
    pub first_commit: Option<Instant>,
    /// The first such commit after the hold ended.
    // D-212
    pub first_commit_after: Option<Instant>,
}

/// One snapshot that the refused follower installed, or a step on the way there.
// D-222
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Install {
    /// When the follower started on the store that the install built, or the leader heard the
    /// answer.
    pub at: Instant,
    /// The snapshot's last index.
    pub last_index: u64,
}

/// The runs of a sweep of the open half, and how many of them committed later than [`HOLD`] after
/// the cut, which none was allowed to before D-222.
///
/// A correct leader does so in about one run of a thousand, where the follower needs more than one
/// snapshot. So one such run says nothing. A fault that makes more runs late can be one that no
/// single run shows: a leader that streams an older snapshot than it has, for one.
// D-222
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LateCommits {
    runs: u64,
    late: u64,
}

impl LateCommits {
    /// Counts one run, by its cut and what happened in its hold.
    pub fn add(&mut self, cut: Instant, hold: &Hold) {
        let commit = hold.commit_after_install;
        self.runs += 1;
        self.late += u64::from(commit.is_some_and(|at| at.duration_since(cut) > HOLD));
    }

    /// Fails if more than two runs and one in 500 were late.
    ///
    /// # Errors
    ///
    /// How many were, and how many may be.
    pub fn check(&self) -> Result<(), String> {
        let (Self { runs, late }, most) = (*self, 2 + self.runs / 500);
        if late > most {
            return Err(format!(
                "commit: {late} of {runs} runs committed later than {HOLD:?} after the cut, more than {most}"
            ));
        }
        Ok(())
    }
}

fn node(id: u64) -> NodeId {
    NodeId::new(u32::try_from(id).expect("small"))
}

/// A server's start on `cluster`: with `lost`, it first records in its store
/// directory that the store lost state, the mark a refusal leaves (D-044), so the
/// open that follows is refused.
///
/// The cluster is [`Cluster::OneGroup`] for every run of this scenario
/// ([`run_on`]), which is what keeps its draws and its pinned figures exactly
/// Phase 2's; [`Cluster::Node`] is reached only by [`node_run`], the sharded
/// scenario, which drives the same refusal at the node.
// PROPOSED(D-085): the refusal is driven at either cluster; only the probe uses the node.
fn spawn(
    sim: &Sim,
    cluster: Cluster,
    id: u64,
    variants: Variants,
    node_variants: NodeVariants,
    lost: bool,
) {
    let env = sim.env(node(id));
    let inner = env.clone();
    // The one-group task keeps the name it always had, so its runs are unmoved.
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
                        node_variants,
                        RangeVariants::correct(),
                        NODE_SNAPSHOT_THRESHOLD,
                    ),
                )
                .await;
            }
        }
    });
}

/// Runs the simulation in slices of `step` until a new record satisfies `found` or `budget`
/// passes; returns that record.
fn run_until_record(
    sim: &mut Sim,
    step: Duration,
    budget: Duration,
    found: impl Fn(&TraceRecord) -> bool,
) -> Option<TraceRecord> {
    let mut scanned = sim.trace_len();
    let mut waited = Duration::ZERO;
    while waited < budget {
        sim.run_for(step);
        waited += step;
        let records = sim.trace_from(scanned);
        scanned += records.len();
        if let Some(record) = records.into_iter().find(|r| found(r)) {
            return Some(record);
        }
    }
    None
}

/// How long the scenario gives a leader to commit the refused follower's fence. It takes a
/// round trip to the third server and that server's write.
// D-212
const FENCE_WAIT: Duration = Duration::from_millis(500);

/// What the trace says of the fences of one follower, read as the trace grows (D-212).
// D-212
struct Fences {
    follower: u64,
    scanned: usize,
    /// The groups whose replica of the follower was refused with its node (D-077).
    refused: BTreeSet<u64>,
    /// The groups whose replica of the follower is back: the re-seed rebuilt it, or an install
    /// made it (D-225).
    reseeded: BTreeSet<u64>,
    /// The groups in which a leader has told the follower that its loss is settled.
    settled: BTreeSet<u64>,
    /// The fence of each leader in office, by group and leader, with its term.
    open: BTreeMap<(u64, u64), (u64, u64)>,
    /// The leaders in office that have committed theirs.
    committed: BTreeSet<(u64, u64)>,
}

impl Fences {
    fn of(follower: u64) -> Self {
        Self {
            follower,
            scanned: 0,
            refused: BTreeSet::new(),
            reseeded: BTreeSet::new(),
            settled: BTreeSet::new(),
            open: BTreeMap::new(),
            committed: BTreeSet::new(),
        }
    }

    /// Reads what the trace holds past the last look.
    fn look(&mut self, sim: &Sim) {
        let records = sim.trace_from(self.scanned);
        self.scanned += records.len();
        for record in &records {
            match &record.event {
                TraceEvent::RaftRefused { server, .. } if *server == self.follower => {
                    *self = Self {
                        scanned: self.scanned,
                        ..Self::of(self.follower)
                    };
                }
                TraceEvent::RaftReplicaRefused { server, range } if *server == self.follower => {
                    self.refused.insert(*range);
                }
                TraceEvent::RaftReseeded { server, range } if *server == self.follower => {
                    self.reseeded.insert(*range);
                }
                TraceEvent::RaftReseedSettled { server, range, .. } if *server == self.follower => {
                    self.settled.insert(*range);
                }
                TraceEvent::RaftLeader { server, range, .. } => {
                    self.open.remove(&(*range, *server));
                    self.committed.remove(&(*range, *server));
                }
                TraceEvent::RaftFenced {
                    server,
                    range,
                    term,
                    follower,
                    index,
                } if *follower == self.follower => {
                    self.open.insert((*range, *server), (*term, *index));
                }
                TraceEvent::RaftCommit {
                    server,
                    range,
                    term,
                    index,
                } => {
                    let key = (*range, *server);
                    if self
                        .open
                        .get(&key)
                        .is_some_and(|(of, fence)| of == term && fence <= index)
                    {
                        self.committed.insert(key);
                    }
                }
                _ => {}
            }
        }
    }

    /// Whether `leader` may count the follower in `range`: it has committed the follower's
    /// fence, or an earlier leader has and said so.
    fn counts(&self, range: u64, leader: u64) -> bool {
        self.settled.contains(&range) || self.committed.contains(&(range, leader))
    }

    /// The same for a range whose replica no re-seed may have rebuilt: that one is counted as
    /// any follower's.
    fn counts_if_reseeded(&self, range: u64, leader: u64) -> bool {
        !self.reseeded.contains(&range) || self.counts(range, leader)
    }

    /// Whether the follower's replica of `range` is back since its node was refused. One that was
    /// not refused never went.
    // D-225
    fn is_back(&self, range: u64) -> bool {
        !self.refused.contains(&range) || self.reseeded.contains(&range)
    }
}

/// How long the node's ranges elect before the victim is refused.
const NODE_WARMUP: Duration = Duration::from_millis(1200);

/// How many puts of [`raft::SPREAD_VALUE_BYTES`] each the scenario drives into every
/// user range the keeper still leads once the cut is made, so that each of them has an
/// entry of the leader's term to commit past its commit index at the cut. Four is
/// enough for the claim and small enough that the hold is not a load test.
const HOLD_PUTS: u64 = 4;

/// How late in the hold an entry of a system range still obliges the keeper to commit
/// in the hold: half of it, the same seven and a half check-quorum windows on either
/// side. The clause it serves (`NodeReport::check`) is about an entry nothing in the
/// scenario drives, which could otherwise land the instant before the heal. Measured,
/// not assumed (D-119): on the correct node the last such entry lands 303 ms
/// into the hold and each commits within 30 ms of its entry, on seeds 0 to 999.
// D-119: the hold clauses ask the system ranges too.
pub const SYSTEM_ENTRY_DEADLINE: Duration = Duration::from_millis(750);

/// How long the scenario gives the refused node to get all its replicas back, its user ranges'
/// by snapshots (D-225), and the ranges the victim led to find leaders again, before it takes
/// the cast and cuts the third node off. Every range must be led by a node that is not the
/// victim when the cast is taken, and have its replica there back, or the seed is a setup
/// failure and says so.
const SETTLE: Duration = Duration::from_millis(1500);

/// The parts of the sharded scenario, which are per node and then per range.
///
/// On one group "the refused server", "the refused replica" and "the leader" are one
/// sentence each. On the node they are three: one `mark_store_lost` refuses the node
/// and every replica it holds (D-077), and check quorum is then asked separately of
/// each range's own leader about that same node.
// PROPOSED(D-085): sharded is one fault and four answers, not the scenario four times.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeCast {
    /// The node refused for lost state, whose replicas are re-seeded with it.
    pub victim: u64,
    /// The node that keeps its side of the cut: it leads at least two of the four
    /// user ranges, and for each range it leads its majority is itself and the
    /// refused node.
    pub keeper: u64,
    /// The node cut off for the hold. It leads the ranges the keeper does not.
    pub other: u64,
    /// Each range's leader when the cut is made: every range the node hosts
    /// ([`Cluster::hosted`]), the root and the meta range first. Until D-119
    /// this held the four user ranges alone, and nothing the hold asks was asked of
    /// ranges 0 and 1 (issue #143). The keeper and [`NodeReport::both_outcomes`] are
    /// still read off the user ranges, the ones the scenario drives writes into.
    // D-119: the hold clauses ask the system ranges too.
    pub leaders: BTreeMap<u64, u64>,
}

/// What one range of the node saw in the hold, read from the trace.
///
/// [`Hold`] is the one-group scenario's and is about one leader and one refused
/// follower; this is the same reading asked per range of every range's leader and
/// every refused replica of one node.
// PROPOSED(D-085): sharded is one fault and four answers, not the scenario four times.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RangeHold {
    /// The range.
    pub range: u64,
    /// Its leader at the cut.
    pub leader: u64,
    /// `RaftReplicaRefused` of the victim for this range: the fan-out of the one
    /// `mark_store_lost` (D-077), which a single-range world cannot tell from the
    /// refusal of the node itself.
    pub replica_refused: bool,
    /// `RaftReseeded` of the victim for this range.
    pub reseeded: bool,
    /// The store incarnation the victim's re-seeded replica of this range restated
    /// at its first start (`RaftRecovered`). A re-seeded replica draws one of its own
    /// from the **node's** generator (D-077, Q26), so the six ranges' are six
    /// different numbers — which is a question only a node of several ranges has.
    pub incarnation: Option<u64>,
    /// The store incarnations that replica's answers of this range actually carried
    /// to this range's leader in the hold: the leader's own evidence of it, which
    /// only a range whose leader the cut left reachable has. A placeholder's answer has no
    /// store to name, and one that was under way at the cut is not counted here.
    pub answered_incarnations: BTreeSet<u64>,
    /// The leader's term at the cut.
    pub term: u64,
    /// The leader's commit index at the cut.
    pub commit_at_cut: u64,
    /// The leader's check-quorum step-down in the hold, by decision time, with the
    /// followers it did not count.
    pub quorum_lost: Option<(Instant, Vec<u64>)>,
    /// Answers of this range the victim delivered to this range's leader in the hold
    /// that fitted: the replica its re-seed built being caught up.
    pub fitted: usize,
    /// Rejections of this range the victim delivered to this range's leader in the
    /// hold **without** the refused mark: a re-seeded replica that has since been
    /// caught up, which check quorum counts as any follower's (D-049).
    pub store_rejections: usize,
    /// Answers of this range that the victim **sent** from no store, stamped **incarnation 0**,
    /// where only a store can answer: of range 0 or 1, whose store the re-seed builds before
    /// anything is served (D-077), or of a user range after its replica had answered. This must
    /// stay 0, or the re-seed's shape moved.
    // PROPOSED(D-087): D-049's rule keyed on a refused mark the answer carries.
    // D-225: a user range's placeholder has no store.
    pub store_less_answers: usize,
    /// Answers of this range that the victim's **placeholder** sent after the refusal: stamped
    /// incarnation 0, before the replica that an install made had answered.
    // D-225
    pub placeholder_answers: usize,
    /// The ones of these that acknowledged something, or did not carry both marks: the refused
    /// one, since nothing of the log is there, and the re-seeded one, since the node lost the
    /// store that may have voted (D-212). Until the install writes the replica's own mark, the
    /// loss is told by the placeholder's answers alone. This must stay 0.
    // D-225
    pub placeholder_without_a_mark: usize,
    /// Whether the victim has yet **sent** an answer of this range from a store, since the
    /// refusal.
    // D-225
    pub answered_from_a_store: bool,
    /// `RangeCreated` of this range on the victim by an install, after the refusal.
    // D-225
    pub made_by_an_install: usize,
    /// Whether the victim's replica of this range holds something of the log, as far as the
    /// answers the victim has **sent** can tell. Send order, not delivery order: see
    /// `marked_after_filled`. A replica that the re-seed built holds nothing until it has sent an
    /// answer that fitted. One that an install made is filled from its first answer on (D-225),
    /// and before that the placeholder answers. Reset at the re-seed: before it this replica was
    /// a caught-up follower sending nothing but successes. Counted whoever the answer went to,
    /// because the re-seed is before the cut and leadership can move between the two.
    // PROPOSED(D-087): D-049's rule keyed on a refused mark the answer carries.
    pub filled: bool,
    /// Marked rejections of this range the victim **sent** once its replica was `filled`. The
    /// mark says the replica holds nothing of this log, so in send order this is **0** unless the
    /// mark is computed from something other than this range's own log. A mark read per *node*,
    /// say, from "this node was refused", is the shape a node of several ranges makes available
    /// and one group cannot: at one instant the node's replicas have caught up to different
    /// places, and a per-node mark is wrong for every one of them that is ahead.
    // PROPOSED(D-087): D-049's rule keyed on a refused mark the answer carries.
    pub marked_after_filled: usize,
    /// Its dual: rejections of this range the victim **sent** this range's leader after its
    /// replica was refused and before it was `filled`, carrying **no** mark. The re-seed leaves a
    /// replica of range 0 or 1 quarantined with an empty log, which is the whole of
    /// [`ananke_raft::Raft::refused`], and a user range has a placeholder alone. Both stay that
    /// way until something lands. So in send order every rejection in that window carries the
    /// mark, and this is **0**.
    ///
    /// `marked_after_filled` catches a mark that is set too widely; this catches one set
    /// too narrowly, and only a node of several ranges can. The sweep-wide
    /// `refused_rejections > 0` in `sim/tests/node.rs` sees only the mark's *total*
    /// disappearance: a mark computed once per node from one replica and stamped on the
    /// others leaves most of the node silently claiming to hold logs they have nothing of, and
    /// every other figure in this struct unmoved. That is the same "read per node where it is
    /// per (range, node)" defect the incarnation clause above catches for stamps, and it is why
    /// the mark needs both directions asserted.
    // PROPOSED(D-087): D-049's rule keyed on a refused mark the answer carries.
    // D-225: an install fills a replica too.
    pub unmarked_before_filled: usize,
    /// Rejections of this range the victim delivered to this range's leader in the
    /// hold **carrying the refused mark**: the answer D-049's rule is the whole of.
    /// Until PROPOSED D-087 this counted rejections stamped incarnation 0 instead,
    /// of which the node's replicas send none — the rule had no site here. They send
    /// the mark on a store of their own, and this is now non-zero.
    // PROPOSED(D-087): D-049's rule keyed on a refused mark the answer carries.
    pub refused_rejections: usize,
    /// The same answers between the refusal and the cut. The cut waits for the refused node's
    /// fences, and by then its first answers have come, which are the marked ones.
    // D-212
    pub refused_before_the_cut: usize,
    /// The leader's first commit of its term past its commit index at the cut, in
    /// the hold.
    pub commit_after_cut: Option<Instant>,
    /// Whether the leader's log held an entry of its term past its commit index at the
    /// cut by [`SYSTEM_ENTRY_DEADLINE`] into the hold: something for it to commit there.
    /// The scenario drives that on a user range and not on a system range, where only a
    /// refill or a `MetaUpdate` the run sent of its own accord gives it one.
    // D-119: the hold clauses ask the system ranges too.
    pub entry_to_commit: bool,
    /// Servers that became leader of this range in the hold, keeper's side and
    /// other's alike.
    pub elected_in_hold: BTreeSet<u64>,
    /// Vote and pre-vote requests of this range the victim answered **refused** in the
    /// hold (`RaftVote { granted: false }`): on a range whose leader the cut left on
    /// the far side, the keeper's campaign asking the one replica that could make it
    /// a majority, and the quarantine (D-035) saying no. It is the situation the
    /// "elected in the hold" clause decides, counted so a sweep can say it reached it.
    // D-119: the hold clauses ask the system ranges too.
    pub votes_refused: usize,
    /// Votes of this range the victim **granted** in the hold, pre-votes not counted:
    /// 0 on every seed of a node that keeps D-035, and the mechanism of the catch on one
    /// that does not. Read by the sweep rather than asked by [`NodeReport::check`],
    /// whose question is what the vote elected.
    // D-119: the hold clauses ask the system ranges too.
    pub votes_granted: usize,
    /// Snapshot streams opened toward the victim for this range: none for ranges 0 and 1, which
    /// are filled from the log, and one at least for a user range, which comes back in no other
    /// way (D-225).
    pub streams: usize,
}

/// What one run of the sharded scenario produced.
// PROPOSED(D-085): sharded is one fault and four answers, not the scenario four times.
#[derive(Debug)]
pub struct NodeReport {
    /// The seed.
    pub seed: u64,
    /// Which core ran.
    pub variants: Variants,
    /// Which node ran.
    pub node: NodeVariants,
    /// Who played which part, once the setup got that far.
    pub cast: Option<NodeCast>,
    /// When the third node was cut off, and when the hold ended.
    pub cut: Option<(Instant, Instant)>,
    /// How long the scenario waited between the refused node's restart and the cut, at most
    /// `SETTLE`.
    // D-225
    pub settled: Duration,
    /// The ranges whose refused replica was not back when that wait ended: none, or the seed is a
    /// setup failure.
    // D-225
    pub missing: BTreeSet<u64>,
    /// `RaftRefused` of the victim: the setup's own non-vacuity.
    pub refusals: usize,
    /// Whether the cut left ranges on both sides — the keeper's majority of itself
    /// and the refused node, and the cut-off node's leadership of the rest — so that
    /// this seed carries **both** of the scenario's outcomes at once.
    ///
    /// D-085 designed this as a per-seed guarantee, and on the node it is not one
    /// without the receive cap: which of the two survivors leads which range is
    /// leadership's business and not the scenario's, and a seed on which one of them
    /// leads all four user ranges carries one outcome. The victim is chosen to preserve
    /// the split its two neighbours already have (`node_run`), which leaves the degenerate
    /// seeds few; the share is measured and printed rather than assumed, and every range
    /// is asked its own question on every seed either way. Read over the user ranges, as
    /// D-085 measured it: the system ranges are asked the same two outcomes and do not
    /// decide this one (D-119).
    pub both_outcomes: bool,
    /// Each node's clock rate error, in parts per million.
    pub drifts: Vec<i64>,
    /// The trace as records.
    pub records: Vec<TraceRecord>,
    /// What the moirae export needs besides [`NodeReport::records`].
    pub run: RunHeader,
    /// The clients' history.
    pub history: History,
}

/// The sharded check-quorum scenario on the node of SHARD.md §4 (PROPOSED D-085):
/// three nodes, six ranges on every node — the root, the meta range (D-096)
/// and four user ranges — **one** `mark_store_lost` at the victim's restart, and check
/// quorum asked of every range's leader about the one refused node (D-119).
///
/// What "sharded" means here is D-085's reading: not the scenario run once per range,
/// but one fault and an answer per range. Four things change in kind, and none of them
/// can be said in a single-range world:
///
/// 1. **The refusal is the node's.** The one mark refuses all six replicas, and all six come
///    back quarantined, each with a store incarnation of its own drawn from the node's generator
///    (D-077). The node makes ranges 0 and 1 itself; the user ranges come back through
///    placeholders, each by a snapshot (D-225). `NodeVariant::RefuseOneRangeOnly` refuses one,
///    and this scenario catches it on every seed.
/// 2. **The leader is per range.** The ranges need not agree on a leader, so the
///    cast is a leader per range, each with its own term, its own commit index at the
///    cut and its own check-quorum window on its own clock.
/// 3. **The cut is one partition and every range answers it.** Cutting the third node
///    off is one fault on one link — on the node, one socket carrying every range's
///    frames (Q10, D-072) — and it leaves the ranges the keeper leads with a majority
///    of the keeper and the refused node, and the ranges the other leads with no
///    majority on either side.
/// 4. **Both outcomes at once, on one node, on every seed.** The keeper's ranges keep
///    their leader through the hold and commit what they are given past their commit
///    index at the cut, through the very replicas the refusal re-seeded; the other's
///    ranges lose theirs within two windows of the cut and **stay leaderless**, because
///    the re-seeded replicas are quarantined and neither vote nor campaign (D-035) and
///    the keeper alone is no majority. A single range asserts one or the other and never
///    both.
///
/// **What this is not.** It is not D-049's two halves, which cut the third server off while the
/// stream to a store-less refused server runs or is blocked. A placeholder of the refused node is
/// store-less and is fed by a stream too, but the cut waits until every replica is back.
// PROPOSED(D-085): sharded is one fault and four answers, not the scenario four times.
#[must_use]
pub fn node_run(
    seed: u64,
    variants: impl Into<Variants>,
    node_variants: NodeVariants,
) -> NodeReport {
    let cluster = Cluster::Node;
    let variants = variants.into();
    let mut rng = moirae_sched::stream(seed, "quorum-node");
    let mut config = SimConfig::new(seed);
    // D-049's network and disk, kept: the halves are claims about time, so the
    // schedule is uniform (D-016), nothing is dropped at random and nothing rots, and
    // the disk takes no time — which on the node is the stronger reading of D-049's
    // own reason, since the silence while a refused node rebuilds is now four stores'
    // worth and is shared by all four ranges at once.
    config.net.p_drop = 0.0;
    config.net.p_duplicate = 0.05;
    config.net.delay_min = Duration::from_millis(1);
    config.net.delay_max = Duration::from_millis(10);
    config.fs.p_durable = 1.0;
    config.fs.p_bitrot = 0.0;
    config.policy = Some(Policy::Uniform);
    config.run_length_hint = SimConfig::run_length_hint_for(
        u32::try_from(SERVERS + CLIENTS).expect("small"),
        Duration::from_secs(8),
    );
    let mut sim = Sim::with_panic_decoder(config, &ananke_shard::frame::studio);
    let mut drifts = Vec::new();
    for _ in 0..SERVERS {
        let magnitude = i64::try_from(rng.below(334)).expect("small");
        let drift = if rng.below(2) == 0 {
            magnitude
        } else {
            -magnitude
        };
        let skew = i64::try_from(rng.below(50_000_000)).expect("small");
        drifts.push(drift);
        sim.add_node_with_clock(skew, drift);
    }
    let clients: Vec<NodeId> = (0..CLIENTS).map(|_| sim.add_node()).collect();
    let admin = sim.add_node();
    for id in 1..=SERVERS {
        spawn(&sim, cluster, id, variants, node_variants, false);
    }
    for (i, &client) in clients.iter().enumerate() {
        let env = sim.env(client);
        let inner = env.clone();
        let stats = Arc::new(Mutex::new(ClientStats::default()));
        env.spawn(
            "client",
            raft::client_on(
                cluster,
                inner,
                i as u64 + 1,
                SERVERS,
                stats,
                RangeVariants::correct(),
            ),
        );
    }
    let mut report = NodeReport {
        seed,
        variants,
        node: node_variants,
        cast: None,
        cut: None,
        settled: Duration::ZERO,
        missing: BTreeSet::new(),
        refusals: 0,
        both_outcomes: false,
        drifts,
        records: Vec::new(),
        run: sim.run_header(),
        history: History::default(),
    };
    sim.run_for(NODE_WARMUP);
    // The victim is chosen so that the cut can carry **both** outcomes: a node whose
    // two neighbours already lead a range each, since a leader keeps the ranges it
    // leads through another node's crash and a re-seeded replica never campaigns
    // (D-035), so the split the refusal leaves is the split those two had. Which of
    // the candidates is a draw, as the one-group scenario draws its victim from the
    // leader's two followers; when no node leaves such a split — one node leading
    // all four — the draw falls back to any follower of the first range and the seed
    // carries one outcome, which `check` names rather than passes over.
    let leading_now = |sim: &Sim| -> BTreeMap<u64, usize> {
        let mut leading: BTreeMap<u64, usize> = BTreeMap::new();
        for range in cluster.ranges() {
            *leading
                .entry(raft::leader_of_range(sim, range))
                .or_default() += 1;
        }
        leading
    };
    let leading = leading_now(&sim);
    let splits: Vec<u64> = (1..=SERVERS)
        .filter(|&s| {
            (1..=SERVERS)
                .filter(|&o| o != s)
                .all(|o| leading.get(&o).copied().unwrap_or(0) > 0)
        })
        .collect();
    let candidates: Vec<u64> = if splits.is_empty() {
        let first = raft::leader_of_range(&sim, cluster.ranges()[0]);
        (1..=SERVERS).filter(|&s| s != first).collect()
    } else {
        splits
    };
    let victim =
        candidates[usize::try_from(rng.below(u64::try_from(candidates.len()).expect("small")))
            .expect("small")];
    sim.crash(node(victim));
    sim.run_for(Duration::from_millis(20));
    sim.restart(node(victim));
    spawn(&sim, cluster, victim, variants, node_variants, true);
    // The re-seed lands and the ranges the victim led elect again. A re-seeded replica
    // never campaigns (D-035), so every range is led by one of the other two or by
    // nobody; the cast is taken only once none of them names the victim.
    // D-212: and once each leader may count the refused node, because the cut would leave it
    // nobody else to commit with. A leader of `ReseededCountsAtOnce` counts it at once.
    // D-225: and once each refused replica is back. A user range's comes by a snapshot, and
    // nothing can be committed through a placeholder.
    let waits = !variants.contains(Variant::ReseededCountsAtOnce);
    let mut fences = Fences::of(victim);
    let mut settled = Duration::ZERO;
    let step = Duration::from_millis(50);
    let mut leaders: BTreeMap<u64, u64> = BTreeMap::new();
    while settled < SETTLE {
        sim.run_for(step);
        settled += step;
        // Every range the node hosts, the system ranges with the user ranges: a root
        // or meta range the victim led must have elected again too, or its hold
        // would be asked of a leader that is not there (D-119).
        // D-119: the hold clauses ask the system ranges too.
        leaders = cluster
            .hosted()
            .into_iter()
            .map(|range| (range, raft::leader_of_range(&sim, range)))
            .collect();
        if leaders.values().all(|&leader| leader != victim)
            && sim.trace().iter().any(
                |r| matches!(r.event, TraceEvent::RaftReseeded { server, .. } if server == victim),
            )
        {
            fences.look(&sim);
            report.missing = leaders
                .keys()
                .copied()
                .filter(|&range| !fences.is_back(range))
                .collect();
            if report.missing.is_empty()
                && (!waits
                    || leaders
                        .iter()
                        .all(|(&range, &leader)| fences.counts_if_reseeded(range, leader)))
            {
                break;
            }
        }
    }
    report.settled = settled;
    if leaders.values().all(|&leader| leader != victim) {
        // The keeper is the node that leads most of what is left, so the ranges it
        // leads — at least two of four on two eligible nodes — are the ones whose
        // majority the cut leaves as the keeper and the refused node. Counted over
        // the user ranges, which are the ones the hold drives a write into: the
        // system ranges are asked the hold's questions of whichever survivor leads
        // them, and do not choose it (D-119).
        // D-119: the hold clauses ask the system ranges too.
        let user_ranges = cluster.ranges();
        let mut leading: BTreeMap<u64, usize> = BTreeMap::new();
        for (range, &leader) in &leaders {
            if user_ranges.contains(range) {
                *leading.entry(leader).or_default() += 1;
            }
        }
        let keeper = (1..=SERVERS)
            .filter(|&s| s != victim)
            .max_by_key(|s| (leading.get(s).copied().unwrap_or(0), std::cmp::Reverse(*s)))
            .expect("two nodes are not the victim");
        let other = (1..=SERVERS)
            .find(|&s| s != victim && s != keeper)
            .expect("three nodes");
        report.cast = Some(NodeCast {
            victim,
            keeper,
            other,
            leaders,
        });
        let rest: Vec<NodeId> = (1..=SERVERS)
            .filter(|&s| s != other)
            .map(node)
            .chain(clients.iter().copied())
            .chain(std::iter::once(admin))
            .collect();
        let cut = sim.now();
        sim.partition(&[node(other)], &rest);
        // Each range the keeper still leads is given something of its own to commit
        // in the hold, on a key of that range, so that "the leader committed past its
        // commit index at the cut" is a claim the scenario drives rather than one it
        // waits for the clients to happen to make. The ranges the cut-off node leads
        // are given nothing: their leader is on the far side of the cut. Nor are the
        // system ranges: no client writes one (Q4), and `spread_on`'s keys are user
        // keys.
        // D-119: the hold clauses ask the system ranges too.
        let keepers_ranges: Vec<u64> = report
            .cast
            .as_ref()
            .expect("the cast is set")
            .leaders
            .iter()
            .filter(|&(range, &leader)| leader == keeper && user_ranges.contains(range))
            .map(|(&range, _)| range)
            .collect();
        for (i, range) in keepers_ranges.into_iter().enumerate() {
            let env = sim.env(admin);
            let inner = env.clone();
            let driver = u64::try_from(i).expect("small") + 1;
            env.spawn("hold", async move {
                raft::spread_on(cluster, inner, driver, keeper, range, HOLD_PUTS).await;
            });
        }
        sim.run_for(HOLD);
        report.cut = Some((cut, sim.now()));
        sim.heal();
        sim.run_for(Duration::from_millis(500));
    }
    report.records = sim.trace();
    report.refusals = report
        .records
        .iter()
        .filter(|r| matches!(r.event, TraceEvent::RaftRefused { server, .. } if server == victim))
        .count();
    // Over the user ranges, as D-085 measured it: a system range on the keeper's side
    // is asked to commit only what the run gave it (`NodeReport::check`), so it does
    // not carry the keeper's whole outcome.
    // D-119: the hold clauses ask the system ranges too.
    report.both_outcomes = report.cast.as_ref().is_some_and(|cast| {
        let sides: BTreeSet<u64> = cast
            .leaders
            .iter()
            .filter(|(range, _)| cluster.ranges().contains(range))
            .map(|(_, &leader)| leader)
            .collect();
        sides.contains(&cast.keeper) && sides.contains(&cast.other)
    });
    report.history = History::from_trace(&report.records);
    report.run = sim.run_header();
    report
}

impl NodeReport {
    /// The trace as moirae JSONL, written when it is asked for (D-052).
    ///
    /// # Panics
    ///
    /// If the trace does not export to moirae v2.
    // PROPOSED(D-052): a scenario's moirae JSONL is written when it is asked for.
    #[must_use]
    pub fn jsonl(&self) -> String {
        self.run
            .to_moirae(&self.records, &Export::new(&ananke_shard::frame::studio))
            .expect("the scenario's trace exports to moirae v2")
    }

    /// How long `local` of `server`'s clock takes in global time, at its rate.
    #[must_use]
    pub fn global(&self, server: u64, local: Duration) -> Duration {
        let ppm = self.drifts[usize::try_from(server - 1).expect("a node")];
        let nanos = i128::try_from(local.as_nanos()).expect("small") * 1_000_000
            / (1_000_000 + i128::from(ppm));
        Duration::from_nanos(u64::try_from(nanos).expect("positive"))
    }

    /// What each range saw in the hold.
    #[must_use]
    pub fn holds(&self) -> Option<BTreeMap<u64, RangeHold>> {
        let (cast, (cut, heal)) = (self.cast.as_ref()?, self.cut?);
        let victim = cast.victim;
        let in_hold = |t: Instant| cut < t && t <= heal;
        // The refusal's place in the trace, not its instant: the disk takes no time
        // here, so the re-seed's restatements share the refusal's instant exactly.
        let refusal = self
            .records
            .iter()
            .position(
                |r| matches!(r.event, TraceEvent::RaftRefused { server, .. } if server == victim),
            )
            .unwrap_or(usize::MAX);
        let mut holds: BTreeMap<u64, RangeHold> = cast
            .leaders
            .iter()
            .map(|(&range, &leader)| {
                (
                    range,
                    RangeHold {
                        range,
                        leader,
                        ..RangeHold::default()
                    },
                )
            })
            .collect();
        for r in self.records.iter().filter(|r| r.decided <= cut) {
            match &r.event {
                TraceEvent::RaftLeader {
                    server,
                    range,
                    term,
                    ..
                } => {
                    if let Some(hold) = holds.get_mut(range)
                        && *server == hold.leader
                    {
                        hold.term = *term;
                    }
                }
                TraceEvent::RaftCommit {
                    server,
                    range,
                    index,
                    ..
                } => {
                    if let Some(hold) = holds.get_mut(range)
                        && *server == hold.leader
                    {
                        hold.commit_at_cut = hold.commit_at_cut.max(*index);
                    }
                }
                _ => {}
            }
        }
        let mut payloads: BTreeMap<ananke_env::MessageId, bytes::Bytes> = BTreeMap::new();
        for (i, r) in self.records.iter().enumerate() {
            match &r.event {
                TraceEvent::RaftReplicaRefused { server, range } if *server == victim => {
                    if let Some(hold) = holds.get_mut(range) {
                        hold.replica_refused = true;
                    }
                }
                TraceEvent::RaftReseeded { server, range } if *server == victim => {
                    if let Some(hold) = holds.get_mut(range) {
                        hold.reseeded = true;
                        // The window the mark describes opens here: the re-seed put an
                        // empty store in place of the one this replica lost, so whatever
                        // it had sent before is not evidence that it holds anything now.
                        // PROPOSED(D-087): D-049's rule keyed on a refused mark the
                        // answer carries.
                        hold.filled = false;
                    }
                }
                // D-225: an install made the victim's replica of a user range.
                TraceEvent::RangeCreated {
                    range,
                    cause: RangeCause::Snapshot,
                    ..
                } if i > refusal && r.node.is_some_and(|n| u64::from(n.get()) == victim) => {
                    if let Some(hold) = holds.get_mut(range) {
                        hold.made_by_an_install += 1;
                    }
                }
                // The re-seeded replica's own restatement of the store it built, which
                // every range has whether or not its leader is reachable across the cut.
                TraceEvent::RaftRecovered {
                    server,
                    range,
                    incarnation,
                    ..
                } if *server == victim && i > refusal => {
                    if let Some(hold) = holds.get_mut(range) {
                        hold.incarnation = Some(*incarnation);
                    }
                }
                TraceEvent::RaftSnapshotStreams { range, to, .. } if *to == victim => {
                    if let Some(hold) = holds.get_mut(range) {
                        hold.streams += 1;
                    }
                }
                TraceEvent::RaftLeader {
                    server,
                    range,
                    term,
                    ..
                } if in_hold(r.decided) => {
                    if let Some(hold) = holds.get_mut(range) {
                        hold.elected_in_hold.insert(*server);
                        let _ = term;
                    }
                }
                // D-119: the hold clauses ask the system ranges too.
                TraceEvent::RaftVote {
                    server,
                    range,
                    granted,
                    pre,
                    ..
                } if *server == victim && in_hold(r.decided) => {
                    if let Some(hold) = holds.get_mut(range) {
                        if !*granted {
                            hold.votes_refused += 1;
                        } else if !*pre {
                            hold.votes_granted += 1;
                        }
                    }
                }
                TraceEvent::RaftAppend {
                    server,
                    range,
                    index,
                    entry_term,
                    ..
                } if r.decided <= cut + SYSTEM_ENTRY_DEADLINE => {
                    if let Some(hold) = holds.get_mut(range)
                        && *server == hold.leader
                        && *entry_term == hold.term
                        && *index > hold.commit_at_cut
                    {
                        hold.entry_to_commit = true;
                    }
                }
                TraceEvent::RaftQuorumLost {
                    server,
                    range,
                    term,
                    uncounted,
                } if in_hold(r.decided) => {
                    if let Some(hold) = holds.get_mut(range)
                        && *server == hold.leader
                        && *term == hold.term
                        && hold.quorum_lost.is_none()
                    {
                        hold.quorum_lost = Some((r.decided, uncounted.clone()));
                    }
                }
                TraceEvent::RaftCommit {
                    server,
                    range,
                    term,
                    index,
                    ..
                } if in_hold(r.decided) => {
                    if let Some(hold) = holds.get_mut(range)
                        && *server == hold.leader
                        && *term == hold.term
                        && *index > hold.commit_at_cut
                        && hold.commit_after_cut.is_none()
                    {
                        hold.commit_after_cut = Some(r.decided);
                    }
                }
                TraceEvent::MessageSent {
                    id, to, payload, ..
                } => {
                    payloads.insert(*id, payload.bytes().clone());
                    // The mark, read in **send** order, in both directions. The counters
                    // below are read at delivery, which is where check quorum sees them,
                    // but different delays reorder messages (`SimConfig::max_delay`), so
                    // a mark delivered after a success need not have been sent after
                    // one. The mark is a claim about the answerer's own log at the
                    // moment it answers, and in send order it is monotone per range:
                    // once something lands in a replica the mark can never come back,
                    // and until something lands every rejection carries it.
                    //
                    // Read from the refusal on, not from the cut: the re-seed is before
                    // the cut, and a replica that caught up between the two would make
                    // `filled` start false inside the hold and hide both counters.
                    // PROPOSED(D-087): D-049's rule keyed on a refused mark the answer
                    // carries.
                    if i <= refusal {
                        continue;
                    }
                    let Ok(decoded) = ananke_shard::frame::decode(payload.bytes()) else {
                        continue;
                    };
                    for tagged in decoded.messages {
                        let Some(hold) = holds.get_mut(&tagged.range.get()) else {
                            continue;
                        };
                        if tagged.frame.from.0 != victim {
                            continue;
                        }
                        let to_leader = server_of(*to) == Some(hold.leader);
                        let Message::AppendEntriesResponse {
                            success,
                            incarnation,
                            refused,
                            reseeded,
                            ..
                        } = tagged.frame.message
                        else {
                            continue;
                        };
                        // Whoever it went to: the question is what this replica
                        // holds, and holding is not addressed to anyone.
                        //
                        // D-225: whose answer it is stands on it. A placeholder has no store
                        // and stamps incarnation 0; the replica that an install made stamps its
                        // own, and holds the snapshot from its first answer on.
                        if incarnation != 0 {
                            hold.answered_from_a_store = true;
                            hold.filled |= hold.made_by_an_install > 0;
                        } else if RangeId(hold.range).is_system() || hold.answered_from_a_store {
                            hold.store_less_answers += 1;
                        } else {
                            // A leader of `ReseededCountsAtOnce` is told of no loss.
                            let told =
                                reseeded || self.variants.contains(Variant::ReseededCountsAtOnce);
                            hold.placeholder_answers += 1;
                            hold.placeholder_without_a_mark +=
                                usize::from(success || !refused || !told);
                        }
                        if success {
                            hold.filled = true;
                        } else if to_leader && refused {
                            hold.marked_after_filled += usize::from(hold.filled);
                        } else if to_leader {
                            hold.unmarked_before_filled +=
                                usize::from(hold.replica_refused && !hold.filled);
                        }
                    }
                }
                // D-212
                TraceEvent::MessageDelivered { id, to, .. } if i > refusal && r.at <= cut => {
                    let messages = payloads
                        .get(id)
                        .and_then(|bytes| ananke_shard::frame::decode(bytes).ok())
                        .map_or(Vec::new(), |decoded| decoded.messages);
                    for tagged in messages {
                        if let Some(hold) = holds.get_mut(&tagged.range.get())
                            && tagged.frame.from.0 == victim
                            && server_of(*to) == Some(hold.leader)
                            && matches!(
                                tagged.frame.message,
                                Message::AppendEntriesResponse { refused: true, .. }
                            )
                        {
                            hold.refused_before_the_cut += 1;
                        }
                    }
                }
                TraceEvent::MessageDelivered { id, to, .. } if in_hold(r.at) => {
                    let Some(bytes) = payloads.get(id) else {
                        continue;
                    };
                    let Ok(decoded) = ananke_shard::frame::decode(bytes) else {
                        continue;
                    };
                    for tagged in decoded.messages {
                        let Some(hold) = holds.get_mut(&tagged.range.get()) else {
                            continue;
                        };
                        if tagged.frame.from.0 != victim || server_of(*to) != Some(hold.leader) {
                            continue;
                        }
                        // The mark and the incarnation are read separately, which
                        // is the point of PROPOSED D-087: on the node a refused
                        // replica's rejection carries **both** — the mark, because
                        // it holds nothing of the log, and a store incarnation of
                        // its own, because the re-seed built it a store. Under the
                        // old key those were one field, and this reading could not
                        // exist.
                        //
                        // So the stamp is read *beside* the mark and not instead of it. A
                        // placeholder's answer that was under way at the cut has the mark and
                        // no incarnation (D-225); what it may say is judged where it is sent.
                        // PROPOSED(D-087): D-049's rule keyed on a refused mark the
                        // answer carries.
                        match tagged.frame.message {
                            Message::AppendEntriesResponse {
                                success: true,
                                incarnation,
                                ..
                            } => {
                                hold.fitted += 1;
                                hold.answered_incarnations.insert(incarnation);
                            }
                            Message::AppendEntriesResponse {
                                success: false,
                                incarnation,
                                refused: true,
                                ..
                            } => {
                                hold.refused_rejections += 1;
                                if incarnation != 0 {
                                    hold.answered_incarnations.insert(incarnation);
                                }
                            }
                            Message::AppendEntriesResponse {
                                success: false,
                                incarnation,
                                refused: false,
                                ..
                            } => {
                                hold.store_rejections += 1;
                                hold.answered_incarnations.insert(incarnation);
                            }
                            _ => {}
                        }
                    }
                }
                _ => {}
            }
        }
        Some(holds)
    }

    /// What the sharded scenario must satisfy, or the first violation.
    ///
    /// Asked per seed, and inside it per range, in this order:
    ///
    /// 1. **The setup.** The one `mark_store_lost` refused the node — an absence read
    ///    off a run that refused nothing is no evidence at all — and before the cut every range
    ///    found a leader that is not the victim, and every refused replica was back.
    /// 2. **The safety checks** of §8 keyed by range, commit by majority, the range
    ///    layer's checks — 7, 9, 10, 16, 17 and 18, folded over the whole trace as every
    ///    other node scenario folds them (issue #140) — and linearizability over the
    ///    trace.
    /// 3. **The fan-out (D-077), and the way back (D-225).** Every one of the node's six
    ///    replicas — the four user ranges' and the root's and the meta range's (D-096) — was
    ///    refused with it and came back quarantined, each stamping its answers with a store
    ///    incarnation of its own, the six of them six different numbers. The root's and the meta
    ///    range's were rebuilt by the re-seed and filled from the log, with no stream and no
    ///    answer from no store. Each user range's was made once, by the install of a stream. Until
    ///    then a placeholder answered for it, acknowledged nothing, and said in every answer that
    ///    nothing of the log is there and that the node lost a store.
    /// 4. **Check quorum, per range, of every range the node hosts.** A range the
    ///    keeper leads keeps its leader through the hold, on answers of the replica the
    ///    refusal re-seeded, and a user range it leads commits an entry of its term past
    ///    its commit index at the cut — on a majority of the keeper and that replica. A
    ///    range the cut-off node leads loses its leader within two windows and three
    ///    ticks of the cut, and **stays leaderless for the hold**, because a re-seeded
    ///    replica neither votes nor campaigns (D-035) and the keeper alone is no
    ///    majority. A range that reaches neither fails, naming the range: the scenario
    ///    must not pass by not asking.
    ///
    ///    The root and the meta range are asked every one of these (D-119,
    ///    issue #143). Until then the hold asked the user ranges alone, and a re-seeded
    ///    root replica that voted passed ten thousand seeds. The commit is asked of them
    ///    where they have something to commit: the scenario writes nothing there, since
    ///    no client writes a system range (Q4) and the hold's puts are user keys, so an
    ///    entry of the keeper's term past its commit index at the cut is there only when
    ///    the run's own refill or `MetaUpdate`, or the keeper's no-op, put it there. One
    ///    there by [`SYSTEM_ENTRY_DEADLINE`] into the hold must commit in the hold, on the
    ///    same majority; a system range with none is asked nothing about its commit.
    /// 5. **The mark tracks each range's own log, not the node's refusal** (PROPOSED
    ///    D-087), in **both** directions, which is the pair of clauses a single-range
    ///    world cannot state. No marked rejection of a range was *sent* once that range's
    ///    replica held something of the log — a mark set too widely; and no *unmarked*
    ///    rejection of a range was sent after its replica was refused and before anything had
    ///    landed in it — a mark set too narrowly, which is what a mark read once per node from
    ///    one replica and stamped on the others looks like. An answer that fitted shows that
    ///    something landed, and so does any answer of a replica that an install made (D-225).
    ///    Send order for both,
    ///    not delivery: different delays reorder messages, and 32 of the node's 282
    ///    marked rejections at a thousand seeds arrive after a success that was sent
    ///    later. Both read from the refusal on rather than from the cut, because the
    ///    re-seed is before the cut.
    /// 6. **Whose streams there are.** No leader compacts of itself under this scenario's
    ///    [`NODE_SNAPSHOT_THRESHOLD`], so the only replicas that an install makes are the
    ///    refused node's user ranges', after its refusal. D-049's rule has a site here since
    ///    PROPOSED D-087 keyed it on a refused mark that the answer carries: the victim's
    ///    replicas and placeholders send it, which `sim/tests/node.rs` asserts over the sweep.
    // PROPOSED(D-087): D-049's rule keyed on a refused mark the answer carries.
    // D-225: the user ranges come back by streams.
    ///
    /// # Errors
    ///
    /// A message naming the seed, the range and the violation.
    #[expect(
        clippy::too_many_lines,
        reason = "the verdict is six ranges' worth of one scenario, and splitting it \
                  would hide the order the clauses are asked in"
    )]
    pub fn check(&self) -> Result<(), String> {
        let seed = self.seed;
        let fail = |what: String| Err(format!("seed {seed}: {what}"));
        if self.refusals != 1 {
            return fail(format!(
                "setup: the victim's restart on a store marked lost traced {} whole-node \
                 refusals, not the one this scenario is about, so nothing below is evidence",
                self.refusals
            ));
        }
        let Some(cast) = self.cast.as_ref() else {
            return fail(format!(
                "setup: some range was still led by the refused node {SETTLE:?} after its \
                 restart, so the cut had no keeper to leave a majority with"
            ));
        };
        if !self.missing.is_empty() {
            return fail(format!(
                "setup: the refused node's replicas of {:?} were not back {SETTLE:?} after its \
                 restart, so the cut came while their streams ran, which is another question",
                self.missing
            ));
        }
        crate::raft_checks(&self.records, SERVERS, self.variants)
            .map_err(|v| format!("seed {seed}: {v}"))?;
        // SHARD.md §8's checks 7, 9, 10, 16, 17 and 18, which D-098 said every node
        // scenario folds and this one never did (issue #140; D-104's note on D-098).
        // After `ananke-raft`'s checks and before the history, where `raft::Report::check`
        // asks them, so a run both fail reads the same on both scenarios. Measured before
        // it was asserted: the correct node green on 10 000 of 10 000 seeds, no fold of the
        // seven in violation on any of seeds 0 to 999 under the correct node or
        // `RefuseOneRangeOnly`, and that variant's attribution D-101's 3 338 / 6 661 / 1 at
        // ten thousand, to the seed (D-106). Since PROPOSED D-136 check 20 forgets
        // at a refusal what the node held, and its fold is in violation under that variant
        // on 987 of seeds 0 to 999, naming the unrefused replicas' grants. It is this
        // verdict on 332 of them, ahead of the fan-out clause below; the other 655 are
        // state machine safety on the meta range, asked before it. The correct node is
        // green as before (`sim/tests/node.rs`).
        // D-106: the sharded quorum scenario folds the range layer's checks.
        // PROPOSED(D-136)
        ananke_shard::invariants::all(&self.records).map_err(|v| format!("seed {seed}: {v}"))?;
        lin::check(&self.history).map_err(|v| format!("seed {seed}: {v}"))?;
        let holds = self.holds().expect("a cast has holds");
        let (cut, _) = self.cut.expect("a cast has a cut");
        let NodeCast {
            victim,
            keeper,
            other,
            ..
        } = *cast;
        // D-225: the refused node's user ranges come back through placeholders, so each is created
        // there by an install once the node has refused. No other replica is.
        let lost = self.records.iter().position(
            |r| matches!(&r.event, TraceEvent::RaftRefused { server, .. } if *server == victim),
        );
        if let Some((_, record)) = self.records.iter().enumerate().find(|(at, r)| {
            let TraceEvent::RangeCreated { range, cause, .. } = &r.event else {
                return false;
            };
            let on_victim = r.node.is_some_and(|node| u64::from(node.get()) == victim);
            let comes_back =
                on_victim && lost.is_some_and(|lost| lost < *at) && !RangeId(*range).is_system();
            *cause == RangeCause::Snapshot && !comes_back
        }) {
            return fail(format!(
                "a replica was created by a snapshot install ({:?}), where only the refused \
                 node's user ranges are, after its refusal (D-225): this scenario's \
                 `snapshot_threshold` of {NODE_SNAPSHOT_THRESHOLD} keeps every leader from \
                 compacting, so no other replica needs a stream. If the threshold has been \
                 lowered, re-measure D-085's and D-087's figures with it",
                record.event
            ));
        }
        // The fan-out, and the six incarnations that are the sharded reading of it,
        // the system ranges' with the user ranges' (D-119).
        let mut incarnations: BTreeMap<u64, u64> = BTreeMap::new();
        for hold in holds.values() {
            let range = hold.range;
            // PROPOSED(D-136): the fan-out clause, which `fan_out` asks on its own.
            fan_out_of(seed, victim, hold)?;
            if !hold.reseeded {
                return fail(format!(
                    "range {range}: node {victim}'s replica of it was refused and never re-seeded"
                ));
            }
            // D-225: ranges 0 and 1 are the re-seed's and the log's, a user range is a stream's.
            if RangeId(range).is_system() && hold.streams > 0 {
                return fail(format!(
                    "range {range}: {} snapshot streams were opened toward refused node {victim}, \
                     whose re-seed made this range and whose leader fills it from the log, since \
                     this scenario's `snapshot_threshold` of {NODE_SNAPSHOT_THRESHOLD} keeps \
                     every leader from compacting of itself. If the threshold has been lowered, \
                     re-measure D-085's and D-087's figures with it",
                    hold.streams
                ));
            }
            if !RangeId(range).is_system() && (hold.streams == 0 || hold.made_by_an_install != 1) {
                return fail(format!(
                    "range {range}: refused node {victim} got it back by {} installs of a new \
                     replica and {} streams, where a user range comes back through a placeholder, \
                     by one install, and never from configuration or by its log (D-225)",
                    hold.made_by_an_install, hold.streams
                ));
            }
            if hold.store_less_answers > 0 {
                return fail(format!(
                    "range {range}: node {victim} sent {} answers from **no store**, stamped \
                     incarnation 0, where only a store can answer. The re-seed builds the stores \
                     of ranges 0 and 1 before the node serves (D-077), and a user range has a \
                     placeholder only until its replica is made (D-225)",
                    hold.store_less_answers
                ));
            }
            if hold.placeholder_without_a_mark > 0 {
                return fail(format!(
                    "range {range}: {} of the {} answers of node {victim}'s placeholder \
                     acknowledged something, or did not say both that nothing of the log is there \
                     and that the node lost a store. Until an install makes the replica and its \
                     mark, those answers are all that a leader hears of the loss (D-212, D-225)",
                    hold.placeholder_without_a_mark, hold.placeholder_answers
                ));
            }
            if hold.marked_after_filled > 0 {
                return fail(format!(
                    "range {range}: node {victim} sent leader {} {} rejections carrying the \
                     refused mark **after** its replica held something of this range's log, as an \
                     answer that fitted or the install that made it shows. The mark says that it \
                     holds nothing, so the mark is being computed from something other than this \
                     range's own log — from the node's refusal, most likely, which is right for \
                     the replicas still behind and wrong for every one that has caught up. One \
                     group cannot be wrong about this: it has one replica, so per node and per \
                     replica are the same predicate",
                    hold.leader, hold.marked_after_filled
                ));
            }
            if hold.unmarked_before_filled > 0 {
                return fail(format!(
                    "range {range}: node {victim} sent leader {} {} rejections of this range \
                     carrying **no** refused mark, after its replica was refused and before \
                     anything of this range had landed there. In that window a replica of range 0 \
                     or 1 is quarantined on a store the re-seed built with nothing of this log in \
                     it, which is exactly `Raft::refused`, and a user range has a placeholder, so \
                     every rejection in it carries the mark. One missing means the mark is being \
                     computed from something other than this range's own state — read once per \
                     **node** and stamped on every range, most likely, which is right for \
                     whichever replica it was read from and wrong for the others. The sweep-wide \
                     `refused_rejections > 0` cannot see that: most of the marks can go without \
                     it reaching zero. One group cannot see it at all, having one replica",
                    hold.leader, hold.unmarked_before_filled
                ));
            }
            // Until PROPOSED D-087 two clauses stood here asserting the *absence*
            // of D-049's rule on the node: no rejection stamped incarnation 0, and
            // no step-down naming anyone `uncounted`. Both were true, and both were
            // true of a rule that had no site here rather than of a node that
            // satisfied it. The mark gives it one, so the absence is gone and what
            // replaces it is the per-range reading below: a keeper that kept its
            // office must have been answered by something other than a refused
            // rejection, and a cut-off leader must have been answered at all.
            // PROPOSED(D-087): D-049's rule keyed on a refused mark the answer carries.
            let Some(incarnation) = hold.incarnation else {
                return fail(format!(
                    "range {range}: node {victim}'s re-seeded replica of it restated no store \
                     incarnation of its own, where every replica that comes back draws one from \
                     the node's generator (D-077)"
                ));
            };
            if let Some(twin) = incarnations.insert(incarnation, range) {
                return fail(format!(
                    "ranges {twin} and {range}: node {victim}'s re-seeded replicas of them carry \
                     the same store incarnation {incarnation}, where each draws its own from the \
                     node's generator (D-077, Q26). One number for several replicas is a mark \
                     read per node where it is per (range, node)"
                ));
            }
        }
        // Check quorum, per range, of every range's leader about the one refused node:
        // the root's and the meta range's with the user ranges' (D-119).
        let mut kept = 0usize;
        let mut lost = 0usize;
        for hold in holds.values() {
            let range = hold.range;
            if hold.leader == keeper {
                kept += 1;
                if let Some((at, _)) = hold.quorum_lost {
                    return fail(format!(
                        "range {range}: keeper {keeper} stepped down {:?} after the cut at \
                         {cut:?}, with its majority of itself and the node its refusal re-seeded \
                         ({} answers of this range fitted, {} rejections carried its store)",
                        at.duration_since(cut),
                        hold.fitted,
                        hold.store_rejections
                    ));
                }
                if hold.fitted + hold.store_rejections == 0 {
                    return fail(format!(
                        "range {range}: keeper {keeper} kept its office through the hold with no \
                         answer of this range from the node its refusal re-seeded other than {} \
                         refused rejections, which D-049's rule does not count without re-seed \
                         progress and of which this node has none. The office it kept was kept on \
                         nothing this scenario is about",
                        hold.refused_rejections
                    ));
                }
                let mine = hold.incarnation.expect("every range restated one");
                if hold.answered_incarnations != BTreeSet::from([mine]) {
                    return fail(format!(
                        "range {range}: the answers node {victim} delivered to keeper {keeper} \
                         for it carry {:?}, where its re-seeded replica of this range carries \
                         store incarnation {mine} and no other. An answer counted per \
                         node rather than per (range, follower) would carry every range's",
                        hold.answered_incarnations
                    ));
                }
                // Asked of every user range, which the hold drives a write into, and of
                // a system range the run itself gave an entry to commit: nothing in this
                // scenario writes one (Q4).
                // D-119: the hold clauses ask the system ranges too.
                let owed = !RangeId(range).is_system() || hold.entry_to_commit;
                if owed && hold.commit_after_cut.is_none() {
                    return fail(format!(
                        "range {range}: keeper {keeper} of term {} committed nothing past index {} \
                         in the hold, through the replica its refusal re-seeded ({} answers \
                         fitted)",
                        hold.term, hold.commit_at_cut, hold.fitted
                    ));
                }
            } else if hold.leader == other {
                lost += 1;
                let bound = self.global(other, ELECTION_MIN * 2 + TICK * 3);
                match hold.quorum_lost {
                    None => {
                        return fail(format!(
                            "range {range}: cut-off leader {other} of term {} kept its office \
                             through the {HOLD:?} after the cut at {cut:?}",
                            hold.term
                        ));
                    }
                    Some((at, _)) if at.duration_since(cut) > bound => {
                        return fail(format!(
                            "range {range}: cut-off leader {other} stepped down {:?} after the cut \
                             at {cut:?}, past two windows and three ticks, {bound:?}",
                            at.duration_since(cut)
                        ));
                    }
                    Some(_) => {}
                }
                if hold.fitted + hold.store_rejections + hold.refused_rejections > 0 {
                    return fail(format!(
                        "range {range}: node {victim}'s replica of it delivered {} answers of \
                         this range to leader {other} in the hold, where the cut put that leader \
                         on the far side of it. An answer counted per node rather than per range \
                         would show exactly this",
                        hold.fitted + hold.store_rejections + hold.refused_rejections
                    ));
                }
                if !hold.elected_in_hold.is_empty() {
                    return fail(format!(
                        "range {range}: {:?} became leader of it in the hold, where the keeper \
                         {keeper} alone is no majority and node {victim}'s re-seeded replica \
                         neither votes nor campaigns (D-035)",
                        hold.elected_in_hold
                    ));
                }
            } else {
                return fail(format!(
                    "range {range}: it was led by {} at the cut, which is neither the keeper \
                     {keeper} nor the cut-off node {other}, so the scenario asks it nothing",
                    hold.leader
                ));
            }
        }
        if kept + lost != holds.len() {
            return fail(format!(
                "{kept} ranges on the keeper {keeper}'s majority and {lost} on the cut-off node \
                 {other}, of {} the node holds: some range was asked nothing",
                holds.len()
            ));
        }
        // D-212: last, so a run that breaks another check names that one.
        invariants::no_vote_after_a_loss(crate::traced(&self.records)).or_else(fail)
    }

    /// The fan-out clause of [`check`](Self::check), the first question its clause 3 asks
    /// of each range — was the node's replica of it refused with the node? — asked on its
    /// own. `check` asks the ranges' invariants and the range layer's checks before it, so
    /// its verdict names this clause only on a seed where none of those is in violation;
    /// asked here, the clause answers whatever is asked before it. `sim/tests/node.rs` asks
    /// it so that `RefuseOneRangeOnly`'s fan-out falling short is asserted at every tier
    /// (the review of PROPOSED D-136, N1). A run with no cast, which `check` fails as
    /// setup, gives this clause nothing to ask.
    ///
    /// # Errors
    ///
    /// The clause's message, naming the seed and the first range whose replica the
    /// node's refusal left unrefused.
    // PROPOSED(D-136)
    pub fn fan_out(&self) -> Result<(), String> {
        let (Some(cast), Some(holds)) = (self.cast.as_ref(), self.holds()) else {
            return Ok(());
        };
        holds
            .values()
            .try_for_each(|hold| fan_out_of(self.seed, cast.victim, hold))
    }
}

/// The fan-out clause of one range (D-077): the one `mark_store_lost` at `victim`'s restart
/// refused the node, so it refused the node's replica of this range too. One function, so
/// that [`NodeReport::check`] in its place and [`NodeReport::fan_out`] on its own ask the
/// same clause.
// PROPOSED(D-136)
fn fan_out_of(seed: u64, victim: u64, hold: &RangeHold) -> Result<(), String> {
    if hold.replica_refused {
        return Ok(());
    }
    let range = hold.range;
    Err(format!(
        "seed {seed}: range {range}: the one `mark_store_lost` at node {victim}'s restart \
         refused the node but not this range's replica, where D-077 refuses every replica the \
         node held"
    ))
}

/// Runs one half of the scenario on `seed` under `variants`, on the instant disk.
#[must_use]
pub fn run(seed: u64, variants: impl Into<Variants>, half: Half) -> Report {
    run_on(seed, variants, half, Disk::Instant)
}

/// Runs one half of the scenario on `seed` under `variants`, on `disk`.
#[must_use]
pub fn run_on(seed: u64, variants: impl Into<Variants>, half: Half, disk: Disk) -> Report {
    let variants = variants.into();
    let mut rng = moirae_sched::stream(seed, "quorum");
    let mut config = SimConfig::new(seed);
    config.net.p_drop = 0.0;
    config.net.p_duplicate = 0.05;
    config.net.delay_min = Duration::from_millis(1);
    config.net.delay_max = Duration::from_millis(10);
    config.fs.p_durable = 1.0;
    config.fs.p_bitrot = 0.0;
    if disk == Disk::Sweep {
        config.fs.latency_min = Duration::from_micros(100);
        config.fs.latency_max = Duration::from_millis(2);
    }
    config.policy = Some(Policy::Uniform);
    config.run_length_hint = SimConfig::run_length_hint_for(
        u32::try_from(SERVERS + CLIENTS).expect("small"),
        Duration::from_secs(8),
    );
    let mut sim = Sim::with_panic_decoder(config, &ananke_raft::message::studio);
    // Clocks within a third of the drift bound, as the sweep's lenient half draws.
    let mut drifts = Vec::new();
    for _ in 0..SERVERS {
        let magnitude = i64::try_from(rng.below(334)).expect("small");
        let drift = if rng.below(2) == 0 {
            magnitude
        } else {
            -magnitude
        };
        let skew = i64::try_from(rng.below(50_000_000)).expect("small");
        drifts.push(drift);
        sim.add_node_with_clock(skew, drift);
    }
    let clients: Vec<NodeId> = (0..CLIENTS).map(|_| sim.add_node()).collect();
    let admin = sim.add_node();
    for id in 1..=SERVERS {
        spawn(
            &sim,
            Cluster::OneGroup,
            id,
            variants,
            NodeVariants::correct(),
            false,
        );
    }
    for (i, &client) in clients.iter().enumerate() {
        let env = sim.env(client);
        let inner = env.clone();
        let stats = Arc::new(Mutex::new(ClientStats::default()));
        env.spawn("client", raft::client(inner, i as u64 + 1, SERVERS, stats));
    }
    let mut report = Report {
        seed,
        variants,
        half,
        disk,
        cast: None,
        cut: None,
        drifts,
        records: Vec::new(),
        run: sim.run_header(),
        history: History::default(),
    };
    sim.run_for(Duration::from_millis(1200));
    let first = raft::leader_now(&sim);
    {
        let env = sim.env(admin);
        let inner = env.clone();
        env.spawn("fill", async move {
            raft::spread(inner, FILL_DRIVER, first, FILL).await;
        });
    }
    sim.run_for(Duration::from_millis(1000));
    let leader = raft::leader_now(&sim);
    let followers: Vec<u64> = (1..=SERVERS).filter(|&s| s != leader).collect();
    let victim = followers[usize::try_from(rng.below(2)).expect("small")];
    sim.crash(node(victim));
    sim.run_for(Duration::from_millis(20));
    sim.restart(node(victim));
    spawn(
        &sim,
        Cluster::OneGroup,
        victim,
        variants,
        NodeVariants::correct(),
        true,
    );
    let waits = !variants.contains(Variant::ReseededCountsAtOnce);
    let heard = if half == Half::Early && waits {
        // D-212: the fence is on its way to the other follower, which is a millisecond at
        // least, so a tenth of that finds it before it lands.
        run_until_record(
            &mut sim,
            Duration::from_micros(100),
            STREAM_WAIT,
            |r| matches!(r.event, TraceEvent::RaftFenced { follower, .. } if follower == victim),
        )
    } else {
        run_until_record(
            &mut sim,
            Duration::from_millis(5),
            STREAM_WAIT,
            |r| matches!(r.event, TraceEvent::RaftSnapshotStreams { to, .. } if to == victim),
        )
    };
    if let Some(
        TraceEvent::RaftSnapshotStreams { server: leader, .. }
        | TraceEvent::RaftFenced { server: leader, .. },
    ) = heard.map(|r| r.event)
    {
        let other = (1..=SERVERS)
            .find(|&s| s != leader && s != victim)
            .expect("three servers");
        report.cast = Some(Cast {
            leader,
            refused: victim,
            other,
        });
        let rest: Vec<NodeId> = (1..=SERVERS)
            .filter(|&s| s != other)
            .map(node)
            .chain(clients.iter().copied())
            .chain(std::iter::once(admin))
            .collect();
        // D-212: the answer that made the leader open the stream also told it of the loss, and
        // it needs the third server until the fence it appended then is committed. The cut
        // comes right after that.
        if waits && half != Half::Early {
            let step = Duration::from_millis(1);
            let mut fences = Fences::of(victim);
            let mut waited = Duration::ZERO;
            fences.look(&sim);
            while waited < FENCE_WAIT && !fences.counts(SINGLE_GROUP, leader) {
                sim.run_for(step);
                waited += step;
                fences.look(&sim);
            }
        }
        let cut = sim.now();
        sim.partition(&[node(other)], &rest);
        if half == Half::Blocked {
            sim.limit_frames(node(leader), node(victim), MTU);
        }
        // D-222
        sim.run_for(if half == Half::Open { OPEN_HOLD } else { HOLD });
        report.cut = Some((cut, sim.now()));
        sim.heal();
        sim.run_for(Duration::from_millis(1000));
    }
    report.records = sim.trace();
    report.history = History::from_trace(&report.records);
    report.run = sim.run_header();
    report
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
            .to_moirae(&self.records, &Export::new(&message::studio))
            .expect("the scenario's trace exports to moirae v2")
    }

    /// How long `local` of `server`'s clock takes in global time, at its rate.
    #[must_use]
    pub fn global(&self, server: u64, local: Duration) -> Duration {
        let ppm = self.drifts[usize::try_from(server - 1).expect("a server")];
        let nanos = i128::try_from(local.as_nanos()).expect("small") * 1_000_000
            / (1_000_000 + i128::from(ppm));
        Duration::from_nanos(u64::try_from(nanos).expect("positive"))
    }

    /// The followers that the leader named as uncounted when it lost its office in the hold
    /// ([`Hold::quorum_lost`]), without those whose fence it had not committed. It names such a
    /// one whatever its rule for a refused follower's rejections is, since before that commit
    /// nothing that the follower says counts (D-212).
    // D-231
    #[must_use]
    pub fn uncounted_past_a_fence(&self) -> Vec<u64> {
        let (Some(cast), Some(hold)) = (self.cast, self.hold()) else {
            return Vec::new();
        };
        let Some((lost, uncounted)) = hold.quorum_lost else {
            return Vec::new();
        };
        let own = (cast.leader, hold.term);
        let mut open: BTreeMap<u64, u64> = BTreeMap::new();
        for r in self.records.iter().filter(|r| r.decided <= lost) {
            match r.event {
                TraceEvent::RaftFenced {
                    server,
                    term,
                    follower,
                    index,
                    ..
                } if (server, term) == own => {
                    open.insert(follower, index);
                }
                TraceEvent::RaftCommit {
                    server,
                    term,
                    index,
                    ..
                } if (server, term) == own => open.retain(|_, fence| *fence > index),
                _ => {}
            }
        }
        let past = |follower: &u64| !open.contains_key(follower);
        uncounted.into_iter().filter(past).collect()
    }

    /// What happened in the hold.
    #[must_use]
    pub fn hold(&self) -> Option<Hold> {
        let (cast, (cut, heal)) = (self.cast?, self.cut?);
        let Cast {
            leader, refused, ..
        } = cast;
        let in_hold = |t: Instant| cut < t && t <= heal;
        let mut hold = Hold::default();
        for r in self.records.iter().filter(|r| r.decided <= cut) {
            match &r.event {
                TraceEvent::RaftLeader { server, term, .. } if *server == leader => {
                    hold.term = *term;
                }
                TraceEvent::RaftCommit { server, index, .. } if *server == leader => {
                    hold.commit_at_cut = hold.commit_at_cut.max(*index);
                }
                _ => {}
            }
        }
        let mut payloads: BTreeMap<ananke_env::MessageId, bytes::Bytes> = BTreeMap::new();
        let mut installed = 0;
        let mut told = BTreeSet::new();
        let mut proposed = BTreeSet::new();
        for r in &self.records {
            match &r.event {
                TraceEvent::RaftQuorumLost {
                    server,
                    term,
                    uncounted,
                    ..
                } if *server == leader
                    && *term == hold.term
                    && in_hold(r.decided)
                    && hold.quorum_lost.is_none() =>
                {
                    hold.quorum_lost = Some((r.decided, uncounted.clone()));
                }
                TraceEvent::RaftReseeded { server, .. } if *server == refused && in_hold(r.at) => {
                    hold.reseeded.get_or_insert(r.at);
                    if hold.commit_after_install.is_none() {
                        let install = Install {
                            at: r.at,
                            last_index: installed,
                        };
                        hold.installs.push(install);
                        hold.steps.push(install);
                    }
                }
                // D-222: a start on a re-seeded store states its snapshot first.
                TraceEvent::RaftSnapshot {
                    server,
                    last_index,
                    taken: false,
                    ..
                } if *server == refused => installed = *last_index,
                TraceEvent::RaftAppend {
                    server,
                    index,
                    entry_term,
                    ..
                } if *server == leader
                    && *entry_term == hold.term
                    && *index > hold.commit_at_cut =>
                {
                    hold.to_commit.get_or_insert(r.at);
                }
                TraceEvent::RaftProposed {
                    server,
                    client,
                    seq,
                    ..
                } if *server == leader => {
                    let operation = (*client, *seq);
                    proposed.insert(operation);
                    if let Some((_, taken)) = hold.writes.get_mut(&operation) {
                        taken.get_or_insert(r.at);
                    }
                }
                TraceEvent::RaftCommit {
                    server,
                    term,
                    index,
                    ..
                } if *server == leader
                    && *term == hold.term
                    && *index > hold.commit_at_cut
                    && in_hold(r.decided)
                    && hold.reseeded.is_some_and(|at| r.decided > at)
                    && hold.commit_after_install.is_none() =>
                {
                    hold.commit_after_install = Some(r.decided);
                }
                _ => {}
            }
            // D-212: any server's, in any term.
            if let TraceEvent::RaftCommit { index, .. } = r.event
                && index > hold.commit_at_cut
            {
                if in_hold(r.decided) {
                    hold.first_commit.get_or_insert(r.decided);
                } else if r.decided > heal {
                    hold.first_commit_after.get_or_insert(r.decided);
                }
            }
            match &r.event {
                TraceEvent::MessageSent { id, payload, .. } => {
                    payloads.insert(*id, payload.bytes().clone());
                }
                TraceEvent::MessageDropped {
                    to,
                    reason: DropReason::Oversized,
                    ..
                } if server_of(*to) == Some(refused) => hold.oversized += 1,
                TraceEvent::MessageDelivered { id, to, .. }
                    if in_hold(r.at) && server_of(*to) == Some(leader) =>
                {
                    let Some(payload) = payloads.get(id) else {
                        continue;
                    };
                    if let Some(request) = Cluster::OneGroup.decode_request(payload.clone())
                        && let Command::Put { .. } | Command::Delete { .. } | Command::Cas { .. } =
                            request.command
                    {
                        // A copy of a write that has its entry gets no other.
                        let operation = (request.client, request.seq);
                        if !proposed.contains(&operation) {
                            hold.writes.entry(operation).or_insert((r.at, None));
                        }
                    }
                    let Ok(frame) = Frame::decode(payload.clone()) else {
                        continue;
                    };
                    if frame.from.0 != refused {
                        continue;
                    }
                    match frame.message {
                        Message::InstallSnapshotResponse {
                            status: status @ (SnapshotStatus::More | SnapshotStatus::Installed),
                            last_index,
                            file,
                            offset,
                            ..
                        } => {
                            hold.chunk_acks += 1;
                            // D-222: a copy of an answer is no step, nor is one that says it again.
                            let done = status == SnapshotStatus::Installed;
                            if told.insert((last_index, done, file, offset)) {
                                hold.steps.push(Install {
                                    at: r.at,
                                    last_index,
                                });
                            }
                        }
                        // The refused mark, not incarnation 0: on this server the
                        // two coincide — its re-seed loop answers from no store at
                        // all — and reading the mark is what makes this counter the
                        // same counter on both clusters.
                        // PROPOSED(D-087): D-049's rule keyed on a refused mark the
                        // answer carries.
                        Message::AppendEntriesResponse {
                            success: false,
                            refused: true,
                            ..
                        } => hold.refused_rejections += 1,
                        _ => {}
                    }
                }
                _ => {}
            }
        }
        Some(hold)
    }

    /// What the half must satisfy, or the first violation: the setup reached the
    /// stream, the safety checks hold over the trace, and
    ///
    /// - blocked: the leader stepped down within two check-quorum windows and three
    ///   ticks of the cut, by its own clock, naming the refused follower as the
    ///   answer it did not count, with the stream's chunks lost to the limit;
    /// - open: the leader kept its office until the refused follower started on
    ///   the store its re-seed built, and then committed an entry of its term past
    ///   its commit index at the cut, with no check-quorum step-down before that
    ///   commit. The follower installed at most [`MOST_INSTALLS`] snapshots until then, each
    ///   later than the one before, and the re-seed never stood still ([`STEP_AFTER`],
    ///   [`NEXT_SNAPSHOT_AFTER`]). The commit came in the time that so many snapshots take
    ///   ([`COMMIT_AFTER_CUT`]), and within [`COMMIT_AFTER_INSTALL`] of the last, and the leader
    ///   took every write that reached it until then ([`TAKEN_AFTER`]) (D-222);
    /// - early: the leader stepped down as in the blocked half, no server committed anything
    ///   past the leader's commit index at the cut in the hold, and one did after it (D-212).
    ///
    /// # Errors
    ///
    /// A message naming the seed, the half and the violation.
    pub fn check(&self) -> Result<(), String> {
        let (seed, half) = (self.seed, self.half);
        let fail = |what: String| Err(format!("seed {seed} {half:?}: {what}"));
        let Some(cast) = self.cast else {
            return fail(format!(
                "setup: no leader opened a snapshot stream to the refused follower within {STREAM_WAIT:?}"
            ));
        };
        if let Err(violation) = crate::raft_checks(&self.records, SERVERS, self.variants) {
            return fail(violation);
        }
        if let Err(violation) = lin::check(&self.history) {
            return fail(violation.to_string());
        }
        self.half_holds(cast)?;
        // D-212: last, so a run that breaks another check names that one.
        invariants::no_vote_after_a_loss(crate::traced(&self.records)).or_else(fail)
    }

    /// The leader's check-quorum step-down: within two windows and three ticks of the cut by
    /// its own clock, with the refused follower named as one it did not count.
    fn stepped_down(&self, cast: Cast, hold: &Hold) -> Result<(), String> {
        let (seed, half) = (self.seed, self.half);
        let fail = |what: String| Err(format!("seed {seed} {half:?}: {what}"));
        let (cut, _) = self.cut.expect("a cast has a cut");
        let Cast {
            leader,
            refused,
            other,
        } = cast;
        let why = if half == Half::Early {
            format!("the fence of refused follower {refused} not committed")
        } else {
            format!("the re-seed stream to refused follower {refused} blocked")
        };
        // An acknowledgement in flight at the cut lands within the
        // network's ten milliseconds, a tick, and reaches the core at the
        // tick after, a second: it can make the window after the cut's
        // count the follower too. The window after that has none, and its
        // check, at most two windows and those two ticks past the cut,
        // steps the leader down; one tick more for the check's own.
        let bound = self.global(leader, ELECTION_MIN * 2 + TICK * 3);
        match &hold.quorum_lost {
            None => fail(format!(
                "check quorum: leader {leader} of term {} kept its office through the {HOLD:?} after the cut at {cut:?}, with server {other} cut off and {why} ({} of its rejections and {} chunk acknowledgements delivered)",
                hold.term, hold.refused_rejections, hold.chunk_acks
            )),
            Some((at, _)) if at.duration_since(cut) > bound => fail(format!(
                "check quorum: leader {leader} of term {} stepped down {:?} after the cut at {cut:?}, past two windows and three ticks, {bound:?}",
                hold.term,
                at.duration_since(cut)
            )),
            Some((_, uncounted)) if !uncounted.contains(&refused) => fail(format!(
                "check quorum: leader {leader} stepped down without naming refused follower {refused} uncounted: {uncounted:?}"
            )),
            Some(_) => Ok(()),
        }
    }

    /// What the half is about, over the hold: the leader stepped down, or stayed and
    /// committed.
    fn half_holds(&self, cast: Cast) -> Result<(), String> {
        let (seed, half) = (self.seed, self.half);
        let fail = |what: String| Err(format!("seed {seed} {half:?}: {what}"));
        let hold = self.hold().expect("a cast has a hold");
        let (cut, _) = self.cut.expect("a cast has a cut");
        let Cast {
            leader, refused, ..
        } = cast;
        match half {
            Half::Blocked => {
                if hold.oversized == 0 {
                    return fail(format!(
                        "setup: no frame from leader {leader} to refused follower {refused} was lost to the limit"
                    ));
                }
                self.stepped_down(cast, &hold)
            }
            Half::Early => {
                self.stepped_down(cast, &hold)?;
                if let Some(at) = hold.first_commit {
                    return fail(format!(
                        "commit: something past index {} was committed {:?} after the cut at {cut:?}, with one server that votes and refused follower {refused} left",
                        hold.commit_at_cut,
                        at.duration_since(cut)
                    ));
                }
                if hold.first_commit_after.is_none() {
                    return fail(format!(
                        "commit: nothing past index {} was committed after the cut healed",
                        hold.commit_at_cut
                    ));
                }
                Ok(())
            }
            Half::Open => {
                let Some(reseeded) = hold.reseeded else {
                    return fail(format!(
                        "re-seed: refused follower {refused} did not start on a re-seeded store in the hold ({} chunk acknowledgements delivered to leader {leader}; step-down: {:?})",
                        hold.chunk_acks, hold.quorum_lost
                    ));
                };
                if let Some((at, uncounted)) = &hold.quorum_lost
                    && hold.commit_after_install.is_none_or(|commit| *at < commit)
                {
                    return fail(format!(
                        "check quorum: leader {leader} of term {} stepped down at {at:?}, {:?} after the cut, with the re-seed stream to refused follower {refused} open and the follower re-seeded at {reseeded:?} (uncounted: {uncounted:?}; {} chunk acknowledgements delivered)",
                        hold.term,
                        at.duration_since(cut),
                        hold.chunk_acks
                    ));
                }
                // D-222: what the follower has it needs from nobody.
                if let Some(pair) = hold
                    .installs
                    .windows(2)
                    .find(|pair| pair[1].last_index <= pair[0].last_index)
                {
                    return fail(format!(
                        "re-seed: refused follower {refused} installed the snapshot at {} when it had the one at {}, before leader {leader} of term {} committed anything past index {}",
                        pair[1].last_index, pair[0].last_index, hold.term, hold.commit_at_cut
                    ));
                }
                // D-222
                if hold.installs.len() > MOST_INSTALLS {
                    return fail(format!(
                        "re-seed: refused follower {refused} installed the snapshots {:?} in the hold, more than {MOST_INSTALLS}, before leader {leader} of term {} committed anything past index {}",
                        hold.installs, hold.term, hold.commit_at_cut
                    ));
                }
                let (Some(commit), Some(last)) = (hold.commit_after_install, hold.installs.last())
                else {
                    return fail(format!(
                        "commit: leader {leader} of term {} committed nothing past index {} after refused follower {refused} was re-seeded at {reseeded:?} (snapshots installed: {:?})",
                        hold.term, hold.commit_at_cut, hold.installs
                    ));
                };
                // D-222: on this disk a re-seed waits for messages alone.
                let mut before = Install { at: cut, ..*last };
                for step in hold.steps.iter().filter(|step| step.at <= last.at) {
                    let (waited, bound) = (
                        step.at.duration_since(before.at),
                        if before.at == cut || before.last_index == step.last_index {
                            STEP_AFTER
                        } else {
                            NEXT_SNAPSHOT_AFTER
                        },
                    );
                    if self.disk == Disk::Instant && waited > bound {
                        return fail(format!(
                            "re-seed: leader {leader} of term {} heard nothing new of the snapshot at {} from refused follower {refused} for {waited:?}, over {bound:?}, from {:?} on",
                            hold.term, step.last_index, before.at
                        ));
                    }
                    before = *step;
                }
                // D-222: no write may be missing because the leader took none.
                for ((client, seq), (heard, taken)) in &hold.writes {
                    let waited = taken.map(|taken| taken.duration_since(*heard));
                    if self.disk == Disk::Instant
                        && *heard <= commit
                        && waited.is_none_or(|waited| waited > TAKEN_AFTER)
                    {
                        return fail(format!(
                            "commit: leader {leader} of term {} made no entry of write {seq} of client {client} within {TAKEN_AFTER:?} of {heard:?}, when it reached it (it took {waited:?})",
                            hold.term
                        ));
                    }
                }
                // D-222: the count is late, whatever the time since the cut.
                let ready = hold.to_commit.map_or(last.at, |entry| entry.max(last.at));
                let waited = commit.duration_since(ready);
                if waited > COMMIT_AFTER_INSTALL {
                    return fail(format!(
                        "commit: leader {leader} of term {} took {waited:?}, over {COMMIT_AFTER_INSTALL:?}, to commit past index {} once refused follower {refused} had its last snapshot, at {:?}, and it had an entry to commit, at {:?}",
                        hold.term, hold.commit_at_cut, last.at, hold.to_commit
                    ));
                }
                // D-222: the hold is as long as three snapshots take, and these were so many.
                let (took, bound) = (
                    commit.duration_since(cut),
                    COMMIT_AFTER_CUT[hold.installs.len() - 1],
                );
                if took > bound {
                    return fail(format!(
                        "commit: leader {leader} of term {} committed past index {} only {took:?} after the cut, over {bound:?}, with the snapshots {:?} installed at refused follower {refused}",
                        hold.term, hold.commit_at_cut, hold.installs
                    ));
                }
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    //! D-222's clauses for the open half, each broken by hand in one seed's own run. The correct
    //! leader breaks none of them in sixty thousand seeds, so no sweep would miss one that is lost.

    use ananke_env::MessageId;
    use ananke_raft::types::ServerId;

    use super::*;

    /// `records`, with the chosen ones `by` later.
    fn later(
        records: &[TraceRecord],
        chosen: impl Fn(&TraceRecord) -> bool,
        by: Duration,
    ) -> Vec<TraceRecord> {
        let mut records = records.to_vec();
        for record in records.iter_mut().filter(|r| chosen(r)) {
            record.at += by;
            record.decided += by;
        }
        records
    }

    /// What the open half says of `report` if it had these records.
    fn judged(report: &mut Report, records: Vec<TraceRecord>) -> Result<(), String> {
        let own = std::mem::replace(&mut report.records, records);
        let verdict = report.half_holds(report.cast.expect("the setup reaches the cut"));
        report.records = own;
        verdict
    }

    /// An answer of `refused` to `leader` at `at` that no other says: a chunk's, of the snapshot at
    /// `last_index`.
    fn answer(cast: Cast, last_index: u64, at: Instant, number: u64) -> [TraceRecord; 2] {
        let message = Message::InstallSnapshotResponse {
            term: 1,
            last_index,
            last_term: 1,
            take: 0,
            file: bytes::Bytes::from_static(b"by hand"),
            offset: number,
            status: SnapshotStatus::More,
            incarnation: 0,
        };
        let from = raft::server_addr(cast.refused);
        let to = raft::server_addr(cast.leader);
        let frame = Frame {
            from: ServerId(cast.refused),
            message,
        };
        let payload = frame.encode();
        let id = MessageId::new(u64::MAX - number);
        let len = payload.len();
        let sent = TraceEvent::MessageSent {
            id,
            from,
            to,
            payload: payload.into(),
        };
        let heard = TraceEvent::MessageDelivered {
            id,
            from,
            to,
            len,
            dup: false,
        };
        [sent, heard].map(|event| TraceRecord {
            at,
            decided: at,
            node: None,
            event,
        })
    }

    // D-222
    #[test]
    fn each_clause_of_the_open_half_fails_a_run_that_breaks_no_other() {
        let mut report = run_on(0, Variant::Correct, Half::Open, Disk::Instant);
        report.check().expect("the correct leader passes");
        let own = report.records.clone();
        let (cut, heal) = report.cut.expect("a cast has a cut");
        let cast = report.cast.expect("the setup reaches the cut");
        let hold = report.hold().expect("a cast has a hold");
        let [install] = hold.installs[..] else {
            panic!("seed 0 installs one snapshot, not {:?}", hold.installs);
        };
        let commit = hold.commit_after_install.expect("the leader commits");
        let entry = hold.to_commit.expect("it has an entry to commit");
        assert!(entry < install.at, "the entry waits for the follower");
        let past = |server: u64, index: u64| server == cast.leader && index > hold.commit_at_cut;
        let commits = |r: &TraceRecord| match r.event {
            TraceEvent::RaftCommit { server, index, .. } => past(server, index),
            _ => false,
        };
        let entries = |r: &TraceRecord| match r.event {
            TraceEvent::RaftAppend { server, index, .. } => past(server, index),
            _ => false,
        };
        let (nano, ms) = (Duration::from_nanos(1), Duration::from_millis);
        let fails = |verdict: Result<(), String>, says: &str| {
            let why = verdict.expect_err(says);
            assert!(why.contains(says), "{says}: {why}");
        };

        // The leader commits nothing.
        let none = own.iter().filter(|r| !commits(r)).cloned().collect();
        fails(judged(&mut report, none), "committed nothing past index");

        // The leader counts the follower late, in time and one nanosecond too late.
        let wait = install.at + ms(100) - commit;
        assert_eq!(judged(&mut report, later(&own, commits, wait)), Ok(()));
        let late = later(&own, commits, wait + nano);
        fails(judged(&mut report, late.clone()), "had its last snapshot");
        // If its first entry comes after the install, the time starts there.
        let idle = later(&late, entries, install.at + nano - entry);
        assert_eq!(judged(&mut report, idle), Ok(()));

        // The stream stands still between two chunks, and the same answer again ends nothing.
        let told = |r: &TraceRecord| {
            r.decided > cut && matches!(r.event, TraceEvent::MessageDelivered { .. })
        };
        let [first, second] = hold.steps[10..12] else {
            unreachable!("two steps");
        };
        let still = |by: Duration| {
            let by = first.at + by - second.at;
            later(&own, |r| r.decided > first.at, by)
        };
        assert_eq!(judged(&mut report, still(ms(30))), Ok(()));
        let mut stopped = still(ms(30) + nano);
        fails(judged(&mut report, stopped.clone()), "heard nothing new");
        let said = stopped
            .iter()
            .position(|r| r.at == first.at && told(r))
            .expect("the answer's delivery");
        let mut again = stopped[said].clone();
        (again.at, again.decided) = (first.at + ms(15), first.at + ms(15));
        stopped.insert(said + 1, again);
        fails(judged(&mut report, stopped.clone()), "heard nothing new");
        // A disk that takes time is silent for longer.
        report.disk = Disk::Sweep;
        assert_eq!(judged(&mut report, stopped), Ok(()));
        report.disk = Disk::Instant;

        // So it is from the cut on.
        let after_cut = |r: &TraceRecord| r.decided > cut;
        let begins = cut + ms(30) - hold.steps[0].at;
        assert_eq!(judged(&mut report, later(&own, after_cut, begins)), Ok(()));
        let late = later(&own, after_cut, begins + nano);
        fails(judged(&mut report, late), "heard nothing new");

        // More snapshots than one, all installed before the commit, each `apart` from the last.
        let before = own
            .iter()
            .position(|r| commits(r) && r.decided == commit)
            .expect("the commit's record");
        let with = |indexes: &[u64], apart: Duration| {
            let (server, range) = (cast.refused, SINGLE_GROUP);
            let events = indexes.iter().zip(1..).flat_map(|(&last_index, n)| {
                let snapshot = TraceEvent::RaftSnapshot {
                    server,
                    range,
                    last_index,
                    last_term: hold.term,
                    taken: false,
                };
                let at = install.at + apart * n;
                [snapshot, TraceEvent::RaftReseeded { server, range }].map(|event| TraceRecord {
                    at,
                    decided: at,
                    node: None,
                    event,
                })
            });
            let after = apart * u32::try_from(indexes.len()).expect("few");
            let mut records = later(&own, |r| r.decided >= commit, after);
            records.splice(before..before, events);
            records
        };
        for again in [install.last_index, install.last_index - 1] {
            fails(
                judged(&mut report, with(&[again], nano)),
                "when it had the one at",
            );
        }
        let rising =
            |more: u64| -> Vec<u64> { (1..=more).map(|n| install.last_index + n).collect() };
        fails(judged(&mut report, with(&rising(3), nano)), "more than 3");
        // The first step has the shorter bound also where another snapshot follows.
        let two = with(&rising(1), nano);
        assert_eq!(judged(&mut report, later(&two, after_cut, begins)), Ok(()));
        let late = later(&two, after_cut, begins + nano);
        fails(judged(&mut report, late), "heard nothing new");
        // The next snapshot starts in time, and one nanosecond too late. The leader's time to
        // commit goes from the last of them.
        let next = with(&rising(2), ms(60));
        let wait = install.at + ms(120) + ms(100) - (commit + ms(120));
        assert_eq!(judged(&mut report, later(&next, commits, wait)), Ok(()));
        fails(
            judged(&mut report, with(&rising(2), ms(60) + nano)),
            "heard nothing new",
        );

        // Everything after the cut comes later, and the stream goes on all the time: the bounds for
        // one snapshot, two and three.
        for (more, bound) in [(0, 1500), (1, 1750), (2, 2500)] {
            let records = with(&rising(more), nano);
            let end = commit + nano * u32::try_from(more).expect("few");
            let slow = cut + ms(bound) - end;
            report.cut = Some((cut, heal + slow + nano));
            let judge = |report: &mut Report, slow: Duration| {
                let mut records = later(&records, after_cut, slow);
                let steps = (1..)
                    .map(|n| (n, cut + ms(20) * n))
                    .take_while(|s| s.1 < cut + slow);
                let steps: Vec<_> = steps
                    .flat_map(|(n, at)| answer(cast, install.last_index, at, u64::from(n)))
                    .collect();
                let place = records
                    .iter()
                    .position(after_cut)
                    .expect("records after the cut");
                records.splice(place..place, steps);
                judged(report, records)
            };
            assert_eq!(judge(&mut report, slow), Ok(()));
            fails(judge(&mut report, slow + nano), "after the cut, over");
        }
    }

    // D-222
    #[test]
    fn the_open_half_fails_a_leader_that_makes_no_entry_of_a_write_that_reached_it() {
        let mut report = run_on(0, Variant::Correct, Half::Open, Disk::Instant);
        report.check().expect("the correct leader passes");
        let own = report.records.clone();
        let (cut, _) = report.cut.expect("a cast has a cut");
        let cast = report.cast.expect("the setup reaches the cut");
        let hold = report.hold().expect("a cast has a hold");
        let commit = hold.commit_after_install.expect("the leader commits");
        let nano = Duration::from_nanos(1);
        let fails = |verdict: Result<(), String>| {
            let why = verdict.expect_err("a write without its entry");
            assert!(why.contains("made no entry of write"), "{why}");
        };
        let takes = |operation: (u64, u64)| {
            move |r: &TraceRecord| match r.event {
                TraceEvent::RaftProposed { client, seq, .. } => (client, seq) == operation,
                _ => false,
            }
        };
        let without = |operation: (u64, u64)| -> Vec<TraceRecord> {
            let takes = takes(operation);
            own.iter().filter(|r| !takes(r)).cloned().collect()
        };

        // The entry comes a tick after the write, one nanosecond later, or never.
        let first = hold.writes.iter().min_by_key(|(_, (heard, _))| *heard);
        let (&operation, &(heard, taken)) = first.expect("a write reaches the leader");
        assert!(heard < commit, "and it does so before the commit");
        let wait = heard + TICK - taken.expect("the leader takes it");
        let timely = later(&own, takes(operation), wait);
        assert_eq!(judged(&mut report, timely), Ok(()));
        let late = later(&own, takes(operation), wait + nano);
        fails(judged(&mut report, late.clone()));
        fails(judged(&mut report, without(operation)));
        // A disk that takes time may hold a write up.
        report.disk = Disk::Sweep;
        assert_eq!(judged(&mut report, late), Ok(()));
        report.disk = Disk::Instant;

        // The message of a write, and its delivery, both at `at`.
        let message = |operation: (u64, u64), at: Instant| -> [TraceRecord; 2] {
            let of = |r: &TraceRecord| match &r.event {
                TraceEvent::MessageSent {
                    id, to, payload, ..
                } if server_of(*to) == Some(cast.leader) => {
                    let request = Cluster::OneGroup.decode_request(payload.bytes().clone())?;
                    ((request.client, request.seq) == operation).then_some(*id)
                }
                _ => None,
            };
            let sent = own.iter().find(|r| of(r).is_some()).expect("its message");
            let heard = |r: &&TraceRecord| match r.event {
                TraceEvent::MessageDelivered { id, .. } => Some(id) == of(sent),
                _ => false,
            };
            let heard = own.iter().find(heard).expect("its delivery");
            [sent, heard].map(|r| TraceRecord {
                at,
                decided: at,
                ..r.clone()
            })
        };

        // What comes after the commit is not asked, and what comes just before it is, also if the
        // follower has its last snapshot by then.
        let last = hold.writes.iter().max_by_key(|(_, (heard, _))| *heard);
        let (&operation, &(heard, _)) = last.expect("a write reaches the leader");
        assert!(heard > commit, "the last one does so after the commit");
        assert_eq!(judged(&mut report, without(operation)), Ok(()));
        let install = hold.installs.last().expect("the follower installs one");
        let ready = own.iter().position(|r| r.decided > install.at);
        let ready = ready.expect("records after the install");
        assert!(install.at + nano < commit, "the commit comes after it");
        let mut records = without(operation);
        records.splice(ready..ready, message(operation, install.at + nano));
        fails(judged(&mut report, records));

        // Nor is a copy of a write that had its entry before the cut.
        let before_cut = own.iter().filter(|r| r.decided <= cut);
        let taken = before_cut.filter_map(|r| match r.event {
            TraceEvent::RaftProposed {
                server,
                client,
                seq,
                ..
            } if server == cast.leader => Some((client, seq)),
            _ => None,
        });
        let operation = taken
            .last()
            .expect("the leader took a write before the cut");
        let [_, copy] = message(operation, cut + nano);
        let place = own.iter().position(|r| r.decided > cut);
        let mut records = own.clone();
        records.insert(place.expect("records after the cut"), copy);
        assert_eq!(judged(&mut report, records), Ok(()));
    }

    /// Before a follower's fence is committed the leader names it as uncounted under every rule of
    /// check quorum, so it is taken away, and only then. Each case is what the leader did in the
    /// hold before it lost its office in term 2, and whether the follower is still named after.
    // D-231
    #[test]
    fn only_a_follower_whose_fence_is_open_is_taken_from_the_uncounted() {
        let mut report = run_on(0, Variant::Correct, Half::Open, Disk::Instant);
        let cast = report.cast.expect("the setup reaches the cut");
        let (cut, _) = report.cut.expect("a cast has a cut");
        let (server, range, refused) = (cast.leader, SINGLE_GROUP, cast.refused);
        let fence = |term, follower, index| TraceEvent::RaftFenced {
            server,
            range,
            term,
            follower,
            index,
        };
        let commit = |term, index| TraceEvent::RaftCommit {
            server,
            range,
            term,
            index,
        };
        let cases = [
            ("no fence", vec![], true),
            ("an open fence", vec![fence(2, refused, 7)], false),
            (
                "a commit short of the fence",
                vec![fence(2, refused, 7), commit(2, 6)],
                false,
            ),
            (
                "a committed fence",
                vec![fence(2, refused, 7), commit(2, 7)],
                true,
            ),
            (
                "a second fence, open",
                vec![fence(2, refused, 7), commit(2, 7), fence(2, refused, 9)],
                false,
            ),
            (
                "another follower's fence",
                vec![fence(2, cast.other, 7)],
                true,
            ),
            ("a fence of term 1", vec![fence(1, refused, 7)], true),
        ];
        for (what, in_the_hold, named) in cases {
            let record = |at: Instant, event| TraceRecord {
                at,
                decided: at,
                node: None,
                event,
            };
            let leads = TraceEvent::RaftLeader {
                server,
                range,
                term: 2,
                last_index: 5,
            };
            let loses = TraceEvent::RaftQuorumLost {
                server,
                range,
                term: 2,
                uncounted: vec![refused],
            };
            let nano = Duration::from_nanos(1);
            report.records = std::iter::once(record(Instant::ZERO, leads))
                .chain(
                    in_the_hold
                        .into_iter()
                        .map(|event| record(cut + nano, event)),
                )
                .chain([record(cut + nano * 2, loses)])
                .collect();
            let left = report.uncounted_past_a_fence();
            assert_eq!(left == [refused], named, "{what}: {left:?}");
            assert_eq!(left.is_empty(), !named, "{what}: {left:?}");
        }
    }

    // D-222
    #[test]
    fn a_sweep_of_the_open_half_allows_a_few_runs_that_commit_late() {
        let cut = Instant::ZERO + Duration::from_secs(1);
        let hold = |after: Option<Duration>| Hold {
            commit_after_install: after.map(|after| cut + after),
            ..Hold::default()
        };
        let sweep = |runs: u64, late: u64| {
            let mut commits = LateCommits::default();
            for run in 0..runs {
                let by = Duration::from_nanos(u64::from(run < late));
                commits.add(cut, &hold(Some(HOLD + by)));
            }
            commits.check()
        };
        for (runs, most) in [(20, 2), (499, 2), (500, 3), (1_000, 4), (10_000, 22)] {
            assert_eq!(sweep(runs, most), Ok(()));
            let why = sweep(runs, most + 1).expect_err("one more is too many");
            assert!(
                why.contains(&format!("{} of {runs} runs", most + 1)),
                "{why}"
            );
        }
        // A run without a commit fails by itself, and is not late.
        let mut commits = LateCommits::default();
        (0..3).for_each(|_| commits.add(cut, &hold(None)));
        assert_eq!(commits.check(), Ok(()));
    }
}

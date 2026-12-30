//! `sim/split.rs` (SHARD.md §10): directed shapes about a split, on four nodes, nodes 1
//! to 3 the bootstrap nodes and node 4 a node that joins and holds nothing (SHARD.md §2).
//! This file builds shape (i), *overlap*, and shape (ii), *vote*. Shape (iii), *crash*, a node
//! that crashes while it applies a split, is in [`crash`].
//!
//! **Shape (i)** (SHARD.md:1615-1622): P on nodes 1 to 3, and the same cut-off follower
//! `x` as (ii), its cut lasting until P's leader and R have compacted past `s`. P's left
//! half is written larger than one snapshot chunk ([`OVERLAP_CHUNK`]) and R's right half
//! smaller. At the heal every link toward `x` is limited to frames of [`FRAME_LIMIT`]
//! bytes, which lies between the two (`Sim::limit_frames`, D-049): chunks travel in frames
//! of their own (§4), so R's stream reaches `x`'s placeholder of R whole while P's chunks
//! to `x`'s lagging P are dropped as oversized. `x`'s P still covers R's span, so the
//! correct node refuses R's install with `Overlaps` (Q27) and R's leader streams again
//! after a minimum election timeout, again and again while the limit holds; under
//! `SnapshotOverlapsReplica` the install goes in, `x` holds two replicas over R's keys,
//! and check 8's overlap clause sees it at the install's `RangeCreated { cause:
//! snapshot }`. The limit is lifted after [`OVERLAP_HOLD`] past the first refusal (or
//! install), P's snapshot then reaches `x`, its P moves off R's span, and R's next
//! stream installs.
//!
//! **What is asserted per seed of (i)**: the shape was built — the cut began before the
//! split and ended after P's leader and some replica of R compacted past `s`, the limit
//! was put on at the heal and lifted — its premise held as (ii)'s does, and while the
//! limit held a chunk of R's stream reached `x` while a chunk of P's was dropped as
//! oversized (SHARD.md §12, Stage C's exit).
//!
//! **The resplit run** ([`run_overlap_resplit`], #180's review, B1) is (i) with R idle
//! from the heal and split again at [`RESPLIT_KEY`] once `x` has refused it: a stream of
//! R's checkpoint from before that split, refused for overlap, ends its wait in a fresh
//! take, which no other run of the tree reaches.
//!
//! **Shape (ii)** (SHARD.md:1624-1630): P, range 2 over `[k0, k2)`, on nodes 1 to 3.
//! A follower `x` of P is cut off from before a split of P at `k1` until P's leader and
//! R have compacted past the split's index `s`, so `x`'s P can reach past `s` only by P's
//! post-split snapshot, which creates no R, and `x` holds no R of its own. At the heal
//! the node leading R is crashed and `x`'s links to the third node healed, its links to
//! the crashed node staying cut, and the crashed node restarts after ten maximum
//! election timeouts. Until then R's remaining replica can win only with `x`'s vote, and
//! `x`'s R is a placeholder until R has a leader to stream R's snapshot. `x`'s engine has
//! never held R, so the placeholder votes, keeps its vote, and R elects with it (Q22,
//! D-251). Under `PlaceholderNeverVotes` it grants nothing and R waits for the crashed
//! node. Under `UninitialisedReplicaVotes` it grants and keeps nothing, and check 20 sees
//! the first grant.
//!
//! **What is asserted per seed**: the shape was built — the cut began before the split
//! and ended after P's leader and some replica of R compacted past `s`, R had a leader
//! at the heal and it was crashed — and its premise held: `x` applied no split of P,
//! `x`'s P was installed at or past `s`, and where `x` created R it was by a snapshot.
//! And a pre-vote or vote request of R reached `x` before `x`'s `RangeCreated` of R
//! (SHARD.md §12, Stage C's exit). The verdict is checks 1 to 4 and the range layer's
//! folds, checks 7 to 20, and that no node stopped.
//!
//! **A follower cut off from its first start** ([`run_cut_from_the_start`]) is no shape of
//! §10's. It is the directed run for an install onto an empty replica that holds a
//! descriptor, which creates nothing (D-116 §4).
//!
//! **Q10's late copy** ([`run_late_copy`]) is no shape of §10's either. It is the directed run
//! for SHARD.md §3's "Why a resend takes a fresh `seq`" as far as a split reaches it: a write W
//! proposed by P's leader `L` above P's split, so refused at apply, resent under a fresh `seq`
//! and applied in R, and then exact copies of W's bytes delivered to `L` with W's entry still in
//! its log, to `L` past its compaction, to P's next leader and to node 4, which holds no P. On
//! the correct node `L`, which proposed W, meets its copies with silence, since it reads its
//! record of W before its span (#327); P's next leader has no such record and refuses its copy at
//! receipt; and node 4, holding no core of P, answers its copy at receipt as a node with no
//! replica does, `RangeMismatch` carrying nothing (D-195; before it, the node dropped the copy
//! unanswered). Under `SpanBeforeRecord` `L` refuses its copies at receipt too, and the record
//! shows only with the receipt check off (`TrustStaleDescriptor`). The hole Q10 names, a copy
//! after R merges back into P, is Stage E's.
//!
//! **D-195's directed clients** ([`run_unheld_client`]) put the sweeps' client on the same
//! four nodes with a cache that sends its first try to node 4, which holds no replica of
//! the range: T1, its hint for P names node 4; T2, after P's split, its stale P entry
//! sends it to P's leader, whose refusal names R, and its hint for R names node 4. Both
//! run on the file's lossless network and on the sweeps' (1 to 10 ms, 5 % dropped and 5 %
//! duplicated); T1 also runs with every message duplicated. T5, T6 and T7 ([`ClientCase`])
//! are the writer alone and a second delivery of one of its sends, on the lossless network.
//!
//! Two shapes have files of their own and start with a move of P: [`crash`], shape (iii), whose
//! follower crashes at its apply of the split, and [`restated`], whose leader crashes between the
//! sync of that apply and the trace of it. What a placeholder's vote is for, and what its node has
//! to keep of it, is in [`placeholder`], on (ii)'s four nodes.
// D-109: `sim/split.rs` (ii).
// D-110: `sim/split.rs` (i).
// D-116: the run cut off from the first start.
// PROPOSED(D-147): Q10's late copy as far as a split reaches it.
// D-179: shape (iii).
// D-232: the leader that comes back with a split no node has traced.
// D-251: a placeholder that votes.

pub mod crash;
pub mod first_copy;
pub mod placeholder;
pub mod restated;
pub mod twice;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::moirae::Export;
use ananke_env::sim::{RunHeader, Sim, SimConfig, TraceRecord};
use ananke_env::{
    ApplyEffect, ClientOp, ClientResult, Clock, Either, Environment, Instant, MismatchAt, Network,
    NodeId, Rng, Socket, TraceEvent, race,
};
use ananke_raft::ServerId;
use ananke_raft::apply::{Command, Outcome, user_key, user_key_of};
use ananke_raft::client::{Reply, Request};
use ananke_raft::core::{RaftConfig, Variants};
use ananke_raft::invariants;
use ananke_raft::message::Message;
use ananke_shard::client::{Cache, RangedRequest, RangedResponse};
use ananke_shard::descriptor::{FIRST_GENERATION, RangeDescriptor};
use ananke_shard::invariants::{Checker, Fold};
use ananke_shard::once;
use ananke_shard::range::RangeId;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::{READS_OUTSTANDING, ServerConfig};
use ananke_shard::variant::NodeVariants;
use ananke_storage::EngineConfig;
use bytes::Bytes;

use crate::raft::{ClientStats, TICK, admin_addr, client_addr, election_max, server_addr};
use crate::ranges::{DIR, ID_BLOCK, INBOX_BYTES, REFILL_AT, SNAPSHOT_CAP};

/// The nodes: three bootstrap nodes and one that joins (SHARD.md §2, §10).
pub const NODES: u64 = 4;
/// The bootstrap nodes, `1..=BOOTSTRAP`.
pub const BOOTSTRAP: u64 = 3;
/// P, the range that splits: the first user range, `[k0, k2)`.
pub const PARENT: u64 = crate::ranges::FIRST_RANGE;
/// The key P splits at: R is `[k1, k2)`.
pub const SPLIT_KEY: &str = "k1";
/// The left half's key and the right half's, which the writer writes in turn.
const LEFT_KEY: &str = "k0";
const RIGHT_KEY: &str = "k1";
/// Shape (i)'s snapshot chunk: P's left half is written larger than one, R's right half
/// smaller (SHARD.md:1617).
// D-110
pub const OVERLAP_CHUNK: usize = 16 * 1024;
/// Shape (i)'s frame-length limit toward `x`, between R's largest chunk frame and P's
/// (SHARD.md:1617-1619; §12, "measured before asserted"). See D-110 for the measure.
// D-110
pub const FRAME_LIMIT: usize = 8 * 1024;
/// How long the limit holds after `x` first refused R's install for overlap, or under
/// the variant installed it: long enough for R's leader to wait out a minimum election
/// timeout and stream again several times.
// D-110
pub const OVERLAP_HOLD: Duration = Duration::from_millis(1_000);
/// The key R splits at in the resplit run: R′ is `[k15, k2)`, R keeps `[k1, k15)`.
// D-110
pub const RESPLIT_KEY: &str = "k15";
/// How long the limited heal may take to show the shape.
const LIMIT_BUDGET: Duration = Duration::from_secs(6);
/// How long the run goes on after the limit is lifted.
const AFTER_LIFT: Duration = Duration::from_secs(5);

/// Which of the file's shapes a run is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shape {
    /// (i), *overlap*.
    Overlap,
    /// (i) with R split again while the limit holds, so that a stream of R's refused for
    /// overlap is of a checkpoint from before R's split: the overlap rule's fresh take
    /// (D-110, #180's review, B1).
    Resplit,
    /// (ii), *vote*.
    Vote,
    /// `x` has P's log to catch up with, the split in it, in frames that can be held back: the
    /// second of [`placeholder`]'s runs with two candidates.
    // D-251
    Behind,
    /// (ii) with a right half whose snapshot goes in some hundreds of chunks, on cores with these
    /// variants of Raft's: [`placeholder::run_long`].
    // D-251
    Long(Variants),
}

impl Shape {
    /// The shape's name in a report: "(i)", "(i) with R split again", "(ii)".
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Shape::Overlap => "(i)",
            Shape::Resplit => "(i) with R split again",
            Shape::Vote => "(ii)",
            Shape::Behind => "(ii) with P's log kept",
            Shape::Long(_) => "(ii) with a long right half",
        }
    }
}

/// What the writer writes to the left half: `keys` keys of `bytes`-byte values, or
/// (ii)'s one key `k0` of short values. And to the right half, by `right` in the same way.
#[derive(Clone, Copy, Debug)]
struct Load {
    keys: u64,
    bytes: usize,
    right: (u64, usize),
    /// Whether the writer forgets a leader that says it has no replica of the range, as a client
    /// does (SHARD.md §3). It does so in [`Shape::Long`] alone: every other shape's runs stay as
    /// they were.
    // D-251
    leaves: bool,
}

/// (ii)'s load: one left key, short values.
const VOTE_LOAD: Load = Load {
    keys: 1,
    bytes: 0,
    right: (1, 0),
    leaves: false,
};
/// What the writer writes in [`Shape::Long`]: the right half has 64 KiB.
// D-251
const LONG_LOAD: Load = Load {
    right: (16, 4 * 1024),
    leaves: true,
    ..VOTE_LOAD
};
/// The snapshot chunk of [`Shape::Long`]: the right half's snapshot is more than 500 of them, and
/// that of any other range about ten.
// D-251
const LONG_CHUNK: usize = 128;

/// What the writer writes in [`Shape::Behind`]: an append that carries one of P's writes is
/// longer than [`placeholder::VOTE_FRAME`], and a request for a vote is not.
// D-251
const BEHIND_LOAD: Load = Load {
    bytes: 1024,
    ..VOTE_LOAD
};
/// (i)'s: sixteen left keys of two KiB each, so P's left half is about two of
/// [`OVERLAP_CHUNK`] and its chunk frames run past [`FRAME_LIMIT`]; R's one key keeps its
/// short values.
// D-110
const OVERLAP_LOAD: Load = Load {
    keys: 16,
    bytes: 2 * 1024,
    ..VOTE_LOAD
};
/// The snapshot threshold: low, so both halves compact past the split within the cut.
pub const SNAPSHOT_THRESHOLD: u64 = 12;
/// How long the cluster runs before the cut: every range elects.
const SETTLE: Duration = Duration::from_secs(2);
/// How long the cut runs before the split is asked.
const BEFORE_SPLIT: Duration = Duration::from_millis(300);
/// How long the split, and then both halves' compactions past it, may take.
const SPLIT_BUDGET: Duration = Duration::from_secs(3);
const COMPACT_BUDGET: Duration = Duration::from_secs(8);
/// The slice the driver advances in while it waits for something.
const SLICE: Duration = Duration::from_millis(50);
/// How long the run goes on after the crashed node restarts.
const AFTER: Duration = Duration::from_secs(4);
/// How long the writer waits for an answer.
const WRITE_WAIT: Duration = Duration::from_millis(80);

/// One node's configuration: the bootstrap nodes named, the four user ranges
/// configuration fixes, and a threshold low enough that both halves compact.
#[must_use]
pub fn server_config(id: u64, range_variants: RangeVariants) -> ServerConfig {
    server_config_of(id, range_variants, Shape::Vote)
}

/// One node's configuration for `shape`: (i)'s snapshot chunk is [`OVERLAP_CHUNK`], and
/// (ii)'s the default.
#[must_use]
pub fn server_config_of(id: u64, range_variants: RangeVariants, shape: Shape) -> ServerConfig {
    server_config_with(id, range_variants, NodeVariants::correct(), shape)
}

/// One node's configuration for `shape` under the node's variants `node` too: the resplit
/// run's pair (D-110, #185's review, NB2).
#[must_use]
pub fn server_config_with(
    id: u64,
    range_variants: RangeVariants,
    node: NodeVariants,
    shape: Shape,
) -> ServerConfig {
    let mut engine = EngineConfig::new(PathBuf::from(DIR));
    engine.memtable_bytes = 16 * 1024;
    engine.segment_bytes = 16 * 1024;
    engine.background_compaction = true;
    ServerConfig {
        id: ServerId(id),
        listen: server_addr(id),
        servers: (1..=NODES).map(|s| (ServerId(s), server_addr(s))).collect(),
        ranges: crate::ranges::ranges(),
        bootstrap: (1..=BOOTSTRAP).map(ServerId).collect(),
        raft: RaftConfig {
            tick_nanos: u64::try_from(TICK.as_nanos()).expect("small"),
            snapshot_threshold: match shape {
                Shape::Behind => u64::MAX,
                _ => SNAPSHOT_THRESHOLD,
            },
            snapshot_chunk: match shape {
                Shape::Overlap | Shape::Resplit => OVERLAP_CHUNK,
                Shape::Long(_) => LONG_CHUNK,
                Shape::Vote | Shape::Behind => RaftConfig::default().snapshot_chunk,
            },
            variants: match shape {
                Shape::Long(variants) => variants,
                _ => Variants::default(),
            },
            ..RaftConfig::default()
        },
        engine,
        inbox_bytes: INBOX_BYTES,
        snapshot_cap: SNAPSHOT_CAP,
        id_block: ID_BLOCK,
        refill_at: REFILL_AT,
        merge_wait: None,
        merge_without: None,
        reads_outstanding: READS_OUTSTANDING,
        lease_reads: true,
        node,
        range_variants,
        rebalance: None,
        trace_rounds: false,
    }
}

/// The simulator: a network that delays and a disk that takes time, and nothing
/// dropped or rotted — the shape's faults are the driver's alone.
#[must_use]
pub fn config(seed: u64) -> SimConfig {
    let mut config = SimConfig::new(seed);
    config.net.p_drop = 0.0;
    config.net.p_duplicate = 0.0;
    config.net.delay_min = Duration::from_millis(1);
    config.net.delay_max = Duration::from_millis(4);
    config.fs.p_durable = 1.0;
    config.fs.p_bitrot = 0.0;
    config.fs.latency_min = Duration::from_micros(100);
    config.fs.latency_max = Duration::from_millis(1);
    config.run_length_hint = SimConfig::run_length_hint_for(
        u32::try_from(NODES + 1).expect("small"),
        SETTLE + BEFORE_SPLIT + SPLIT_BUDGET + COMPACT_BUDGET + election_max() * 10 + AFTER,
    );
    config
}

/// Shape (i)'s simulator: (ii)'s, with its own run length.
// D-110
#[must_use]
pub fn overlap_config(seed: u64) -> SimConfig {
    let mut config = config(seed);
    config.run_length_hint = SimConfig::run_length_hint_for(
        u32::try_from(NODES + 1).expect("small"),
        SETTLE + BEFORE_SPLIT + SPLIT_BUDGET + COMPACT_BUDGET + LIMIT_BUDGET + AFTER_LIFT,
    );
    config
}

/// The resplit run's simulator: (i)'s, with R's split's time in its run length.
// D-110
#[must_use]
pub fn resplit_config(seed: u64) -> SimConfig {
    let mut config = config(seed);
    config.run_length_hint = SimConfig::run_length_hint_for(
        u32::try_from(NODES + 1).expect("small"),
        SETTLE
            + BEFORE_SPLIT
            + SPLIT_BUDGET
            + COMPACT_BUDGET
            + LIMIT_BUDGET
            + SPLIT_BUDGET
            + AFTER_LIFT,
    );
    config
}

/// What one run of shape (i) or (ii) built and traced.
#[derive(Clone, Debug)]
pub struct Report {
    /// The shape.
    pub shape: Shape,
    /// The seed.
    pub seed: u64,
    /// The range layer's variants the nodes ran.
    pub range_variants: RangeVariants,
    /// The run's trace.
    pub records: Vec<TraceRecord>,
    /// What the moirae export needs besides [`Report::records`] (D-052).
    pub run: RunHeader,
    /// The follower of P cut off across the split.
    pub x: u64,
    /// R's leader at the heal, crashed there.
    pub crashed: Option<u64>,
    /// The split: its index and the right half's id.
    pub split: Option<(u64, u64)>,
    /// When the cut began and when it healed.
    pub cut: Instant,
    /// When the cut healed, if the shape got that far: in (i), under the limit.
    pub healed: Option<Instant>,
    /// In (i), when the frame-length limit toward `x` was lifted.
    pub lifted: Option<Instant>,
    /// In the resplit run, R's own split while the limit held: its index and R′, its
    /// right half.
    pub resplit: Option<(u64, u64)>,
    /// What the driver could not build, if anything.
    pub unbuilt: Option<String>,
}

/// The range of each snapshot chunk a frame carries.
fn chunks_in(payload: &Bytes) -> Vec<u64> {
    crate::raft::messages_of(&payload.clone().into())
        .into_iter()
        .filter(|(_, message)| matches!(message, Message::InstallSnapshot { .. }))
        .map(|(range, _)| range)
        .collect()
}

impl Report {
    /// The trace as moirae JSONL, written when it is asked for (D-052).
    ///
    /// # Panics
    ///
    /// If the trace does not export to moirae v2.
    #[must_use]
    pub fn jsonl(&self) -> String {
        self.run
            .to_moirae(&self.records, &Export::new(&ananke_shard::frame::studio))
            .expect("the split trace exports to moirae v2")
    }

    /// The node of a record, as a server id: a scenario's node ids are its server ids.
    fn node_of(record: &TraceRecord) -> Option<u64> {
        record.node.map(|node| u64::from(node.get()))
    }

    /// The record index at which `x`'s `RangeCreated` of R was traced, if it was.
    #[must_use]
    pub fn x_created_right_at(&self) -> Option<usize> {
        let (_, right) = self.split?;
        self.records.iter().position(|record| {
            Self::node_of(record) == Some(self.x)
                && matches!(&record.event, TraceEvent::RangeCreated { range, .. } if *range == right)
        })
    }

    /// The first pre-vote or vote request of R delivered to `x`, as a record index.
    #[must_use]
    pub fn vote_asked_of_x_at(&self) -> Option<usize> {
        let (_, right) = self.split?;
        let mut payloads: BTreeMap<ananke_env::MessageId, Bytes> = BTreeMap::new();
        for (at, record) in self.records.iter().enumerate() {
            match &record.event {
                TraceEvent::MessageSent { id, payload, .. } => {
                    payloads.insert(*id, payload.bytes().clone());
                }
                TraceEvent::MessageDelivered { id, to, .. }
                    if crate::raft::server_of(*to) == Some(self.x) =>
                {
                    let Some(payload) = payloads.get(id) else {
                        continue;
                    };
                    if crate::raft::messages_of(&payload.clone().into())
                        .into_iter()
                        .any(|(range, message)| {
                            range == right
                                && matches!(
                                    message,
                                    Message::PreVote { .. } | Message::RequestVote { .. }
                                )
                        })
                    {
                        return Some(at);
                    }
                }
                _ => {}
            }
        }
        None
    }

    /// The largest frame carrying a chunk of `range`'s snapshot sent toward `x`, in bytes:
    /// what (i)'s frame-length limit is measured against (D-110).
    #[must_use]
    pub fn largest_chunk_frame_to_x(&self, range: u64) -> Option<usize> {
        self.records
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::MessageSent { to, payload, .. }
                    if crate::raft::server_of(*to) == Some(self.x)
                        && chunks_in(payload.bytes()).contains(&range) =>
                {
                    Some(payload.wire_len())
                }
                _ => None,
            })
            .max()
    }

    /// Shape (i)'s mechanism, per seed: while the limit held, a chunk of R's stream was
    /// delivered to `x`, and a chunk of P's stream to `x` was dropped as oversized
    /// (SHARD.md §12, Stage C's exit). Counted as (R's chunks delivered, P's chunks
    /// dropped as oversized).
    #[must_use]
    pub fn limited_chunks(&self) -> (usize, usize) {
        let (Some((_, right)), Some(healed), Some(lifted)) = (self.split, self.healed, self.lifted)
        else {
            return (0, 0);
        };
        let mut payloads: BTreeMap<ananke_env::MessageId, Bytes> = BTreeMap::new();
        let (mut delivered, mut dropped) = (0, 0);
        for record in &self.records {
            match &record.event {
                TraceEvent::MessageSent { id, payload, .. } => {
                    payloads.insert(*id, payload.bytes().clone());
                }
                TraceEvent::MessageDelivered { id, to, .. }
                    if record.at >= healed
                        && record.at < lifted
                        && crate::raft::server_of(*to) == Some(self.x)
                        && payloads
                            .get(id)
                            .is_some_and(|payload| chunks_in(payload).contains(&right)) =>
                {
                    delivered += 1;
                }
                TraceEvent::MessageDropped {
                    id,
                    to,
                    reason: ananke_env::DropReason::Oversized,
                    ..
                } if record.at >= healed
                    && record.at < lifted
                    && crate::raft::server_of(*to) == Some(self.x)
                    && payloads
                        .get(id)
                        .is_some_and(|payload| chunks_in(payload).contains(&PARENT)) =>
                {
                    dropped += 1;
                }
                _ => {}
            }
        }
        (delivered, dropped)
    }

    /// `x`'s refusals of R's install for overlap, as record indices (`RaftSnapshotStartOver
    /// { reason: overlaps }` on `x` for R).
    #[must_use]
    pub fn overlap_refusals(&self) -> Vec<usize> {
        let Some((_, right)) = self.split else {
            return Vec::new();
        };
        self.records
            .iter()
            .enumerate()
            .filter(|(_, record)| {
                Self::node_of(record) == Some(self.x)
                    && matches!(&record.event, TraceEvent::RaftSnapshotStartOver {
                        range, reason: ananke_env::StartOver::Overlaps, ..
                    } if *range == right)
            })
            .map(|(at, _)| at)
            .collect()
    }

    /// The record index of `x`'s P's first install at or past the split's index.
    #[must_use]
    pub fn x_parent_installed_at(&self) -> Option<usize> {
        let (index, _) = self.split?;
        self.records.iter().position(|record| {
            matches!(&record.event, TraceEvent::RaftSnapshot {
                server, range, last_index, taken: false, ..
            } if *server == self.x && *range == PARENT && *last_index >= index)
        })
    }

    /// The record index at which check 8's overlap clause first trips, folded one record
    /// at a time: under `SnapshotOverlapsReplica`, `x`'s `RangeCreated { cause: snapshot }`
    /// of R while its P still covers R's span (SHARD.md §10).
    #[must_use]
    pub fn overlap_tripped_at(&self) -> Option<usize> {
        let mut owners = ananke_shard::invariants::OneOwnerPerKey::default();
        self.records.iter().position(|record| {
            owners.push(record);
            owners.overlap_verdict().is_err()
        })
    }

    /// Every leader's wait after an overlap refusal of R toward `x` (D-110): each
    /// `RaftSnapshotOverlapped` of R toward `x` with the `RaftSnapshotRestream` that
    /// ended it, as (refused at, restreamed at, retake), and the next stream that leader
    /// opened toward `x` for R, if any, which must not precede the wait's end.
    ///
    /// # Errors
    ///
    /// A wait shorter than a minimum election timeout, a stream opened inside one, or a
    /// wait that never ended though the run went on past it.
    pub fn waits(&self) -> Result<Vec<(Instant, Instant, bool)>, String> {
        let seed = self.seed;
        let Some((_, right)) = self.split else {
            return Ok(Vec::new());
        };
        let to = self.x;
        let min = crate::raft::ELECTION_MIN;
        let mut open: BTreeMap<u64, Instant> = BTreeMap::new();
        let mut waits = Vec::new();
        for record in &self.records {
            match &record.event {
                TraceEvent::RaftSnapshotOverlapped {
                    server,
                    range,
                    to: from,
                    ..
                } if *range == right && *from == to => {
                    open.insert(*server, record.at);
                }
                TraceEvent::RaftSnapshotRestream {
                    server,
                    range,
                    to: from,
                    retake,
                } if *range == right && *from == to => {
                    let Some(refused) = open.remove(server) else {
                        return Err(format!(
                            "seed {seed}: server {server} restreamed R to {to} with no \
                             overlap refusal to end"
                        ));
                    };
                    if record.at.duration_since(refused) < min {
                        return Err(format!(
                            "seed {seed}: server {server} waited {:?} after an overlap \
                             refusal of R by {to}, under a minimum election timeout",
                            record.at.duration_since(refused)
                        ));
                    }
                    waits.push((refused, record.at, *retake));
                }
                TraceEvent::RaftSnapshotStreams {
                    server,
                    range,
                    to: from,
                    ..
                } if *range == right && *from == to && open.contains_key(server) => {
                    return Err(format!(
                        "seed {seed}: server {server} opened a stream of R to {to} inside its \
                         wait after an overlap refusal"
                    ));
                }
                TraceEvent::NodeCrashed { node } => {
                    open.remove(&u64::from(node.get()));
                }
                _ => {}
            }
        }
        let end = self.records.last().map(|record| record.at);
        if let (Some((server, refused)), Some(end)) = (open.iter().next(), end)
            && end.duration_since(*refused) > min * 2
        {
            return Err(format!(
                "seed {seed}: server {server}'s wait after its overlap refusal of R by {to} at \
                 {refused:?} never ended"
            ));
        }
        Ok(waits)
    }

    /// The premise shapes (i) and (ii) share, per seed: `x` applied no split of P, `x`'s P
    /// was installed at or past the split's index, and `x` created R, where it did, by a
    /// snapshot alone.
    ///
    /// # Errors
    ///
    /// Which of the three did not hold, with the seed.
    pub fn premise(&self) -> Result<(), String> {
        let (seed, x, shape) = (self.seed, self.x, self.shape.name());
        let Some((index, right)) = self.split else {
            return Err(format!(
                "seed {seed}: P never split, so there is no premise"
            ));
        };
        let on_x = |record: &&TraceRecord| Self::node_of(record) == Some(x);
        if self.records.iter().filter(on_x).any(|record| {
            matches!(&record.event, TraceEvent::RangeSplit { range, .. } if *range == PARENT)
        }) {
            return Err(format!(
                "seed {seed}: node {x} applied P's split at {index} by its log, where shape \
                 {shape} has its P reach past the split only by P's post-split snapshot"
            ));
        }
        let installed = self.records.iter().any(|record| {
            matches!(&record.event, TraceEvent::RaftSnapshot {
                server, range, last_index, taken: false, ..
            } if *server == x && *range == PARENT && *last_index >= index)
        });
        if !installed {
            return Err(format!(
                "seed {seed}: node {x}'s P was never installed at or past the split's index \
                 {index}, so nothing says how it got past the split, if it did"
            ));
        }
        let causes: Vec<ananke_env::RangeCause> = self
            .records
            .iter()
            .filter(on_x)
            .filter_map(|record| match &record.event {
                TraceEvent::RangeCreated { range, cause, .. } if *range == right => Some(*cause),
                _ => None,
            })
            .collect();
        if causes
            .iter()
            .any(|cause| *cause != ananke_env::RangeCause::Snapshot)
        {
            return Err(format!(
                "seed {seed}: node {x} created the right half {right} by {causes:?}, where \
                 shape {shape} has it hold no R but one a snapshot gave it"
            ));
        }
        Ok(())
    }

    /// Every `RaftServerFailed` of the run.
    #[must_use]
    pub fn failures(&self) -> Vec<String> {
        failures_of(&self.records)
    }

    /// The shape, per seed (SHARD.md §12, Stage C's exit): built, its premise held, and
    /// a pre-vote or vote request of R reached `x` before `x`'s `RangeCreated` of R.
    ///
    /// The premise is that `x`'s P reaches past `s` only by P's post-split snapshot,
    /// which creates no R, so that `x` holds no R of its own. The driver's wait for P's
    /// leader to compact past `s` aims at it, and these three say it was reached: no
    /// `RangeSplit` of P traced on `x`, which a log that carried `s` to `x` would have
    /// traced with R's `RangeCreated { cause: split }`; an install of P on `x` at or
    /// past `s`; and every creation of R on `x` a snapshot's. A schedule that let `x`
    /// take `s` by its log after all — P's leadership moving at the heal to a replica
    /// that had not compacted — fails here rather than passing whenever the vote request
    /// happened to arrive first (#174's review, N2).
    ///
    /// # Errors
    ///
    /// What was not built or not reached, with the seed.
    pub fn shape(&self) -> Result<(), String> {
        let seed = self.seed;
        if matches!(self.shape, Shape::Overlap | Shape::Resplit) {
            return self.overlap_shape();
        }
        if let Some(why) = &self.unbuilt {
            return Err(format!("seed {seed}: shape (ii) was not built: {why}"));
        }
        self.premise()?;
        let asked = self.vote_asked_of_x_at().ok_or_else(|| {
            format!(
                "seed {seed}: no pre-vote or vote request of the right half reached node {}",
                self.x
            )
        })?;
        if let Some(created) = self.x_created_right_at()
            && created < asked
        {
            return Err(format!(
                "seed {seed}: node {} created the right half before any pre-vote or vote \
                 request of it reached it",
                self.x
            ));
        }
        Ok(())
    }

    /// Shape (i), per seed (SHARD.md §12, Stage C's exit): built, (ii)'s premise held —
    /// `x`'s P got past the split by P's snapshot alone and `x` made R only by a
    /// snapshot — and while the limit held a chunk of R's stream reached `x` while a
    /// chunk of P's was dropped as oversized.
    ///
    /// # Errors
    ///
    /// What was not built or not reached, with the seed.
    // D-110
    pub fn overlap_shape(&self) -> Result<(), String> {
        let seed = self.seed;
        if let Some(why) = &self.unbuilt {
            return Err(format!(
                "seed {seed}: shape {} was not built: {why}",
                self.shape.name()
            ));
        }
        self.premise()?;
        let (delivered, dropped) = self.limited_chunks();
        if delivered == 0 || dropped == 0 {
            return Err(format!(
                "seed {seed}: while the limit of {FRAME_LIMIT} bytes held toward node {}, \
                 {delivered} chunks of R's stream reached it and {dropped} of P's were dropped \
                 as oversized, where shape {} needs one of each",
                self.x,
                self.shape.name()
            ));
        }
        Ok(())
    }

    /// The run's verdict: checks 1 to 4, the range layer's folds (checks 7 to 20), and
    /// no node stopped.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    pub fn check(&self) -> Result<(), String> {
        checked(self.seed, &self.records, None)
    }
}

/// Every `RaftServerFailed` of `records`.
fn failures_of(records: &[TraceRecord]) -> Vec<String> {
    records
        .iter()
        .filter_map(|record| match &record.event {
            TraceEvent::RaftServerFailed { server, reason } => {
                Some(format!("server {server}: {reason}"))
            }
            _ => None,
        })
        .collect()
}

/// A run's verdict, the file's one and `sim/merge.rs`'s: checks 1 to 4, the range layer's folds
/// (checks 7 to 26, check 15 among them), no node stopped, and no vote after a loss.
///
/// `shrunk` is the range that the run's operator leaves with two voters on purpose, if it does. Check 15
/// has to name that change then, and is asked of every other range as ever.
// D-285: check 15.
pub(crate) fn checked(
    seed: u64,
    records: &[TraceRecord],
    shrunk: Option<u64>,
) -> Result<(), String> {
    if let Some(failed) = failures_of(records).first() {
        return Err(format!("seed {seed}: a node stopped: {failed}"));
    }
    // D-266
    if let Err(violation) = crate::manifests_behind_the_log(records) {
        return Err(format!("seed {seed}: {violation}"));
    }
    if let Err(violation) = crate::raft_checks(records, BOOTSTRAP, Variants::default()) {
        return Err(format!("seed {seed}: {violation}"));
    }
    let layer = match shrunk {
        None => ananke_shard::invariants::all_for_moves(records),
        Some(range) => ananke_shard::invariants::all(records)
            .and_then(|()| names_the_change_alone(records, range)),
    };
    if let Err(violation) = layer {
        return Err(format!("seed {seed}: {violation}"));
    }
    // D-212
    invariants::no_vote_after_a_loss(crate::traced(records))
        .map_err(|violation| format!("seed {seed}: {violation}"))
}

/// Check 15 on a run whose operator leaves `range` with two voters on purpose: it names the joint entry of
/// that change, and nothing where the configurations of `range` are left out.
// D-285
fn names_the_change_alone(records: &[TraceRecord], range: u64) -> Result<(), String> {
    let asked = |with: bool| {
        let mut checker = Checker::for_moves();
        for record in records {
            let own =
                matches!(record.event, TraceEvent::RaftConfig { range: of, .. } if of == range);
            if with || !own {
                checker.push(record);
            }
        }
        checker.verdict_of(Fold::ReplicationFactor)
    };
    asked(false)?;
    let named = format!("of range {range} holds 3 voters, new Some(2),");
    match asked(true) {
        Err(what) if what.contains(&named) => Ok(()),
        said => Err(format!(
            "check 15 does not name the change of range {range} to two voters: {said:?}"
        )),
    }
}

/// The range a key is in, and its generation, as the writer last learnt them.
type Routes = Arc<Mutex<BTreeMap<Bytes, (u64, u64)>>>;

/// Set when the writer is to write the left half alone: the resplit run leaves R idle
/// from the heal, so R's record stays its checkpoint from before R's own split.
type RightOff = Arc<Mutex<bool>>;

/// The writer: puts to the left half's key and the right half's in turn, so both halves
/// of P go on taking entries and compact past the split. It routes by what a
/// `RangeMismatch` tells it and follows `NotLeader`, and keeps nothing else. A server that says it
/// has no replica is asked again, but where [`Load::leaves`] is set.
async fn writer<E: Environment>(env: E, routes: Routes, load: Load, right_off: RightOff) {
    let Ok(sock) = env.net().bind(client_addr(1)).await else {
        return;
    };
    let mut leaders: BTreeMap<u64, u64> = BTreeMap::new();
    let mut seq = 0u64;
    let mut round = 0u64;
    loop {
        // (ii)'s one left key, or (i)'s `k0-00` to `k0-15` in turn.
        let in_turn = |key: &str, keys: u64| match keys {
            1 => key.to_string(),
            _ => format!("{key}-{:02}", round % keys),
        };
        let left = in_turn(LEFT_KEY, load.keys);
        let right = in_turn(RIGHT_KEY, load.right.0);
        round += 1;
        for (key, bytes) in [(&left, load.bytes), (&right, load.right.1)] {
            if *key == right && *lock(&right_off) {
                continue;
            }
            let key = Bytes::copy_from_slice(key.as_bytes());
            let (range, generation) = lock(&routes)
                .get(&key)
                .copied()
                .unwrap_or((PARENT, FIRST_GENERATION));
            seq += 1;
            let target = leaders
                .get(&range)
                .copied()
                .unwrap_or_else(|| 1 + env.rng().below(BOOTSTRAP));
            let request = RangedRequest {
                generation,
                range: RangeId(range),
                request: Request {
                    client: 1,
                    seq,
                    command: Command::Put {
                        key: key.clone(),
                        value: value(seq, bytes),
                    },
                },
            };
            let _ = sock.send(server_addr(target), request.encode()).await;
            let deadline = env.clock().now() + WRITE_WAIT;
            loop {
                let recv = pin!(sock.recv());
                let timer = pin!(env.clock().sleep_until(deadline));
                let bytes = match race(&env, recv, timer).await {
                    Either::Left(Ok((_, bytes))) => bytes,
                    Either::Left(Err(_)) | Either::Right(()) => {
                        leaders.remove(&range);
                        break;
                    }
                };
                let Ok(answer) = RangedResponse::decode(bytes) else {
                    continue;
                };
                if answer.response.seq != seq {
                    continue;
                }
                match answer.response.reply {
                    Reply::NotLeader { leader: Some(who) } => {
                        leaders.insert(range, who.0);
                    }
                    Reply::NotLeader { leader: None } => {
                        leaders.remove(&range);
                    }
                    Reply::RangeMismatch { descriptors } => {
                        let encoded = user_key(&key);
                        let named: Vec<_> = descriptors
                            .iter()
                            .filter_map(|bytes| RangeDescriptor::decode(bytes.clone()).ok())
                            .collect();
                        // A replica names its own range, and a node without one never does.
                        if load.leaves && named.iter().all(|d| d.range.get() != range) {
                            leaders.remove(&range);
                        }
                        if let Some(owner) = named
                            .into_iter()
                            .filter(|d| d.start <= encoded && encoded < d.end)
                            .max_by_key(|d| d.generation)
                        {
                            lock(&routes)
                                .insert(key.clone(), (owner.range.get(), owner.generation));
                        }
                    }
                    Reply::Outcome(_) => {
                        leaders.insert(range, target);
                    }
                }
                break;
            }
            env.clock().sleep(Duration::from_millis(5)).await;
        }
    }
}

/// The writer's value for `seq`: `v{seq}`, padded to `bytes` where the load asks for
/// more.
fn value(seq: u64, bytes: usize) -> Bytes {
    let mut value = format!("v{seq}").into_bytes();
    if value.len() < bytes {
        value.resize(bytes, b'.');
    }
    Bytes::from(value)
}

fn lock<T>(what: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    what.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The operator's split of P at [`SPLIT_KEY`], asked of `target` and following
/// `NotLeader` round the bootstrap nodes; it records nothing, since the trace says
/// whether the split took effect.
async fn split<E: Environment>(env: E, target: u64) {
    split_range(env, target, (PARENT, FIRST_GENERATION), SPLIT_KEY, 1).await;
}

/// The operator's split of `range`, at `generation`, at `key`, from the admin address of
/// client `admin`, asked of `target` and following `NotLeader` round the bootstrap nodes.
async fn split_range<E: Environment>(
    env: E,
    mut target: u64,
    (range, generation): (u64, u64),
    key: &'static str,
    admin: u64,
) {
    let Ok(sock) = env.net().bind(admin_addr(admin)).await else {
        return;
    };
    for _ in 0..BOOTSTRAP * 4 {
        let request = RangedRequest {
            generation,
            range: RangeId(range),
            request: Request {
                client: u64::MAX >> 2,
                seq: 1,
                command: Command::Split {
                    key: Bytes::from(key),
                    right: 0,
                },
            },
        };
        if sock
            .send(server_addr(target), request.encode())
            .await
            .is_err()
        {
            return;
        }
        let recv = pin!(sock.recv());
        let timer = pin!(env.clock().sleep(Duration::from_millis(300)));
        let Either::Left(Ok((_, bytes))) = race(&env, recv, timer).await else {
            target = target % BOOTSTRAP + 1;
            continue;
        };
        let Ok(answer) = RangedResponse::decode(bytes) else {
            continue;
        };
        match answer.response.reply {
            Reply::NotLeader { leader: Some(who) } => target = who.0,
            Reply::NotLeader { leader: None } => {
                env.clock().sleep(Duration::from_millis(50)).await;
                target = target % BOOTSTRAP + 1;
            }
            Reply::Outcome(Outcome::Done) | Reply::Outcome(_) | Reply::RangeMismatch { .. } => {
                return;
            }
        }
    }
}

/// The latest leader `records` name for `range`, by term.
fn leader_of(records: &[TraceRecord], range: u64) -> Option<u64> {
    leader_and_term(records, range).map(|(server, _)| server)
}

/// The latest leader `records` name for `range`, by term, with that term.
fn leader_and_term(records: &[TraceRecord], range: u64) -> Option<(u64, u64)> {
    records
        .iter()
        .filter_map(|record| match &record.event {
            TraceEvent::RaftLeader {
                server,
                range: led,
                term,
                ..
            } if *led == range => Some((*term, *server)),
            _ => None,
        })
        .max()
        .map(|(term, server)| (server, term))
}

/// The split of P the trace names, by its first `RangeSplit`: (index, right half).
fn split_of(records: &[TraceRecord]) -> Option<(u64, u64)> {
    split_named(records, PARENT, SPLIT_KEY)
}

/// The split of `of` at `at` the trace names, by its first `RangeSplit`: (index, right
/// half).
fn split_named(records: &[TraceRecord], of: u64, at: &str) -> Option<(u64, u64)> {
    records.iter().find_map(|record| match &record.event {
        TraceEvent::RangeSplit {
            range,
            right,
            index,
            key,
        } if *range == of && user_key_of(key) == Some(at.as_bytes()) => Some((*index, *right)),
        _ => None,
    })
}

/// Whether some replica of `range` compacted its log past `index`, or, with `by`, that
/// replica on server `by`.
fn compacted_past(records: &[TraceRecord], range: u64, index: u64, by: Option<u64>) -> bool {
    records.iter().any(|record| {
        matches!(&record.event, TraceEvent::RaftCompacted { server, range: of, through }
            if *of == range && *through > index && by.is_none_or(|by| by == *server))
    })
}

/// What the shapes share: four nodes, the writer, `x` cut off before P's split, and the
/// split and both halves' compactions past it, run; the shape's own heal follows. An
/// `Err` from [`prefix`] is the report of a run whose shared part was not built, saying
/// why.
struct Prefix {
    sim: Sim,
    nodes: Vec<NodeId>,
    /// The writer's and the operator's node.
    client: NodeId,
    /// The writer's switch for the right half's key.
    right_off: RightOff,
    report: Report,
}

/// Builds the shared part of `shape` for `seed` up to the first apply of P's split, with `x` cut
/// off since [`BEFORE_SPLIT`] before the split was asked for.
fn cut_and_split(
    seed: u64,
    range_variants: RangeVariants,
    node: NodeVariants,
    shape: Shape,
) -> Result<Prefix, Box<Report>> {
    let (config, load, stream) = match shape {
        Shape::Overlap => (overlap_config(seed), OVERLAP_LOAD, "split-overlap"),
        Shape::Resplit => (resplit_config(seed), OVERLAP_LOAD, "split-resplit"),
        Shape::Vote => (config(seed), VOTE_LOAD, "split-vote"),
        Shape::Behind => (config(seed), BEHIND_LOAD, "split-behind"),
        Shape::Long(_) => (config(seed), LONG_LOAD, "split-long"),
    };
    let mut sim = Sim::with_panic_decoder(config, &ananke_shard::frame::studio);
    let nodes: Vec<NodeId> = (0..NODES).map(|_| sim.add_node()).collect();
    let client = sim.add_node();
    for id in 1..=NODES {
        spawn(
            &sim,
            nodes[id as usize - 1],
            id,
            (range_variants, node),
            shape,
        );
    }
    let routes: Routes = Arc::default();
    let right_off: RightOff = Arc::default();
    {
        let env = sim.env(client);
        let inner = env.clone();
        env.spawn(
            "writer",
            writer(inner, routes.clone(), load, right_off.clone()),
        );
    }
    sim.run_for(SETTLE);
    let mut draw = moirae_sched::stream(seed, stream);
    let leader = leader_of(&sim.trace(), PARENT).unwrap_or(1);
    // x: a follower of P, drawn from the two bootstrap nodes that do not lead it.
    let followers: Vec<u64> = (1..=BOOTSTRAP).filter(|id| *id != leader).collect();
    let x = followers[usize::try_from(draw.below(followers.len() as u64)).expect("small")];
    let others: Vec<NodeId> = (1..=NODES)
        .filter(|id| *id != x)
        .map(|id| nodes[id as usize - 1])
        .chain([client])
        .collect();
    sim.partition(&[nodes[x as usize - 1]], &others);
    let cut = sim.now();
    let mut report = Report {
        shape,
        seed,
        range_variants,
        records: Vec::new(),
        run: sim.run_header(),
        x,
        crashed: None,
        split: None,
        cut,
        healed: None,
        lifted: None,
        resplit: None,
        unbuilt: None,
    };
    sim.run_for(BEFORE_SPLIT);
    {
        let env = sim.env(client);
        let inner = env.clone();
        env.spawn("split", split(inner, leader));
    }
    let deadline = sim.now() + SPLIT_BUDGET;
    while split_of(&sim.trace()).is_none() && sim.now() < deadline {
        sim.run_for(SLICE);
    }
    let Some((index, right)) = split_of(&sim.trace()) else {
        report.unbuilt = Some(format!("P never split within {SPLIT_BUDGET:?}"));
        report.records = sim.trace();
        return Err(Box::new(report));
    };
    report.split = Some((index, right));
    Ok(Prefix {
        sim,
        nodes,
        client,
        right_off,
        report,
    })
}

/// Builds the shared part of `shape` for `seed`: [`cut_and_split`], and then P's leader and R have
/// compacted past the split.
fn prefix(
    seed: u64,
    range_variants: RangeVariants,
    node: NodeVariants,
    shape: Shape,
) -> Result<Prefix, Box<Report>> {
    let mut built = cut_and_split(seed, range_variants, node, shape)?;
    let (index, right) = built.report.split.expect("P has split");
    let Prefix { sim, report, .. } = &mut built;
    let deadline = sim.now() + COMPACT_BUDGET;
    loop {
        let records = sim.trace();
        // P's compaction is its leader's, which is the replica that feeds `x` at the
        // heal: a follower's would leave the leader able to send `x` the split's entry
        // by its log (#174's review, N2). R's is any replica's, since `x` holds no R.
        let leader = leader_of(&records, PARENT);
        if leader.is_some_and(|leader| compacted_past(&records, PARENT, index, Some(leader)))
            && compacted_past(&records, right, index, None)
        {
            break;
        }
        if sim.now() >= deadline {
            report.unbuilt = Some(format!(
                "P's leader and R did not both compact past {index} within {COMPACT_BUDGET:?}"
            ));
            report.records = records;
            return Err(Box::new(report.clone()));
        }
        sim.run_for(SLICE);
    }
    Ok(built)
}

/// Runs shape (ii) for `seed` under `range_variants`.
#[must_use]
pub fn run(seed: u64, range_variants: RangeVariants) -> Report {
    let Prefix {
        mut sim,
        nodes,
        mut report,
        ..
    } = match prefix(seed, range_variants, NodeVariants::correct(), Shape::Vote) {
        Ok(prefix) => prefix,
        Err(report) => return *report,
    };
    let (x, right) = (report.x, report.split.map_or(0, |(_, right)| right));
    let Some(crashed) = leader_of(&sim.trace(), right) else {
        report.unbuilt = Some(format!("the right half {right} had no leader at the heal"));
        report.records = sim.trace();
        return report;
    };
    report.crashed = Some(crashed);
    // The heal: R's leader crashed, x's links to the third node healed, its links to the
    // crashed node staying cut until the run ends.
    let (at_x, at_crashed) = (nodes[x as usize - 1], nodes[crashed as usize - 1]);
    sim.crash(at_crashed);
    sim.heal();
    sim.block(at_x, at_crashed);
    sim.block(at_crashed, at_x);
    report.healed = Some(sim.now());
    sim.run_for(election_max() * 10);
    sim.restart(at_crashed);
    spawn(
        &sim,
        at_crashed,
        crashed,
        (range_variants, NodeVariants::correct()),
        Shape::Vote,
    );
    sim.run_for(AFTER);
    report.records = sim.trace();
    report
}

/// Whether `records` show, on `x`, a refusal of R's install for overlap or a creation of
/// R: the first answer `x`'s node gives R's stream under the limit.
fn x_answered_right(records: &[TraceRecord], x: u64, right: u64) -> bool {
    records.iter().any(|record| {
        record.node.map(|node| u64::from(node.get())) == Some(x)
            && match &record.event {
                TraceEvent::RaftSnapshotStartOver {
                    range,
                    reason: ananke_env::StartOver::Overlaps,
                    ..
                } => *range == right,
                TraceEvent::RangeCreated { range, .. } => *range == right,
                _ => false,
            }
    })
}

/// Whether `records` show a wait after an overlap refusal of R by `x` ended: a
/// `RaftSnapshotRestream` of R toward `x`.
fn restreamed_to(records: &[TraceRecord], x: u64, right: u64) -> bool {
    records.iter().any(|record| {
        matches!(&record.event, TraceEvent::RaftSnapshotRestream { range, to, .. }
            if *range == right && *to == x)
    })
}

/// Runs shape (i) for `seed` under `range_variants`.
// D-110
#[must_use]
pub fn run_overlap(seed: u64, range_variants: RangeVariants) -> Report {
    let Prefix {
        mut sim,
        nodes,
        mut report,
        ..
    } = match prefix(
        seed,
        range_variants,
        NodeVariants::correct(),
        Shape::Overlap,
    ) {
        Ok(prefix) => prefix,
        Err(report) => return *report,
    };
    let (x, right) = (report.x, report.split.map_or(0, |(_, right)| right));
    // The heal, under a frame-length limit on every link toward `x`.
    let at_x = nodes[x as usize - 1];
    sim.heal();
    for id in (1..=NODES).filter(|id| *id != x) {
        sim.limit_frames(nodes[id as usize - 1], at_x, FRAME_LIMIT);
    }
    report.healed = Some(sim.now());
    let deadline = sim.now() + LIMIT_BUDGET;
    while !x_answered_right(&sim.trace(), x, right) {
        if sim.now() >= deadline {
            report.unbuilt = Some(format!(
                "node {x} neither refused nor installed R's snapshot within {LIMIT_BUDGET:?} \
                 of the limited heal"
            ));
            report.records = sim.trace();
            return report;
        }
        sim.run_for(SLICE);
    }
    sim.run_for(OVERLAP_HOLD);
    sim.heal();
    report.lifted = Some(sim.now());
    sim.run_for(AFTER_LIFT);
    report.records = sim.trace();
    report
}

/// Runs shape (i) with R split again while the limit holds, for `seed` under the node's
/// variants `node` (D-110; #180's review, B1; #185's review, NB1 and NB2): the
/// overlap rule's fresh take.
///
/// (i)'s prefix and limited heal, R left idle from the heal, so its record stays the
/// checkpoint it took before the heal. Once a wait after `x`'s refusal of R has ended —
/// in no fresh take, R having split nothing since its take — R's leader is asked to
/// split R at [`RESPLIT_KEY`]. A stream of that checkpoint, refused after the split, is
/// of a checkpoint from before R's last split, so its wait ends in a fresh take, of
/// `[k1, k15)`; the take's own stream, refused in turn, ends its wait in none. The limit
/// holds [`OVERLAP_HOLD`] past R's split and is lifted: `x`'s P moves off R's span, and
/// `x` makes R over `[k1, k15)` and R′ over `[k15, k2)`, each by a snapshot. Under
/// `NodeVariant::RetakeNeverAfterOverlap` the leader streams the refused checkpoint again
/// instead, offering `x` R over `[k1, k2)`: where R′ reaches `x` first, that overlaps R′
/// there for as long as R stays idle, and `x` never makes R.
// D-110
#[must_use]
pub fn run_overlap_resplit(seed: u64, node: NodeVariants) -> Report {
    let range_variants = RangeVariants::correct();
    let Prefix {
        mut sim,
        nodes,
        client,
        right_off,
        mut report,
    } = match prefix(seed, range_variants, node, Shape::Resplit) {
        Ok(prefix) => prefix,
        Err(report) => return *report,
    };
    let (x, right) = (report.x, report.split.map_or(0, |(_, right)| right));
    let at_x = nodes[x as usize - 1];
    sim.heal();
    for id in (1..=NODES).filter(|id| *id != x) {
        sim.limit_frames(nodes[id as usize - 1], at_x, FRAME_LIMIT);
    }
    *lock(&right_off) = true;
    report.healed = Some(sim.now());
    // R's split is asked once one wait after a refusal of R by `x` has ended, so a wait
    // ends before the split as well as after it, and the run sees both answers of the
    // decision (#185's review, NB1).
    let deadline = sim.now() + LIMIT_BUDGET;
    while !restreamed_to(&sim.trace(), x, right) {
        if sim.now() >= deadline {
            report.unbuilt = Some(format!(
                "no wait after a refusal of R by node {x} ended within {LIMIT_BUDGET:?} of \
                 the limited heal"
            ));
            report.records = sim.trace();
            return report;
        }
        sim.run_for(SLICE);
    }
    let target = leader_of(&sim.trace(), right).unwrap_or(1);
    {
        let env = sim.env(client);
        let inner = env.clone();
        env.spawn(
            "split-right",
            split_range(inner, target, (right, FIRST_GENERATION + 1), RESPLIT_KEY, 2),
        );
    }
    let deadline = sim.now() + SPLIT_BUDGET;
    while split_named(&sim.trace(), right, RESPLIT_KEY).is_none() {
        if sim.now() >= deadline {
            report.unbuilt = Some(format!(
                "R never split at {RESPLIT_KEY} within {SPLIT_BUDGET:?} under the limit"
            ));
            report.records = sim.trace();
            return report;
        }
        sim.run_for(SLICE);
    }
    report.resplit = split_named(&sim.trace(), right, RESPLIT_KEY);
    sim.run_for(OVERLAP_HOLD);
    sim.heal();
    report.lifted = Some(sim.now());
    sim.run_for(AFTER_LIFT);
    report.records = sim.trace();
    report
}

/// A follower of P cut off from its first start, until P's leader has compacted, and then
/// healed: its P holds the descriptor its bootstrap wrote and has applied nothing when P's
/// snapshot reaches it, so the install lands on an empty replica that is initialised and
/// creates nothing (SHARD.md §8; D-116 §4). No split is asked and no limit put on:
/// [`Report::split`] stays `None`, and [`Report::x`] is the follower, a draw on stream
/// `split-cut` from the bootstrap nodes.
// D-116
#[must_use]
pub fn run_cut_from_the_start(seed: u64) -> Report {
    let range_variants = RangeVariants::correct();
    let mut sim = Sim::with_panic_decoder(config(seed), &ananke_shard::frame::studio);
    let nodes: Vec<NodeId> = (0..NODES).map(|_| sim.add_node()).collect();
    let client = sim.add_node();
    let mut draw = moirae_sched::stream(seed, "split-cut");
    let x = 1 + draw.below(BOOTSTRAP);
    let others: Vec<NodeId> = (1..=NODES)
        .filter(|id| *id != x)
        .map(|id| nodes[id as usize - 1])
        .chain([client])
        .collect();
    sim.partition(&[nodes[x as usize - 1]], &others);
    let cut = sim.now();
    for id in 1..=NODES {
        spawn(
            &sim,
            nodes[id as usize - 1],
            id,
            (range_variants, NodeVariants::correct()),
            Shape::Vote,
        );
    }
    let routes: Routes = Arc::default();
    let right_off: RightOff = Arc::default();
    {
        let env = sim.env(client);
        let inner = env.clone();
        env.spawn("writer", writer(inner, routes, VOTE_LOAD, right_off));
    }
    let mut report = Report {
        shape: Shape::Vote,
        seed,
        range_variants,
        records: Vec::new(),
        run: sim.run_header(),
        x,
        crashed: None,
        split: None,
        cut,
        healed: None,
        lifted: None,
        resplit: None,
        unbuilt: None,
    };
    let budget = SETTLE + COMPACT_BUDGET;
    let deadline = sim.now() + budget;
    loop {
        let records = sim.trace();
        if leader_of(&records, PARENT)
            .is_some_and(|leader| compacted_past(&records, PARENT, 0, Some(leader)))
        {
            break;
        }
        if sim.now() >= deadline {
            report.unbuilt = Some(format!("P's leader did not compact within {budget:?}"));
            report.records = records;
            return report;
        }
        sim.run_for(SLICE);
    }
    sim.heal();
    report.healed = Some(sim.now());
    sim.run_for(AFTER);
    report.records = sim.trace();
    report
}

/// The late-copy run's client process: the sweep's first client at its first incarnation,
/// and the one process whose operations the run's history holds.
// PROPOSED(D-147)
pub const LATE_COPY_CLIENT: u64 = 1 << 32;
/// The original write W's number: the client's first operation.
pub const ORIGINAL_SEQ: u64 = 0;
/// W's key, in R's span `[k1, k2)`, which nothing else in the run writes.
pub const LATE_COPY_KEY: &str = "k1-q10";
/// The key the client writes in P's left half until P's leader compacts past W's entry.
pub const LATE_COPY_LEFT_KEY: &str = "k0-q10";
/// W's value.
pub const ORIGINAL_VALUE: &str = "v1";
/// The value the client writes through R once W took effect there: what the run's last
/// read must find, and what a copy of W applied again would overwrite.
pub const OVERWRITE_VALUE: &str = "v2";
/// The operator's client id: `split_range` asks under it at seq 1, `transfer_range` at 2.
const OPERATOR: u64 = u64::MAX >> 2;
/// How long the driver waits, with `L`'s links to P's followers blocked, for `L` to propose
/// the split, and then W: twice this is well under a minimum election timeout, so the hold
/// ends before a follower can stand.
const HOLD_STEP: Duration = Duration::from_millis(20);
/// The slice the driver advances in during the hold.
const HOLD_SLICE: Duration = Duration::from_millis(1);
/// How long one of the client's operations may take, across its sends.
const OPERATION_BUDGET: Duration = Duration::from_secs(2);
/// How long a copy's target is given before the driver's next step.
const COPY_WAIT: Duration = Duration::from_millis(200);
/// How long P's leadership may take to move to the transferee.
const TRANSFER_BUDGET: Duration = Duration::from_secs(2);
/// The slice the driver advances in while it waits for the client.
const CLIENT_SLICE: Duration = Duration::from_millis(2);

/// Where a copy of W is delivered (SHARD.md §3, Q10).
// PROPOSED(D-147)
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CopyTo {
    /// (i) P's leader `L`, after W applied there, with W's entry still in its log: inside
    /// the window the leader's record of W deduplicates in (D-026; D-104's note on D-097).
    LeaderInWindow,
    /// (ii) `L` again, still P's leader, after it compacted its log past W's entry: past
    /// that window under `SpanBeforeRecord`. The correct server's record has no such end (#327).
    LeaderPastCompaction,
    /// (iii) P's next leader `F`, after a transfer, which never proposed W and holds no
    /// record of it.
    NextLeader,
    /// (iv) Node 4, which holds no replica of P. It holds no core of P either, so the node
    /// hands the copy to its host, which answers it at receipt as a node with no replica
    /// does: `RangeMismatch` carrying nothing, traced `RangeUnheldAnswered` (D-195). Before
    /// D-195 the node dropped it unanswered (PROPOSED D-147 §6).
    NoReplica,
}

impl CopyTo {
    /// The copy's name in a report.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            CopyTo::LeaderInWindow => "(i) to L inside the window",
            CopyTo::LeaderPastCompaction => "(ii) to L past its compaction",
            CopyTo::NextLeader => "(iii) to P's next leader",
            CopyTo::NoReplica => "(iv) to node 4",
        }
    }

    /// Whether the copy goes to `L`, the server that proposed W.
    // D-249
    #[must_use]
    pub fn is_to_the_proposer(self) -> bool {
        matches!(self, CopyTo::LeaderInWindow | CopyTo::LeaderPastCompaction)
    }
}

/// One copy of W the driver delivered: where, and the records from its send to the
/// driver's next step, `records[from..until]`.
#[derive(Clone, Copy, Debug)]
pub struct CopySent {
    /// Which copy.
    pub to: CopyTo,
    /// The copier that sent it: its address is `10.0.4.<copier>`.
    pub copier: u64,
    /// The server it went to.
    pub target: u64,
    /// The trace's length when it was sent.
    pub from: usize,
    /// The trace's length when the driver moved on.
    pub until: usize,
}

/// What a copy's target did with it: inside the copy's records, the proposals of W's
/// `(client, seq)`, by any server, as (server, index, term), and the `RangeMismatchSent` of
/// it the target traced at receipt and at apply; and from the copy's send to the end of
/// the run, every message sent to the copy's copier.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CopyAnswered {
    /// The proposals of W's `(client, seq)`.
    pub proposed: Vec<(u64, u64, u64)>,
    /// The target's refusals of it at receipt.
    pub at_receipt: usize,
    /// The target's refusals of it at apply.
    pub at_apply: usize,
    /// The target's answers of it as a node with no replica of P (`RangeUnheldAnswered`;
    /// D-195).
    pub unheld: usize,
    /// The messages sent to the copier, in trace order.
    pub replies: Vec<CopyReply>,
}

/// One message sent to a copy's copier, as the network traced it: its `MessageSent` to
/// the copier's address, and whether a `MessageDelivered` of it followed. The copier's
/// address is its own and nothing but an answer is sent to it, so every such message is
/// an answer to the copy, of whatever kind. `response` is its payload decoded, which
/// names the range and the `(client, seq)` it answers and the reply.
// PROPOSED(D-147)
#[derive(Clone, PartialEq, Eq)]
pub struct CopyReply {
    /// The sending socket's address.
    pub from: std::net::SocketAddr,
    /// The payload as a ranged response, if it decodes as one.
    pub response: Option<RangedResponse>,
    /// Whether it reached the copier's socket.
    pub delivered: bool,
}

/// A reply as a report names it: a `RangeMismatch`'s descriptors as (range, generation).
struct ReplyName<'a>(Option<&'a Reply>);

impl std::fmt::Debug for ReplyName<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            None => write!(f, "undecodable"),
            Some(Reply::RangeMismatch { descriptors }) => {
                let named: Vec<Option<(u64, u64)>> = descriptors
                    .iter()
                    .map(|bytes| {
                        RangeDescriptor::decode(bytes.clone())
                            .ok()
                            .map(|descriptor| (descriptor.range.get(), descriptor.generation))
                    })
                    .collect();
                write!(f, "RangeMismatch {named:?}")
            }
            Some(other) => write!(f, "{other:?}"),
        }
    }
}

impl std::fmt::Debug for CopyReply {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CopyReply")
            .field("from", &self.from)
            .field("answers", &self.answers())
            .field("reply", &ReplyName(self.reply()))
            .field("delivered", &self.delivered)
            .finish()
    }
}

impl CopyReply {
    /// The range and the `(client, seq)` it answers, if it decodes.
    #[must_use]
    pub fn answers(&self) -> Option<(u64, u64, u64)> {
        self.response.as_ref().map(|answer| {
            (
                answer.range.get(),
                answer.response.client,
                answer.response.seq,
            )
        })
    }

    /// The reply it carries, if it decodes.
    #[must_use]
    pub fn reply(&self) -> Option<&Reply> {
        self.response.as_ref().map(|answer| &answer.response.reply)
    }

    /// It is the one answer a refusal of W's copy gives: from server `target`'s address,
    /// for P and W's `(client, seq)`, a `RangeMismatch`, delivered to the copier.
    #[must_use]
    pub fn is_mismatch_of_the_original_from(&self, target: u64) -> bool {
        self.from == server_addr(target)
            && self.answers() == Some((PARENT, LATE_COPY_CLIENT, ORIGINAL_SEQ))
            && matches!(self.reply(), Some(Reply::RangeMismatch { .. }))
            && self.delivered
    }

    /// Whether it is a `RangeMismatch` that carries a descriptor of P, as a replica's
    /// refusal does and a node's with no replica never does (D-195).
    #[must_use]
    pub fn carries_the_parent(&self) -> bool {
        matches!(self.reply(), Some(Reply::RangeMismatch { descriptors })
            if descriptors.iter().any(|bytes| RangeDescriptor::decode(bytes.clone())
                .is_ok_and(|descriptor| descriptor.range.get() == PARENT)))
    }
}

/// One entry proposed for W's operation, `invoked` [`ORIGINAL_SEQ`]: W's own, its resend's,
/// and any copy's, joined to each replica's apply of it (SHARD.md §8, §9). Every apply is
/// kept, where the history closes an abandoned operation at its earliest (`lin`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Effected {
    /// The range whose log holds it.
    pub range: u64,
    /// Its index.
    pub index: u64,
    /// Its term.
    pub term: u64,
    /// The `seq` it was proposed under.
    pub seq: u64,
    /// The server that proposed it.
    pub server: u64,
    /// Each replica's apply of it, in trace order.
    pub effects: Vec<ApplyEffect>,
}

/// What one run of [`run_late_copy`] built and traced.
// PROPOSED(D-147)
#[derive(Clone, Debug)]
pub struct LateCopy {
    /// The seed.
    pub seed: u64,
    /// The range layer's variants the nodes ran.
    pub range_variants: RangeVariants,
    /// The run's trace.
    pub records: Vec<TraceRecord>,
    /// What the moirae export needs besides [`LateCopy::records`] (D-052).
    pub run: RunHeader,
    /// `L`, P's leader when the split was asked, and its term then.
    pub leader: Option<(u64, u64)>,
    /// `F`, the follower of P the transfer hands P to: a draw on stream `split-late-copy`.
    pub next_leader: u64,
    /// When the hold on `L`'s links to P's followers began and ended.
    pub held: Option<(Instant, Instant)>,
    /// The split's proposal at `L`: (index, term).
    pub split: Option<(u64, u64)>,
    /// W's proposal at `L`: (index, term).
    pub original: Option<(u64, u64)>,
    /// W's first send, byte for byte: what every copy carries.
    pub original_bytes: Option<Bytes>,
    /// The client's writes to P's left half until `L` compacted past W's entry.
    pub left_writes: u64,
    /// The copies delivered, in order.
    pub copies: Vec<CopySent>,
    /// What the driver could not build, if anything.
    pub unbuilt: Option<String>,
}

/// Whether `server` led `range` at the end of `records`, by the trace's records of
/// leadership: its last `RaftTerm` for the range took the role `leader`, and the latest
/// `RaftLeader` of the range by term names it at that term.
fn leads_at(records: &[TraceRecord], server: u64, range: u64) -> bool {
    let role = records.iter().rev().find_map(|record| match &record.event {
        TraceEvent::RaftTerm {
            server: by,
            range: of,
            term,
            role,
            ..
        } if (*by, *of) == (server, range) => Some((*term, *role)),
        _ => None,
    });
    matches!(role, Some((term, "leader")) if leader_and_term(records, range) == Some((server, term)))
}

/// One server's apply of `index` in `range`, if `records` hold one: (record index, term, effect).
fn applied_at(
    records: &[TraceRecord],
    server: u64,
    range: u64,
    index: u64,
) -> Option<(usize, u64, ApplyEffect)> {
    records
        .iter()
        .enumerate()
        .find_map(|(at, record)| match &record.event {
            TraceEvent::RaftApply {
                server: by,
                range: of,
                index: applied,
                entry_term,
                effect,
                ..
            } if (*by, *of, *applied) == (server, range, index) => Some((at, *entry_term, *effect)),
            _ => None,
        })
}

impl LateCopy {
    /// The trace as moirae JSONL, written when it is asked for (D-052).
    ///
    /// # Panics
    ///
    /// If the trace does not export to moirae v2.
    #[must_use]
    pub fn jsonl(&self) -> String {
        self.run
            .to_moirae(&self.records, &Export::new(&ananke_shard::frame::studio))
            .expect("the late-copy trace exports to moirae v2")
    }

    /// The run's verdict: checks 1 to 4, the range layer's folds (checks 7 to 20), and no
    /// node stopped.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    pub fn check(&self) -> Result<(), String> {
        checked(self.seed, &self.records, None)
    }

    /// The history's verdict: the client's operations, abandoned ones closed by their
    /// entries' fate (`lin`), linearizable per key.
    ///
    /// # Errors
    ///
    /// The key with no linearization, with the seed.
    pub fn linearizable(&self) -> Result<(), String> {
        crate::lin::check(&crate::lin::History::from_trace(&self.records))
            .map_err(|violation| format!("seed {}: {violation}", self.seed))
    }

    /// The right half P's split made, by the split's `RangeSplit` at the index `L` proposed it.
    #[must_use]
    pub fn right(&self) -> Option<u64> {
        let (index, _) = self.split?;
        split_of(&self.records)
            .filter(|(at, _)| *at == index)
            .map(|(_, right)| right)
    }

    /// The copy delivered to `to`, if the run got that far.
    #[must_use]
    pub fn copy(&self, to: CopyTo) -> Option<&CopySent> {
        self.copies.iter().find(|copy| copy.to == to)
    }

    /// The shape, per seed, under every variant set: the driver built every step and each
    /// copy met its window.
    ///
    /// - The hold lasted under a minimum election timeout. `L` proposed the split and then
    ///   W above it, at `i_s < i_w`, in its term. The split that applied is the one `L`
    ///   proposed, and `L` applied W's entry, of W's term.
    /// - Each copy's message, from its copier and carrying W's bytes, was delivered before
    ///   the driver moved on, to the address of the server the copy is for, read from the
    ///   trace's `MessageDelivered` and not from the driver's target: `L` for (i) and
    ///   (ii), `F` for (iii), node 4 for (iv).
    /// - Copy (i) reached `L` after it applied W, with `L` leading P at the delivery by the
    ///   trace's `RaftTerm` and `RaftLeader` records, and no compaction of `L`'s log past
    ///   W's entry came before the driver moved on.
    /// - Copy (ii) reached `L` after its log was compacted past W's entry, with `L` leading
    ///   P at the delivery and still when the driver moved on.
    /// - Copy (iii) reached `F` after `F` led P at a term above `L`'s and had applied the
    ///   split, with `F` leading P at the delivery and still when the driver moved on.
    /// - Copy (iv) went to node 4, which never created P.
    ///
    /// # Errors
    ///
    /// What was not built or not met, with the seed.
    pub fn built(&self) -> Result<(), String> {
        let seed = self.seed;
        if let Some(why) = &self.unbuilt {
            return Err(format!("seed {seed}: the late copy was not built: {why}"));
        }
        let (
            Some((leader, term)),
            Some((held, healed)),
            Some((split, split_term)),
            Some((index, original_term)),
        ) = (self.leader, self.held, self.split, self.original)
        else {
            return Err(format!("seed {seed}: the run kept no record of its hold"));
        };
        if healed.duration_since(held) >= crate::raft::ELECTION_MIN {
            return Err(format!(
                "seed {seed}: the hold on L's links lasted {:?}, not under a minimum election \
                 timeout",
                healed.duration_since(held)
            ));
        }
        if !(split < index && split_term == term && original_term == term) {
            return Err(format!(
                "seed {seed}: L proposed the split at ({split}, {split_term}) and W at \
                 ({index}, {original_term}) in its term {term}, where W lies above the split \
                 in L's term"
            ));
        }
        if self.right().is_none() {
            return Err(format!(
                "seed {seed}: the split that applied is not the one L proposed at {split}"
            ));
        }
        let Some((applied, applied_term, _)) = applied_at(&self.records, leader, PARENT, index)
        else {
            return Err(format!("seed {seed}: L never applied W's entry at {index}"));
        };
        if applied_term != original_term {
            return Err(format!(
                "seed {seed}: L applied an entry of term {applied_term} at {index}, not W's"
            ));
        }
        let compacted = self.records.iter().position(|record| {
            matches!(&record.event, TraceEvent::RaftCompacted { server, range, through }
                if (*server, *range) == (leader, PARENT) && *through > index)
        });
        let order: Vec<CopyTo> = self.copies.iter().map(|copy| copy.to).collect();
        let expected = [
            CopyTo::LeaderInWindow,
            CopyTo::LeaderPastCompaction,
            CopyTo::NextLeader,
            CopyTo::NoReplica,
        ];
        if order != expected {
            return Err(format!(
                "seed {seed}: the copies delivered were {order:?}, not {expected:?}"
            ));
        }
        let mut reached = Vec::with_capacity(self.copies.len());
        for copy in &self.copies {
            let (server, who) = match copy.to {
                CopyTo::LeaderInWindow | CopyTo::LeaderPastCompaction => (leader, "L"),
                CopyTo::NextLeader => (self.next_leader, "P's next leader"),
                CopyTo::NoReplica => (NODES, "node 4"),
            };
            match self.delivery(copy) {
                Some((at, to)) if to == server_addr(server) => reached.push(at),
                delivered => {
                    return Err(format!(
                        "seed {seed}: the message of copy {}, from its copier with W's bytes, \
                         was delivered to {:?} before the driver moved on, where it goes to \
                         {who}, server {server}, at {}",
                        copy.to.name(),
                        delivered.map(|(_, to)| to),
                        server_addr(server)
                    ));
                }
            }
        }
        let leading = |server: u64, at: usize| leads_at(&self.records[..=at], server, PARENT);
        let within = self.copies[0];
        if within.from <= applied || compacted.is_some_and(|at| at < within.until) {
            return Err(format!(
                "seed {seed}: copy (i) was not delivered between L's apply of W and L's \
                 compaction past it"
            ));
        }
        if !leading(leader, reached[0]) {
            return Err(format!(
                "seed {seed}: copy (i) reached L, server {leader}, when L did not lead P by the \
                 trace's RaftTerm and RaftLeader records, where it is delivered to P's leader \
                 with W's entry in its log"
            ));
        }
        let past = self.copies[1];
        if compacted.is_none_or(|at| at >= past.from)
            || !leading(leader, reached[1])
            || !leads_at(&self.records[..past.until], leader, PARENT)
        {
            return Err(format!(
                "seed {seed}: copy (ii) was not delivered to L leading P past its compaction \
                 beyond W's entry"
            ));
        }
        let next = self.copies[2];
        let led = self.records[..next.from].iter().any(|record| {
            matches!(&record.event, TraceEvent::RaftLeader { server, range, term: led, .. }
                if (*server, *range) == (self.next_leader, PARENT) && *led > term)
        });
        let took_split =
            applied_at(&self.records[..next.from], self.next_leader, PARENT, split).is_some();
        if !(led
            && took_split
            && next.target == self.next_leader
            && leading(self.next_leader, reached[2])
            && leads_at(&self.records[..next.until], self.next_leader, PARENT))
        {
            return Err(format!(
                "seed {seed}: copy (iii) was not delivered to node {} leading P after the \
                 transfer and past its apply of the split",
                self.next_leader
            ));
        }
        let none = self.copies[3];
        if none.target != NODES
            || self.records.iter().any(|record| {
                record.node.map(|node| u64::from(node.get())) == Some(NODES)
                    && matches!(&record.event, TraceEvent::RangeCreated { range, .. }
                        if *range == PARENT)
            })
        {
            return Err(format!(
                "seed {seed}: copy (iv) did not go to node {NODES} holding no P"
            ));
        }
        Ok(())
    }

    /// Where `copy`'s message arrived inside its records: a message from its copier's
    /// address carrying W's first send byte for byte, as (the index in
    /// [`LateCopy::records`] of its `MessageDelivered`, the address it was delivered to).
    /// The driver's target is not read: [`LateCopy::built`] compares the address with the
    /// server the copy is for.
    #[must_use]
    pub fn delivery(&self, copy: &CopySent) -> Option<(usize, std::net::SocketAddr)> {
        let original = self.original_bytes.as_ref()?;
        let from = copier_addr(copy.copier);
        let records = &self.records[copy.from..copy.until];
        records.iter().find_map(|record| match &record.event {
            TraceEvent::MessageSent {
                id,
                from: sender,
                payload,
                ..
            } if *sender == from && payload.bytes() == original => records
                .iter()
                .enumerate()
                .find_map(|(at, later)| match &later.event {
                    TraceEvent::MessageDelivered { id: got, to, .. } if got == id => {
                        Some((copy.from + at, *to))
                    }
                    _ => None,
                }),
            _ => None,
        })
    }

    /// W was refused at apply on `L`: its entry applied `out_of_span` there, and `L`
    /// answered W `RangeMismatch` at apply before copy (i) was delivered.
    ///
    /// # Errors
    ///
    /// What was not so, with the seed.
    pub fn refused_at_apply(&self) -> Result<(), String> {
        let seed = self.seed;
        let (Some((leader, _)), Some((index, _)), Some(within)) = (
            self.leader,
            self.original,
            self.copy(CopyTo::LeaderInWindow),
        ) else {
            return Err(format!(
                "seed {seed}: the run did not get as far as copy (i)"
            ));
        };
        match applied_at(&self.records, leader, PARENT, index) {
            Some((_, _, ApplyEffect::OutOfSpan)) => {}
            other => {
                return Err(format!(
                    "seed {seed}: L applied W's entry at {index} as {other:?}, not out of span"
                ));
            }
        }
        if !self.records[..within.from].iter().any(|record| {
            record.node.map(|node| u64::from(node.get())) == Some(leader)
                && self.mismatch_of_the_original(record) == Some(MismatchAt::Apply)
        }) {
            return Err(format!(
                "seed {seed}: L did not answer W RangeMismatch at apply before copy (i)"
            ));
        }
        Ok(())
    }

    /// Where `record` refuses W's `(client, seq)` on P, if it is such a `RangeMismatchSent`.
    fn mismatch_of_the_original(&self, record: &TraceRecord) -> Option<MismatchAt> {
        match &record.event {
            TraceEvent::RangeMismatchSent {
                range,
                client,
                seq,
                at,
                ..
            } if (*range, *client, *seq) == (PARENT, LATE_COPY_CLIENT, ORIGINAL_SEQ) => Some(*at),
            _ => None,
        }
    }

    /// Every `RangeMismatchSent` of W's `(client, seq)` at apply, on any node.
    #[must_use]
    pub fn mismatches_at_apply(&self) -> usize {
        self.records
            .iter()
            .filter(|record| self.mismatch_of_the_original(record) == Some(MismatchAt::Apply))
            .count()
    }

    /// Every proposal of W's `(client, seq)`, by any server: (server, range, index, term).
    #[must_use]
    pub fn proposals_of_the_original(&self) -> Vec<(u64, u64, u64, u64)> {
        self.records
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::RaftProposed {
                    server,
                    range,
                    client,
                    seq,
                    index,
                    term,
                } if (*client, *seq) == (LATE_COPY_CLIENT, ORIGINAL_SEQ) => {
                    Some((*server, *range, *index, *term))
                }
                _ => None,
            })
            .collect()
    }

    /// What `copy`'s target did with it: its proposals and refusals inside the copy's
    /// records, and every message sent to its copier from its send to the end of the run.
    #[must_use]
    pub fn answered(&self, copy: &CopySent) -> CopyAnswered {
        let mut answered = CopyAnswered::default();
        let copier = copier_addr(copy.copier);
        let after = &self.records[copy.from..];
        for (at, record) in after.iter().enumerate() {
            if let TraceEvent::MessageSent {
                id,
                from,
                to,
                payload,
            } = &record.event
                && *to == copier
            {
                answered.replies.push(CopyReply {
                    from: *from,
                    response: RangedResponse::decode(payload.bytes().clone()).ok(),
                    delivered: after[at..].iter().any(|later| {
                        matches!(&later.event, TraceEvent::MessageDelivered { id: got, to, .. }
                            if got == id && *to == copier)
                    }),
                });
            }
        }
        for record in &self.records[copy.from..copy.until] {
            if let TraceEvent::RaftProposed {
                server,
                range: PARENT,
                client: LATE_COPY_CLIENT,
                seq: ORIGINAL_SEQ,
                index,
                term,
            } = &record.event
            {
                answered.proposed.push((*server, *index, *term));
            }
            if record.node.map(|node| u64::from(node.get())) != Some(copy.target) {
                continue;
            }
            match self.mismatch_of_the_original(record) {
                Some(MismatchAt::Receipt) => answered.at_receipt += 1,
                Some(MismatchAt::Apply) => answered.at_apply += 1,
                _ => {}
            }
            // D-195: a node with no replica of P answers the copy as such.
            if matches!(&record.event, TraceEvent::RangeUnheldAnswered { range, client, seq, .. }
                if (*range, *client, *seq) == (PARENT, LATE_COPY_CLIENT, ORIGINAL_SEQ))
            {
                answered.unheld += 1;
            }
        }
        answered
    }

    /// Every entry proposed for W's operation, joined through each `ClientSend`'s
    /// `invoked` to every replica's apply of it.
    #[must_use]
    pub fn effects(&self) -> Vec<Effected> {
        let mut invoked_by: BTreeMap<u64, u64> = BTreeMap::new();
        let mut entries: Vec<Effected> = Vec::new();
        for record in &self.records {
            match &record.event {
                TraceEvent::ClientSend {
                    client: LATE_COPY_CLIENT,
                    seq,
                    invoked,
                    ..
                } => {
                    invoked_by.insert(*seq, *invoked);
                }
                TraceEvent::RaftProposed {
                    server,
                    range,
                    client: LATE_COPY_CLIENT,
                    seq,
                    index,
                    term,
                } if invoked_by.get(seq).copied().unwrap_or(*seq) == ORIGINAL_SEQ => {
                    entries.push(Effected {
                        range: *range,
                        index: *index,
                        term: *term,
                        seq: *seq,
                        server: *server,
                        effects: Vec::new(),
                    });
                }
                TraceEvent::RaftApply {
                    range,
                    index,
                    entry_term,
                    effect,
                    ..
                } => {
                    for entry in entries.iter_mut().filter(|entry| {
                        (entry.range, entry.index, entry.term) == (*range, *index, *entry_term)
                    }) {
                        entry.effects.push(*effect);
                    }
                }
                _ => {}
            }
        }
        entries
    }

    /// The entries of W's operation that took effect: applied `applied` on some replica.
    #[must_use]
    pub fn took_effect(&self) -> Vec<Effected> {
        self.effects()
            .into_iter()
            .filter(|entry| entry.effects.contains(&ApplyEffect::Applied))
            .collect()
    }

    /// W's operation took effect at exactly one entry, its resend's in R: counted from
    /// `RaftProposed` and `RaftApply`, every apply, since the history closes an operation at
    /// its first apply and would not see a second (`lin`; D-131).
    ///
    /// # Errors
    ///
    /// The entries it took effect at, with the seed.
    pub fn took_effect_once(&self) -> Result<(), String> {
        let seed = self.seed;
        let right = self.right();
        let took = self.took_effect();
        match took.as_slice() {
            [once] if Some(once.range) == right && once.seq != ORIGINAL_SEQ => Ok(()),
            _ => Err(format!(
                "seed {seed}: W, operation {ORIGINAL_SEQ} of client {LATE_COPY_CLIENT}, took \
                 effect at {} entries {:?}, where it takes effect once, at its resend's entry in \
                 the right half {right:?} (SHARD.md §3, Q10)",
                took.len(),
                took.iter()
                    .map(|entry| (entry.range, entry.index, entry.term, entry.seq))
                    .collect::<Vec<_>>()
            )),
        }
    }

    /// What the client's last operation, its read of [`LATE_COPY_KEY`], returned.
    #[must_use]
    pub fn read(&self) -> Option<ClientResult> {
        let key = Bytes::from_static(LATE_COPY_KEY.as_bytes());
        let invoked = self
            .records
            .iter()
            .rev()
            .find_map(|record| match &record.event {
                TraceEvent::ClientInvoke {
                    client: LATE_COPY_CLIENT,
                    seq,
                    op: ClientOp::Get { key: read },
                } if *read == key => Some(*seq),
                _ => None,
            })?;
        self.records.iter().find_map(|record| match &record.event {
            TraceEvent::ClientReturn {
                client: LATE_COPY_CLIENT,
                seq,
                result,
            } if *seq == invoked => Some(result.clone()),
            _ => None,
        })
    }

    /// The read returned [`OVERWRITE_VALUE`].
    ///
    /// # Errors
    ///
    /// What it returned, with the seed.
    pub fn read_the_overwrite(&self) -> Result<(), String> {
        let wanted = ClientResult::Value(Some(Bytes::from_static(OVERWRITE_VALUE.as_bytes())));
        match self.read() {
            Some(found) if found == wanted => Ok(()),
            found => Err(format!(
                "seed {}: the read of {LATE_COPY_KEY} after the copies returned {found:?}, not \
                 {wanted:?}",
                self.seed
            )),
        }
    }
}

/// One of the late-copy client's operations, each spawned by the driver when its turn comes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    /// W, a put of [`ORIGINAL_VALUE`] to [`LATE_COPY_KEY`], sent to `L` under P at the first
    /// generation, and resent as the answers say.
    Original,
    /// A put of [`OVERWRITE_VALUE`] to the same key, routed by what the client learnt.
    Overwrite,
    /// Puts to [`LATE_COPY_LEFT_KEY`] until the driver says stop.
    Left,
    /// A get of [`LATE_COPY_KEY`].
    Read,
}

/// Who a client of this file's is: its process in the history, and the three servers that it goes
/// round where an answer names no leader.
// D-179
#[derive(Clone, Copy, Debug)]
struct Who {
    client: u64,
    servers: [u64; 3],
}

impl Default for Who {
    /// The late-copy client, which goes round the bootstrap nodes.
    fn default() -> Self {
        Self {
            client: LATE_COPY_CLIENT,
            servers: [1, 2, 3],
        }
    }
}

impl Who {
    /// The server to ask after `target`.
    fn after(self, target: u64) -> u64 {
        self.servers[usize::try_from(target).expect("small") % self.servers.len()]
    }
}

/// What the late-copy client keeps between its operations, and what the driver reads of
/// it.
#[derive(Default)]
struct ClientState {
    /// Whose operations these are.
    who: Who,
    /// Its cache of descriptors and leader hints (SHARD.md §3).
    cache: Cache,
    /// The next `seq` it sends under.
    seq: u64,
    /// The bytes of W's first send: what every copy carries, byte for byte.
    original: Option<Bytes>,
    /// The operation it finished last.
    finished: Option<Step>,
    /// Why an operation failed.
    failed: Option<String>,
    /// Set by the driver: stop the left half's writes.
    stop: bool,
    /// How many left-half writes it made.
    left_writes: u64,
}

type SharedClient = Arc<Mutex<ClientState>>;

/// The late-copy client's operation `step`, from its own address, traced as the sweep's
/// client traces (`raft::client_over`): `ClientInvoke`, a `ClientSend` per send with the
/// operation's `invoked`, `ClientMismatch` and a resend under a fresh `seq` on
/// `RangeMismatch`, the same `seq` again on `NotLeader`, and `ClientReturn`. A write waits
/// on one server for the whole [`OPERATION_BUDGET`] and is sent again under its `seq` only
/// after `NotLeader`; a read waits `raft::TRY_TIMEOUT` and is asked of the next server, as
/// the sweep's client asks it. An operation not answered within the budget fails the run's
/// build: nothing in this run drops a message.
async fn late_copy_client<E: Environment>(env: E, shared: SharedClient, step: Step, first: u64) {
    let outcome = match env.net().bind(client_addr(1)).await {
        Ok(sock) => {
            let key = Bytes::from_static(LATE_COPY_KEY.as_bytes());
            match step {
                Step::Original => {
                    let op = ClientOp::Put {
                        key,
                        value: Bytes::from_static(ORIGINAL_VALUE.as_bytes()),
                    };
                    operate(&env, &sock, &shared, op, Some(first)).await
                }
                Step::Overwrite => {
                    let op = ClientOp::Put {
                        key,
                        value: Bytes::from_static(OVERWRITE_VALUE.as_bytes()),
                    };
                    operate(&env, &sock, &shared, op, None).await
                }
                Step::Left => {
                    let key = Bytes::from_static(LATE_COPY_LEFT_KEY.as_bytes());
                    let mut done = Ok(());
                    while !lock(&shared).stop {
                        let written = lock(&shared).left_writes;
                        let op = ClientOp::Put {
                            key: key.clone(),
                            value: Bytes::from(format!("l{written}")),
                        };
                        if let Err(why) = operate(&env, &sock, &shared, op, None).await {
                            done = Err(why);
                            break;
                        }
                        lock(&shared).left_writes += 1;
                        env.clock().sleep(Duration::from_millis(5)).await;
                    }
                    done
                }
                Step::Read => operate(&env, &sock, &shared, ClientOp::Get { key }, None).await,
            }
        }
        Err(error) => Err(format!("the client could not bind: {error}")),
    };
    let mut state = lock(&shared);
    match outcome {
        Ok(()) => state.finished = Some(step),
        Err(why) => state.failed = Some(format!("{step:?}: {why}")),
    }
}

/// One operation of the late-copy client, or of the client that `shared` names, to `first` if
/// given and otherwise where its cache says, until it returns. It takes a refusal, and a write's
/// new number, by the rules of [`once`], under every variant set.
async fn operate<E: Environment>(
    env: &E,
    sock: &<E::Net as Network>::Socket,
    shared: &SharedClient,
    op: ClientOp,
    first: Option<u64>,
) -> Result<(), String> {
    let who = lock(shared).who;
    let client = who.client;
    let key = op.key().clone();
    let encoded = user_key(&key);
    let command = crate::raft::to_command(&op);
    let route = |state: &ClientState| {
        state
            .cache
            .lookup(&encoded)
            .map_or((PARENT, FIRST_GENERATION), |cached| {
                (cached.range.get(), cached.generation)
            })
    };
    let (invoked, (mut range, mut generation), mut target) = {
        let state = lock(shared);
        let (range, generation) = route(&state);
        let target = first
            .or_else(|| state.cache.hint(RangeId(range)).map(|leader| leader.0))
            .unwrap_or(who.servers[0]);
        (state.seq, (range, generation), target)
    };
    env.trace(TraceEvent::ClientInvoke {
        client,
        seq: invoked,
        op: op.clone(),
    });
    let deadline = env.clock().now() + OPERATION_BUDGET;
    let mut sends = once::Sends::default();
    loop {
        let seq = lock(shared).seq;
        sends.sent(seq, target);
        env.trace(TraceEvent::ClientSend {
            client,
            seq,
            range,
            generation,
            to: target,
            invoked,
        });
        let bytes = RangedRequest {
            range: RangeId(range),
            generation,
            request: Request {
                client,
                seq,
                command: command.clone(),
            },
        }
        .encode();
        if seq == ORIGINAL_SEQ {
            lock(shared).original.get_or_insert_with(|| bytes.clone());
        }
        sock.send(server_addr(target), bytes)
            .await
            .map_err(|error| format!("send {seq} failed: {error}"))?;
        // A write gets the whole budget on one server; a read one try, since a follower
        // refuses a read without answering it (`ServerHost::rejected`) and a read can be
        // asked again elsewhere, as the sweep's client asks it.
        let try_deadline = if op.is_write() {
            deadline
        } else {
            deadline.min(env.clock().now() + crate::raft::TRY_TIMEOUT)
        };
        // Whether the write was refused while another server can have it: from then on no refusal
        // counts, and the write sends nothing more.
        let mut open = false;
        let reply = loop {
            let recv = pin!(sock.recv());
            let timer = pin!(env.clock().sleep_until(try_deadline));
            match race(env, recv, timer).await {
                Either::Left(Ok((from, bytes))) => {
                    if let Ok(answer) = RangedResponse::decode(bytes)
                        && answer.response.client == client
                        && answer.response.seq == seq
                        && once::counts(
                            &answer.response.reply,
                            !open && from == server_addr(target),
                            answer.range.get() == range,
                        )
                    {
                        let reply = answer.response.reply;
                        open = op.is_write()
                            && matches!(reply, Reply::RangeMismatch { .. })
                            && !sends.all_went_to(target);
                        if !open {
                            break Some(reply);
                        }
                    }
                }
                Either::Left(Err(error)) => return Err(format!("recv failed: {error}")),
                Either::Right(()) => break None,
            }
        };
        match reply {
            None if !op.is_write() && env.clock().now() < deadline => {
                target = who.after(target);
            }
            None => {
                return Err(format!(
                    "operation {invoked}'s send {seq} to server {target} had no answer within \
                     {OPERATION_BUDGET:?}"
                ));
            }
            Some(Reply::Outcome(outcome)) => {
                let mut state = lock(shared);
                state.cache.set_hint(RangeId(range), ServerId(target));
                state.seq = seq + 1;
                drop(state);
                env.trace(TraceEvent::ClientReturn {
                    client,
                    seq: invoked,
                    result: crate::raft::to_result(outcome),
                });
                return Ok(());
            }
            Some(Reply::NotLeader { leader: Some(who) }) => target = who.0,
            Some(Reply::NotLeader { leader: None }) => {
                env.clock().sleep(Duration::from_millis(20)).await;
                target = who.after(target);
            }
            Some(Reply::RangeMismatch { descriptors }) => {
                let decoded: Vec<RangeDescriptor> = descriptors
                    .iter()
                    .filter_map(|bytes| RangeDescriptor::decode(bytes.clone()).ok())
                    .collect();
                env.trace(TraceEvent::ClientMismatch {
                    client,
                    seq,
                    descriptors: decoded
                        .iter()
                        .map(|d| (d.range.get(), d.generation, d.start.clone(), d.end.clone()))
                        .collect(),
                });
                let unheld = !decoded.iter().any(|held| held.range.get() == range);
                let mut state = lock(shared);
                state.seq = seq + 1;
                for descriptor in &decoded {
                    state.cache.learn(descriptor);
                }
                (range, generation) = route(&state);
                // A refusal without a descriptor of the range that the send named is that of a node
                // with no replica of it: the next server is asked (D-195's K2 and K4).
                target = if unheld {
                    who.after(target)
                } else {
                    let hint = state.cache.hint(RangeId(range));
                    hint.map_or(target, |leader| leader.0)
                };
            }
        }
        if env.clock().now() >= deadline {
            return Err(format!(
                "operation {invoked} did not return within {OPERATION_BUDGET:?}"
            ));
        }
    }
}

/// The address of the late-copy run's `n`th copier: a socket of its own on the client's
/// node, never the client's, so no copy is a send of the client's.
fn copier_addr(n: u64) -> std::net::SocketAddr {
    std::net::SocketAddr::from(([10, 0, 4, u8::try_from(n).expect("small")], 7000))
}

/// Delivers `bytes`, W's first send byte for byte, to server `target` from the `n`th copier
/// address, and takes whatever answers it within [`COPY_WAIT`]. The copier traces nothing: a
/// copy is the network's, not the client's, so no `ClientSend` or `ClientMismatch` names
/// it, and check 17 and the history see only the client's own sends. The network traces
/// each answer sent to the copier's address, and [`LateCopy::answered`] reads them there.
async fn copier<E: Environment>(env: E, n: u64, target: u64, bytes: Bytes) {
    let Ok(sock) = env.net().bind(copier_addr(n)).await else {
        return;
    };
    if sock.send(server_addr(target), bytes).await.is_err() {
        return;
    }
    let deadline = env.clock().now() + COPY_WAIT;
    loop {
        let recv = pin!(sock.recv());
        let timer = pin!(env.clock().sleep_until(deadline));
        match race(&env, recv, timer).await {
            Either::Left(Ok(_)) => {}
            Either::Left(Err(_)) | Either::Right(()) => return,
        }
    }
}

/// The operator's transfer of `range`'s leadership from `target` to `to` (`Command::Transfer`,
/// answered at once; the core sends `TimeoutNow` once `to` has caught up), from the admin
/// address of client `admin`, following `NotLeader` once.
async fn transfer_range<E: Environment>(env: E, mut target: u64, range: u64, to: u64, admin: u64) {
    let Ok(sock) = env.net().bind(admin_addr(admin)).await else {
        return;
    };
    for _ in 0..2 {
        let request = RangedRequest {
            range: RangeId(range),
            generation: FIRST_GENERATION + 1,
            request: Request {
                client: OPERATOR,
                seq: 2,
                command: Command::Transfer { to },
            },
        };
        if sock
            .send(server_addr(target), request.encode())
            .await
            .is_err()
        {
            return;
        }
        let recv = pin!(sock.recv());
        let timer = pin!(env.clock().sleep(Duration::from_millis(300)));
        let Either::Left(Ok((_, bytes))) = race(&env, recv, timer).await else {
            return;
        };
        match RangedResponse::decode(bytes).map(|answer| answer.response.reply) {
            Ok(Reply::NotLeader { leader: Some(who) }) if who.0 != to => target = who.0,
            _ => return,
        }
    }
}

/// Runs `sim` in `slice`s, for at most `budget`, until `found` names something in a record
/// at or after record `from`, and returns it.
pub(crate) fn watch<T>(
    sim: &mut Sim,
    from: usize,
    budget: Duration,
    slice: Duration,
    mut found: impl FnMut(&TraceRecord) -> Option<T>,
) -> Option<T> {
    let deadline = sim.now() + budget;
    let mut next = from;
    loop {
        let fresh = sim.trace_from(next);
        next += fresh.len();
        if let Some(hit) = fresh.iter().find_map(&mut found) {
            return Some(hit);
        }
        if sim.now() >= deadline {
            return None;
        }
        sim.run_for(slice);
    }
}

/// Spawns the client's `step` and runs `sim` until it finished, for at most `budget`.
fn client_step(
    sim: &mut Sim,
    at: NodeId,
    shared: &SharedClient,
    step: Step,
    first: u64,
    budget: Duration,
) -> Result<(), String> {
    {
        let env = sim.env(at);
        let inner = env.clone();
        env.spawn(
            "late-copy-client",
            late_copy_client(inner, shared.clone(), step, first),
        );
    }
    wait_for_client(sim, shared, step, budget)
}

/// Runs `sim` until the client finished `step`, for at most `budget`.
fn wait_for_client(
    sim: &mut Sim,
    shared: &SharedClient,
    step: Step,
    budget: Duration,
) -> Result<(), String> {
    let deadline = sim.now() + budget;
    loop {
        {
            let state = lock(shared);
            if let Some(why) = &state.failed {
                return Err(why.clone());
            }
            if state.finished == Some(step) {
                return Ok(());
            }
        }
        if sim.now() >= deadline {
            return Err(format!(
                "the client's {step:?} did not finish within {budget:?}"
            ));
        }
        sim.run_for(CLIENT_SLICE);
    }
}

/// Delivers copy `to` of `bytes` to `target` from the `n`th copier and runs [`COPY_WAIT`].
fn deliver(
    sim: &mut Sim,
    at: NodeId,
    (n, to, target): (u64, CopyTo, u64),
    bytes: &Bytes,
) -> CopySent {
    let from = sim.trace_len();
    {
        let env = sim.env(at);
        let inner = env.clone();
        env.spawn("copier", copier(inner, n, target, bytes.clone()));
    }
    sim.run_for(COPY_WAIT);
    CopySent {
        to,
        copier: n,
        target,
        from,
        until: sim.trace_len(),
    }
}

/// **Q10's late copy, as far as a split reaches it** (SHARD.md §3, "Why a resend takes a
/// fresh `seq`"; Q10; PROPOSED D-147), for `seed` under `range_variants`, on the file's
/// four nodes and simulator, with no writer.
///
/// 1. The cluster settles. `L` is P's leader, and `F`, the transferee, is drawn from P's two
///    followers on stream `split-late-copy`.
/// 2. **The hold.** `L`'s links to both followers are blocked, one direction, and the split
///    of P at [`SPLIT_KEY`] is asked of `L`. Once `L` traces its proposal at `i_s`, the client
///    sends W, a put to [`LATE_COPY_KEY`] in R's span, to `L` under P at the first
///    generation; `L` still holds P whole, so W passes receipt and is proposed at `i_w`,
///    above `i_s`. Then the links heal: the hold is two waits of at most `HOLD_STEP`,
///    under a minimum election timeout. So W's entry lies above the split's on every seed
///    where both are proposed, and is refused at apply. The order is the construction's,
///    not the network's: with the hold taken out W still landed above the split on each of
///    the first thousand seeds, reaching `L` inside the split's commit round trip, but
///    nothing then held it there (PROPOSED D-147).
/// 3. The client takes `L`'s `RangeMismatch` at apply, resends W to R under a fresh `seq`
///    whose `ClientSend` names `invoked` 0, and has its answer; then it puts
///    [`OVERWRITE_VALUE`] to the key where its cache routes it, R.
/// 4. The copies, each W's first send byte for byte from an address of its own, with
///    `COPY_WAIT` after each: (i) to `L`; the client's puts to P's left half until `L`
///    compacts past `i_w`; (ii) to `L`; a transfer of P to `F`, and once `F` leads P and has
///    applied the split, (iii) to `F`; (iv) to node 4.
/// 5. The client reads the key through R.
///
/// A step that does not happen within its budget ends the run with
/// [`LateCopy::unbuilt`] saying which, and [`LateCopy::built`] fails it.
// PROPOSED(D-147)
#[must_use]
pub fn run_late_copy(seed: u64, range_variants: RangeVariants) -> LateCopy {
    run_late_copy_with(seed, range_variants, NodeVariants::correct())
}

/// [`run_late_copy`] on nodes that carry `node`'s variants too: `UnheldLocalDropped`'s pair
/// (D-195).
// D-195
#[must_use]
pub fn run_late_copy_with(
    seed: u64,
    range_variants: RangeVariants,
    node: NodeVariants,
) -> LateCopy {
    let mut sim = Sim::with_panic_decoder(config(seed), &ananke_shard::frame::studio);
    let nodes: Vec<NodeId> = (0..NODES).map(|_| sim.add_node()).collect();
    let client = sim.add_node();
    for id in 1..=NODES {
        spawn(
            &sim,
            nodes[id as usize - 1],
            id,
            (range_variants, node),
            Shape::Vote,
        );
    }
    let mut draw = moirae_sched::stream(seed, "split-late-copy");
    let mut report = LateCopy {
        seed,
        range_variants,
        records: Vec::new(),
        run: sim.run_header(),
        leader: None,
        next_leader: 0,
        held: None,
        split: None,
        original: None,
        original_bytes: None,
        left_writes: 0,
        copies: Vec::new(),
        unbuilt: None,
    };
    let unbuilt = |mut report: LateCopy, sim: &Sim, why: String| {
        report.unbuilt = Some(why);
        report.records = sim.trace();
        report
    };
    sim.run_for(SETTLE);
    let Some((leader, term)) = leader_and_term(&sim.trace(), PARENT) else {
        return unbuilt(report, &sim, format!("P had no leader after {SETTLE:?}"));
    };
    report.leader = Some((leader, term));
    let followers: Vec<u64> = (1..=BOOTSTRAP).filter(|id| *id != leader).collect();
    let next = followers[usize::try_from(draw.below(followers.len() as u64)).expect("small")];
    report.next_leader = next;
    let shared: SharedClient = Arc::default();

    // The hold: nothing of L's reaches P's followers, so the split's entry and W's stay
    // uncommitted in L's log, in that order, until the heal.
    for follower in &followers {
        sim.block(nodes[leader as usize - 1], nodes[*follower as usize - 1]);
    }
    let held = sim.now();
    let from = sim.trace_len();
    {
        let env = sim.env(client);
        let inner = env.clone();
        env.spawn(
            "split",
            split_range(inner, leader, (PARENT, FIRST_GENERATION), SPLIT_KEY, 1),
        );
    }
    let proposed = |client: u64, seq: u64| {
        move |record: &TraceRecord| match &record.event {
            TraceEvent::RaftProposed {
                server,
                range: PARENT,
                client: by,
                seq: of,
                index,
                term,
            } if (*server, *by, *of) == (leader, client, seq) => Some((*index, *term)),
            _ => None,
        }
    };
    report.split = watch(&mut sim, from, HOLD_STEP, HOLD_SLICE, proposed(OPERATOR, 1));
    if report.split.is_none() {
        sim.heal();
        return unbuilt(
            report,
            &sim,
            format!("L, server {leader}, did not propose the split within {HOLD_STEP:?}"),
        );
    }
    let from = sim.trace_len();
    {
        let env = sim.env(client);
        let inner = env.clone();
        env.spawn(
            "late-copy-client",
            late_copy_client(inner, shared.clone(), Step::Original, leader),
        );
    }
    report.original = watch(
        &mut sim,
        from,
        HOLD_STEP,
        HOLD_SLICE,
        proposed(LATE_COPY_CLIENT, ORIGINAL_SEQ),
    );
    sim.heal();
    report.held = Some((held, sim.now()));
    let Some((index, _)) = report.original else {
        return unbuilt(
            report,
            &sim,
            format!("L, server {leader}, did not propose W within {HOLD_STEP:?}"),
        );
    };

    // W is answered at its apply, and resent and answered as the answer says; then the
    // client writes the key again through its route.
    if let Err(why) = wait_for_client(&mut sim, &shared, Step::Original, OPERATION_BUDGET * 2)
        .and_then(|()| {
            client_step(
                &mut sim,
                client,
                &shared,
                Step::Overwrite,
                leader,
                OPERATION_BUDGET * 2,
            )
        })
    {
        return unbuilt(report, &sim, why);
    }
    let Some(bytes) = lock(&shared).original.clone() else {
        return unbuilt(report, &sim, "the client kept no bytes of W".into());
    };
    report.original_bytes = Some(bytes.clone());
    let applied = |server: u64, at: u64| {
        move |record: &TraceRecord| match &record.event {
            TraceEvent::RaftApply {
                server: by,
                range: PARENT,
                index,
                ..
            } if (*by, *index) == (server, at) => Some(()),
            _ => None,
        }
    };
    if watch(&mut sim, 0, OPERATION_BUDGET, SLICE, applied(leader, index)).is_none() {
        return unbuilt(
            report,
            &sim,
            format!("L never applied W's entry at {index}"),
        );
    }

    // (i) Inside the window: L applied W, and W's entry is still in L's log.
    let within = deliver(
        &mut sim,
        client,
        (1, CopyTo::LeaderInWindow, leader),
        &bytes,
    );
    report.copies.push(within);

    // L compacts past W's entry under the client's writes to the left half, and (ii) goes
    // to L past the window.
    let from = sim.trace_len();
    {
        let env = sim.env(client);
        let inner = env.clone();
        env.spawn(
            "late-copy-client",
            late_copy_client(inner, shared.clone(), Step::Left, leader),
        );
    }
    let compacted = watch(&mut sim, from, COMPACT_BUDGET, SLICE, |record| {
        matches!(&record.event, TraceEvent::RaftCompacted { server, range: PARENT, through }
            if *server == leader && *through > index)
        .then_some(())
    });
    lock(&shared).stop = true;
    let stopped = wait_for_client(&mut sim, &shared, Step::Left, OPERATION_BUDGET * 2);
    report.left_writes = lock(&shared).left_writes;
    if compacted.is_none() {
        return unbuilt(
            report,
            &sim,
            format!("L did not compact P past W's entry at {index} within {COMPACT_BUDGET:?}"),
        );
    }
    if let Err(why) = stopped {
        return unbuilt(report, &sim, why);
    }
    let past = deliver(
        &mut sim,
        client,
        (2, CopyTo::LeaderPastCompaction, leader),
        &bytes,
    );
    report.copies.push(past);

    // P moves to F, and (iii) goes to F once it leads P and has applied the split.
    let from = sim.trace_len();
    {
        let env = sim.env(client);
        let inner = env.clone();
        env.spawn("transfer", transfer_range(inner, leader, PARENT, next, 2));
    }
    let led = watch(&mut sim, from, TRANSFER_BUDGET, SLICE, |record| {
        matches!(&record.event, TraceEvent::RaftLeader { server, range: PARENT, term: led, .. }
            if *server == next && *led > term)
        .then_some(())
    });
    if led.is_none() {
        return unbuilt(
            report,
            &sim,
            format!("server {next} did not lead P within {TRANSFER_BUDGET:?} of the transfer"),
        );
    }
    let split = report.split.map_or(0, |(split, _)| split);
    if watch(&mut sim, 0, OPERATION_BUDGET, SLICE, applied(next, split)).is_none() {
        return unbuilt(
            report,
            &sim,
            format!("server {next} never applied the split at {split}"),
        );
    }
    let next_copy = deliver(&mut sim, client, (3, CopyTo::NextLeader, next), &bytes);
    report.copies.push(next_copy);

    // (iv) To node 4, which holds no P, and answers it as a node with no replica (D-195).
    let none = deliver(&mut sim, client, (4, CopyTo::NoReplica, NODES), &bytes);
    report.copies.push(none);

    // The read, through R.
    if let Err(why) = client_step(
        &mut sim,
        client,
        &shared,
        Step::Read,
        leader,
        OPERATION_BUDGET * 2,
    ) {
        return unbuilt(report, &sim, why);
    }
    sim.run_for(COPY_WAIT);
    report.records = sim.trace();
    report
}

fn spawn(
    sim: &Sim,
    at: NodeId,
    id: u64,
    (range_variants, node): (RangeVariants, NodeVariants),
    shape: Shape,
) {
    let env = sim.env(at);
    let inner = env.clone();
    env.spawn("node", async move {
        let config = server_config_with(id, range_variants, node, shape);
        let _ = ananke_shard::server::run(inner, config).await;
    });
}

/// The network a directed client run's simulator has (D-195; the ruling's §6): the file's
/// own, the node sweeps', or one that duplicates every message.
// D-195
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClientNet {
    /// The file's: 1 to 4 ms, nothing dropped or duplicated.
    Lossless,
    /// The node sweeps': 1 to 10 ms, 5 % of messages dropped and 5 % duplicated.
    Lossy,
    /// 1 to 10 ms, nothing dropped and every message duplicated: every refusal comes
    /// twice, and a client that read the second as its next target's answer would bar
    /// that target.
    Duplicating,
}

impl ClientNet {
    /// The network's name in a report.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            ClientNet::Lossless => "lossless",
            ClientNet::Lossy => "1-10 ms, 5% dropped and 5% duplicated",
            ClientNet::Duplicating => "1-10 ms, every message duplicated",
        }
    }

    fn configure(self, config: &mut SimConfig) {
        let (p_drop, p_duplicate) = match self {
            ClientNet::Lossless => return,
            ClientNet::Lossy => (0.05, 0.05),
            ClientNet::Duplicating => (0.0, 1.0),
        };
        config.net.delay_min = Duration::from_millis(1);
        config.net.delay_max = Duration::from_millis(10);
        config.net.p_drop = p_drop;
        config.net.p_duplicate = p_duplicate;
    }
}

/// Which of D-195's directed client cases a run builds (the ruling's §6).
// D-195
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClientCase {
    /// T1: the clients' hint for P names node 4, which holds no replica of P, and the key
    /// is P's.
    HintOnNoReplica,
    /// T2: P is split first. The clients' cache holds P's descriptor from before the split,
    /// with its hint on P's leader, and their hint for R names node 4; the key is R's.
    /// P's leader refuses as a replica, naming R at the next generation, and node 4
    /// refuses R carrying nothing.
    AfterSplit,
    /// K6's case: P is split first, as in T2, and the clients' cache holds nothing, with
    /// its hints for the root and the meta range naming node 4; the key is R's. Each
    /// client's first route looks the key up, and node 4 refuses both lookups' first
    /// asks, carrying nothing.
    LookupPastNoReplica,
    /// K4's exhaustion: the clients' cache holds, beside the bootstrap descriptors, one of
    /// [`GONE_RANGE`], which no server holds, over P's key at a generation above P's,
    /// so every server refuses it with no replica, carrying P at its first generation
    /// or nothing, and no refusal replaces the entry (K5). The writer puts the key and
    /// then gets it; the reader gets it once.
    EveryServerRefuses,
    /// T5, [`run_unheld_copy`]: the writer alone, whose first send goes to node 4 while
    /// a copy of it, which no network could deliver, reaches P's leader.
    CopyToLeader,
    /// T6, [`run_unheld_late_duplicate`]: the writer alone, whose first send reaches a
    /// replica of P that answers `NotLeader` and later, leading P, gets the network's
    /// late copy of it.
    LateDuplicate,
    /// T7, [`run_unheld_copy_at_follower`]: T6 with the two answers in the other order. The
    /// writer alone, whose first send goes to `first`: node 4, and from there to
    /// [`FOLLOWER`], or [`FOLLOWER`] itself.
    LateDuplicateAtFollower {
        /// The server the write is first sent to.
        first: u64,
    },
    /// [`twice::run`]: a copy of the write comes after the split, to the server that is named.
    // D-249
    Twice(twice::Refuser),
}

/// The range K4's exhaustion case names in the clients' cache: one no server holds, as a
/// client's entry can be once every replica of a range has gone from the servers it may
/// try.
// D-195
pub const GONE_RANGE: u64 = 1 << 20;

/// The directed run's writer, which puts the key once.
pub const UNHELD_WRITER: u64 = 1;
/// The directed run's reader, which gets the key once.
pub const UNHELD_READER: u64 = 2;

/// How long a directed client run goes on after its clients start: past both operations'
/// deadlines, with room for their entries to apply everywhere.
const UNHELD_RUN: Duration = Duration::from_secs(1);

/// How long T2 waits after its split's first apply for every replica of P to apply it
/// and for R to elect.
const AFTER_SPLIT: Duration = Duration::from_secs(1);

/// What one run of [`run_unheld_client`] built and traced.
// D-195
pub struct UnheldClient {
    /// The seed.
    pub seed: u64,
    /// The case.
    pub case: ClientCase,
    /// The network.
    pub net: ClientNet,
    /// The trace.
    pub records: Vec<TraceRecord>,
    /// What the moirae export needs besides the records.
    pub run: RunHeader,
    /// The range node 4 is asked for: P in T1, T5, T6 and T7, R in T2 and K6's case, and a
    /// range no server holds in K4's ([`ClientCase`]).
    pub range: u64,
    /// P's leader when the writer started, where the run reads it: T5, T6 and T7.
    pub leader: Option<u64>,
    /// Whether the network's late copy of a send of the writer's left the writer's address:
    /// in every run of T6 that was built, and in T7 where the writer sent to [`FOLLOWER`].
    pub copied: bool,
    /// The writer's counts, then the reader's.
    pub stats: [ClientStats; 2],
    /// Why the run stopped before its clients started, or, in T5, T6 and T7, before its
    /// schedule was built, if it did.
    pub unbuilt: Option<String>,
}

/// One directed client's operation, as its records show it.
// D-195
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UnheldOperation {
    /// Every send of it, in order, as (server, range, generation, sequence number).
    pub sends: Vec<(u64, u64, u64, u64)>,
    /// Node 4's answers to it, each traced `RangeUnheldAnswered`.
    pub refused_by_node_4: usize,
    /// How long after its invocation it returned, if it did.
    pub returned_after: Option<Duration>,
    /// The entries proposed for it that some replica applied `applied`.
    pub took_effect: usize,
    /// The server that proposed each of those entries, in the order of the entries.
    pub proposers: Vec<u64>,
}

impl UnheldOperation {
    /// Its sends after its first send to node 4 under `range`, in order, as (server,
    /// range): K4 bars a server for the range it refused, so a send to node 4 under
    /// another range, as T2's get may make under P before it reaches R, is no return.
    #[must_use]
    pub fn after_node_4(&self, range: u64) -> Vec<(u64, u64)> {
        self.sends
            .iter()
            .position(|(to, of, _, _)| *to == NODES && *of == range)
            .map(|at| {
                self.sends[at + 1..]
                    .iter()
                    .map(|(to, of, _, _)| (*to, *of))
                    .collect()
            })
            .unwrap_or_default()
    }
}

impl UnheldClient {
    /// Whether the run got as far as its clients.
    ///
    /// # Errors
    ///
    /// Why it did not, with the seed.
    pub fn built(&self) -> Result<(), String> {
        match &self.unbuilt {
            Some(why) => Err(format!("seed {}: {why}", self.seed)),
            None => Ok(()),
        }
    }

    /// Client `n`'s one operation.
    #[must_use]
    pub fn operation(&self, n: u64) -> UnheldOperation {
        let process = n << 32;
        let mut operation = UnheldOperation::default();
        let mut invoked_at = None;
        let mut seqs: Vec<u64> = Vec::new();
        let mut proposed: Vec<(u64, u64, u64, u64)> = Vec::new();
        let mut applied: Vec<(u64, u64, u64)> = Vec::new();
        for record in &self.records {
            match &record.event {
                TraceEvent::ClientInvoke { client, seq: 0, .. } if *client == process => {
                    invoked_at = Some(record.at);
                }
                TraceEvent::ClientSend {
                    client,
                    seq,
                    range,
                    generation,
                    to,
                    invoked: 0,
                } if *client == process => {
                    operation.sends.push((*to, *range, *generation, *seq));
                    seqs.push(*seq);
                }
                TraceEvent::ClientReturn { client, seq: 0, .. } if *client == process => {
                    operation.returned_after = invoked_at.map(|at| record.at.duration_since(at));
                }
                TraceEvent::RangeUnheldAnswered { client, .. }
                    if *client == process
                        && record.node.map(|node| u64::from(node.get())) == Some(NODES) =>
                {
                    operation.refused_by_node_4 += 1;
                }
                TraceEvent::RaftProposed {
                    server,
                    range,
                    client,
                    seq,
                    index,
                    term,
                } if *client == process && seqs.contains(seq) => {
                    proposed.push((*range, *index, *term, *server));
                }
                TraceEvent::RaftApply {
                    range,
                    index,
                    entry_term,
                    effect: ApplyEffect::Applied,
                    ..
                } => applied.push((*range, *index, *entry_term)),
                _ => {}
            }
        }
        proposed.sort_unstable();
        proposed.dedup_by_key(|(range, index, term, _)| (*range, *index, *term));
        operation.proposers = proposed
            .iter()
            .filter(|(range, index, term, _)| applied.contains(&(*range, *index, *term)))
            .map(|(_, _, _, server)| *server)
            .collect();
        operation.took_effect = operation.proposers.len();
        operation
    }

    /// The trace as moirae JSONL, written when it is asked for (D-052).
    ///
    /// # Panics
    ///
    /// If the trace does not export to moirae v2.
    #[must_use]
    pub fn jsonl(&self) -> String {
        self.run
            .to_moirae(&self.records, &Export::new(&ananke_shard::frame::studio))
            .expect("the directed client trace exports to moirae v2")
    }

    /// The run's verdict: checks 1 to 4, the range layer's folds (checks 7 to 20, check
    /// 17 among them), and no node stopped.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    pub fn check(&self) -> Result<(), String> {
        checked(self.seed, &self.records, None)
    }

    /// D-195's K3 read off the trace (`raft::writes_keep_their_seq`): from the first
    /// refusal from a node with no replica a write's client counted, every later send of
    /// the write keeps its number and its range, and there is none once such a refusal
    /// finds a send of the number that no such node refused.
    ///
    /// # Errors
    ///
    /// The send that breaks it, with the seed.
    // D-195
    pub fn writes_keep_their_seq(&self) -> Result<(), String> {
        crate::raft::writes_keep_their_seq(&self.records)
            .map_err(|violation| format!("seed {}: {violation}", self.seed))
    }

    /// D-195's K4 read off the trace (`raft::sends_back_to_a_refuser`): how many operations
    /// went back to a server that had refused them the range with no replica, once each.
    ///
    /// # Errors
    ///
    /// The operation that went back twice, with the seed.
    // D-195
    pub fn sends_back_to_a_refuser(&self) -> Result<usize, String> {
        crate::raft::sends_back_to_a_refuser(&self.records)
            .map_err(|violation| format!("seed {}: {violation}", self.seed))
    }

    /// The history's verdict, per key.
    ///
    /// # Errors
    ///
    /// The key with no linearization, with the seed.
    pub fn linearizable(&self) -> Result<(), String> {
        crate::lin::check(&crate::lin::History::from_trace(&self.records))
            .map_err(|violation| format!("seed {}: {violation}", self.seed))
    }
}

/// A directed client run's simulator before anything ran.
// D-195
struct DirectedNodes {
    sim: Sim,
    /// Nodes 1 to 4, in order.
    nodes: Vec<NodeId>,
    /// The two clients' nodes.
    clients: Vec<NodeId>,
    /// The report the run fills in.
    report: UnheldClient,
}

/// The file's four nodes under `(range_variants, node)` with `net`'s network, a node for
/// each of two clients, and an empty report about P: what every directed client run starts
/// from.
// D-195
fn directed_nodes(
    seed: u64,
    (range_variants, node): (RangeVariants, NodeVariants),
    case: ClientCase,
    net: ClientNet,
) -> DirectedNodes {
    let mut config = config(seed);
    net.configure(&mut config);
    let mut sim = Sim::with_panic_decoder(config, &ananke_shard::frame::studio);
    let nodes: Vec<NodeId> = (0..NODES).map(|_| sim.add_node()).collect();
    let clients: Vec<NodeId> = (0..2).map(|_| sim.add_node()).collect();
    for id in 1..=NODES {
        spawn(
            &sim,
            nodes[id as usize - 1],
            id,
            (range_variants, node),
            Shape::Vote,
        );
    }
    let report = UnheldClient {
        seed,
        case,
        net,
        records: Vec::new(),
        run: sim.run_header(),
        range: PARENT,
        leader: None,
        copied: false,
        stats: Default::default(),
        unbuilt: None,
    };
    DirectedNodes {
        sim,
        nodes,
        clients,
        report,
    }
}

/// The report of a directed client run that stopped, for `why`, before what it is for was
/// built.
// D-195
fn unbuilt(mut report: UnheldClient, sim: &Sim, why: String) -> UnheldClient {
    report.unbuilt = Some(why);
    report.records = sim.trace();
    report
}

/// **D-195's directed client run** (SHARD.md §3; the ruling's §6, T1 to T3, and the
/// amended ruling's cases for K4's exhaustion and K6), for `seed` under
/// `(range_variants, node)`, on the file's four nodes, node 4 holding no replica of
/// anything, with `net`'s network.
///
/// 1. The cluster settles, and `L` is P's leader. For [`ClientCase::AfterSplit`] and
///    [`ClientCase::LookupPastNoReplica`], P is split at [`SPLIT_KEY`] through `L`, and
///    the run waits for every replica of P to create R, for R to elect, and, for the
///    second, for every replica of the meta range to apply R's descriptor.
/// 2. Two of the sweeps' clients, `raft::client_with` on scripted operations, start
///    from the bootstrap descriptors, or from the cache [`ClientCase`] names:
///    [`UNHELD_WRITER`] puts the key, and in K4's case then gets it, and
///    [`UNHELD_READER`] gets it. Their hint for the key's range names node 4, or for
///    K6's case their hints for the system ranges, so each one's first try of that range
///    reaches a node with no replica of it; in K4's case no server holds the range.
/// 3. The run goes on `UNHELD_RUN`, past every deadline.
// D-195
#[must_use]
#[allow(clippy::too_many_lines)]
pub fn run_unheld_client(
    seed: u64,
    (range_variants, node): (RangeVariants, NodeVariants),
    case: ClientCase,
    net: ClientNet,
) -> UnheldClient {
    match case {
        ClientCase::CopyToLeader => return run_unheld_copy(seed, (range_variants, node)),
        ClientCase::LateDuplicate => {
            return run_unheld_late_duplicate(seed, (range_variants, node));
        }
        ClientCase::LateDuplicateAtFollower { first } => {
            return run_unheld_copy_at_follower(seed, (range_variants, node), first);
        }
        ClientCase::Twice(refuser) => {
            return twice::run(seed, (range_variants, node), refuser);
        }
        _ => {}
    }
    let DirectedNodes {
        mut sim,
        clients,
        mut report,
        ..
    } = directed_nodes(seed, (range_variants, node), case, net);
    sim.run_for(SETTLE);
    let Some((leader, _)) = leader_and_term(&sim.trace(), PARENT) else {
        return unbuilt(report, &sim, format!("P had no leader after {SETTLE:?}"));
    };
    let mut cache = Cache::seeded(&crate::raft::node_descriptors());
    let key = match case {
        ClientCase::HintOnNoReplica => {
            cache.set_hint(RangeId(PARENT), ServerId(NODES));
            LEFT_KEY
        }
        ClientCase::AfterSplit | ClientCase::LookupPastNoReplica => {
            let from = sim.trace_len();
            {
                let env = sim.env(clients[0]);
                let inner = env.clone();
                env.spawn(
                    "split",
                    split_range(inner, leader, (PARENT, FIRST_GENERATION), SPLIT_KEY, 1),
                );
            }
            let split = watch(&mut sim, from, SPLIT_BUDGET, SLICE, |record| {
                split_named(std::slice::from_ref(record), PARENT, SPLIT_KEY)
            });
            let Some((_, right)) = split else {
                return unbuilt(
                    report,
                    &sim,
                    format!("P was not split within {SPLIT_BUDGET:?}"),
                );
            };
            sim.run_for(AFTER_SPLIT);
            let records = sim.trace();
            let created = (1..=BOOTSTRAP)
                .filter(|id| {
                    records.iter().any(|record| {
                        matches!(&record.event, TraceEvent::RangeCreated { range, .. } if *range == right)
                            && record.node.map(|node| u64::from(node.get())) == Some(*id)
                    })
                })
                .count();
            if created < BOOTSTRAP as usize || leader_and_term(&records, right).is_none() {
                return unbuilt(
                    report,
                    &sim,
                    format!(
                        "R, range {right}, was created on {created} of P's replicas, or has no \
                         leader, {AFTER_SPLIT:?} after the split"
                    ),
                );
            }
            report.range = right;
            if case == ClientCase::AfterSplit {
                cache.set_hint(RangeId(PARENT), ServerId(leader));
                cache.set_hint(RangeId(right), ServerId(NODES));
            } else {
                // K6's case: every meta replica has R's descriptor, so a lookup that
                // reaches one finds R; the clients know nothing but two wrong hints.
                let described = (1..=BOOTSTRAP)
                    .filter(|id| {
                        records.iter().any(|record| {
                            matches!(&record.event, TraceEvent::MetaApplied { descriptors, .. }
                                if descriptors.iter().any(|d| d.range == right))
                                && record.node.map(|node| u64::from(node.get())) == Some(*id)
                        })
                    })
                    .count();
                if described < BOOTSTRAP as usize {
                    return unbuilt(
                        report,
                        &sim,
                        format!(
                            "R's descriptor was applied on {described} of the meta range's \
                             replicas {AFTER_SPLIT:?} after the split"
                        ),
                    );
                }
                cache = Cache::new();
                cache.set_hint(ananke_shard::system::ROOT_RANGE, ServerId(NODES));
                cache.set_hint(ananke_shard::system::META_RANGE, ServerId(NODES));
            }
            RIGHT_KEY
        }
        ClientCase::EveryServerRefuses => {
            cache.learn(&RangeDescriptor {
                range: RangeId(GONE_RANGE),
                start: user_key(LEFT_KEY.as_bytes()),
                end: user_key(RIGHT_KEY.as_bytes()),
                generation: FIRST_GENERATION + 1,
                voters: (1..=BOOTSTRAP).map(ServerId).collect(),
                state: ananke_env::RangeState::Live,
                since: 0,
            });
            report.range = GONE_RANGE;
            LEFT_KEY
        }
        ClientCase::CopyToLeader
        | ClientCase::LateDuplicate
        | ClientCase::LateDuplicateAtFollower { .. }
        | ClientCase::Twice(_) => {
            unreachable!("T5, T6, T7 and the late copies after a split are their own runs")
        }
    };
    let stats: [crate::raft::SharedStats; 2] = Default::default();
    for (at, n) in [UNHELD_WRITER, UNHELD_READER].into_iter().enumerate() {
        let key = Bytes::from_static(key.as_bytes());
        let get = ClientOp::Get { key: key.clone() };
        let script = if n == UNHELD_READER {
            vec![get]
        } else {
            let put = ClientOp::Put {
                key,
                value: Bytes::from_static(b"v1"),
            };
            if case == ClientCase::EveryServerRefuses {
                vec![put, get]
            } else {
                vec![put]
            }
        };
        let env = sim.env(clients[at]);
        let inner = env.clone();
        env.spawn(
            "client",
            crate::raft::client_with(
                crate::raft::Cluster::Node,
                inner,
                (n, NODES),
                stats[at].clone(),
                range_variants,
                crate::raft::ClientKeys {
                    count: 1,
                    name: |_| Bytes::from_static(LEFT_KEY.as_bytes()),
                    fallback: crate::ranges::range_of_key,
                },
                cache.clone(),
                Some(script.into_iter().map(crate::raft::Scripted::op).collect()),
            ),
        );
    }
    sim.run_for(UNHELD_RUN);
    report.stats = [lock(&stats[0]).clone(), lock(&stats[1]).clone()];
    report.records = sim.trace();
    report
}

/// The writer of T5, T6 and T7 on one put of P's key, whose first send goes to `first`
/// with no hint for P: `raft::client_with` on the bootstrap descriptors.
fn spawn_unheld_writer(
    sim: &Sim,
    at: NodeId,
    range_variants: RangeVariants,
    first: u64,
    stats: &crate::raft::SharedStats,
) {
    let env = sim.env(at);
    let inner = env.clone();
    env.spawn(
        "client",
        crate::raft::client_with(
            crate::raft::Cluster::Node,
            inner,
            (UNHELD_WRITER, NODES),
            stats.clone(),
            range_variants,
            crate::raft::ClientKeys {
                count: 1,
                name: |_| Bytes::from_static(LEFT_KEY.as_bytes()),
                fallback: crate::ranges::range_of_key,
            },
            Cache::seeded(&crate::raft::node_descriptors()),
            Some(vec![crate::raft::Scripted {
                op: ClientOp::Put {
                    key: Bytes::from_static(LEFT_KEY.as_bytes()),
                    value: Bytes::from_static(b"v1"),
                },
                first: Some(first),
            }]),
        ),
    );
}

/// The writer's process in T5, T6 and T7: its first incarnation.
const UNHELD_WRITER_PROCESS: u64 = UNHELD_WRITER << 32;

/// The bytes of the writer's first send to `to` at or after record `from`, as the network
/// traced them leaving the writer's socket.
fn writer_bytes(records: &[TraceRecord], from: usize, to: u64) -> Option<Bytes> {
    records[from..]
        .iter()
        .find_map(|record| match &record.event {
            TraceEvent::MessageSent {
                from: by,
                to: at,
                payload,
                ..
            } if *by == client_addr(UNHELD_WRITER) && *at == server_addr(to) => {
                Some(payload.bytes().clone())
            }
            _ => None,
        })
}

/// **T5: a copy of the write's first send reaches P's leader while node 4 refuses the
/// send itself** (SHARD.md §3; D-195, K3; the amended ruling's T5), for `seed` under
/// `range_variants`, on the file's four nodes and lossless network.
///
/// 1. The cluster settles, and `L` is P's leader.
/// 2. The writer, the sweeps' client on one put of P's key with no hint for P, sends
///    first to node 4, which holds no replica of P.
/// 3. As the writer traces that send, a copier sends the same bytes, W under the writer's
///    first number, to `L` from an address of its own. `L` proposes it, and its answer
///    goes to the copier.
/// 4. The run goes on `UNHELD_RUN`, past the write's deadline.
///
/// **No network delivers this copy.** The writer never sent to `L`, and the network never
/// brings a datagram to a server it was not sent to (D-195, "What the network can do"). The
/// run checks that a number kept past node 4's refusal is dropped as a copy at one leader.
/// T6 and T7 are the schedules the network can produce.
///
/// The correct client keeps the write's number past node 4's refusal, every send of it
/// so far refused with no replica, and its next send reaches `L` directly or through a
/// `NotLeader`: one entry, proposed by whichever copy came first, and the other a copy of
/// an entry in the log. `ClientRetriesRefuser`, the client as built, resends under a
/// fresh number to the server after node 4, node 1, so where node 1 leads P the write
/// is proposed twice. A run that does not get as far as the copy is not built.
// D-195
#[must_use]
pub fn run_unheld_copy(
    seed: u64,
    (range_variants, node): (RangeVariants, NodeVariants),
) -> UnheldClient {
    let DirectedNodes {
        mut sim,
        clients,
        mut report,
        ..
    } = directed_nodes(
        seed,
        (range_variants, node),
        ClientCase::CopyToLeader,
        ClientNet::Lossless,
    );
    sim.run_for(SETTLE);
    let Some((leader, _)) = leader_and_term(&sim.trace(), PARENT) else {
        return unbuilt(report, &sim, format!("P had no leader after {SETTLE:?}"));
    };
    report.leader = Some(leader);
    let stats = crate::raft::SharedStats::default();
    let from = sim.trace_len();
    spawn_unheld_writer(&sim, clients[0], range_variants, NODES, &stats);
    let first = watch(
        &mut sim,
        from,
        SLICE,
        CLIENT_SLICE,
        |record| match &record.event {
            TraceEvent::MessageSent { from: by, to, .. } if *by == client_addr(UNHELD_WRITER) => {
                Some(*to)
            }
            _ => None,
        },
    );
    if first != Some(server_addr(NODES)) {
        return unbuilt(
            report,
            &sim,
            format!("the writer's first send went to {first:?}, not node 4"),
        );
    }
    let Some(bytes) = writer_bytes(&sim.trace(), from, NODES) else {
        return unbuilt(report, &sim, "no bytes of the writer's send".into());
    };
    {
        let env = sim.env(clients[1]);
        let inner = env.clone();
        env.spawn("copier", copier(inner, 1, leader, bytes));
    }
    sim.run_for(UNHELD_RUN);
    report.stats[0] = lock(&stats).clone();
    report.records = sim.trace();
    report
}

/// Sends `bytes` to server `target` from client `n`'s own address, which the client no
/// longer holds, and takes whatever answers it within [`COPY_WAIT`]: the network's late
/// copy of a datagram the client sent, from the address it left. It traces nothing, as
/// the network traces only the copy's own send and delivery.
async fn late_duplicate<E: Environment>(env: E, n: u64, target: u64, bytes: Bytes) {
    let Ok(sock) = env.net().bind(client_addr(n)).await else {
        return;
    };
    if sock.send(server_addr(target), bytes).await.is_err() {
        return;
    }
    let deadline = env.clock().now() + COPY_WAIT;
    loop {
        let recv = pin!(sock.recv());
        let timer = pin!(env.clock().sleep_until(deadline));
        match race(&env, recv, timer).await {
            Either::Left(Ok(_)) => {}
            Either::Left(Err(_)) | Either::Right(()) => return,
        }
    }
}

/// The replica of P whose `NotLeader` with no leader sends T6's writer on to node 4: the
/// rotation after it, `3 % 4 + 1`, is node 4.
pub const LAGGING: u64 = 3;

/// The replica of P whose `NotLeader` T7's writer meets after node 4's refusal, and which
/// leads P once the writer has stopped: node 1, the first of the cached voters, where the
/// correct client goes after node 4 (K4).
// D-195
pub const FOLLOWER: u64 = 1;

/// How long T7 runs on after it moved P's lead off [`FOLLOWER`], many heartbeats, so that
/// [`FOLLOWER`] knows the leader its `NotLeader` names.
const FOLLOWS: Duration = Duration::from_millis(200);

/// Transfers P's lead from `leader` to `to`, asked from `at`'s admin address `admin`, and
/// says whether `to` traced that it leads P at a term above `above` within
/// [`TRANSFER_BUDGET`].
// D-195
fn move_lead(sim: &mut Sim, at: NodeId, (leader, to): (u64, u64), admin: u64, above: u64) -> bool {
    let from = sim.trace_len();
    {
        let env = sim.env(at);
        let inner = env.clone();
        env.spawn("transfer", transfer_range(inner, leader, PARENT, to, admin));
    }
    watch(sim, from, TRANSFER_BUDGET, SLICE, |record| {
        matches!(&record.event, TraceEvent::RaftLeader { server, range: PARENT, term, .. }
            if *server == to && *term > above)
        .then_some(())
    })
    .is_some()
}

/// Delivers `bytes`, a send of the writer's, to server `to` again, from the writer's own
/// address, which the writer no longer holds, and runs on [`UNHELD_RUN`]. Says whether the
/// copy left that address.
// D-195
fn deliver_late_copy(sim: &mut Sim, at: NodeId, to: u64, bytes: Bytes) -> bool {
    let from = sim.trace_len();
    {
        let env = sim.env(at);
        let inner = env.clone();
        env.spawn(
            "late-duplicate",
            late_duplicate(inner, UNHELD_WRITER, to, bytes),
        );
    }
    sim.run_for(UNHELD_RUN);
    writer_bytes(&sim.trace(), from, to).is_some()
}

/// How long T6 waits for [`LAGGING`], cut off from P's leader, to stand as a
/// pre-candidate: past the longest election timeout, twice.
const LAG_BUDGET: Duration = Duration::from_secs(1);

/// How long T6 runs from the writer's start before the heal, and T7 before it moves P's
/// lead, at the least ([`run_writer_out`]): three times the write's deadline, and more.
const WRITER_DONE: Duration = Duration::from_millis(200);

/// Runs `sim` from the writer's start until the writer has stopped and let its address go:
/// `WRITER_DONE`, and on while its one operation is not over, for at most [`LAG_BUDGET`]
/// more. Only `ClientRetriesRefuser` goes on so long: the client as built looks the key up
/// after a refusal with no deadline, and sends the write again after that. A run that healed
/// and moved P's lead with that send still to come had node 1 take it as the lead left, and
/// win the lead back with the longer log.
// D-195
fn run_writer_out(sim: &mut Sim, stats: &crate::raft::SharedStats) {
    let over = || {
        let stats = lock(stats);
        stats.completed + stats.abandoned > 0
    };
    sim.run_for(WRITER_DONE);
    if over() {
        return;
    }
    let limit = sim.now() + LAG_BUDGET;
    while !over() && sim.now() < limit {
        sim.run_for(CLIENT_SLICE);
    }
    // The writer pauses after its operation, and stops after that.
    sim.run_for(crate::raft::OP_GAP);
}

/// **T6: a replica the write's own first send reached, and which answered `NotLeader`,
/// proposes the network's late copy of that send once it leads P** (SHARD.md §3; D-195,
/// K3; the amended ruling's T6), for `seed` under `(range_variants, node)`, on the file's
/// four nodes and lossless network.
///
/// 1. The cluster settles, and `L` is P's leader; where that is [`LAGGING`], P's lead is
///    transferred to node 1 first.
/// 2. `L`'s messages to [`LAGGING`] are blocked, one way, until it stands as a
///    pre-candidate of P, knowing no leader.
/// 3. The writer, the sweeps' client on one put of P's key with no hint for P, sends W
///    first to [`LAGGING`], which answers `NotLeader` with no leader. The writer rotates
///    to node 4, which holds no replica of P and refuses it.
/// 4. Once the writer has stopped, `WRITER_DONE` after its start or later, the link heals,
///    and once [`LAGGING`] follows `L` again, P's lead is transferred from `L` to it.
/// 5. Once [`LAGGING`] leads P, the network's late copy of W's send to it arrives: the
///    bytes the writer's socket sent there, from the writer's own address, which the
///    writer no longer holds. [`LAGGING`] has proposed nothing for the write, so it
///    proposes the copy.
/// 6. The run goes on `UNHELD_RUN`.
///
/// The correct client, one of whose sends of W's number had been answered by a replica,
/// sends nothing more after node 4's refusal and waits out its deadline: W takes effect
/// once, by the copy. `ClientKeepsSeqPastPending`, K3 as first ruled, keeps the number
/// past the refusal and sends it to `L`, which proposes it, and the copy is a second
/// proposal by another leader. So it is under `ClientRetriesRefuser`, the client as built,
/// which resends under a fresh number, where its lookup leaves time for the resend.
/// `UnheldLocalDropped`, the node as built, leaves node 4 silent, and the writer waits out
/// its deadline, as it did before D-195. A run whose step does not happen within its
/// budget, or whose writer's first two sends are not [`LAGGING`]'s and node 4's, is not
/// built.
// D-195
#[must_use]
#[allow(clippy::too_many_lines)]
pub fn run_unheld_late_duplicate(
    seed: u64,
    (range_variants, node): (RangeVariants, NodeVariants),
) -> UnheldClient {
    let DirectedNodes {
        mut sim,
        nodes,
        clients,
        mut report,
    } = directed_nodes(
        seed,
        (range_variants, node),
        ClientCase::LateDuplicate,
        ClientNet::Lossless,
    );
    sim.run_for(SETTLE);
    let Some((mut leader, term)) = leader_and_term(&sim.trace(), PARENT) else {
        return unbuilt(report, &sim, format!("P had no leader after {SETTLE:?}"));
    };
    if leader == LAGGING {
        if !move_lead(&mut sim, clients[1], (LAGGING, 1), 1, term) {
            return unbuilt(
                report,
                &sim,
                format!("P's lead did not move from node {LAGGING} to node 1"),
            );
        }
        leader = 1;
    }
    report.leader = Some(leader);
    let term = leader_and_term(&sim.trace(), PARENT).map_or(term, |(_, term)| term);
    let from = sim.trace_len();
    sim.block(nodes[leader as usize - 1], nodes[LAGGING as usize - 1]);
    let lagging = watch(&mut sim, from, LAG_BUDGET, CLIENT_SLICE, |record| {
        matches!(
            &record.event,
            TraceEvent::RaftTerm {
                server: LAGGING,
                range: PARENT,
                role: "pre-candidate",
                ..
            }
        )
        .then_some(())
    });
    if lagging.is_none() {
        return unbuilt(
            report,
            &sim,
            format!("node {LAGGING} did not stand as P's pre-candidate within {LAG_BUDGET:?}"),
        );
    }
    let stats = crate::raft::SharedStats::default();
    let from = sim.trace_len();
    spawn_unheld_writer(&sim, clients[0], range_variants, LAGGING, &stats);
    run_writer_out(&mut sim, &stats);
    let records = sim.trace();
    let sends: Vec<u64> = records[from..]
        .iter()
        .filter_map(|record| match &record.event {
            TraceEvent::ClientSend { client, to, .. } if *client == UNHELD_WRITER_PROCESS => {
                Some(*to)
            }
            _ => None,
        })
        .take(2)
        .collect();
    if sends != [LAGGING, NODES] {
        report.stats[0] = lock(&stats).clone();
        return unbuilt(
            report,
            &sim,
            format!("the writer's first two sends went to {sends:?}, not [{LAGGING}, {NODES}]"),
        );
    }
    let Some(bytes) = writer_bytes(&records, from, LAGGING) else {
        return unbuilt(report, &sim, "no bytes of the writer's send".into());
    };
    sim.heal();
    // The transfer's `TimeoutNow` counts only at a server that knows the leader sending
    // it, so the transfer waits for `L`'s first message since the heal to reach LAGGING.
    let from = sim.trace_len();
    let following = watch(&mut sim, from, LAG_BUDGET, CLIENT_SLICE, |record| {
        matches!(
            &record.event,
            TraceEvent::RaftTerm {
                server: LAGGING,
                range: PARENT,
                role: "follower",
                ..
            }
        )
        .then_some(())
    });
    if following.is_none() {
        report.stats[0] = lock(&stats).clone();
        return unbuilt(
            report,
            &sim,
            format!("node {LAGGING} did not follow P's leader within {LAG_BUDGET:?} of the heal"),
        );
    }
    if !move_lead(&mut sim, clients[1], (leader, LAGGING), 2, term) {
        report.stats[0] = lock(&stats).clone();
        return unbuilt(
            report,
            &sim,
            format!("P's lead did not move from node {leader} to node {LAGGING}"),
        );
    }
    report.copied = deliver_late_copy(&mut sim, clients[0], LAGGING, bytes);
    report.stats[0] = lock(&stats).clone();
    if !report.copied {
        return unbuilt(
            report,
            &sim,
            "the late copy did not leave the writer's address".into(),
        );
    }
    report.records = sim.trace();
    report
}

/// **T7: a follower that answered a send of the write `NotLeader` leads P after the leader
/// has applied the write, and proposes the network's late copy of that send** (SHARD.md §3,
/// §9; D-195, the ruling on K3's scope; #21), for `seed` under `(range_variants, node)`,
/// the writer's first send going to `first`, on the file's four nodes and lossless network.
/// It is T6 with the two answers in the other order.
///
/// 1. The cluster settles, and `L` is P's leader; where that is [`FOLLOWER`], P's lead is
///    transferred to node 2 first, and the run goes on `FOLLOWS`.
/// 2. The writer, the sweeps' client on one put of P's key with no hint for P, sends W
///    first to `first`: node 4, which holds no replica of P and refuses it, or
///    [`FOLLOWER`].
/// 3. Once the writer has stopped, `WRITER_DONE` after its start or later, P's lead is
///    transferred from `L` to [`FOLLOWER`].
/// 4. Once [`FOLLOWER`] leads P, the network's late copy of W's first send to it arrives,
///    where the writer sent W there: the bytes the writer's socket sent, from the writer's
///    own address, which the writer no longer holds. The run goes on `UNHELD_RUN`.
///
/// The correct client, sent first to node 4, goes on past its refusal, every send of W's
/// number so far refused with no replica, to [`FOLLOWER`], and by its `NotLeader` to `L`,
/// which applies W; [`FOLLOWER`] has no record of `L`'s proposal and proposes the copy. The
/// client before D-195, sent first to [`FOLLOWER`], does the same; sent first to node 4,
/// silent as built, it gives up there, and there is no copy to deliver. **It is a residual
/// and not what is wanted**: only a record of the client's writes that travels with the
/// range closes it (#21). A run whose step does not happen within its budget is not built.
// D-195
#[must_use]
pub fn run_unheld_copy_at_follower(
    seed: u64,
    (range_variants, node): (RangeVariants, NodeVariants),
    first: u64,
) -> UnheldClient {
    let DirectedNodes {
        mut sim,
        clients,
        mut report,
        ..
    } = directed_nodes(
        seed,
        (range_variants, node),
        ClientCase::LateDuplicateAtFollower { first },
        ClientNet::Lossless,
    );
    sim.run_for(SETTLE);
    let Some((mut leader, mut term)) = leader_and_term(&sim.trace(), PARENT) else {
        return unbuilt(report, &sim, format!("P had no leader after {SETTLE:?}"));
    };
    if leader == FOLLOWER {
        if !move_lead(&mut sim, clients[1], (FOLLOWER, 2), 1, term) {
            return unbuilt(
                report,
                &sim,
                format!("P's lead did not move from node {FOLLOWER} to node 2"),
            );
        }
        sim.run_for(FOLLOWS);
        let Some(now) = leader_and_term(&sim.trace(), PARENT) else {
            return unbuilt(report, &sim, "P's leader left no trace".into());
        };
        (leader, term) = now;
    }
    report.leader = Some(leader);
    let stats = crate::raft::SharedStats::default();
    let from = sim.trace_len();
    spawn_unheld_writer(&sim, clients[0], range_variants, first, &stats);
    run_writer_out(&mut sim, &stats);
    report.stats[0] = lock(&stats).clone();
    let sent = writer_bytes(&sim.trace(), from, FOLLOWER);
    if !move_lead(&mut sim, clients[1], (leader, FOLLOWER), 2, term) {
        return unbuilt(
            report,
            &sim,
            format!("P's lead did not move from node {leader} to node {FOLLOWER}"),
        );
    }
    match sent {
        Some(bytes) => {
            report.copied = deliver_late_copy(&mut sim, clients[0], FOLLOWER, bytes);
            if !report.copied {
                return unbuilt(
                    report,
                    &sim,
                    "the late copy did not leave the writer's address".into(),
                );
            }
        }
        None => sim.run_for(UNHELD_RUN),
    }
    report.records = sim.trace();
    report
}

//! The node as a running server: the ranges of one node, fixed at bootstrap from
//! configuration (SHARD.md §2, §4; §12's Stage B and Stage C's bootstrap).
//!
//! [`mod@node`](crate::node) is the node's *schedule* — one ticker, every core, Q41's
//! round — over a [`Host`] it drives. This module is that host: one engine, one
//! socket, one inbox, one `raft` task and one `apply` task, and a Raft store and a
//! core **per range**, each under its own key prefix (`KeyPrefix::group`, D-060).
//!
//! What configuration names is §2 generalised. A server's configuration today names
//! "the voters a fresh store starts with" (`initial_voters`); a node's names *the
//! ranges it hosts* and **the bootstrap nodes** ([`ServerConfig::bootstrap`]): range
//! 0's replicas, the voters every range fixed at bootstrap starts with, and where the
//! root and the meta range live for good (§2; Q7, Q9). A bootstrap node whose store
//! holds no digest writes the initial state — every hosted range's Raft state and
//! descriptor, range 0's meta descriptor, counter, node records and digest, range 1's
//! record per user range — in one synced batch before its tasks run
//! ([`initial_state`]), hosts ranges 0 and 1 beside the configured user ranges, and
//! traces `RangeCreated { cause: bootstrap }` for each replica and `MetaApplied {
//! index: 0 }` once (§8). A node not named starts, until this stage's placeholders
//! (§5, Q22), with the configured user ranges as replicas of an empty configuration,
//! which is how D-076 started a joining server. Nothing here yet changes a descriptor
//! after its first and nothing routes: a client takes its key's range from the
//! scenario's fixed map and puts it on every message ([`mod@client`](crate::client)).
//! D-096.
//!
//! Each core is seeded from `n{id}/r{range}/protocol` (Q13, D-057): two ranges on one
//! node draw different election timeouts, which is what keeps four ranges from
//! campaigning in lockstep.
//!
//! **What this slice's node does not do, and what happens if it is asked to.** The
//! snapshot paths are the snapshot slice's and Q15's refusal and re-seed are their
//! own slice's; neither is wired here. A core that asks for a snapshot action —
//! a take, a stream to a follower behind the compacted prefix — is counted in
//! [`Gaps::snapshot_actions`] and nothing else happens, and a store refused for lost
//! state stops the node with its loss marked. Both are asserted at zero by the
//! scenarios that run this node, with the reason, rather than left to be discovered
//! (CONTRIBUTING.md's rule for a pinned situation's absence).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io;
use std::net::SocketAddr;
use std::num::NonZeroU64;
use std::ops::Range as KeyRange;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::{
    ApplyEffect, CollectionRefusal, FileSystem, MetaDescriptor, MismatchAt, RangeCause, RangeState,
    RecoveredAs,
};
use ananke_env::{
    Clock, Decision, Either, Environment, Instant, Network, Rng, Socket, TraceEvent, copy_of,
    error_while, race,
};
use ananke_raft::apply::{Command, Outcome, SplitRefusal, apply_command, user_key, user_key_of};
use ananke_raft::client::{Reply, Request, Response};
use ananke_raft::core::{FRAME_ROOM, RaftConfig, Role, SnapshotAction, Variant, Variants};
use ananke_raft::format::{Verdict, check_format, record_numbered_format};
use ananke_raft::message::{Incarnation, NO_STORE};
use ananke_raft::node::{Start, StartOrder, start_store};
use ananke_raft::queue::Queue;
use ananke_raft::snapshot::Repair;
use ananke_raft::store::{
    FIRST_INCARNATION, KeyPrefix, PURPOSE_CONFIG, PURPOSE_LOG, PURPOSE_META, RAFT_TENANT,
    RaftStore, Recovered, SnapshotRecord, initial_state_into, key, mark_store, mark_store_lost,
    marker, promise_at, split_state_into,
};
use ananke_raft::types::{Configuration, Entry, Index, Payload, ServerId, Term};
use ananke_raft::{Input, Message, Output, Persist, Raft};
use ananke_storage::engine::WalkVariant;
use ananke_storage::{EngineConfig, WriteBatch};
use bytes::Bytes;

use self::merge::coordinate::Merges;
pub use self::merge::coordinate::{merge_client, merge_tick_client};
pub(crate) use self::merge::joins::JoinLookup;
use crate::client::{CollectionRead, RangedRequest, RangedResponse, is_ranged, is_too_large};
use crate::collection::{
    ASKS_AFTER, Candidate as RemovalCandidate, Collection, Mark, Marks, Observed, Queries,
    QuietRanges, RemovalProof, refusal,
};
use crate::descriptor::{FIRST_GENERATION, RangeDescriptor};
use crate::frame::decode;
use crate::identity::{Named, named};
use crate::ids::{self, IdBlocks};
use crate::inbox::{Inbox, Received};
use crate::install::{self, SnapAnswer, SnapJob};
use crate::made_after;
use crate::merge::{AbortRecord, Entry as MergeEntry, Question};
use crate::meta;
use crate::node::{
    Answer, Applier, ApplyJob, ApplyWork, Boxed, BoxedPersist, CoreWork, Host, Node,
    NodeConfig as TaskConfig, apply,
};
use crate::once::{self, Places};
use crate::open_splits::{self, OpenSplit};
use crate::outbox::Outbox;
use crate::promise::Promise;
use crate::range::RangeId;
use crate::range_variant::{RangeVariant, RangeVariants};
use crate::registry::{self, Joining, NodeRecord, PeerLookup, RootAnswers};
use crate::reseed::{Candidate, StartDir, UNFINISHED_RESEED, generation_of, reseed_dir, start_dir};
use crate::room::{NewWork, Space, bytes_of};
use crate::round::{Cores, HeldFor, Unheld};
use crate::snapshot::{self, Identity, Snapshots};
use crate::summary::{Described, NodeSummary};
use crate::system::{self, FIRST_USER_RANGE, LeaseRecord, META_RANGE, MetaRecord, ROOT_RANGE};
use crate::variant::{NodeVariant, NodeVariants};

mod merge;
mod parked;
mod reads;
pub(crate) use parked::Owed;
use reads::Reads;

/// One range as configuration fixes it at bootstrap (SHARD.md §2): a user range,
/// whose bounds are user keys, or one of the two system ranges, whose bounds are
/// their own ([`Range::root`], [`Range::meta`]).
///
/// The span is what the replica's descriptor and its `RangeCreated` carry (§1, §8),
/// encoded by [`Range::span`]. Until Stage C's routing slice nothing on the node
/// reads a descriptor to decide anything: a client takes its key's range from the
/// scenario's fixed map and puts it on every message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Range {
    /// The range's id.
    pub id: RangeId,
    /// The span's first key: a user key for a user range.
    pub start: Bytes,
    /// The key past the span's last: a user key for a user range.
    pub end: Bytes,
}

impl Range {
    /// Range 0, the root, over the system tenant's root table (SHARD.md §1, §2).
    // D-096
    #[must_use]
    pub fn root() -> Self {
        let span = system::root_span();
        Self {
            id: ROOT_RANGE,
            start: span.start,
            end: span.end,
        }
    }

    /// Range 1, the meta range, over the system tenant's meta table.
    // D-096
    #[must_use]
    pub fn meta() -> Self {
        let span = system::meta_span();
        Self {
            id: META_RANGE,
            start: span.start,
            end: span.end,
        }
    }

    /// Whether this is one of the two system ranges, whose bounds are encoded already.
    #[must_use]
    pub fn is_system(&self) -> bool {
        self.id.is_system()
    }

    /// The span over the engine's key order (SHARD.md §1): the system ranges' bounds
    /// as they are, a user range's under the user tenant.
    // D-096: every span the node names is an interval of encoded keys.
    #[must_use]
    pub fn span(&self) -> KeyRange<Bytes> {
        if self.is_system() {
            self.start.clone()..self.end.clone()
        } else {
            user_key(&self.start)..user_key(&self.end)
        }
    }
}

/// How a node is configured (SHARD.md §2): its id, its address, the address book,
/// the ranges it hosts and the voters each of them starts with.
#[derive(Clone, Debug)]
pub struct ServerConfig {
    /// This node.
    pub id: ServerId,
    /// The address it binds, and that the others know it by. One that is given its socket may listen elsewhere
    /// (D-328).
    pub listen: SocketAddr,
    /// Fixed peer addresses, including the bootstrap voters. A peer first added
    /// by an operator can be reached through its record in range 0.
    pub servers: Vec<(ServerId, SocketAddr)>,
    /// The user ranges fixed at bootstrap: the ranges a bootstrap node's initial state
    /// writes. Four in Stage B's scenarios, which is the plan's parameter and not a
    /// measurement. A node that is not a bootstrap node hosts none of them.
    pub ranges: Vec<Range>,
    /// Range 0's replicas, the bootstrap nodes (SHARD.md §2; Q7, Q9): the voters every
    /// range fixed at bootstrap starts with, and where ranges 0 and 1 live for good.
    /// There are exactly [`BOOTSTRAP_NODES`] of them, the replication factor (Q7, Q32),
    /// and a node configured with any other number does not start. A node whose id is
    /// among them is a bootstrap node: fresh, it writes the initial state. Any other node
    /// is a node that joins: it starts holding nothing, and a range's replica is made on
    /// it when a leader's message makes it a placeholder of the range and the snapshot
    /// that placeholder asks for is installed (§2, §5, Q22). A replica whose store
    /// already holds a configuration uses that one instead (D-029).
    // D-096: the bootstrap nodes named in configuration.
    // D-109: exactly three, and a node that joins holds nothing.
    pub bootstrap: Vec<ServerId>,
    /// The cores' parameters.
    pub raft: RaftConfig,
    /// The engine's; one engine for the whole node (Q2).
    pub engine: EngineConfig,
    /// The node's inbox bound, in bytes (Q14, D-072).
    pub inbox_bytes: usize,
    /// Q14's per-node cap on snapshot streams *received and assembled*. Nothing caps
    /// the streams a leader sends (D-043).
    ///
    /// D-075 fixes no default on purpose — the re-seed shape sets it to two, below its
    /// four ranges, so re-seeds toward one node wait for one another, and a wrong
    /// default would be invisible. A scenario that is not about the cap sets it at or
    /// above the node's range count, so no stream waits by accident.
    // PROPOSED(D-075): the receive cap is a node setting with no default.
    pub snapshot_cap: usize,
    /// The block of range ids a refill grants, and the ids left in a node's block at
    /// or below which it asks for the next (SHARD.md §5, Q17): tunable, and chosen on
    /// D-092's measurement in `sim/shard.rs`, how often a split finds an empty block,
    /// printed at every tier there (D-099; D-113).
    // D-099
    pub id_block: u64,
    /// See `id_block`.
    pub refill_at: u64,
    /// How many ticks the coordinator of a merge waits for the range to its right before it gives the
    /// attempt up (SHARD.md §6, Q24; D-191). There is no default, since a wrong one would be invisible.
    /// A node that is given none refuses every request to merge, and gives up at once an attempt that
    /// it finds. A longer wait keeps the right range frozen longer where one of its replicas cannot
    /// come. Safety does not rest on it. An operator's request has a bound of its own, so a short wait
    /// refuses none.
    // D-261
    pub merge_wait: Option<NonZeroU64>,
    /// A test's instrument and no variant of §10: a rule that this node's coordinators do without. It is
    /// there for [`Rule::Gate`](crate::merge::Rule::Gate), which shape (e) of SHARD.md §10 proves by its
    /// absence. A node that ships has `None`.
    // D-271
    pub merge_without: Option<crate::merge::Rule>,
    /// How many reads of one range may wait on this node for their confirmation. While as many wait
    /// it refuses each further one as it comes, with `NotLeader` and no hint, which tells a client to
    /// ask again later. A read counts from its coming until the core hands it back to be served. So one
    /// counts too that a majority or the lease has confirmed and that waits for its entry to be applied,
    /// and a leader in good order refuses reads where its applies lag far behind.
    ///
    /// The number counts reads and not their bytes: a node keeps up to that many for each range that it
    /// leads, each with its key. It also says how soon a client hears of a leader that nobody confirms.
    /// So it has to be more than the clients of a range have in flight with it under an honest load. Zero
    /// refuses every read. The simulator gives its nodes no bound here, and holds what waited to its own
    /// number instead ([`READS_OUTSTANDING`]).
    // D-289, D-295
    pub reads_outstanding: usize,
    /// Whether a leader's lease may answer a client's read (RAFT.md §1). It governs reads alone. A
    /// server keeps its promise to its leader either way (D-215), since the leader may be one that
    /// reads by a lease that counts on it.
    ///
    /// The lease runs by the leader's clock. Where the machine stands still and its clock with it,
    /// the lease outlasts the promise behind it, and a read misses what the others have answered
    /// since. So it has to stay off on every machine that can be put to sleep, paused, moved to
    /// another host or restored: on a laptop, and on a virtual machine unless its host does none of
    /// these. No clock inside a paused virtual machine can notice the pause. With it off a read waits
    /// until a majority has answered a heartbeat that was sent after the read came.
    ///
    /// There is no default, since a wrong one would be invisible.
    // D-296
    pub lease_reads: bool,
    /// The node's known-buggy variants (the round's and the wire's).
    pub node: NodeVariants,
    /// The range layer's known-buggy variants (SHARD.md §10, Q37), carried beside
    /// `node`'s and the cores' `raft.variants` and read only where the range layer's
    /// rules are kept: the receipt and serving checks, the apply check, the meta
    /// range's apply and the lease record read at the start; and, for its two
    /// instruments, the start's choice of bootstrap and the draw of a replica's
    /// incarnation at a re-seed and at a split.
    // D-105: the range layer's own variant set.
    // PROPOSED(D-108): and its two instruments, read at the start and at a creation.
    pub range_variants: RangeVariants,
    /// The rebalancer (SHARD.md §7, Q29), which works on the node that leads range 0. `None` runs
    /// none: no task is started, nobody is asked and nothing is traced. Every node of a cluster
    /// that is to be rebalanced needs it, since any bootstrap node can come to lead range 0.
    // D-257
    pub rebalance: Option<RebalanceConfig>,
    /// Whether the node traces each round of its `raft` task ([`TraceEvent::NodeRound`]). It has some
    /// hundred rounds a second with nothing to do, so a run asks for them only to read them.
    // D-274
    pub trace_rounds: bool,
    /// Who the node is, where whoever starts it has read that from the node's disk ([`crate::identity`]).
    /// Such a node founds nothing: its first state was on the disk before it was a member, and an engine
    /// without one ends the start. Each engine that a re-seed makes is marked with the store's number,
    /// and [`NodeFile::rebuilt`](crate::identity::NodeFile::rebuilt) says whether a re-seed made the
    /// one that is there. Its packets have a head, and it knows the three by their names:
    /// `crate::identity::run` puts these into `servers` and `listen` (D-308).
    /// `None` is a node that takes an empty engine for a new one, as every node did before D-306
    /// (ananke#43).
    // D-306
    pub identity: Option<crate::identity::Identity>,
}

/// How many bootstrap nodes a cluster has: exactly as many as the replication factor,
/// three (SHARD.md §2; Q7, Q32). §7's moves are one-for-one and never change a range's
/// voter count, so the bootstrap nodes fix every range's for good, and five would leave
/// every range at five voters.
// D-109: exactly three bootstrap nodes, enforced.
pub const BOOTSTRAP_NODES: usize = 3;

/// The group a node that hosts no range opens its engine through (SHARD.md §2): the
/// node's anchor, a store under a group no range takes — range ids count up from 3 in
/// blocks range 0 grants (Q17) and never reach it — which holds nothing but its own
/// incarnation key, is never a replica, and is what the node's later replicas are
/// opened beside. A node that hosts a range opens its engine through that range's
/// store instead, as it always has.
// D-109: a node that joins holds nothing, and opens its engine through this.
pub const ANCHOR_GROUP: u64 = u64::MAX;

/// Whether `bootstrap` names exactly [`BOOTSTRAP_NODES`] nodes, each once (SHARD.md §2;
/// Q7, Q32).
///
/// # Errors
///
/// Why it does not, in words the node's failure carries.
// D-109: exactly three bootstrap nodes, enforced.
pub fn bootstrap_is_three(bootstrap: &[ServerId]) -> Result<(), String> {
    let mut distinct = bootstrap.to_vec();
    distinct.sort_unstable();
    distinct.dedup();
    if bootstrap.len() != BOOTSTRAP_NODES || distinct.len() != BOOTSTRAP_NODES {
        return Err(format!(
            "configuration names the bootstrap nodes {bootstrap:?}, where there are exactly \
             {BOOTSTRAP_NODES}, each once: as many as the replication factor (SHARD.md §2; \
             Q7, Q32)"
        ));
    }
    Ok(())
}

/// The initial state a fresh bootstrap node writes (SHARD.md §2), computed from
/// configuration alone, as one batch, and the descriptors range 1's first record
/// names for the trace: for every range in `hosted` its configuration at index 0 and its
/// first incarnation ([`initial_state_into`]) and its descriptor at generation 1
/// with the bootstrap nodes as voters (§1); in range 0's state the meta range's
/// descriptor, the range-id counter one past the highest configured id with no block
/// leased (§5, Q17), one node record per bootstrap node (Q8) and the digest of the
/// bootstrap configuration (Q7); in range 1's state a record per user range, keyed by
/// end key (§1, Q4). Every bootstrap node computes the same bytes from the same
/// configuration, which is what check 7 reads off their creations.
///
/// `configured` is every range that configuration names, and `hosted` those of them that this
/// node may hold. They are the same on a node that has left none. The state of ranges 0 and 1 is
/// theirs on every node, so it names every configured range. The state of a replica is the
/// node's own. A node that has left a range and lost its engine's directory finds itself fresh
/// again, and a descriptor written for that range would be a replica at the first generation,
/// from before the removal. The next start would find it in the engine and open it.
// D-096
// D-211: no replica of a range that the node has left.
#[must_use]
pub fn initial_state(
    bootstrap: &[ServerId],
    servers: &[(ServerId, SocketAddr)],
    configured: &[Range],
    hosted: &[Range],
) -> (WriteBatch, Vec<MetaDescriptor>) {
    let mut batch = WriteBatch::new();
    let config = Configuration::of(bootstrap);
    for range in hosted {
        let prefix = KeyPrefix::group(range.id.get());
        initial_state_into(&prefix, &config, &mut batch);
        batch.put(
            prefix.descriptor_key(),
            bootstrap_descriptor(range, bootstrap).encode(),
        );
    }
    root_state_into(bootstrap, servers, configured, &mut batch);
    let meta_descriptors = meta_state_into(bootstrap, configured, &mut batch);
    (batch, meta_descriptors)
}

/// The descriptor every range fixed at bootstrap starts with: its span at the first
/// generation, with the bootstrap nodes as voters (SHARD.md §2).
// D-098: `initial_state`'s pieces, so a replica of a system range opened on
// an empty store can write its index-0 state from configuration alone.
#[must_use]
pub fn bootstrap_descriptor(range: &Range, bootstrap: &[ServerId]) -> RangeDescriptor {
    let span = range.span();
    RangeDescriptor {
        range: range.id,
        start: span.start,
        end: span.end,
        generation: FIRST_GENERATION,
        voters: bootstrap.to_vec(),
        state: RangeState::Live,
        since: 0,
    }
}

/// Range 0's state at index 0 (SHARD.md §2): the meta range's descriptor, the
/// range-id counter one past the highest hosted id with no block leased, a node record
/// per bootstrap node and the digest of the bootstrap configuration.
// D-098
pub fn root_state_into(
    bootstrap: &[ServerId],
    servers: &[(ServerId, SocketAddr)],
    hosted: &[Range],
    batch: &mut WriteBatch,
) {
    let mut counter = FIRST_USER_RANGE;
    for range in hosted {
        if range.id == META_RANGE {
            batch.put(
                system::meta_descriptor_key(),
                bootstrap_descriptor(range, bootstrap).encode(),
            );
        }
        if !range.is_system() {
            counter = counter.max(range.id.get() + 1);
        }
    }
    batch.put(system::counter_key(), system::encode_counter(counter));
    for node in bootstrap {
        if let Some((_, addr)) = servers.iter().find(|(id, _)| id == node) {
            batch.put(
                system::node_key(*node),
                Bytes::from(addr.to_string().into_bytes()),
            );
        }
    }
    batch.put(system::digest_key(), digest_of(bootstrap, servers, hosted));
}

/// The digest of the bootstrap configuration as range 0 keeps it, over the `configured` ranges.
fn digest_of(
    bootstrap: &[ServerId],
    servers: &[(ServerId, SocketAddr)],
    configured: &[Range],
) -> Bytes {
    system::encode_digest(digest(bootstrap, servers, configured))
}

fn digest(bootstrap: &[ServerId], servers: &[(ServerId, SocketAddr)], configured: &[Range]) -> u32 {
    let spans: Vec<(RangeId, Bytes, Bytes)> = configured
        .iter()
        .map(|range| {
            let span = range.span();
            (range.id, span.start, span.end)
        })
        .collect();
    system::digest(bootstrap, servers, &spans)
}

/// The digest of what a cluster is founded with, as `NODE` keeps it
/// ([`Configured::founding`](crate::identity::Configured::founding)): the three nodes that found it and
/// its ranges, 0 and 1 among them. It is the number that range 0 has of a cluster whose nodes know who
/// they are. No address is in it, since a node may get another one (ananke#43).
// D-310
#[must_use]
pub fn founding(config: &ServerConfig) -> u32 {
    let mut three = config.bootstrap.clone();
    three.sort_unstable();
    let names: Vec<_> = three.iter().map(|id| (*id, named::name(*id))).collect();
    digest(&three, &names, &every_range(config))
}

/// Ranges 0 and 1, and those that `config` names: all that a cluster has when it is founded.
#[must_use]
pub fn every_range(config: &ServerConfig) -> Vec<Range> {
    let system = [Range::root(), Range::meta()].into_iter();
    system.chain(config.ranges.iter().cloned()).collect()
}

/// Why a node does not start on a store that another configuration has founded: [`run`]'s error holds
/// it.
// D-299
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AnotherCluster;

impl std::fmt::Display for AnotherCluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(
            "the store was founded with another configuration of the cluster: its nodes, their \
             addresses and the three that found it stay as they were at the first start",
        )
    }
}

impl std::error::Error for AnotherCluster {}

/// Why a node that knows who it is does not start on an engine without the first state of its
/// cluster: [`run`]'s error holds it.
// D-306
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NoFirstState;

impl std::fmt::Display for NoFirstState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(
            "the engine has no first state, and this node had one before it was a member: what \
             the engine held is gone",
        )
    }
}

impl std::error::Error for NoFirstState {}

/// The address that a node cannot listen on, with the reason: [`run`]'s error holds it.
// D-299
#[derive(Debug)]
pub struct NoAddress {
    listen: SocketAddr,
    error: io::Error,
}

impl std::fmt::Display for NoAddress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self { listen, error } = self;
        write!(f, "the node cannot listen on {listen}: {error}")
    }
}

impl std::error::Error for NoAddress {}

impl NoAddress {
    /// The error of a node that cannot listen on `listen` because of `error`.
    #[must_use]
    pub fn at(listen: SocketAddr, error: io::Error) -> io::Error {
        io::Error::new(error.kind(), Self { listen, error })
    }
}

/// The socket of a node that listens on `listen`.
///
/// # Errors
///
/// The system's, as a [`NoAddress`].
// D-310: the program binds before it knows whether its node has a server to run.
pub async fn bind<E: Environment>(
    env: &E,
    listen: SocketAddr,
) -> io::Result<<E::Net as Network>::Socket> {
    let bound = env.net().bind(listen).await;
    bound.map_err(|error| NoAddress::at(listen, error))
}

/// Range 1's state at index 0 (SHARD.md §1, §2): a record per user range keyed by its
/// end key. Returns what `MetaApplied { index: 0 }` names.
// D-098
pub fn meta_state_into(
    bootstrap: &[ServerId],
    hosted: &[Range],
    batch: &mut WriteBatch,
) -> Vec<MetaDescriptor> {
    let mut meta_descriptors = Vec::new();
    for range in hosted {
        if range.is_system() {
            continue;
        }
        let span = range.span();
        let record = MetaRecord {
            start: span.start.clone(),
            range: range.id,
            generation: FIRST_GENERATION,
            voters: bootstrap.to_vec(),
            since: 0,
        };
        batch.put(system::meta_record_key(&span.end), record.encode());
        meta_descriptors.push(MetaDescriptor {
            range: range.id.get(),
            start: span.start.clone(),
            end: span.end.clone(),
            generation: FIRST_GENERATION,
            voters: bootstrap.iter().map(|voter| voter.0).collect(),
            won: vec![(span.start, span.end)],
        });
    }
    meta_descriptors
}

/// What the node was asked for, counted so a scenario can say whether a path was
/// reached: each counted, none silent.
///
/// The first is served now and the second is not; a scenario asserts each at the
/// figure its own configuration produces and says why, so the day a schedule reaches
/// a path the scenario did not expect it says so instead of passing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Gaps {
    /// Snapshot actions a core asked for: a take, a follower's compaction record, or
    /// a stream to a follower behind the compacted prefix. Counted whether or not the
    /// `snapshot` task served it — it does since PROPOSED D-083 (`install::job_of`) —
    /// so a scenario reads one number either way: the sweep that reaches the path
    /// asserts it above zero on every seed (PROPOSED D-086), and a scenario whose
    /// threshold keeps the path unreached asserts it zero, with that reason.
    pub snapshot_actions: u64,
    /// Client requests for a range this node does not host, each answered at receipt:
    /// `NotLeader` with no leader while the range is being created here, else
    /// `RangeMismatch` with every descriptor it holds for the key (SHARD.md §3; D-097,
    /// where D-076 failed the run; D-195, which made the node hand them over).
    pub requests_for_ranges_not_held: u64,
}

/// What a range's replica keeps between the `raft` task and the `apply` task.
struct Waiting {
    term: Term,
    from: SocketAddr,
    client: u64,
    seq: u64,
    /// The generation that a client's write names, and 0 for anything else.
    // D-267
    generation: u64,
}

/// The client work in flight for one range.
#[derive(Clone, Debug)]
enum InFlight {
    /// A proposal: answered `NotLeader` if the step rejects it, and from the apply
    /// otherwise.
    Propose {
        from: SocketAddr,
        client: u64,
        seq: u64,
        /// Whether it is a `MergeBegin`: [`Replica::begin`].
        begins: bool,
        /// [`Waiting::generation`].
        generation: u64,
    },
    /// A membership change: answered at the step, Done or NotLeader (D-029).
    Change {
        from: SocketAddr,
        client: u64,
        seq: u64,
    },
    /// A read, by the id the core was given. A core that *registers* the read answers
    /// it later, through `read_ready` or `read_dropped`, and the entry in
    /// [`Replica::reads`] is taken there; a core that refuses it at the step answers
    /// [`Output::Rejected`] and nothing else, so the id it refused is only knowable
    /// here — and without it the entry would be left behind for the life of the node.
    ///
    /// Two cores refuse at the step: one that does not lead, and — since
    /// D-129 — a *leading* one with no lease that can confirm no read. Both return
    /// before `core::on_read` pushes the read, so no `ReadDropped` ever follows for it.
    ///
    /// [`Output::Rejected`]: ananke_raft::core::Output::Rejected
    // PROPOSED(D-076): a refused read's registration is taken back at the step.
    // D-129: a leading core refuses at the step too.
    Read { id: u64 },
}

/// A read a replica's core holds until it confirms or drops it.
struct WaitingRead {
    /// Where the answer goes.
    from: SocketAddr,
    /// What was asked.
    request: Request,
    /// The node a collector's descriptor read asks for, whose removal the answer can prove
    /// ([`CollectionRead::proving`]), and `None` for every other read. A change of the
    /// range takes these reads back ([`ServerHost::register_change`]).
    // D-166
    asker: Option<ServerId>,
    /// The first two looks of a question about a merge's attempt ([`ServerHost::first_looks`]).
    /// The read of the range's state is the third.
    // D-259
    question: Option<Question>,
}

/// One replica's bookkeeping: everything the host keeps about a range.
pub(crate) struct Replica {
    /// Entries proposed and not yet applied, by index.
    pending: BTreeMap<Index, Waiting>,
    /// Requests this replica proposed, by client and sequence number, with the index
    /// and term their entry took. A copy of a request whose entry is still in the log is
    /// dropped with no answer: the entry gives the one answer, when it applies (D-026). The
    /// exception is a refill or a meta update whose entry has applied, which is proposed
    /// again and takes the new entry's place here ([`asked_until_answered`]; D-210).
    /// A write's record is read before the span, and also when its entry has left the log
    /// ([`once::may_stand`]; #327). A write that was proposed twice has both places here, as long as
    /// the first can still commit ([`once::Places`]). The record goes with the replica to
    /// [`ServerHost::left_records`] when the node gives the range up. A restart loses it. An entry
    /// that applied with no effect leaves it, unless its refusal ends the write's number
    /// ([`ServerApplier::entry_leaves_record`]).
    ///
    /// An operator's request for a merge is here with the place of the `MergeBegin` that it became,
    /// which names the attempt. A copy of it begins no other one (D-261).
    // D-249
    proposed: Proposed,
    /// The index and the term of the last `MergeBegin` that this replica proposed. Until it has
    /// applied, a leader takes neither a split nor a change of the voters
    /// ([`ServerHost::may_change`]).
    // D-259
    begin: Option<(Index, Term)>,
    /// The attempts of this range that this node has applied an abort of since it started. Each is in
    /// the trace. A coordinator goes by it ([`ServerHost::coordinate`]). It needs none from before
    /// the start, since a node that starts leads nothing.
    // D-261
    given_up: Vec<AbortRecord>,
    /// The reads handed to the core and not answered yet, by the id that each was given.
    reads: Reads,
    next_read: u64,
    /// The most reads this replica has held registered at once, so a rise is traced
    /// (`RaftReadsOutstanding`) and a tier reads its worst rather than the bound's
    /// failure string (PROPOSED D-086, on D-076's bound).
    reads_high_water: usize,
    /// The client work whose step is being driven now.
    in_flight: Option<InFlight>,
    /// The descriptor of the range that took this one in, and the index that this one was frozen at:
    /// from the switch of the merge until the core goes ([`ServerHost::refuse_waiting`]).
    // D-267
    taken_by: Option<(RangeDescriptor, Index)>,
}

/// The host's table of what each replica on the node owes its clients.
pub(crate) type Replicas = BTreeMap<RangeId, Arc<Mutex<Replica>>>;

impl Replica {
    /// A snapshot of `by` has replaced this replica, whose own descriptor was `own`
    /// ([`ServerHost::refuse_waiting`]). One that had not come to its freeze does not know where its
    /// log ended, so nothing is said of a write that waits there.
    // D-272
    pub(crate) fn replaced_by(&mut self, by: &RangeDescriptor, own: &RangeDescriptor) {
        let frozen_at = match own.state {
            RangeState::Subsumed { index, .. } => index,
            _ => Index::MAX,
        };
        self.taken_by = Some((by.clone(), frozen_at));
    }

    fn new() -> Self {
        Self {
            pending: BTreeMap::new(),
            proposed: Proposed::new(),
            begin: None,
            given_up: Vec::new(),
            reads: Reads::default(),
            next_read: 0,
            reads_high_water: 0,
            in_flight: None,
            taken_by: None,
        }
    }

    /// The registered reads this replica holds now that its core has not confirmed and,
    /// when that is more than it has ever held, the new high-water mark to trace: read at
    /// both moments the bound is checked, so the trace carries the number the bound is held to.
    // PROPOSED(D-086): a replica's registered reads' high-water mark is traced.
    fn reads_held(&mut self) -> (usize, Option<usize>) {
        // D-279: a read that is confirmed waits for its turn in the loop alone.
        let held = self.reads.unconfirmed();
        if held > self.reads_high_water {
            self.reads_high_water = held;
            (held, Some(held))
        } else {
            (held, None)
        }
    }

    /// Registers a read the core is about to be given and returns the id it is
    /// given under, with that id held as the work in flight for the step. `asker` is the
    /// node whose removal the answer can prove ([`WaitingRead::asker`]).
    fn register_read(
        &mut self,
        from: SocketAddr,
        request: Request,
        asker: Option<ServerId>,
    ) -> u64 {
        let id = self.next_read;
        self.next_read += 1;
        self.reads.insert(
            id,
            WaitingRead {
                from,
                request,
                asker,
                question: None,
            },
        );
        self.in_flight = Some(InFlight::Read { id });
        id
    }

    /// Takes back every read whose answer could prove its asker removed, in the order they
    /// were registered, each with its asker. The core still holds their ids, and what it says
    /// of one later finds nothing to answer.
    // D-166
    fn take_collection_reads(&mut self) -> Vec<(ServerId, WaitingRead)> {
        let taken = self.reads.take(|waiting| waiting.asker.is_some());
        let taken = taken.into_iter();
        taken
            .filter_map(|waiting| Some((waiting.asker?, waiting)))
            .collect()
    }

    /// The node whose address another node asks for in the read that the step refused, with that
    /// asker's address and the request's two numbers.
    // D-277
    fn refused_lookup(&self) -> Option<(SocketAddr, u64, u64, ServerId)> {
        let Some(InFlight::Read { id }) = &self.in_flight else {
            return None;
        };
        let WaitingRead { from, request, .. } = self.reads.get(id)?;
        node_asked_for(request).map(|node| (*from, request.client, request.seq, node))
    }

    /// Takes back the work in flight because the step refused it.
    ///
    /// An operator reading the range descriptor gets the leader hint, as a proposal
    /// or change does. A node that asks a leader where another node is gets the address
    /// ([`Replica::refused_lookup`]). Other refused reads time out at the client. Their
    /// registration is taken back here because the core will never name its id again.
    ///
    /// `leave_the_read` is [`NodeVariant::RefusedReadLeft`], the node as it was: the
    /// registration is left in `reads` and nothing ever takes it out again. The
    /// buggy half runs the same path the node runs, and not a copy of it written in
    /// a test (D-076's review).
    // PROPOSED(D-076): a refused read's registration is taken back at the step.
    fn refuse(&mut self, leave_the_read: bool) -> Option<(SocketAddr, u64, u64)> {
        match self.in_flight.take()? {
            InFlight::Propose {
                from, client, seq, ..
            }
            | InFlight::Change { from, client, seq } => Some((from, client, seq)),
            InFlight::Read { id } => {
                if !leave_the_read
                    && let Some(WaitingRead { from, request, .. }) = self.reads.remove(id)
                    && matches!(
                        request.command,
                        Command::DescribeRange | Command::MergeStatus { .. }
                    )
                {
                    return Some((from, request.client, request.seq));
                }
                None
            }
        }
    }
}

/// How many proposals a replica remembers against duplicates (the server's figure).
const PROPOSED_REMEMBERED: usize = 4096;

/// How many ranges' records a node keeps after it gave the ranges up.
// D-249
const RECORDS_KEPT: usize = 64;

/// A replica's record of the requests that it proposed: [`Replica::proposed`].
type Proposed = BTreeMap<(u64, u64), Places>;

/// The records of the last [`RECORDS_KEPT`] ranges that a node gave up, in the order in which it
/// gave them up. By range id would be wrong: the left half of a split keeps its id, so a range that
/// was given up just now can have the lowest id of all.
// D-249
#[derive(Default)]
struct LeftRecords(VecDeque<(RangeId, Proposed)>);

impl LeftRecords {
    /// Keeps `record` for `range`, given up now, and drops what was given up first.
    fn keep(&mut self, range: RangeId, record: Proposed) {
        let mut all = self.take(range);
        all.extend(record);
        self.0.push_back((range, all));
        while self.0.len() > RECORDS_KEPT {
            self.0.pop_front();
        }
    }

    /// Whether a replica of `range` that the node gave up had proposed the write `(client, seq)`.
    fn has(&self, range: RangeId, write: (u64, u64)) -> bool {
        self.0
            .iter()
            .any(|(left, record)| *left == range && record.contains_key(&write))
    }

    /// The record of `range`, for a new replica of it.
    fn take(&mut self, range: RangeId) -> Proposed {
        let at = self.0.iter().position(|(left, _)| *left == range);
        at.and_then(|at| self.0.remove(at))
            .map_or_else(Proposed::new, |(_, record)| record)
    }
}

/// How many reads one replica may have registered and not yet answered or refused, where the load
/// is clients like the simulator's. The sweeps hold every replica to it, by the high-water mark
/// that the node traces ([`TraceEvent::RaftReadsOutstanding`]). It is no setting for a node that
/// serves other clients: that is [`ServerConfig::reads_outstanding`].
///
/// A registration lives from the step that hands the read to the core until that
/// core answers it (`read_ready`, `read_dropped`) or refuses it at the step, or until an
/// install or a removal takes the core away (`ServerHost::give_up_reads`), so what
/// stands here at any moment is the reads the clients of this range have in flight
/// with this replica — and, since a client's retry is registered again beside its
/// first registration (issue #125), as many of them as its clients retried while the
/// core held the read. It does not grow with the run's length. D-076 point 12 set
/// the bound at twice the largest count measured at the time (D-061).
///
/// - as first written, over `sim/ranges.rs`'s 1000 seeds and 180 222 registrations
///   the most any replica held at once was **4**, on a node that never ran
///   `Fault::RetakeUnderStream`, so the bound was 8;
/// - re-measured on PR #109's merge with `main` (2026-09-24), which brought that arm
///   onto the node, over 1000 seeds of every sweep that runs the node, in release:
///   `sim/ranges.rs` 4, `sim/membership.rs` 4, `sim/raft.rs`'s arms on the node
///   **16** (seed 644), the sharded `sim/quorum.rs` **19**, giving the bound of **38**.
///
/// The sharded sweep has had bursts of reads since D-131, which that measurement had not. Its runs
/// allow them beside the clients' (D-289), so the number here stays the clients' own.
///
/// D-129 later measured **20** over 1000 seeds of `raft::run_on_the_node`.
/// On `4df3698` the same sweep peaked at **21** over 1000 seeds (seed 673)
/// and **22** over 10 000 seeds (seed 4272).
/// Of the sharded sweep's 1000 seeds those without bursts peak at **23** today (seed 794).
///
/// The bound was never wrong for the tree it was measured on, at the tier it was
/// measured at: `main`'s own nightly on c178682 (run 36008940158, seed 297) reached
/// 9 against the 8 with no such arm on the node, so a thousand seeds do not size this
/// bound's tail and the nightly is the measurement that holds it. What passing it
/// means is not a slow node but a registration nobody will ever take back — which is
/// exactly the standing failure D-076 fixed and D-076's review found nothing
/// asserting (CONTRIBUTING.md) — or, the second way a run found, a leader holding reads
/// nothing can answer. S10's sweep reached that on seeds 128 and 643: a leader with both
/// followers quarantined commits and keeps its office, confirms no read, and its clients'
/// registrations only rise. The owner's ruling (D-129) keeps this bound at 38 and in the
/// same meaning, and has the core refuse those reads and drop the ones it holds, so what
/// stands here is again what clients have in flight. The high-water mark is traced
/// (`TraceEvent::RaftReadsOutstanding`) so a tier reads its worst.
///
/// A read that is confirmed stays registered until its turn, and does not count against the
/// bound (D-279). Any number of them can wait, since one event can step all that came during a
/// persist. But the loop answers each before it takes another event. It asserts so of its row
/// ([`Node::raft`]), and the host of its registrations ([`Host::row_of_reads_ended`]). So none of
/// them is a registration that nobody takes back.
// PROPOSED(D-076): a replica's outstanding read registrations are bounded.
// D-295: the sweeps say so, and no longer the node.
// PROPOSED(D-086): re-measured with the stream arms on the node, by D-076's rule.
// D-129: the bound stays; the leader refuses what it could never answer.
// D-279: a confirmed read that waits for its turn does not count.
pub const READS_OUTSTANDING: usize = 38;

/// What the host hands the node's `meta` task: a descriptor to tell the meta range
/// (SHARD.md §1, Q3).
// D-098
pub enum MetaJob {
    /// Ask meta for the current placement of a silent local replica.
    CheckRemoval(RemovalCandidate),
    /// A response to one of this node's collection reads.
    RemovalReply {
        /// The sending endpoint.
        from: SocketAddr,
        /// The addressed range and sequenced reply.
        answer: RangedResponse,
    },
    /// Resolve a peer that has no configured address through range 0 (Q8).
    LookupNode(ServerId),
    /// Ask range 0 for its record of a server that joins a range which this node leads
    /// (SHARD.md §7), and say so where it has none.
    // D-223: a configuration carries its voters' addresses.
    LookupJoining {
        /// The server.
        node: ServerId,
        /// Set once range 0 has answered that it has no record.
        no_record: Arc<AtomicBool>,
    },
    /// A core of `range` took office: its descriptor goes to the meta range.
    Send {
        /// The range.
        range: RangeId,
        /// Its descriptor as the store holds it.
        descriptor: RangeDescriptor,
    },
    /// The node's block of range ids is at or below its threshold: a refill goes to
    /// range 0, carrying the run's nonce, until a grant of this run lands (SHARD.md
    /// §5, Q17).
    // D-099
    Refill {
        /// The run's nonce.
        run: u64,
    },
}

/// The ranges the engine holds beyond the ones `named` — a split's right half, whose
/// state and descriptor the split's apply wrote and no configuration names (SHARD.md
/// §5): one bounded seek per group present in tenant 0 (D-055), each read back from
/// its descriptor. A group without a descriptor is not a range and is not opened.
///
/// What the node promised of ranges that it holds nothing of comes from the same seeks, and so do
/// the groups that are neither ([`Discovered`]).
// D-100
// D-251: a placeholder votes where its engine has never held the range.
async fn discover_ranges<E: Environment>(
    engine: &ananke_storage::Engine<E>,
    named: &[Range],
) -> io::Result<Discovered> {
    let mut found = Discovered::default();
    let version = engine.snapshot();
    let end = key(RAFT_TENANT + 1, 0, &[]);
    let mut from = key(RAFT_TENANT, 0, &[]);
    while from < end {
        let hit = engine.seek(&from[..]..&end[..], 1, &version).await?;
        let Some((first, value)) = hit.into_iter().next() else {
            break;
        };
        let group = u64::from_be_bytes(first[8..16].try_into().expect("eight bytes"));
        let prefix = KeyPrefix::group(group);
        let id = RangeId(group);
        from = prefix.span().end;
        if named.iter().any(|range| range.id == id) {
            continue;
        }
        let Some(bytes) = engine.get_at(&prefix.descriptor_key(), &version).await? else {
            if let Some((term, vote)) = promise_at(&prefix, &first, value)? {
                found.promises.push((id, Promise { term, vote }));
            } else {
                found.unread.insert(id);
            }
            continue;
        };
        let span = RangeDescriptor::decode(bytes).ok().and_then(|descriptor| {
            if id.is_system() {
                return Some((descriptor.start, descriptor.end));
            }
            let (start, end) = (
                user_key_of(&descriptor.start)?,
                user_key_of(&descriptor.end)?,
            );
            Some((Bytes::copy_from_slice(start), Bytes::copy_from_slice(end)))
        });
        match span {
            Some((start, end)) => found.ranges.push(Range { id, start, end }),
            None => {
                found.unread.insert(id);
            }
        }
    }
    Ok(found)
}

/// What a node's engine holds beyond the ranges that its configuration names
/// ([`discover_ranges`]).
// D-251
#[derive(Debug, Default)]
struct Discovered {
    /// The ranges, each with its descriptor's span.
    ranges: Vec<Range>,
    /// What the node has promised of ranges that it holds nothing of: a term and a vote, and
    /// nothing beside them (§5, Q22).
    promises: Vec<(RangeId, Promise)>,
    /// The groups that have more than that and no descriptor that can be read. No node that is
    /// right writes one for a range. Something of the range has been on this engine, so its
    /// placeholder here votes for nobody.
    unread: BTreeSet<RangeId>,
}

/// The client id the node's `meta` task sends under: above every process id a
/// scenario's clients draw, and the node's own.
// D-098
#[must_use]
pub fn meta_client(id: ServerId) -> u64 {
    (1 << 62) | id.0
}

// Lookups use the destination id as their sequence number. Their responses
// cannot acknowledge a refill or a meta update sent by this socket.
fn lookup_client(id: ServerId) -> u64 {
    meta_client(id) ^ (1 << 63)
}

/// The client id a leader asks under for the record of a server that joins. Its requests have
/// the `meta` task's own numbers.
// D-223: a configuration carries its voters' addresses.
fn joining_client(id: ServerId) -> u64 {
    lookup_client(id) ^ (1 << 61)
}

/// The node whose address `request` asks for, if it is a node that asks, under one of the two client
/// ids above. The `meta` task alone reads the answers to those, and it takes the address from them and
/// nothing else. An operator has a client id of its own, and it asks also whether the node is to go
/// (movement.rs, `lookup`).
// D-277
fn node_asked_for(request: &Request) -> Option<ServerId> {
    let Command::LookupNode { node } = request.command else {
        return None;
    };
    let asker = ServerId(request.client & !(7 << 61));
    [lookup_client(asker), joining_client(asker)]
        .contains(&request.client)
        .then_some(ServerId(node))
}

/// The client id a node's collector asks under. The read names its node beside it, and
/// the receiver holds the two against each other ([`refusal`]).
// D-166
pub(crate) fn collection_client(id: ServerId) -> u64 {
    meta_client(id) ^ (1 << 61)
}

/// Whether `command` is one that a node's `meta` task sends under one number until it hears
/// an answer: a refill or a meta update. A leader proposes a copy of it again once the copy's
/// entry has applied ([`Replica::proposed`]), because that entry gave its one answer already
/// and the network can have lost it.
///
/// Both may apply twice. A refill advances range 0's counter at every apply (`ids::grant`),
/// so a second block shares no id with the first, and the node adopts each block at most once
/// (SHARD.md §5, Q17). The meta range stores a descriptor only over an older generation
/// (`meta::merge`), so a second apply of an update stores nothing (§1). No client's write may, since
/// one that applies twice is two writes (D-026). A copy of an `AddNode` or `RemoveNode` that comes to
/// range 0's next leader is proposed there, and applies as nothing where the record has changed since
/// (`registry.rs`, `registration_effect`).
///
/// The four entries of a merge that change a range's state are asked for in the same way, by the
/// merge's coordinator or by the leader of a frozen range. A copy of one can take effect too, where
/// the attempt has ended meanwhile. It begins another attempt, or freezes the range once more, and
/// both can be ended as the first was (SHARD.md §6, "Resending range commands").
// D-210
// D-259
// D-277: the copy that the next leader proposes.
fn asked_until_answered(command: &Command) -> bool {
    matches!(command, Command::Refill { .. } | Command::MetaUpdate { .. })
        || merge::state_entry(command).is_some()
}

/// What the node's tasks hand the `raft` task besides its peers' messages.
pub enum Local {
    /// A range leader confirmed an exclusion after the local replica went quiet.
    RemovalVerified(RemovalProof),
    /// The local replica has made a configuration durable that leaves this node out. The entry
    /// need not have committed. Only [`RangeVariant::GcBeforeRemovalCommitted`] says so.
    // D-229
    RemovalAppended {
        /// The range.
        range: RangeId,
    },
    /// The snapshot task finished the collection attempt.
    CollectionFinished {
        /// The range whose core was held.
        range: RangeId,
        /// Whether deletion completed, or the shared engine needs recovery.
        result: io::Result<bool>,
    },
    /// The `Merge` at `at` in the log of `left` waits for the core of `right`: an input for `right`,
    /// which waits behind its persist, its install and its removal as every other does.
    // D-260: a merge gets the core of R from the `raft` task.
    MergeAsks {
        /// The range whose core is asked for.
        right: RangeId,
        /// The range whose log has the entry.
        left: RangeId,
        /// The entry's index there.
        at: Index,
    },
    /// An install of `range` ends the replica of `right` and waits for its core: an input for
    /// `right`, as [`Self::MergeAsks`] is.
    // D-272: a snapshot replaces a replica whose range has ended.
    InstallAsks {
        /// The range whose core is asked for.
        right: RangeId,
        /// The range that is installed.
        range: RangeId,
        /// The sender of its snapshot.
        from: ServerId,
    },
    /// The job of a `Merge` has ended, for which the core of `range` was held, or an install that
    /// ends the replica.
    // D-260: a merge gets the core of R from the `raft` task.
    MergeFinished {
        /// The range on the right.
        range: RangeId,
        /// Whether its replica here was taken in and is gone, or the shared engine needs recovery.
        result: io::Result<bool>,
    },
    /// One collector poll. A repeated poll for the same key can wait for
    /// the next interval while the core still owes this sender an answer.
    CollectionRead {
        /// The collector's socket.
        from: SocketAddr,
        /// The location or descriptor read, with the node that asks.
        read: CollectionRead,
    },
    /// A client's request, with the range it named.
    Request {
        /// The range.
        range: RangeId,
        /// Where the client is.
        from: SocketAddr,
        /// What it asked for.
        request: Request,
    },
    /// A client's write of a key ([`once::is_write`]), with the range it named.
    // D-267: only a write is asked whether it is from before a merge, so the other requests do
    // without the generation. A write that comes as a `Request` counts as named at 0.
    Write {
        /// The range.
        range: RangeId,
        /// The generation that the client believes that range is at.
        generation: u64,
        /// Where the client is.
        from: SocketAddr,
        /// What it asked for.
        request: Request,
    },
    /// The `apply` task made an index durable for a range.
    Applied {
        /// The range.
        range: RangeId,
        /// The index.
        index: Index,
    },
    /// The final plain configuration is durable with the updated descriptor.
    ConfigurationApplied {
        /// The user range that changed voters.
        range: RangeId,
        /// The index of the final configuration.
        index: Index,
    },
    /// This node's replica of a range stands still before a `Merge`, for want of the range that the
    /// entry takes in ([`Input::Stalled`]).
    // D-276
    Stalled {
        /// The range whose log has the entry.
        range: RangeId,
        /// The entry.
        index: Index,
        /// The replica's store. One that comes to the node later has another.
        incarnation: u64,
    },
    /// The `snapshot` task has something for a range's core, or for the `raft` task
    /// itself (the two halves of a live install).
    // PROPOSED(D-083): the `snapshot` task answers the cores the way the `apply` task
    // does, through the node's one queue of local inputs.
    Snapshot(SnapAnswer),
    /// A split's apply created the right half here: its core, built by the `apply`
    /// task from the state the apply wrote, takes its place on the node (SHARD.md
    /// §5; D-100).
    RangeAdded {
        /// The right half.
        range: RangeId,
        /// The range it split from.
        parent: RangeId,
        /// Its core, restored from the split's floor.
        core: Box<Raft>,
    },
    /// The node cannot go on: an apply has failed, or its socket, or the flusher of its engine
    /// ([`Engine::on_failure`](ananke_storage::engine::Engine::on_failure)). The `raft` task ends
    /// with this error, whatever range stands still ([`Host::ends`]).
    // D-294: an error of the flusher or of an apply ends the server.
    Failed(io::Error),
    /// The node is to count in how many ranges it is not settled.
    // D-320
    Settles(settled::Placed),
    /// The engine has room for somebody who waits at the node ([`Host::tell_of_room`]).
    // D-334
    Room,
}

/// The node's host: its socket, its engine, and a store and a replica per range.
pub struct ServerHost<E: Environment> {
    env: E,
    id: ServerId,
    sock: Arc<Named<E>>,
    addrs: BTreeMap<ServerId, SocketAddr>,
    peer_lookup: Option<PeerLookup>,
    quiet: Option<Arc<Mutex<QuietRanges>>>,
    /// The `raft` task's own queue. The host puts something in it for
    /// [`RangeVariant::GcBeforeRemovalCommitted`] alone ([`Local::RemovalAppended`]), and the word that the engine has
    /// room ([`Local::Room`]).
    // D-229
    local: Queue<Local>,
    /// The node's engine, for those who wait for room in it.
    // D-334
    space: Arc<dyn Space>,
    stores: Arc<Mutex<BTreeMap<RangeId, Arc<RaftStore<E>>>>>,
    replicas: Arc<Mutex<BTreeMap<RangeId, Arc<Mutex<Replica>>>>>,
    /// The records of the replicas that this node gave up, by range: what each had proposed
    /// ([`Replica::proposed`]). In memory only, as the record itself.
    // D-249
    left_records: Mutex<LeftRecords>,
    /// See [`ServerConfig::reads_outstanding`].
    reads_outstanding: usize,
    /// See [`ServerConfig::lease_reads`].
    lease_reads: bool,
    /// What waits for the core of the range on the right, by the range on the left. The `raft` task
    /// alone looks here.
    // D-260: a merge gets the core of R from the `raft` task.
    parked: Mutex<BTreeMap<RangeId, parked::Parked>>,
    /// Shared with the `apply` task: whether a replica stood still at a `Merge` that an install has
    /// brought it past.
    // D-267
    last_begun: merge::LastBeguns<E>,
    /// What this node keeps of the ranges that it has left. One that has ended for good gets no
    /// placeholder.
    // D-260: one way to take a replica off a node.
    marks: Marks,
    jobs: Queue<ApplyJob>,
    /// The answers the `raft` task owes clients, sent by the node's `answers` task.
    ///
    /// A step of the round is synchronous — the host is told what the core decided
    /// while the round is being driven — so an answer decided there cannot await the
    /// socket where it is decided. It is queued and sent by one task of the node's
    /// own, never by a task per answer.
    // PROPOSED(D-076): a client's answer decided inside a round leaves through the
    // node's `answers` task.
    answers: Queue<(SocketAddr, Bytes)>,
    /// The work the node's `snapshot` task owes: a stream a core asked for, a chunk
    /// the `net` task diverted, the repair for a stream that is ready to switch.
    ///
    /// [`Host::snapshot`] is `&self` and synchronous, which is exactly what a queue
    /// push needs and what an await would not allow — the same reason `jobs` and
    /// `answers` are queues (D-073).
    // PROPOSED(D-083): `Host::snapshot` is a push onto the `snapshot` task's queue.
    snaps: Queue<SnapJob>,
    /// Every range this node hosts, with the ranges configuration fixed at bootstrap:
    /// what a replaced replica is rebuilt against, and what the initial voters are.
    ranges: Vec<Range>,
    /// The voters this node's fresh replicas start with: the bootstrap nodes on a
    /// bootstrap node, nobody elsewhere (SHARD.md §2).
    initial: Vec<ServerId>,
    raft: RaftConfig,
    variants: ananke_raft::core::Variants,
    /// The node's own variants, for the paths a core knows nothing about.
    node: NodeVariants,
    /// The range layer's, for the receipt and serving checks.
    // D-105
    range_variants: RangeVariants,
    /// The ranges that a read has been confirmed of since the loop last took an event
    /// ([`Host::row_of_reads_ended`]).
    // D-279
    confirmed_in: Mutex<BTreeSet<RangeId>>,
    gaps: Mutex<Gaps>,
    /// Every hosted replica's descriptor as the store holds it (SHARD.md §1, §3):
    /// what the receipt check reads and what a `RangeMismatch` carries. Loaded from
    /// the store at the start, reloaded after an install's switch, and shared with the
    /// `apply` task, which answers a write refused at apply with the same descriptors.
    /// Every replica has one: a bootstrap node's from its initial state, a split's right
    /// half's from the split's batch, an installed one's — a re-seeded replica's, or one
    /// a placeholder's install made — from its stream.
    // D-097
    descriptors: Arc<Mutex<BTreeMap<RangeId, RangeDescriptor>>>,
    /// The term this node last took office in, per range: a leader's first
    /// `AppendEntries` of a term it had not led is the office taken, and the range's
    /// descriptor goes to the meta range (SHARD.md §1, Q3).
    // D-098
    led: Mutex<BTreeMap<RangeId, Term>>,
    /// The work the node's `meta` task owes: the descriptors to tell the meta range.
    // D-098
    meta: Queue<MetaJob>,
    /// The node's block of range ids for this run, shared with the `meta` task, which
    /// adopts the grants (SHARD.md §5, Q17).
    // D-099
    ids: Arc<Mutex<IdBlocks>>,
    /// The ids left at or below which a refill is asked for.
    refill_at: u64,
    /// What the `apply` task has applied per range, shared with that task.
    ///
    /// It is the `apply` task's own state and is written there on every entry. The
    /// host holds the same map because a **live install replaces a range's state
    /// machine with no entry passing through that task**: the switch installs the
    /// snapshot's spans and the repair's applied index, and the task, still holding
    /// what it applied before the install, fails the range's next job on the gap
    /// between them — "range 2: apply of 13 after 10".
    ///
    /// A server needs no such sharing and this is one more place a node cannot copy
    /// it: a server ends its run-loop incarnation across an install and builds this
    /// map again from the store it comes back on (RAFT.md §1), where a node keeps
    /// running every other range (SHARD.md §11, storage 5).
    // PROPOSED(D-086): a live install moves the `apply` task's applied state with the
    // replica, as it moves the core's.
    applied: Arc<Mutex<BTreeMap<RangeId, Applied>>>,
    /// The ranges this node keeps a placeholder for (SHARD.md §5, Q22): a range whose
    /// messages reached the node before it held a replica of it. A placeholder has no
    /// descriptor, no span and no Raft state — this set is all of it, in memory, and a
    /// restart forgets it — grants no vote or pre-vote, acknowledges nothing, answers
    /// an `AppendEntries` as a refused server does, and takes only a snapshot that
    /// overlaps no initialised replica here. It ends where the range is created: at
    /// the node's apply of the split that makes it, or at its own install. Shared with
    /// the `snapshot` task, which assembles a placeholder's stream.
    // D-109: the placeholder is the host's, and is this set.
    placeholders: Arc<Mutex<BTreeSet<RangeId>>>,
    /// Whether the node runs on an engine a re-seed built, this start's or an earlier
    /// one's (D-066 opens it as the newest directory, D-212 only once the re-seed
    /// finished). Such a node lost
    /// an engine that may have held a replica configuration never names — a right half
    /// its own split made — and its fresh engine holds no key to tell it so, so it cannot
    /// tell a range it held before its loss from one it never held: every replica a
    /// placeholder's install creates on it is quarantined, as the re-seed's own are
    /// (D-035, Q26).
    // D-109: a re-seeded node's placeholders' installs are quarantined.
    on_a_reseed: bool,
    /// Where the rebalancer's task reads the term in which this node leads range 0. `None` on a
    /// node without a rebalancer.
    // D-257
    office: Option<rebalance::Office>,
    /// Shared with the `apply` task and the `snapshot` task: a switched range's hold
    /// against its jobs is let go here, at `Switched` (PROPOSED D-133, D-220).
    switching: Arc<install::SwitchOrSplit>,
    /// What the node's placeholders vote by. `None` under `PlaceholderNeverVotes`.
    // D-251: a placeholder votes where its engine has never held the range.
    votes: Option<votes::Votes<E>>,
    /// The merges that this node carries out ([`ServerHost::coordinate`]).
    // D-261
    merges: Arc<Merges>,
}

/// What [`lock`] calls first in a test of this crate, with the address of the mutex about
/// to be taken. It runs before the lock is taken, so a read of the table from here finds
/// what a task on another worker could find there. It is not compiled into the crate that
/// other crates build, so no run of the node has it.
// D-114
#[cfg(test)]
type LockHook = Option<Box<dyn Fn(usize)>>;

#[cfg(test)]
thread_local! {
    /// This thread's [`LockHook`]: `split_observed`'s, while it runs.
    // D-114
    static LOCK_HOOK: std::cell::RefCell<LockHook> = const { std::cell::RefCell::new(None) };
}

pub(crate) fn lock<T>(what: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    // D-114
    #[cfg(test)]
    LOCK_HOOK.with(|hook| {
        if let Some(hook) = hook.borrow().as_ref() {
            hook(std::ptr::from_ref(what) as usize);
        }
    });
    // A panic under a lock would poison it; nothing here panics under one, and a
    // poisoned lock is taken anyway rather than crashing the node, as the server's
    // own `lock_pending` does.
    what.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl<E: Environment> ServerHost<E> {
    /// Asks for the deletion of a replica, behind what the `apply` task owes it already, and has
    /// its core held from here on.
    // D-166
    fn hold_to_collect(&self, order: Collection) -> CoreWork {
        let range = order.descriptor().range;
        self.jobs.push(ApplyJob {
            range,
            work: ApplyWork::Collect(Box::new(order)),
        });
        // The core takes no tick from here, and nothing else in the trace says so.
        self.env.trace(TraceEvent::RangeCollectionHeld {
            server: self.id.0,
            range: range.get(),
        });
        CoreWork::Hold(HeldFor::Removal)
    }

    /// What this node was asked for and does not do.
    #[must_use]
    pub fn gaps(&self) -> Gaps {
        *lock(&self.gaps)
    }

    /// The address this node's frames to `to` go to, and a lookup asked for where it has
    /// none ([`registry::route`]).
    // D-180
    fn route(&self, to: ServerId) -> Option<SocketAddr> {
        let now = self.env.clock().now();
        registry::route(&self.addrs, self.peer_lookup.as_ref(), to, now)
    }

    /// Revalidate the operator's observation before handing the single change to Raft.
    fn replacement_voters(
        &self,
        core: &Raft,
        range: RangeId,
        generation: u64,
        from: ServerId,
        to: ServerId,
    ) -> Result<Vec<ServerId>, Reply> {
        if core.role() != Role::Leader {
            return Err(Reply::NotLeader {
                leader: core.leader(),
            });
        }
        let held = lock(&self.descriptors);
        let descriptor = held.get(&range);
        descriptor
            .filter(|d| {
                d.generation == generation
                    && core.membership().new_voters.is_none()
                    && core.membership().voters == d.voters
            })
            .and_then(|d| d.moved_voters(from, to))
            .ok_or_else(|| Reply::RangeMismatch {
                descriptors: descriptor
                    .map(RangeDescriptor::encode)
                    .into_iter()
                    .collect(),
            })
    }

    fn replica(&self, range: RangeId) -> Option<Arc<Mutex<Replica>>> {
        lock(&self.replicas).get(&range).cloned()
    }

    /// A core of `range` sends an `AppendEntries` of `term`: it leads, and if this
    /// node had not led the range in that term, it has just taken office and sends the
    /// range's descriptor to the meta range (SHARD.md §1, Q3). The system ranges send
    /// nothing: meta holds the user ranges' records and range 0 holds meta's, and
    /// neither changes in Phase 3 (Q4).
    // D-098
    fn took_office(&self, range: RangeId, term: Term) {
        if range.is_system() {
            return;
        }
        {
            let mut led = lock(&self.led);
            if led.get(&range) == Some(&term) {
                return;
            }
            led.insert(range, term);
        }
        self.send_descriptor(range);
    }

    fn send_descriptor(&self, range: RangeId) {
        if let Some(descriptor) = lock(&self.descriptors).get(&range).cloned() {
            self.meta.push(MetaJob::Send { range, descriptor });
        }
    }

    /// Whether the node tells the meta range of a range that it does not lead: its replica `core` there asks for votes, and
    /// has heard no leader for so long that the node asks whether it is still of use ([`QuietRanges::due`]). The same clock
    /// puts the pause between two times, so the meta range gets no more of it than of those questions.
    ///
    /// A right half is told of by whoever led its parent as the split was applied, and by each leader of its own. The one
    /// can have lost its engine before it told. Then the other never comes where the vote that is missing is that of a node
    /// which was rebuilt after a loss: it votes there once its replica of the meta range shows where the range begins
    /// ([`crate::made_after`]).
    ///
    /// The replica need not lead. What it says of its range was so at the generation that it says, and the meta range
    /// keeps what it has of that generation or a later one ([`meta::merge`]).
    // D-326
    fn tells_without_a_leader(&self, core: Option<&Raft>) -> bool {
        let untold = RangeVariant::LeaderlessRangeUntold;
        let asks = |core: &Raft| matches!(core.role(), Role::PreCandidate | Role::Candidate);
        self.raft.votes_again() && !self.range_variants.contains(untold) && core.is_some_and(asks)
    }

    /// Asks the `meta` task for a refill of the node's block of range ids when the
    /// ids left are at or below the threshold and no refill is outstanding (SHARD.md
    /// §5, Q17): at the start, where the node holds no block, and after every id
    /// taken. A block at or below its threshold keeps a refill outstanding at all
    /// times (D-092).
    // D-099
    pub fn refill_if_needed(&self) {
        let mut ids = lock(&self.ids);
        if ids.needs_refill(self.refill_at) && ids.ask() {
            self.meta.push(MetaJob::Refill { run: ids.run() });
        }
    }

    /// Answers a request `RangeMismatch` with `descriptors`, traced (SHARD.md §3, §8).
    // D-097
    fn mismatch(
        &self,
        range: RangeId,
        to: SocketAddr,
        client: u64,
        seq: u64,
        at: MismatchAt,
        descriptors: &[RangeDescriptor],
    ) {
        self.env.trace(TraceEvent::RangeMismatchSent {
            range: range.get(),
            client,
            seq,
            at,
            descriptors: descriptors
                .iter()
                .map(|descriptor| (descriptor.range.get(), descriptor.generation))
                .collect(),
        });
        self.answer_later(
            range,
            to,
            client,
            seq,
            Reply::RangeMismatch {
                descriptors: descriptors.iter().map(RangeDescriptor::encode).collect(),
            },
        );
    }

    /// Answers a client's request for `range`, which this node holds no replica of, at
    /// receipt (SHARD.md §3; D-195). While the range is being created here, its
    /// descriptor or its store in place before its core, the answer is `NotLeader` with
    /// no leader. Both creations open that window by putting the range's descriptor in
    /// the table, before its store: a split's right half from `put_split_descriptors` to
    /// `RangeAdded`, and a placeholder's install from the insertion in
    /// `install_placeholder` to `Switched`. Otherwise it is `RangeMismatch` with every
    /// non-subsumed descriptor the node holds whose span contains the key, often none,
    /// and never `range`'s own; a command that touches no key ([`Command::key`]) gets
    /// none. The guard and the descriptors are read under one acquisition of the table,
    /// before the stores, the order both windows write them: read apart, a node about to
    /// hold `range` could answer naming it, and the client would take that for a
    /// replica's refusal. Traced `RangeUnheldAnswered` and counted in [`Gaps`]; nothing
    /// is proposed or created, no placeholder, core or replica, and meta is not read.
    ///
    /// The guard cannot tell a range being created here from what a removed one left
    /// behind. So every path that removes a replica must clear the range's descriptor and
    /// its store before its core goes, or with it. Otherwise the node answers `NotLeader`
    /// with no leader for a range it no longer holds, for as long as either stays, and a
    /// client bars no server for a `NotLeader` (D-195, K4). Collection does so
    /// (`install::Task::collect`): a request for the range that arrives after it, or that
    /// waited behind it, gets the `RangeMismatch` of a node that holds no replica. The
    /// rule binds moves (Stage D) and merges (Stage E) too.
    ///
    /// Two failures leave the window open, each traced `RaftServerFailed`: an install whose
    /// store does not open after its switch, and a split whose right half's store does not
    /// open. Each keeps the descriptor, and the node answers `NotLeader` with no leader for
    /// the range until a restart opens the replica from its keys.
    // D-195: a node without the range answers a client.
    // D-166: a collected replica leaves nothing the guard would take for a creation.
    // D-249: a copy of a write that an earlier replica here proposed gets no answer.
    fn refuse_unheld(&self, range: RangeId, to: SocketAddr, request: &Request) {
        if once::is_write(&request.command)
            && lock(&self.left_records).has(range, (request.client, request.seq))
        {
            return;
        }
        let key = request.command.key().map(|key| user_key(key));
        let (described, held) = {
            let table = lock(&self.descriptors);
            let described = table.contains_key(&range);
            let held = match &key {
                Some(key) if !described => descriptors_for(&table, None, key),
                _ => Vec::new(),
            };
            (described, held)
        };
        let creating = described || lock(&self.stores).contains_key(&range);
        let descriptors = if creating { Vec::new() } else { held };
        lock(&self.gaps).requests_for_ranges_not_held += 1;
        self.env.trace(TraceEvent::RangeUnheldAnswered {
            range: range.get(),
            client: request.client,
            seq: request.seq,
            creating,
            descriptors: descriptors
                .iter()
                .map(|descriptor| (descriptor.range.get(), descriptor.generation))
                .collect(),
        });
        let reply = if creating {
            Reply::NotLeader { leader: None }
        } else {
            Reply::RangeMismatch {
                descriptors: descriptors.iter().map(RangeDescriptor::encode).collect(),
            }
        };
        self.answer_later(range, to, request.client, request.seq, reply);
    }

    /// Traces how many reads a replica holds registered, not counting those that are confirmed,
    /// where it has never held as many.
    ///
    /// Every scenario that runs this node holds that number to what its clients can have in flight
    /// ([`READS_OUTSTANDING`]), on every seed: a registration nothing will ever take back is a leak
    /// whatever answers it was waiting for, and counting it where nobody reads the counter is the
    /// same as not seeing it (D-076's review).
    ///
    /// The node before D-295 ([`NodeVariant::ReadsWaitWithoutABound`]) traced itself as failed here
    /// above its setting, and went on.
    // PROPOSED(D-076): a replica's outstanding read registrations are bounded.
    // PROPOSED(D-086): the high-water mark is traced, so a tier reads its worst.
    fn reads_are_counted(&self, range: RangeId, outstanding: usize, high_water: Option<usize>) {
        if let Some(high_water) = high_water {
            self.env.trace(TraceEvent::RaftReadsOutstanding {
                server: self.id.0,
                range: range.get(),
                outstanding: high_water as u64,
            });
        }
        if outstanding > self.reads_outstanding
            && self.node.contains(NodeVariant::ReadsWaitWithoutABound)
        {
            self.failed(format!(
                "range {} holds {outstanding} registered reads, over the {} \
                 its clients can have in flight with it: nothing is answering or refusing them, \
                 whether a registration was left behind or the core is holding reads it cannot \
                 confirm",
                range.get(),
                self.reads_outstanding
            ));
        }
    }

    /// Keeps the record of a replica that this node gives up, for the copies of its writes that
    /// still come: [`Self::refuse_unheld`] reads it, and a later replica of the range takes it back.
    ///
    /// Only a write that is gone for good is left out ([`once::is_gone`]). The replica may not have
    /// applied a split, so its log says nothing for certain above its commit. It can be behind and
    /// not have come to the write yet. Or another leader's entry has the write's place in it, and a
    /// server that still has the write's own entry leads later and commits it. That can happen while
    /// the range is being moved, which is also when a node gives it up.
    // D-249
    fn keep_record(&self, range: RangeId, core: &Raft, replica: &mut Replica) {
        if self.range_variants.contains(RangeVariant::SpanBeforeRecord) {
            return;
        }
        let (first, commit) = (core.first_index(), core.commit());
        let gone =
            |place: (Index, Term)| once::is_gone(place, core.term_at(place.0), first, commit);
        let mut record = std::mem::take(&mut replica.proposed);
        record.retain(|_, places| places.forget(gone));
        if !record.is_empty() {
            lock(&self.left_records).keep(range, record);
        }
    }

    /// Refuses whoever still waits here for a range that a merge has taken in, with the descriptor
    /// of the range that has its keys now. Nobody else tells them: a copy of a write that this
    /// replica proposed gets no answer from this node ([`Self::refuse_unheld`]), so its client would
    /// ask here for nothing.
    ///
    /// The refusal is final ([`once::is_final`]). It is true of a write all of whose entries stand
    /// above the freeze: they take effect on no replica. A write that this replica proposed twice can
    /// have its first entry at or below it ([`Places`]), and nothing is said of that one. An entry up
    /// to the freeze was answered as it applied here. If one still waits, a snapshot brought what
    /// stands there. That can be its effect, so nothing is said of it either. A read has no effect,
    /// and every one is refused.
    ///
    /// A replica that its own range dropped has nobody to name, and its clients hear nothing. One whose
    /// range has ended was collected on the word of another range, which is named here.
    // D-272
    fn refuse_waiting(&self, range: RangeId, replica: &mut Replica) {
        let Some((by, frozen_at)) = replica.taken_by.take() else {
            return;
        };
        let writes = replica
            .pending
            .split_off(&frozen_at.saturating_add(1))
            .into_values();
        let writes: Vec<_> = writes
            .filter(|waiting| {
                let places = replica.proposed.get(&(waiting.client, waiting.seq));
                !places.is_some_and(|places| places.any(|place| place.0 <= frozen_at))
            })
            .map(|waiting| (waiting.from, waiting.client, waiting.seq))
            .collect();
        let reads = replica.reads.take(|_| true).into_iter();
        let reads = reads.map(|read| (read.from, read.request.client, read.request.seq));
        for (to, client, seq) in writes.into_iter().chain(reads) {
            self.env.trace(TraceEvent::RangeUnheldAnswered {
                range: range.get(),
                client,
                seq,
                creating: false,
                descriptors: vec![(by.range.get(), by.generation)],
            });
            let descriptors = vec![by.encode()];
            self.answer_later(range, to, client, seq, Reply::RangeMismatch { descriptors });
        }
    }

    /// Refuses the reads that `range`'s core held when an install replaced it, as that core does
    /// with its reads at the end of its office. The core in its place knows none of them. So nothing
    /// would ever take them back, and each would count against [`ServerConfig::reads_outstanding`] for
    /// good.
    ///
    /// Only a core that led as the install took hold of its range has any. That takes a replica which
    /// won an office while the last chunk of an older leader's stream was being written to its disk.
    /// A read that is registered beside any other core was left behind before, and it stays: the sweeps
    /// find such a fault by the number of the reads that wait ([`NodeVariant::RefusedReadLeft`]).
    // D-295
    fn give_up_reads(&self, range: RangeId, replaced: &Raft) {
        let keeps_them = self.node.contains(NodeVariant::ReadsOutliveTheirCore);
        if keeps_them || replaced.role() != Role::Leader {
            return;
        }
        let Some(replica) = self.replica(range) else {
            return;
        };
        let given_up = lock(&replica).reads.take(|_| true);
        for WaitingRead { from, request, .. } in given_up {
            let reply = Reply::NotLeader { leader: None };
            self.answer_later(range, from, request.client, request.seq, reply);
        }
    }

    /// The replicas this node holds, as its cores and its tables have them now. The tables are
    /// read one after the other, since another task may hold one while it waits for the other.
    // D-246
    fn summary(&self, cores: &Cores) -> NodeSummary {
        let mut described: BTreeMap<_, _> = lock(&self.descriptors)
            .iter()
            .map(|(range, held)| (*range, Described::from(held)))
            .collect();
        let held: BTreeSet<_> = lock(&self.stores).keys().copied().collect();
        NodeSummary::read(cores, self.on_a_reseed, self.range_variants, |range| {
            let held = held.contains(&range);
            held.then(|| described.remove(&range).unwrap_or_default())
        })
    }

    /// Queues one answer for the node's `answers` task.
    fn answer_later(&self, range: RangeId, to: SocketAddr, client: u64, seq: u64, reply: Reply) {
        let bytes = RangedResponse {
            range,
            response: Response { client, seq, reply },
        }
        .encode();
        self.answers.push((to, bytes));
    }

    /// The step that asks `range`'s core for a membership change, an operator's own or a
    /// move's. Every [`Input::Change`] this node steps is made here.
    ///
    /// First it takes back every collector's descriptor read the core still holds, whomever
    /// the change names, and refuses each. Such a read was admitted against the
    /// configuration and the change of that moment ([`refusal`]), and the change asked here
    /// may add its asker: a descriptor read after it that leaves the asker out would prove a
    /// removal the range is undoing. The asker asks again after another ten timeouts, and
    /// is judged by what the leader holds then. If the core refuses the change, those
    /// askers have lost one poll. A lookup, and a descriptor read under an operator's tag,
    /// stay. [`RangeVariant::CollectionAnswersNamedAsker`] takes none back.
    // D-166: a change voids the collection reads in flight.
    fn register_change(
        &self,
        range: RangeId,
        state: &mut Replica,
        from: SocketAddr,
        request: &Request,
        voters: Vec<ServerId>,
    ) -> Input {
        if !self.answers_every_collector() {
            for (asker, waiting) in state.take_collection_reads() {
                let voided = CollectionRefusal::Voided;
                self.refuse_collector(range, waiting.from, &waiting.request, asker, voided);
            }
        }
        state.in_flight = Some(InFlight::Change {
            from,
            client: request.client,
            seq: request.seq,
        });
        Input::Change(voters)
    }

    /// Whether this node answers a collector whomever its cores' configurations and changes
    /// name: [`RangeVariant::CollectionAnswersNamedAsker`]'s does.
    // D-166
    fn answers_every_collector(&self) -> bool {
        self.range_variants
            .contains(RangeVariant::CollectionAnswersNamedAsker)
    }

    /// Refuses the descriptor read of `asker`'s collector for `range`, and traces why. The
    /// asker hears `NotLeader` with no leader whatever the cause, which is nothing to a
    /// collector, and asks again after another ten timeouts.
    // D-166
    fn refuse_collector(
        &self,
        range: RangeId,
        to: SocketAddr,
        request: &Request,
        asker: ServerId,
        cause: CollectionRefusal,
    ) {
        self.env.trace(TraceEvent::RangeCollectionRefused {
            server: self.id.0,
            range: range.get(),
            asker: asker.0,
            cause,
        });
        let reply = Reply::NotLeader { leader: None };
        self.answer_later(range, to, request.client, request.seq, reply);
    }

    /// Answers one client.
    async fn answer(&self, range: RangeId, to: SocketAddr, client: u64, seq: u64, reply: Reply) {
        let response = RangedResponse {
            range,
            response: Response { client, seq, reply },
        };
        let _ = self.sock.send(to, response.encode()).await;
    }

    /// Tells another node where `node` is, although this leader of range 0 can confirm no read: once
    /// two of the range's three voters have lost their stores it can never confirm one again (D-129),
    /// and a node that joined later is in nobody's configuration file. So without this a range could
    /// not be moved to a node that its leader does not know yet.
    ///
    /// The address is read from what this replica has applied, and it stays right for good
    /// ([`NodeRecord::address_alone`]). That there is no record can change, so only a confirmed read
    /// says it: without a record the asker gets no answer, and it asks again.
    // D-277
    async fn tell_address(
        &self,
        range: RangeId,
        to: SocketAddr,
        client: u64,
        seq: u64,
        node: ServerId,
    ) -> io::Result<()> {
        let Some(store) = lock(&self.stores).get(&range).cloned() else {
            return Ok(());
        };
        let version = store.engine().snapshot();
        let held = store
            .engine()
            .get_at(&system::node_key(node), &version)
            .await?;
        drop(version);
        if let Some(bytes) = held {
            let address = NodeRecord::decode(&bytes)?.address_alone();
            let reply = Reply::Outcome(Outcome::Value(Some(address)));
            self.answer_later(range, to, client, seq, reply);
        }
        Ok(())
    }

    /// Answers the client that asked for read `id` of `range`, if it is still
    /// waiting.
    async fn answer_read(&self, range: RangeId, id: u64, reply: Reply) {
        let waiting = self
            .replica(range)
            .and_then(|replica| lock(&replica).reads.remove(id));
        if let Some(WaitingRead { from, request, .. }) = waiting {
            self.answer(range, from, request.client, request.seq, reply)
                .await;
        }
    }

    /// The last of the entries `open`, each a split's as a stream of `range` named it, that `core`
    /// holds in that term and the store has not applied. An install would take that entry away, and
    /// with it this node's replica of the right half.
    // D-262
    fn split_to_apply(
        &self,
        range: RangeId,
        core: &Raft,
        open: &[(Index, Term)],
    ) -> Option<(Index, Term)> {
        let applied = lock(&self.stores).get(&range)?.applied();
        let holds =
            |&(index, term): &(Index, Term)| index > applied && core.term_at(index) == Some(term);
        open.iter().rev().copied().find(holds)
    }

    /// The repair a live install carries in its switch: this replica's own identity,
    /// which the switch must not lose (RAFT.md:225-233, D-066).
    ///
    /// It is built here, in the `raft` task, with the range held and nothing able to
    /// step the core — the same reason the one-group server builds it between a
    /// quiesced `apply` task and the switch (node.rs, `install_decision`).
    // PROPOSED(D-083): the repair is built from the held core, in the `raft` task.
    fn repair(&self, range: RangeId, core: &Raft, last_index: Index, last_term: Term) -> Repair {
        // The tail is kept only where the log agrees with the snapshot at its last
        // index; where it does not, everything the log holds there is from a
        // divergent, uncommitted history (RAFT.md §1).
        let tail = if core.term_at(last_index) == Some(last_term) {
            (last_index + 1..=core.last_index())
                .filter_map(|index| core.entry(index).cloned())
                .collect()
        } else {
            Vec::new()
        };
        Repair {
            term: core.term(),
            vote: core.vote(),
            tail,
            // A quarantined replica stays quarantined across any install on that
            // history: the vote its lost state may have held is still unknown (D-035).
            quarantined: core.quarantined(),
            // So does the word that a leader has settled that loss. It is read from the held
            // core beside the term above, so the switch makes both durable or neither, and
            // the word never stands without the term it came in (D-212).
            settled: core.settled(),
            // And the word that the store votes again, with the index that it was kept with. An
            // install changes what the store holds of the log, and not what it was told (D-316).
            votes_again: core.told_at(),
            // An install into a live store keeps its incarnation: the kept tail is
            // everything acknowledged past the snapshot, so nothing a leader matched
            // is lost (D-042).
            incarnation: lock(&self.stores)
                .get(&range)
                .cloned()
                .map_or(FIRST_INCARNATION, |store| store.incarnation()),
        }
    }

    /// The replica a live install's switch built: the range's core, restored on the
    /// state the manifest switch made durable.
    ///
    /// A server gets this for free — it ends its run-loop incarnation and reopens its
    /// store (RAFT.md §1) — and a node cannot, because reopening the engine would
    /// restart every range on it (SHARD.md §11, storage 5). So it is built here, for
    /// the one range, out of exactly what the repair wrote: the term and vote this
    /// replica held, the snapshot's index and term, the configuration in force at it,
    /// the kept tail and the quarantine.
    // PROPOSED(D-083): the replica a switch builds replaces the one it replaced.
    //
    // `descriptor` is the one the switch put in place, read back from the store, and
    // `before` the one the replica held: an install creates a replica that held none
    // with the snapshot's descriptor, and changes an initialised one's to it where the
    // two differ (SHARD.md §8; D-107, D-116).
    fn installed(
        &self,
        range: RangeId,
        core: &Raft,
        at: &Identity,
        config: &Configuration,
        descriptor: Option<&RangeDescriptor>,
        before: Option<&RangeDescriptor>,
    ) -> Option<Raft> {
        let changed = descriptor.filter(|descriptor| before != Some(*descriptor));
        // The switched range's span: its descriptor as the host holds it, which a
        // split's right half has and configuration never names (D-100), and
        // for a replica without one — a re-seed's, before its install — the hosted
        // list's (D-098).
        let span: KeyRange<Bytes> = lock(&self.descriptors)
            .get(&range)
            .map(|descriptor| descriptor.start.clone()..descriptor.end.clone())
            .or_else(|| self.ranges.iter().find(|r| r.id == range).map(Range::span))?;
        let tail: Vec<Entry> = if core.term_at(at.last_index) == Some(at.last_term) {
            (at.last_index + 1..=core.last_index())
                .filter_map(|index| core.entry(index).cloned())
                .collect()
        } else {
            Vec::new()
        };
        // A replica the install *created* — the node held nothing initialised for this
        // range — is a creation, and §8 wants it traced with its cause. On a node whose
        // ranges are fixed at bootstrap this is the re-seed's case: a fresh engine
        // whose replicas are built by the streams that fill it (Q15).
        // D-116: a replica that held a descriptor is initialised, whatever it
        // has applied.
        let created = install_creates(
            before.is_some(),
            core.applied(),
            core.last_index(),
            core.snapshot(),
        );
        // Q13, D-057: the replica draws its election timeout from its own range's
        // stream, as the one this start built did.
        let seed = self.env.range_rng(range.get()).next_u64();
        let mut restored = Raft::restore_compacted(
            self.id,
            Configuration::of(&self.initial),
            RaftConfig {
                range: range.get(),
                ..self.raft.clone()
            },
            seed,
            core.term(),
            core.vote(),
            at.last_index,
            at.last_term,
            Some(config.clone()),
            tail,
            core.quarantined(),
        );
        // D-212: an install keeps the word that the store's loss is settled, as `repair`
        // wrote it from this same core.
        // D-316: and the word that it votes again, which gives it its promise back too.
        if let Some(told_at) = core.told_at() {
            restored.vote_again(told_at);
        } else if core.settled() {
            restored.settle();
        }
        // The `apply` task's applied state moves with the replica, as the core's
        // watermark does (`Cores::installed`). The switch replaced this range's state
        // machine wholesale and no entry passed through that task, so a task still
        // holding what it applied before the install fails the range's next job on the
        // gap — "range 2: apply of 13 after 10". The term and the configuration move
        // with the index because the take reads all three for its snapshot record, and
        // a record whose term or configuration is off is one D-029's revert floor reads
        // wrong.
        // PROPOSED(D-086): a live install moves the `apply` task's applied state.
        //
        // It moves it *up* to the snapshot and never back. The `snapshot` task set it
        // to the snapshot at the switch, and this runs later, when the `raft` task
        // steps `Switched`. On the correct node no job of the range runs between the two
        // (D-220). Under `JobsRunInsideTheSwitch` the `apply` task may have run one that the
        // replaced core queued before the hold and applied entries past the snapshot
        // (issue #113). Taken back to the snapshot, the task applies them a second time
        // when the new replica's first `Apply` names them; and where a record that
        // job's core asked for has moved the new replica's compacted prefix past them,
        // and the watermark with it (`Cores::step`), that `Apply` starts above where the
        // task was taken back to and the task fails the range on the gap. What stands
        // past the snapshot here was applied after the switch, on top of it, so it is
        // kept (`kept_past_the_switch`).
        // PROPOSED(D-126): the restatement at `Switched` takes nothing back.
        {
            let mut applied = lock(&self.applied);
            let kept = applied
                .get(&range)
                .filter(|held| kept_past_the_switch(held.index, at.last_index, self.node))
                .cloned();
            applied.insert(
                range,
                kept.unwrap_or_else(|| Applied {
                    index: at.last_index,
                    term: at.last_term,
                    config: config.clone(),
                }),
            );
        }
        // And the store's own caches, for the same reason one layer down: the switch
        // wrote this range's hard state, log bounds and applied index without passing
        // through `persist` or `apply`, which are what keep them (PROPOSED D-086). The
        // applied index, too, only up: an apply after the switch wrote its own key on
        // top of the repair's (PROPOSED D-126).
        if let Some(store) = lock(&self.stores).get(&range).cloned() {
            let applied = if kept_past_the_switch(store.applied(), at.last_index, self.node) {
                store.applied()
            } else {
                at.last_index
            };
            store.restate_after_install(
                restored.term(),
                restored.vote(),
                at.last_index + 1,
                restored.last_index(),
                applied,
            );
        }
        if created {
            // The span encoded, as every other creation traces it (D-096); D-096's
            // own install creation traced the configured keys raw, which check 7 saw
            // the first time it was folded over a re-seed (D-098).
            //
            // The span, the generation and the voters are the snapshot's descriptor's
            // (SHARD.md §8: the creation carries the replica's descriptor). This
            // traced the first generation and the configuration's voters whatever
            // the snapshot held, so a re-seeded replica installed from a range that
            // had split was created at generation 1 with the split's span, a value
            // check 7 holds no range at; a snapshot with no descriptor, which no
            // take of this tree makes, keeps the old reading (D-107).
            let (generation, voters) = created_from(descriptor, config);
            self.env.trace(TraceEvent::RangeCreated {
                range: range.get(),
                cause: RangeCause::Snapshot,
                parent: None,
                start: span.start.clone(),
                end: span.end.clone(),
                generation,
                voters,
                floor_index: at.last_index,
                floor_term: at.last_term,
                incarnation: lock(&self.stores)
                    .get(&range)
                    .cloned()
                    .map_or(FIRST_INCARNATION, |store| store.incarnation()),
            });
        }
        if restored.quarantined() {
            // The install kept the quarantine (D-035): a replica whose history was
            // ever re-seeded stays quarantined across any install on it, because the
            // vote its lost state may have held is still unknown.
            self.env.trace(TraceEvent::RaftReseeded {
                server: self.id.0,
                range: range.get(),
            });
        }
        state_membership(&self.env, self.id.0, range, &restored);
        self.env.trace(TraceEvent::RaftRecovered {
            server: self.id.0,
            range: range.get(),
            term: restored.term(),
            applied: at.last_index,
            last_index: restored.last_index(),
            incarnation: lock(&self.stores)
                .get(&range)
                .cloned()
                .map_or(FIRST_INCARNATION, |store| store.incarnation()),
            // The install has filled it: a quarantined replica here is one the
            // re-seed marked and the stream then gave state to, which is
            // `Quarantined` and no longer `Refused` (D-035).
            // PROPOSED(D-081): a restatement says how the replica restated (D-067).
            state: if restored.quarantined() {
                RecoveredAs::Quarantined
            } else {
                RecoveredAs::Neither
            },
        });
        restate_word(&self.env, self.id.0, range, &restored);
        // An install onto an initialised replica that changes its descriptor — P's
        // post-split snapshot onto a P that never applied the split — is traced as a
        // `RangeDescriptor` at the snapshot's last index (SHARD.md §5, §8). It follows
        // the replica's `RaftRecovered`, which states the applied index it is read at,
        // so check 7 reads it as a statement and not as a value an apply put; the
        // switch's own records stay at one instant before it (D-091's fourth arm).
        // A creation's descriptor is its `RangeCreated`, above.
        // D-107
        if !created && let Some(descriptor) = changed {
            state_descriptor(&self.env, descriptor, at.last_index);
        }
        Some(restored)
    }

    /// `range`'s live install lets the range's hold go with no replica restored: the
    /// install was abandoned, or its switch rebuilt none. The core the range had goes
    /// on and steps the work held meanwhile ([`CoreWork::Release`]).
    ///
    /// The release is traced, decided at `decided`, the install's decision and so the
    /// step that took the hold (D-047): its one record carries both ends of the hold,
    /// as the switch's completion and the restored replica's restatement do for a hold
    /// that ends in a switch. Untraced, a hold that ended with no switch read as a core
    /// that ran through it, and the timer check measured a core that took no tick
    /// (issue #227, seed 16725 of the sharded sweep).
    // PROPOSED(D-134): a hold let go with no switch is traced, decided at the hold.
    fn released(&self, range: RangeId, decided: Decision) -> CoreWork {
        self.env.trace_decided(
            decided,
            TraceEvent::RaftSnapshotReleased {
                server: self.id.0,
                range: range.get(),
            },
        );
        CoreWork::Release(HeldFor::Install)
    }

    /// The replica a placeholder's install created (SHARD.md §5, §8; Q22): the store
    /// the switch wrote, which the `snapshot` task opened and entered in the node's
    /// tables, and whose creation it traced at the switch, restored as a core.
    ///
    /// The placeholder ends here. The replica states its recovery and its term as a
    /// start does (`restate`), so the checks that follow a replica from its start —
    /// the timer check, pre-vote's property — follow this one from here, where its
    /// core began. On a node a re-seed rebuilt the install wrote the quarantine, and the
    /// replica is restored and stated quarantined, as a re-seeded replica's install
    /// states it (`installed`). It starts without the word that its loss is settled: a
    /// placeholder is no store and could be told nothing, so the leader tells the replica
    /// once it answers (D-212).
    ///
    /// `None` when the switch left nothing to restore, which the task never hands on:
    /// it opens the store and reads its descriptor back before it says it switched.
    // D-109: a placeholder's install creates the replica.
    fn created_by_install(
        &self,
        range: RangeId,
        at: &Identity,
        config: &Configuration,
        descriptor: Option<&RangeDescriptor>,
    ) -> Option<Raft> {
        let store = lock(&self.stores).get(&range).cloned()?;
        let descriptor = descriptor?;
        lock(&self.placeholders).remove(&range);
        self.switching.taken(range);
        lock(&self.descriptors).insert(range, descriptor.clone());
        // The range is back: what an earlier replica of it proposed here is its record again.
        // D-249
        let mut replica = Replica::new();
        replica.proposed = lock(&self.left_records).take(range);
        lock(&self.replicas).insert(range, Arc::new(Mutex::new(replica)));
        // Q13, D-057: the replica draws its election timeout from its own range's
        // stream, as every core of the node does.
        let seed = if self.node.contains(NodeVariant::OneSeedForEveryCore) {
            self.env.rng().next_u64()
        } else {
            self.env.range_rng(range.get()).next_u64()
        };
        let core = Raft::restore_compacted(
            self.id,
            Configuration::of(&self.initial),
            RaftConfig {
                range: range.get(),
                ..self.raft.clone()
            },
            seed,
            store.term(),
            store.vote(),
            at.last_index,
            at.last_term,
            Some(config.clone()),
            Vec::new(),
            // As the install wrote it: a range that was made after the loss has no mark (D-326).
            self.on_a_reseed && !self.switching.made_after.is_young(range),
        );
        // The quarantine the install wrote on a node a re-seed rebuilt (D-035): this
        // replica may be one whose votes were in the engine the node lost.
        // D-109
        if core.quarantined() {
            self.env.trace(TraceEvent::RaftReseeded {
                server: self.id.0,
                range: range.get(),
            });
        }
        state_membership(&self.env, self.id.0, range, &core);
        self.env.trace(TraceEvent::RaftRecovered {
            server: self.id.0,
            range: range.get(),
            term: core.term(),
            applied: at.last_index,
            last_index: core.last_index(),
            incarnation: store.incarnation(),
            state: if core.quarantined() {
                RecoveredAs::Quarantined
            } else {
                RecoveredAs::Neither
            },
        });
        self.env.trace(TraceEvent::RaftTerm {
            server: self.id.0,
            range: range.get(),
            term: core.term(),
            role: "follower",
            received: None,
        });
        Some(core)
    }
}

impl<E: Environment> Host for ServerHost<E> {
    type Local = Local;

    fn ticked(&self, cores: &Cores) {
        // D-257: the rebalancer's office is the lead of range 0.
        if let Some(office) = &self.office {
            let root = cores.core(ROOT_RANGE);
            let leads = root.filter(|core| core.role() == Role::Leader);
            office.set(leads.map(Raft::term));
        }
        self.coordinate(cores);
        let Some(quiet) = &self.quiet else { return };
        let due = lock(quiet).due(cores, self.env.clock().now());
        for (range, last_contact) in due {
            let Some(descriptor) = lock(&self.descriptors).get(&range).cloned() else {
                continue;
            };
            // D-326
            if self.tells_without_a_leader(cores.core(range)) {
                self.meta.push(MetaJob::Send {
                    range,
                    descriptor: descriptor.clone(),
                });
            }
            let incarnation = lock(&self.stores)
                .get(&range)
                .map(|store| store.incarnation());
            if let Some(incarnation) = incarnation {
                self.meta.push(MetaJob::CheckRemoval(RemovalCandidate {
                    descriptor,
                    node: self.id,
                    incarnation,
                    last_contact,
                }));
            }
        }
    }

    fn local_range(&self, local: &Self::Local) -> RangeId {
        match local {
            Local::Request { range, .. }
            | Local::Write { range, .. }
            | Local::Applied { range, .. }
            | Local::ConfigurationApplied { range, .. }
            | Local::Stalled { range, .. }
            | Local::RangeAdded { range, .. } => *range,
            Local::CollectionRead { read, .. } => read.range,
            Local::Snapshot(answer) => answer.range(),
            Local::RemovalVerified(proof) => proof.candidate.descriptor.range,
            Local::CollectionFinished { range, .. }
            | Local::MergeFinished { range, .. }
            | Local::RemovalAppended { range } => *range,
            Local::MergeAsks { right, .. } | Local::InstallAsks { right, .. } => *right,
            // It is the node's, and the loop ends before it asks for a range (`ends`), or has counted by then
            // (`inspect_local`).
            Local::Failed(_) | Local::Settles(_) | Local::Room => ROOT_RANGE,
        }
    }

    // D-294: an error of the flusher or of an apply ends the server.
    fn ends(&self, local: &Self::Local) -> Option<io::Error> {
        match local {
            Local::Failed(error) => Some(copy_of(error)),
            _ => None,
        }
    }

    // D-334: new work waits before it gets a number.
    fn new_work(&self, local: &Self::Local) -> Option<NewWork> {
        let Local::Write { request, .. } = local else {
            return None;
        };
        Some(NewWork {
            number: (request.client, request.seq),
            bytes: request.command.encode().len(),
        })
    }

    // D-334: the answer that a read gets which is one too many (D-295).
    fn refuse_work(&self, local: Self::Local) {
        if let Local::Write {
            range,
            from,
            request,
            ..
        } = local
        {
            let reply = Reply::NotLeader { leader: None };
            self.answer_later(range, from, request.client, request.seq, reply);
        }
    }

    fn tell_of_room(&self) {
        let (room, local) = (self.space.room(), self.local.clone());
        self.env.spawn("room", async move {
            room.await;
            local.push(Local::Room);
        });
    }

    fn says_room(&self, local: &Self::Local) -> bool {
        matches!(local, Local::Room)
    }

    fn inspect_local(&self, local: &Self::Local, cores: &Cores) -> bool {
        if let Local::Settles(placed) = local {
            self.settles(cores, placed);
            return true;
        }
        let Local::Request {
            range,
            from,
            request,
        } = local
        else {
            return false;
        };
        if request.command == Command::NodeSummary {
            // D-246: no value is the answer of a node whose replicas no frame can name.
            // D-320: and to a node that counts by the answer, of one that has yet to apply a split.
            let counts = settled::counts_by_the_answer(request.client);
            let names_all = !counts || self.names_each_right_half(cores);
            let said = names_all.then(|| self.summary(cores).encode()).flatten();
            let reply = Reply::Outcome(Outcome::Value(said));
            self.answer_later(*range, *from, request.client, request.seq, reply);
            return true;
        }
        if request.command != Command::ProbeReplica {
            return false;
        }
        // A placeholder alone has no durable state. The descriptor and store maps
        // also cover a replica whose creation has not yet reached the core table.
        let descriptor = lock(&self.descriptors)
            .get(range)
            .map(RangeDescriptor::encode);
        let has_core = cores.core(*range).is_some();
        let reply = if descriptor.is_none() && (has_core || lock(&self.stores).contains_key(range))
        {
            Reply::NotLeader { leader: None }
        } else {
            Reply::Outcome(Outcome::Value(descriptor))
        };
        self.answer_later(*range, *from, request.client, request.seq, reply);
        true
    }

    /// A local input for a range this node holds no core of (D-195): a client's request
    /// is answered at receipt (`ServerHost::refuse_unheld`). Every other local has no
    /// one to answer and is dropped, counted by the node, as before.
    // D-195: a node without the range answers a client.
    fn unheld_local(&self, local: Self::Local) {
        if let Local::MergeAsks { left, at, .. } = &local {
            return self.merge_without_core(*left, *at);
        }
        if let &Local::InstallAsks { right, range, from } = &local {
            let held = false;
            return self.snaps.push(SnapJob::CoreOf {
                right,
                range,
                from,
                held,
            });
        }
        if let Local::Request {
            range,
            from,
            request,
        }
        | Local::Write {
            range,
            from,
            request,
            ..
        } = local
        {
            self.refuse_unheld(range, from, &request);
        }
    }

    fn local_insert(&self, local: &Self::Local) -> Option<(Box<Raft>, Option<RangeId>)> {
        match local {
            // The node's apply of the split made the right half, and its placeholder,
            // if it kept one, ends here (SHARD.md §5, Q22).
            Local::RangeAdded {
                range,
                core,
                parent,
            } => {
                lock(&self.placeholders).remove(range);
                self.switching.taken(*range);
                Some((core.clone(), Some(*parent)))
            }
            // A placeholder's install switched: the replica it created (§5, Q22).
            // D-109
            Local::Snapshot(SnapAnswer::Switched {
                range,
                at,
                config,
                descriptor,
                ..
            }) if lock(&self.placeholders).contains(range) => self
                .created_by_install(*range, at, config, descriptor.as_deref())
                .map(|core| (Box::new(core), None)),
            _ => None,
        }
    }

    /// A message for a range this node holds no replica of: its placeholder's
    /// (SHARD.md §5, Q22). The first message of a range the node does not hold makes
    /// the placeholder, traced `RangeReplicaCreated`, which is all a placeholder is
    /// (`placeholders`).
    ///
    /// It answers an `AppendEntries` as a refused server does (RAFT.md §3, D-049,
    /// PROPOSED D-087): a rejection carrying the request's term and previous index, a
    /// hint of 1, an echo of zero, so no lease promise and no read confirmation is ever
    /// measured from it, store incarnation 0, since it has no store, and the refused
    /// mark, so check quorum counts it only while a stream to it progresses. The hint
    /// is what asks for the snapshot: it moves the leader's next index for the node to
    /// 1, which feeds it the snapshot once the log is compacted, and otherwise draws the
    /// rejection at previous index 0 that designates it snapshot-fed (D-037). Silence
    /// would ask nothing (§5), so where this node has no route to the leader the node
    /// sends the rejection back to the append's own sender (D-180).
    ///
    /// It answers a vote or a pre-vote request by the rules of a server with an empty log, if
    /// the node's engine has never held the range (`candidate_asks`).
    /// Its vote is on the disk before the answer leaves, and goes on in the replica that takes
    /// its place. Everywhere else, and to a `TimeoutNow` and every response, it is silent, as a
    /// refused server is (Q22). `PlaceholderNeverVotes` is silent to every candidate.
    /// `UninitialisedReplicaVotes` is the hole: it grants every
    /// vote and pre-vote request, keeping nothing, and traces each grant, with no
    /// `RangePromised` before it.
    /// `PlaceholderAcknowledges` is the other: it acknowledges every append (D-170).
    ///
    /// On a node that runs on an engine a re-seed built, the answer carries the re-seeded
    /// mark too: the engine that the node lost may have held a replica of this range that
    /// voted, so the leader puts a fence behind that loss before it counts the replica that
    /// takes this placeholder's place (D-212). On any other node nothing was lost, and the
    /// answer says no such thing. Two placeholders of healthy nodes that both said so would
    /// each keep the leader waiting for the other.
    // D-109: the placeholder answers as a refused server does.
    // D-212: a re-seeded follower counts behind a fence.
    // D-251: and it votes where its engine has never held the range.
    fn unheld(&self, unheld: Unheld) -> Answer {
        let (range, from) = (unheld.range, unheld.from);
        // A range that has ended for good gets no placeholder, which would ask for a snapshot that
        // this node may never install. Nobody waits for the answer: the leader that writes goes on
        // without this node, and ends when it applies the merge itself.
        // D-260: one way to take a replica off a node.
        if self.marks.ended(range) {
            return Answer::default();
        }
        let mut outputs = Vec::new();
        let reseeded = self.on_a_reseed && !self.variants.contains(Variant::ReseededCountsAtOnce);
        // A range the node holds a descriptor or a store of is initialised here already
        // and its core is on its way to the `raft` task: a split's apply made it — its
        // descriptor is in place from the creation's trace, its store a disk read later
        // — or a placeholder's install did, and the core takes its place once that task
        // reaches the input that carries it. Its messages meanwhile are dropped, as a
        // core's are while it is down, but for a request for a vote, which waits for the
        // core. They are no placeholder's to answer, and a placeholder made there would
        // answer for a replica that holds the range (SHARD.md §5).
        // D-109, D-251
        let initialised = lock(&self.descriptors).contains_key(&range);
        if initialised || lock(&self.stores).contains_key(&range) {
            self.waits_for_the_replica(&unheld);
            return Answer::default();
        }
        if lock(&self.placeholders).insert(range) {
            outputs.push(Output::Trace(TraceEvent::RangeReplicaCreated {
                range: range.get(),
            }));
            outputs.extend(self.placeholder_made(range));
        }
        // D-170: the append's entries acknowledged, with nothing here to hold them.
        if let Message::AppendEntries {
            term,
            prev_index,
            entries,
            ..
        } = &unheld.message
            && self
                .range_variants
                .contains(RangeVariant::PlaceholderAcknowledges)
        {
            outputs.push(Output::Send {
                to: from,
                message: Message::AppendEntriesResponse {
                    term: *term,
                    success: true,
                    prev_index: *prev_index,
                    match_index: entries.last().map_or(*prev_index, |entry| entry.index),
                    hint: 0,
                    echo: 0,
                    local: 0,
                    incarnation: 0,
                    refused: false,
                    reseeded,
                },
            });
            return Answer::early(outputs);
        }
        let grants = self
            .range_variants
            .contains(RangeVariant::UninitialisedReplicaVotes);
        match unheld.message {
            Message::AppendEntries {
                term, prev_index, ..
            } => outputs.push(Output::Send {
                to: from,
                message: Message::AppendEntriesResponse {
                    term: self.leader_is_heard(range, term),
                    success: false,
                    prev_index,
                    match_index: 0,
                    hint: 1,
                    echo: 0,
                    local: 0,
                    incarnation: 0,
                    refused: true,
                    reseeded,
                },
            }),
            Message::PreVote { term, .. } if grants => {
                outputs.push(Output::Trace(TraceEvent::RaftVote {
                    server: self.id.0,
                    range: range.get(),
                    term,
                    candidate: from.0,
                    granted: true,
                    pre: true,
                }));
                outputs.push(Output::Send {
                    to: from,
                    message: Message::PreVoteResponse {
                        term,
                        granted: true,
                    },
                });
            }
            Message::RequestVote { term, asker, .. } if grants => {
                outputs.push(Output::Trace(TraceEvent::RaftVote {
                    server: self.id.0,
                    range: range.get(),
                    term,
                    candidate: from.0,
                    granted: true,
                    pre: false,
                }));
                outputs.push(Output::Send {
                    to: from,
                    message: Message::RequestVoteResponse {
                        term,
                        granted: true,
                        asker,
                    },
                });
            }
            _ => {
                let mut answer = self.candidate_asks(&unheld);
                outputs.append(&mut answer.early);
                return Answer {
                    early: outputs,
                    ..answer
                };
            }
        }
        Answer::early(outputs)
    }

    // D-251
    fn asked(&self, range: RangeId) -> Option<Unheld> {
        self.switching.asked(range)
    }

    /// The right half is on the node: the `snapshot` task hosts its spans, and where
    /// this node's parent leads, both halves' new descriptors go to the meta range
    /// (SHARD.md §1, §5; D-100). A leader of the right half tells meta again
    /// when it takes office, so a node that did not lead the parent sends nothing.
    fn range_added(&self, range: RangeId, parent: RangeId, led: bool) {
        let span = lock(&self.descriptors)
            .get(&range)
            .map(|descriptor| descriptor.start.clone()..descriptor.end.clone());
        self.snaps.push(SnapJob::Host {
            range,
            spans: vec![
                KeyPrefix::group(range.get()).span(),
                span.unwrap_or_else(|| KeyPrefix::group(range.get()).span()),
            ],
        });
        if led {
            let held = lock(&self.descriptors);
            for id in [parent, range] {
                if let Some(descriptor) = held.get(&id).cloned() {
                    self.meta.push(MetaJob::Send {
                        range: id,
                        descriptor,
                    });
                }
            }
        }
    }

    fn local_input(&self, local: Self::Local, core: &Raft) -> Option<Input> {
        // `asker` is the node a collector's descriptor read is registered under, and `None`
        // for everything else a client or a node asks.
        // D-166
        // The generation that a client's write names. Nothing else is asked for one.
        // D-267
        let mut generation = 0;
        let (range, from, request, asker) = match local {
            Local::Applied { index, .. } => return Some(Input::Applied(index)),
            Local::ConfigurationApplied { range, index } => {
                if core.role() == Role::Leader {
                    self.send_descriptor(range);
                }
                return Some(Input::Applied(index));
            }
            Local::RangeAdded { .. } => return None,
            // D-276
            Local::Stalled {
                range,
                index,
                incarnation,
            } => {
                let store = lock(&self.stores).get(&range).cloned();
                let same = store.is_some_and(|store| store.incarnation() == incarnation);
                return same.then_some(Input::Stalled { index });
            }
            // D-262
            Local::RemovalVerified(proof) => {
                let range = proof.candidate.descriptor.range;
                let split = self.split_to_apply(range, core, &proof.open);
                return split.map(|(index, term)| Input::Committed { index, term });
            }
            Local::RemovalAppended { .. }
            | Local::CollectionFinished { .. }
            | Local::MergeAsks { .. }
            | Local::InstallAsks { .. }
            | Local::MergeFinished { .. }
            | Local::Settles(_)
            | Local::Room
            | Local::Failed(_) => return None,
            // The four answers that are a step of the range's core, as the `apply`
            // task's `Applied` is. The other three are not inputs at all and were
            // taken by `local_core` before this was reached.
            // PROPOSED(D-083): the `snapshot` task answers the cores through `Local`.
            Local::Snapshot(answer) => {
                return match answer {
                    SnapAnswer::Taken { index, term, .. } => {
                        Some(Input::SnapshotTaken { index, term })
                    }
                    SnapAnswer::Recorded { index, term, .. } => {
                        Some(Input::SnapshotRecorded { index, term })
                    }
                    SnapAnswer::Installed {
                        to,
                        index,
                        incarnation,
                        ..
                    } => Some(Input::SnapshotInstalled {
                        to,
                        index,
                        incarnation,
                    }),
                    SnapAnswer::Failed { to, retake, .. } => {
                        Some(Input::SnapshotFailed { to, retake })
                    }
                    SnapAnswer::Acked { to, .. } => Some(Input::SnapshotAcked { to }),
                    // D-262: no hold was taken, and the core hears why.
                    SnapAnswer::Ready { range, open, .. } => {
                        let split = self.split_to_apply(range, core, &open);
                        split.map(|(index, term)| Input::Committed { index, term })
                    }
                    SnapAnswer::Switched { .. } | SnapAnswer::Abandoned { .. } => None,
                };
            }
            Local::Request {
                range,
                from,
                request,
            } => (range, from, request, None),
            Local::Write {
                range,
                generation: at,
                from,
                request,
            } => {
                generation = at;
                (range, from, request, None)
            }
            Local::CollectionRead { from, read } => {
                if self.replica(read.range).is_some_and(|replica| {
                    lock(&replica).reads.values().any(|pending| {
                        pending.from == from
                            && pending.request.client == read.request.client
                            && pending.request.command == read.request.command
                    })
                }) {
                    return None;
                }
                // A node this leader's configuration in force or its change in flight names
                // is refused here, before the read is registered, and so is a request that
                // is not its asker's own, the only one `CollectionAnswersNamedAsker` refuses.
                // D-166: the leader decides at admission.
                let asker = read.proving();
                if let Some(asker) = asker
                    && let Some(cause) = refusal(core, &read)
                    && (cause == CollectionRefusal::Mismatch || !self.answers_every_collector())
                {
                    self.refuse_collector(read.range, from, &read.request, asker, cause);
                    return None;
                }
                (read.range, from, read.request, asker)
            }
        };
        // §3, at receipt, against this node's own descriptors and never the
        // client's: a node with no replica of the range answers as
        // `ServerHost::refuse_unheld` does, which is also the answer `Node::local`
        // hands over for a range with no core (D-195); a replica whose descriptor does
        // not contain the key, or is subsumed, answers with its own and every other
        // that does. Nothing is proposed. A command that names no key is never
        // mismatched by a replica. `TrustStaleDescriptor` takes the range the request
        // names as proof and checks nothing here (§10, Q38).
        // D-097: the receipt check, where D-076 failed the run.
        // D-105: `TrustStaleDescriptor` read from the range layer's set.
        // D-195: the no-replica answer is one helper's.
        let key = request.command.key().map(|key| user_key(key));
        let fence = !self
            .range_variants
            .contains(RangeVariant::MergeWithoutTheFence);
        let Some(replica) = self.replica(range) else {
            self.refuse_unheld(range, from, &request);
            return None;
        };
        // A copy of a write that this replica proposed: the original's entry gives the one answer.
        // Read before the span, since a refusal would send the client on to write it again under a
        // new number, in the other half of a split (#327).
        // D-249
        if once::is_write(&request.command)
            && !self.range_variants.contains(RangeVariant::SpanBeforeRecord)
        {
            let places = lock(&replica)
                .proposed
                .get(&(request.client, request.seq))
                .cloned();
            if places.is_some_and(|places| self.record_stands(range, core, &places)) {
                return None;
            }
        }
        if let Some(key) = &key
            && !self
                .range_variants
                .contains(RangeVariant::TrustStaleDescriptor)
        {
            let refused = {
                let held = lock(&self.descriptors);
                // D-267: or the write is from before the range's last merge.
                held.get(&range)
                    .filter(|own| {
                        !own.contains(key)
                            || merge::is_closed(own, self.range_variants)
                            || (fence && once::is_fenced(own, &request.command, generation))
                    })
                    .map(|own| descriptors_for(&held, Some(own), key))
            };
            if let Some(descriptors) = refused {
                self.mismatch(
                    range,
                    from,
                    request.client,
                    request.seq,
                    MismatchAt::Receipt,
                    &descriptors,
                );
                return None;
            }
        }
        // What this node has applied of the range's merges, for the entry of a write.
        // D-267
        let since = lock(&self.descriptors)
            .get(&range)
            .filter(|_| fence)
            .map_or(0, |own| own.since);
        let mut state = lock(&replica);
        match &request.command {
            // The voters stay as they are while the range merges or is frozen, and from the
            // proposal of `MergeBegin` on (SHARD.md §6). A server that does not lead goes on to
            // the answer that it gives any change.
            //
            // No operator hands the lead over then, either. Each leader that finds the attempt waits
            // for it from the start, so one hand-over after the other would keep the right range frozen
            // for as long as they go on. It is over soon, and the operator can ask again. Where a
            // driver carries the merges on, no leader waits for anything.
            // D-259
            // D-267: nor does an operator hand the lead over.
            Command::Transfer { .. } | Command::Change { .. } | Command::MoveReplica { .. }
                if core.role() == Role::Leader
                    && !self.may_change(range, state.begin, core)
                    && !(matches!(request.command, Command::Transfer { .. })
                        && self.range_variants.contains(RangeVariant::MergesByHand))
                    // `ChangeWhileFrozen` (§10) takes a change, and no hand-over.
                    && (matches!(request.command, Command::Transfer { .. })
                        || !self
                            .range_variants
                            .contains(RangeVariant::ChangeWhileFrozen)) =>
            {
                drop(state);
                let own = lock(&self.descriptors)
                    .get(&range)
                    .map(RangeDescriptor::encode);
                let reply = Reply::RangeMismatch {
                    descriptors: own.into_iter().collect(),
                };
                self.answer_later(range, from, request.client, request.seq, reply);
                None
            }
            // The form that a write has in the log is the leader's to make (`once::entry`). A
            // client names the generation beside its request.
            // D-267
            Command::WriteAt { .. } => {
                drop(state);
                let own = lock(&self.descriptors).get(&range).cloned();
                self.mismatch(
                    range,
                    from,
                    request.client,
                    request.seq,
                    MismatchAt::Receipt,
                    own.as_slice(),
                );
                None
            }
            // An operator's wish, acted on at once and answered at once.
            Command::Transfer { to } => {
                let to = ServerId(*to);
                state.in_flight = None;
                drop(state);
                self.answer_later(
                    range,
                    from,
                    request.client,
                    request.seq,
                    Reply::Outcome(Outcome::Done),
                );
                Some(Input::Transfer(to))
            }
            // An operator's membership change (RAFT.md §1): answered at the step.
            Command::Change { voters } => {
                let voters = voters.iter().copied().map(ServerId).collect();
                Some(self.register_change(range, &mut state, from, &request, voters))
            }
            Command::MoveReplica {
                generation,
                from: leaving,
                to,
            } => {
                match self.replacement_voters(
                    core,
                    range,
                    *generation,
                    ServerId(*leaving),
                    ServerId(*to),
                ) {
                    Ok(voters) => {
                        Some(self.register_change(range, &mut state, from, &request, voters))
                    }
                    Err(reply) => {
                        self.answer_later(range, from, request.client, request.seq, reply);
                        None
                    }
                }
            }
            // A meta update is the meta range's alone (SHARD.md §1): asked of any
            // other range it is a mismatch, carrying the meta range's descriptor where
            // this node holds it.
            // D-098
            Command::MetaUpdate { .. } if range != META_RANGE => {
                drop(state);
                let descriptors: Vec<RangeDescriptor> = lock(&self.descriptors)
                    .get(&META_RANGE)
                    .cloned()
                    .into_iter()
                    .collect();
                self.mismatch(
                    range,
                    from,
                    request.client,
                    request.seq,
                    MismatchAt::Receipt,
                    &descriptors,
                );
                None
            }
            // Range 0 serves id grants and node records (Q8, Q17). A request to
            // another range gets the root descriptor where this node holds it.
            // D-099
            Command::Refill { .. }
            | Command::AddNode { .. }
            | Command::RemoveNode { .. }
            | Command::LookupNode { .. }
                if range != ROOT_RANGE =>
            {
                drop(state);
                let descriptors: Vec<RangeDescriptor> = lock(&self.descriptors)
                    .get(&ROOT_RANGE)
                    .cloned()
                    .into_iter()
                    .collect();
                self.mismatch(
                    range,
                    from,
                    request.client,
                    request.seq,
                    MismatchAt::Receipt,
                    &descriptors,
                );
                None
            }
            // A merge begins only where no change of the voters is under way, the time included in
            // which the leader waits for new servers to catch up (D-208, point 6). Such a change
            // was taken before the entry, and would end after it. The entry's apply cannot see it:
            // the configuration at its index is still the old one.
            // D-259
            Command::MergeBegin { .. } if core.role() == Role::Leader && core.changing() => {
                drop(state);
                self.answer_later(
                    range,
                    from,
                    request.client,
                    request.seq,
                    Reply::Outcome(Outcome::Refused(SplitRefusal::ConfigurationChanging)),
                );
                None
            }
            // Nor does a range merge or freeze while a split of it is open here (SHARD.md §5, §6). A
            // copy for a range that is frozen already is refused too. Whoever sent it asks how the
            // range stands, as after any other outcome.
            // D-262
            Command::MergeBegin { .. } | Command::Subsume { .. }
                if core.role() == Role::Leader
                    && self.waits_for_a_split(range, &request.command) =>
            {
                drop(state);
                self.answer_later(
                    range,
                    from,
                    request.client,
                    request.seq,
                    Reply::Outcome(Outcome::Refused(SplitRefusal::SplitOpen)),
                );
                None
            }
            // An operator's request for a merge (SHARD.md §6, Q25). The entry that begins it stands
            // under the request's own number, so the operator hears what came of it when it applies.
            // A server that does not lead has its core answer, as for a split.
            //
            // A number begins one attempt at most, as a write's number writes once at most (D-249).
            // The operator can have changed its mind since, and a late copy would freeze R again. So
            // a copy begins nothing here, whether or not this server still leads. Once the entry
            // has applied, the copy hears how L stands.
            // D-261
            Command::RequestMerge { right } => {
                let places = state.proposed.get(&(request.client, request.seq));
                if let Some(places) = places.filter(|own| self.record_stands(range, core, own)) {
                    if core.applied() >= places.last().0 {
                        let reply = self.how_it_stands(range);
                        self.answer_later(range, from, request.client, request.seq, reply);
                    }
                    return None;
                }
                let entry = if core.role() == Role::Leader {
                    let own = (core, state.begin);
                    match self.merge_asked(range, RangeId(*right), own, (from, &request)) {
                        Ok(Some(begin)) => MergeEntry::Begin(begin).command(),
                        Ok(None) => return None,
                        Err(reply) => {
                            drop(state);
                            self.answer_later(range, from, request.client, request.seq, reply);
                            return None;
                        }
                    }
                } else {
                    request.command.clone()
                };
                state.in_flight = Some(InFlight::Propose {
                    from,
                    client: request.client,
                    seq: request.seq,
                    begins: true,
                    generation,
                });
                Some(Input::Propose(entry.encode()))
            }
            // The rest of a merge's commands (SHARD.md §6), but for the four entries that change a
            // range's state, which are proposed as any command, and the read `MergeStatus`. Only the
            // coordinator on L's leader can know that every replica of R has applied the freeze. So
            // `Merge` is proposed for this node's own tick alone. Whoever else asks is refused at
            // receipt, with the range as this replica has it.
            // D-240
            // D-259
            // D-267: the coordinator proposes it.
            Command::Merge { .. } if request.client != merge_tick_client(self.id) => {
                drop(state);
                let own: Vec<RangeDescriptor> = lock(&self.descriptors)
                    .get(&range)
                    .cloned()
                    .into_iter()
                    .collect();
                self.mismatch(
                    range,
                    from,
                    request.client,
                    request.seq,
                    MismatchAt::Receipt,
                    &own,
                );
                None
            }
            // A read above the node's setting is refused before the core or the map hears of it. The
            // answer is the one that a read gets which the core gives up (`read_dropped`): the client
            // knows that nothing was done, and asks again later, here or elsewhere.
            // D-295
            command
                if command.is_read()
                    && state.reads.unconfirmed() >= self.reads_outstanding
                    && !self.node.contains(NodeVariant::ReadsWaitWithoutABound) =>
            {
                let waiting = state.reads.unconfirmed() as u64;
                drop(state);
                self.env.trace(TraceEvent::RaftReadsFull {
                    server: self.id.0,
                    range: range.get(),
                    waiting,
                });
                let reply = Reply::NotLeader { leader: None };
                self.answer_later(range, from, request.client, request.seq, reply);
                None
            }
            // A read: served by the lease, where that is on (D-296), or after a heartbeat
            // round, never through the log. A lookup is one (SHARD.md §1; D-098). A collector's
            // descriptor read
            // takes the round though the lease holds: on its answer a node deletes what it
            // holds, and only a majority may tell it that it is out (SHARD.md §7).
            // D-211: the lease answers no collector.
            command if command.is_read() => {
                // A core that does not lead refuses the read with `Rejected` and
                // never names the id again (`core::on_read`), so the id is carried
                // to the step as the work in flight — where the registration is
                // taken back rather than left behind (D-076).
                let question = self.first_looks(range, &request.command, core);
                let id = state.register_read(from, request, asker);
                if let Some(read) = state.reads.get_mut(id) {
                    read.question = question;
                }
                // Where the map is at its largest, so where a registration left
                // behind by an earlier refusal shows.
                let (outstanding, high_water) = state.reads_held();
                self.reads_are_counted(range, outstanding, high_water);
                Some(Input::Read {
                    id,
                    now: now_nanos(&self.env),
                    by_lease: self.lease_reads
                        && (asker.is_none()
                            || self
                                .range_variants
                                .contains(RangeVariant::LeaseAnswersACollector)),
                })
            }
            // A split's proposal (SHARD.md §5; D-100): the leader's checks,
            // for liveness only — a user range, no change under way, the key strictly
            // inside the span of the descriptor this node holds, that descriptor `Live` —
            // and the right half's id taken from the node's block. With no id left the
            // split is refused `NoRangeId`, as Stage C's question 1 proposes (D-092,
            // A), and the asker retries; the block's refill is already outstanding.
            // A change is under way while servers catch up as learners, while the joint
            // configuration is in force, and until the configuration in force is committed
            // (`Raft::changing`; Q23). Because these checks are for liveness only, every
            // replica re-checks at the apply that the key is inside P's span, that P is
            // `Live` and that the latest configuration entry at or below `s` is plain (D-100
            // items 2 and 3). A copy of a split whose entry is in the log is answered when
            // that entry applies, once.
            // D-155: §5's "plain and committed" is asked here, through `changing()`, so a
            // split is refused while `C_new` is appended and uncommitted.
            Command::Split { key, .. } => {
                let own = state.proposed.get(&(request.client, request.seq));
                if let Some((index, term)) = own.map(Places::last)
                    && core.term_at(index) == Some(term)
                {
                    return None;
                }
                if core.role() != Role::Leader || core.hands_over_to().is_some() {
                    // Not this node's to propose, or not while it hands over (D-250): the
                    // core answers as it answers any proposal a follower is handed, with
                    // the leader it knows, and no id is taken for a split that will not be
                    // appended (SHARD.md §5; D-100).
                    state.in_flight = Some(InFlight::Propose {
                        from,
                        client: request.client,
                        seq: request.seq,
                        begins: false,
                        generation,
                    });
                    return Some(Input::Propose(request.command.encode()));
                }
                let cut = user_key(key);
                let held = lock(&self.descriptors).get(&range).cloned();
                let refused = if range.is_system() {
                    Some(SplitRefusal::SystemRange)
                } else if core.changing() {
                    // Q23: a split is refused at proposal while a change is under way
                    // — servers catching up as learners, the joint configuration in
                    // force, or a configuration in force not yet committed — so that a
                    // split's right half inherits a plain committed configuration and a
                    // learner does not replay the split.
                    Some(SplitRefusal::ConfigurationChanging)
                } else {
                    match &held {
                        Some(_) if !self.may_change(range, state.begin, core) => {
                            Some(SplitRefusal::NotLive)
                        }
                        Some(own) if !(own.start < cut && cut < own.end) => {
                            Some(SplitRefusal::KeyOutsideSpan)
                        }
                        Some(_) => None,
                        None => Some(SplitRefusal::NotLive),
                    }
                };
                // PROPOSED(D-137): `RefusedAfterRefill`, a node whose block a split found
                // empty refuses every split once its refill lands, `NotLive`.
                let refused = refused.or_else(|| {
                    let ids = lock(&self.ids);
                    (self
                        .range_variants
                        .contains(RangeVariant::RefusedAfterRefill)
                        && ids.emptied()
                        && ids.left() > 0)
                        .then_some(SplitRefusal::NotLive)
                });
                let right = if refused.is_none() {
                    lock(&self.ids).take()
                } else {
                    None
                };
                let refused = refused.or(right.is_none().then_some(SplitRefusal::NoRangeId));
                if let Some(reason) = refused {
                    drop(state);
                    self.answer_later(
                        range,
                        from,
                        request.client,
                        request.seq,
                        Reply::Outcome(Outcome::Refused(reason)),
                    );
                    return None;
                }
                self.refill_if_needed();
                let right = right.expect("an id was taken");
                state.in_flight = Some(InFlight::Propose {
                    from,
                    client: request.client,
                    seq: request.seq,
                    begins: false,
                    generation,
                });
                Some(Input::Propose(
                    Command::Split {
                        key: key.clone(),
                        right,
                    }
                    .encode(),
                ))
            }
            // What the tick asked of its own core for a merge and does not want any more.
            // D-261
            _ if request.client == merge_tick_client(self.id)
                && !self.merges.wants(range, core.term(), request.seq) =>
            {
                None
            }
            _ => {
                let own = state.proposed.get(&(request.client, request.seq));
                if let Some((index, term)) = own.map(Places::last)
                    && core.term_at(index) == Some(term)
                {
                    // A copy of a request whose entry is in the log: it is answered
                    // when that entry applies, once. After that a copy of a refill, of a
                    // meta update or of a merge's entry is proposed again, since the network can
                    // have lost the one answer and the node that asked waits for it.
                    // D-210
                    let again = core.applied() >= index
                        && asked_until_answered(&request.command)
                        && !self
                            .range_variants
                            .contains(RangeVariant::AppliedCopyDropped);
                    if !again {
                        return None;
                    }
                }
                state.in_flight = Some(InFlight::Propose {
                    from,
                    client: request.client,
                    seq: request.seq,
                    begins: matches!(request.command, Command::MergeBegin { .. }),
                    generation,
                });
                let entry = once::entry(&request.command, generation, since);
                Some(Input::Propose(entry))
            }
        }
    }

    fn local_records(&self, local: &Self::Local) -> bool {
        matches!(local, Local::Snapshot(SnapAnswer::Recorded { .. }))
    }

    fn local_releases(&self, local: &Self::Local) -> bool {
        matches!(
            local,
            Local::Snapshot(SnapAnswer::Switched { .. } | SnapAnswer::Abandoned { .. })
                | Local::CollectionFinished { .. }
                | Local::MergeFinished { .. }
        )
    }

    fn local_core(&self, local: &Self::Local, core: &Raft) -> CoreWork {
        if let Local::MergeAsks { right, left, at } = local {
            return self.hold_to_merge(*right, *left, *at);
        }
        // The answer goes behind what the `apply` task owes the replica still, as a collection does.
        // D-272
        if let &Local::InstallAsks { right, range, from } = local {
            self.jobs.push(ApplyJob {
                range: right,
                work: ApplyWork::HeldForInstall { range, from },
            });
            self.env.trace(TraceEvent::RangeCollectionHeld {
                server: self.id.0,
                range: right.get(),
            });
            return CoreWork::Hold(HeldFor::Merge);
        }
        let ended = match local {
            Local::CollectionFinished { range, result } => Some((range, result, HeldFor::Removal)),
            Local::MergeFinished { range, result } => Some((range, result, HeldFor::Merge)),
            _ => None,
        };
        if let Some((range, result, reason)) = ended {
            let removed = match result {
                Ok(removed) => *removed,
                Err(error) => return CoreWork::Failed(copy_of(error)),
            };
            if removed {
                if let Some(replica) = lock(&self.replicas).remove(range) {
                    let mut replica = lock(&replica);
                    self.refuse_waiting(*range, &mut replica);
                    self.keep_record(*range, core, &mut replica);
                }
                if let Some(quiet) = &self.quiet {
                    lock(quiet).forget(*range);
                }
                self.drop_parked(*range);
                return CoreWork::Remove;
            }
            // Untraced, the core would read as one that has run since it was held.
            // D-166
            self.env.trace(TraceEvent::RangeCollectionReleased {
                server: self.id.0,
                range: range.get(),
            });
            return CoreWork::Release(reason);
        }
        if let Local::RemovalAppended { range } = local {
            let descriptor = lock(&self.descriptors).get(range).cloned();
            let store = lock(&self.stores).get(range).cloned();
            let (Some(descriptor), Some(store)) = (descriptor, store) else {
                return CoreWork::Step;
            };
            let incarnation = store.incarnation();
            return self.hold_to_collect(Collection::Appended {
                descriptor,
                incarnation,
            });
        }
        if let Local::RemovalVerified(proof) = local {
            let candidate = &proof.candidate;
            let range = candidate.descriptor.range;
            // A split that the answer names, and that this replica holds and has not applied, goes
            // before the deletion: the core hears that the entry is committed, and the collector
            // asks again.
            // D-262
            if self.split_to_apply(range, core, &proof.open).is_some() {
                return CoreWork::Step;
            }
            // After recovery the durable applied index can be ahead of the
            // volatile commit index, which restarts at the snapshot floor.
            //
            // The configuration in force is not asked about. A replica the range dropped can
            // hold the entry that dropped it, or the joint one before it, and never learn
            // that it committed: the leader sends it nothing of its own accord once it is out
            // of the configuration, and only answers its answers. Holding out for that
            // entry to apply would keep such a replica for good.
            // D-166: the proof rests on what the leader held, and not on this log.
            //
            // Nor is a replica that stands still at a merge waited for. It applies nothing of
            // what is committed from there on, and once the range has left it out no snapshot
            // comes to bring it past that. A split behind the merge was asked for above.
            // D-276
            if core.role() != Role::Leader
                && (core.commit() <= core.applied() || core.stalled())
                && self
                    .quiet
                    .as_ref()
                    .is_some_and(|quiet| lock(quiet).still_quiet(candidate))
                && lock(&self.descriptors).get(&range) == Some(&candidate.descriptor)
                && lock(&self.stores)
                    .get(&range)
                    .is_some_and(|s| s.incarnation() == candidate.incarnation)
            {
                return self.hold_to_collect(Collection::Proven(proof.clone()));
            }
            return CoreWork::Step;
        }
        let Local::Snapshot(answer) = local else {
            return CoreWork::Step;
        };
        match answer {
            // A stream completed. The range is held from here to the switch, and the
            // repair the switch carries is built now, from this core, while nothing
            // can step it (RAFT.md:225-233, D-066).
            // An entry that the stream names as a split's, and that this replica holds and has not
            // applied, goes before the install. The names and the log are compared here, in the step
            // that would take the hold: under the hold the log gets no entry more.
            // D-262
            SnapAnswer::Ready {
                range, from, open, ..
            } if self.split_to_apply(*range, core, open).is_some() => {
                self.snaps.push(SnapJob::SplitFirst {
                    range: *range,
                    from: *from,
                    stands_still: core.stalled(),
                });
                CoreWork::Step
            }
            SnapAnswer::Ready {
                range, from, at, ..
            } => {
                self.snaps.push(SnapJob::Finish {
                    range: *range,
                    from: *from,
                    repair: Box::new(self.repair(*range, core, at.last_index, at.last_term)),
                    // The install is decided here, where the hold is taken (D-047;
                    // D-098).
                    held: self.env.decision(),
                });
                // D-237: and it is traced here. The records at the hold's end are dated back to
                // this step, and a crash inside the hold leaves neither of them.
                self.env.trace(TraceEvent::RaftSnapshotHeld {
                    server: self.id.0,
                    range: range.get(),
                });
                CoreWork::Hold(HeldFor::Install)
            }
            // The switch is durable: this is the replica it built.
            SnapAnswer::Switched {
                range,
                at,
                config,
                descriptor,
                before,
                decided,
            } => {
                // The descriptor the switch put in place is what the receipt check reads
                // (SHARD.md §3). The `snapshot` task put it in the table at the switch and says
                // here what the table held until then. Under `JobsRunInsideTheSwitch` the table
                // has it from here on.
                // D-097, D-220
                let before = if self.node.contains(NodeVariant::JobsRunInsideTheSwitch) {
                    descriptor.as_ref().and_then(|descriptor| {
                        lock(&self.descriptors).insert(*range, (**descriptor).clone())
                    })
                } else {
                    before.as_deref().cloned()
                };
                // And the span the `snapshot` task's plan hosts the range at, which is
                // what an install of it replaces: an install that moved the span — P's
                // post-split snapshot onto a replica of P that never applied the
                // split — re-hosts it, as a split's apply does (D-100), so the
                // range's next install replaces the span it holds now and no key of a
                // right half beside it (SHARD.md §5, Q27). A take reads the span from the
                // descriptor in the table. The plan holds the span the replica's
                // descriptor held, so an install that leaves the span where it was pushes
                // nothing. A replica with no descriptor before this switch is not here:
                // its switch replaced the snapshot's span and the task hosted it there,
                // at the switch, before this answer existed (`install::switched_spans`).
                // The switch reads this table for an initialised replica's span and no
                // longer the plan (D-132); the re-host keeps the plan right for
                // what still reads its copy, `InstallReplacesCopiedSpan`.
                // D-107
                // D-128: a span-less replica is re-hosted in the task.
                let hosted_at = before
                    .as_ref()
                    .map(|before| before.start.clone()..before.end.clone());
                if let Some(descriptor) = descriptor
                    && hosted_at.is_some_and(|span| {
                        (&span.start, &span.end) != (&descriptor.start, &descriptor.end)
                    })
                {
                    self.snaps.push(SnapJob::Host {
                        range: *range,
                        spans: vec![
                            KeyPrefix::group(range.get()).span(),
                            descriptor.start.clone()..descriptor.end.clone(),
                        ],
                    });
                }
                let work = match self.installed(
                    *range,
                    core,
                    at,
                    config,
                    descriptor.as_deref(),
                    before.as_ref(),
                ) {
                    Some(installed) => {
                        self.give_up_reads(*range, core);
                        CoreWork::Restore(Box::new(installed))
                    }
                    None => self.released(*range, *decided),
                };
                // The range's applied index is restated, in the store and in the `apply`
                // task's state, and the switch's hold against the range's jobs is let go here and
                // not at the switch. An entry past the snapshot applied in between would be
                // applied again after the restate, were it not for D-126, which keeps its index
                // (PROPOSED D-133, D-220).
                self.switching.switched(*range);
                self.installed_past(*range, at.last_index);
                work
            }
            SnapAnswer::Abandoned { range, decided } => self.released(*range, *decided),
            SnapAnswer::Taken { .. }
            | SnapAnswer::Recorded { .. }
            | SnapAnswer::Installed { .. }
            | SnapAnswer::Failed { .. }
            | SnapAnswer::Acked { .. } => CoreWork::Step,
        }
    }

    fn local_stepped(&self, range: RangeId, core: &Raft, decided: Decision) {
        let Some(replica) = self.replica(range) else {
            return;
        };
        let mut state = lock(&replica);
        // A rejection took the in-flight work already (`rejected`), so what is left
        // here was accepted.
        let Some(in_flight) = state.in_flight.take() else {
            return;
        };
        match in_flight {
            // A read the core took on: it answers it later, through `read_ready` or
            // `read_dropped`, and the registration is taken back there. Taking the
            // slot here is what keeps a refused read's id from outliving its step.
            InFlight::Read { .. } => {}
            InFlight::Change { from, client, seq } => {
                drop(state);
                self.answer_later(range, from, client, seq, Reply::Outcome(Outcome::Done));
            }
            InFlight::Propose {
                from,
                client,
                seq,
                begins,
                generation,
            } => {
                let (index, term) = (core.last_index(), core.term());
                if begins {
                    state.begin = Some((index, term));
                }
                let of_a_merge = client == merge_tick_client(self.id);
                let ends = of_a_merge.then(|| self.merges.proposed(range, core, seq));
                self.env.trace_decided(
                    decided,
                    TraceEvent::RaftProposed {
                        server: self.id.0,
                        range: range.get(),
                        client,
                        seq,
                        index,
                        term,
                    },
                );
                if let Some(ends) = ends.flatten() {
                    self.env.trace_decided(decided, ends);
                }
                state.pending.insert(
                    index,
                    Waiting {
                        term,
                        from,
                        client,
                        seq,
                        generation,
                    },
                );
                let place = (index, term);
                state
                    .proposed
                    .entry((client, seq))
                    .and_modify(|places| places.again(place, core.commit()))
                    .or_insert(Places::of(place));
                if state.proposed.len() > PROPOSED_REMEMBERED {
                    let keep_from = index.saturating_sub(PROPOSED_REMEMBERED as Index / 2);
                    state
                        .proposed
                        .retain(|_, places| places.last().0 >= keep_from);
                }
            }
        }
    }

    fn persist(&self, range: RangeId, persist: Persist) -> BoxedPersist {
        let Some(store) = lock(&self.stores).get(&range).cloned() else {
            return Box::pin(async { Ok(()) });
        };
        let replica = self.replica(range);
        let jobs = self.jobs.clone();
        let apply_before_commit = self.variants.contains(Variant::ApplyBeforeCommit);
        // Whether this step puts a configuration in force that leaves out a node which the
        // replica's descriptor still names. A learner's names it nowhere, and it is to stay.
        // D-229
        let left_out = self
            .range_variants
            .contains(RangeVariant::GcBeforeRemovalCommitted)
            && !range.is_system()
            && persist
                .config
                .as_ref()
                .is_some_and(|(_, config)| !config.is_voter(self.id))
            && lock(&self.descriptors)
                .get(&range)
                .is_some_and(|own| own.voters.contains(&self.id));
        let local = self.local.clone();
        Box::pin(async move {
            store.persist(&persist).await?;
            if left_out {
                local.push(Local::RemovalAppended { range });
            }
            if let Some(from) = persist.truncate_from
                && let Some(replica) = replica
            {
                lock(&replica).pending.retain(|&index, _| index < from);
            }
            if apply_before_commit {
                let entries: Vec<Entry> = persist.append;
                if !entries.is_empty() {
                    jobs.push(ApplyJob {
                        range,
                        work: ApplyWork::Entries(entries),
                    });
                }
            }
            Ok(())
        })
    }

    fn stamp(&self, range: RangeId, message: &mut Message) {
        let incarnation = lock(&self.stores)
            .get(&range)
            .cloned()
            .map_or(0, |store| store.incarnation());
        match message {
            Message::AppendEntries { sent, term, .. }
            | Message::SettledAppend { sent, term, .. } => {
                // D-297: the core has put there what it gave the latest read, which can be ahead.
                *sent = now_nanos(&self.env).max(*sent);
                self.took_office(range, *term);
            }
            Message::AppendEntriesResponse {
                local,
                incarnation: mine,
                ..
            } => {
                *local = now_nanos(&self.env);
                // D-276: a replica that stands still at a merge answers as one with no store.
                *mine = if *mine == NO_STORE { 0 } else { incarnation };
            }
            Message::InstallSnapshotResponse {
                incarnation: mine, ..
            } => *mine = incarnation,
            // D-312: a candidate runs on the store that is in the table.
            Message::RequestVote {
                asker: Some(asker), ..
            } => *asker = Incarnation(incarnation),
            _ => {}
        }
    }

    // D-312
    fn heard(&self, range: RangeId, message: Message) -> Option<Message> {
        message.heard_by(&self.raft, || {
            lock(&self.stores)
                .get(&range)
                .map_or(0, |store| store.incarnation())
        })
    }

    fn ship(&self, to: ServerId, frame: Bytes) -> Boxed<'_, bool> {
        Box::pin(async move {
            let Some(addr) = self.route(to) else {
                return false;
            };
            let _ = self.sock.send(addr, frame).await;
            true
        })
    }

    fn unrouted(&self, to: ServerId) -> bool {
        self.route(to).is_none()
    }

    fn send_back(&self, sender: SocketAddr, frame: Bytes) -> Boxed<'_, ()> {
        Box::pin(async move {
            let _ = self.sock.send(sender, frame).await;
        })
    }

    fn read_confirmed(&self, range: RangeId, id: u64) {
        if let Some(replica) = self.replica(range) {
            lock(&replica).reads.confirm(id);
            lock(&self.confirmed_in).insert(range);
        }
    }

    fn row_of_reads_ended(&self) {
        let ranges = std::mem::take(&mut *lock(&self.confirmed_in));
        for range in ranges {
            let replica = self.replica(range);
            let left = replica.map_or(0, |replica| lock(&replica).reads.confirmed());
            if left > 0 {
                self.failed(format!(
                    "range {} holds {left} registered reads that are confirmed and have had their \
                     turn: nothing takes them back any more",
                    range.get()
                ));
            }
        }
    }

    fn read_ready(
        &self,
        range: RangeId,
        id: u64,
        index: Index,
        lease: bool,
    ) -> Boxed<'_, io::Result<()>> {
        Box::pin(async move {
            let Some(store) = lock(&self.stores).get(&range).cloned() else {
                return Ok(());
            };
            // The node whose collector asked and the number it gave its request, for a read
            // whose answer can prove that node removed (D-166).
            let (command, collector) = {
                let Some(replica) = self.replica(range) else {
                    return Ok(());
                };
                let state = lock(&replica);
                match state.reads.get(&id) {
                    Some(WaitingRead { request, asker, .. }) => (
                        request.command.clone(),
                        asker.map(|asker| (asker, request.seq)),
                    ),
                    None => return Ok(()),
                }
            };
            if command == Command::DescribeRange {
                // Q31: the addressed replica's record, at the same engine version as
                // its applied index. A missing record supplies no evidence of a move.
                let version = store.engine().snapshot();
                let bytes = store
                    .engine()
                    .get_at(&store.prefix().descriptor_key(), &version)
                    .await?;
                // To a node that may delete its replica on this answer the range's open splits go
                // along, of the version that the descriptor is of.
                // D-262
                let names = collector.is_some()
                    && !self
                        .range_variants
                        .contains(RangeVariant::OpenSplitsUnnamed);
                let open = if names {
                    let key = open_splits::record_key(store.prefix());
                    store.engine().get_at(&key, &version).await?
                } else {
                    None
                };
                let applied = store.applied_at(&version).await?;
                drop(version);
                // Before the trace, so that the record and the answer say the same.
                let (bytes, open) = if names {
                    open_splits::told((bytes, open, applied), index)
                } else {
                    (bytes, open)
                };
                // A node whose replica stands still at a merge waits for a split only while the
                // answer names it.
                // D-276
                let open = open
                    .map(|record| open_splits::still_open(record, &self.stores, &self.marks))
                    .transpose()?;
                let descriptor = bytes.clone().map(RangeDescriptor::decode).transpose()?;
                let server = self.id.0;
                let generation = descriptor.as_ref().map(|d| d.generation);
                let voters = descriptor
                    .as_ref()
                    .map_or_else(Vec::new, |d| d.voters.iter().map(|v| v.0).collect());
                self.env.trace(match collector {
                    Some((asker, seq)) => TraceEvent::RangeCollectionAnswered {
                        server,
                        range: range.get(),
                        asker: asker.0,
                        seq,
                        index,
                        lease,
                        applied,
                        generation,
                        voters,
                    },
                    None => TraceEvent::RangeDescriptorRead {
                        server,
                        range: range.get(),
                        index,
                        lease,
                        applied,
                        generation,
                        voters,
                    },
                });
                let bytes = bytes.map(|bytes| open_splits::answer(bytes, open));
                self.answer_read(range, id, Reply::Outcome(Outcome::Value(bytes)))
                    .await;
                return Ok(());
            }
            // How the range stands in a merge's attempt (SHARD.md §6).
            // D-259
            if matches!(command, Command::MergeStatus { .. }) {
                return self.answer_status(range, id, &store).await;
            }
            // A lookup (SHARD.md §1, §3; D-098): asked of the root, the meta
            // range's descriptor; asked of the meta range, the descriptor of the range
            // whose span holds the key, by the bounded seek; asked of any other range,
            // nothing. Served at one engine version as a read is, and traced as one on
            // the system range that served it — a lookup any key may ask (Q36).
            if matches!(command, Command::Lookup { .. } | Command::LookupNode { .. }) {
                let version = store.engine().snapshot();
                let (key, value) = match &command {
                    Command::LookupNode { node } => {
                        let key = system::node_key(ServerId(*node));
                        let value = store.engine().get_at(&key, &version).await?;
                        (key, value)
                    }
                    Command::Lookup { key } => {
                        let descriptor = if range == META_RANGE {
                            meta::lookup(store.engine(), &version, &user_key(key)).await?
                        } else if range == ROOT_RANGE {
                            meta::meta_descriptor(store.engine(), &version).await?
                        } else {
                            None
                        };
                        (
                            key.clone(),
                            descriptor.map(|descriptor| descriptor.encode()),
                        )
                    }
                    _ => unreachable!("lookup command checked above"),
                };
                let served_at = store.applied_at(&version).await?;
                drop(version);
                self.env.trace(TraceEvent::RaftRead {
                    server: self.id.0,
                    range: range.get(),
                    index,
                    lease,
                    key,
                    applied: served_at,
                });
                self.answer_read(range, id, Reply::Outcome(Outcome::Value(value)))
                    .await;
                return Ok(());
            }
            let Some(key) = command.key().cloned() else {
                return Ok(());
            };
            // PROPOSED(D-069): the value and the applied index come from one engine
            // version, so the record says which state the client was answered from
            // (§11, raft 15).
            let version = store.engine().snapshot();
            let value = store.engine().get_at(&user_key(&key), &version).await?;
            let served_at = store.applied_at(&version).await?;
            // §3, at serving: the descriptor at the applied index the read is served
            // at, read from the same engine version as the value, so a split or
            // subsume applied between receipt and serving answers `RangeMismatch`.
            // `TrustStaleDescriptor` checks nothing here, and `ReadCheckAtReceiptOnly` kept
            // only the receipt check, so a split applied since then goes unseen (§10).
            // D-097: the read check.
            // D-105: `TrustStaleDescriptor` read from the range layer's set.
            // D-131: `ReadCheckAtReceiptOnly` skips this check and no other.
            let descriptor = if self
                .range_variants
                .contains(RangeVariant::TrustStaleDescriptor)
                || self
                    .range_variants
                    .contains(RangeVariant::ReadCheckAtReceiptOnly)
            {
                None
            } else {
                store
                    .engine()
                    .get_at(&KeyPrefix::group(range.get()).descriptor_key(), &version)
                    .await?
                    .map(RangeDescriptor::decode)
                    .transpose()?
            };
            drop(version);
            let encoded = user_key(&key);
            if let Some(own) = descriptor
                && (!own.contains(&encoded) || merge::is_closed(&own, self.range_variants))
            {
                let descriptors = descriptors_for(&lock(&self.descriptors), Some(&own), &encoded);
                let waiting = self
                    .replica(range)
                    .and_then(|replica| lock(&replica).reads.remove(id));
                if let Some(WaitingRead { from, request, .. }) = waiting {
                    self.env.trace(TraceEvent::RangeMismatchSent {
                        range: range.get(),
                        client: request.client,
                        seq: request.seq,
                        at: MismatchAt::Read,
                        descriptors: descriptors
                            .iter()
                            .map(|descriptor| (descriptor.range.get(), descriptor.generation))
                            .collect(),
                    });
                    self.answer(
                        range,
                        from,
                        request.client,
                        request.seq,
                        Reply::RangeMismatch {
                            descriptors: descriptors.iter().map(RangeDescriptor::encode).collect(),
                        },
                    )
                    .await;
                }
                return Ok(());
            }
            self.env.trace(TraceEvent::RaftRead {
                server: self.id.0,
                range: range.get(),
                index,
                lease,
                key,
                applied: served_at,
            });
            self.answer_read(range, id, Reply::Outcome(Outcome::Value(value)))
                .await;
            Ok(())
        })
    }

    fn read_dropped(&self, range: RangeId, id: u64) -> Boxed<'_, ()> {
        Box::pin(async move {
            self.answer_read(range, id, Reply::NotLeader { leader: None })
                .await;
        })
    }

    fn rejected(
        &self,
        range: RangeId,
        leader: Option<ServerId>,
        leads: bool,
    ) -> Boxed<'_, io::Result<()>> {
        Box::pin(async move {
            let Some(replica) = self.replica(range) else {
                return Ok(());
            };
            // A read the core refused at the step takes the `None` arm: it answered
            // `Rejected` and will never name the id again, so `Replica::refuse`
            // takes the registration `local_input` made — nothing else ever would, and a
            // node that refuses reads for a living would otherwise carry a
            // `(SocketAddr, Request)` for every one of them until it stopped. Two cores
            // refuse at the step: one that does not lead this range, and — since
            // D-129 — a leading one with no lease that can confirm no read, which is
            // exactly the node that refuses reads for a living. Either way the core
            // returned before it registered the read, so no `ReadDropped` follows and
            // `answer_read` is never reached for it.
            //
            // A descriptor reader gets the leader hint. An ordinary read still times out:
            // answering here queues a packet inside the round, which moves every
            // schedule of the scenario this slice measured. That answer is the next
            // slice's first job (D-076); what is fixed here is the entry left behind,
            // which is a standing failure and not a latency wart.
            let (lookup, taken, outstanding, high_water) = {
                let mut state = lock(&replica);
                let lookup = state.refused_lookup().filter(|_| leads);
                let taken = state.refuse(self.node.contains(NodeVariant::RefusedReadLeft));
                let (outstanding, high_water) = state.reads_held();
                (lookup, taken, outstanding, high_water)
            };
            self.reads_are_counted(range, outstanding, high_water);
            if let Some((from, client, seq, node)) = lookup {
                self.tell_address(range, from, client, seq, node).await?;
            }
            if let Some((from, client, seq)) = taken {
                self.answer_later(range, from, client, seq, Reply::NotLeader { leader });
            }
            Ok(())
        })
    }

    // D-329: what can never travel in an append is refused, and the client hears that it is for good.
    fn too_large(&self, range: RangeId) -> Boxed<'_, io::Result<()>> {
        Box::pin(async move {
            let taken = self
                .replica(range)
                .and_then(|replica| lock(&replica).refuse(false));
            if let Some((from, client, seq)) = taken {
                let reply = Reply::Outcome(Outcome::Refused(SplitRefusal::TooLarge));
                self.answer_later(range, from, client, seq, reply);
            }
            Ok(())
        })
    }

    fn apply(&self, job: ApplyJob) {
        self.hand_over(job);
    }

    fn snapshot(&self, range: RangeId, action: SnapshotAction) {
        // Still counted, so a scenario that asserts the path's absence keeps its
        // figure; but no longer *only* counted, which is what PR #86 recorded of this
        // node and what issue #96 was the other half of.
        lock(&self.gaps).snapshot_actions += 1;
        if let Some(job) = install::job_of(range, action) {
            self.snaps.push(job);
        }
    }

    fn failed(&self, reason: String) {
        self.env.trace(TraceEvent::RaftServerFailed {
            server: self.id.0,
            reason,
        });
    }
}

/// Where one range's applies stand, as the `apply` task follows them.
///
/// The term and the configuration are followed entry by entry for the same reason the
/// one-group task follows them: a take's record must carry the index, the term at it
/// and the configuration in force *at that index*, and the only place all three are
/// exact is between two applies (RAFT.md §1, D-036). Keeping them per range is what
/// makes that true on a node.
// PROPOSED(D-083): the node's `apply` task carries per range what the one-group task
// carries for its one group.
/// Where one range's applies stand, shared between the node's `apply` task and its
/// `snapshot` task: a live install moves all three without an apply (D-083).
#[derive(Clone, Debug)]
pub struct Applied {
    /// The applied index.
    pub index: Index,
    /// The term of the entry at it.
    pub term: Term,
    /// The configuration in force at it.
    pub config: Configuration,
}

/// The node's `apply` task: every range's entries, one job at a time (Q14, D-036).
struct ServerApplier<E: Environment> {
    env: E,
    id: ServerId,
    sock: Arc<Named<E>>,
    stores: Arc<Mutex<BTreeMap<RangeId, Arc<RaftStore<E>>>>>,
    replicas: Arc<Mutex<BTreeMap<RangeId, Arc<Mutex<Replica>>>>>,
    local: Queue<Local>,
    snaps: Queue<SnapJob>,
    engine_dir: PathBuf,
    node_variants: NodeVariants,
    /// The range layer's, for the apply check and the meta range's apply, and for the
    /// incarnation a split's right half draws.
    // D-105
    // PROPOSED(D-108): `IncarnationPerRangeStream` at a split.
    range_variants: RangeVariants,
    /// The cores' variants: read here for Phase 2's `SharedSnapshotDir`, whose bit
    /// names the version directory a take writes (Q37, PROPOSED D-086).
    cores: ananke_raft::core::Variants,
    /// The host's descriptors, for the answer a write refused at apply carries
    /// (SHARD.md §3).
    // D-097
    descriptors: Arc<Mutex<BTreeMap<RangeId, RangeDescriptor>>>,
    /// Shared with the `snapshot` task: a live install moves a range's applied index,
    /// term and configuration without an apply, and both tasks read this.
    // PROPOSED(D-083): a live install moves the apply task's state with it.
    applied: Arc<Mutex<BTreeMap<RangeId, Applied>>>,
    /// The block of range ids a refill grants (SHARD.md §5, Q17).
    // D-099
    id_block: u64,
    /// The cores' parameters, for the right half's core at a split (D-100).
    raft: RaftConfig,
    /// Shared with the `snapshot` task: a range's switch and its jobs exclude each other
    /// (PROPOSED D-133, D-220), and so do an install into a placeholder and a split whose
    /// right half shares a key with it (D-214).
    switching: Arc<install::SwitchOrSplit>,
    /// What this node keeps of the ranges that it has left, which the `snapshot` task raises
    /// and a split asks before it makes a right half (SHARD.md §7).
    // D-211
    marks: Marks,
    /// Empty but under `ReseedMakesUserRanges`: the descriptor that each range of configuration
    /// starts with on a bootstrap node (SHARD.md §2, [`bootstrap_descriptor`]). Under that
    /// variant a split's apply reads it on a user range that the re-seed made without one.
    // D-225
    configured: Arc<BTreeMap<RangeId, RangeDescriptor>>,
    /// Of each range's replica the last entry that this task has begun, and whether the replica
    /// stands still at it: a `Merge`, and this node could not take R in, or the apply failed. The
    /// `raft` task looks here where an install has switched. It is not on the disk, so a start comes
    /// to the entry once more.
    // D-267: the entry applies.
    last_begun: merge::LastBeguns<E>,
    /// The meta range's records, from one entry of that range to the next. No other task has them.
    // D-282
    meta_records: Mutex<Option<meta::Kept<E>>>,
    /// Where the marks of the ranges that this node has left are written.
    // D-267: a merge raises R's.
    base_dir: PathBuf,
    /// Shared with the host: a range that a merge took in is none of its placeholders.
    // D-267
    placeholders: Arc<Mutex<BTreeSet<RangeId>>>,
}

impl<E: Environment> ServerApplier<E> {
    /// Takes the entry at `place` out of this replica's record of the write that it was proposed
    /// for. The record ends with its last place, and the next copy is judged and proposed like a
    /// first one.
    ///
    /// The entry applied with no effect and never has one, so a copy writes nothing twice. It has
    /// given its answer, a refusal that is not final, and the client goes again under the same
    /// number. With the record it would hear nothing here, for as long as this replica has it.
    // D-267
    fn entry_leaves_record(&self, range: RangeId, place: (Index, Term)) {
        if self
            .range_variants
            .contains(RangeVariant::RefusedEntryKeepsRecord)
        {
            return;
        }
        if let Some(replica) = lock(&self.replicas).get(&range).cloned() {
            lock(&replica)
                .proposed
                .retain(|_, places| places.forget(|own| own == place));
        }
    }

    /// Holds `range` for one job of it, an entry, a take or a record, against the range's
    /// install and its collection (`install::SwitchOrSplit`). The caller asks the applied index
    /// after this and lets go once the job has ended. So the job runs before a switch of the
    /// range reads what it replaces, or after the host has stepped `Switched`. An entry that the
    /// install covers is skipped then, and one past it is applied once. A take or a record is of
    /// what was installed.
    ///
    /// `None` where the node has left the range since the job took `store`: a collection waited
    /// for here took the store out of the host's table, and the job has nothing to write to.
    ///
    /// `JobsRunInsideTheSwitch` and `SplitAppliesInsideTheSwitch` hold nothing here.
    // D-220
    async fn hold(&self, range: RangeId, store: &Arc<RaftStore<E>>) -> Option<install::Inside> {
        let holds_none = [
            NodeVariant::JobsRunInsideTheSwitch,
            NodeVariant::SplitAppliesInsideTheSwitch,
        ];
        if holds_none
            .iter()
            .any(|variant| self.node_variants.contains(*variant))
        {
            return Some(install::Inside::of_none(range));
        }
        let inside = self
            .switching
            .enter_and_say(&self.env, self.id, range, false)
            .await;
        let here = lock(&self.stores)
            .get(&range)
            .is_some_and(|here| Arc::ptr_eq(here, store));
        here.then_some(inside)
    }

    /// The range's span, from its descriptor as the host holds it.
    fn span_of(&self, range: RangeId) -> Option<std::ops::Range<Bytes>> {
        lock(&self.descriptors)
            .get(&range)
            .map(|descriptor| descriptor.start.clone()..descriptor.end.clone())
    }

    /// Applies a `MetaUpdate` of `descriptors` to the meta range's replica on `store`, as the entry
    /// `index`, which is the next one there, and returns what `MetaApplied` says of it.
    ///
    /// The records are those that this task has kept, where they are of the state before the entry
    /// ([`meta::Kept`]), and are read from the store otherwise. They are kept again once the batch
    /// is durable and not before, so a write that failed leaves none behind.
    // D-282
    async fn apply_meta(
        &self,
        store: &Arc<RaftStore<E>>,
        index: Index,
        descriptors: &[RangeDescriptor],
    ) -> io::Result<Vec<MetaDescriptor>> {
        // D-105: `MetaOverwritesByArrival` read from the range layer's set.
        let variants = self.range_variants;
        let as_arrived = variants.contains(RangeVariant::MetaOverwritesByArrival);
        let kept = lock(&self.meta_records).take();
        let mut records = match kept.and_then(|kept| kept.of(store, index - 1, variants)) {
            Some(records) => records,
            None => {
                let now = store.engine().snapshot();
                meta::records(store.engine(), &now).await?
            }
        };
        let update = meta::update(&records, descriptors, as_arrived);
        store.apply(index, update.batch).await?;
        if !variants.contains(RangeVariant::MetaReadAtEachApply) {
            update.change.settle(&mut records);
            *lock(&self.meta_records) = Some(meta::Kept::new(store, index, records));
        }
        Ok(update.applied)
    }

    /// Q6 changes the descriptor at the final plain configuration's apply.
    /// The caller holds the range against a snapshot switch through the update
    /// of the applied configuration.
    async fn apply_configuration(
        &self,
        range: RangeId,
        index: Index,
        configuration: &Configuration,
        store: &RaftStore<E>,
    ) -> io::Result<bool> {
        let was_joint = lock(&self.applied)
            .get(&range)
            .is_some_and(|applied| applied.config.new_voters.is_some());
        if !was_joint || configuration.new_voters.is_some() {
            store.apply(index, WriteBatch::new()).await?;
            return Ok(false);
        }
        let key = store.prefix().descriptor_key();
        let mut descriptor = match store.engine().get(&key).await? {
            Some(bytes) => RangeDescriptor::decode(bytes)?,
            // `ReseedMakesUserRanges` alone has a replica without one, and then its first.
            // D-225
            None => self.configured.get(&range).cloned().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "membership change without a range descriptor",
                )
            })?,
        };
        descriptor.generation = descriptor.generation.checked_add(1).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "range generation exhausted")
        })?;
        descriptor.voters.clone_from(&configuration.voters);
        let mut writes = WriteBatch::new();
        writes.put(key, descriptor.encode());
        store.apply(index, writes).await?;
        state_descriptor(&self.env, &descriptor, index);
        lock(&self.descriptors).insert(range, descriptor);
        Ok(true)
    }

    /// Whether the entry at `index` was made after the loss that the mark of `store` speaks of. It was where it lies
    /// behind the index that the store keeps with its word ([`RaftStore::told_at`]). The replica's fence is not behind
    /// that index, and a leader puts the fence into the log once it has heard of the loss. So a range that the entry
    /// makes was not there before, and nobody on this node had voted in it, not for a placeholder either.
    // D-316: a right half behind the word starts without a mark.
    fn made_after_the_loss(&self, store: &RaftStore<E>, index: Index) -> bool {
        let variant = NodeVariant::SplitTrustsTheParentsWord;
        let trusts = self.node_variants.contains(variant);
        let behind = |told_at| index > told_at || trusts;
        self.raft.votes_again() && store.told_at().is_some_and(behind)
    }

    /// The split's apply on this replica of `range`, at `index`, cutting at `key` with
    /// `right` the right half's id (SHARD.md §5; D-100). Every replica
    /// re-checks here what the leader checked, against state every replica shares:
    /// the key strictly inside the span of the descriptor in force before `index`,
    /// that descriptor `Live`, and the configuration in force at or below `index`
    /// plain (Q23). A split that fails a check applies as nothing, refused, and the
    /// asker is told why. Otherwise one synced batch holds the applied index, both
    /// halves' descriptors at the next generation and, on a voter of that
    /// configuration, the right half's Raft state at the floor `(index, 1)` with a
    /// fresh incarnation and, where this replica of the parent is quarantined, its
    /// quarantine (Q20, Q26, D-130), unless the split was made after the loss
    /// ([`made_after_the_loss`](Self::made_after_the_loss)); a replica that is not a voter
    /// gets the shrunk descriptor and a range delete of the right span instead, in the
    /// same atomic step (`RaftStore::apply_removing`, D-107). Then
    /// the right half's store is opened beside the parent's, its core restored from
    /// the floor, and both handed to the `raft` task as a range added.
    ///
    /// **A right half that this node holds already is left as it is** (D-214). Both steps
    /// above act on R by the parent's log alone, which is right only where the node holds no R
    /// yet. A node that lost its store can hold one. The parent, a range configuration names,
    /// comes back by its log from the first entry. It holds no descriptor until that log brings
    /// one: this split's, an earlier split's (PROPOSED D-138), or that of a change of its voters
    /// (D-160). An install of the parent's own, from before this split, brings one too, and that
    /// one is in the host's table from its switch on (D-220). Until one of them comes the overlap
    /// rule lets R's leader install R beside the parent (D-128). That R stands at the split or
    /// past it, with votes and a log of its own. Where R has split since, one of the ranges it
    /// split into can come first, and R later or never.
    ///
    /// So the apply first looks for either in the host's table ([`right_half_is_held`]). It names
    /// every initialised replica of the node, one that an install initialises from that install's
    /// switch on (D-220). If one is there, the batch holds the parent's half alone: nothing is
    /// made, nothing is deleted, and no core is handed over. A quarantined replica counts, and so
    /// does one whose store did not open. A placeholder does not. It holds nothing, and R is made
    /// or its span removed as above.
    ///
    /// Where a part of R is here without R, R comes as that part did, by its own leader's
    /// stream. What the parent's replay wrote in the rest of R's span stays until an install of
    /// it replaces it. No replica holds those keys, so none reads them.
    ///
    /// The apply asks **under a hold of R and of its span**, and keeps it until both
    /// descriptors are in the table. An install into a placeholder takes the same hold
    /// (`install_placeholder`). So an install in flight has put its range in the table by then,
    /// and one that begins later finds here what this apply made. `SplitIgnoresHeldRightHalf`
    /// takes no such hold and does not ask.
    ///
    /// Nothing else is owed where R was here, since no node of the rule comes to it (D-225). A node
    /// that lost its store has P by a snapshot. From then on P's descriptor claims R's span on this
    /// node, and that keeps R out until this split applies. That such a parent never leads is no
    /// reason any more: one that was told votes again and can lead (D-316). The node before D-225
    /// brings P back by its log and does come to it. There P's leader is on another node. It answers
    /// the client and tells the meta range of both halves, and R's leader told it of R when it took
    /// office (`took_office`).
    ///
    /// **A right half that this node has left is not made again** (SHARD.md §7, D-211). Where
    /// neither R nor a part of it is here the apply asks R's mark, under the same hold, which a
    /// collection of R keeps to its end. A mark above the split's generation says that the node
    /// held a later R and was told that it is out, so this is a replay on a node that lost its
    /// store. An R made here would stand at the split again, with the configuration of the split,
    /// and vote in it. The node takes the step of a replica that is no voter instead: the parent's
    /// shrunk descriptor, and the range delete of the right span. The mark is asked last because
    /// of that delete: R can have split since, and where the node holds a range that R split into,
    /// the rule above has left its keys alone already. What goes otherwise is what a replay wrote
    /// there: the parent's, or that of a range the parent came of, which gives the span up at a
    /// split that its own log has yet to bring.
    ///
    /// **P is held against its install's switch** by the caller, from before it asked P's
    /// applied index until the apply has ended ([`hold`](Self::hold), D-220): a switch of P in
    /// flight is waited out before the read of P's descriptor here, and a switch that reaches
    /// its own reads while this apply is in flight waits for it (`install::SwitchOrSplit`). So
    /// the apply lands before the switch reads the table and the store, or after the host has
    /// stepped the install's `Switched` and restated P's applied index. It never lands between
    /// the engine's numbering of the switch and the switch, where it wrote its batch over the
    /// switch and narrowed the table after the switch had read it, and the switch removed the
    /// right half's keys (seed 13283 of the sharded sweep, #225). Nor does it land between the
    /// switch and `Switched`, where the job's next entry applied before the restate and again
    /// after it. `SplitAppliesInsideTheSwitch` does not hold P. Under `JobsRunInsideTheSwitch`
    /// the split takes the hold itself, from here until both halves' descriptors are in the
    /// table.
    ///
    /// `None` is the entry left to an install of P that moved the store to or past `index` while
    /// this waited, for the engine on a node that is no voter (D-107) or for the switch
    /// (PROPOSED D-133), and nothing was written here. It happens under those two variants
    /// alone: no install of P runs while the caller holds P.
    // PROPOSED(D-133)
    // D-214: the right half that is here already.
    // D-211: the right half that this node has left.
    // D-220: P is held by the caller, as for every entry.
    async fn split(
        &self,
        range: RangeId,
        index: Index,
        term: Term,
        key: &Bytes,
        right: u64,
        store: &Arc<RaftStore<E>>,
    ) -> io::Result<Option<(ApplyEffect, Outcome)>> {
        // The hold as D-133 built it, under the variant that has no other.
        let inside = if self
            .node_variants
            .contains(NodeVariant::JobsRunInsideTheSwitch)
            && !self
                .node_variants
                .contains(NodeVariant::SplitAppliesInsideTheSwitch)
        {
            let inside = self.switching.enter(&self.env, range).await;
            // P's switch moved the store while this waited: the entry is the install's,
            // as the apply loop skips an entry the store is past (D-083).
            if store.applied() >= index {
                return Ok(None);
            }
            Some(inside)
        } else {
            None
        };
        let prefix = KeyPrefix::group(range.get());
        let held = store
            .engine()
            .get(&prefix.descriptor_key())
            .await?
            .and_then(|bytes| RangeDescriptor::decode(bytes).ok());
        let refuse = |reason: SplitRefusal| (ApplyEffect::Refused, Outcome::Refused(reason));
        // A bootstrap, a split's batch and an install each write a descriptor, and the re-seed
        // makes no user range (D-225), so every replica of the correct node holds one.
        // `ReseedMakesUserRanges` makes user ranges without one, and their first split applies
        // from the one that configuration names (D-138). A replica with neither refuses.
        // D-225
        let held = held.or_else(|| self.configured.get(&range).cloned());
        let Some(parent) = held else {
            store.apply(index, WriteBatch::new()).await?;
            return Ok(Some(refuse(SplitRefusal::NotLive)));
        };
        let cut = user_key(key);
        let config = lock(&self.applied)
            .get(&range)
            .map(|applied| applied.config.clone())
            .unwrap_or_default();
        let refused = if range.is_system() {
            Some(SplitRefusal::SystemRange)
        } else if !(parent.start < cut && cut < parent.end) {
            Some(SplitRefusal::KeyOutsideSpan)
        } else if parent.state != RangeState::Live {
            Some(SplitRefusal::NotLive)
        } else if config.new_voters.is_some() {
            Some(SplitRefusal::ConfigurationChanging)
        } else if right == 0 {
            Some(SplitRefusal::NoRangeId)
        } else {
            None
        };
        if let Some(reason) = refused {
            store.apply(index, WriteBatch::new()).await?;
            return Ok(Some(refuse(reason)));
        }
        let right_id = RangeId(right);
        let right_prefix = KeyPrefix::group(right);
        // Whether R is here already, or a range that R has split into since. It is asked of the
        // host's table under a hold of R and its span, which is taken after P's. An install
        // there that was in flight has put its descriptor in the table by the time the hold is
        // free. No one who has this hold waits for P, so the two make no circle
        // (`install::SwitchOrSplit`). Where an id is taken twice, R can be P itself
        // (`IdBlockResumed`; check 18 sees it), and this task holds P already.
        // D-214
        let looks = !self
            .range_variants
            .contains(RangeVariant::SplitIgnoresHeldRightHalf);
        let right_span = cut.clone()..parent.end.clone();
        let beside = if looks && right_id != range {
            install::SwitchOrSplit::left_first(&parent.start, &right_span.start);
            let making = self
                .switching
                .enter_to_make(&self.env, right_id, right_span.clone());
            Some(making.await)
        } else {
            None
        };
        let right_is_here =
            looks && right_half_is_held(&parent, &right_span, &lock(&self.descriptors));
        let generation = parent.generation + 1;
        // Whether this node has left R at a later generation than the one the split gives it.
        // Asked under the same hold, after the table: a collection that was in flight has
        // raised R's mark by now.
        // D-211
        let right_was_left =
            !right_is_here && self.marks.refuse(right_id, generation, self.range_variants);
        let left = RangeDescriptor {
            range,
            start: parent.start.clone(),
            end: cut.clone(),
            generation,
            voters: parent.voters.clone(),
            state: RangeState::Live,
            // The right half has a new id, which no request from before this split names.
            // D-267
            since: parent.since,
        };
        // R starts at the split key; `SplitLeavesGap` starts it one key past it, the key
        // followed by a zero byte, and leaves the key itself in no range.
        // PROPOSED(D-140): check 19's instrument, the owner's ruling on D-093.
        let right_start = if self.range_variants.contains(RangeVariant::SplitLeavesGap) {
            let mut past = cut.to_vec();
            past.push(0);
            Bytes::from(past)
        } else {
            cut.clone()
        };
        let created = RangeDescriptor {
            range: right_id,
            start: right_start,
            end: parent.end.clone(),
            generation,
            voters: config.voters.clone(),
            state: RangeState::Live,
            since: 0,
        };
        // Only a voter of the parent makes R. `SplitCreatesRightOnNonVoter` makes it on every
        // replica that applies the split.
        // D-228: §10's variant for the rule.
        let is_voter = config.voters.contains(&self.id)
            || self
                .range_variants
                .contains(RangeVariant::SplitCreatesRightOnNonVoter);
        let makes = !right_is_here && !right_was_left && is_voter;
        // R's incarnation, from the node's generator and never from R's stream
        // (Q26); `IncarnationPerRangeStream` draws it from the stream.
        // PROPOSED(D-108): the instrument read from the range layer's set.
        let incarnation = self.range_variants.new_incarnation(&self.env, right);
        // A quarantined replica of P has lost its engine (D-035), and this apply cannot
        // tell a first apply of the split from a replay of one the lost engine held, which
        // would make R a second time with its votes gone. R takes the quarantine. It can tell
        // them apart where the parent has the word that it votes again (D-316).
        // D-130: the owner's ruling of 2026-11-09 on #175.
        let quarantined = store.quarantined()
            && !self.made_after_the_loss(store, index)
            && !self
                .node_variants
                .contains(NodeVariant::SplitLeavesQuarantineBehind);
        // The split is open here until this node knows that R has committed an entry of its own.
        // It knows that already where it has left R, and where it holds R past the split's entry
        // or a range that R has split into since. An R whose store did not open after its install
        // says nothing: what was installed can be the state at the split's own entry.
        // D-262
        let applied = lock(&self.stores)
            .get(&right_id)
            .map(|right| right.applied());
        let past = right_is_here
            && applied.map_or_else(
                || !lock(&self.descriptors).contains_key(&right_id),
                |applied| applied > index,
            );
        let is_open = !right_was_left && !past;
        let names = !self
            .range_variants
            .contains(RangeVariant::OpenSplitsUnnamed);
        let open = (names && is_open).then(|| {
            let split = OpenSplit {
                right: right_id,
                index,
                term,
            };
            self.switching.open.with(range, split)
        });
        let mut batch = WriteBatch::new();
        batch.put(prefix.descriptor_key(), left.encode());
        if let Some(open) = &open {
            open_splits::record_into(&prefix, open, &mut batch);
        }
        if right_is_here {
            // P's half alone. The state and the keys of what is here are its own (D-214).
            store.apply(index, batch).await?;
        } else if makes {
            batch.put(right_prefix.descriptor_key(), created.encode());
            // R's own term is 1. Where this node's placeholder of R has promised more, R goes on
            // from that: no vote is on its way while the hold of R is this apply's.
            // D-251
            let hard = (1, None);
            let hard = self
                .switching
                .hard_state(right_id, hard, self.range_variants);
            split_state_into(
                &right_prefix,
                &config,
                index,
                hard,
                incarnation,
                quarantined,
                &mut batch,
            );
            if self
                .range_variants
                .contains(RangeVariant::SplitNotAtomicWithDescriptor)
            {
                // The applied index first, and all that the split writes after it: a crash
                // between the two leaves P past the split with its old span, and no R.
                // D-181
                store.apply(index, WriteBatch::new()).await?;
                store.engine().write(batch, true).await?;
            } else {
                store.apply(index, batch).await?;
            }
        } else {
            // Not a voter of the parent's configuration at the split, or a node that has left
            // a later R (D-211): no right half here, and the right span's keys go, so this
            // node holds no R outside R's configuration (SHARD.md §5, Q23) — **in the batch's
            // own step**: the batch rides as the repair of the range delete, one manifest
            // switch for both, where it was a second engine call after the synced batch and a
            // crash between the two left R's keys on a node whose P no longer covers them and
            // which holds no R, which nothing collects (issue #139). The engine runs one
            // install at a time, so another install on this node is waited out, and an entry
            // P's own install moves the store past is left to it
            // (`apply_removing_unless_installed`).
            // D-107
            if !apply_removing_unless_installed(&self.env, store, index, &batch, right_span).await?
            {
                return Ok(None);
            }
        }
        if let Some(open) = open {
            self.switching.open.set(range, open);
        }
        self.env.trace(TraceEvent::RangeSplit {
            range: range.get(),
            right,
            key: cut.clone(),
            index,
        });
        self.env.trace(TraceEvent::RangeDescriptor {
            range: range.get(),
            index,
            applied: index,
            start: left.start.clone(),
            end: left.end.clone(),
            generation: left.generation,
            voters: left.voters.iter().map(|voter| voter.0).collect(),
            state: left.state.clone(),
        });
        // The `snapshot` task's span of P follows P's descriptor, on every replica
        // that applies the split, voter or not: a take of P from here covers
        // `[start, key)` and no key of R's, and an install of P here replaces
        // `[start, key)` and no key of R's. With the span configuration named, a take
        // of P after the split carried R's keys as the taker's R held them and an
        // install of it wrote them over the receiver's R (seed 3 of the node sweep
        // under `MetaOverwritesByArrival`, a stale read of `k7` through R; SHARD.md
        // §5, Q27; D-100).
        self.snaps.push(SnapJob::Host {
            range,
            spans: vec![
                KeyPrefix::group(range.get()).span(),
                left.start.clone()..left.end.clone(),
            ],
        });
        if makes {
            self.env.trace(TraceEvent::RangeCreated {
                range: right,
                cause: RangeCause::Split,
                parent: Some(range.get()),
                start: created.start.clone(),
                end: created.end.clone(),
                generation: created.generation,
                voters: created.voters.iter().map(|voter| voter.0).collect(),
                floor_index: index,
                floor_term: 1,
                incarnation,
            });
        }
        // Both halves' descriptors reach the host's table in one acquisition of it, the
        // helper's, which is the only place a split's apply writes to the table. The
        // `snapshot` task's overlap rule reads the table in one acquisition too, when it
        // decides whether a placeholder's install of R may go in, so it sees P's
        // descriptor before the split or both of them after it. Put in two, a task run
        // between them on another worker of a multi-threaded runtime found P already off
        // R's span and R not yet there, and let the placeholder's install create R while
        // this apply created it too (issue #183). The trace is unchanged: R's creation
        // is traced before its descriptor is in place, as before, and nothing here
        // awaits, so a simulated schedule is the same.
        // D-114
        put_split_descriptors(&self.descriptors, left, makes.then_some(created));
        if makes {
            // D-251
            self.switching.kept(right_id);
        }
        // The store and the table are the split's: an install into a placeholder in R's span
        // reads them now (D-214). So does a switch of P where the hold of P is this apply's own
        // (PROPOSED D-133).
        drop(inside);
        drop(beside);
        if !makes {
            return Ok(Some((ApplyEffect::Took, Outcome::Done)));
        }
        // The right half's store beside the parent's, its core from the floor, and
        // the node's tables for it; the `raft` task puts the core in place.
        let (right_store, recovered) = store.open_sibling(right_prefix).await?;
        let right_store = Arc::new(right_store);
        // The quarantine R took from P, stated as a placeholder's install states the one
        // it wrote (`created_by_install`), so that the checks that read a replica's
        // quarantine from the trace read this one too.
        // D-130
        if recovered.quarantined {
            self.env.trace(TraceEvent::RaftReseeded {
                server: self.id.0,
                range: right,
            });
            self.env.trace(TraceEvent::RaftRecovered {
                server: self.id.0,
                range: right,
                term: right_store.term(),
                applied: index,
                last_index: index,
                incarnation: right_store.incarnation(),
                state: RecoveredAs::Quarantined,
            });
        }
        // R begins in the term of the promise that it took over, which its creation does not say.
        // D-251
        if right_store.term() > 1 {
            self.env.trace(TraceEvent::RaftTerm {
                server: self.id.0,
                range: right,
                term: right_store.term(),
                role: "follower",
                received: None,
            });
        }
        lock(&self.stores).insert(right_id, right_store.clone());
        lock(&self.replicas).insert(right_id, Arc::new(Mutex::new(Replica::new())));
        lock(&self.applied).insert(
            right_id,
            Applied {
                index,
                term: 1,
                config: config.clone(),
            },
        );
        let seed = if self
            .node_variants
            .contains(NodeVariant::OneSeedForEveryCore)
        {
            self.env.rng().next_u64()
        } else {
            self.env.range_rng(right).next_u64()
        };
        let mut core = Raft::restore_compacted(
            self.id,
            config.clone(),
            RaftConfig {
                range: right,
                ..self.raft.clone()
            },
            seed,
            right_store.term(),
            right_store.vote(),
            index,
            1,
            Some(config),
            recovered.log,
            recovered.quarantined,
        )
        // It has never run before, so it has promised no leader anything, although it starts
        // in term 1. Without this no replica of the right half would vote for one minimum
        // election timeout, and its first leader would wait for that (Q21).
        // D-215
        .promised_nothing();
        core.step(Input::Applied(index));
        self.local.push(Local::RangeAdded {
            range: right_id,
            parent: range,
            core: Box::new(core),
        });
        Ok(Some((ApplyEffect::Took, Outcome::Done)))
    }

    /// A take of `range` at its applied index, or — with `checkpoint` false — a
    /// follower's compaction record with no checkpoint under it (D-065, D-078).
    ///
    /// The order is RAFT.md §1's: the record first, synced, then the checkpoint. A
    /// crash between them leaves a record naming a version that was never completed,
    /// which only ever fails a stream and never the store — the leader that finds no
    /// complete version asks for a fresh take.
    ///
    /// The checkpoint is of the **range's own key intervals**, not of the engine
    /// directory: one engine holds every range on the node, and a take that copied all
    /// of it would stream three other ranges' state to a follower of this one
    /// ([`NodeVariant::TakeCheckpointsTheWholeNode`]).
    ///
    /// **The range is held against its install** from before the applied index is read until
    /// the record and the checkpoint are written ([`hold`](Self::hold), D-220). One that lands
    /// inside the switch writes a record below the snapshot over the one that the install wrote.
    /// The log starts past the snapshot, so a node that crashes then cannot open the range's
    /// store. After a wait the record is at the index of the install, and the core that the
    /// switch built takes the answer as its own.
    // PROPOSED(D-083): a take checkpoints the range's spans, not the node's store.
    // D-220
    async fn take(&self, range: RangeId, store: &Arc<RaftStore<E>>, checkpoint: bool) {
        let Some(_inside) = self.hold(range, store).await else {
            return;
        };
        // D-047: the take is decided when the task takes the job; the record, the
        // checkpoint and the answer follow.
        let took = self.env.decision();
        let Some(state) = lock(&self.applied).get(&range).cloned() else {
            return self.take_failed(range);
        };
        if state.index == 0 {
            return self.take_failed(range);
        }
        let take = match store.snapshot_record().await {
            Ok(record) => record.map_or(0, |record| record.take) + u64::from(checkpoint),
            Err(_) => return self.take_failed(range),
        };
        let dir = snapshot::version_dir(
            &self.engine_dir,
            range,
            state.index,
            take,
            self.node_variants,
            self.cores,
        );
        let record = SnapshotRecord {
            last_index: state.index,
            last_term: state.term,
            config: state.config.clone(),
            dir: if checkpoint {
                dir.display().to_string()
            } else {
                String::new()
            },
            taken: checkpoint,
            take,
        };
        if store.record_snapshot(&record).await.is_err() {
            return self.take_failed(range);
        }
        if checkpoint {
            let Some(spans) = self.checkpoint_spans(range) else {
                return self.take_failed(range);
            };
            // The version directory is emptied before the checkpoint is written into
            // it, exactly as the one-group take does (`snapshot::take_numbered`,
            // snapshot.rs:671-677). `Engine::checkpoint_spans` refuses a directory
            // that is not empty (`AlreadyExists`), so without this a take into a
            // directory that already holds files **fails** instead of rewriting it.
            //
            // For the correct node this is a no-op: every take goes to
            // `snap-r<range>-<index>-<take + 1>`, a name no take has used. It is what
            // Phase 2's `SharedSnapshotDir` needs, and until PROPOSED D-086's review
            // it was missing: under that variant the name has no take counter, so the
            // re-take found its own directory full, `take_failed` answered the core,
            // and no `RaftSnapshot { taken: true }` was traced. The variant then could
            // not express D-043's bug at all — a directory rewritten under the stream
            // reading it — and every fold that reads the symptom was structurally
            // zero. The rates this slice first measured for it were measurements of
            // that defect and not of the node.
            // PROPOSED(D-086): a take empties its version directory, as Phase 2's does.
            self.clear_version(&dir).await;
            let borrowed: Vec<std::ops::Range<&[u8]>> = spans
                .iter()
                .map(|span| &span.start[..]..&span.end[..])
                .collect();
            let taken = if self
                .node_variants
                .contains(NodeVariant::TakeCheckpointsTheWholeNode)
            {
                // The variant: the whole engine directory, as the one-group take does
                // (`Engine::checkpoint`, snapshot.rs:688). On a node that is every
                // range's state, streamed to a follower of one of them.
                store.engine().checkpoint(&dir).await.map(|_| ())
            } else {
                store
                    .engine()
                    .checkpoint_spans(&borrowed, &dir)
                    .await
                    .map(|_| ())
            };
            if taken.is_err() {
                return self.take_failed(range);
            }
            // The checkpoint's own format record, after the engine's checkpoint, as
            // `snapshot::take_numbered` writes it for the one-group server (D-060,
            // snapshot.rs:693). A checkpoint is complete only with both its `CURRENT`
            // and this, and completeness is what a stream opens on: without it
            // `snapshot::checkpoint_complete` calls every checkpoint this node takes
            // incomplete, and the stream that looks for a complete version of the index
            // its core asked for finds none, ever.
            // A crash between the engine's checkpoint and this record leaves a version
            // that reads incomplete, which costs a retake and never streams a
            // half-written checkpoint — which is the property the record is for.
            // PROPOSED(D-083): the node's take writes the checkpoint's format record,
            // as a server's does.
            // PROPOSED(D-086): a node's checkpoint carries D-060's format record.
            if ananke_raft::format::write_checkpoint_record(&self.env, &dir)
                .await
                .is_err()
            {
                return self.take_failed(range);
            }
            self.env.trace_decided(
                took,
                TraceEvent::RaftSnapshot {
                    server: self.id.0,
                    range: range.get(),
                    last_index: state.index,
                    last_term: state.term,
                    taken: true,
                },
            );
            // What the replica holds now that its take has ended, read from the engine and
            // not from the checkpoint, so a check can pair it with the install it feeds and
            // say that what landed is what the replica held. A take that dropped the range's
            // user keys, or carried the leader's log along with them, traces the same
            // `RaftSnapshot` as a correct one (D-083).
            // PROPOSED(D-083): what a take took is read back and traced.
            self.state_of(range, state.index, state.term, store).await;
            // The versions nothing reads any more can go, and only this range's
            // (D-043, D-075). They are what is older than this one: the core is told of it
            // below, and its streams open there (D-217).
            self.snaps.push(SnapJob::Taken {
                range,
                version: (state.index, take),
            });
        }
        // No `RaftSnapshot` for a record: that event says a snapshot was taken or
        // installed, and a compaction point is neither. Tracing it moved the one-group
        // sweep's count of installs by a factor of four, which is how it was found
        // (node.rs, `Job::Record`).
        // The core has to know the two apart, for a leader streams from a copy alone (D-301).
        let (index, term) = (state.index, state.term);
        self.local.push(Local::Snapshot(if checkpoint {
            SnapAnswer::Taken { range, index, term }
        } else {
            SnapAnswer::Recorded { range, index, term }
        }));
    }

    /// Empties a version directory before a take writes into it, as
    /// `snapshot::take_numbered` does for the one-group server (snapshot.rs:671-677).
    ///
    /// A missing directory is nothing to empty and is not an error: the common case is
    /// a fresh numbered name that has never existed.
    // PROPOSED(D-086): a take empties its version directory, as Phase 2's does.
    async fn clear_version(&self, dir: &std::path::Path) {
        let fs = self.env.fs();
        let Ok(names) = fs.read_dir(dir).await else {
            return;
        };
        for name in names {
            let _ = fs.remove_file(&dir.join(name)).await;
        }
        let _ = fs.sync_dir(dir).await;
    }

    /// Reads a range's replica back out of the engine and traces what it holds, as the
    /// `snapshot` task does after an install: the two are paired by
    /// `(range, last_index, last_term)`.
    // PROPOSED(D-083): what a take took is read back and traced.
    async fn state_of(
        &self,
        range: RangeId,
        last_index: Index,
        last_term: Term,
        store: &Arc<RaftStore<E>>,
    ) {
        let Some(user_span) = self.span_of(range) else {
            return;
        };
        let version = store.engine().snapshot();
        let Ok(user) = store
            .engine()
            .scan(&user_span.start[..]..&user_span.end[..], &version)
            .await
        else {
            return;
        };
        let log_span = store.prefix().purpose_span(PURPOSE_LOG);
        let log = store
            .engine()
            .scan(&log_span.start[..]..&log_span.end[..], &version)
            .await
            .unwrap_or_default();
        drop(version);
        let digest = user.iter().fold(0u64, |acc, (key, value)| {
            acc.wrapping_add(install::fnv(key).rotate_left(1) ^ install::fnv(value))
        });
        self.env.trace(TraceEvent::RaftSnapshotState {
            server: self.id.0,
            range: range.get(),
            last_index,
            last_term,
            applied: store.applied(),
            user_keys: user.len() as u64,
            user_digest: digest,
            log_keys: log.len() as u64,
        });
    }

    /// A take that could not be made: the core is told, and the next need takes a
    /// fresh version rather than opening one that was never written.
    fn take_failed(&self, range: RangeId) {
        self.local.push(Local::Snapshot(SnapAnswer::Failed {
            range,
            to: self.id,
            retake: true,
        }));
    }

    /// The key intervals a take of `range` copies: its Raft state **except its log**,
    /// and its user keys.
    ///
    /// The log is left out on purpose, and it is the one place this departs from the
    /// one-group take. A snapshot's content is the state machine at an index and the
    /// metadata that describes it; the leader's *log* is neither. The one-group
    /// install streams it and then tombstones every key of it the receiver's kept tail
    /// does not replace (`Assembler::finish`), which makes the receiver responsible for
    /// enumerating what the sender sent. Not sending it reaches the same store — the
    /// install's spans still cover the whole Raft interval, so the switch removes the
    /// receiver's own log, and the repair's tail is what goes back — with fewer bytes
    /// on the wire and one less thing for the two ends to disagree about (D-083).
    // PROPOSED(D-083): the stream carries no log key, so the repair tombstones none.
    fn checkpoint_spans(&self, range: RangeId) -> Option<Vec<std::ops::Range<Bytes>>> {
        let span = self.span_of(range)?;
        let prefix = KeyPrefix::group(range.get());
        if self
            .node_variants
            .contains(NodeVariant::TakeStreamsTheLogToo)
        {
            // The variant: the whole Raft interval, the log purpose included, as the
            // one-group take does. The install then puts the *leader's* log keys into
            // the receiver's store, and the node's repair tombstones none of them
            // because it is built on the promise that none were sent (D-083).
            return Some(vec![prefix.span(), span]);
        }
        if self
            .node_variants
            .contains(NodeVariant::TakeSkipsTheUserKeys)
        {
            // The variant: the range's Raft state alone. The install's spans still
            // cover the user interval, so the switch removes the receiver's user keys
            // and puts nothing back — the state machine, gone silently.
            return Some(vec![
                prefix.purpose_span(PURPOSE_META),
                prefix.key(PURPOSE_CONFIG, &[])..prefix.span().end,
            ]);
        }
        Some(vec![
            prefix.purpose_span(PURPOSE_META),
            prefix.key(PURPOSE_CONFIG, &[])..prefix.span().end,
            span,
        ])
    }
}

impl<E: Environment> ServerApplier<E> {
    /// An apply has failed at `error`, so the node stops: the `raft` task hears of it and its loop
    /// ends. The next start applies again from the index that the range's store has. A gap in the
    /// order of the entries is no error of the disk but a fault of this program, and no later
    /// entry of the range can be applied behind it either.
    // D-294: an error of the flusher or of an apply ends the server.
    fn fails(&self, error: io::Error) {
        if self.node_variants.contains(NodeVariant::ApplyFailsAlone) {
            self.env.trace(TraceEvent::RaftServerFailed {
                server: self.id.0,
                reason: error.to_string(),
            });
        } else {
            self.local.push(Local::Failed(error));
        }
    }
}

impl<E: Environment> Applier for ServerApplier<E> {
    fn run(&self, job: ApplyJob) -> Boxed<'_, ()> {
        Box::pin(async move {
            let ApplyJob { range, work } = job;
            let mut owed = match &work {
                ApplyWork::Merge {
                    right, held: true, ..
                } => Some(parked::Owed::new(&self.local, *right)),
                _ => None,
            };
            let merges = matches!(&work, ApplyWork::Merge { .. });
            let store = lock(&self.stores).get(&range).cloned();
            let (store, entries) = match (store, work) {
                (_, ApplyWork::Collect(order)) => {
                    self.snaps.push(SnapJob::Collect(*order));
                    return;
                }
                // D-260: a merge gets the core of R from the `raft` task.
                (_, ApplyWork::AsksForRight { right, at }) => {
                    let left = range;
                    self.local.push(Local::MergeAsks { right, left, at });
                    return;
                }
                (_, ApplyWork::HeldForInstall { range: by, from }) => {
                    self.snaps.push(SnapJob::CoreOf {
                        right: range,
                        range: by,
                        from,
                        held: true,
                    });
                    return;
                }
                (None, _) => return,
                // D-267
                (_, ApplyWork::PastTheMerge) => return self.goes_on(range),
                (Some(store), ApplyWork::Entries(_) | ApplyWork::Merge { .. })
                    if self.stands_at_a_merge(range, &store) =>
                {
                    return;
                }
                (Some(store), ApplyWork::Entries(entries)) => (store, entries),
                (Some(store), ApplyWork::Merge { entry, .. }) => (store, vec![entry]),
                // A take and a follower's compaction record run **here**, between two
                // applies, which is what makes the record exact and what makes D-036's
                // consequence hold: one range's take stalls every range's applies on
                // the node, because there is one `apply` task and it takes one job at
                // a time (Q14). Each range that waits then has a turn before the next take
                // (`node::apply`, D-278).
                // PROPOSED(D-083): the take and the record are the `apply` task's.
                (Some(store), ApplyWork::Take) => return self.take(range, &store, true).await,
                (Some(store), ApplyWork::Record) => return self.take(range, &store, false).await,
            };
            for entry in entries {
                // D-334: an entry waits for room as the append that brought it did, or the engine would take each value
                // a second time without a bound. Not inside the hold below: an install of the range waits for that
                // one, and makes the room itself. A merge does not ask, since a core stands still for it.
                let _let_on = match merges {
                    true => None,
                    false => {
                        store.engine().room().await;
                        Some(store.engine().let_on(bytes_of(&entry)))
                    }
                };
                // Held to the end of this pass, so an install of the range switches before
                // the entry or after it, and the question below has one answer until the
                // entry is applied (D-220). An entry that passed it and reached the store after
                // an install had moved it was refused ("applying N after N") and failed the
                // range (D-126 section 7, #225).
                let Some(_inside) = self.hold(range, &store).await else {
                    return;
                };
                // The store's own applied index wins when it is ahead: a live install
                // moved it inside a manifest switch, without an apply (D-083).
                let applied = lock(&self.applied)
                    .get(&range)
                    .map_or(0, |state| state.index)
                    .max(store.applied());
                if entry.index <= applied {
                    continue;
                }
                if entry.index != applied + 1 {
                    // The entry that failed has said why, and that is the reason. The merge behind
                    // it would only say that an entry is missing. The replica stands still at the
                    // one that failed: an install that ends between the two has that one, and its
                    // core names the merge again.
                    // D-267, D-276
                    if merges && self.failed_before(range, &store) {
                        self.stands_still_at(range, applied + 1, &store);
                        return;
                    }
                    return self.fails(io::Error::other(format!(
                        "range {}: apply of {} after {applied}",
                        range.get(),
                        entry.index
                    )));
                }
                self.begins(range, entry.index, &store);
                // D-047: the apply is decided when the task takes the entry; it is
                // traced once its batch, with the applied index, is durable.
                let took = self.env.decision();
                let command = match &entry.payload {
                    Payload::Command(bytes) => Command::decode(bytes.clone()).ok(),
                    Payload::Noop | Payload::Config(_) => None,
                };
                // §3, at apply: a keyed command outside the span of the descriptor in
                // force before its index — the store's, which the last structural apply
                // below it wrote — or on a subsumed range, applies as nothing: the
                // batch advances the applied index and writes no user key, and every
                // replica refuses it alike (check 4 compares the effect). This is what
                // makes a split take effect for proposals in flight and a
                // `RangeMismatch` at apply definite. `ApplyIgnoresSpan` applies it
                // whatever its key (§10). Every replica holds its descriptor
                // (`initial_state`, a split's batch, an install); one without is
                // checked against nothing, and check 9 then sees what it applied.
                // D-097: the apply check.
                // D-105: `ApplyIgnoresSpan` read from the range layer's set.
                let refused: Option<RangeDescriptor> = match command.as_ref().and_then(Command::key)
                {
                    Some(key) if !self.range_variants.contains(RangeVariant::ApplyIgnoresSpan) => {
                        let held = match store
                            .engine()
                            .get(&KeyPrefix::group(range.get()).descriptor_key())
                            .await
                        {
                            Ok(held) => held,
                            Err(error) => {
                                return self.fails(error);
                            }
                        };
                        let encoded = user_key(key);
                        // D-267: and a write from before the range's last merge. Its leader may
                        // have proposed it before it had applied that merge.
                        let fenced = |own: &RangeDescriptor| {
                            !self
                                .range_variants
                                .contains(RangeVariant::MergeWithoutTheFence)
                                && command.as_ref().is_some_and(|command| {
                                    once::is_fenced(own, command.bare(), command.generation())
                                })
                        };
                        held.and_then(|bytes| RangeDescriptor::decode(bytes).ok())
                            .filter(|own| {
                                !own.contains(&encoded)
                                    || merge::is_closed(own, self.range_variants)
                                    || fenced(own)
                            })
                    }
                    _ => None,
                };
                let applied_command = if refused.is_some() {
                    None
                } else {
                    command.as_ref().map(Command::bare)
                };
                // The meta range's state machine (SHARD.md §1; D-098): a
                // `MetaUpdate` applied by an entry of range 1 merges its descriptors
                // into the records as a maximum by generation and writes the
                // difference with the entry's index; `MetaApplied` is traced with what
                // each descriptor won, and the effect is `took` when anything was and
                // `none` when the update changed nothing, as a resend does. An update
                // in any other range's log applies as nothing, refused: it is the meta
                // range's alone, and receipt refuses it before it is proposed.
                let mut meta_effect: Option<ApplyEffect> = None;
                let meta_update: Option<Vec<RangeDescriptor>> = match applied_command {
                    Some(Command::MetaUpdate { descriptors }) => Some(
                        descriptors
                            .iter()
                            .filter_map(|bytes| RangeDescriptor::decode(bytes.clone()).ok())
                            .collect(),
                    ),
                    _ => None,
                };
                // A refill of a node's block of range ids (SHARD.md §5, Q17;
                // D-099): applied by an entry of range 0, it grants the block at the
                // counter to the asking node's run, writes its lease record and the
                // counter with the entry's index, traces `RangeIdsLeased`, and answers
                // the asker the record. In any other range's log a refill applies as
                // nothing, refused: range 0 alone grants ids, and receipt refuses it
                // before it is proposed.
                let refill: Option<(u64, u64)> = match applied_command {
                    Some(Command::Refill { node, run }) => Some((*node, *run)),
                    _ => None,
                };
                // A split (SHARD.md §5; D-100): re-checked and applied by
                // `split`, which writes both halves and hands the right half's core to
                // the `raft` task; refused, it applies as nothing and the asker is
                // told why.
                let split: Option<(Bytes, u64)> = match applied_command {
                    Some(Command::Split { key, right }) => Some((key.clone(), *right)),
                    _ => None,
                };
                // An entry of a merge (SHARD.md §6), for `change_state`.
                // D-259
                let state_entry = applied_command.and_then(merge::state_entry);
                let registration = applied_command.and_then(registry::Registration::of);
                let config = match &entry.payload {
                    Payload::Config(config) if !range.is_system() => Some(config),
                    _ => None,
                };
                // The holds of a change of voters and of a registration as they stood before
                // the one above, under the variant that has not got it.
                let late = self
                    .node_variants
                    .contains(NodeVariant::JobsRunInsideTheSwitch);
                let _configuration_hold = if late && config.is_some() {
                    let hold = self.switching.enter(&self.env, range).await;
                    if store.applied() >= entry.index {
                        continue;
                    }
                    Some(hold)
                } else {
                    None
                };
                let mut descriptor_changed = false;
                let outcome = if let Some(config) = config {
                    match self
                        .apply_configuration(range, entry.index, config, &store)
                        .await
                    {
                        Ok(changed) => {
                            descriptor_changed = changed;
                            Outcome::Done
                        }
                        Err(error) => {
                            return self.fails(error);
                        }
                    }
                } else if let Some(asked) = registration {
                    // The record is read from the state before this entry. A root
                    // snapshot switch and this read/write must see one another in order.
                    let _hold = if late {
                        Some(self.switching.enter(&self.env, range).await)
                    } else {
                        None
                    };
                    if store.applied() >= entry.index {
                        continue;
                    }
                    let result = if range == ROOT_RANGE {
                        registry::apply(&store, entry.index, &asked, self.sock.rules()).await
                    } else {
                        store
                            .apply(entry.index, WriteBatch::new())
                            .await
                            .map(|()| (ApplyEffect::Refused, None))
                    };
                    match result {
                        Ok((effect, value)) => {
                            meta_effect = Some(effect);
                            if effect == ApplyEffect::Took {
                                let node = asked.node.0;
                                let event = if asked.draining {
                                    TraceEvent::NodeRemoved { node }
                                } else {
                                    TraceEvent::NodeAdded { node }
                                };
                                self.env.trace(event);
                            }
                            Outcome::Value(value)
                        }
                        Err(error) => {
                            return self.fails(error);
                        }
                    }
                } else if let Some((key, right)) = split {
                    let (index, term) = (entry.index, entry.term);
                    match self.split(range, index, term, &key, right, &store).await {
                        Ok(Some((effect, outcome))) => {
                            meta_effect = Some(effect);
                            outcome
                        }
                        // The entry is P's own install's, which moved the store past it
                        // while a non-voter's removal waited for the engine, or while the
                        // apply waited out P's switch: skipped, as one the store is past at
                        // the head of the loop (PROPOSED D-107, D-133). Under the two variants
                        // that do not hold P from there (D-220).
                        Ok(None) => continue,
                        Err(error) => {
                            return self.fails(error);
                        }
                    }
                } else if let Some(entry_of_merge) = &state_entry {
                    match self
                        .change_state(range, entry.index, entry_of_merge, &store, owed.is_some())
                        .await
                    {
                        Ok(Some((effect, outcome))) => {
                            // The word for R's core is the `snapshot` task's, once it has let go
                            // of what it alone keeps of R.
                            // D-267
                            let left = |right: &RangeId| !lock(&self.stores).contains_key(right);
                            if let Some(owed) = owed.take_if(|owed| left(&owed.right())) {
                                self.snaps.push(SnapJob::TakenIn(owed.taken_in()));
                                // L's leader tells the meta range, as after a change of the voters.
                                descriptor_changed = true;
                            }
                            meta_effect = Some(effect);
                            outcome
                        }
                        // This node cannot take R in. L stands still here until a snapshot has the
                        // entry, and what comes behind it does not apply.
                        // D-267
                        Ok(None) => {
                            self.stalls_at(range, entry.index, &store);
                            return;
                        }
                        // Where a core is held for the entry, the `raft` task waits for the word
                        // that ends the hold, and the error goes with it.
                        // D-260
                        Err(error) => {
                            if matches!(entry_of_merge, crate::merge::Entry::Merge(_)) {
                                self.stands_still_at(range, entry.index, &store);
                            }
                            if let Some(owed) = owed.take() {
                                owed.failed(error);
                                return;
                            }
                            return self.fails(error);
                        }
                    }
                } else if let Some((node, run)) = refill {
                    let result = if range == ROOT_RANGE {
                        match ids::grant(store.engine(), ServerId(node), run, self.id_block).await {
                            Ok((batch, record)) => {
                                store.apply(entry.index, batch).await.map(|()| {
                                    self.env.trace(TraceEvent::RangeIdsLeased {
                                        node,
                                        run,
                                        first: record.first,
                                        last: record.last,
                                        index: entry.index,
                                    });
                                    (ApplyEffect::Took, Outcome::Value(Some(record.encode())))
                                })
                            }
                            Err(error) => Err(error),
                        }
                    } else {
                        apply_command(&store, entry.index, None)
                            .await
                            .map(|_| (ApplyEffect::Refused, Outcome::Done))
                    };
                    match result {
                        Ok((effect, outcome)) => {
                            meta_effect = Some(effect);
                            outcome
                        }
                        Err(error) => {
                            return self.fails(error);
                        }
                    }
                } else if let Some(descriptors) = &meta_update {
                    let result = if range == META_RANGE {
                        let applied = self.apply_meta(&store, entry.index, descriptors).await;
                        applied.map(|descriptors| {
                            let took_effect = descriptors.iter().any(|d| !d.won.is_empty());
                            self.env.trace(TraceEvent::MetaApplied {
                                index: entry.index,
                                descriptors,
                            });
                            if took_effect {
                                ApplyEffect::Took
                            } else {
                                ApplyEffect::None
                            }
                        })
                    } else {
                        apply_command(&store, entry.index, None)
                            .await
                            .map(|_| ApplyEffect::Refused)
                    };
                    match result {
                        Ok(effect) => {
                            meta_effect = Some(effect);
                            Outcome::Done
                        }
                        Err(error) => {
                            return self.fails(error);
                        }
                    }
                } else {
                    match apply_command(&store, entry.index, applied_command).await {
                        Ok(outcome) => outcome,
                        Err(error) => {
                            return self.fails(error);
                        }
                    }
                };
                {
                    let mut applied = lock(&self.applied);
                    let state = applied.entry(range).or_insert_with(|| Applied {
                        index: 0,
                        term: 0,
                        config: Configuration::of(&[]),
                    });
                    state.index = entry.index;
                    state.term = entry.term;
                    if let Payload::Config(config) = &entry.payload {
                        state.config = config.clone();
                    }
                }
                // Every other entry of the meta range leaves its records as they are.
                // D-282
                if range == META_RANGE
                    && let Some(kept) = lock(&self.meta_records).as_mut()
                {
                    kept.passes(entry.index);
                }
                // PROPOSED(D-069): `key` and `effect` (SHARD.md §8).
                // D-097: `out_of_span` for a keyed command the apply check
                // refused.
                // D-259: `frozen` where the range is.
                let (key, effect) = match (command.as_ref().and_then(Command::key), &refused) {
                    // D-267: `fenced` where it holds the key and serves it.
                    (Some(key), Some(own))
                        if own.contains(&user_key(key)) && !own.state.is_subsumed() =>
                    {
                        (Some(key.clone()), ApplyEffect::Fenced)
                    }
                    (Some(key), Some(own)) => (Some(key.clone()), merge::refused_as(own)),
                    (Some(key), None) => (Some(key.clone()), ApplyEffect::Applied),
                    (None, _) => (None, meta_effect.unwrap_or(ApplyEffect::None)),
                };
                self.env.trace_decided(
                    took,
                    TraceEvent::RaftApply {
                        server: self.id.0,
                        range: range.get(),
                        index: entry.index,
                        entry_term: entry.term,
                        hash: entry.payload.hash(),
                        key: key.clone(),
                        effect,
                    },
                );
                let waiting = lock(&self.replicas)
                    .get(&range)
                    .cloned()
                    .and_then(|replica| lock(&replica).pending.remove(&entry.index));
                if let Some(waiting) = waiting
                    && waiting.term == entry.term
                {
                    // A write refused at apply is answered `RangeMismatch`, with the
                    // refusing replica's descriptor and every other this node holds
                    // that serves the key. If that refusal is final the leader keeps its
                    // record of the request (`Replica::proposed`), so a late copy of it is
                    // still deduplicated (SHARD.md §3, Q10; D-026). If not, the client asks
                    // again under the same number.
                    // D-097
                    // D-267: the refusal that is not final.
                    let reply = match (&refused, key.as_ref()) {
                        (Some(own), Some(key)) => {
                            let key = user_key(key);
                            let descriptors =
                                descriptors_for(&lock(&self.descriptors), Some(own), &key);
                            if !once::is_final(&descriptors, range, waiting.generation, &key) {
                                self.entry_leaves_record(range, (entry.index, entry.term));
                            }
                            self.env.trace(TraceEvent::RangeMismatchSent {
                                range: range.get(),
                                client: waiting.client,
                                seq: waiting.seq,
                                at: MismatchAt::Apply,
                                descriptors: descriptors
                                    .iter()
                                    .map(|descriptor| {
                                        (descriptor.range.get(), descriptor.generation)
                                    })
                                    .collect(),
                            });
                            Reply::RangeMismatch {
                                descriptors: descriptors
                                    .iter()
                                    .map(RangeDescriptor::encode)
                                    .collect(),
                            }
                        }
                        _ => Reply::Outcome(outcome),
                    };
                    let response = RangedResponse {
                        range,
                        response: Response {
                            client: waiting.client,
                            seq: waiting.seq,
                            reply,
                        },
                    };
                    let _ = self.sock.send(waiting.from, response.encode()).await;
                }
                self.local.push(if descriptor_changed {
                    Local::ConfigurationApplied {
                        range,
                        index: entry.index,
                    }
                } else {
                    Local::Applied {
                        range,
                        index: entry.index,
                    }
                });
                // An entry of the range's own past the split that made it: a majority of its
                // voters have it, so the split is not open here any more.
                // D-262
                let closed =
                    open_splits::close(&self.switching, &self.stores, range, entry.index).await;
                if let Err(error) = closed {
                    return self.fails(error);
                }
            }
        })
    }
}

/// What a `RangeMismatch` for the encoded `key` carries (SHARD.md §3): `own`, the
/// descriptor of the replica that refused, first if there is one, and every other
/// descriptor the node holds that serves the key, in range order.
// D-097
fn descriptors_for(
    held: &BTreeMap<RangeId, RangeDescriptor>,
    own: Option<&RangeDescriptor>,
    key: &[u8],
) -> Vec<RangeDescriptor> {
    let mut out: Vec<RangeDescriptor> = own.cloned().into_iter().collect();
    out.extend(
        held.values()
            .filter(|descriptor| Some(descriptor.range) != own.map(|own| own.range))
            .filter(|descriptor| descriptor.contains(key) && !descriptor.state.is_subsumed())
            .cloned(),
    );
    out
}

/// Whether the host's table `held` has R, the right half over `span` that a split of `parent`
/// makes, or a range that R has split into since: a range of a later generation than the
/// parent's that holds a key of `span`.
///
/// Along the owners of a key generations strictly rise (SHARD.md §1). So a range of a later
/// generation got its key after the parent had it, and only R and the ranges it split into do.
/// The table can also have a range that the parent itself came of, over a span that it gives
/// up at a split its own log has not brought it to yet. An earlier split of its own gives it a
/// descriptor, a change of its voters does (D-160), or the host steps an install of its own from
/// before that split (D-133). That one is older, and no R.
// D-214
fn right_half_is_held(
    parent: &RangeDescriptor,
    span: &KeyRange<Bytes>,
    held: &BTreeMap<RangeId, RangeDescriptor>,
) -> bool {
    held.values().any(|held| {
        held.generation > parent.generation && held.start < span.end && span.start < held.end
    })
}

/// A split's descriptors into the host's table: P's, narrowed to `[start, key)` at the
/// next generation, and, where the apply made R, R's over `[key, end)` (SHARD.md §5). An R
/// that was here already keeps the descriptor it has (D-214). It takes the table's lock
/// itself, once, for both inserts, and it is the only place a split's apply writes to the
/// table; the apply reads it once before, for R. A reader of the table, the `snapshot`
/// task's overlap rule among them (`install::admission`), sees both halves or neither,
/// never P narrowed with R absent (issue #183). What holds the call site to it is
/// `a_voters_split_puts_both_descriptors_in_the_hosts_table_in_one_acquisition` and its
/// non-voter's, and what those can and cannot see is in the first's doc.
// D-114
fn put_split_descriptors(
    descriptors: &Mutex<BTreeMap<RangeId, RangeDescriptor>>,
    left: RangeDescriptor,
    right: Option<RangeDescriptor>,
) {
    let mut held = lock(descriptors);
    held.insert(left.range, left);
    if let Some(right) = right {
        held.insert(right.range, right);
    }
}

/// How long a split's apply on a non-voter waits before asking the engine again when
/// another install holds it (`RaftStore::apply_removing`). The engine numbers an install
/// only when no other runs, so each ask is a look at one lock and the wait is the other
/// install's, tens of milliseconds for a live install; every range's applies wait with
/// it (issue #169, Stage D's to measure).
// D-107
// PROPOSED(D-133): and the period a range's switch and its split's apply ask again at
// while the other holds the range (`install::SwitchOrSplit`).
// D-214: and a right half's install and its parent's split, for the right half.
// D-220: and a range's switch and every other job of the range.
pub(crate) const INSTALL_RETRY: Duration = Duration::from_millis(1);

/// Whether `error` is the engine refusing an install because another runs, which
/// leaves nothing written and is asked again (`ananke_storage::InstallRefused`).
// D-107
fn install_in_progress(error: &io::Error) -> bool {
    ananke_storage::InstallRefused::from_io(error)
        == Some(ananke_storage::InstallRefused::InProgress)
}

/// A split's apply on a replica that is not a voter of P at `index`: the batch and the
/// removal of `removed` in one switch (`RaftStore::apply_removing`), asked again while
/// another install holds the engine (SHARD.md §5; issue #139). Answers `false`, having
/// written nothing, when the store is found at or past `index`: P's own live install
/// can hold the engine while this entry waits — the node's hold stops P's core and not
/// the `apply` task (`install.rs`, the switch's re-check) — and switch P past it, and
/// the entry is then the install's, as the apply loop skips an entry the store is past
/// (D-083). Asking the engine again there failed "applying `index` after" the install's
/// index, a server failure on correct code (#166's review). The split holds P against its
/// install since D-133, so the install that this waits for is another range's, and `false` is
/// `SplitAppliesInsideTheSwitch`'s alone.
// D-107
async fn apply_removing_unless_installed<E: Environment>(
    env: &E,
    store: &RaftStore<E>,
    index: Index,
    batch: &WriteBatch,
    removed: std::ops::Range<Bytes>,
) -> io::Result<bool> {
    loop {
        if store.applied() >= index {
            return Ok(false);
        }
        match store
            .apply_removing(index, batch.clone(), removed.clone())
            .await
        {
            Ok(()) => return Ok(true),
            // The store moved between the look above and the engine's own (a runtime
            // with threads): the same install's entry.
            Err(_) if store.applied() >= index => return Ok(false),
            Err(error) if install_in_progress(&error) => env.clock().sleep(INSTALL_RETRY).await,
            Err(error) => return Err(error),
        }
    }
}

/// The node's clock in nanoseconds, where the cores' lease arithmetic reads it.
fn now_nanos<E: Environment>(env: &E) -> u64 {
    env.clock().now().as_nanos()
}

/// What the last answer to one errand of the `meta` task said, if one has come since the
/// errand's last tick ([`Target`]).
// D-209
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Heard {
    /// Nothing: no answer has come.
    Nothing,
    /// That the server asked knows no leader: `NotLeader` with no name, or `RangeMismatch`.
    Nobody,
    /// Who leads: a `NotLeader` that names the leader, or an outcome. Only a server that
    /// proposed the request gives an outcome, so it led then, and as a rule it still does.
    Leader,
}

/// Whether both of D-209's instruments are on. The task is then the one before D-209, so that a
/// pin found on that one runs as it was found.
// D-209
fn as_before_d209(variants: RangeVariants) -> bool {
    variants.contains(RangeVariant::MetaHintOutlivesItsLeader)
        && variants.contains(RangeVariant::RefillTurnMovesTwice)
}

/// Whom one errand of the `meta` task asks: the node's updates of the meta range have one
/// target and its refill has another, and neither's answers move the other's.
///
/// An errand asks the leader an answer last named. While it knows none, it asks the range's
/// voters in turn. The errand ticks once every resend period, counted from the request that
/// began it, for as long as a request of it is outstanding. Nothing it sends or hears in
/// between puts the tick off. A tick sends every outstanding request again, and only a tick
/// gives a server up. It goes by the last answer since the tick before it:
///
/// - The answer says who leads: the target stays.
/// - It names nobody, or none came: a name is dropped, and the turn goes to the next voter. It
///   passes over the server that the tick before asked, which had the whole period to answer.
///
/// So one failed attempt moves the target once. A server that answers nothing for a whole
/// period is left at its end, whatever else the task has to do. One thing keeps it for a period
/// more: the late answer of a server asked before, if it names this one or is an outcome.
///
/// A name counts at once: a request between two ticks already goes to the leader named. The
/// errand's other requests have not gone there yet, so the next tick may still ask that server.
// D-209
#[derive(Debug)]
struct Target {
    /// The leader an answer named last, until a tick drops it.
    hint: Option<ServerId>,
    /// Which voter is asked while no leader is named, counted over the voters again and
    /// again. No name changes it, so every voter has its turn whatever names come between.
    turn: usize,
    /// The server that the last tick asked, or before the first tick the one that the errand
    /// began with. It alone has had a whole period to answer when the next tick comes, so the
    /// turn passes over it and over no other.
    asked: Option<ServerId>,
    /// What the last answer since the last tick said.
    heard: Heard,
    /// When the next tick comes, while a request is outstanding.
    due: Option<Instant>,
    /// D-209's two instruments, where they are on.
    variants: RangeVariants,
}

impl Target {
    fn new(variants: RangeVariants) -> Self {
        Self {
            hint: None,
            turn: 0,
            asked: None,
            heard: Heard::Nothing,
            due: None,
            variants,
        }
    }

    /// The server the next request goes to. `None` only with no voter to ask.
    fn server(&self, voters: &[ServerId]) -> Option<ServerId> {
        self.hint
            .or_else(|| voters.get(self.turn % voters.len().max(1)).copied())
    }

    /// A request goes out between two ticks. The first one outstanding begins the errand,
    /// whose first tick is at `due`.
    fn begin(&mut self, voters: &[ServerId], due: Instant) {
        if self.due.is_none() {
            self.asked = self.server(voters);
            self.heard = Heard::Nothing;
            self.due = Some(due);
        }
    }

    /// An answer to one of the errand's requests, a late one too. The last to come counts.
    fn hear(&mut self, reply: &Reply) {
        match reply {
            Reply::Outcome(_) => self.heard = Heard::Leader,
            Reply::NotLeader {
                leader: Some(leader),
            } => {
                self.hint = Some(*leader);
                self.heard = Heard::Leader;
            }
            Reply::NotLeader { leader: None } | Reply::RangeMismatch { .. } => {
                self.heard = Heard::Nobody;
                // `RefillTurnMovesTwice`: the answer moves the turn, and the tick moves it
                // again.
                if self.variants.contains(RangeVariant::RefillTurnMovesTwice) {
                    self.hint = None;
                    self.turn += 1;
                }
            }
        }
    }

    /// The errand's tick, and the next one at `due`.
    fn tick(&mut self, voters: &[ServerId], due: Instant) {
        self.due = Some(due);
        let stays = match std::mem::replace(&mut self.heard, Heard::Nothing) {
            // `RefillTurnMovesTwice`: with no leader named, a tick moves the turn whatever
            // was heard.
            Heard::Leader => {
                self.hint.is_some() || !self.variants.contains(RangeVariant::RefillTurnMovesTwice)
            }
            Heard::Nobody => false,
            // `MetaHintOutlivesItsLeader`: a name stays although its server said nothing.
            Heard::Nothing => {
                self.hint.is_some()
                    && self
                        .variants
                        .contains(RangeVariant::MetaHintOutlivesItsLeader)
            }
        };
        if !stays {
            self.hint = None;
            self.turn += 1;
            // The next in turn was just asked if an answer had named it. The task before D-209
            // passed nobody over.
            if voters.len() > 1
                && self.server(voters) == self.asked
                && !as_before_d209(self.variants)
            {
                self.turn += 1;
            }
        }
        self.asked = self.server(voters);
    }
}

/// The node's `meta` task (SHARD.md §1, Q3; D-098): every descriptor the
/// host hands it goes to the meta range's leader as a `MetaUpdate` under the node's
/// own client id, and is sent again every `resend`, the minimum election timeout, until
/// that leader answers `Done`, whether or not the node still leads the range. A range
/// handed over again before its acknowledgement has the newer descriptor take the
/// older's place.
///
/// Its second errand is range 0's (SHARD.md §5, Q17; D-099): a refill of the node's block
/// of range ids goes to range 0's leader, and is sent again as an update is, until a grant
/// of this run lands, as an answer or read back from the node's lease record before each
/// resend. A record read back counts only if its block is new to the node: until range 0
/// has applied the refill here, the record is the last refill's.
///
/// Each errand has a [`Target`], whom it asks, and a tick of its own (D-209). The task
/// sleeps until the earlier of the two ticks. An answer counts for the errand whose range it
/// is from. No answer makes the task send at once, since a range between leaders answers at
/// once too and the two would storm.
///
/// A request keeps its number at every resend, so its leader drops a copy that comes before
/// the request's entry has applied. A copy that comes later finds the one answer given, and
/// maybe lost, so the leader proposes it again (D-210). So a request is answered in the end,
/// whichever of its answers the network loses.
#[allow(clippy::too_many_arguments)]
async fn meta_sender<E: Environment>(
    env: E,
    id: ServerId,
    sock: Arc<Named<E>>,
    addrs: BTreeMap<ServerId, SocketAddr>,
    voters: Vec<ServerId>,
    jobs: Queue<MetaJob>,
    answers: Queue<RangedResponse>,
    resend: Duration,
    generation: u64,
    ids: Arc<Mutex<IdBlocks>>,
    root: Option<Arc<RaftStore<E>>>,
    root_generation: u64,
    variants: RangeVariants,
    peer_lookup: PeerLookup,
    root_answers: RootAnswers,
    local: Queue<Local>,
) {
    let client = meta_client(id);
    let mut queries = Queries::new(collection_client(id), lock(&ids).run());
    let meta_targets: BTreeSet<_> = voters
        .iter()
        .filter_map(|id| addrs.get(id).copied())
        .collect();
    // D-113: `RefillNotResent` read from the range layer's set.
    let resends_refill = !variants.contains(RangeVariant::RefillNotResent);
    // D-294: a send that fails is a packet that is lost, and the next round sends it again.
    let ends_at_a_failed_send = variants.contains(RangeVariant::MetaEndsAtAFailedSend);
    // D-209: with both of its instruments on, the task is the one before it. That is the two
    // bugs they name, and five things more that neither has alone: every job and every answer
    // begins the period of both errands again; the two tick together, and the updates' turn
    // moves with no update outstanding; an answer is the refill's by its number alone, so a late
    // one moves the updates' target; any grant of this run that is read back ends the refill, an
    // old one too; and a tick passes nobody over.
    let before_d209 = as_before_d209(variants);
    let mut pending: BTreeMap<RangeId, (RangeDescriptor, u64)> = BTreeMap::new();
    // The task's sequence numbers start at the run's nonce, so that no run's request
    // carries a (client, seq) an earlier run's did: a leader answers a copy of a
    // request whose entry is in its log when that entry applies, once, and a refill
    // or an update numbered from 0 at every start was that copy at every restart —
    // dropped until the leader changed or the count passed the old run's (seed 0 of
    // the node sweep, a restarted node without a block for 1.7 s; D-100). Since D-210 the
    // leader proposes such a copy again once the entry has applied. A number of its own is
    // still needed: the entry's answer, for the run before, would end this run's refill with a
    // block that this run may not adopt.
    let mut seq = lock(&ids).run();
    let mut updates = Target::new(variants);
    // The refill outstanding, if any: its sequence number and the run it carries,
    // resent on its tick until a grant of this run lands, as an answer or read back
    // from the node's lease record where the node holds a replica of range 0
    // (SHARD.md §5, Q17; D-099).
    let mut refill: Option<(u64, u64)> = None;
    let mut refills = Target::new(variants);
    // D-223: the questions about servers that join, each under one number.
    let mut joining = Joining::default();
    loop {
        let due = if before_d209 {
            (!pending.is_empty() || refill.is_some()).then(|| env.clock().now() + resend)
        } else {
            [updates.due, refills.due].into_iter().flatten().min()
        };
        let event = {
            let job = pin!(jobs.pop());
            let answer = pin!(answers.pop());
            let inner = pin!(race(&env, job, answer));
            let timer = pin!(async {
                match due {
                    None => std::future::pending::<()>().await,
                    Some(due) => env.clock().sleep_until(due).await,
                }
            });
            race(&env, inner, timer).await
        };
        let now = env.clock().now();
        let mut to_send: Vec<RangeId> = Vec::new();
        let mut send_refill = false;
        match event {
            Either::Left(Either::Left(None) | Either::Right(None)) => return,
            Either::Left(Either::Left(Some(MetaJob::CheckRemoval(candidate)))) => {
                if let Some(read) = queries.begin(candidate, meta_targets.clone()) {
                    read.send(sock.as_ref()).await;
                }
            }
            Either::Left(Either::Left(Some(MetaJob::RemovalReply { from, answer }))) => {
                let now = env.clock().now();
                let observed = queries.observe(from, answer, |peer| {
                    registry::route(&addrs, Some(&peer_lookup), peer, now)
                });
                match observed {
                    Some(Observed::Read(read)) => read.send(sock.as_ref()).await,
                    Some(Observed::Proof(proof)) => local.push(Local::RemovalVerified(proof)),
                    None => {}
                }
            }
            Either::Left(Either::Left(Some(MetaJob::LookupNode(peer)))) => {
                let request = RangedRequest {
                    range: ROOT_RANGE,
                    generation: root_generation,
                    request: Request {
                        client: lookup_client(id),
                        seq: peer.0,
                        command: Command::LookupNode { node: peer.0 },
                    },
                }
                .encode();
                // Only the root leader can serve the read. A lost lookup is retried
                // on the next send after the minimum election timeout.
                for addr in voters.iter().filter_map(|voter| addrs.get(voter)) {
                    let _ = sock.send(*addr, request.clone()).await;
                }
            }
            // D-223: the same question under a number of its own, because its answer may be
            // that there is no record, and then only the number says whom it is about.
            Either::Left(Either::Left(Some(MetaJob::LookupJoining { node, no_record }))) => {
                let number = joining.number(node, &no_record, || {
                    seq = seq.wrapping_add(1);
                    seq
                });
                let request = RangedRequest {
                    range: ROOT_RANGE,
                    generation: root_generation,
                    request: Request {
                        client: joining_client(id),
                        seq: number,
                        command: Command::LookupNode { node: node.0 },
                    },
                }
                .encode();
                for addr in voters.iter().filter_map(|voter| addrs.get(voter)) {
                    let _ = sock.send(*addr, request.clone()).await;
                }
            }
            Either::Left(Either::Right(Some(RangedResponse { response, .. })))
                if response.client == joining_client(id) =>
            {
                if let Some((node, asker)) = joining.about(response.seq)
                    && let Reply::Outcome(Outcome::Value(value)) = response.reply
                {
                    match value.map(|bytes| NodeRecord::decode(&bytes)) {
                        Some(Ok(record)) => root_answers.learn(*node, record.address),
                        Some(Err(_)) => {}
                        None => {
                            if let Some(no_record) = asker.upgrade() {
                                no_record.store(true, Ordering::Relaxed);
                            }
                        }
                    }
                }
            }
            Either::Left(Either::Right(Some(RangedResponse { response, .. })))
                if response.client == lookup_client(id) =>
            {
                if let Reply::Outcome(Outcome::Value(Some(bytes))) = response.reply
                    && let Ok(record) = NodeRecord::decode(&bytes)
                {
                    root_answers.learn(ServerId(response.seq), record.address);
                }
            }
            Either::Left(Either::Left(Some(MetaJob::Send { range, descriptor }))) => {
                seq = seq.wrapping_add(1);
                pending.insert(range, (descriptor, seq));
                updates.begin(&voters, now + resend);
                to_send.push(range);
            }
            Either::Left(Either::Left(Some(MetaJob::Refill { run }))) => {
                seq = seq.wrapping_add(1);
                refill = Some((seq, run));
                refills.begin(&voters, now + resend);
                send_refill = true;
            }
            // An outcome ends the request it answers: a grant is adopted if it is this
            // run's, and an update is acknowledged. Any other answer moves the errand's
            // target and nothing else: the next send waits for the tick. A resend on the
            // answer itself was a storm — a range 1 between leaders answers `NotLeader` at
            // once, the task sent again at once to the next voter, which answered the same,
            // and one seed traced 585 000 messages in eight simulated seconds where
            // it traces 12 000.
            Either::Left(Either::Right(Some(RangedResponse { range, response }))) => {
                let of_the_refill = refill.is_some_and(|(sent, _)| sent == response.seq);
                let asked = if before_d209 {
                    of_the_refill
                } else {
                    range == ROOT_RANGE
                };
                let errand = if asked { &mut refills } else { &mut updates };
                errand.hear(&response.reply);
                if let Reply::Outcome(outcome) = response.reply {
                    if of_the_refill {
                        if let Outcome::Value(Some(bytes)) = outcome
                            && let Ok(record) = LeaseRecord::decode(bytes)
                        {
                            lock(&ids).adopt(&record, false);
                        }
                        refill = None;
                    } else {
                        pending.retain(|_, (_, sent)| *sent != response.seq);
                    }
                }
            }
            Either::Right(()) => {
                let ticks =
                    |errand: &Target| before_d209 || errand.due.is_some_and(|due| due <= now);
                if ticks(&updates) {
                    updates.tick(&voters, now + resend);
                    to_send.extend(pending.keys().copied());
                }
                if let Some((_, run)) = refill
                    && ticks(&refills)
                {
                    // §5's read-back: a grant whose answer was lost is in the node's
                    // lease record, where this node is a replica of range 0 and has
                    // applied it; one of this run that the node has not adopted yet is
                    // adopted, and the refill is done. One it has adopted is the last
                    // refill's, and this one is still to be answered.
                    // D-209
                    let read_back = match &root {
                        Some(store) => store
                            .engine()
                            .get(&system::lease_key(id))
                            .await
                            .ok()
                            .flatten()
                            .and_then(|bytes| LeaseRecord::decode(bytes).ok())
                            .filter(|record| record.run == run),
                        None => None,
                    };
                    let landed = read_back
                        .is_some_and(|record| lock(&ids).adopt(&record, false) || before_d209);
                    if landed {
                        refill = None;
                    } else {
                        refills.tick(&voters, now + resend);
                        send_refill = resends_refill;
                    }
                }
            }
        }
        // An errand with no request outstanding has no tick.
        if pending.is_empty() {
            updates.due = None;
        }
        if refill.is_none() {
            refills.due = None;
        }
        if send_refill
            && let Some((sent, run)) = refill
            && let Some(addr) = refills.server(&voters).and_then(|to| addrs.get(&to))
        {
            let request = RangedRequest {
                range: ROOT_RANGE,
                generation: root_generation,
                request: Request {
                    client,
                    seq: sent,
                    command: Command::Refill { node: id.0, run },
                },
            };
            let sent = sock.send(*addr, request.encode()).await;
            if sent.is_err() && ends_at_a_failed_send {
                return;
            }
        }
        if to_send.is_empty() {
            continue;
        }
        let Some(addr) = updates.server(&voters).and_then(|to| addrs.get(&to)) else {
            continue;
        };
        for range in to_send {
            let Some((descriptor, sent)) = pending.get(&range) else {
                continue;
            };
            let request = RangedRequest {
                range: META_RANGE,
                generation,
                request: Request {
                    client,
                    seq: *sent,
                    command: Command::MetaUpdate {
                        descriptors: vec![descriptor.encode()],
                    },
                },
            };
            let sent = sock.send(*addr, request.encode()).await;
            if sent.is_err() && ends_at_a_failed_send {
                return;
            }
        }
    }
}

/// Runs one node until its socket closes or its disk fails under it. Spawn it with
/// `Environment::spawn`; spawn it again after a crash to restart the node on what its
/// disk kept, as a server is restarted today.
///
/// # Errors
///
/// The bind, the start, or an I/O error while running; each is traced before it is
/// returned. A store refused for lost state marks the loss (D-044), refuses every
/// replica the node holds with it and re-seeds each in a fresh engine beside the
/// refused directory before any of them serves (D-077, `reseed`).
pub async fn run<E: Environment>(env: E, config: ServerConfig) -> io::Result<()> {
    run_at(env, config, None).await
}

/// [`run`] of a node whose socket is `bound` already. A node that knows who it is has had it since before it
/// was a member, and what came there meanwhile is still in it. `None` binds the node's address here.
// D-310
pub(crate) async fn run_at<E: Environment>(
    env: E,
    config: ServerConfig,
    bound: Option<Arc<Named<E>>>,
) -> io::Result<()> {
    let ServerConfig {
        id,
        listen,
        servers,
        ranges,
        bootstrap,
        mut raft,
        engine,
        inbox_bytes,
        snapshot_cap,
        id_block,
        refill_at,
        merge_wait,
        merge_without,
        reads_outstanding,
        lease_reads,
        node: node_variants,
        range_variants,
        rebalance,
        trace_rounds,
        identity,
    } = config;
    // D-169: every core of this server is built from this configuration, at a start, at an
    // install and at a split.
    raft.joint_before_caught_up |= range_variants.contains(RangeVariant::JointBeforeCaughtUp);
    // D-223: a configuration carries its voters' addresses, and the joint entry waits for them.
    raft.host_tells_addresses = !range_variants.contains(RangeVariant::EntryLeavesOutAddresses);
    // D-297: where no lease answers a read, each one needs a round, and they share them.
    raft.reads_share_rounds = !lease_reads;
    let server = id.0;
    let variants = raft.variants;
    // SHARD.md §2: exactly three bootstrap nodes, the replication factor (Q7, Q32). A
    // node configured with any other number stops before it binds anything, and says
    // why: the bootstrap nodes fix every range's voter count for good.
    // D-109: exactly three bootstrap nodes, enforced.
    if let Err(reason) = bootstrap_is_three(&bootstrap) {
        env.trace(TraceEvent::RaftServerFailed {
            server,
            reason: reason.clone(),
        });
        return Err(io::Error::new(io::ErrorKind::InvalidInput, reason));
    }
    // SHARD.md §2: a node whose id is among range 0's replicas is a bootstrap node. It
    // hosts ranges 0 and 1 beside the user ranges configuration fixes, and every one
    // of its fresh replicas starts with the bootstrap nodes as voters. Any other node
    // is a node that joins and holds nothing: a range's replica is made on it when a
    // leader's message makes it a placeholder and the snapshot the placeholder asks
    // for is installed (§2, §5, Q22). D-076's interim replicas, the configured ranges
    // on an empty configuration, are retired with the placeholders.
    // D-096: the bootstrap nodes host the system ranges.
    // D-109: a node that joins holds nothing.
    let named = bootstrap.contains(&id);
    // D-308: what range 0's first state and its digest have of the address book. A node that knows
    // who it is has the names of the three there, and no address.
    let founders = identity
        .as_ref()
        .map_or_else(|| servers.clone(), crate::identity::Identity::founders);
    // `AnyFreshNodeBootstraps`: a node not named takes a fresh store for a bootstrap
    // anyway, with the address book for the voters it was not given (D-096).
    // PROPOSED(D-108): the instrument read from the range layer's set.
    let pretends = !named && range_variants.contains(RangeVariant::AnyFreshNodeBootstraps);
    let is_bootstrap = named || pretends;
    let bootstrap: Vec<ServerId> = if pretends {
        servers.iter().map(|(server, _)| *server).collect()
    } else {
        bootstrap
    };
    let initial: Vec<ServerId> = if is_bootstrap {
        bootstrap.clone()
    } else {
        Vec::new()
    };
    // What configuration names; every range the engine holds beyond these — a
    // split's right half — is added below once the engine is open (SHARD.md §5).
    let mut hosted: Vec<Range> = if is_bootstrap {
        [Range::root(), Range::meta()]
            .into_iter()
            .chain(ranges.iter().cloned())
            .collect()
    } else {
        Vec::new()
    };
    // For `ReseedMakesUserRanges` alone: the descriptors those ranges start with. Its re-seed
    // makes a user range without one, and the first split that the range's log brings applies
    // from these, as D-138 had it. Every replica of the correct node has a descriptor from the
    // moment it is made (D-225).
    let configured: Arc<BTreeMap<RangeId, RangeDescriptor>> = Arc::new(
        hosted
            .iter()
            .filter(|_| node_variants.contains(NodeVariant::ReseedMakesUserRanges))
            .map(|range| (range.id, bootstrap_descriptor(range, &bootstrap)))
            .collect(),
    );
    // The store's recovery must never hand back a state with a hole (RAFT.md §3).
    let engine = EngineConfig {
        allow_manifest_fallback: false,
        allow_head_gap: false,
        refuse_log_damage: true,
        quiesce_on_loss: !variants.contains(Variant::RefusalNotDurable),
        // D-282: the runs of before had all three, and one name brings all three back.
        walk_variant: if range_variants.contains(RangeVariant::MetaReadAtEachApply) {
            WalkVariant::EntersEveryTable
        } else {
            engine.walk_variant
        },
        l0_after_installs: engine
            .l0_after_installs
            .filter(|_| !range_variants.contains(RangeVariant::MetaReadAtEachApply)),
        ..engine
    };
    // D-308: with an identity `listen` can be the node's name, and its place stands in the identity.
    let place = identity.as_ref().map_or(listen, |identity| identity.listen);
    let sock = match bound {
        Some(bound) => bound,
        None => {
            let sock = bind(&env, place).await?;
            Arc::new(match &identity {
                Some(identity) => Named::node(env.clone(), sock, identity.clone()),
                None => Named::plain(env.clone(), sock),
            })
        }
    };
    // The run's nonce (SHARD.md §5, Q17): drawn at every start from the node's own
    // generator, as a re-seed draws a store incarnation, and carried by every refill
    // this run sends, so that a grant to an earlier run is never adopted.
    // D-099
    let ids: Arc<Mutex<IdBlocks>> = Arc::new(Mutex::new(IdBlocks::new(env.rng().next_u64())));
    let addrs: BTreeMap<ServerId, SocketAddr> = servers.iter().copied().collect();
    let inbox = Arc::new(Inbox::new(inbox_bytes));
    // D-329: what the core lets into a log fits into a frame, whatever the setting is.
    let longest_frame = (raft.max_command.saturating_add(FRAME_ROOM)).min(sock.largest());
    let local: Queue<Local> = Queue::new();

    // The `net` task: one socket for the whole node. A frame carries messages of
    // several ranges, each tagged with its own (Q10, D-072); a client's packet
    // carries the range its key belongs to.
    let snaps: Queue<SnapJob> = Queue::new();
    // The answers to the node's own `MetaUpdate`s, refills and lookups, for its `meta` task,
    // each with the range it is from (D-098, D-209).
    let meta_answers: Queue<RangedResponse> = Queue::new();
    let meta_jobs = Queue::new();
    let merges = Merges::new(listen, merge_wait, merge_without);
    let silence = Duration::from_nanos(
        raft.tick_nanos
            .saturating_mul(raft.election_ticks.1)
            .saturating_mul(u64::from(ASKS_AFTER)),
    );
    let quiet = Arc::new(Mutex::new(QuietRanges::new(silence)));
    // Set while the `snapshot` task makes an install, which it answers nothing during.
    // PROPOSED(D-127)
    let installing = install::Installing::default();
    // D-257: what the rebalancer's task shares with the host and with the `net` task.
    let office = rebalance.map(|_| rebalance::Office::default());
    let rebalance_answers = rebalance.map(|_| Queue::new());
    // D-320: those of the task that counts in how many ranges the node is not settled.
    let settled_answers: Queue<RangedResponse> = Queue::new();
    env.spawn("net", {
        let rebalance_answers = rebalance_answers.clone();
        let settled_answers = settled_answers.clone();
        let env = env.clone();
        let sock = sock.clone();
        let inbox = inbox.clone();
        let local = local.clone();
        let snaps = snaps.clone();
        let meta_answers = meta_answers.clone();
        let collection_jobs = meta_jobs.clone();
        let merges = merges.clone();
        let quiet = quiet.clone();
        let root_peers: BTreeSet<_> = bootstrap
            .iter()
            .filter_map(|peer| addrs.get(peer).copied())
            .collect();
        let installing = installing.clone();
        async move {
            let ended = loop {
                let (from, bytes) = match sock.recv().await {
                    Ok(received) => received,
                    Err(error) => break error,
                };
                if is_ranged(&bytes) {
                    if let Ok(ranged) = RangedRequest::decode(bytes.clone()) {
                        let (range, request) = (ranged.range, ranged.request);
                        // Before anything else of the node sees it, so no replica has a record of it.
                        // D-299
                        if is_too_large(&request.command) {
                            let response = Response {
                                client: request.client,
                                seq: request.seq,
                                reply: Reply::Outcome(Outcome::Refused(SplitRefusal::TooLarge)),
                            };
                            let refusal = RangedResponse { range, response };
                            let _ = sock.send(from, refusal.encode()).await;
                            continue;
                        }
                        // D-267
                        local.push(if once::is_write(&request.command) {
                            Local::Write {
                                range,
                                generation: ranged.generation,
                                from,
                                request,
                            }
                        } else {
                            Local::Request {
                                range,
                                from,
                                request,
                            }
                        });
                    } else if let Ok(read) = CollectionRead::decode(bytes.clone()) {
                        local.push(Local::CollectionRead { from, read });
                    } else if let Ok(answered) = RangedResponse::decode(bytes) {
                        if answered.response.client == merge_client(id) {
                            merges.answered(from, answered);
                        } else if answered.response.client == collection_client(id) {
                            collection_jobs.push(MetaJob::RemovalReply {
                                from,
                                answer: answered,
                            });
                        } else if answered.response.client == meta_client(id)
                            || (answered.range == ROOT_RANGE
                                && [lookup_client(id), joining_client(id)]
                                    .contains(&answered.response.client)
                                && root_peers.contains(&from))
                        {
                            // An answer to one of the node's own requests, for the `meta`
                            // task (D-098).
                            meta_answers.push(answered);
                        } else if let Some(answers) = &rebalance_answers
                            && answered.response.client == rebalance::rebalance_client(id)
                        {
                            // D-257
                            answers.push(answered);
                        } else if answered.response.client == settled::settled_client(id) {
                            settled_answers.push(answered);
                        }
                    }
                    continue;
                }
                let Ok(decoded) = decode(&bytes) else {
                    continue;
                };
                // D-230: answers that went back to where a request came from. Another server can
                // be at that address, and they are not for it.
                if decoded.to.is_some_and(|to| to != id) {
                    continue;
                }
                // D-050: when the frame reached the node, a stamp that reads the time
                // and nothing else (D-047), so it moves no schedule. It rides the
                // inbox entry of every message of the frame, and the step that takes
                // the message puts it on a term change, however long the message
                // waited in the inbox — behind the node's start, a flush or a held
                // core — before a round drained it, as the one-group server's `net`
                // task stamps its inbox events (node.rs, `run`).
                // PROPOSED(D-118): the inbox carries the `net` task's receipt stamp.
                let received = env.decision();
                for tagged in decoded.messages {
                    if !tagged.range.is_system() && tagged.frame.message.is_a_leaders() {
                        lock(&quiet).heard(tagged.range, env.clock().now());
                    }
                    // Issue #96. `Raft::on_message`'s arm for `InstallSnapshot` and
                    // its response is empty, because "the server routes these to it
                    // before the core sees them" — which the one-group server's `net`
                    // loop does and this one did not. Admitted to the inbox, a chunk
                    // cost a heartbeat its place under the byte bound
                    // (`Inbox::carries_data` drops heartbeats to make room for it) and
                    // then vanished at that empty arm. Nothing reached the node before
                    // the wiring, so nothing was lost; the wiring is what makes chunks
                    // arrive, and this is the divert that catches them.
                    //
                    // It also moves where those bytes are counted: a chunk is charged
                    // to the `snapshot` task's receive cap (D-075) and not to the
                    // inbox's bound, which is what the inbox's drops are measured
                    // against.
                    // PROPOSED(D-083): the `net` task diverts snapshot chunks before
                    // the inbox.
                    let diverted = matches!(
                        tagged.frame.message,
                        Message::InstallSnapshot { .. } | Message::InstallSnapshotResponse { .. }
                    ) && !node_variants.contains(NodeVariant::ChunksToTheInbox);
                    if diverted {
                        let range = tagged.range;
                        // A chunk that reaches the node while the `snapshot` task makes
                        // an install waits behind it, and the task answers nothing until
                        // it is made. It is answered here, `Waiting`, so its sender hears
                        // that it is held rather than counting a silence the length of
                        // the install against `CHUNK_RESENDS` (#120). The task still
                        // takes it afterwards and answers it as it always did.
                        // PROPOSED(D-127): the node answers a chunk while its `snapshot`
                        // task is installing.
                        if installing.now()
                            && !node_variants.contains(NodeVariant::SilentWhileInstalling)
                            && let Some(answer) =
                                install::queued(id, range, &tagged.frame.message, sock.largest())
                        {
                            let _ = sock.send(from, answer).await;
                        }
                        let sender = from;
                        let from = tagged.frame.from;
                        snaps.push(match tagged.frame.message {
                            message @ Message::InstallSnapshot { .. } => SnapJob::Chunk {
                                range,
                                from,
                                sender,
                                message,
                            },
                            message => SnapJob::Response {
                                range,
                                from,
                                message,
                            },
                        });
                        continue;
                    }
                    // D-180: with the address `recv` gave the frame (D-015), which an answer
                    // goes back to where the node has no route (D-230).
                    let admission = inbox.admit(Received::stamped(tagged, from, received));
                    for dropped in admission.dropped() {
                        env.trace(TraceEvent::RaftInboxDropped {
                            server,
                            range: dropped.range.get(),
                            kind: dropped.message.kind(),
                        });
                    }
                }
            };
            // D-294: an error of the socket ends the node, and says why.
            if node_variants.contains(NodeVariant::SocketEndsUnsaid) {
                inbox.close();
            } else {
                local.push(Local::Failed(ended));
            }
        }
    });

    // The start: one engine, and a store per range under its own prefix (§2, §4).
    //
    // D-066: the node looks at the newest directory. Before its first refusal that is the
    // directory configuration named; after one it is the directory the re-seed built, and
    // the refused one is stepped over for the rest of the run.
    //
    // D-211: what the node keeps of every range that it has left is read from the same listing,
    // before a replica of any range is made. Configuration places none of those here. A mark
    // that cannot be read stops the start: the node would not know what it promised.
    let base_dir = engine.dir.clone();
    let read = match generations(&env, &base_dir).await {
        Ok((present, marked)) => Marks::settle(&env, &base_dir, marked)
            .await
            .map(|marks| (present, marks)),
        Err(error) => Err(error),
    };
    let (present, marks) = match read {
        Ok(read) => read,
        Err(error) => {
            env.trace(TraceEvent::RaftServerFailed {
                server,
                reason: error.to_string(),
            });
            return Err(error);
        }
    };
    // An error of the disk ends the start wherever it comes from, and the trace has it as the reason.
    // The store is as it was, and the next start opens it.
    // D-304
    let failed = |error: io::Error| {
        env.trace(TraceEvent::RaftServerFailed {
            server,
            reason: error.to_string(),
        });
        error
    };
    let bootstrap_ranges = hosted.clone();
    hosted.retain(|range| marks.of(range.id).is_none());
    let StartDir {
        path: dir,
        unfinished,
    } = start_dir(&base_dir, &present, node_variants);
    // Whether the re-seed of an earlier start built the engine that is opened. A node that knows who
    // it is has that written down. For any other the name of the engine's directory says it.
    // D-309
    let rebuilt_before = identity
        .as_ref()
        .map_or(dir != base_dir, |is| is.node.rebuilt);
    // D-225: on an engine that a re-seed built, configuration makes the system ranges alone. A
    // user range is there once an install has made it, and `discover_ranges` finds its keys. Made
    // from configuration here it would open as a first start, with no refused mark, and vote on
    // the store that the node lost. A refusal of this start still names every range that
    // configuration places here.
    let placed = hosted.clone();
    if rebuilt_before
        && !node_variants.contains(NodeVariant::LaterStartMakesUserRanges)
        && !node_variants.contains(NodeVariant::ReseedMakesUserRanges)
    {
        hosted.retain(|range| range.id.is_system());
    }
    let mut engine = EngineConfig { dir, ..engine };
    // The store the engine is opened through: the first hosted range's, or the node's
    // anchor on a node that hosts none (`ANCHOR_GROUP`).
    // D-109
    let first_prefix = hosted.first().map_or_else(
        || KeyPrefix::group(ANCHOR_GROUP),
        |range| KeyPrefix::group(range.id.get()),
    );
    // D-212: a directory whose re-seed never finished is not opened at all, so nothing
    // reads or writes a store whose replicas may carry no refused mark (#99). The node is
    // refused again, and the re-seed below marks this directory lost and builds the next.
    let started = if unfinished {
        Start::Refused(io::Error::other(UNFINISHED_RESEED))
    } else {
        start_store(
            &env,
            server,
            &engine,
            variants,
            &first_prefix,
            StartOrder::Correct,
        )
        .await
    };
    // Whether this start re-seeded (below), which a bootstrap must never follow: a
    // re-seed's directory holds no digest and is not a fresh store (D-096).
    // The meta range's index-0 state a re-seed wrote, traced after the creations as
    // the bootstrap's is (D-098).
    let mut reseeded_meta: Option<Vec<MetaDescriptor>> = None;
    let mut reseeded_now = false;
    // What the node promised of ranges that it holds nothing of. An engine that a re-seed built
    // now has none. And the groups that it can read as neither that nor a range.
    // D-251
    let (mut promises, mut unread) = (Vec::new(), BTreeSet::new());
    let (anchor, opened): (Arc<RaftStore<E>>, Opened<E>) = match started {
        Start::Failed(error) => {
            env.trace(TraceEvent::RaftServerFailed {
                server,
                reason: error.to_string(),
            });
            return Err(error);
        }
        Start::Refused(error) => {
            reseeded_now = true;
            // Q15: a loss in the *shared* engine refuses the whole node. The node
            // re-seeds into a fresh engine in a new directory beside the refused one,
            // which stays marked lost and quiesced (§11, storage 8; D-041).
            let reseeded = reseed(
                &env,
                server,
                &base_dir,
                &engine,
                &present,
                &placed,
                &bootstrap_ranges,
                &bootstrap,
                &founders,
                variants,
                node_variants,
                range_variants,
                &error,
                identity.as_ref().map(|identity| identity.node.store),
            )
            .await
            .map_err(failed)?;
            reseeded_meta = reseeded.meta;
            // The node hosts what the re-seed made, and no more (D-225). It would do the same with
            // the longer list: whoever reads it below asks a range's mark or its descriptor first.
            hosted = reseeded
                .opened
                .iter()
                .map(|(range, _, _)| range.clone())
                .collect();
            // D-041: the refused directory is marked lost and never written again, and
            // the node now runs on the one the re-seed built. The rest of this start
            // hands its tasks `engine.dir` — the `apply` task's takes, the `snapshot`
            // task's staging and both of its sweeps — so it is rebound here, and not
            // left to the next start's choice of the newest directory (D-066). Left as it
            // was, every stream of this start staged, synced and was cleared in the
            // refused directory (#176).
            // D-117: the start's tasks run on the directory the re-seed built.
            if !node_variants.contains(NodeVariant::TasksOnTheRefusedDir) {
                engine = reseeded.engine;
            }
            (reseeded.anchor, reseeded.opened)
        }
        Start::Opened {
            store, recovered, ..
        } => {
            let anchor = Arc::new(store);
            let mut opened = Vec::new();
            if let Some(first) = hosted.first() {
                opened.push((first.clone(), anchor.clone(), recovered));
            }
            // SHARD.md §5: a crash after a split's batch restarts both halves from
            // their keys, so the ranges the node opens are every group the engine
            // holds, configuration's and the right halves splits created since — and,
            // on a node that joined, every replica an install made on it
            // (D-109); the anchor holds no descriptor and is no range.
            // D-100
            // The instrument that drops right halves at a restart reopens none of them on
            // node 1, nor any replica an install made there (PROPOSED D-141). A node that is
            // no bootstrap node has only replicas that installs made, and reopens none.
            // PROPOSED(D-141)
            // D-216: the node that a move put a replica on.
            let drops = range_variants.contains(RangeVariant::RestartDropsRightHalves)
                && (server == 1 || !is_bootstrap);
            let discovered = if drops {
                Vec::new()
            } else {
                let found = discover_ranges(anchor.engine(), &hosted).await;
                let found = found.map_err(failed)?;
                (promises, unread) = (found.promises, found.unread);
                found.ranges
            };
            for range in hosted.iter().skip(1).cloned().chain(discovered) {
                let (store, recovered) = anchor
                    .open_sibling(KeyPrefix::group(range.id.get()))
                    .await
                    .map_err(failed)?;
                opened.push((range, Arc::new(store), recovered));
            }
            (anchor, opened)
        }
    };
    for (range, _, _) in &opened {
        if !hosted.iter().any(|named| named.id == range.id) {
            hosted.push(range.clone());
        }
    }

    // What a crash in a collection left of a range's streams and versions goes, where the
    // replica went before it.
    for (range, _) in marks.departed() {
        let range = RangeId(range);
        if !hosted.iter().any(|r| r.id == range) {
            snaps.push(SnapJob::SweepRetired(range));
        }
    }

    // The node runs on an engine that a re-seed built, this start's or an earlier one's. So a
    // replica it held before its loss is one it cannot name, and every replica a placeholder's
    // install creates here is quarantined (D-035; SHARD.md §5's Q26 reason holds only on a node
    // that lost no engine).
    // D-109, D-309
    let on_a_reseed = reseeded_now || rebuilt_before;

    // §2: a fresh bootstrap node writes the initial state, computed from configuration
    // alone, in one synced batch before its tasks run, and its meta replica traces
    // range 1's first record at index 0 (§8). The digest of the bootstrap
    // configuration is what says it was written: a store that holds it was
    // bootstrapped, so a restart writes nothing and creates no replica anew. A
    // bootstrap node whose disk was replaced looks fresh and writes it again, which is
    // issue #43 (Q7) and is not told apart here. A directory a re-seed built is not a
    // fresh store, whether this start built it or an earlier one did (D-066 opens the
    // newest, D-212 only a whole one): its replicas are refused and marked, waiting for their
    // streams, which carry every range's state back, range 0's digest included, and a
    // bootstrap written over them would give each replica the first incarnation
    // again and a leader nothing to forget by (D-042).
    // D-096: the initial state, one batch, before the tasks, in the
    // configured directory alone.
    let engine_of_node = anchor.engine().clone();
    // D-294: the engine tells the `raft` task when it cannot go on, and by no task of its own.
    engine_of_node.on_failure({
        let local = local.clone();
        move |error| local.push(Local::Failed(error))
    });
    let founds = is_bootstrap && !on_a_reseed;
    let founded_with = if founds {
        engine_of_node
            .get(&system::digest_key())
            .await
            .map_err(failed)?
    } else {
        None
    };
    // Three files that differ found three clusters, each on its own node, and an address that was
    // changed in one of them later is one that range 0 does not have. A digest says only that they
    // differ. A store that a re-seed made is not asked: it has none until range 0's stream is in.
    // D-299
    if let Some(digest) = &founded_with
        && *digest != digest_of(&bootstrap, &founders, &bootstrap_ranges)
    {
        env.trace(TraceEvent::RaftServerFailed {
            server,
            reason: AnotherCluster.to_string(),
        });
        return Err(io::Error::new(io::ErrorKind::InvalidInput, AnotherCluster));
    }
    let bootstrapped_now = founds && founded_with.is_none();
    // A node that knows who it is had its first state before it was a member. So an engine that has
    // none has lost it, and a first state written now would be the one of a node that has never voted.
    // D-306
    if bootstrapped_now && identity.is_some() {
        env.trace(TraceEvent::RaftServerFailed {
            server,
            reason: NoFirstState.to_string(),
        });
        return Err(io::Error::new(io::ErrorKind::InvalidData, NoFirstState));
    }
    // Its `MetaApplied { index: 0 }` is traced after the replicas' creations below,
    // so that check 16 finds every descriptor it names already in check 7's map
    // (SHARD.md §8; D-098).
    let mut bootstrap_meta: Option<Vec<MetaDescriptor>> = None;
    if bootstrapped_now {
        // D-211: no replica of a range that the node has left. An empty store discovers none, so
        // `hosted` is what configuration places here less those.
        let (batch, descriptors) = initial_state(&bootstrap, &founders, &bootstrap_ranges, &hosted);
        let written = engine_of_node.write(batch, true).await;
        written.map_err(failed)?;
        bootstrap_meta = Some(descriptors);
    }
    let bootstrapped_before = is_bootstrap && !bootstrapped_now;
    // The first state of a node that knows who it is was on the disk before any server ran there, and
    // nothing in the engine says whether one has since. So its start records what that state created for
    // each replica that has done nothing yet, as a start that founds does. Said again after a restart it
    // is the same record. Never said, the ranges would have no first descriptor in the trace.
    // D-306
    let made_before = (identity.is_some() && founded_with.is_some())
        .then(|| initial_state(&bootstrap, &founders, &bootstrap_ranges, &hosted).1);
    // The node's stores and replicas, shared by the host, the `apply` task and the
    // `snapshot` task and mutable behind a lock: a split adds a range at its apply
    // (SHARD.md §5; D-100).
    let stores: Arc<Mutex<BTreeMap<RangeId, Arc<RaftStore<E>>>>> = Arc::default();
    let mut cores = Cores::new(node_variants);
    let replicas: Arc<Mutex<BTreeMap<RangeId, Arc<Mutex<Replica>>>>> = Arc::default();
    // Shared by the `apply` task and the host: the task writes it on every entry,
    // and the host moves a range's entry when a live install replaces that range's
    // state machine with no entry passing through the task (PROPOSED D-086).
    let applied_at: Arc<Mutex<BTreeMap<RangeId, Applied>>> = Arc::default();
    // Every replica's descriptor as the store holds it, for the receipt check and
    // the answers that carry it (SHARD.md §3). A replica without one — a node not
    // named at bootstrap, before its install — has no entry.
    // D-097
    let descriptors: Arc<Mutex<BTreeMap<RangeId, RangeDescriptor>>> = Arc::default();
    // The splits that the ranges here have on record as open (SHARD.md §5).
    // D-262
    let mut open: Vec<(RangeId, Vec<OpenSplit>)> = Vec::new();
    let mut gone: Vec<(RangeId, Vec<made_after::Gone>)> = Vec::new();
    // The initialised replicas this start restated, for `RangesRestated` (§8).
    let mut restated: Vec<u64> = Vec::new();
    for (range, store, recovered) in opened {
        let id_of = range.id;
        lock(&stores).insert(id_of, store.clone());
        lock(&replicas).insert(id_of, Arc::new(Mutex::new(Replica::new())));
        if let Some(bytes) = store
            .engine()
            .get(&KeyPrefix::group(id_of.get()).descriptor_key())
            .await
            .map_err(failed)?
        {
            let descriptor = RangeDescriptor::decode(bytes).map_err(failed)?;
            lock(&descriptors).insert(id_of, descriptor);
        }
        if !range_variants.contains(RangeVariant::OpenSplitsUnnamed) {
            let recorded = open_splits::recorded(&store).await;
            open.push((id_of, recorded.map_err(failed)?));
        }
        // D-326
        if rebuilt_before && raft.votes_again() {
            let recorded = made_after::recorded(&store).await;
            gone.push((id_of, recorded.map_err(failed)?));
        }
        // Q13, D-057: each core seeded from `n{id}/r{range}/protocol`, so two ranges
        // on one node draw different election timeouts — and so that range r's
        // stream is r's alone, which is what makes a range's schedule independent of
        // which other ranges the node holds. `OneSeedForEveryCore` is the plausible
        // bug beside it: four draws off the node's own stream, which are four
        // different seeds and so pass any check that only asks that the timeouts
        // differ (D-076's review).
        let seed = if node_variants.contains(NodeVariant::OneSeedForEveryCore) {
            env.rng().next_u64()
        } else {
            env.range_rng(id_of.get()).next_u64()
        };
        let snapshot_record = recovered.snapshot.clone();
        let (snap_index, snap_term) = snapshot_record
            .as_ref()
            .map_or((0, 0), |record| (record.last_index, record.last_term));
        // PROPOSED(D-118): the restatement restates each record's `taken`.
        let snap_taken = snapshot_record.as_ref().is_some_and(|record| record.taken);
        let recovered_quarantined = recovered.quarantined;
        // A re-seeded replica is not fresh: its `RangeCreated` is the install's, with
        // `cause: snapshot`, and not a bootstrap's (§8; Q15).
        // D-306: of a first state that was made before, what configuration places here and no more.
        let made = made_before.is_some() && bootstrap_ranges.iter().any(|r| r.id == id_of);
        let fresh = (!bootstrapped_before || made)
            && recovered.log.is_empty()
            && snapshot_record.is_none()
            && store.applied() == 0
            && store.term() == 0
            && store.vote().is_none()
            && !recovered_quarantined;
        // Every trace event a core emits carries the range it replicates (D-069),
        // which is this replica's and not the one group's default.
        let core_config = RaftConfig {
            range: id_of.get(),
            ..raft.clone()
        };
        let mut core = Raft::restore_compacted(
            id,
            Configuration::of(&initial),
            core_config,
            seed,
            store.term(),
            store.vote(),
            snap_index,
            snap_term,
            snapshot_record.as_ref().map(|record| record.config.clone()),
            recovered.log,
            recovered.quarantined,
        );
        // D-212: the word that the store's loss is settled belongs to the store, so a
        // restart keeps it.
        // D-316: so does the word that it votes again, and the start owes the longest promise.
        if let Some(told_at) = recovered.votes_again {
            core.vote_again(told_at);
        } else if recovered.settled {
            core.settle();
        }
        let applied = store.applied();
        core.step(Input::Applied(applied));
        lock(&applied_at).insert(
            id_of,
            Applied {
                index: applied,
                term: core.term_at(applied).unwrap_or(snap_term),
                config: core.applied_membership(),
            },
        );
        if fresh {
            // §2 generalised: the ranges configuration fixes, created at the node's
            // first start, each traced with the span, generation and voters
            // configuration gave it (§8). The voters are the range's, the bootstrap
            // nodes, on every node — which is every node that creates a replica here,
            // since a node that joins hosts none at its start (D-109) — and
            // the descriptor it is created with is the range's one descriptor, which
            // is what check 7 holds every creation to. D-096 traced `initial` here, so
            // the correct membership scenario disagreed with itself on nodes 4 and 5.
            // D-097
            let span = range.span();
            env.trace(TraceEvent::RangeCreated {
                range: id_of.get(),
                cause: RangeCause::Bootstrap,
                parent: None,
                start: span.start,
                end: span.end,
                generation: FIRST_GENERATION,
                voters: bootstrap.iter().map(|voter| voter.0).collect(),
                floor_index: 0,
                floor_term: 0,
                incarnation: store.incarnation(),
            });
            // D-306
            if id_of == META_RANGE
                && let Some(descriptors) = &made_before
            {
                bootstrap_meta = Some(descriptors.clone());
            }
        }
        restate(
            &env,
            server,
            id_of,
            &core,
            &store,
            (snap_index, snap_term, snap_taken),
            recovered_quarantined,
        );
        // §8: the replica's log restated, then its descriptor at its applied index. A
        // replica with no descriptor — a re-seeded user range before its install —
        // is not initialised and has none to restate (D-107).
        if let Some(descriptor) = lock(&descriptors).get(&id_of) {
            state_descriptor(&env, descriptor, applied);
            restated.push(id_of.get());
        }
        cores.insert(id_of, core);
    }
    // §8: `RangesRestated` closes the node's restatement, naming every initialised
    // replica it restated; check 8 reads the node's spans as complete here. It states the
    // run's nonce too, so check 18 can hold a split's right half to a block of the run
    // that led it. And it states every range that the node has left, by the marks this start
    // read, whether or not the node holds the range again.
    // D-107
    // PROPOSED(D-137): the run stated at the node's start.
    // D-211: the ranges it has left.
    restated.sort_unstable();
    let run = lock(&ids).run();
    env.trace(TraceEvent::RangesRestated {
        ranges: restated,
        run,
        departed: marks.departed(),
    });
    if let Some(descriptors) = bootstrap_meta.or(reseeded_meta) {
        env.trace(TraceEvent::MetaApplied {
            index: 0,
            descriptors,
        });
    }

    // The node's placeholders, shared by the host, which makes them, and the
    // `snapshot` task, which assembles their streams (SHARD.md §5, Q22). None survives
    // a restart, but for the vote that it gave (D-251).
    // D-109
    let placeholders: Arc<Mutex<BTreeSet<RangeId>>> = Arc::default();
    // A range's switch and its jobs, held against each other across the `apply` task, the
    // `snapshot` task and the host (PROPOSED D-133, D-220).
    let switching: Arc<install::SwitchOrSplit> = Arc::default();
    for (range, promise) in promises {
        switching.promised(range, promise);
    }
    // D-262
    open_splits::start(&switching.open, open, &stores, &marks);
    // D-326
    for (range, gone) in gone {
        switching.made_after.set(range, gone);
    }
    let votes = (!range_variants.contains(RangeVariant::PlaceholderNeverVotes))
        .then(|| votes::Votes::new(&env, anchor.clone(), marks.clone(), unread, &raft));
    let resend = Duration::from_nanos(raft.tick_nanos.saturating_mul(raft.election_ticks.0));
    let (peer_lookup, root_answers) = PeerLookup::new(meta_jobs.clone(), resend);
    // D-223: a configuration carries its voters' addresses, so a node that starts can reach
    // the voters of its ranges before range 0 has a leader.
    if !range_variants.contains(RangeVariant::EntryLeavesOutAddresses) {
        let read_those_held = !range_variants.contains(RangeVariant::StartIgnoresAddresses);
        let file = addrs.keys().copied();
        // `LeaderTrustsItsFile`: whom the leader's own file names, every node knows.
        let named = if range_variants.contains(RangeVariant::LeaderTrustsItsFile) {
            peer_lookup.clone().naming(file.clone(), file)
        } else {
            peer_lookup.clone().naming(bootstrap.iter().copied(), file)
        };
        cores.share_addresses(named, read_those_held);
    }
    // D-270: a stream outlives the office that opened it.
    let offices = cores.offices();
    cores.share_joins(JoinLookup::new(
        merges.clone(),
        descriptors.clone(),
        range_variants,
    ));
    // D-334: a disk that is slower than the clients makes them wait.
    cores.share_space(engine_of_node.clone(), inbox_bytes);
    let host = ServerHost {
        space: engine_of_node.clone(),
        marks: marks.clone(),
        env: env.clone(),
        id,
        sock: sock.clone(),
        addrs: addrs.clone(),
        peer_lookup: Some(peer_lookup.clone()),
        quiet: Some(quiet.clone()),
        local: local.clone(),
        stores: stores.clone(),
        left_records: Mutex::default(),
        reads_outstanding,
        lease_reads,
        parked: Mutex::default(),
        last_begun: Arc::default(),
        replicas: replicas.clone(),
        jobs: Queue::new(),
        answers: Queue::new(),
        snaps: snaps.clone(),
        // The six the node hosts, not the four configuration names: `installed` reads
        // a switched range's span here, and with the user ranges alone a system
        // range's live install switched the store and kept the old core — the day
        // the meta range first compacted (D-098).
        ranges: hosted.clone(),
        initial: initial.clone(),
        raft: raft.clone(),
        variants,
        node: node_variants,
        range_variants,
        confirmed_in: Mutex::default(),
        gaps: Mutex::new(Gaps::default()),
        descriptors: descriptors.clone(),
        led: Mutex::new(BTreeMap::new()),
        meta: meta_jobs,
        ids: ids.clone(),
        refill_at,
        applied: applied_at.clone(),
        placeholders: placeholders.clone(),
        on_a_reseed,
        office: office.clone(),
        switching: switching.clone(),
        votes,
        merges,
    };
    // The node's lease record, read back at the start (SHARD.md §5's second rule): a
    // grant of this run is adopted — none can be at a fresh start, whose nonce is
    // fresh — and any other run's is not; `IdBlockResumed` adopts whatever run it was
    // granted to (§10). A node with no replica of range 0 holds no record to read.
    // Then the first refill: a node starts with no block, at the threshold.
    // D-099
    let root_store = lock(&stores).get(&ROOT_RANGE).cloned();
    if let Some(store) = &root_store
        && let Some(bytes) = store
            .engine()
            .get(&system::lease_key(id))
            .await
            .map_err(failed)?
        && let Ok(record) = LeaseRecord::decode(bytes)
    {
        // D-105: `IdBlockResumed` read from the range layer's set.
        let any_run = range_variants.contains(RangeVariant::IdBlockResumed);
        lock(&ids).adopt(&record, any_run);
    }
    host.refill_if_needed();
    let answers = host.answers.clone();
    env.spawn("answers", {
        let sock = sock.clone();
        let answers = answers.clone();
        async move {
            while let Some((to, bytes)) = answers.pop().await {
                let _ = sock.send(to, bytes).await;
            }
        }
    });
    // The `meta` task: tells the meta range every descriptor a core of this node
    // takes office over, and resends until acknowledged (SHARD.md §1, Q3;
    // D-098).
    env.spawn("meta", {
        let env = env.clone();
        let sock = sock.clone();
        let addrs = addrs.clone();
        let jobs = host.meta.clone();
        let answers = meta_answers.clone();
        let voters: Vec<ServerId> = bootstrap.clone();
        let generation = lock(&descriptors)
            .get(&META_RANGE)
            .map_or(FIRST_GENERATION, |descriptor| descriptor.generation);
        let root_generation = lock(&descriptors)
            .get(&ROOT_RANGE)
            .map_or(FIRST_GENERATION, |descriptor| descriptor.generation);
        let ids = ids.clone();
        let root = lock(&stores).get(&ROOT_RANGE).cloned();
        let peer_lookup = peer_lookup.clone();
        let local = local.clone();
        async move {
            meta_sender(
                env,
                id,
                sock,
                addrs,
                voters,
                jobs,
                answers,
                resend,
                generation,
                ids,
                root,
                root_generation,
                range_variants,
                peer_lookup,
                root_answers,
                local,
            )
            .await;
        }
    });
    // The rebalancer (SHARD.md §7, Q29), on a node that is configured with it.
    // D-257
    if let (Some(config), Some(office), Some(answers)) = (rebalance, office, &rebalance_answers) {
        let nonce = lock(&ids).run();
        let task =
            rebalance::Rebalancer::new(&host, office, answers.clone(), config, resend, nonce);
        env.spawn("rebalance", task.run());
    }
    // D-320: a node that knows who it is says in how many ranges it is not settled. One whose engine was never rebuilt
    // is settled, and asks nobody.
    let rebuilt = identity.as_ref().filter(|_| on_a_reseed);
    if rebuilt.is_none() {
        sock.never_rebuilt();
    }
    if let Some(identity) = rebuilt.filter(|identity| identity.rules.asks_for_the_count()) {
        let others = identity.three.iter().filter(|other| **other != server);
        let others = others.filter_map(|other| addrs.get(&ServerId(*other)).copied());
        let whole: Vec<_> = ranges.iter().map(Range::span).collect();
        let nonce = lock(&ids).run();
        let task = settled::asks(
            env.clone(),
            id,
            sock.clone(),
            others.collect(),
            whole.into(),
            installing.clone(),
            settled_answers.clone(),
            local.clone(),
            nonce,
        );
        env.spawn("settled", task);
    }
    let jobs = host.jobs.clone();
    env.spawn("apply", {
        let applier = ServerApplier {
            meta_records: Mutex::default(),
            last_begun: host.last_begun.clone(),
            base_dir: base_dir.clone(),
            placeholders: placeholders.clone(),
            env: env.clone(),
            id,
            id_block,
            raft: raft.clone(),
            sock: sock.clone(),
            stores: stores.clone(),
            replicas: replicas.clone(),
            local: local.clone(),
            snaps: snaps.clone(),
            engine_dir: engine.dir.clone(),
            node_variants,
            range_variants,
            cores: variants,
            descriptors: descriptors.clone(),
            applied: applied_at.clone(),
            switching: switching.clone(),
            marks: marks.clone(),
            configured: configured.clone(),
        };
        let jobs = jobs.clone();
        async move {
            apply(&jobs, &applier, node_variants, range_variants).await;
        }
    });

    // The fourth task, on a fourth handle of the one socket — not a second bind, which
    // would give it a different address and make it a different peer (D-082). It owns
    // the node's `Snapshots` as its planner and keeps the I/O the planner has none of.
    // PROPOSED(D-083): `ananke_shard::snapshot` is run inside the node's server.
    let mut plan = Snapshots::with_cores(
        engine.dir.clone(),
        id,
        snapshot_cap,
        node_variants,
        variants,
    );
    for range in &hosted {
        // The span the store's descriptor holds, where the store has one: a split
        // moved it off configuration's (SHARD.md §5; D-100). A replica
        // without a descriptor — a node not named at bootstrap, or a re-seeded user
        // range, before its install — is hosted at configuration's span, which its
        // install does not replace (`install::switched_spans`, D-128): the
        // plan's copy is what `InstallReplacesCopiedSpan`
        // reads, and a chunk's check that the range is hosted here (D-132).
        let span = lock(&descriptors)
            .get(&range.id)
            .map_or_else(|| range.span(), |d| d.start.clone()..d.end.clone());
        plan.host(
            range.id,
            vec![KeyPrefix::group(range.id.get()).span(), span],
        );
    }
    env.spawn("snapshot", {
        let mut task = install::Task::new(
            env.clone(),
            id,
            sock.clone(),
            addrs,
            stores,
            raft.clone(),
            node_variants,
            engine.dir.clone(),
            // Every range the node holds, by its descriptor: `state_of` reads a
            // switched range's span here. The four configuration names left a system
            // range's switch with no state read back and D-091's fourth arm nothing
            // to pair it with (seed 368's guard, D-099), and a split adds
            // ranges configuration never named (D-100).
            descriptors.clone(),
            applied_at.clone(),
            plan,
            local.clone(),
            snaps.clone(),
            placeholders,
            anchor,
            on_a_reseed,
            range_variants,
            switching,
            installing,
        );
        task.peer_lookup = Some(peer_lookup);
        task.offices = Some(offices);
        task.quiet = Some(quiet);
        task.marks = marks;
        task.replicas = replicas;
        task.base_dir = base_dir;
        async move {
            task.run().await;
        }
    });

    let mut node = Node::new(
        env.clone(),
        TaskConfig {
            id,
            tick: Duration::from_nanos(raft.tick_nanos),
            variants: node_variants,
            cores: variants,
            ranges: range_variants,
        },
        cores,
        Outbox::with_frame_cap(longest_frame),
        host,
    )
    .tracing_rounds(trace_rounds);
    let ran = node.raft(&inbox, &local).await;
    jobs.close();
    answers.close();
    snaps.close();
    if let Some(answers) = rebalance_answers {
        answers.close();
    }
    settled_answers.close();
    // D-294: the engine lets go of the queue, in which an input can hold a store, and so the
    // engine.
    engine_of_node.on_failure(drop);
    ran
}

/// Every engine directory of this node beside `base`, with its marker read (D-066).
///
/// The parent is listed rather than the node remembering what it opened, because the
/// node that has to find the directory may be a *restart* — it remembers nothing — and
/// because that is the only reading that survives a crash between a re-seed creating a
/// directory and anything in it becoming durable.
///
/// A parent with no listing at all is a node starting on an empty disk: no candidates,
/// and the caller opens the directory configuration named.
///
/// The marks of the ranges that this node has left are read from the same listing, one for each
/// name (SHARD.md §7). They stand beside the directories, not in them, so a node that lost its
/// engine still has them.
///
/// # Errors
///
/// The listing, or a directory's marker, could not be read, or a mark's name says less than a
/// mark says ([`read_mark`](crate::collection::read_mark)).
// PROPOSED(D-077): Q15's whole-node refusal, and the re-seed per replica.
// D-166, D-211: the ranges this node has left, and at which generation.
async fn generations<E: Environment>(
    env: &E,
    base: &Path,
) -> io::Result<(Vec<Candidate>, Vec<(RangeId, Mark)>)> {
    let mut marked = Vec::new();
    let mut candidates = Vec::new();
    for entry in crate::collection::beside(env, base).await? {
        // A listing hands back names, not paths: the parent is put back on, or the
        // marker below would be read from wherever a relative name happened to land.
        let Some(name) = entry.file_name() else {
            continue;
        };
        if let Some(mark) = crate::collection::read_mark(base, name)? {
            marked.push(mark);
            continue;
        }
        let Some(generation) = generation_of(base, &name.to_string_lossy()) else {
            continue;
        };
        let path = base.with_file_name(name);
        candidates.push(Candidate {
            marker: marker(env, &path).await?,
            generation,
            path,
        });
    }
    candidates.sort_by_key(|candidate| candidate.generation);
    Ok((candidates, marked))
}

/// Q15's whole-node re-seed: the refusal of every replica the node holds, and the fresh
/// engine it rebuilds them in (SHARD.md §11, storage 8; §12's "A loss in the shared
/// engine").
///
/// The order is the whole of it, and each step is here because a crash between two of
/// them must leave something a restart can read:
///
/// 1. **The refused directory is marked lost, synced, before anything else** (D-044).
///    A crash before this leaves a directory whose store lost state and whose marker
///    does not say so, which the next start would open as a store.
/// 2. **`RaftRefused` for the node, then one `RaftReplicaRefused` for each range it
///    holds.** The node is refused whole: one engine (Q2), so the loss is every
///    replica's, and the per-replica events are what a reader takes "the ranges this
///    node held" from. They are traced *here*, before the new engine exists, because
///    that is the only moment at which the answer is known from configuration alone —
///    the store that could have been asked is the one that just refused.
/// 3. **The fresh engine is opened at once, in a new directory beside the refused
///    one**, whose generation steps over every generation present (D-041): the refused
///    directory stays marked lost and quiesced for the rest of the run, and no range's
///    re-seed can install into it.
/// 4. **The stores of ranges 0 and 1 are created in the new engine, and the durable refused
///    mark of each is written before that replica serves anything.** The user ranges are not
///    made here: each comes back through a placeholder (D-225). A store created in a fresh
///    engine opens as a first start — quarantine clear, incarnation 1 — and a replica
///    that serves in that state votes again on state its node lost (D-035) and lets
///    its leader keep a `matched` the rebuilt log cannot honour (D-042). The mark is
///    the two keys in one synced batch (`RaftStore::mark_reseeded`), and `RaftReseeded`
///    is traced when it is durable, per replica and carrying its range (§8).
/// 5. **The new directory is marked whole, synced, once the last replica's mark is
///    durable** (D-212). A crash before this leaves a directory that is not whole, and
///    the next start refuses the node again and builds the next generation (`start_dir`).
///    Without it such a start opened the half-built directory as a store. The replicas
///    whose mark the crash forestalled then opened as first starts, and voted and led on
///    state the node had lost (#99).
///
/// The incarnation is drawn per replica from the **node's** generator, as SHARD.md §8
/// draws a fresh incarnation (Q26), and is never the first incarnation. It is never
/// drawn from a named stream derived anew at each creation of a replica of the same
/// (range, node): such a stream would hand a replica created again its predecessor's
/// number, and a leader comparing incarnations for inequality only (D-042) would never
/// reset (SHARD.md:1376-1383). [`RangeVariant::IncarnationPerRangeStream`], a
/// range-layer instrument since PROPOSED D-108, draws it from the range's protocol
/// stream instead. That stream is not derived anew: `range_rng` is one stream per node
/// and range, continuing across draws and restarts. So the variant changes the draw
/// without reaching the repeat (PROPOSED D-108).
///
/// What the replicas are when this returns is empty and quarantined: each waits for its
/// leader's stream, and the install that fills it is the node's snapshot *wiring*, which
/// this slice does not build (see the entry). The state they wait in is the state the
/// install expects, and it is durable before any of them answers anything.
// PROPOSED(D-077): Q15's whole-node refusal, and the re-seed per replica.
// The arguments are the node's start in full — its configuration, its variants, the
// directory it refused and what stands beside it — and bundling them into a struct
// used at one call site would hide what the re-seed reads, not clarify it.
#[allow(clippy::too_many_arguments)]
async fn reseed<E: Environment>(
    env: &E,
    server: u64,
    base_dir: &Path,
    refused: &EngineConfig,
    present: &[Candidate],
    ranges: &[Range],
    bootstrap_ranges: &[Range],
    bootstrap: &[ServerId],
    servers: &[(ServerId, SocketAddr)],
    variants: Variants,
    node_variants: NodeVariants,
    // PROPOSED(D-108): the range layer's set, for `IncarnationPerRangeStream`.
    range_variants: RangeVariants,
    error: &io::Error,
    // D-306: the number that the fresh engine's marker gets, where the node knows who it is.
    store: Option<u64>,
) -> io::Result<Reseeded<E>> {
    // What `MetaApplied { index: 0 }` names for a re-seeded replica of the meta range.
    let mut reseeded_meta: Option<Vec<MetaDescriptor>> = None;
    // 1. D-044: the loss is marked in the store directory before anything else.
    let reason = error.to_string();
    mark_store_lost(env, &refused.dir, &reason).await?;
    env.trace(TraceEvent::RaftRefused { server, reason });

    // 2. Every replica the node holds is refused with it (Q2, Q15). Under
    //    `RefuseOneRangeOnly` only the range whose store failed to open is, which is
    //    the whole of Q15 got wrong: the node's other replicas keep serving over an
    //    engine that lost state.
    let refused_ranges: Vec<&Range> = if node_variants.contains(NodeVariant::RefuseOneRangeOnly) {
        ranges.first().into_iter().collect()
    } else {
        ranges.iter().collect()
    };
    for range in &refused_ranges {
        env.trace(TraceEvent::RaftReplicaRefused {
            server,
            range: range.id.get(),
        });
    }

    // D-225: of the refused ranges only the system ones are made here, from configuration's
    // index-0 state, which is in no log. A user range comes back through a placeholder, by a
    // snapshot that brings its descriptor, and never by its log: a replica that replays has no
    // descriptor at first, so the overlap rule lets its right half in beside it, and the replay
    // then writes over that right half's keys. `on_a_reseed` quarantines what the placeholder's
    // install makes. `ReseedMakesUserRanges` makes every range, and `RefuseOneRangeOnly` those
    // that it does not refuse.
    let makes_all = node_variants.contains(NodeVariant::ReseedMakesUserRanges);
    let ranges: Vec<&Range> = ranges
        .iter()
        .filter(|range| {
            makes_all
                || range.id.is_system()
                || !refused_ranges.iter().any(|refused| refused.id == range.id)
        })
        .collect();

    // 3. A fresh engine in a NEW directory beside the refused one, opened at once.
    let fresh_dir = reseed_dir(base_dir, &refused.dir, present, node_variants);
    let fresh = EngineConfig {
        dir: fresh_dir,
        ..refused.clone()
    };
    // D-306: the engine of a store with a number says so in its format's record, before anything
    // else is there. So an older version refuses it and does not take its marker for a loss.
    // An error on the way to a whole engine says what it was that could not be made (D-310).
    let fails = |error| error_while("the re-seed's fresh engine", error);
    if store.is_some()
        && let Verdict::Fresh(dir) = check_format(env, &fresh.dir).await.map_err(fails)?
    {
        let recorded = record_numbered_format(env, dir).await;
        recorded.map_err(|error| fails(error_while("recording the store's format", error)))?;
    }
    // The fresh engine is opened through the first range's store, or, on a node that
    // hosts none, through its anchor (`ANCHOR_GROUP`), as the start opens it.
    // D-109
    let first_prefix = ranges.first().map_or_else(
        || KeyPrefix::group(ANCHOR_GROUP),
        |range| KeyPrefix::group(range.id.get()),
    );
    let started = start_store(
        env,
        server,
        &fresh,
        variants,
        &first_prefix,
        StartOrder::Correct,
    )
    .await;
    let (first_store, first_recovered) = match started {
        Start::Opened {
            store, recovered, ..
        } => (store, recovered),
        // A fresh directory that refuses or fails is not something a second re-seed
        // can mend: the node stops, and says which of the two it was.
        Start::Refused(error) | Start::Failed(error) => {
            return Err(fails(error));
        }
    };

    // 4. Each range's store, its durable refused mark written before it serves.
    let mut opened: Vec<(Range, Arc<RaftStore<E>>, Recovered)> = Vec::with_capacity(ranges.len());
    let mut first_opened = Some((first_store, first_recovered));
    // A node that hosts no range keeps the store its engine was opened through as its
    // anchor, and no replica.
    // D-109
    let mut anchor = None;
    if ranges.is_empty()
        && let Some((store, _)) = first_opened.take()
    {
        anchor = Some(Arc::new(store));
    }
    for range in ranges {
        // The first range's store is the one the fresh engine was opened with; every
        // other is a sibling prefix in that same engine (§2, §4).
        let (mut store, mut recovered) = match first_opened.take() {
            Some(opened) => opened,
            None => opened[0]
                .1
                .open_sibling(KeyPrefix::group(range.id.get()))
                .await
                .map_err(fails)?,
        };
        if refused_ranges.iter().any(|refused| refused.id == range.id) {
            // A replica of a system range rebuilt in a fresh engine starts its state
            // machine at index 0, the bootstrap's, which is in no log: a leader whose
            // meta range compacted nothing appends from index 1, and a replica that
            // applied those entries over an empty state would diverge from the others
            // at the first update — state machine safety saw it, `none` on the
            // bootstrap nodes' replicas and `took` on the re-seeded one. The index-0
            // state is computed from configuration alone (SHARD.md §2), so the
            // re-seed writes it here, with the range's descriptor, before the mark;
            // the Raft state is not written, since a re-seeded replica takes its term,
            // its vote and its incarnation from the re-seed and not from a bootstrap
            // (D-096). Its `MetaApplied { index: 0 }` is traced after the creations, as the
            // bootstrap's is.
            // D-098
            if range.is_system() {
                let mut initial = WriteBatch::new();
                initial.put(
                    KeyPrefix::group(range.id.get()).descriptor_key(),
                    bootstrap_descriptor(range, bootstrap).encode(),
                );
                if range.id == ROOT_RANGE {
                    root_state_into(bootstrap, servers, bootstrap_ranges, &mut initial);
                } else {
                    let descriptors = meta_state_into(bootstrap, bootstrap_ranges, &mut initial);
                    reseeded_meta = Some(descriptors);
                }
                let written = store.engine().write(initial, true).await;
                written.map_err(fails)?;
            }
            // PROPOSED(D-108): the instrument read from the range layer's set.
            let incarnation = range_variants.new_incarnation(env, range.id.get());
            if !node_variants.contains(NodeVariant::ServeBeforeRefusedMark) {
                // D-067: `ReseedMarkNotSynced` writes the same two keys, traces the
                // same event and answers as the correct node would; the batch is
                // simply not synced, so a crash before anything else syncs this
                // engine's log may leave the replica with no mark at all.
                // PROPOSED(D-081): the re-seed shape's variant.
                let synced = !node_variants.contains(NodeVariant::ReseedMarkNotSynced);
                store
                    .mark_reseeded(incarnation, synced)
                    .await
                    .map_err(fails)?;
                recovered.quarantined = true;
            }
        }
        opened.push((range.clone(), Arc::new(store), recovered));
    }
    // 5. The re-seed is whole: from here on a start may open this directory.
    // D-212
    if !node_variants.contains(NodeVariant::UnfinishedReseedOpened) {
        let marked = mark_store(env, &fresh.dir, store).await;
        marked.map_err(|error| fails(error_while("marking it whole", error)))?;
    }
    let anchor = match anchor {
        Some(anchor) => anchor,
        None => opened
            .first()
            .map(|(_, store, _)| store.clone())
            .ok_or_else(|| io::Error::other("a re-seed opened no store"))?,
    };
    Ok(Reseeded {
        anchor,
        opened,
        meta: reseeded_meta,
        engine: fresh,
    })
}

/// The replicas a start opens: each range with its store and what the store's open
/// recovered.
type Opened<E> = Vec<(Range, Arc<RaftStore<E>>, Recovered)>;

/// What a re-seed hands back: the store the fresh engine was opened through, each
/// range's store, the meta range's index-0 state when the re-seed rebuilt a replica of
/// it (D-098), and the fresh engine's configuration, whose directory the rest
/// of the start runs on (D-117).
struct Reseeded<E: Environment> {
    /// The first range's store, or the node's anchor where it hosts none
    /// (D-109).
    anchor: Arc<RaftStore<E>>,
    opened: Opened<E>,
    meta: Option<Vec<MetaDescriptor>>,
    /// The fresh engine's configuration: the refused one's, in the directory the
    /// re-seed built beside it.
    // D-117: the start's tasks run on the directory the re-seed built.
    engine: EngineConfig,
}

/// State the core's effective membership, including a configuration in a retained log tail.
fn state_membership<E: Environment>(env: &E, server: u64, range: RangeId, core: &Raft) {
    let membership = core.membership();
    env.trace(TraceEvent::RaftConfig {
        server,
        range: range.get(),
        index: core.membership_index(),
        old: membership.voters.iter().map(|voter| voter.0).collect(),
        new: membership
            .new_voters
            .as_ref()
            .map(|new| new.iter().map(|voter| voter.0).collect())
            .unwrap_or_default(),
        joint: membership.new_voters.is_some(),
        learners: membership
            .learners
            .iter()
            .map(|learner| learner.0)
            .collect(),
    });
}

/// The restatement of one replica at the node's start (RAFT.md §2): the log as the
/// disk holds it, the snapshot it records, the configuration in force and the term,
/// each naming the range (§8), and then its descriptor (`state_descriptor`).
///
/// `snapshot` is the record's last index and term and its own `taken`: whether the
/// record is one this replica's take wrote or one an install's repair or a follower's
/// compaction wrote (RAFT.md §2), restated as the record says, as the one-group server
/// restates it (ananke-raft node.rs, `incarnation`).
fn restate<E: Environment>(
    env: &E,
    server: u64,
    range: RangeId,
    core: &Raft,
    store: &RaftStore<E>,
    snapshot: (Index, Term, bool),
    quarantined: bool,
) {
    let (snap_index, snap_term, taken) = snapshot;
    env.trace(TraceEvent::RaftTruncate {
        server,
        range: range.get(),
        from_index: core.last_index() + 1,
    });
    if snap_index > 0 {
        // The record's own flag. Until PROPOSED D-118 every restated snapshot was
        // traced `taken: false`, an install, whatever the record said. A store
        // switched to without its repair (`SnapshotWithoutCurrentLast` on the node's
        // switch, PROPOSED D-086) keeps the leader's record, `taken: true`, and the
        // leader's applied index; a crash between the switch's durability and its
        // trace restarts onto both, and restated as an install the floor rose to the
        // record and the applied index needed no log, so state machine safety had
        // nothing to see (#126, #167). Restated as the record says, a taken snapshot
        // moves no floor and the applied index its log cannot hold is reported. The
        // pre-vote check's skip reads an install restated inside an isolation as an
        // install (`Report::reseeding_during`), and a replica's own take restated
        // there is now checked, which is why the receipt rides the inbox first (D-050).
        // PROPOSED(D-118): the restatement restates each record's `taken`.
        env.trace(TraceEvent::RaftSnapshot {
            server,
            range: range.get(),
            last_index: snap_index,
            last_term: snap_term,
            taken,
        });
    }
    // The durable per-replica refused mark, restated per replica and carrying its range
    // (§8). A replica running on a store a re-seed rebuilt says so at every restatement,
    // as the one-group server does (node.rs:963-968): it replicates, applies and counts
    // for commit majorities, and grants no vote, no pre-vote and no lease promise for
    // the rest of its life on that store. It is traced here on a restart, where the
    // quarantine flag is what the disk held; at the re-seed itself this same
    // restatement is the replica's first, and the mark was made durable before it
    // (`reseed`). One-group `run` traces it in exactly this position, so the two
    // restatements stay comparable.
    //
    // D-083 reached the same restatement from the other side — the node emitted this
    // event for no replica at all, as the one-group server does (node.rs:975-980) — and
    // both now rest on this line. The flag here is `recovered.quarantined`, which is
    // also what the core was restored with, so `core.quarantined()` would read the same.
    // PROPOSED(D-077): Q15's whole-node refusal, and the re-seed per replica.
    // PROPOSED(D-083): the node states a quarantined replica as a server does.
    if quarantined {
        env.trace(TraceEvent::RaftReseeded {
            server,
            range: range.get(),
        });
    }
    for entry in core.log() {
        env.trace(TraceEvent::RaftAppend {
            server,
            range: range.get(),
            index: entry.index,
            entry_term: entry.term,
            hash: entry.payload.hash(),
        });
    }
    state_membership(env, server, range, core);
    env.trace(TraceEvent::RaftRecovered {
        server,
        range: range.get(),
        term: core.term(),
        applied: store.applied(),
        last_index: core.last_index(),
        incarnation: store.incarnation(),
        // What the disk said this replica is (D-067). The mark Q15 writes is the
        // quarantine flag and a fresh incarnation (D-077), so a marked replica with
        // nothing installed yet is one waiting for its re-seed — `Refused` — and a
        // marked replica that holds a snapshot has had its stream — `Quarantined`.
        // The two are one flag and two moments, and (d) is about the first of them.
        // PROPOSED(D-081): a restatement says how the replica restated (D-067).
        state: if !quarantined {
            RecoveredAs::Neither
        } else if snap_index > 0 {
            RecoveredAs::Quarantined
        } else {
            RecoveredAs::Refused
        },
    });
    restate_word(env, server, range, core);
    env.trace(TraceEvent::RaftTerm {
        server,
        range: range.get(),
        term: core.term(),
        role: "follower",
        received: None,
    });
}

/// Says of a replica whose store keeps the word that it votes again that it does, as a new core takes it from there: at
/// a start, and after an install into that store. A crash can have cut the first line of it from the trace.
// D-316
fn restate_word<E: Environment>(env: &E, server: u64, range: RangeId, core: &Raft) {
    if let Some(told_at) = core.told_at() {
        env.trace(TraceEvent::RaftVotesAgain {
            server,
            range: range.get(),
            term: core.term(),
            last_index: told_at,
            restored: true,
        });
    }
}

/// Whether an install creates the replica it fills (`RangeCreated { cause: snapshot }`):
/// SHARD.md §8's "an install on a node that held no initialised replica of the range". An
/// empty replica with no descriptor is such a one, a re-seed's user range before its
/// install. An empty replica that holds a descriptor is initialised and is not: a re-seed's
/// system range, whose descriptor and index-0 state the re-seed wrote and whose start
/// restated it, or a bootstrap's replica installed before it applied anything. Read off
/// the core alone, both were traced as created a second time, which check 8's created-twice
/// clause sees (D-116 §4).
// D-116
fn install_creates(held: bool, applied: Index, last_index: Index, snapshot: (Index, Term)) -> bool {
    !held && applied == 0 && last_index == 0 && snapshot == (0, 0)
}

/// Whether an applied index `held` past a live install's `snapshot` is kept by the
/// restatement at `Switched`: what the `apply` task, or the store, stands at above the
/// snapshot when the `raft` task steps the switch was applied after it, on top of the
/// state it installed, by a job the replaced core queued before the hold (issue #113).
/// Taking it back hands those entries to the task a second time. A held index at or
/// below the snapshot is the replaced replica's and moves up to the snapshot, which is
/// D-086's restatement. [`NodeVariant::SwitchForgetsLateApplies`] keeps nothing.
///
/// On the correct node no such job runs between a switch's numbering and `Switched`: it waits
/// (`ServerApplier::hold`, D-220). So nothing is ever past the snapshot there, and this is
/// asked for the node that lets one in ([`NodeVariant::JobsRunInsideTheSwitch`]).
///
/// The `snapshot` task's own restatement, right after the switch, reads it too: a job
/// that applied past the snapshot while `install_spans` was in flight wrote above the
/// switch, and is kept there as here (#113's review, F1). That such an index was applied
/// above the switch rests there on D-132's second re-check, which leaves only a store
/// below the snapshot to be numbered; `finish` reads the store at that re-check and asks
/// this only where it stood below, so `InstallReplacesCopiedSpan`, which skips the
/// re-check, keeps nothing there past a store that did not (#113's second review, N1).
// PROPOSED(D-126)
pub(crate) fn kept_past_the_switch(held: Index, snapshot: Index, variants: NodeVariants) -> bool {
    held > snapshot && !variants.contains(NodeVariant::SwitchForgetsLateApplies)
}

/// The generation and the voters an install's creation names (`RangeCreated { cause:
/// snapshot }`, SHARD.md §8): the descriptor the switch put in place, read back from the
/// store, and for a snapshot that carries none, which no take of this tree makes, the
/// first generation and the configuration's voters. Until D-107 the creation
/// named the first generation whatever the snapshot held.
// D-107
fn created_from(descriptor: Option<&RangeDescriptor>, config: &Configuration) -> (u64, Vec<u64>) {
    descriptor.map_or_else(
        || {
            (
                FIRST_GENERATION,
                config.voters.iter().map(|voter| voter.0).collect(),
            )
        },
        |descriptor| {
            (
                descriptor.generation,
                descriptor.voters.iter().map(|voter| voter.0).collect(),
            )
        },
    )
}

/// A replica's descriptor stated at an applied index it did not reach by an apply
/// (SHARD.md §8): the last of its restatement at its node's start, and an install
/// that changed an initialised replica's descriptor, at the snapshot's last index.
/// The index the descriptor took this value at is not kept anywhere — a split's
/// batch writes the descriptor and the applied index and no record of which change
/// wrote which, and a snapshot carries the descriptor alone — so a statement carries
/// the applied index as both `index` and `applied`. Check 7 tells it from an apply's
/// by the replica's applied index its node traced last (`RaftRecovered`, which
/// precedes both forms), and reads it at `applied`, never as a value it puts.
///
/// No read happens here: the descriptor is one the node read back already, so a
/// statement adds a record and no disk operation, and moves no schedule.
// D-107: the restatement of §8 at every start, and an install's change.
fn state_descriptor<E: Environment>(env: &E, descriptor: &RangeDescriptor, applied: Index) {
    env.trace(TraceEvent::RangeDescriptor {
        range: descriptor.range.get(),
        index: applied,
        applied,
        start: descriptor.start.clone(),
        end: descriptor.end.clone(),
        generation: descriptor.generation,
        voters: descriptor.voters.iter().map(|voter| voter.0).collect(),
        state: descriptor.state.clone(),
    });
}

/// What [`split_applied`] is wired to: the host's table, the `snapshot` task's queue, the
/// node's exclusion between a range's switch and its split's apply, and the node's variants.
// PROPOSED(D-133)
#[cfg(test)]
pub(crate) type SplitWired = (
    Arc<Mutex<BTreeMap<RangeId, RangeDescriptor>>>,
    Queue<SnapJob>,
    Arc<install::SwitchOrSplit>,
    NodeVariants,
);

/// The node [`split_applied_by`] applies a split on.
// D-214
#[cfg(test)]
pub(crate) struct SplitBy {
    /// The node: 1, 2 and 3 are the parent's voters.
    pub(crate) id: ServerId,
    /// The range layer's variants.
    pub(crate) range_variants: RangeVariants,
    /// What configuration names, for a parent that holds no descriptor.
    pub(crate) configured: BTreeMap<RangeId, RangeDescriptor>,
    /// The marks of the ranges that the node has left.
    // D-211
    pub(crate) marks: Marks,
}

#[cfg(test)]
impl SplitBy {
    /// Node 1, which has left no range.
    // D-220
    pub(crate) fn a_voter() -> Self {
        Self {
            id: ServerId(1),
            range_variants: RangeVariants::correct(),
            configured: BTreeMap::new(),
            marks: Marks::default(),
        }
    }
}

/// A split's apply as the `apply` task makes it, for `install.rs`'s directed tests of what
/// lands around a switch: the real [`ServerApplier::split`] of `parent` at `index`, cutting
/// at `key`, on a voter of three, over `store`, the host's `table`, the `snapshot` task's
/// `snaps` and the node's `switching`, under `variants`. The parent is held for it as the loop
/// holds it ([`ServerApplier::hold`]), and an entry that the store is past is skipped as the
/// loop skips it. Whether the split took.
// D-132
// PROPOSED(D-133): the exclusion shared with the task, and the node's variants.
// D-220: the loop's hold.
#[cfg(test)]
pub(crate) async fn split_applied<E: Environment>(
    env: &E,
    store: &Arc<RaftStore<E>>,
    wired: SplitWired,
    ranges: (RangeId, RangeId),
    at: (Index, &'static [u8]),
) -> bool {
    split_tried(env, store, wired, SplitBy::a_voter(), ranges, at)
        .await
        .expect("the split's apply")
}

/// [`split_applied`] on the node `by` names.
// D-214
#[cfg(test)]
pub(crate) async fn split_applied_by<E: Environment>(
    env: &E,
    store: &Arc<RaftStore<E>>,
    wired: SplitWired,
    by: SplitBy,
    ranges: (RangeId, RangeId),
    at: (Index, &'static [u8]),
) -> bool {
    split_tried(env, store, wired, by, ranges, at)
        .await
        .expect("the split's apply")
}

/// [`split_applied_by`], where the store may refuse the entry because an install moved it past
/// that meanwhile, as `SplitAppliesInsideTheSwitch` lets one do.
// D-220
#[cfg(test)]
pub(crate) async fn split_tried<E: Environment>(
    env: &E,
    store: &Arc<RaftStore<E>>,
    (table, snaps, switching, variants): SplitWired,
    by: SplitBy,
    (parent, right): (RangeId, RangeId),
    (index, key): (Index, &'static [u8]),
) -> io::Result<bool> {
    let sock = env
        .net()
        .bind(SocketAddr::from(([10, 0, 0, 1], 7100)))
        .await
        .expect("a bind");
    let config = Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)]);
    let applier = ServerApplier {
        meta_records: Mutex::default(),
        last_begun: Arc::default(),
        base_dir: PathBuf::from("/n1"),
        placeholders: Arc::default(),
        env: env.clone(),
        id: by.id,
        sock: Arc::new(Named::plain(env.clone(), sock)),
        stores: Arc::new(Mutex::new([(parent, store.clone())].into())),
        replicas: Arc::default(),
        local: Queue::new(),
        snaps,
        engine_dir: PathBuf::from("/n1"),
        node_variants: variants,
        range_variants: by.range_variants,
        cores: Variants::default(),
        descriptors: table,
        applied: Arc::new(Mutex::new(
            [(
                parent,
                Applied {
                    index: index - 1,
                    term: 1,
                    config,
                },
            )]
            .into(),
        )),
        id_block: 8,
        raft: RaftConfig::default(),
        switching,
        marks: by.marks,
        configured: Arc::new(by.configured),
    };
    let _inside = applier.hold(parent, store).await.expect("the store stays");
    if store.applied() >= index {
        return Ok(false);
    }
    let applied = applier
        .split(
            parent,
            index,
            1,
            &Bytes::from_static(key),
            right.get(),
            store,
        )
        .await?;
    Ok(matches!(applied, Some((ApplyEffect::Took, _))))
}

/// A take of `range` at `index` as the `apply` task makes it, for `install.rs`'s directed test
/// of a take that meets the clean-up of the range's old versions: the real
/// [`ServerApplier::take`] over `store`, the host's `table` and the `snapshot` task's `sock` and
/// `snaps`, under the correct node's variants.
// D-217
#[cfg(test)]
pub(crate) async fn take_made<E: Environment>(
    env: E,
    store: Arc<RaftStore<E>>,
    sock: Arc<Named<E>>,
    table: Arc<Mutex<BTreeMap<RangeId, RangeDescriptor>>>,
    snaps: Queue<SnapJob>,
    (range, index): (RangeId, Index),
) {
    let config = Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)]);
    let applier = ServerApplier {
        meta_records: Mutex::default(),
        last_begun: Arc::default(),
        base_dir: PathBuf::from("/n1"),
        placeholders: Arc::default(),
        env,
        id: ServerId(1),
        sock,
        // A job runs only on the store that the host's table has for its range (D-220).
        stores: Arc::new(Mutex::new([(range, store.clone())].into_iter().collect())),
        replicas: Arc::default(),
        local: Queue::new(),
        snaps,
        engine_dir: PathBuf::from("/n1"),
        node_variants: NodeVariants::correct(),
        range_variants: RangeVariants::correct(),
        cores: Variants::default(),
        descriptors: table,
        applied: Arc::new(Mutex::new(
            [(
                range,
                Applied {
                    index,
                    term: 1,
                    config,
                },
            )]
            .into(),
        )),
        id_block: 8,
        raft: RaftConfig::default(),
        switching: Arc::default(),
        marks: Marks::default(),
        configured: Arc::default(),
    };
    applier.take(range, &store, true).await;
}

mod rebalance;
/// How a node says in how many ranges it is not settled.
// D-320
mod settled;
pub use rebalance::RebalanceConfig;
mod votes;

#[cfg(test)]
mod collection_tests;

#[cfg(test)]
mod failed_open_tests;

#[cfg(test)]
mod fence_tests;

#[cfg(test)]
mod made_after_tests;

#[cfg(test)]
mod promise_tests;

#[cfg(test)]
mod read_row_tests;

#[cfg(test)]
mod split_first_tests;

#[cfg(test)]
mod stop_tests;

#[cfg(test)]
mod switch_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::round::Stamps;

    /// #166's review (N1): a non-voter's split apply that waits out another install,
    /// and meanwhile finds the store moved past its entry — P's own live install
    /// switched — writes nothing and leaves the entry to the install. Asking the engine
    /// again there failed "applying 9 after 20", a server failure on correct code.
    // D-107
    #[test]
    fn a_non_voters_split_that_waits_for_the_engine_leaves_an_entry_an_install_moved_past() {
        use ananke_env::sim::{Sim, SimConfig};

        // A disk whose every operation takes a millisecond or two, so the other
        // install holds the engine for several of them.
        let mut sim = Sim::new({
            let mut config = SimConfig::new(7);
            config.fs.latency_min = Duration::from_millis(1);
            config.fs.latency_max = Duration::from_millis(2);
            config
        });
        let node = sim.add_node();
        let env = sim.env(node);
        /// What the store held after: its applied index and the parent's descriptor.
        type Left = Option<(Index, Option<Bytes>)>;
        let answered: Arc<Mutex<Option<io::Result<bool>>>> = Arc::default();
        let left: Arc<Mutex<Left>> = Arc::default();
        env.clone().spawn("test", {
            let (env, answered, left) = (env.clone(), answered.clone(), left.clone());
            async move {
                let prefix = KeyPrefix::group(2);
                let (store, _) = RaftStore::open_dir(
                    env.clone(),
                    EngineConfig::new(std::path::PathBuf::from("/n1")),
                    prefix.clone(),
                )
                .await
                .expect("the store opens");
                let store = Arc::new(store);
                for index in 1..=8 {
                    store
                        .apply(index, WriteBatch::new())
                        .await
                        .expect("an empty apply");
                }
                // Another install holds the engine from here until it switches.
                let held = store.engine().delete_range(user_key(b"x")..user_key(b"y"));
                let mut batch = WriteBatch::new();
                batch.put(prefix.descriptor_key(), Bytes::from_static(b"shrunk"));
                env.clone().spawn("split", {
                    let (env, store, answered) = (env.clone(), store.clone(), answered.clone());
                    async move {
                        let outcome = apply_removing_unless_installed(
                            &env,
                            &store,
                            9,
                            &batch,
                            user_key(b"k4")..user_key(b"k8"),
                        )
                        .await;
                        *lock(&answered) = Some(outcome);
                    }
                });
                // The split's apply has asked once and been told to wait; P's own
                // install then moves the store past its entry.
                env.clock().sleep(Duration::from_micros(500)).await;
                store.installed_at(20);
                held.await.expect("the other install switches");
                while lock(&answered).is_none() {
                    env.clock().sleep(Duration::from_millis(1)).await;
                }
                let descriptor = store
                    .engine()
                    .get(&prefix.descriptor_key())
                    .await
                    .expect("a read");
                *lock(&left) = Some((store.applied(), descriptor));
            }
        });
        sim.run_for(Duration::from_secs(1));
        let answered = lock(&answered).take().expect("the split's apply answered");
        assert_eq!(
            answered.map_err(|error| error.to_string()),
            Ok(false),
            "the entry the install moved the store past is left to it"
        );
        assert_eq!(
            lock(&left).take(),
            Some((20, None)),
            "nothing of the split's batch was written"
        );
    }

    /// An environment that reads the host's descriptors table at every event traced
    /// through it, as a task on another worker of a multi-threaded runtime could read it
    /// there, and keeps what it saw (issue #183). An event traced while the table's lock
    /// is held sees nothing, and is kept as such. `split_observed`'s [`LockHook`] keeps
    /// the same read at every acquisition of the table.
    // D-114
    #[derive(Clone)]
    struct Observed {
        inner: ananke_env::sim::SimEnv,
        table: Arc<Mutex<BTreeMap<RangeId, RangeDescriptor>>>,
        seen: Arc<Mutex<Vec<Seen>>>,
    }

    /// What [`Observed`] saw at one traced event: the event's name, and the table, or
    /// `None` where its lock was held.
    type Seen = (String, Option<BTreeMap<RangeId, RangeDescriptor>>);

    /// A split's apply as [`split_observed`] reports it: its effect, or its error.
    type Answered = Option<Result<Option<ApplyEffect>, String>>;

    impl Observed {
        fn look(&self, event: &TraceEvent) {
            let name = format!("{event:?}");
            let name = name
                .split([' ', '{', '('])
                .next()
                .unwrap_or_default()
                .to_owned();
            let table = self.table.try_lock().ok().map(|held| held.clone());
            lock(&self.seen).push((name, table));
        }
    }

    impl Environment for Observed {
        type Clock = <ananke_env::sim::SimEnv as Environment>::Clock;
        type Fs = <ananke_env::sim::SimEnv as Environment>::Fs;
        type Net = <ananke_env::sim::SimEnv as Environment>::Net;
        type Rng = <ananke_env::sim::SimEnv as Environment>::Rng;

        fn clock(&self) -> &Self::Clock {
            self.inner.clock()
        }

        fn fs(&self) -> &Self::Fs {
            self.inner.fs()
        }

        fn net(&self) -> &Self::Net {
            self.inner.net()
        }

        fn rng(&self) -> &Self::Rng {
            self.inner.rng()
        }

        fn sched_rng(&self) -> &Self::Rng {
            self.inner.sched_rng()
        }

        fn range_rng(&self, range: u64) -> Self::Rng {
            self.inner.range_rng(range)
        }

        fn fresh_range_rng(&self, range: u64) -> Self::Rng {
            self.inner.fresh_range_rng(range)
        }

        fn spawn<F: std::future::Future<Output = ()> + Send + 'static>(
            &self,
            name: &'static str,
            f: F,
        ) -> ananke_env::TaskHandle {
            self.inner.spawn(name, f)
        }

        fn trace(&self, event: TraceEvent) {
            self.look(&event);
            self.inner.trace(event);
        }

        fn decision(&self) -> Decision {
            self.inner.decision()
        }

        fn trace_decided(&self, decided: Decision, event: TraceEvent) {
            self.look(&event);
            self.inner.trace_decided(decided, event);
        }
    }

    /// The name [`split_observed`]'s hook keeps a read under.
    // D-114
    const AN_ACQUISITION: &str = "an acquisition of the table";

    /// Runs `ServerApplier::split` of `parent` at index 9, cutting at `k5` with `right`
    /// the right half's id, on node `id` of the configuration {1, 2, 3}, on a host whose
    /// table starts as `before`, through [`Observed`] and a [`LockHook`] on that table.
    /// What they saw, the table after, and the apply's effect.
    // D-114
    fn split_observed(
        parent: &RangeDescriptor,
        before: &BTreeMap<RangeId, RangeDescriptor>,
        id: ServerId,
        right: RangeId,
    ) -> (Vec<Seen>, BTreeMap<RangeId, RangeDescriptor>, Answered) {
        use ananke_env::sim::{Sim, SimConfig};

        let mut sim = Sim::new(SimConfig::new(7));
        let node = sim.add_node();
        let table: Arc<Mutex<BTreeMap<RangeId, RangeDescriptor>>> =
            Arc::new(Mutex::new(before.clone()));
        let seen: Arc<Mutex<Vec<Seen>>> = Arc::default();
        let env = Observed {
            inner: sim.env(node),
            table: table.clone(),
            seen: seen.clone(),
        };
        LOCK_HOOK.with(|hook| {
            let address = Arc::as_ptr(&table) as usize;
            let (table, seen) = (table.clone(), seen.clone());
            *hook.borrow_mut() = Some(Box::new(move |what| {
                if what == address {
                    let held = table.try_lock().ok().map(|held| held.clone());
                    lock(&seen).push((AN_ACQUISITION.to_owned(), held));
                }
            }));
        });
        let answered: Arc<Mutex<Answered>> = Arc::default();
        env.clone().spawn("test", {
            let (env, table, answered, parent) =
                (env.clone(), table.clone(), answered.clone(), parent.clone());
            async move {
                let prefix = KeyPrefix::group(parent.range.get());
                let (store, _) = RaftStore::open_dir(
                    env.clone(),
                    EngineConfig::new(PathBuf::from("/n1")),
                    prefix.clone(),
                )
                .await
                .expect("the store opens");
                let store = Arc::new(store);
                for index in 1..=8 {
                    let mut batch = WriteBatch::new();
                    if index == 1 {
                        batch.put(prefix.descriptor_key(), parent.encode());
                    }
                    store.apply(index, batch).await.expect("an apply");
                }
                let sock = env
                    .net()
                    .bind(SocketAddr::from(([10, 0, 0, 1], 7000)))
                    .await
                    .expect("a bind");
                let config = Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)]);
                let applier = ServerApplier {
                    meta_records: Mutex::default(),
                    last_begun: Arc::default(),
                    base_dir: PathBuf::from("/n1"),
                    placeholders: Arc::default(),
                    env: env.clone(),
                    id,
                    sock: Arc::new(Named::plain(env.clone(), sock)),
                    stores: Arc::default(),
                    replicas: Arc::default(),
                    local: Queue::new(),
                    snaps: Queue::new(),
                    engine_dir: PathBuf::from("/n1"),
                    node_variants: NodeVariants::correct(),
                    range_variants: RangeVariants::correct(),
                    cores: Variants::default(),
                    descriptors: table,
                    applied: Arc::new(Mutex::new(
                        [(
                            parent.range,
                            Applied {
                                index: 8,
                                term: 1,
                                config,
                            },
                        )]
                        .into(),
                    )),
                    id_block: 8,
                    raft: RaftConfig::default(),
                    switching: Arc::default(),
                    marks: Marks::default(),
                    configured: Arc::default(),
                };
                let outcome = applier
                    .split(
                        parent.range,
                        9,
                        1,
                        &Bytes::from_static(b"k5"),
                        right.get(),
                        &store,
                    )
                    .await;
                *lock(&answered) = Some(
                    outcome
                        .map(|done| done.map(|(effect, _)| effect))
                        .map_err(|error| error.to_string()),
                );
            }
        });
        sim.run_for(Duration::from_secs(1));
        LOCK_HOOK.with(|hook| *hook.borrow_mut() = None);
        let seen = lock(&seen).clone();
        let table = lock(&table).clone();
        let answered = lock(&answered).take();
        (seen, table, answered)
    }

    /// The split [`split_observed`] runs, and the tables a reader can find through it.
    // D-114
    struct SplitCase {
        r: RangeId,
        parent: RangeDescriptor,
        right: RangeDescriptor,
        /// P's descriptor, before the split, beside the range next to it.
        before: BTreeMap<RangeId, RangeDescriptor>,
        /// P narrowed and R: a voter's table after the split, beside the range next to it.
        after: BTreeMap<RangeId, RangeDescriptor>,
        /// P narrowed and no R: a non-voter's table after the split, and on a voter the
        /// state no reader may find, beside the range next to it.
        between: BTreeMap<RangeId, RangeDescriptor>,
    }

    /// P, range 4 over `[k0, k9)`, split at `k5` into R, range 9, with range 5 beside it.
    // D-114
    fn split_case() -> SplitCase {
        let p = RangeId(4);
        let r = RangeId(9);
        let voters = vec![ServerId(1), ServerId(2), ServerId(3)];
        let parent = RangeDescriptor {
            range: p,
            start: user_key(b"k0"),
            end: user_key(b"k9"),
            generation: FIRST_GENERATION,
            voters: voters.clone(),
            state: RangeState::Live,
            since: 0,
        };
        let beside = RangeDescriptor {
            range: RangeId(5),
            start: user_key(b"k9"),
            end: user_key(b"kz"),
            generation: FIRST_GENERATION,
            voters: voters.clone(),
            state: RangeState::Live,
            since: 0,
        };
        let left = RangeDescriptor {
            end: user_key(b"k5"),
            generation: FIRST_GENERATION + 1,
            ..parent.clone()
        };
        let right = RangeDescriptor {
            range: r,
            start: user_key(b"k5"),
            end: user_key(b"k9"),
            generation: FIRST_GENERATION + 1,
            voters,
            state: RangeState::Live,
            since: 0,
        };
        SplitCase {
            r,
            before: [(p, parent.clone()), (beside.range, beside.clone())].into(),
            after: [
                (p, left.clone()),
                (r, right.clone()),
                (beside.range, beside.clone()),
            ]
            .into(),
            between: [(p, left), (beside.range, beside)].into(),
            parent,
            right,
        }
    }

    /// Issue #183: a split's apply puts both halves' descriptors in the host's table in
    /// one acquisition of it. This runs `ServerApplier::split` itself on a voter of P. It
    /// reads the table two ways: at every event the apply traces ([`Observed`]), and at the
    /// top of every acquisition of the table ([`LockHook`]), where a second acquisition
    /// finds what a reader between the two would find. Before the fix (b1da6ec), P's
    /// narrowed descriptor went in before R's `RangeCreated` trace and R's after it. A
    /// reader there found P off R's span and no R, and the overlap rule admitted a
    /// placeholder's install of R.
    ///
    /// It holds four things:
    /// - every table read is P's descriptor alone, before the change, or P narrowed with
    ///   R, after it, with the range beside P untouched;
    /// - the overlap rule itself (`install::admission`, on the correct range layer)
    ///   refuses an install of R into a placeholder on both of those tables, which the
    ///   check before the run holds;
    /// - the state between, P narrowed with R absent, is one that rule admits, so it is
    ///   the state no reader may find;
    /// - the apply acquires the table twice, and finds P's descriptor alone each time. The
    ///   first only reads: it looks whether R is here already, or a part of it (D-214). The
    ///   second puts both halves in, and was the only one before D-214.
    ///
    /// **What fails it.** A return to one acquisition for each half, in either order, under
    /// the helper or not, with or without an event traced between them, and whichever of them
    /// holds its guard across that event.
    ///
    /// **What it does not see.**
    /// - A direct `self.descriptors.lock()` bypasses [`LockHook`], so neither the read nor
    ///   the count sees it. A grep finds no such site in the crate today.
    /// - [`Observed`] reads only at traced events and nothing is traced after the helper,
    ///   so on this tree the only table either read finds is `before`. The hook at a next
    ///   acquisition is what sees the far side of a first one.
    /// - Both descriptors in one acquisition past `open_sibling(..).await` pass these.
    ///   `every_seed_passes_on_the_correct_node_under_the_raft_sweeps_arms` catches R's
    ///   descriptor landing past that await (`sim/tests/node.rs`, D-109 §1.6's rule), not
    ///   two acquisitions as such.
    // D-114
    #[test]
    fn a_voters_split_puts_both_descriptors_in_the_hosts_table_in_one_acquisition() {
        use crate::install::{Admission, admission};

        let case = split_case();
        let left_none = Marks::default();
        let refuses_r = |held: &BTreeMap<RangeId, RangeDescriptor>| {
            admission(
                case.r,
                Some(&case.right),
                held,
                Some(&left_none),
                RangeVariants::correct(),
            ) == Admission::Overlaps
        };
        assert!(
            refuses_r(&case.before) && refuses_r(&case.after),
            "the overlap rule refuses R's install on P alone and on both halves"
        );
        assert!(
            !refuses_r(&case.between),
            "the overlap rule admits R's install on P narrowed with R absent"
        );

        let (seen, table, answered) =
            split_observed(&case.parent, &case.before, ServerId(1), case.r);
        assert_eq!(
            answered,
            Some(Ok(Some(ApplyEffect::Took))),
            "a voter's split"
        );
        let names: Vec<&str> = seen.iter().map(|(name, _)| name.as_str()).collect();
        for traced in ["RangeSplit", "RangeDescriptor", "RangeCreated"] {
            assert!(
                names.contains(&traced),
                "the voter's split traced {traced}: {names:?}"
            );
        }
        for (name, held) in &seen {
            let Some(held) = held else {
                continue;
            };
            assert!(
                *held == case.before || *held == case.after,
                "at {name} a reader found the table {held:?}: neither P's descriptor alone \
                 nor both halves"
            );
            // Implied by the assertion above and the check before the run, so it cannot
            // fire while that assertion allows only those two tables.
            assert!(
                refuses_r(held),
                "at {name} the overlap rule admits a placeholder's install of R on {held:?}"
            );
        }
        assert_eq!(
            table, case.after,
            "a voter's table holds P narrowed and R, and the range beside untouched"
        );
        assert_eq!(
            acquisitions(&seen),
            [Some(&case.before), Some(&case.before)],
            "a voter's split acquires the table twice, to ask for R and to put both halves in, \
             and the first changes nothing: {names:?}"
        );
    }

    /// The table as each acquisition of it found it, in order.
    // D-214
    fn acquisitions(seen: &[Seen]) -> Vec<Option<&BTreeMap<RangeId, RangeDescriptor>>> {
        seen.iter()
            .filter(|(name, _)| name == AN_ACQUISITION)
            .map(|(_, held)| held.as_ref())
            .collect()
    }

    /// A non-voter of P is in no configuration of R and makes no R at the split, so an
    /// install is how R would reach it, and the overlap rule admitting one there is right.
    /// Its table goes from P to P narrowed in one acquisition, with the range beside P
    /// untouched. The acquisition before it only looks whether R is here already, or a part of
    /// it (D-214). See the voter's test for what these read and what they do not see.
    // D-114
    #[test]
    fn a_non_voters_split_puts_ps_descriptor_in_the_hosts_table_in_one_acquisition() {
        let case = split_case();
        let (seen, table, answered) =
            split_observed(&case.parent, &case.before, ServerId(4), case.r);
        assert_eq!(
            answered,
            Some(Ok(Some(ApplyEffect::Took))),
            "a non-voter's split"
        );
        for (name, held) in &seen {
            let Some(held) = held else {
                continue;
            };
            assert!(
                *held == case.before || *held == case.between,
                "at {name} a reader of a non-voter's table found {held:?}: neither P's \
                 descriptor nor P narrowed"
            );
        }
        assert_eq!(
            table, case.between,
            "a non-voter's table holds P narrowed and no R, and the range beside untouched"
        );
        assert_eq!(
            acquisitions(&seen),
            [Some(&case.before), Some(&case.before)],
            "a non-voter's split acquires the table twice, to ask for R and to put P's \
             descriptor in, and the first changes nothing: {seen:?}"
        );
    }

    /// What a split takes for its right half R in the host's table (D-214): R itself, as the
    /// split makes it or some changes later, and a range that R has split into, over a part of
    /// R's span. It takes no other range for it. The parent is none, though the table has it over
    /// R's span before the split. A range that the parent came of is none, and can stand over
    /// R's span too, where its own log has not brought it to that split yet. A later range that
    /// begins or ends where R's span does is none: the parent can split the half that it keeps
    /// here again later, and that split's right half can reach the node first. A voter makes R
    /// beside both.
    // D-214
    #[test]
    fn a_split_takes_no_older_range_and_no_neighbour_for_its_right_half() {
        let case = split_case();
        let parent = RangeDescriptor {
            generation: 3,
            ..case.parent
        };
        let span = user_key(b"k5")..parent.end.clone();
        let over = |range, start: &[u8], end: &[u8], generation| RangeDescriptor {
            range: RangeId(range),
            start: user_key(start),
            end: user_key(end),
            generation,
            ..parent.clone()
        };
        let older = over(2, b"a", b"z", 2);
        let later = over(10, b"k3", b"k5", 5);
        for (here, is_held) in [
            (over(9, b"k5", b"k9", 4), true),
            (over(9, b"k5", b"k7", 6), true),
            (over(12, b"k7", b"k9", 5), true),
            (parent.clone(), false),
            (older.clone(), false),
            (later.clone(), false),
            (over(11, b"k9", b"kz", 5), false),
        ] {
            let what = format!("{here:?}");
            let table = [(here.range, here)].into();
            assert_eq!(
                right_half_is_held(&parent, &span, &table),
                is_held,
                "{what}"
            );
        }
        assert!(!right_half_is_held(&parent, &span, &BTreeMap::new()));

        let beside_them = |of_the_split: &[RangeDescriptor]| -> BTreeMap<_, _> {
            let others = [older.clone(), later.clone()];
            let all = of_the_split.iter().cloned().chain(others);
            all.map(|here| (here.range, here)).collect()
        };
        let before = beside_them(std::slice::from_ref(&parent));
        let (_, table, _) = split_observed(&parent, &before, ServerId(1), case.r);
        let halves = [over(4, b"k0", b"k5", 4), over(9, b"k5", b"k9", 4)];
        assert_eq!(
            table,
            beside_them(&halves),
            "a voter makes R beside the range that P came of and beside one of the half P keeps"
        );
    }

    /// Where a range id is taken twice (`IdBlockResumed`), a split can name its own range as
    /// its right half. The apply holds that range already, so it takes no second hold of it,
    /// which it would wait for without end, and every range of the node with it. The parent
    /// itself is no right half, so the apply makes the right half under the parent's id, as it
    /// did before D-214, and check 18 reads the reused id.
    // D-214
    #[test]
    fn a_split_whose_right_half_is_its_own_range_does_not_wait_for_itself() {
        let case = split_case();
        let p = case.parent.range;
        let (seen, table, answered) = split_observed(&case.parent, &case.before, ServerId(1), p);
        assert_eq!(
            answered,
            Some(Ok(Some(ApplyEffect::Took))),
            "the split's apply ends"
        );
        let made = RangeDescriptor {
            range: p,
            ..case.right.clone()
        };
        assert_eq!(table.get(&p), Some(&made), "the right half has P's id");
        assert!(
            seen.iter().any(|(name, _)| name == "RangeCreated"),
            "and it is made: {seen:?}"
        );
    }

    /// #166's review (N4): an install's creation names the generation and the voters of
    /// the descriptor its snapshot put in place — a re-seeded replica installed from a
    /// range that has split is created at the split's generation — and the first
    /// generation only for a snapshot that carries no descriptor. This holds the reading
    /// itself, which a revert of its call site passes. What reaches the call site in a
    /// run is a re-seed after a split, `reseed::run_after_split`, whose test fails on that
    /// revert (issue #172; D-115).
    // D-107
    // D-115: the run that holds the call site, named above.
    #[test]
    fn an_install_creation_names_the_snapshots_generation_and_voters() {
        let split = RangeDescriptor {
            range: RangeId(4),
            start: user_key(b"k4"),
            end: user_key(b"k5"),
            generation: 2,
            voters: vec![ServerId(1), ServerId(2), ServerId(3)],
            state: RangeState::Live,
            since: 0,
        };
        let config = Configuration::of(&[ServerId(4), ServerId(5)]);
        assert_eq!(created_from(Some(&split), &config), (2, vec![1, 2, 3]));
        assert_eq!(created_from(None, &config), (FIRST_GENERATION, vec![4, 5]));
    }

    /// An install creates only a replica that holds no descriptor and nothing else: what
    /// a re-seed's user range is before its install. A re-seed's system range holds the
    /// descriptor its re-seed wrote, and a bootstrap's replica the one its bootstrap
    /// wrote, each at applied 0 with an empty log, and neither is created (D-116
    /// §4). `split::run_cut_from_the_start` reaches the second in a run.
    // D-116
    #[test]
    fn an_install_creates_only_a_replica_that_holds_no_descriptor() {
        assert!(
            install_creates(false, 0, 0, (0, 0)),
            "a re-seed's user range"
        );
        assert!(
            !install_creates(true, 0, 0, (0, 0)),
            "an empty replica that holds a descriptor is initialised"
        );
        assert!(
            !install_creates(false, 3, 3, (0, 0)),
            "a replica that applied"
        );
        assert!(
            !install_creates(false, 0, 2, (0, 0)),
            "a replica with a log"
        );
        assert!(
            !install_creates(false, 0, 0, (5, 2)),
            "a replica with a snapshot"
        );
    }

    /// The restatement at `Switched` moves the `apply` task's applied index, and the
    /// store's, up to the snapshot and never back (issue #113). A switch to 383 stepped
    /// after a job the replaced core queued before the hold applied 384 to 386 keeps
    /// 386: taken back to 383, the task applies 384 to 386 again when the new replica's
    /// first `Apply` names them, and where that job's record compacted the replica past
    /// them the `Apply` starts at 387 and the task fails the range, "apply of 387 after
    /// 383". A replaced replica's index at or below the snapshot moves up to it, which is
    /// D-086's restatement unchanged.
    ///
    /// The pair is [`NodeVariant::SwitchForgetsLateApplies`], which takes it back. This
    /// holds the rule, as `install_creates`' test above holds its reading; its two call
    /// sites in `installed`, which no sweep reaches at its tiers (PROPOSED D-126 measures
    /// the late job; seed 13283 of the sharded sweep, past the nightly's range, reached it
    /// on D-126's own tree and failed on #225's window on the correct node too, and on the
    /// Stage C integration's tree reaches it on neither schedule, D-126 sections 6 and 7),
    /// are held by the test below, and the watermark's half of the same variant is paired
    /// in `round`.
    // PROPOSED(D-126)
    #[test]
    fn the_restatement_at_switched_keeps_what_was_applied_past_the_snapshot() {
        let correct = NodeVariants::correct();
        assert!(
            kept_past_the_switch(386, 383, correct),
            "entries applied after the switch are kept"
        );
        assert!(
            !kept_past_the_switch(383, 383, correct),
            "the snapshot itself"
        );
        assert!(
            !kept_past_the_switch(380, 383, correct),
            "the replaced replica's index moves up to the snapshot"
        );
        let buggy = NodeVariants::of(&[NodeVariant::SwitchForgetsLateApplies]);
        assert!(
            !kept_past_the_switch(386, 383, buggy),
            "the variant takes the late job's applies back to the snapshot"
        );
        assert!(!kept_past_the_switch(380, 383, buggy));
    }

    /// A replica that has heard no leader for so long that its node asks whether it is still of use tells the meta range of
    /// its range too, where it asks for votes. One that waits for a word asks for none.
    // D-326
    #[test]
    fn a_replica_that_asks_for_votes_in_vain_tells_the_meta_range_of_its_range() {
        use crate::collection::QuietRanges;
        use ananke_env::sim::{Sim, SimConfig};
        const R2: RangeId = RangeId(2);

        let mut sim = Sim::new(SimConfig::new(7));
        let node = sim.add_node();
        let env = sim.env(node);
        let told: Arc<Mutex<Vec<[usize; 2]>>> = Arc::default();
        env.clone().spawn("test", {
            let (env, told) = (env.clone(), told.clone());
            async move {
                let mut host = install_host(&env, 0, NodeVariants::correct()).await;
                let config = Configuration::of(&host.initial);
                let pause = Duration::from_secs(1);
                let untold = RangeVariants::of(&[RangeVariant::LeaderlessRangeUntold]);
                let right = RangeVariants::correct();
                for (rule, marked, variants) in [
                    (true, false, right),
                    (true, true, right),
                    (false, false, right),
                    (true, false, untold),
                ] {
                    host.raft.names_stores = rule;
                    host.raft.rebuilt_stores_vote = rule;
                    host.range_variants = variants;
                    host.meta = Queue::new();
                    host.quiet = Some(Arc::new(Mutex::new(QuietRanges::new(pause))));
                    let mut core = Raft::restore_compacted(
                        ServerId(1),
                        config.clone(),
                        RaftConfig {
                            range: R2.get(),
                            ..host.raft.clone()
                        },
                        7,
                        2,
                        None,
                        0,
                        0,
                        None,
                        Vec::new(),
                        marked,
                    );
                    for _ in 0..1_000 {
                        core.step(Input::Tick);
                    }
                    let mut cores = Cores::new(NodeVariants::correct());
                    cores.insert(R2, core);
                    // The first look starts the clock. The third and the fifth come as a question is due.
                    for _ in 0..5 {
                        host.ticked(&cores);
                        env.clock().sleep(pause / 2).await;
                    }
                    let own = lock(&host.descriptors)[&R2].clone();
                    let says = |job: &MetaJob| match job {
                        MetaJob::Send { range, descriptor } => *range == R2 && *descriptor == own,
                        _ => false,
                    };
                    let asks = |job: &MetaJob| matches!(job, MetaJob::CheckRemoval(_));
                    lock(&told).push([host.meta.count(says), host.meta.count(asks)]);
                }
            }
        });
        sim.run_for(Duration::from_secs(20));
        assert_eq!(*lock(&told), [[2, 2], [0, 2], [0, 2], [0, 2]]);
    }

    #[test]
    fn collection_waits_for_a_committed_entry_that_has_not_applied() {
        use crate::collection::QuietRanges;
        use ananke_env::sim::{Sim, SimConfig};

        let mut sim = Sim::new(SimConfig::new(7));
        let node = sim.add_node();
        let env = sim.env(node);
        let checked = Arc::new(Mutex::new(false));
        let finished = checked.clone();
        env.clone().spawn("collection", async move {
            let range = RangeId(2);
            let mut host = install_host(&env, 0, NodeVariants::correct()).await;
            let mut core = Raft::new(
                host.id,
                Configuration::of(&host.initial),
                host.raft.clone(),
                7,
            );
            core.step(Input::Message {
                from: ServerId(2),
                message: Message::AppendEntries {
                    term: 1,
                    prev_index: 0,
                    prev_term: 0,
                    entries: vec![Entry {
                        index: 1,
                        term: 1,
                        payload: Payload::Noop,
                    }],
                    commit: 1,
                    sent: 0,
                    settled: false,
                },
                now: 0,
            });
            assert_eq!((core.commit(), core.applied()), (1, 0));
            let mut cores = Cores::new(NodeVariants::correct());
            cores.insert(range, core.clone());
            let interval = Duration::from_secs(1);
            let mut quiet = QuietRanges::new(interval);
            let last_contact = env.clock().now();
            assert!(quiet.due(&cores, last_contact).is_empty());
            assert_eq!(
                quiet.due(&cores, last_contact.checked_add(interval).unwrap()),
                [(range, last_contact)]
            );
            host.quiet = Some(Arc::new(Mutex::new(quiet)));
            let descriptor = lock(&host.descriptors)[&range].clone();
            let proof = Local::RemovalVerified(RemovalProof {
                excluded_at: descriptor.generation + 1,
                seq: 1,
                open: Vec::new(),
                heir: None,
                candidate: RemovalCandidate {
                    node: host.id,
                    incarnation: lock(&host.stores)[&range].incarnation(),
                    descriptor,
                    last_contact,
                },
            });
            assert!(matches!(host.local_core(&proof, &core), CoreWork::Step));
            assert!(host.jobs.is_empty());
            let store = lock(&host.stores)[&range].clone();
            store.installed_at(1);
            let (floor, floor_term) = core.snapshot();
            let mut restored = Raft::restore_compacted(
                host.id,
                Configuration::of(&host.initial),
                host.raft.clone(),
                7,
                core.term(),
                None,
                floor,
                floor_term,
                None,
                core.log().to_vec(),
                false,
            );
            restored.step(Input::Applied(store.applied()));
            assert_eq!((restored.commit(), restored.applied()), (0, 1));
            let work = host.local_core(&proof, &restored);
            assert!(matches!(work, CoreWork::Hold(HeldFor::Removal)));
            assert_eq!(
                host.jobs
                    .count(|job| matches!(job.work, ApplyWork::Collect(_))),
                1
            );
            *lock(&finished) = true;
        });
        sim.run_for(Duration::from_secs(1));
        assert!(*lock(&checked));
    }

    /// A range that the host of [`install_host`] holds nothing of.
    const R9: RangeId = RangeId(9);

    /// `message` from `from` for [`R9`], as the node hands it to a host with no core of it.
    fn for_r9(env: &ananke_env::sim::SimEnv, from: ServerId, message: Message) -> Unheld {
        Unheld {
            range: R9,
            from,
            sender: None,
            message,
            stamps: Stamps {
                decided: env.decision(),
                received: None,
            },
        }
    }

    /// The server's half of D-312. A request for a vote leaves with the number of the store in the table, and one that
    /// names no store leaves as it is. The core hears the answer and the word that are for that store, and once another
    /// store stands in the table neither of them.
    #[test]
    fn a_host_names_its_store_to_whom_it_asks_and_hears_only_what_is_for_that_store() {
        use ananke_env::sim::{Sim, SimConfig};
        const R2: RangeId = RangeId(2);
        let mut sim = Sim::new(SimConfig::new(7));
        let node_id = sim.add_node();
        let env = sim.env(node_id);
        let finished = Arc::new(Mutex::new(false));
        env.clone().spawn("test", {
            let (env, finished) = (env.clone(), finished.clone());
            async move {
                let mut host = install_host(&env, 28, NodeVariants::correct()).await;
                host.raft.names_stores = true;
                let mine = lock(&host.stores)[&R2].incarnation();
                let ask = |asker| Message::RequestVote {
                    term: 3,
                    last_index: 28,
                    last_term: 2,
                    transfer: false,
                    asker,
                };
                let mut named = ask(Some(Incarnation(0)));
                host.stamp(R2, &mut named);
                assert_eq!(
                    named,
                    ask(Some(Incarnation(mine))),
                    "the number of the store that asks"
                );
                let mut bare = ask(None);
                host.stamp(R2, &mut bare);
                assert_eq!(bare, ask(None), "a request without a number");
                let yes = |store| Message::RequestVoteResponse {
                    term: 3,
                    granted: true,
                    asker: Some(Incarnation(store)),
                };
                let word = |store| Message::SettledAppend {
                    holds: false,
                    store: Incarnation(store),
                    term: 3,
                    prev_index: 28,
                    prev_term: 2,
                    entries: Vec::new(),
                    commit: 28,
                    sent: 0,
                };
                let takes = |message| match host.heard(R2, message) {
                    Some(Message::AppendEntries { settled, .. }) => settled,
                    other => panic!("an append is heard in any case, and not as {other:?}"),
                };
                assert_eq!(
                    host.heard(R2, yes(mine)),
                    Some(yes(mine)),
                    "the answer for this store"
                );
                assert!(takes(word(mine)), "the word for this store is not taken");
                let before = mine + 1;
                assert_eq!(
                    host.heard(R2, yes(before)),
                    None,
                    "a yes for another store is heard"
                );
                assert!(!takes(word(before)), "the word for another store is taken");
                lock(&host.stores).remove(&R2);
                assert_eq!(
                    host.heard(R2, yes(mine)),
                    None,
                    "a yes for a store that is gone is heard"
                );
                assert!(
                    !takes(word(mine)),
                    "the word for a store that is gone is taken"
                );
                *lock(&finished) = true;
            }
        });
        sim.run_for(Duration::from_secs(1));
        assert!(*lock(&finished), "the test ran to its end");
    }

    /// A live replica with its task and store applied through `held`.
    pub(super) async fn install_host(
        env: &ananke_env::sim::SimEnv,
        held: Index,
        variants: NodeVariants,
    ) -> ServerHost<ananke_env::sim::SimEnv> {
        const R2: RangeId = RangeId(2);
        let (store, _) = RaftStore::open_dir(
            env.clone(),
            EngineConfig::new(PathBuf::from("/n1")),
            KeyPrefix::group(R2.get()),
        )
        .await
        .expect("the store opens");
        let store = Arc::new(store);
        store.installed_at(held);
        let voters = vec![ServerId(1), ServerId(2), ServerId(3)];
        let config = Configuration::of(&voters);
        let descriptor = RangeDescriptor {
            range: R2,
            start: Bytes::from_static(b"k0"),
            end: Bytes::from_static(b"k9"),
            generation: FIRST_GENERATION,
            voters: voters.clone(),
            state: RangeState::Live,
            since: 0,
        };
        let sock = env
            .net()
            .bind(SocketAddr::from(([10, 0, 0, 1], 7000)))
            .await
            .expect("a bind");
        ServerHost {
            space: Arc::new(crate::room::AlwaysRoom),
            marks: Marks::default(),
            env: env.clone(),
            id: ServerId(1),
            sock: Arc::new(Named::plain(env.clone(), sock)),
            addrs: BTreeMap::new(),
            peer_lookup: None,
            quiet: None,
            local: Queue::new(),
            stores: Arc::new(Mutex::new([(R2, store)].into())),
            left_records: Mutex::default(),
            reads_outstanding: READS_OUTSTANDING,
            lease_reads: true,
            parked: Mutex::default(),
            last_begun: Arc::default(),
            replicas: Arc::default(),
            jobs: Queue::new(),
            answers: Queue::new(),
            snaps: Queue::new(),
            ranges: Vec::new(),
            initial: voters,
            raft: RaftConfig::default(),
            variants: Variants::default(),
            node: variants,
            range_variants: RangeVariants::correct(),
            confirmed_in: Mutex::default(),
            gaps: Mutex::new(Gaps::default()),
            descriptors: Arc::new(Mutex::new([(R2, descriptor)].into())),
            led: Mutex::new(BTreeMap::new()),
            meta: Queue::new(),
            ids: Arc::new(Mutex::new(IdBlocks::new(1))),
            refill_at: 0,
            applied: Arc::new(Mutex::new(
                [(
                    R2,
                    Applied {
                        index: held,
                        term: 2,
                        config,
                    },
                )]
                .into(),
            )),
            placeholders: Arc::default(),
            on_a_reseed: false,
            office: None,
            switching: Arc::default(),
            votes: None,
            merges: Merges::new(client_addr(), None, None),
        }
    }

    /// A node that is asked by one that counts gives no value while its log holds a split that it has yet to apply,
    /// committed or not, or a right half has its store and no core. The rebalancer gets its answer all the same.
    // D-320
    #[test]
    fn a_node_that_has_yet_to_apply_a_split_gives_no_value_to_one_that_counts() {
        use ananke_env::sim::{Sim, SimConfig};

        const R2: RangeId = RangeId(2);
        let mut sim = Sim::new(SimConfig::new(7));
        let node = sim.add_node();
        let env = sim.env(node);
        let finished = Arc::new(Mutex::new(false));
        env.clone().spawn("test", {
            let (env, finished) = (env.clone(), finished.clone());
            async move {
                let host = install_host(&env, 0, NodeVariants::correct()).await;
                let answers = async |cores: &Cores, client: u64| {
                    let request = Request {
                        client,
                        seq: 1,
                        command: Command::NodeSummary,
                    };
                    let asked = Local::Request {
                        range: ROOT_RANGE,
                        from: SocketAddr::from(([10, 0, 0, 3], 7000)),
                        request,
                    };
                    assert!(
                        host.inspect_local(&asked, cores),
                        "the node answers by itself"
                    );
                    let (_, answer) = host.answers.pop().await.expect("an answer");
                    let answer = RangedResponse::decode(answer).expect("it reads");
                    let Reply::Outcome(Outcome::Value(value)) = answer.response.reply else {
                        panic!("another answer: {answer:?}");
                    };
                    value.map(|value| NodeSummary::decode(value).expect("a summary"))
                };
                let of = |voters: &[u64]| {
                    let voters: Vec<ServerId> = voters.iter().copied().map(ServerId).collect();
                    let config = RaftConfig {
                        range: R2.get(),
                        ..RaftConfig::default()
                    };
                    let mut core = Raft::new(ServerId(1), Configuration::of(&voters), config, 7);
                    core.step(Input::Campaign);
                    core
                };
                let split = Command::Split {
                    key: Bytes::from_static(b"k5"),
                    right: 10,
                };
                let put = Command::Put {
                    key: Bytes::from_static(b"k5"),
                    value: Bytes::from_static(b"v"),
                };
                let counts = settled::settled_client(ServerId(3));
                let balances = rebalance::rebalance_client(ServerId(3));
                let mut cores = Cores::new(NodeVariants::correct());
                assert_eq!(
                    answers(&cores, counts).await,
                    None,
                    "a store without its core"
                );
                // Committed, and then applied. Nothing else in the log keeps the answer back.
                let mut core = of(&[1]);
                core.step(Input::Applied(1));
                core.step(Input::Propose(put.encode()));
                assert!(core.applied() < core.last_index());
                cores.insert(R2, core);
                let names = |said: Option<NodeSummary>| said.map(|said| said.replicas.len());
                assert_eq!(names(answers(&cores, counts).await), Some(1), "a write");
                let mut core = of(&[1]);
                core.step(Input::Applied(1));
                core.step(Input::Propose(split.encode()));
                assert_eq!((core.commit(), core.applied()), (2, 1));
                cores.insert(R2, core);
                assert_eq!(
                    names(answers(&cores, counts).await),
                    None,
                    "a committed split"
                );
                assert_eq!(
                    names(answers(&cores, balances).await),
                    Some(1),
                    "the rebalancer"
                );
                let mut core = of(&[1]);
                core.step(Input::Applied(1));
                core.step(Input::Propose(split.encode()));
                core.step(Input::Applied(2));
                cores.insert(R2, core);
                assert_eq!(
                    names(answers(&cores, counts).await),
                    Some(1),
                    "an applied split"
                );
                // On a leader of three that no follower has answered since.
                let mut core = of(&[1, 2, 3]);
                let term = core.term() + 1;
                for message in [
                    Message::PreVoteResponse {
                        term,
                        granted: true,
                    },
                    Message::RequestVoteResponse {
                        term,
                        granted: true,
                        asker: None,
                    },
                ] {
                    core.step(Input::Message {
                        from: ServerId(2),
                        message,
                        now: 0,
                    });
                }
                core.step(Input::Propose(split.encode()));
                assert_eq!((core.commit(), core.last_index()), (0, 2));
                cores.insert(R2, core);
                assert_eq!(
                    names(answers(&cores, counts).await),
                    None,
                    "one that is not committed"
                );
                *lock(&finished) = true;
            }
        });
        sim.run_for(Duration::from_secs(1));
        assert!(*lock(&finished), "the test ran to its end");
    }

    /// The restatement at `Switched` through `ServerHost::installed` itself, at both of its
    /// call sites, the `apply` task's applied state and the store's applied index (#113's
    /// review, F2): the test above holds the rule, and either call site made to skip it
    /// passed every test of the tree. R2's task and store stand at `held` when the host
    /// steps a switch to a snapshot at 30. At 32, what a late job applied past the
    /// snapshot, the correct host leaves both at 32 and `SwitchForgetsLateApplies` takes
    /// both back to 30. At 28, a replaced replica's index, both move up to 30 on either,
    /// which is D-086's restatement unchanged.
    // PROPOSED(D-126)
    #[test]
    fn the_host_keeps_at_switched_what_the_task_and_the_store_applied_past_the_snapshot() {
        use ananke_env::sim::{Sim, SimConfig};

        const R2: RangeId = RangeId(2);
        /// What the host left: whether it built the switched replica, the `apply` task's
        /// applied index and the store's.
        type Restated = Option<(bool, Option<Index>, Index)>;
        for (held, buggy, expected) in [
            (32, false, 32),
            (32, true, 30),
            (28, false, 30),
            (28, true, 30),
        ] {
            let mut sim = Sim::new(SimConfig::new(7));
            let node = sim.add_node();
            let env = sim.env(node);
            let restated: Arc<Mutex<Restated>> = Arc::default();
            env.clone().spawn("test", {
                let (env, restated) = (env.clone(), restated.clone());
                async move {
                    let variants = if buggy {
                        NodeVariants::of(&[NodeVariant::SwitchForgetsLateApplies])
                    } else {
                        NodeVariants::correct()
                    };
                    let host = install_host(&env, held, variants).await;
                    let store = lock(&host.stores)[&R2].clone();
                    let descriptor = lock(&host.descriptors)[&R2].clone();
                    let config = Configuration::of(&host.initial);
                    let core = Raft::new(
                        ServerId(1),
                        config.clone(),
                        RaftConfig {
                            range: R2.get(),
                            ..RaftConfig::default()
                        },
                        7,
                    );
                    let at = Identity {
                        term: 2,
                        last_index: 30,
                        last_term: 2,
                        take: 0,
                    };
                    let switched = host.installed(
                        R2,
                        &core,
                        &at,
                        &config,
                        Some(&descriptor),
                        Some(&descriptor),
                    );
                    let task = lock(&host.applied).get(&R2).map(|state| state.index);
                    *lock(&restated) = Some((switched.is_some(), task, store.applied()));
                }
            });
            sim.run_for(Duration::from_secs(1));
            let restated = lock(&restated).take();
            assert_eq!(
                restated,
                Some((true, Some(expected), expected)),
                "held {held}, buggy: {buggy}: the replica built, the task's applied index and \
                 the store's"
            );
        }
    }

    /// The core that an install makes keeps the longest promise that it can have made, as the
    /// core of a server that starts does (RAFT.md §1). The replica can have answered its leader
    /// just before the install, and the new core knows nothing of that. So for one minimum
    /// election timeout it refuses a pre-vote and ignores a vote request. The host has two ways
    /// to such a core, and both are held here: a live install's takes the place of the core
    /// that was there, and a placeholder's creates the replica.
    ///
    /// The pair is `PromiseForgottenAtStart`, under which the new core votes at once. A host
    /// that called it a core that has promised nothing (`Raft::promised_nothing`) would make
    /// the same mistake. The sweeps hardly see that one: of a thousand seeds of the node sweep
    /// two do.
    // D-215
    #[test]
    fn the_core_that_an_install_makes_keeps_the_longest_promise() {
        use ananke_env::sim::{Sim, SimConfig};

        const R2: RangeId = RangeId(2);
        #[derive(Clone, Copy, Debug)]
        enum Install {
            Live,
            Placeholder,
        }

        let made_by = |install: Install, variant: Variant| -> Raft {
            let mut sim = Sim::new(SimConfig::new(7));
            let node = sim.add_node();
            let env = sim.env(node);
            let made: Arc<Mutex<Option<Box<Raft>>>> = Arc::default();
            env.clone().spawn("test", {
                let (env, made) = (env.clone(), made.clone());
                async move {
                    let mut host = install_host(&env, 28, NodeVariants::correct()).await;
                    host.raft.variants = variant.into();
                    let config = Configuration::of(&host.initial);
                    let descriptor = lock(&host.descriptors).get(&R2).cloned().map(Box::new);
                    let switched = Local::Snapshot(SnapAnswer::Switched {
                        range: R2,
                        at: Identity {
                            term: 2,
                            last_index: 30,
                            last_term: 2,
                            take: 0,
                        },
                        config: Box::new(config.clone()),
                        descriptor: descriptor.clone(),
                        before: descriptor,
                        decided: env.decision(),
                    });
                    let core = match install {
                        Install::Live => {
                            let held = Raft::restore_compacted(
                                host.id,
                                config.clone(),
                                RaftConfig {
                                    range: R2.get(),
                                    ..host.raft.clone()
                                },
                                7,
                                2,
                                None,
                                28,
                                2,
                                Some(config),
                                Vec::new(),
                                false,
                            );
                            match host.local_core(&switched, &held) {
                                CoreWork::Restore(core) => Some(core),
                                _ => None,
                            }
                        }
                        Install::Placeholder => {
                            // The store as the task opened it, on what the switch wrote.
                            lock(&host.stores)[&R2].restate_after_install(2, None, 31, 30, 30);
                            lock(&host.placeholders).insert(R2);
                            host.local_insert(&switched).map(|(core, _)| core)
                        }
                    };
                    *lock(&made) = core;
                }
            });
            sim.run_for(Duration::from_secs(1));
            let core = lock(&made).take();
            *core.expect("the switch makes a core")
        };
        // What the core answers server 2, which asks in the next term and has the whole log.
        let answers = |core: &Raft, message: Message| -> Option<bool> {
            let outputs = core.clone().step(Input::Message {
                from: ServerId(2),
                message,
                now: 0,
            });
            outputs.iter().find_map(|output| match output {
                Output::Send {
                    message:
                        Message::PreVoteResponse { granted, .. }
                        | Message::RequestVoteResponse { granted, .. },
                    ..
                } => Some(*granted),
                _ => None,
            })
        };
        let pre_vote = Message::PreVote {
            term: 3,
            last_index: 30,
            last_term: 2,
        };
        let vote = Message::RequestVote {
            term: 3,
            last_index: 30,
            last_term: 2,
            transfer: false,
            asker: None,
        };

        let (timeout, _) = RaftConfig::default().election_ticks;
        for install in [Install::Live, Install::Placeholder] {
            for (variant, promised) in [
                (Variant::Correct, timeout),
                (Variant::PromiseForgottenAtStart, 0),
            ] {
                let mut core = made_by(install, variant);
                assert_eq!((core.term(), core.leader()), (2, None));
                assert_eq!(core.snapshot(), (30, 2));
                for tick in 0..=timeout {
                    let expected = if tick < promised {
                        (Some(false), None)
                    } else {
                        (Some(true), Some(true))
                    };
                    assert_eq!(
                        (
                            answers(&core, pre_vote.clone()),
                            answers(&core, vote.clone())
                        ),
                        expected,
                        "{install:?}, {variant:?}, {tick} ticks after the install: the answers \
                         to a pre-vote and to a vote request"
                    );
                    core.step(Input::Tick);
                }
            }
        }
    }

    /// What the host makes of a switch rests on the descriptor that its table held until then.
    /// The `snapshot` task put the installed one there at the switch and says which one stood
    /// there before (D-220). A replica with none is a creation. One whose span the switch moved
    /// is hosted at the new span, and its new descriptor is stated. One whose descriptor the
    /// switch left as it was is neither.
    ///
    /// Under `JobsRunInsideTheSwitch` the table still has the earlier one when the host steps
    /// `Switched`, and the host puts the installed one there itself. The rest is the same.
    // D-107, D-116
    // D-220
    #[test]
    fn the_host_reads_a_switch_by_the_descriptor_that_stood_before_it() {
        use ananke_env::sim::{Sim, SimConfig, TraceRecord};

        const R2: RangeId = RangeId(2);
        /// What the host makes of it: a creation, the end of the span that it hosts the range
        /// at anew, and the generation that it states.
        type Read = (bool, Option<Bytes>, Option<u64>);
        let of = |end: &'static str, generation: u64| RangeDescriptor {
            range: R2,
            start: Bytes::from_static(b"k0"),
            end: Bytes::from_static(end.as_bytes()),
            generation,
            voters: vec![ServerId(1), ServerId(2), ServerId(3)],
            state: RangeState::Live,
            since: 0,
        };
        let (wide, narrow) = (of("k9", 1), of("k5", 2));
        let cases: [(Option<RangeDescriptor>, Read); 3] = [
            (None, (true, None, None)),
            (
                Some(wide),
                (false, Some(Bytes::from_static(b"k5")), Some(2)),
            ),
            (Some(narrow.clone()), (false, None, None)),
        ];
        for (before, expected) in cases {
            for variants in [
                NodeVariants::correct(),
                NodeVariants::of(&[NodeVariant::JobsRunInsideTheSwitch]),
            ] {
                let mut sim = Sim::new(SimConfig::new(7));
                let node = sim.add_node();
                let env = sim.env(node);
                let hosted: Arc<Mutex<Option<Option<Bytes>>>> = Arc::default();
                env.clone().spawn("test", {
                    let (env, hosted) = (env.clone(), hosted.clone());
                    let (before, narrow) = (before.clone(), narrow.clone());
                    async move {
                        let host = install_host(&env, 0, variants).await;
                        let at_the_host = variants.contains(NodeVariant::JobsRunInsideTheSwitch);
                        let table = if at_the_host {
                            before.clone()
                        } else {
                            Some(narrow.clone())
                        };
                        *lock(&host.descriptors) =
                            table.map(|held| (R2, held)).into_iter().collect();
                        let core = Raft::new(
                            ServerId(1),
                            Configuration::of(&host.initial),
                            RaftConfig {
                                range: R2.get(),
                                ..RaftConfig::default()
                            },
                            7,
                        );
                        let answer = SnapAnswer::Switched {
                            range: R2,
                            at: Identity {
                                term: 2,
                                last_index: 30,
                                last_term: 2,
                                take: 0,
                            },
                            config: Box::new(Configuration::of(&host.initial)),
                            descriptor: Some(Box::new(narrow.clone())),
                            before: before.filter(|_| !at_the_host).map(Box::new),
                            decided: env.decision(),
                        };
                        let work = host.local_core(&Local::Snapshot(answer), &core);
                        assert!(matches!(work, CoreWork::Restore(_)), "a replica is built");
                        assert_eq!(lock(&host.descriptors).get(&R2), Some(&narrow), "the table");
                        *lock(&hosted) = Some(host.snaps.remove_first(|_| true).map(|job| {
                            let SnapJob::Host { spans, .. } = job else {
                                panic!("the host hosts the range")
                            };
                            spans[1].end.clone()
                        }));
                    }
                });
                sim.run_for(Duration::from_secs(1));
                let hosted = lock(&hosted).take().expect("the host stepped the switch");
                let trace = sim.trace();
                let created = |record: &TraceRecord| {
                    matches!(record.event, TraceEvent::RangeCreated { range: 2, .. })
                };
                let stated = |record: &TraceRecord| match record.event {
                    TraceEvent::RangeDescriptor { generation, .. } => Some(generation),
                    _ => None,
                };
                let read: Read = (
                    trace.iter().any(created),
                    hosted,
                    trace.iter().find_map(stated),
                );
                assert_eq!(read, expected, "before: {before:?}, {variants}");
            }
        }
    }

    /// D-133 hands a durable switch's hold to the host until restatement. D-134
    /// releases the old core on abandonment or when the switch builds no replica.
    // PROPOSED(D-133), PROPOSED(D-134), PROPOSED(D-151)
    #[test]
    fn each_install_answer_releases_the_held_work_on_the_right_replica() {
        use ananke_env::sim::{Sim, SimConfig};

        const R2: RangeId = RangeId(2);
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        enum Finish {
            Restored,
            NoSpan,
            Abandoned,
        }

        let snapshot = Identity {
            term: 2,
            last_index: 30,
            last_term: 2,
            take: 0,
        };
        for finish in [Finish::Restored, Finish::NoSpan, Finish::Abandoned] {
            let mut sim = Sim::new(SimConfig::new(7));
            let node_id = sim.add_node();
            let env = sim.env(node_id);
            let local = Queue::new();
            let finished = Arc::new(Mutex::new(false));
            env.clone().spawn("test", {
                let (env, local, finished) = (env.clone(), local.clone(), finished.clone());
                async move {
                    let host = install_host(&env, 28, NodeVariants::correct()).await;
                    if finish == Finish::NoSpan {
                        lock(&host.descriptors).remove(&R2);
                    }
                    lock(&host.replicas).insert(R2, Arc::new(Mutex::new(Replica::new())));
                    let config = Configuration::of(&host.initial);
                    let core = Raft::restore_compacted(
                        host.id,
                        config.clone(),
                        RaftConfig {
                            range: R2.get(),
                            ..host.raft.clone()
                        },
                        7,
                        2,
                        None,
                        28,
                        2,
                        Some(config.clone()),
                        Vec::new(),
                        false,
                    );
                    let mut cores = Cores::new(host.node);
                    cores.insert(R2, core);
                    let answers = host.answers.clone();
                    let switching = host.switching.clone();
                    let snaps = host.snaps.clone();
                    let store = lock(&host.stores)[&R2].clone();
                    let applied = host.applied.clone();
                    let stores = Arc::as_ptr(&host.stores) as usize;
                    let task = TaskConfig {
                        id: host.id,
                        tick: Duration::from_secs(2),
                        ranges: RangeVariants::correct(),
                        variants: host.node,
                        cores: Variants::correct(),
                    };
                    let mut node = Node::new(env.clone(), task, cores, Outbox::new(), host);
                    local.push(Local::Snapshot(SnapAnswer::Ready {
                        range: R2,
                        from: ServerId(2),
                        at: snapshot,
                        open: Vec::new(),
                    }));
                    // This request must stay queued until the install releases the core.
                    local.push(Local::Request {
                        range: R2,
                        from: client_addr(),
                        request: Request {
                            client: 1,
                            seq: 7,
                            command: Command::Transfer { to: 2 },
                        },
                    });
                    let restated_while_held = Arc::new(Mutex::new(false));
                    env.clone().spawn("finish", {
                        let (env, local, answers, switching) = (
                            env.clone(),
                            local.clone(),
                            answers.clone(),
                            switching.clone(),
                        );
                        let restated_while_held = restated_while_held.clone();
                        async move {
                            let Some(SnapJob::Finish { held, .. }) = snaps.pop().await else {
                                panic!("Ready must take the install hold")
                            };
                            assert_eq!(held, env.decision(), "the hold was taken on this step");
                            env.clock().sleep(Duration::from_millis(5)).await;
                            assert!(answers.is_empty(), "the transfer stayed behind the hold");
                            let answer = if finish == Finish::Abandoned {
                                SnapAnswer::Abandoned {
                                    range: R2,
                                    decided: held,
                                }
                            } else {
                                switching.enter(&env, R2).await.until_switched(None);
                                if finish == Finish::Restored {
                                    // Observe both indices at the store lookup that traces the
                                    // restored replica. A split must still be excluded here.
                                    LOCK_HOOK.with(|hook| {
                                        *hook.borrow_mut() = Some(Box::new(move |address| {
                                            if address == stores
                                                && store.applied() == 30
                                                && applied
                                                    .try_lock()
                                                    .is_ok_and(|task| task[&R2].index == 30)
                                                && switching.holds(R2)
                                            {
                                                *lock(&restated_while_held) = true;
                                            }
                                        }));
                                    });
                                }
                                SnapAnswer::Switched {
                                    range: R2,
                                    at: snapshot,
                                    config: Box::new(config),
                                    descriptor: None,
                                    before: None,
                                    decided: held,
                                }
                            };
                            local.push(Local::Snapshot(answer));
                            local.close();
                        }
                    });
                    node.raft(&Inbox::new(1024), &local)
                        .await
                        .expect("the raft task finished");
                    LOCK_HOOK.with(|hook| *hook.borrow_mut() = None);
                    assert!(
                        !switching.holds(R2),
                        "{finish:?} left the switch holding the range"
                    );
                    assert!(
                        !node.cores().installing(R2),
                        "{finish:?} left the core held"
                    );
                    assert_eq!(node.meters().locals_held, 1);
                    let (to, bytes) = answers
                        .remove_first(|_| true)
                        .expect("the held transfer was stepped");
                    assert_eq!(to, client_addr());
                    assert_eq!(
                        RangedResponse::decode(bytes).expect("the transfer's answer decodes"),
                        RangedResponse {
                            range: R2,
                            response: Response {
                                client: 1,
                                seq: 7,
                                reply: Reply::Outcome(Outcome::Done),
                            },
                        }
                    );
                    assert!(answers.is_empty(), "the transfer was answered once");
                    let restored = finish == Finish::Restored;
                    let expected = if restored { 30 } else { 28 };
                    assert_eq!(node.cores().core(R2).unwrap().snapshot(), (expected, 2));
                    assert_eq!(*lock(&restated_while_held), restored);
                    *lock(&finished) = true;
                }
            });
            sim.run_for(Duration::from_secs(1));
            assert!(*lock(&finished), "{finish:?} did not finish");
            let trace = sim.trace();
            let restored = trace.iter().any(|r| {
                matches!(
                    r.event,
                    TraceEvent::RaftRecovered {
                        server: 1,
                        range: 2,
                        applied: 30,
                        ..
                    }
                )
            });
            assert_eq!(restored, finish == Finish::Restored);
            let released: Vec<_> = trace
                .iter()
                .filter(|r| {
                    matches!(
                        r.event,
                        TraceEvent::RaftSnapshotReleased {
                            server: 1,
                            range: 2
                        }
                    )
                })
                .collect();
            if finish == Finish::Restored {
                assert!(
                    released.is_empty(),
                    "RaftRecovered records the restored replica"
                );
            } else {
                let [release] = released.as_slice() else {
                    panic!("{finish:?} must trace one release")
                };
                assert_eq!(
                    release.at.duration_since(release.decided),
                    Duration::from_millis(5),
                    "release carries the decision that took the hold"
                );
            }
        }
    }

    /// A range that has ended for good gets no placeholder and no answer, whatever comes for it. One
    /// that this node has only left gets both.
    // D-260: one way to take a replica off a node.
    #[test]
    fn a_range_that_has_ended_for_good_gets_no_placeholder() {
        crate::install::tests::on_a_node_with_a_disk(|env| async move {
            for (excluded_at, made) in [(crate::collection::NEVER, false), (7, true)] {
                let mut host = install_host(&env, 0, NodeVariants::correct()).await;
                let left = crate::collection::Mark {
                    excluded_at,
                    term: 3,
                    vote: None,
                };
                host.marks = Marks::as_left(&[(R9, left)]);
                let append = Message::AppendEntries {
                    term: 3,
                    prev_index: 11,
                    prev_term: 2,
                    entries: Vec::new(),
                    commit: 11,
                    sent: 0,
                    settled: false,
                };
                let asks = Message::PreVote {
                    term: 4,
                    last_index: 11,
                    last_term: 3,
                };
                for message in [append, asks] {
                    let answer = host.unheld(for_r9(&env, ServerId(2), message));
                    let silent = answer.early.is_empty() && answer.persist.is_none();
                    assert!(made || silent, "nothing is answered");
                }
                assert_eq!(lock(&host.placeholders).contains(&R9), made);
            }
        });
    }

    /// What a placeholder says of the loss. On a node whose engine a re-seed built its answer
    /// carries the re-seeded mark, for the engine that the node lost may have held a replica
    /// of the range, and that replica may have voted. On any other node nothing was lost and
    /// the answer carries no mark: of two new servers that both had one, each would keep the
    /// leader waiting for the other. The node before D-212 marks neither.
    // D-212: a re-seeded follower counts behind a fence.
    #[test]
    fn a_placeholder_marks_its_answer_only_on_an_engine_that_a_reseed_built() {
        use ananke_env::sim::{Sim, SimConfig};

        let mut sim = Sim::new(SimConfig::new(7));
        let node = sim.add_node();
        let env = sim.env(node);
        let seen: Arc<Mutex<Vec<bool>>> = Arc::default();
        env.clone().spawn("test", {
            let (env, seen) = (env.clone(), seen.clone());
            async move {
                let mut host = install_host(&env, 0, NodeVariants::correct()).await;
                for (on_a_reseed, variants) in [
                    (true, Variants::default()),
                    (false, Variants::default()),
                    (true, Variants::of(&[Variant::ReseededCountsAtOnce])),
                ] {
                    host.on_a_reseed = on_a_reseed;
                    host.variants = variants;
                    let append = Message::AppendEntries {
                        term: 3,
                        prev_index: 11,
                        prev_term: 2,
                        entries: Vec::new(),
                        commit: 11,
                        sent: 0,
                        settled: false,
                    };
                    let outputs = host.unheld(for_r9(&env, ServerId(2), append)).early;
                    let marks = outputs.iter().filter_map(|output| match output {
                        Output::Send {
                            to: ServerId(2),
                            message:
                                Message::AppendEntriesResponse {
                                    success: false,
                                    refused: true,
                                    reseeded,
                                    ..
                                },
                        } => Some(*reseeded),
                        _ => None,
                    });
                    lock(&seen).extend(marks);
                }
            }
        });
        sim.run_for(Duration::from_secs(1));
        assert_eq!(*lock(&seen), [true, false, false]);
    }

    /// What the placeholder of [`R9`] answers `message` of server 2, once what it writes for it is
    /// on the disk: the answer's term, and whether it says yes.
    // D-251
    async fn answers_r9(
        env: &ananke_env::sim::SimEnv,
        host: &ServerHost<ananke_env::sim::SimEnv>,
        message: Message,
    ) -> Option<(Term, bool)> {
        let answer = host.unheld(for_r9(env, ServerId(2), message));
        if let Some(write) = answer.persist {
            write.await.expect("written");
        }
        let mut sent = Vec::new();
        for output in answer.early.iter().chain(&answer.later) {
            let Output::Send { message, .. } = output else {
                continue;
            };
            sent.push(match message {
                Message::PreVoteResponse { term, granted }
                | Message::RequestVoteResponse { term, granted, .. } => (*term, *granted),
                Message::AppendEntriesResponse { term, success, .. } => (*term, *success),
                other => panic!("no answer of a placeholder: {other:?}"),
            });
        }
        assert!(sent.len() <= 1, "one message has one answer: {sent:?}");
        sent.pop()
    }

    /// The three messages of server 2 that a placeholder answers.
    fn pre_vote_in(term: Term) -> Message {
        Message::PreVote {
            term,
            last_index: 11,
            last_term: 1,
        }
    }

    fn vote_in(term: Term, transfer: bool) -> Message {
        Message::RequestVote {
            term,
            last_index: 11,
            last_term: 1,
            transfer,
            asker: None,
        }
    }

    fn append_in(term: Term) -> Message {
        Message::AppendEntries {
            term,
            prev_index: 11,
            prev_term: 1,
            entries: Vec::new(),
            commit: 11,
            sent: 0,
            settled: false,
        }
    }

    /// Beside a leader a placeholder answers as any server does, and so it does for one minimum
    /// election timeout after its node's start: it grants no pre-vote, and gives a candidate no
    /// answer but where a leader hands over to it. An append of an earlier term than its promise is
    /// refused with the promise's term, and is no leader heard (SHARD.md §5, Q22).
    // D-251
    #[test]
    fn a_placeholder_votes_for_nobody_while_it_hears_a_leader() {
        use ananke_env::sim::{Sim, SimConfig};

        let mut sim = Sim::new(SimConfig::new(7));
        let node = sim.add_node();
        let env = sim.env(node);
        let ended = Arc::new(Mutex::new(false));
        env.clone().spawn("test", {
            let ended = ended.clone();
            async move {
                let mut host = install_host(&env, 0, NodeVariants::correct()).await;
                let anchor = lock(&host.stores)[&RangeId(2)].clone();
                let (marks, unread) = (Marks::default(), BTreeSet::new());
                host.votes = Some(votes::Votes::new(&env, anchor, marks, unread, &host.raft));
                let ask = |message| answers_r9(&env, &host, message);
                // A leader that is there may not have been heard yet.
                assert_eq!(ask(pre_vote_in(2)).await, Some((0, false)));
                assert_eq!(ask(vote_in(2, false)).await, None);
                env.clock().sleep(Duration::from_millis(99)).await;
                assert_eq!(ask(pre_vote_in(2)).await, Some((0, false)), "99 ms");
                env.clock().sleep(Duration::from_millis(1)).await;
                assert_eq!(ask(pre_vote_in(2)).await, Some((2, true)), "100 ms");
                // A leader of term 2 is heard, and has gone.
                assert_eq!(ask(append_in(2)).await, Some((2, false)));
                assert_eq!(ask(pre_vote_in(3)).await, Some((0, false)));
                assert_eq!(ask(vote_in(3, false)).await, None);
                env.clock().sleep(Duration::from_millis(100)).await;
                assert_eq!(ask(pre_vote_in(3)).await, Some((3, true)));
                assert_eq!(ask(vote_in(4, false)).await, Some((4, true)));
                // An append from before the promise. Its sender leads no more.
                assert_eq!(ask(append_in(3)).await, Some((4, false)));
                assert_eq!(ask(pre_vote_in(5)).await, Some((5, true)));
                // The promised term's own leader, which then hands over.
                assert_eq!(ask(append_in(4)).await, Some((4, false)));
                assert_eq!(ask(vote_in(5, false)).await, None);
                assert_eq!(ask(vote_in(5, true)).await, Some((5, true)));
                *lock(&ended) = true;
            }
        });
        sim.run_for(Duration::from_secs(2));
        assert!(*lock(&ended));
    }

    /// A placeholder gives no candidate an answer, and says nothing of a promise, where its node's
    /// engine may have held the range: where the node has left it (D-211), where a re-seed built the
    /// engine, and where a start found something of the range that is neither a replica nor a promise
    /// (SHARD.md §5, Q22).
    // D-251
    #[test]
    fn a_placeholder_is_silent_where_its_engine_may_have_held_the_range() {
        use ananke_env::sim::{Sim, SimConfig};

        let mut sim = Sim::new(SimConfig::new(7));
        let node = sim.add_node();
        let env = sim.env(node);
        let ended = Arc::new(Mutex::new(false));
        env.clone().spawn("test", {
            let ended = ended.clone();
            async move {
                let mut host = install_host(&env, 0, NodeVariants::correct()).await;
                let anchor = lock(&host.stores)[&RangeId(2)].clone();
                let mark = Mark {
                    excluded_at: 4,
                    term: 1,
                    vote: None,
                };
                let left = || Marks::as_left(&[(R9, mark)]);
                // The last one has nothing against it. Nothing was promised before it either.
                for (what, marks, rebuilt, unread) in [
                    ("it left the range", left(), false, BTreeSet::new()),
                    ("a rebuilt engine", Marks::default(), true, BTreeSet::new()),
                    ("not read", Marks::default(), false, BTreeSet::from([R9])),
                    ("nothing", Marks::default(), false, BTreeSet::new()),
                ] {
                    let votes = votes::Votes::new(&env, anchor.clone(), marks, unread, &host.raft);
                    host.votes = Some(votes);
                    host.on_a_reseed = rebuilt;
                    env.clock().sleep(Duration::from_millis(100)).await;
                    let may = what == "nothing";
                    let yes = |term| may.then_some((term, true));
                    let nothing_kept = TraceEvent::RangePromised {
                        range: R9.get(),
                        term: 0,
                        vote: None,
                    };
                    match host.placeholder_made(R9) {
                        Some(Output::Trace(said)) if may => assert_eq!(said, nothing_kept),
                        None if !may => {}
                        other => panic!("{what}: {other:?}"),
                    }
                    let pre = answers_r9(&env, &host, pre_vote_in(2)).await;
                    let vote = answers_r9(&env, &host, vote_in(2, true)).await;
                    assert_eq!((pre, vote), (yes(2), yes(2)), "{what}");
                }
                *lock(&ended) = true;
            }
        });
        sim.run_for(Duration::from_secs(2));
        assert!(*lock(&ended));
    }

    /// A start tells the ranges on the disk from what the node has promised, and both from a group
    /// that is neither: one with a replica's state and no descriptor, one whose descriptor cannot be
    /// read, and one whose descriptor has a span that is no user range's. No node that is right
    /// writes any of these.
    // D-251
    #[test]
    fn a_start_counts_what_it_cannot_read_neither_as_a_range_nor_as_a_promise() {
        use ananke_env::sim::{Sim, SimConfig};
        use ananke_raft::store::promise_into;

        let mut sim = Sim::new(SimConfig::new(7));
        let node = sim.add_node();
        let env = sim.env(node);
        let found: Arc<Mutex<Option<Discovered>>> = Arc::default();
        env.clone().spawn("test", {
            let found = found.clone();
            async move {
                let config = EngineConfig::new(PathBuf::from("/n1"));
                let (store, _) = RaftStore::open_dir(env, config, KeyPrefix::group(2))
                    .await
                    .expect("the store opens");
                let voters = vec![ServerId(1), ServerId(2), ServerId(3)];
                let plain = Configuration::of(&voters);
                let described = |range, start, end| RangeDescriptor {
                    range,
                    start,
                    end,
                    generation: FIRST_GENERATION,
                    voters: voters.clone(),
                    state: RangeState::Live,
                    since: 0,
                };
                let (m, z) = (user_key(b"m"), user_key(b"z"));
                let mut batch = WriteBatch::new();
                promise_into(&KeyPrefix::group(9), 3, Some(ServerId(2)), &mut batch);
                for (group, descriptor) in [
                    (10, None),
                    (11, Some(Bytes::from_static(b"no descriptor"))),
                    (12, Some(described(RangeId(12), m, z).encode())),
                    (
                        13,
                        Some(described(RangeId(13), Bytes::new(), Bytes::new()).encode()),
                    ),
                ] {
                    let prefix = KeyPrefix::group(group);
                    split_state_into(&prefix, &plain, 40, (1, None), 5, false, &mut batch);
                    if let Some(descriptor) = descriptor {
                        batch.put(prefix.descriptor_key(), descriptor);
                    }
                }
                store.engine().write(batch, true).await.expect("a write");
                let (start, end) = (Bytes::new(), Bytes::new());
                let id = RangeId(2);
                let named = [Range { id, start, end }];
                let on_disk = discover_ranges(store.engine(), &named).await;
                *lock(&found) = Some(on_disk.expect("a scan"));
            }
        });
        sim.run_for(Duration::from_secs(1));
        let found = lock(&found).take().expect("it was read");
        let spans: Vec<_> = (found.ranges.iter())
            .map(|range| (range.id, &range.start[..], &range.end[..]))
            .collect();
        assert_eq!(spans, [(RangeId(12), &b"m"[..], &b"z"[..])]);
        let vote = Some(ServerId(2));
        assert_eq!(found.promises, [(R9, Promise { term: 3, vote })]);
        let unread = [RangeId(10), RangeId(11), RangeId(13)];
        assert_eq!(found.unread, BTreeSet::from(unread));
    }

    /// A placeholder's vote is on the disk before its answer leaves, whoever makes the replica
    /// meanwhile waits for it and reads it, and the next start finds it (SHARD.md §5, Q22).
    // D-251
    #[test]
    fn a_placeholders_vote_is_written_before_its_answer_and_before_a_maker_reads_it() {
        use ananke_env::sim::{Sim, SimConfig};

        let asks = |term, transfer| Message::RequestVote {
            term,
            last_index: 11,
            last_term: 1,
            transfer,
            // D-312: the placeholder gives the number back.
            asker: Some(Incarnation(77)),
        };
        // What the maker read, and the steps that were taken, in their order.
        let steps: Arc<Mutex<Vec<String>>> = Arc::default();
        let mut sim = Sim::new(SimConfig::new(7));
        let node = sim.add_node();
        let env = sim.env(node);
        env.clone().spawn("test", {
            let (env, steps) = (env.clone(), steps.clone());
            async move {
                let mut host = install_host(&env, 0, NodeVariants::correct()).await;
                let anchor = lock(&host.stores)[&RangeId(2)].clone();
                let (marks, unread) = (Marks::default(), BTreeSet::new());
                host.votes = Some(votes::Votes::new(&env, anchor, marks, unread, &host.raft));
                // Until then the node may not have heard a leader that is there.
                env.clock().sleep(Duration::from_secs(1)).await;
                let answer = host.unheld(for_r9(&env, ServerId(2), asks(2, false)));
                let sends = |outputs: &[Output]| {
                    let sent = |output: &&Output| matches!(output, Output::Send { .. });
                    outputs.iter().filter(sent).count()
                };
                assert_eq!((sends(&answer.early), sends(&answer.later)), (0, 1));
                // The write is under way: the placeholder answers nobody.
                let second = host.candidate_asks(&for_r9(&env, ServerId(3), asks(3, false)));
                assert!(second.early.is_empty() && second.persist.is_none());
                assert!(second.later.is_empty());
                env.spawn("maker", {
                    let (env, steps) = (env.clone(), steps.clone());
                    let switching = host.switching.clone();
                    async move {
                        let span = Bytes::from_static(b"m")..Bytes::from_static(b"z");
                        let hold = switching.enter_to_make(&env, R9, span).await;
                        let hard = switching.hard_state(R9, (1, None), RangeVariants::correct());
                        lock(&steps).push(format!("the maker starts with {hard:?}"));
                        drop(hold);
                    }
                });
                env.clock().sleep(Duration::from_millis(50)).await;
                lock(&steps).push("the write begins".to_owned());
                answer.persist.expect("a write").await.expect("written");
                lock(&steps).push("the answer may leave".to_owned());
                env.clock().sleep(Duration::from_millis(50)).await;
                // A replica is on the node: the host looked before it was, and asks under the hold.
                let descriptor = lock(&host.descriptors)[&RangeId(2)].clone();
                lock(&host.descriptors).insert(R9, descriptor);
                let late = host.candidate_asks(&for_r9(&env, ServerId(3), asks(3, false)));
                assert!(late.early.is_empty() && late.persist.is_none() && late.later.is_empty());
                lock(&steps).push("a replica is there".to_owned());
            }
        });
        sim.run_for(Duration::from_secs(3));
        assert_eq!(
            *lock(&steps),
            [
                "the write begins",
                "the answer may leave",
                "the maker starts with (2, Some(ServerId(2)))",
                "a replica is there",
            ]
        );
        // What the placeholder promised is of the step that took the request, as its vote is,
        // though both are said once the write is done, 50 ms later.
        let trace = sim.trace();
        let said = |event: fn(&TraceEvent) -> bool| {
            let mut said = trace.iter().filter(|record| event(&record.event));
            let record = said.next().expect("it was said");
            assert!(said.next().is_none(), "and said once");
            (record.decided, record.at)
        };
        let promised =
            said(|event| matches!(event, TraceEvent::RangePromised { vote: Some(_), .. }));
        let voted = said(|event| matches!(event, TraceEvent::RaftVote { granted: true, .. }));
        assert_eq!(promised, voted);
        assert!(promised.0 + Duration::from_millis(50) <= promised.1);
        sim.crash(node);
        sim.restart(node);
        let env = sim.env(node);
        let found: Arc<Mutex<Vec<(RangeId, Promise)>>> = Arc::default();
        env.clone().spawn("the next start", {
            let found = found.clone();
            async move {
                let config = EngineConfig::new(PathBuf::from("/n1"));
                let (store, _) = RaftStore::open_dir(env, config, KeyPrefix::group(2))
                    .await
                    .expect("the store opens");
                let on_disk = discover_ranges(store.engine(), &[]).await.expect("a scan");
                *lock(&found) = on_disk.promises;
            }
        });
        sim.run_for(Duration::from_secs(1));
        let vote = Some(ServerId(2));
        assert_eq!(*lock(&found), [(R9, Promise { term: 2, vote })]);
    }

    /// A request for a vote that comes while the node makes a replica of the range is answered once,
    /// by the replica's core and before its first tick (SHARD.md §5, Q22): one that comes while the
    /// maker has the range, and one that comes while the core is on its way to the `raft` task. One
    /// of an earlier term, or of the same one, changes nothing, and one of a later term takes its
    /// place. Where no replica comes of it, nothing is left of the request. One that comes while a
    /// placeholder's vote is being written is answered after that. The core starts with what the
    /// placeholder promised, so it refuses the second candidate of a term.
    ///
    /// The pair: `VoteRequestNotKept` drops each of them, and the candidate waits for its timeout.
    // D-251
    #[test]
    fn a_request_for_a_vote_waits_for_the_replica_that_is_being_made() {
        use ananke_env::sim::{Sim, SimConfig};

        /// A term and the candidate that asks in it.
        type Ask = (Term, u64);
        #[derive(Clone, Copy, Default)]
        struct Asks {
            /// Before anyone makes a replica, all at once.
            placeholder: &'static [Ask],
            /// While a maker has the range that ends with no replica.
            in_vain: &'static [Ask],
            /// While the maker of the replica has the range.
            held: &'static [Ask],
            /// Once the replica is in the table, and before the `raft` task has its core.
            made: &'static [Ask],
        }
        /// The votes of the range in their order, as (term, candidate, granted).
        type Votes = Vec<(Term, u64, bool)>;
        /// Those, and the answers that left.
        type Seen = (Votes, Vec<(Term, bool)>);

        let run = |variants: RangeVariants, asks: Asks| -> Seen {
            let address = SocketAddr::from(([10, 0, 0, 1], 7404));
            let mut sim = Sim::new(SimConfig::new(7));
            let node = sim.add_node();
            let env = sim.env(node);
            let left: Arc<Mutex<Vec<(Term, bool)>>> = Arc::default();
            env.clone().spawn("test", {
                let (env, left) = (env.clone(), left.clone());
                async move {
                    let socket = env.net().bind(address).await.expect("a bind");
                    env.clone().spawn("listen", async move {
                        while let Ok((_, frame)) = socket.recv().await {
                            for tagged in decode(&frame).expect("a batch frame").messages {
                                let Message::RequestVoteResponse {
                                    term,
                                    granted,
                                    asker: Some(Incarnation(77)),
                                } = tagged.frame.message
                                else {
                                    panic!("an answer to a candidate: {tagged:?}")
                                };
                                assert_eq!(tagged.range, R9);
                                lock(&left).push((term, granted));
                            }
                        }
                    });
                    let mut host = install_host(&env, 0, NodeVariants::correct()).await;
                    let r2 = RangeId(2);
                    let anchor = lock(&host.stores)[&r2].clone();
                    let (marks, unread) = (Marks::default(), BTreeSet::new());
                    let votes = votes::Votes::new(&env, anchor.clone(), marks, unread, &host.raft);
                    host.votes = Some(votes);
                    host.range_variants = variants;
                    host.addrs.insert(ServerId(2), address);
                    host.addrs.insert(ServerId(3), address);
                    let switching = host.switching.clone();
                    let (stores, descriptors) = (host.stores.clone(), host.descriptors.clone());
                    let config = Configuration::of(&host.initial);
                    let task = TaskConfig {
                        id: host.id,
                        // No tick comes before the test has ended.
                        tick: Duration::from_secs(60),
                        variants: NodeVariants::correct(),
                        cores: Variants::correct(),
                        ranges: variants,
                    };
                    let cores = Cores::new(NodeVariants::correct());
                    let mut node = Node::new(env.clone(), task, cores, Outbox::new(), host);
                    let (inbox, local) = (Inbox::new(4096), Queue::new());
                    env.clone().spawn("raft", {
                        let (inbox, local) = (inbox.clone(), local.clone());
                        async move {
                            let _ = node.raft(&inbox, &local).await;
                        }
                    });
                    // Until then the node may not have heard a leader that is there.
                    env.clock().sleep(Duration::from_secs(1)).await;
                    let ask = |all: &'static [Ask]| {
                        for (term, from) in all {
                            let request = Received {
                                range: R9,
                                from: ServerId(*from),
                                sender: address,
                                message: Message::RequestVote {
                                    term: *term,
                                    last_index: 11,
                                    last_term: 1,
                                    transfer: false,
                                    asker: Some(Incarnation(77)),
                                },
                                bytes: 64,
                                received: env.decision(),
                            };
                            assert!(inbox.admit(request).is_admitted());
                        }
                        env.clock().sleep(Duration::from_millis(50))
                    };
                    let span = Bytes::from_static(b"m")..Bytes::from_static(b"z");
                    ask(asks.placeholder).await;
                    let hold = switching.enter_to_make(&env, R9, span.clone()).await;
                    ask(asks.in_vain).await;
                    drop(hold);
                    // As the split's apply makes it: under the hold, with the promise in its batch,
                    // and in the table before the store is open and the core on its way.
                    let hold = switching.enter_to_make(&env, R9, span).await;
                    ask(asks.held).await;
                    let (term, vote) = switching.hard_state(R9, (1, None), variants);
                    let (prefix, mut batch) = (KeyPrefix::group(R9.get()), WriteBatch::new());
                    ananke_raft::store::promise_into(&prefix, term, vote, &mut batch);
                    anchor.engine().write(batch, true).await.expect("written");
                    let descriptor = lock(&descriptors)[&r2].clone();
                    lock(&descriptors).insert(R9, descriptor);
                    switching.kept(R9);
                    drop(hold);
                    ask(asks.made).await;
                    let (store, _) = anchor.open_sibling(prefix).await.expect("a store");
                    let core = Raft::restore_compacted(
                        ServerId(1),
                        config,
                        RaftConfig {
                            range: R9.get(),
                            ..RaftConfig::default()
                        },
                        7,
                        store.term(),
                        store.vote(),
                        0,
                        0,
                        None,
                        Vec::new(),
                        false,
                    )
                    .promised_nothing();
                    lock(&stores).insert(R9, Arc::new(store));
                    local.push(Local::RangeAdded {
                        range: R9,
                        parent: r2,
                        core: Box::new(core),
                    });
                }
            });
            sim.run_for(Duration::from_secs(2));
            let vote = |event: &TraceEvent| match event {
                TraceEvent::RaftVote {
                    range: 9,
                    term,
                    candidate,
                    granted,
                    ..
                } => Some((*term, *candidate, *granted)),
                _ => None,
            };
            let trace = sim.trace();
            let votes = trace.iter().filter_map(|record| vote(&record.event));
            let votes = votes.collect();
            let left = lock(&left).clone();
            (votes, left)
        };

        let nobody = Asks::default();
        let one: &'static [Ask] = &[(3, 2)];
        let cases: [(&str, Asks, Votes, Votes); 7] = [
            (
                "held",
                Asks {
                    held: one,
                    ..nobody
                },
                vec![(3, 2, true)],
                vec![],
            ),
            (
                "made",
                Asks {
                    made: one,
                    ..nobody
                },
                vec![(3, 2, true)],
                vec![],
            ),
            (
                "an earlier term and the same one",
                Asks {
                    held: &[(3, 2), (2, 3), (3, 3)],
                    made: &[(2, 3), (3, 3)],
                    ..nobody
                },
                vec![(3, 2, true)],
                vec![],
            ),
            (
                "a later term",
                Asks {
                    held: one,
                    made: &[(4, 3)],
                    ..nobody
                },
                vec![(4, 3, true)],
                vec![],
            ),
            (
                "in vain",
                Asks {
                    in_vain: one,
                    ..nobody
                },
                vec![],
                vec![],
            ),
            (
                "while a vote is written",
                Asks {
                    placeholder: &[(2, 2), (3, 3)],
                    ..nobody
                },
                vec![(2, 2, true), (3, 3, true)],
                vec![(2, 2, true)],
            ),
            (
                "the term that the placeholder voted in",
                Asks {
                    placeholder: &[(2, 2)],
                    held: &[(2, 3)],
                    ..nobody
                },
                vec![(2, 2, true), (2, 3, false)],
                vec![(2, 2, true)],
            ),
        ];
        let dropped = RangeVariants::of(&[RangeVariant::VoteRequestNotKept]);
        for (case, asks, answered, before) in cases {
            for (variants, votes) in [(RangeVariants::correct(), answered), (dropped, before)] {
                let left = votes.iter().map(|(term, _, granted)| (*term, *granted));
                let left: Vec<(Term, bool)> = left.collect();
                assert_eq!(run(variants, asks), (votes, left), "{case}, {variants:?}");
            }
        }
        // It is the promise in the core's start that refuses that second candidate.
        let forgets = RangeVariants::of(&[RangeVariant::ReplicaForgetsPromise]);
        let asks = Asks {
            placeholder: &[(2, 2)],
            held: &[(2, 3)],
            ..nobody
        };
        assert_eq!(run(forgets, asks).0, [(2, 2, true), (2, 3, true)]);
    }

    /// An install that finds a replica on its store keeps the word that the store's loss is
    /// settled, in the repair that the switch writes and in the core that it restores. The
    /// replica that a placeholder's install creates has none, though the same node's engine
    /// was built by the same re-seed: nobody could tell a placeholder anything.
    ///
    /// Where such a store votes again it is the same with that word, and the index that it was kept with stays (D-316).
    // D-212: a re-seeded follower counts behind a fence.
    #[test]
    fn an_install_keeps_the_word_and_a_filled_placeholder_has_none() {
        use ananke_env::sim::{Sim, SimConfig};
        const R2: RangeId = RangeId(2);

        let mut sim = Sim::new(SimConfig::new(7));
        let node = sim.add_node();
        let env = sim.env(node);
        let seen: Arc<Mutex<Vec<(bool, bool, bool)>>> = Arc::default();
        type Kept = (Option<Index>, Option<Index>);
        let words: Arc<Mutex<Vec<Kept>>> = Arc::default();
        env.clone().spawn("test", {
            let (env, seen, words) = (env.clone(), seen.clone(), words.clone());
            async move {
                let mut host = install_host(&env, 0, NodeVariants::correct()).await;
                host.on_a_reseed = true;
                let descriptor = lock(&host.descriptors)[&R2].clone();
                let config = Configuration::of(&host.initial);
                let at = Identity {
                    term: 2,
                    last_index: 30,
                    last_term: 2,
                    take: 0,
                };
                for (rule, told) in [(false, false), (false, true), (true, true)] {
                    host.raft.names_stores = rule;
                    host.raft.rebuilt_stores_vote = rule;
                    let mut core = Raft::restore_compacted(
                        ServerId(1),
                        config.clone(),
                        RaftConfig {
                            range: R2.get(),
                            ..host.raft.clone()
                        },
                        7,
                        2,
                        None,
                        0,
                        0,
                        None,
                        Vec::new(),
                        true,
                    );
                    if rule {
                        core.vote_again(6);
                    } else if told {
                        core.settle();
                    }
                    let repair = host.repair(R2, &core, at.last_index, at.last_term);
                    let held = Some(&descriptor);
                    let restored = host
                        .installed(R2, &core, &at, &config, held, held)
                        .expect("the switch left a replica");
                    lock(&seen).push((repair.settled, restored.settled(), restored.quarantined()));
                    lock(&words).push((repair.votes_again, restored.told_at()));
                }
                let created = host
                    .created_by_install(R2, &at, &config, Some(&descriptor))
                    .expect("the switch left a replica");
                lock(&seen).push((false, created.settled(), created.quarantined()));
                lock(&words).push((None, created.told_at()));
                // D-326: one that the install showed to be made after the loss has no mark, and waits for no word.
                host.switching.made_after.makes(R2, true);
                let young = host
                    .created_by_install(R2, &at, &config, Some(&descriptor))
                    .expect("the switch left a replica");
                lock(&seen).push((false, young.settled(), young.quarantined()));
                lock(&words).push((None, young.told_at()));
            }
        });
        sim.run_for(Duration::from_secs(1));
        assert_eq!(
            *lock(&seen),
            [
                (false, false, true),
                (true, true, true),
                (true, true, true),
                (false, false, true),
                (false, false, false)
            ]
        );
        // D-316: the core that the install puts in place says the word that it takes over.
        let trace = sim.trace();
        let mut said = trace.iter().filter_map(|record| match record.event {
            TraceEvent::RaftVotesAgain {
                last_index,
                restored,
                ..
            } => Some((last_index, restored)),
            _ => None,
        });
        assert_eq!((said.next(), said.next()), (Some((6, true)), None));
        let kept = (Some(6), Some(6));
        let none = (None, None);
        assert_eq!(
            *lock(&words),
            [none, none, kept, none, none],
            "the word and its index"
        );
    }

    /// Where a placeholder's rejection goes, through the node and its socket (SHARD.md §5;
    /// D-180). A node that has the leader's address, configured or registered, sends it
    /// there, configuration first, and nothing goes back to the append's sender. A node
    /// with neither sends it back to that sender and learns nothing from it: the leader's
    /// address is as unknown afterwards as before, and range 0 has been asked for it. Once
    /// range 0 answers, the next append off the same sender is answered at the registered
    /// address.
    ///
    /// The pair: `PlaceholderRefusalDropped` asks range 0 as the correct node does and
    /// sends nothing until range 0 answers.
    // D-180
    #[test]
    fn a_rejection_sent_back_teaches_the_node_no_address() {
        use ananke_env::sim::{Sim, SimConfig};

        const LEADER: ServerId = ServerId(4);
        const UNHELD: RangeId = RangeId(9);
        const RETRY: Duration = Duration::from_secs(1);
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        enum At {
            /// The transport sender of every append here, which the node is told nowhere.
            Sender,
            Registered,
            Configured,
        }
        impl At {
            fn address(self) -> SocketAddr {
                let port = match self {
                    At::Sender => 7404,
                    At::Registered => 7504,
                    At::Configured => 7604,
                };
                SocketAddr::from(([10, 0, 0, 1], port))
            }
        }
        /// The leader's address as the node held it between the two appends, and how often it
        /// had asked range 0 for it.
        type Held = (Option<SocketAddr>, usize);
        /// Where the answer to each of two appends went, the second taken once range 0 has
        /// answered; what the node held for the leader between them, and what it asked for.
        #[derive(Debug, PartialEq, Eq)]
        struct Seen {
            answered: Vec<(At, Index)>,
            learned: Option<SocketAddr>,
            lookups: usize,
            returned: usize,
        }

        let run = |variants: NodeVariants, registered: bool, configured: bool| -> Seen {
            let mut sim = Sim::new(SimConfig::new(7));
            let node_id = sim.add_node();
            let env = sim.env(node_id);
            let answered: Arc<Mutex<Vec<(At, Index)>>> = Arc::default();
            let between: Arc<Mutex<Option<Held>>> = Arc::default();
            env.clone().spawn("test", {
                let (env, answered, between) = (env.clone(), answered.clone(), between.clone());
                async move {
                    for at in [At::Sender, At::Registered, At::Configured] {
                        let socket = env.net().bind(at.address()).await.expect("a bind");
                        let answered = answered.clone();
                        env.clone().spawn("listen", async move {
                            while let Ok((_, frame)) = socket.recv().await {
                                let frame = decode(&frame).expect("a batch frame");
                                let [tagged] = frame.messages.as_slice() else {
                                    panic!("one rejection a frame: {frame:?}")
                                };
                                let Message::AppendEntriesResponse {
                                    term: 3,
                                    success: false,
                                    prev_index,
                                    match_index: 0,
                                    hint: 1,
                                    echo: 0,
                                    local: _,
                                    incarnation: 0,
                                    refused: true,
                                    reseeded: false,
                                } = tagged.frame.message
                                else {
                                    panic!("a placeholder's rejection: {tagged:?}")
                                };
                                assert_eq!(
                                    (tagged.range, tagged.frame.from),
                                    (UNHELD, ServerId(1))
                                );
                                lock(&answered).push((at, prev_index));
                            }
                        });
                    }
                    let mut host = install_host(&env, 0, variants).await;
                    let jobs = Queue::new();
                    let (lookup, root) = PeerLookup::new(jobs.clone(), RETRY);
                    host.peer_lookup = Some(lookup.clone());
                    if registered {
                        root.learn(LEADER, At::Registered.address());
                    }
                    if configured {
                        host.addrs.insert(LEADER, At::Configured.address());
                    }
                    let task = TaskConfig {
                        id: host.id,
                        tick: Duration::from_secs(2),
                        variants,
                        cores: Variants::correct(),
                        ranges: RangeVariants::correct(),
                    };
                    let cores = Cores::new(variants);
                    let mut node = Node::new(env.clone(), task, cores, Outbox::new(), host);
                    let inbox = Inbox::new(1024);
                    env.clone().spawn("raft", {
                        let inbox = inbox.clone();
                        async move {
                            let _ = node.raft(&inbox, &Queue::new()).await;
                        }
                    });
                    let append = |prev_index| Received {
                        range: UNHELD,
                        from: LEADER,
                        sender: At::Sender.address(),
                        message: Message::AppendEntries {
                            term: 3,
                            prev_index,
                            prev_term: 2,
                            entries: Vec::new(),
                            commit: prev_index,
                            sent: 0,
                            settled: false,
                        },
                        bytes: 64,
                        received: env.decision(),
                    };
                    assert!(inbox.admit(append(11)).is_admitted());
                    env.clock().sleep(RETRY / 2).await;
                    // Asked inside the interval, so this asks range 0 for nothing itself.
                    let learned = lookup.address(LEADER, env.clock().now());
                    let lookups = jobs
                        .count(|job| matches!(job, MetaJob::LookupNode(node) if *node == LEADER));
                    *lock(&between) = Some((learned, lookups));
                    root.learn(LEADER, At::Registered.address());
                    assert!(inbox.admit(append(12)).is_admitted());
                }
            });
            sim.run_for(RETRY * 2);
            let (learned, lookups) = lock(&between).take().expect("the test ran");
            let returned = sim
                .trace()
                .iter()
                .filter(|record| {
                    matches!(record.event, TraceEvent::PlaceholderRefusalReturned { .. })
                })
                .count();
            Seen {
                answered: lock(&answered).clone(),
                learned,
                lookups,
                returned,
            }
        };

        let correct = NodeVariants::correct();
        assert_eq!(
            run(correct, false, false),
            Seen {
                answered: vec![(At::Sender, 11), (At::Registered, 12)],
                learned: None,
                lookups: 1,
                returned: 1,
            },
            "no route, and then the registered one"
        );
        for (configured, at) in [(false, At::Registered), (true, At::Configured)] {
            assert_eq!(
                run(correct, true, configured),
                Seen {
                    answered: vec![(at, 11), (at, 12)],
                    learned: Some(At::Registered.address()),
                    lookups: 0,
                    returned: 0,
                },
                "a route from the start: {at:?}"
            );
        }
        let buggy = NodeVariants::of(&[NodeVariant::PlaceholderRefusalDropped]);
        assert_eq!(
            run(buggy, false, false),
            Seen {
                answered: vec![(At::Registered, 12)],
                learned: None,
                lookups: 1,
                returned: 0,
            },
            "silent until range 0 answers"
        );
    }

    /// Three nodes of many ranges, whose disks refuse their logs one write each, or one sync. Each
    /// stops with that error and starts again, by itself or after a loss of power, and none stops
    /// for another reason. Then all lose power at once, and every write that was acknowledged is
    /// read, whether before the refusals or after them.
    ///
    /// The last of the three, alone, can have nothing to write before the others are back.
    // D-275: the first write or sync that fails ends the log.
    #[test]
    fn nodes_whose_disks_refuse_a_write_of_the_log_stop_and_keep_what_they_acknowledged() {
        use ananke_env::NodeId;
        use ananke_env::sim::{Refused, Sim, SimConfig};

        type Answers = Arc<Mutex<BTreeMap<u64, Outcome>>>;
        let at = |id: u64| SocketAddr::from(([10, 0, 0, id as u8], 7000));
        let key = |n: u64| Bytes::from(format!("k{n}"));
        // Asks whoever leads range 2 for one command after the other. A follower leaves a read
        // without an answer, so after a while the next server is asked.
        let ask = |sim: &Sim, node: NodeId, client: u64, commands: Vec<(u64, Command)>| {
            let (env, answers) = (sim.env(node), Answers::default());
            let log = answers.clone();
            env.clone().spawn("client", async move {
                let sock = env.net().bind(at(client)).await.expect("bound");
                let mut target = 1;
                for (seq, command) in commands {
                    let request = RangedRequest {
                        range: RangeId(2),
                        generation: FIRST_GENERATION,
                        request: Request {
                            client,
                            seq,
                            command,
                        },
                    };
                    loop {
                        sock.send(at(target), request.encode()).await.expect("sent");
                        let answer = pin!(async {
                            loop {
                                let (_, bytes) = sock.recv().await.expect("an answer");
                                let answer = RangedResponse::decode(bytes).expect("a response");
                                if answer.response.seq == seq {
                                    break answer.response.reply;
                                }
                            }
                        });
                        let late = pin!(env.clock().sleep(Duration::from_millis(100)));
                        match race(&env, answer, late).await {
                            Either::Left(Reply::Outcome(outcome)) => {
                                log.lock().expect("the log").insert(seq, outcome);
                                break;
                            }
                            Either::Left(Reply::NotLeader { leader: Some(id) }) => target = id.0,
                            _ => target = target % 3 + 1,
                        }
                        env.clock().sleep(Duration::from_millis(5)).await;
                    }
                }
            });
            answers
        };
        let run_of = |seed: u64, refused: Refused, power: bool| {
            let mut sim = Sim::new(SimConfig::new(seed));
            let nodes = [1, 2, 3].map(|id: u64| (id, sim.add_node()));
            let clients = sim.add_node();
            let stopped: Arc<Mutex<Vec<(u64, String)>>> = Arc::default();
            let start = |sim: &mut Sim, which: &[(u64, NodeId)]| {
                for &(id, node) in which {
                    sim.set_disk_delay(node, Duration::from_millis(1), Duration::from_millis(3));
                    let config = ServerConfig {
                        id: ServerId(id),
                        listen: at(id),
                        servers: [1, 2, 3].map(|id| (ServerId(id), at(id))).to_vec(),
                        ranges: vec![Range {
                            id: RangeId(2),
                            start: Bytes::from_static(b"a"),
                            end: Bytes::from_static(b"z"),
                        }],
                        bootstrap: [1, 2, 3].map(ServerId).to_vec(),
                        raft: RaftConfig::default(),
                        engine: EngineConfig::new(PathBuf::from("/n")),
                        inbox_bytes: 1 << 20,
                        snapshot_cap: 4,
                        id_block: 8,
                        refill_at: 2,
                        merge_wait: None,
                        merge_without: None,
                        reads_outstanding: READS_OUTSTANDING,
                        lease_reads: true,
                        node: NodeVariants::correct(),
                        range_variants: RangeVariants::correct(),
                        rebalance: None,
                        trace_rounds: false,
                        identity: None,
                    };
                    let (env, stopped) = (sim.env(node), stopped.clone());
                    env.clone().spawn("node", async move {
                        let error = run(env, config).await.expect_err("its socket stays open");
                        let of = (id, error.to_string());
                        stopped.lock().expect("those that stopped").push(of);
                    });
                }
                // Each range elects its leader.
                sim.run_for(Duration::from_secs(1));
            };
            let again = |sim: &mut Sim, which: &[(u64, NodeId)]| {
                for &(_, node) in which {
                    if power {
                        sim.crash(node);
                    } else {
                        sim.kill(node);
                    }
                    sim.restart(node);
                }
                start(sim, which);
            };
            let puts = |client: u64| {
                let put = |n| {
                    let (key, value) = (key(n), key(n));
                    (n, Command::Put { key, value })
                };
                (1_000 * client..).take(60).map(put).collect::<Vec<_>>()
            };
            start(&mut sim, &nodes);
            let answers = [4, 5].map(|client| ask(&sim, clients, client, puts(client)));
            let acknowledged = || -> Vec<u64> {
                let of = |log: &Answers| log.lock().expect("the log").keys().copied().collect();
                answers.iter().flat_map::<Vec<u64>, _>(of).collect()
            };
            sim.run_for(Duration::from_micros(300_000 + 370 * seed));
            let before = acknowledged().len();
            for (_, node) in nodes {
                let log: fn(&Path) -> bool = |path| path.extension() == Some("wal".as_ref());
                sim.env(node).fs().refuse_next(refused, log);
            }
            sim.run_for(Duration::from_secs(1));
            let has_stopped = |id: u64| {
                let stopped = stopped.lock().expect("those that stopped");
                stopped.iter().any(|(stopped, _)| *stopped == id)
            };
            let (first, rest): (Vec<_>, Vec<_>) =
                nodes.into_iter().partition(|&(id, _)| has_stopped(id));
            again(&mut sim, &first);
            again(&mut sim, &rest);
            sim.run_for(Duration::from_secs(1));
            for (_, node) in nodes {
                sim.crash(node);
                sim.restart(node);
            }
            // The clients that write end here.
            sim.crash(clients);
            sim.restart(clients);
            start(&mut sim, &nodes);
            let written = acknowledged();
            let gets = written.iter().map(|&n| (n, Command::Get { key: key(n) }));
            let read = ask(&sim, clients, 6, gets.collect());
            for _ in 0..40 {
                if read.lock().expect("the log").len() < written.len() {
                    sim.run_for(Duration::from_secs(1));
                }
            }
            let read = read.lock().expect("the log");
            let there = |n: u64| Some(Outcome::Value(Some(key(n))));
            let gone: Vec<(u64, Option<Outcome>)> = written
                .iter()
                .map(|&n| (n, read.get(&n).cloned()))
                .filter(|(n, found)| *found != there(*n))
                .collect();
            let mut stopped = stopped.lock().expect("those that stopped").clone();
            stopped.sort();
            (stopped, rest.len(), before, written.len(), gone)
        };
        let mut later = 0;
        for seed in 0..4 {
            for (refused, what) in [
                (Refused::Write { kept: 0 }, "write"),
                (Refused::Write { kept: 30 }, "write"),
                (Refused::Sync { kept: 0 }, "sync"),
                (Refused::Sync { kept: 1 }, "sync"),
            ] {
                for power in [false, true] {
                    let of = format!("seed {seed}, {refused:?}, power lost: {power}");
                    let (stopped, went_on, before, written, gone) = run_of(seed, refused, power);
                    println!("{of}: {went_on} went on, {before} written before, {written} in all");
                    let refusal = format!("the disk refused the {what}");
                    assert_eq!(stopped, [1, 2, 3].map(|id| (id, refusal.clone())), "{of}");
                    assert!(before > 10 && written > 2 * before, "{of}: {written}");
                    assert!(gone.is_empty(), "{of}: of {written} are gone {gone:?}");
                    later += went_on;
                }
            }
        }
        println!("{later} of 96 nodes went on until the others were back");
    }

    /// A grant that went back to where a request came from counts for the server that its frame
    /// names, and for no other (SHARD.md §5; D-230). Server 1 stands for election, and server 3
    /// grants it each vote: in a frame for server 1, and then in a frame for server 2, as it comes
    /// where an address leads to another server than the one that asked. The first elects it.
    /// With the second it stands again and again and leads nothing. Server 3 grants the
    /// pre-votes in ordinary frames, so that server 1 asks for votes in both.
    // D-230: an answer without a route goes back to its request's sender.
    #[test]
    fn a_returned_grant_elects_only_the_server_that_its_frame_names() {
        use ananke_env::sim::{Sim, SimConfig};
        use ananke_raft::Frame;

        use crate::frame::Builder;

        let at = |id: u8| SocketAddr::from(([10, 0, 0, id], 7000));
        let run_with_grants_for = |named: u64| {
            let config = ServerConfig {
                id: ServerId(1),
                listen: at(1),
                servers: [1, 2, 3].map(|id| (ServerId(id.into()), at(id))).to_vec(),
                ranges: Vec::new(),
                bootstrap: [1, 2, 3].map(ServerId).to_vec(),
                raft: RaftConfig::default(),
                engine: EngineConfig::new(PathBuf::from("/n1")),
                inbox_bytes: 1 << 20,
                snapshot_cap: 4,
                id_block: 8,
                refill_at: 2,
                merge_wait: None,
                merge_without: None,
                reads_outstanding: READS_OUTSTANDING,
                lease_reads: true,
                node: NodeVariants::correct(),
                range_variants: RangeVariants::correct(),
                rebalance: None,
                trace_rounds: false,
                identity: None,
            };
            let mut sim = Sim::new(SimConfig::new(7));
            let (node, other) = (sim.add_node(), sim.add_node());
            let env = sim.env(node);
            env.clone().spawn("node", async move {
                run(env, config).await.expect("the node runs");
            });
            let votes: Arc<Mutex<u32>> = Arc::default();
            let env = sim.env(other);
            env.clone().spawn("grants", {
                let votes = votes.clone();
                async move {
                    let socket = env.net().bind(at(3)).await.expect("a bind");
                    while let Ok((from, frame)) = socket.recv().await {
                        // A question to range 0 is no batch frame.
                        let frame = decode(&frame).unwrap_or_default();
                        for asked in frame.messages {
                            let cap = ananke_env::MAX_FRAME_LEN;
                            let granted = true;
                            let (mut answer, message) = match asked.frame.message {
                                Message::PreVote { term, .. } => (
                                    Builder::new(cap),
                                    Message::PreVoteResponse { term, granted },
                                ),
                                Message::RequestVote { term, .. } => {
                                    *lock(&votes) += 1;
                                    (
                                        Builder::for_one(cap, ServerId(named)),
                                        Message::RequestVoteResponse {
                                            term,
                                            granted,
                                            asker: None,
                                        },
                                    )
                                }
                                _ => continue,
                            };
                            let from_three = Frame {
                                from: ServerId(3),
                                message,
                            };
                            answer.push(asked.range, &from_three.encode());
                            socket.send(from, answer.finish()).await.expect("a send");
                        }
                    }
                }
            });
            sim.run_for(Duration::from_secs(5));
            let trace = sim.trace();
            let led = |event: &TraceEvent| matches!(event, TraceEvent::RaftLeader { .. });
            let led = trace.iter().filter(|record| led(&record.event)).count();
            let votes = *lock(&votes);
            (votes, led)
        };

        let (votes, led) = run_with_grants_for(1);
        println!("grants for server 1: {votes} votes asked for, a leader {led} times");
        assert!(votes > 0 && led > 0, "server 1 counts its own grants");
        let (votes, led) = run_with_grants_for(2);
        println!("grants for server 2: {votes} votes asked for, a leader {led} times");
        assert!(votes > 2, "server 1 asks again and again: {votes}");
        assert_eq!(led, 0, "a vote for server 2 elected server 1");
    }

    /// A node that holds a placeholder of a range answers the range's leader (SHARD.md §5,
    /// Q22), and the placeholder changes nothing of what the node tells anybody else. A client
    /// and an operator ask the node for the range before the append that makes the placeholder,
    /// and again after it. The client is refused both times, as on any node with no replica
    /// (§3; D-195). It is not left in silence, and it is not told `NotLeader`, which would mean
    /// that the range is being created here. The operator's probe gets one answer each time,
    /// that there is no replica (D-163), and no client's refusal beside it. The append after
    /// all this is rejected as the first one was.
    // D-180: beside D-195, on one node.
    #[test]
    fn a_placeholder_changes_no_answer_to_a_client_or_to_a_probe() {
        use ananke_env::sim::{Sim, SimConfig};

        const UNHELD: RangeId = RangeId(9);
        const STEP: Duration = Duration::from_millis(10);

        let mut sim = Sim::new(SimConfig::new(7));
        let node_id = sim.add_node();
        let env = sim.env(node_id);
        let answers: Arc<Mutex<Vec<RangedResponse>>> = Arc::default();
        env.clone().spawn("test", {
            let (env, answers) = (env.clone(), answers.clone());
            async move {
                let host = install_host(&env, 0, NodeVariants::correct()).await;
                let queued = host.answers.clone();
                let task = TaskConfig {
                    id: host.id,
                    tick: Duration::from_secs(2),
                    variants: host.node,
                    cores: Variants::correct(),
                    ranges: RangeVariants::correct(),
                };
                let cores = Cores::new(host.node);
                let mut node = Node::new(env.clone(), task, cores, Outbox::new(), host);
                let (inbox, local) = (Inbox::new(1024), Queue::new());
                env.clone().spawn("asks", {
                    let (env, inbox, local) = (env.clone(), inbox.clone(), local.clone());
                    async move {
                        for first in [1, 3] {
                            let read = Command::Get {
                                key: Bytes::from_static(b"z"),
                            };
                            for (seq, command) in
                                [(first, read), (first + 1, Command::ProbeReplica)]
                            {
                                local.push(Local::Request {
                                    range: UNHELD,
                                    from: client_addr(),
                                    request: Request {
                                        client: 1,
                                        seq,
                                        command,
                                    },
                                });
                            }
                            env.clock().sleep(STEP).await;
                            let append = Received {
                                range: UNHELD,
                                from: ServerId(4),
                                sender: SocketAddr::from(([10, 0, 0, 1], 7404)),
                                message: Message::AppendEntries {
                                    term: 3,
                                    prev_index: first,
                                    prev_term: 2,
                                    entries: Vec::new(),
                                    commit: first,
                                    sent: 0,
                                    settled: false,
                                },
                                bytes: 64,
                                received: env.decision(),
                            };
                            assert!(inbox.admit(append).is_admitted());
                            env.clock().sleep(STEP).await;
                        }
                        local.close();
                    }
                });
                node.raft(&inbox, &local)
                    .await
                    .expect("the raft task finished");
                while let Some((to, bytes)) = queued.remove_first(|_| true) {
                    assert_eq!(to, client_addr(), "the answer goes to the asker");
                    let answer = RangedResponse::decode(bytes).expect("the answer decodes");
                    lock(&answers).push(answer);
                }
            }
        });
        sim.run_for(Duration::from_secs(1));

        let refused = |seq| RangedResponse {
            range: UNHELD,
            response: Response {
                client: 1,
                seq,
                reply: Reply::RangeMismatch {
                    descriptors: Vec::new(),
                },
            },
        };
        let no_replica = |seq| RangedResponse {
            range: UNHELD,
            response: Response {
                client: 1,
                seq,
                reply: Reply::Outcome(Outcome::Value(None)),
            },
        };
        assert_eq!(
            *lock(&answers),
            [refused(1), no_replica(2), refused(3), no_replica(4)],
            "a read and a probe before the placeholder, and a read and a probe after it"
        );
        let did: Vec<&str> = sim
            .trace()
            .iter()
            .filter_map(|record| match record.event {
                TraceEvent::RangeUnheldAnswered {
                    creating: false, ..
                } => Some("the client refused"),
                TraceEvent::RangeReplicaCreated { .. } => Some("the placeholder made"),
                TraceEvent::PlaceholderRefusalReturned { .. } => Some("the append rejected"),
                _ => None,
            })
            .collect();
        assert_eq!(
            did,
            [
                "the client refused",
                "the placeholder made",
                "the append rejected",
                "the client refused",
                "the append rejected",
            ]
        );
    }

    pub(super) fn client_addr() -> SocketAddr {
        "10.0.0.9:7000".parse().expect("an address")
    }

    fn read(seq: u64) -> Request {
        Request {
            client: 1,
            seq,
            command: Command::Get {
                key: Bytes::from_static(b"k0"),
            },
        }
    }

    /// A read a replica refuses leaves nothing behind (D-076).
    ///
    /// `local_input` registers every read it hands a core, because a core that takes
    /// the read answers it later by id and the answer has to find the client again. A
    /// core that refuses the read at the step answers `Output::Rejected` and never
    /// names the id (`core::on_read`): no `ReadDropped` follows, so `answer_read` —
    /// the only other place a registration is taken back — is never reached for it.
    /// The step's own refusal is therefore the last moment the id is known, and taking
    /// the registration there is what keeps the `reads` map from growing for the life
    /// of the node.
    ///
    /// Two cores refuse at the step, and the reasoning covers both: one that does
    /// **not** lead, and — since D-129 — a *leading* one with no lease that
    /// can confirm no read. `core::on_read` returns before it pushes the read in each
    /// case, so neither is ever named again, and the second is the case that makes this
    /// a live path rather than a follower's housekeeping.
    ///
    /// The pair (CONTRIBUTING.md) is the second half: the replica as it was, which
    /// leaves an entry behind for every read it refuses — and this same check sees
    /// it. Since D-076's review that half is [`NodeVariant::RefusedReadLeft`] and
    /// runs the node's own `refuse`, not a copy of it written here; the node
    /// scenario's own oracle for it is `READS_OUTSTANDING`, which this unit case
    /// cannot stand in for.
    #[test]
    fn a_read_a_replica_refuses_leaves_nothing_behind() {
        let mut replica = Replica::new();
        for seq in 0..8 {
            let id = replica.register_read(client_addr(), read(seq), None);
            assert_eq!(id, seq, "the ids are handed out in order");
            assert!(
                replica.reads.contains_key(&id),
                "a read is registered while the core has it"
            );
            assert!(
                replica.refuse(false).is_none(),
                "a refused read has no client to answer at the step"
            );
            assert!(
                replica.reads.is_empty(),
                "the refused read {id} was left behind: {:?}",
                replica.reads.keys().collect::<Vec<_>>()
            );
        }
        // A refused proposal still names its client, and leaves nothing either.
        replica.in_flight = Some(InFlight::Propose {
            from: client_addr(),
            client: 1,
            seq: 9,
            begins: false,
            generation: 0,
        });
        assert_eq!(replica.refuse(false), Some((client_addr(), 1, 9)));
        assert!(replica.in_flight.is_none());
        // The known-buggy replica, beside it: `RefusedReadLeft`, the node's own
        // refusal with the registration left behind, which is what this node did
        // until D-076.
        let mut buggy = Replica::new();
        for seq in 0..8 {
            buggy.register_read(client_addr(), read(seq), None);
            assert!(buggy.refuse(true).is_none());
        }
        assert_eq!(
            buggy.reads.len(),
            8,
            "the buggy replica is the one that keeps every read it refuses"
        );
    }

    /// A read the core *takes on* is answered by id later, so the step leaves the
    /// registration alone: what `local_stepped` takes is the slot, not the entry.
    #[test]
    fn a_read_the_core_takes_on_keeps_its_registration() {
        let mut replica = Replica::new();
        let id = replica.register_read(client_addr(), read(0), None);
        // The step accepted it: `local_stepped`'s `Read` arm takes the slot and
        // nothing else.
        let taken = replica.in_flight.take();
        assert!(matches!(taken, Some(InFlight::Read { id: took }) if took == id));
        assert!(
            replica.reads.contains_key(&id),
            "the read is still waiting on the core"
        );
        // `answer_read` takes it when the answer comes.
        assert!(replica.reads.remove(id).is_some());
        assert!(replica.reads.is_empty());
    }

    /// What a node with no replica of the range a client named answers (SHARD.md §3;
    /// D-195), asked through the host's `unheld_local` as `Node::local` asks it for a
    /// range with no core. The node holds R's descriptor, `[k5, kz)`, a store of Q and no
    /// descriptor of Q, and no replica, core or other store, and is asked:
    /// - for P with a key no descriptor it holds covers: `RangeMismatch` carrying nothing;
    /// - for P with a key in R: `RangeMismatch` carrying R, never P;
    /// - for R, whose descriptor is in place and whose core is not, as a split's right
    ///   half is from `put_split_descriptors` to `RangeAdded` and a placeholder's install
    ///   from its descriptor's insertion to `Switched`: `NotLeader` with no leader, the
    ///   creation window;
    /// - for P with a command that touches no key: `RangeMismatch` carrying nothing;
    /// - for Q with a key in R, Q's store in place and its descriptor not, the store half
    ///   of the guard, a state neither creation passes through, since each puts the
    ///   descriptor in first: `NotLeader` with no leader too, and not R, which a node
    ///   about to hold Q must not answer for it;
    /// - with a local that is not a client's request: no answer.
    ///
    /// Each answer goes to the asker, for the range and `(client, seq)` it asked, is
    /// traced `RangeUnheldAnswered` with what it carried, and is counted; nothing is
    /// created: no replica, store, placeholder or descriptor.
    // D-195
    #[test]
    #[allow(clippy::too_many_lines)]
    fn a_node_with_no_replica_answers_a_request_at_receipt_and_creates_nothing() {
        use ananke_env::sim::{Sim, SimConfig};

        const P: RangeId = RangeId(2);
        const R: RangeId = RangeId(5);
        const Q: RangeId = RangeId(6);

        let mut sim = Sim::new(SimConfig::new(7));
        let node = sim.add_node();
        let env = sim.env(node);
        let bound = Arc::new(Mutex::new(None));
        env.clone().spawn("bind", {
            let (env, bound) = (env.clone(), bound.clone());
            async move {
                let sock = env
                    .net()
                    .bind(SocketAddr::from(([10, 0, 0, 1], 7000)))
                    .await
                    .expect("a bind");
                let (store, _) = RaftStore::open_dir(
                    env.clone(),
                    EngineConfig::new(PathBuf::from("/n4")),
                    KeyPrefix::group(Q.get()),
                )
                .await
                .expect("the store opens");
                *lock(&bound) = Some((sock, Arc::new(store)));
            }
        });
        sim.run_for(Duration::from_secs(1));
        let (sock, store) = lock(&bound)
            .take()
            .expect("the socket is bound and the store open");
        let right = RangeDescriptor {
            range: R,
            start: user_key(b"k5"),
            end: user_key(b"kz"),
            generation: 2,
            voters: vec![ServerId(1), ServerId(2), ServerId(3)],
            state: RangeState::Live,
            since: 0,
        };
        let host = ServerHost {
            space: Arc::new(crate::room::AlwaysRoom),
            marks: Marks::default(),
            env: env.clone(),
            id: ServerId(4),
            sock: Arc::new(Named::plain(env.clone(), sock)),
            addrs: BTreeMap::new(),
            peer_lookup: None,
            quiet: None,
            local: Queue::new(),
            stores: Arc::default(),
            left_records: Mutex::default(),
            reads_outstanding: READS_OUTSTANDING,
            lease_reads: true,
            parked: Mutex::default(),
            last_begun: Arc::default(),
            replicas: Arc::default(),
            jobs: Queue::new(),
            answers: Queue::new(),
            snaps: Queue::new(),
            ranges: Vec::new(),
            initial: vec![ServerId(1), ServerId(2), ServerId(3)],
            raft: RaftConfig::default(),
            variants: Variants::default(),
            node: NodeVariants::correct(),
            range_variants: RangeVariants::correct(),
            confirmed_in: Mutex::default(),
            gaps: Mutex::new(Gaps::default()),
            descriptors: Arc::new(Mutex::new([(R, right.clone())].into())),
            led: Mutex::new(BTreeMap::new()),
            meta: Queue::new(),
            ids: Arc::new(Mutex::new(IdBlocks::new(1))),
            refill_at: 0,
            applied: Arc::default(),
            placeholders: Arc::default(),
            on_a_reseed: false,
            office: None,
            switching: Arc::default(),
            votes: None,
            merges: Merges::new(client_addr(), None, None),
        };
        // The store half of the guard: Q's store in place and no descriptor of Q, a state
        // neither a split's apply nor an install passes through.
        lock(&host.stores).insert(Q, store);
        let ask = |range: RangeId, seq: u64, command: Command| -> Option<RangedResponse> {
            host.unheld_local(Local::Request {
                range,
                from: client_addr(),
                request: Request {
                    client: 1,
                    seq,
                    command,
                },
            });
            let answer = host.answers.remove_first(|_| true).map(|(to, bytes)| {
                assert_eq!(to, client_addr(), "the answer goes to the asker");
                RangedResponse::decode(bytes).expect("the answer decodes")
            });
            assert!(host.answers.is_empty(), "one answer at most");
            answer
        };
        let answered = |range: RangeId, seq: u64, reply: Reply| RangedResponse {
            range,
            response: Response {
                client: 1,
                seq,
                reply,
            },
        };
        let get = |key: &'static [u8]| Command::Get {
            key: Bytes::from_static(key),
        };

        assert_eq!(
            ask(P, 1, get(b"k0")),
            Some(answered(
                P,
                1,
                Reply::RangeMismatch {
                    descriptors: Vec::new()
                }
            )),
            "no descriptor it holds covers k0"
        );
        assert_eq!(
            ask(P, 2, get(b"k6")),
            Some(answered(
                P,
                2,
                Reply::RangeMismatch {
                    descriptors: vec![right.encode()]
                }
            )),
            "R covers k6, and P is not the node's to name"
        );
        assert_eq!(
            ask(R, 3, get(b"k6")),
            Some(answered(R, 3, Reply::NotLeader { leader: None })),
            "R's descriptor is in place and its core is not: the creation window"
        );
        assert_eq!(
            ask(P, 4, Command::Change { voters: vec![1] }),
            Some(answered(
                P,
                4,
                Reply::RangeMismatch {
                    descriptors: Vec::new()
                }
            )),
            "a command that names no key carries nothing"
        );
        assert_eq!(
            ask(Q, 5, get(b"k6")),
            Some(answered(Q, 5, Reply::NotLeader { leader: None })),
            "Q's store is in place and its descriptor is not: the store half of the guard, \
             and R, which covers k6, is not named"
        );
        host.unheld_local(Local::Applied { range: P, index: 3 });
        host.unheld_local(Local::ConfigurationApplied { range: P, index: 3 });
        assert!(
            host.answers.is_empty(),
            "a local that is no request has no one to answer"
        );

        assert_eq!(lock(&host.gaps).requests_for_ranges_not_held, 5);
        assert!(lock(&host.replicas).is_empty(), "no replica was created");
        assert_eq!(
            lock(&host.stores).keys().copied().collect::<Vec<_>>(),
            [Q],
            "no store was created beside Q's"
        );
        assert!(
            lock(&host.placeholders).is_empty(),
            "no placeholder was created"
        );
        assert_eq!(
            lock(&host.descriptors).keys().copied().collect::<Vec<_>>(),
            [R],
            "the descriptor table is as it was"
        );
        // (range, seq, creating, descriptors) of each `RangeUnheldAnswered`.
        type Traced = (u64, u64, bool, Vec<(u64, u64)>);
        let traced: Vec<Traced> = sim
            .trace()
            .into_iter()
            .filter_map(|record| match record.event {
                TraceEvent::RangeUnheldAnswered {
                    range,
                    seq,
                    creating,
                    descriptors,
                    ..
                } => Some((range, seq, creating, descriptors)),
                _ => None,
            })
            .collect();
        assert_eq!(
            traced,
            [
                (P.get(), 1, false, vec![]),
                (P.get(), 2, false, vec![(R.get(), 2)]),
                (R.get(), 3, true, vec![]),
                (P.get(), 4, false, vec![]),
                (Q.get(), 5, true, vec![]),
            ],
            "each answer is traced as a node with no replica's, with what it carried"
        );
    }

    /// Q23 at proposal (SHARD.md §5; D-100 item 2): a leader with a change under way refuses
    /// a split `ConfigurationChanging`. The refusal is answered at once, nothing is handed to
    /// the core, and no id is taken from the node's block. A change is under way while the
    /// servers being added catch up as learners, before any joint entry, while the joint
    /// configuration is in force, committed or not, and while the configuration in force is
    /// not committed as the leader knows it: `C_new` appended and uncommitted, whether or
    /// not a later entry follows it or the leader is in it, or an earlier term's `C_new` that
    /// a newly elected leader has not yet seen commit (`Raft::changing`). It is under way too
    /// while the leader waits for range 0's word on a server that has caught up (D-223). The
    /// test drives the host's own `local_input` with a core in each state, beside two leaders
    /// with no change under way, whose splits take an id and are proposed: one before any
    /// change, and the newly elected leader once its first commit covers `C_new`. No schedule
    /// of the tree reaches this refusal: a scenario that both changes a range's configuration
    /// and splits it waits for the change to end first.
    ///
    /// The block holds ids throughout, so "no id taken" reads the ids left, not an empty
    /// block's zero. Each answer is read before `changing()` is asked, so a core that stops
    /// counting any of these states as a change fails here on the host's answer.
    // PROPOSED(D-145)
    #[test]
    fn a_split_asked_while_a_change_is_under_way_is_refused_at_proposal_and_takes_no_id() {
        use ananke_env::sim::{Sim, SimConfig};

        const R2: RangeId = RangeId(2);
        /// What `local_input` did with a split: the input it handed the core, the answer it
        /// queued, and the ids left in the node's block after.
        type Asked = (Option<Input>, Option<RangedResponse>, u64);

        let mut sim = Sim::new(SimConfig::new(7));
        let node = sim.add_node();
        let env = sim.env(node);
        let bound = Arc::new(Mutex::new(None));
        env.clone().spawn("bind", {
            let (env, bound) = (env.clone(), bound.clone());
            async move {
                let sock = env
                    .net()
                    .bind(SocketAddr::from(([10, 0, 0, 1], 7000)))
                    .await
                    .expect("a bind");
                *lock(&bound) = Some(sock);
            }
        });
        sim.run_for(Duration::from_millis(1));
        let sock = lock(&bound).take().expect("the socket is bound");
        let mut ids = IdBlocks::new(1);
        assert!(ids.adopt(
            &LeaseRecord {
                run: 1,
                first: 10,
                last: 19,
            },
            false
        ));
        let descriptor = RangeDescriptor {
            range: R2,
            start: user_key(b"k0"),
            end: user_key(b"kz"),
            generation: FIRST_GENERATION,
            voters: vec![ServerId(1), ServerId(2)],
            state: RangeState::Live,
            since: 0,
        };
        let host = ServerHost {
            space: Arc::new(crate::room::AlwaysRoom),
            marks: Marks::default(),
            env: env.clone(),
            id: ServerId(1),
            sock: Arc::new(Named::plain(env.clone(), sock)),
            addrs: BTreeMap::new(),
            peer_lookup: None,
            quiet: None,
            local: Queue::new(),
            stores: Arc::default(),
            left_records: Mutex::default(),
            reads_outstanding: READS_OUTSTANDING,
            lease_reads: true,
            parked: Mutex::default(),
            last_begun: Arc::default(),
            replicas: Arc::new(Mutex::new(
                [(R2, Arc::new(Mutex::new(Replica::new())))].into(),
            )),
            jobs: Queue::new(),
            answers: Queue::new(),
            snaps: Queue::new(),
            ranges: Vec::new(),
            initial: vec![ServerId(1), ServerId(2)],
            raft: RaftConfig::default(),
            variants: Variants::default(),
            node: NodeVariants::correct(),
            range_variants: RangeVariants::correct(),
            confirmed_in: Mutex::default(),
            gaps: Mutex::new(Gaps::default()),
            descriptors: Arc::new(Mutex::new([(R2, descriptor)].into())),
            led: Mutex::new(BTreeMap::new()),
            meta: Queue::new(),
            ids: Arc::new(Mutex::new(ids)),
            refill_at: 0,
            applied: Arc::default(),
            placeholders: Arc::default(),
            on_a_reseed: false,
            office: None,
            switching: Arc::default(),
            votes: None,
            merges: Merges::new(client_addr(), None, None),
        };
        let ask = |core: &Raft, seq: u64| -> Asked {
            let input = host.local_input(
                Local::Request {
                    range: R2,
                    from: client_addr(),
                    request: Request {
                        client: 1,
                        seq,
                        command: Command::Split {
                            key: Bytes::from_static(b"k5"),
                            right: 0,
                        },
                    },
                },
                core,
            );
            let answer = host.answers.remove_first(|_| true).map(|(to, bytes)| {
                assert_eq!(to, client_addr(), "the answer goes to the asker");
                RangedResponse::decode(bytes).expect("the answer decodes")
            });
            assert!(host.answers.is_empty(), "one answer at most");
            (input, answer, lock(&host.ids).left())
        };
        let refused = |seq: u64| RangedResponse {
            range: R2,
            response: Response {
                client: 1,
                seq,
                reply: Reply::Outcome(Outcome::Refused(SplitRefusal::ConfigurationChanging)),
            },
        };
        let rejected = |outputs: &[Output]| {
            outputs
                .iter()
                .any(|output| matches!(output, Output::Rejected { .. }))
        };
        let config = RaftConfig {
            range: R2.get(),
            ..RaftConfig::default()
        };

        // (a) A leader of one with no change under way: the split takes the block's first
        // id and is proposed, and nothing is answered yet.
        let mut core = Raft::new(
            ServerId(1),
            Configuration::of(&[ServerId(1)]),
            config.clone(),
            7,
        );
        let election = core.step(Input::Campaign);
        assert_eq!(core.role(), Role::Leader, "a voter of one elects itself");
        assert_eq!(core.commit(), 1, "the sole voter committed its no-op");
        assert!(
            election
                .iter()
                .any(|out| matches!(out, Output::Apply { through: 1 })),
            "the election asks the apply task to advance before the operator's first request"
        );
        core.step(Input::Applied(1));
        assert!(!core.changing());
        let proposed = Command::Split {
            key: Bytes::from_static(b"k5"),
            right: 10,
        };
        assert_eq!(
            ask(&core, 1),
            (Some(Input::Propose(proposed.encode())), None, 9),
            "with no change under way the split takes an id and is proposed"
        );

        // (b) The same leader adds server 2, which catches up as a learner: the change is
        // accepted, and the configuration in force is still the initial plain one, with no
        // joint entry appended.
        let outputs = core.step(Input::Change(vec![ServerId(1), ServerId(2)]));
        assert!(!rejected(&outputs), "the change is accepted");
        assert_eq!(
            (core.membership(), core.membership_index()),
            (&Configuration::of(&[ServerId(1)]), 0),
            "server 2 catches up before any joint entry"
        );
        assert_eq!(
            ask(&core, 2),
            (None, Some(refused(2)), 9),
            "a split asked while a learner catches up is refused at once, and takes no id"
        );
        assert!(core.changing());

        // `core` elected in the term after its own, by its `Campaign` and server 2's pre-vote
        // and vote, delivered by hand. The wait of a server that starts in a term above 0 is
        // over by then (D-215).
        let elect = |core: Raft| -> Raft {
            let mut core = core.promised_nothing();
            let term = core.term() + 1;
            core.step(Input::Campaign);
            for message in [
                Message::PreVoteResponse {
                    term,
                    granted: true,
                },
                Message::RequestVoteResponse {
                    term,
                    granted: true,
                    asker: None,
                },
            ] {
                core.step(Input::Message {
                    from: ServerId(2),
                    message,
                    now: 0,
                });
            }
            assert_eq!(
                (core.role(), core.term()),
                (Role::Leader, term),
                "server 2's pre-vote and vote elect 1"
            );
            core
        };
        // Server 2's acknowledgement, in `term`, of an AppendEntries after `prev_index` whose
        // entries end at `match_index`: what server 2's core answers once it holds them
        // (`Raft::on_append_entries`).
        let ack = |core: &mut Raft, term: Term, prev_index: Index, match_index: Index| {
            core.step(Input::Message {
                from: ServerId(2),
                message: Message::AppendEntriesResponse {
                    term,
                    success: true,
                    prev_index,
                    match_index,
                    hint: 0,
                    echo: 0,
                    local: 0,
                    incarnation: 0,
                    refused: false,
                    reseeded: false,
                },
                now: 0,
            });
        };

        // A term-1 leader ready to accept a change. Server 2 replicated the no-op.
        let elected = |voters: &[ServerId]| {
            let mut core = elect(Raft::new(
                ServerId(1),
                Configuration::of(voters),
                config.clone(),
                7,
            ));
            ack(&mut core, 1, 0, 1);
            assert_eq!(core.commit(), 1);
            core.step(Input::Applied(1));
            core
        };

        // (c) A leader of two removes server 2. A change that only removes appends the joint
        // entry at once (`Raft::on_change`), and it stays uncommitted while server 2 is
        // silent.
        let mut core = elected(&[ServerId(1), ServerId(2)]);
        let outputs = core.step(Input::Change(vec![ServerId(1)]));
        assert!(!rejected(&outputs), "the change is accepted");
        assert_eq!(
            core.membership().new_voters,
            Some(vec![ServerId(1)]),
            "the joint configuration is in force"
        );
        assert!(
            core.commit() < core.membership_index(),
            "the joint entry is uncommitted"
        );
        assert_eq!(
            ask(&core, 3),
            (None, Some(refused(3)), 9),
            "a split asked while the joint configuration is in force is refused at once, and \
             takes no id"
        );
        assert!(core.changing());

        // D-155
        // (d) A leader of three removes server 3. The joint entry, appended at 2 after the
        // leader's no-op at 1, commits on server 2's acknowledgement of it, and the leader
        // appends `C_new`, `{1, 2}`, at 3 (`Raft::after_commit`). With server 2 silent again
        // `C_new` stays uncommitted: the configuration in force is plain and not committed.
        // Then an ordinary write is appended after it, so `C_new` is no longer the last
        // entry, and both stay uncommitted.
        let mut core = elected(&[ServerId(1), ServerId(2), ServerId(3)]);
        let outputs = core.step(Input::Change(vec![ServerId(1), ServerId(2)]));
        assert!(!rejected(&outputs), "the change is accepted");
        assert_eq!(
            (core.membership_index(), core.commit()),
            (2, 1),
            "the joint entry is appended at 2, uncommitted"
        );
        ack(&mut core, 1, 1, 2);
        assert_eq!(
            (
                core.membership(),
                core.membership_index(),
                core.commit(),
                core.last_index()
            ),
            (&Configuration::of(&[ServerId(1), ServerId(2)]), 3, 2, 3),
            "the joint entry is committed and C_new is appended at 3, the last entry, \
             uncommitted"
        );
        assert_eq!(
            ask(&core, 4),
            (None, Some(refused(4)), 9),
            "a split asked while C_new is appended and uncommitted is refused at once, and \
             takes no id"
        );
        assert!(core.changing());
        core.step(Input::Propose(
            Command::Put {
                key: Bytes::from_static(b"k1"),
                value: Bytes::from_static(b"v1"),
            }
            .encode(),
        ));
        assert_eq!(
            (core.membership_index(), core.commit(), core.last_index()),
            (3, 2, 4),
            "a write is appended at 4, after C_new, both uncommitted"
        );
        assert_eq!(
            ask(&core, 5),
            (None, Some(refused(5)), 9),
            "a split asked while C_new is uncommitted under a later write is refused at once, \
             and takes no id"
        );
        assert!(core.changing());

        // D-155
        // (e) The joint configuration committed, and `C_new` not yet appended: a server
        // restored from a snapshot at 2 whose record carries the joint configuration, `{1, 2}`
        // to `{1}`, starts with its commit index at 2, and is elected in term 2. Its no-op at
        // 3 is uncommitted, and `after_commit` appends `C_new` only at its first commit in
        // that term. No server catches up, and the configuration in force lies at the commit
        // index, not past it, so the joint configuration alone makes this a change under way.
        let joint = Configuration {
            voters: vec![ServerId(1), ServerId(2)],
            new_voters: Some(vec![ServerId(1)]),
            ..Configuration::default()
        };
        let core = elect(Raft::restore_compacted(
            ServerId(1),
            Configuration::of(&[ServerId(1), ServerId(2)]),
            config.clone(),
            7,
            1,
            None,
            2,
            1,
            Some(joint.clone()),
            Vec::new(),
            false,
        ));
        assert_eq!(
            (
                core.membership(),
                core.membership_index(),
                core.commit(),
                core.last_index()
            ),
            (&joint, 2, 2, 3),
            "the joint configuration is in force and committed at 2, under the no-op at 3"
        );
        assert_eq!(
            ask(&core, 6),
            (None, Some(refused(6)), 9),
            "a split asked while a committed joint configuration is in force is refused at \
             once, and takes no id"
        );
        assert!(core.changing());

        // D-155
        // (f) An earlier term's `C_new`, not yet seen committed: a server restored at term 1
        // with a log of the no-op at 1 and `C_new`, `{1, 2}`, at 2, both of term 1, starts
        // with its commit index at 0, and is elected in term 2. `C_new` is neither the
        // leader's last entry, its no-op at 3 following it, nor of the leader's term. Server
        // 2's acknowledgement of the no-op commits through 3, `C_new` with it, and the split
        // is then proposed.
        let c_new = Configuration::of(&[ServerId(1), ServerId(2)]);
        let mut core = elect(Raft::restore(
            ServerId(1),
            Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)]),
            config.clone(),
            7,
            1,
            None,
            vec![
                Entry {
                    term: 1,
                    index: 1,
                    payload: Payload::Noop,
                },
                Entry {
                    term: 1,
                    index: 2,
                    payload: Payload::Config(c_new.clone()),
                },
            ],
        ));
        assert_eq!(
            (
                core.membership(),
                core.membership_index(),
                core.commit(),
                core.last_index()
            ),
            (&c_new, 2, 0, 3),
            "term 1's C_new is in force at 2, uncommitted as the leader knows it, under the \
             no-op at 3"
        );
        assert_eq!(
            ask(&core, 7),
            (None, Some(refused(7)), 9),
            "a split asked of a newly elected leader that has not seen an earlier term's C_new \
             commit is refused at once, and takes no id"
        );
        assert!(core.changing());
        ack(&mut core, 2, 2, 3);
        assert_eq!(core.commit(), 3, "the no-op commits, and C_new with it");
        let proposed = Command::Split {
            key: Bytes::from_static(b"k5"),
            right: 11,
        };
        assert_eq!(
            ask(&core, 8),
            (Some(Input::Propose(proposed.encode())), None, 8),
            "once C_new is committed the split takes the next id and is proposed"
        );
        assert!(!core.changing());

        // D-155
        // (g) A leader that `C_new` removes. A leader of three steps `Change([2])`, which
        // removes itself and server 3. The joint entry, appended at 2 after the leader's
        // no-op at 1, commits on server 2's acknowledgement of it, which puts it on a
        // majority of `{1, 2, 3}` and of `{2}`, and the leader appends `C_new`, `{2}`, at 3
        // (`Raft::after_commit`). The leader does not count itself for `C_new`, so with
        // server 2 silent again `C_new` stays uncommitted, and 1 still leads: `after_commit`
        // steps it down only once `C_new` commits. The configuration in force is plain and
        // not committed, and the leader is not a voter of it.
        let mut core = elected(&[ServerId(1), ServerId(2), ServerId(3)]);
        let outputs = core.step(Input::Change(vec![ServerId(2)]));
        assert!(!rejected(&outputs), "the change is accepted");
        assert_eq!(
            (core.membership_index(), core.commit()),
            (2, 1),
            "the joint entry is appended at 2, uncommitted"
        );
        ack(&mut core, 1, 1, 2);
        assert_eq!(
            (
                core.membership(),
                core.membership_index(),
                core.commit(),
                core.last_index()
            ),
            (&Configuration::of(&[ServerId(2)]), 3, 2, 3),
            "the joint entry is committed and C_new, which removes the leader, is appended at \
             3, the last entry, uncommitted"
        );
        assert_eq!(core.role(), Role::Leader, "1 leads until C_new commits");
        assert_eq!(
            ask(&core, 9),
            (None, Some(refused(9)), 8),
            "a split asked of a leader that C_new removes, while C_new is uncommitted, is \
             refused at once, and takes no id"
        );
        assert!(core.changing());

        // D-223
        // (h) A leader of one adds server 2, which has caught up, and waits for range 0's word
        // on where it is. The configuration in force is plain and committed, and the word is
        // all that the joint entry waits for: with it the next answer brings the entry.
        let told = RaftConfig {
            host_tells_addresses: true,
            ..config.clone()
        };
        let mut core = Raft::new(ServerId(1), Configuration::of(&[ServerId(1)]), told, 7);
        core.step(Input::Campaign);
        core.step(Input::Applied(1));
        let outputs = core.step(Input::Change(vec![ServerId(1), ServerId(2)]));
        assert!(!rejected(&outputs), "the change is accepted");
        ack(&mut core, 1, 1, 2);
        assert_eq!(
            core.membership(),
            &Configuration::of(&[ServerId(1)]),
            "no joint entry without the word"
        );
        assert_eq!(
            ask(&core, 10),
            (None, Some(refused(10)), 8),
            "a split asked while a change waits for an address is refused at once, and takes no \
             id"
        );
        assert!(core.changing());
        core.tell_address(ServerId(2), None);
        ack(&mut core, 1, 2, 2);
        assert!(core.membership().new_voters.is_some(), "the word was all");

        // D-250
        // (i) A leader that hands over takes no split either, with no change under way. The core
        // gets the command without an id in it and turns it away, as a follower's does.
        let mut core = elected(&[ServerId(1), ServerId(2)]);
        core.step(Input::Transfer(ServerId(2)));
        assert!(!core.changing());
        let unnamed = Command::Split {
            key: Bytes::from_static(b"k5"),
            right: 0,
        };
        assert_eq!(
            ask(&core, 11),
            (Some(Input::Propose(unnamed.encode())), None, 8),
            "a split asked while the leader hands over takes no id"
        );
        assert!(rejected(&core.step(Input::Propose(unnamed.encode()))));
    }

    /// What [`split_with_no_descriptor`] found once the split's apply was done: its effect
    /// and outcome, P's and R's descriptors as the store holds them, the host's table, and
    /// the store's applied index.
    type NoDescriptor = (
        Option<(ApplyEffect, Outcome)>,
        Option<RangeDescriptor>,
        Option<RangeDescriptor>,
        BTreeMap<RangeId, RangeDescriptor>,
        Index,
    );

    /// [`split_case`]'s split at index 9, on a voter of three whose replica of P holds no
    /// descriptor and has applied 1 to 8 with nothing in them, as a re-seeded replica its
    /// log brings back does; `configured` is what configuration names, and `node_variants`
    /// the node's set.
    // PROPOSED(D-138)
    fn split_with_no_descriptor(
        configured: BTreeMap<RangeId, RangeDescriptor>,
        node_variants: NodeVariants,
    ) -> NoDescriptor {
        use ananke_env::sim::{Sim, SimConfig};

        let case = split_case();
        let (p, r) = (case.parent.range, case.r);
        let mut sim = Sim::new(SimConfig::new(7));
        let node = sim.add_node();
        let env = sim.env(node);
        let table: Arc<Mutex<BTreeMap<RangeId, RangeDescriptor>>> = Arc::default();
        let found: Arc<Mutex<Option<NoDescriptor>>> = Arc::default();
        env.clone().spawn("test", {
            let (env, table, found) = (env.clone(), table.clone(), found.clone());
            async move {
                let prefix = KeyPrefix::group(p.get());
                let (store, _) = RaftStore::open_dir(
                    env.clone(),
                    EngineConfig::new(PathBuf::from("/n1")),
                    prefix.clone(),
                )
                .await
                .expect("the store opens");
                let store = Arc::new(store);
                for index in 1..=8 {
                    store
                        .apply(index, WriteBatch::new())
                        .await
                        .expect("an empty apply");
                }
                let sock = env
                    .net()
                    .bind(SocketAddr::from(([10, 0, 0, 1], 7000)))
                    .await
                    .expect("a bind");
                let config = Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)]);
                let applier = ServerApplier {
                    meta_records: Mutex::default(),
                    last_begun: Arc::default(),
                    base_dir: PathBuf::from("/n1"),
                    placeholders: Arc::default(),
                    env: env.clone(),
                    id: ServerId(1),
                    sock: Arc::new(Named::plain(env.clone(), sock)),
                    stores: Arc::default(),
                    replicas: Arc::default(),
                    local: Queue::new(),
                    snaps: Queue::new(),
                    engine_dir: PathBuf::from("/n1"),
                    node_variants,
                    range_variants: RangeVariants::correct(),
                    cores: Variants::default(),
                    descriptors: table.clone(),
                    applied: Arc::new(Mutex::new(
                        [(
                            p,
                            Applied {
                                index: 8,
                                term: 1,
                                config,
                            },
                        )]
                        .into(),
                    )),
                    id_block: 8,
                    raft: RaftConfig::default(),
                    switching: Arc::default(),
                    marks: Marks::default(),
                    configured: Arc::new(configured),
                };
                let answered = applier
                    .split(p, 9, 1, &Bytes::from_static(b"k5"), r.get(), &store)
                    .await
                    .expect("the split's apply");
                let held = |range: RangeId| {
                    let store = store.clone();
                    async move {
                        store
                            .engine()
                            .get(&KeyPrefix::group(range.get()).descriptor_key())
                            .await
                            .expect("a read")
                            .map(|bytes| RangeDescriptor::decode(bytes).expect("a descriptor"))
                    }
                };
                let (left, right) = (held(p).await, held(r).await);
                let applied = store.applied();
                *lock(&found) = Some((answered, left, right, lock(&table).clone(), applied));
            }
        });
        sim.run_for(Duration::from_secs(1));
        lock(&found).take().expect("the split's apply finished")
    }

    /// A replica of P that holds no descriptor, as `ReseedMakesUserRanges` makes one, applies
    /// P's split from the descriptor that configuration names for P (#199, D-138): it takes it,
    /// writes P's left half and R at the next generation, and puts both in the host's table. The
    /// correct node has no such replica, and names nothing here: a replica with neither
    /// descriptor refuses the split, `NotLive`, and writes nothing but the applied index.
    // D-225
    #[test]
    fn a_replica_with_no_descriptor_takes_a_split_from_the_descriptor_configuration_names() {
        let case = split_case();
        let (p, r) = (case.parent.range, case.r);
        let configured: BTreeMap<RangeId, RangeDescriptor> = [(p, case.parent.clone())].into();
        let left = case.after.get(&p).cloned().expect("P's left half");

        let (answered, held_left, held_right, table, applied) =
            split_with_no_descriptor(configured.clone(), NodeVariants::correct());
        assert_eq!(
            answered,
            Some((ApplyEffect::Took, Outcome::Done)),
            "the split is taken from configuration's descriptor"
        );
        assert_eq!(held_left.as_ref(), Some(&left), "P's left half is written");
        assert_eq!(held_right.as_ref(), Some(&case.right), "R is written");
        assert_eq!(
            table,
            [(p, left), (r, case.right.clone())].into(),
            "both halves are in the host's table"
        );
        assert_eq!(applied, 9);

        let expected = Some((
            ApplyEffect::Refused,
            Outcome::Refused(SplitRefusal::NotLive),
        ));
        let (answered, held_left, held_right, table, applied) =
            split_with_no_descriptor(BTreeMap::new(), NodeVariants::correct());
        assert_eq!(
            answered, expected,
            "a range configuration does not name is refused as before"
        );
        assert_eq!((held_left, held_right), (None, None));
        assert!(table.is_empty());
        assert_eq!(applied, 9);
    }

    /// What [`split_on`] found once the split's apply was done.
    // PROPOSED(D-146)
    struct SplitOn {
        /// The apply's effect and outcome.
        answered: Option<(ApplyEffect, Outcome)>,
        /// P's descriptor, as the store holds it.
        left: Option<RangeDescriptor>,
        /// R's descriptor, as the store holds it.
        right: Option<RangeDescriptor>,
        /// Every key under R's prefix, `KeyPrefix::group(9)`, with its value, in key order:
        /// R's descriptor and its Raft state, which only a voter's batch writes.
        right_state: Vec<(Bytes, Bytes)>,
        /// Every key under the prefix of the range that was here ([`Held`]), with its value,
        /// before the split's apply and after it. None where no range was.
        // D-214
        here: [Vec<(Bytes, Bytes)>; 2],
        /// The value of each of [`split_on_keys`], in order, or `None` where the key is gone.
        values: Vec<Option<Bytes>>,
        /// The value of each of [`beside_keys`], in order, or `None` where the key is gone.
        beside: Vec<Option<Bytes>>,
        /// The host's table.
        table: BTreeMap<RangeId, RangeDescriptor>,
        /// The store's applied index.
        applied: Index,
        /// Every event traced.
        traced: Vec<TraceEvent>,
        /// How many `Local::RangeAdded` the apply queued for the `raft` task.
        added: usize,
        /// The ranges the apply queued for the `snapshot` task with their spans, in order: what
        /// a take of each covers from there on.
        // D-214
        hosted: Vec<(RangeId, Vec<KeyRange<Bytes>>)>,
        /// R's store, where the apply opened one beside P's: its applied index and its
        /// current term.
        right_store: Option<(Index, Term)>,
        /// The same of the range that was here, if its store was open.
        // D-214
        here_store: Option<(Index, Term)>,
        /// The open splits of P: what its store has on record, and what the node goes by.
        // D-262
        open: [Vec<OpenSplit>; 2],
    }

    /// The user keys [`split_on`]'s index 1 writes into P, `k0` to `k8`, each with a value
    /// of its own: P's span `[k0, k9)` holds every one, `k0` to `k4` left of the cut at
    /// `k5` and `k5` to `k8` right of it.
    // PROPOSED(D-146)
    fn split_on_keys() -> Vec<(Bytes, Bytes)> {
        (0..9)
            .map(|i| {
                (
                    user_key(format!("k{i}").as_bytes()),
                    Bytes::from(format!("v{i}")),
                )
            })
            .collect()
    }

    /// Two user keys of range 5, the range beside P over `[k9, kz)`, each with a value of
    /// its own: `k9`, range 5's first key and P's end, and `ka` inside range 5. A removal
    /// of the right span that runs past P's end takes one or both.
    // PROPOSED(D-146)
    fn beside_keys() -> Vec<(Bytes, Bytes)> {
        [("k9", "v9"), ("ka", "va")]
            .into_iter()
            .map(|(key, value)| (user_key(key.as_bytes()), Bytes::from(value)))
            .collect()
    }

    /// [`split_case`]'s split at index 9 on node `id`, whose replica of P has applied 1 to
    /// 8 with `config` the configuration in force at 8, the latest at or below the split:
    /// index 1 wrote P's descriptor and [`split_on_keys`], and 2 to 8 nothing. Index 1 also
    /// wrote [`beside_keys`], on the node's one engine, where range 5's own applies would
    /// write them. The host's table starts as `case.before`. What the apply answered, and
    /// what the store, the engine, the host and the trace held after it.
    // PROPOSED(D-146)
    fn split_on(id: ServerId, config: Configuration) -> SplitOn {
        split_beside(id, config, None, RangeVariants::correct())
    }

    /// The range that the node of [`split_beside`] holds in the span of the right half R before
    /// the split. An install made it, with values of its own for its keys.
    // D-214
    #[derive(Clone, Copy, Debug)]
    struct Held {
        /// The entry that the install brought it to, and the entry's term.
        at: (Index, Term),
        /// Whether it is R's own right half and not R: R has split since at `k7`.
        part: bool,
        /// Whether the install wrote its quarantine, as it does on a re-seeded node.
        quarantined: bool,
        /// Whether its store is open. One that failed to open after its install leaves its
        /// descriptor in the host's table and no store (`install_placeholder`).
        open: bool,
    }

    impl Held {
        /// Its descriptor: the split's of R, two generations later where it is past the split's
        /// entry, or that of range 12 over the part from `k7` on.
        fn here(self) -> RangeDescriptor {
            let mut here = split_case().right;
            if self.at.0 > 9 {
                here.generation += 2;
            }
            if self.part {
                here.range = RangeId(12);
                here.start = user_key(b"k7");
            }
            here
        }

        /// The keys of [`split_on_keys`] in its span, each with its own value.
        fn keys(self) -> Vec<(Bytes, Bytes)> {
            let first = if self.part { 7 } else { 5 };
            (first..9)
                .map(|i| {
                    (
                        user_key(format!("k{i}").as_bytes()),
                        Bytes::from(format!("r{i}")),
                    )
                })
                .collect()
        }
    }

    /// Every key under `range`'s prefix, with its value, in key order.
    // D-214
    async fn raft_state<E: Environment>(
        store: &RaftStore<E>,
        range: RangeId,
    ) -> Vec<(Bytes, Bytes)> {
        let (engine, span) = (store.engine(), KeyPrefix::group(range.get()).span());
        engine
            .seek(
                span.start.as_ref()..span.end.as_ref(),
                64,
                &engine.snapshot(),
            )
            .await
            .expect("a seek")
    }

    /// What the node of [`split_after`] is like as P's log comes to the split.
    // D-211
    #[derive(Clone, Debug, Default)]
    struct Before {
        /// R, or a part of it, where the node holds one.
        held: Option<Held>,
        /// The node's mark of R, where it has left it.
        left: Option<Mark>,
        /// The loss of P's replica here, where a re-seed built its store.
        lost: Option<Lost>,
    }

    /// The replica of P in [`split_after`] on a store that a re-seed built.
    // D-316
    #[derive(Clone, Copy, Debug)]
    struct Lost {
        /// The index that the store keeps with the word that it votes again. None before that word.
        told_at: Option<Index>,
        /// Whether such a store votes again on this node.
        rule: bool,
        variant: Option<NodeVariant>,
    }

    /// [`split_on`] under `range_variants`, and, where `held` says so, on a node that holds R
    /// or a part of it already ([`split_after`]).
    // D-214
    fn split_beside(
        id: ServerId,
        config: Configuration,
        held: Option<Held>,
        range_variants: RangeVariants,
    ) -> SplitOn {
        let before = Before {
            held,
            ..Before::default()
        };
        split_after(id, config, before, range_variants)
    }

    /// [`split_on`] under `range_variants`, on a node that is like `before`. Where that says
    /// anything the node has lost its store, and P is what lets R or a part of it in: a re-seeded
    /// replica that its log brought back, with no descriptor in its store or in the host's table
    /// (PROPOSED D-138). Configuration names `case.parent` for it, and index 1 wrote the user keys
    /// alone.
    // D-214
    // D-211: what the node has left.
    fn split_after(
        id: ServerId,
        config: Configuration,
        before: Before,
        range_variants: RangeVariants,
    ) -> SplitOn {
        use ananke_env::sim::{Sim, SimConfig, SimEnv};

        let replays = before.held.is_some() || before.left.is_some();
        let Before { held, left, lost } = before;
        let rule = lost.is_some_and(|lost| lost.rule);
        let bug = lost.and_then(|lost| lost.variant);
        let node_variants = bug.map_or_else(NodeVariants::correct, |bug| NodeVariants::of(&[bug]));

        let case = split_case();
        let (p, r) = (case.parent.range, case.r);
        let mut sim = Sim::new(SimConfig::new(7));
        let node = sim.add_node();
        let env = sim.env(node);
        let mut before = case.before.clone();
        let here = held.map(Held::here);
        if replays {
            before.remove(&p);
        }
        if let Some(here) = &here {
            before.insert(here.range, here.clone());
        }
        let table = Arc::new(Mutex::new(before));
        let found: Arc<Mutex<Option<SplitOn>>> = Arc::default();
        env.clone().spawn("test", {
            let (env, table, found, parent) = (
                env.clone(),
                table.clone(),
                found.clone(),
                case.parent.clone(),
            );
            async move {
                let prefix = KeyPrefix::group(p.get());
                let (mut store, _) = RaftStore::open_dir(
                    env.clone(),
                    EngineConfig::new(PathBuf::from("/n1")),
                    prefix.clone(),
                )
                .await
                .expect("the store opens");
                if let Some(lost) = lost {
                    store.mark_reseeded(5, true).await.expect("the mark");
                    let word = Persist {
                        term: store.term(),
                        vote: store.vote(),
                        truncate_from: None,
                        append: Vec::new(),
                        config: None,
                        compact_to: None,
                        settled: lost.told_at.is_some(),
                        votes_again: lost.told_at,
                    };
                    store.persist(&word).await.expect("the word");
                }
                let store = Arc::new(store);
                for index in 1..=8 {
                    let mut batch = WriteBatch::new();
                    if index == 1 {
                        if !replays {
                            batch.put(prefix.descriptor_key(), parent.encode());
                        }
                        for (key, value) in split_on_keys().into_iter().chain(beside_keys()) {
                            batch.put(key, value);
                        }
                    }
                    store.apply(index, batch).await.expect("an apply");
                }
                let stores: Arc<Mutex<BTreeMap<RangeId, Arc<RaftStore<SimEnv>>>>> = Arc::default();
                if let (Some(held), Some(here)) = (held, &here) {
                    let right = KeyPrefix::group(here.range.get());
                    let repair = ananke_raft::snapshot::Repair {
                        term: 3,
                        vote: None,
                        tail: Vec::new(),
                        quarantined: held.quarantined,
                        incarnation: 77,
                        settled: false,
                        votes_again: None,
                    };
                    let mut batch = ananke_raft::snapshot::repair_writes(
                        &right,
                        &repair,
                        held.at.0,
                        held.at.1,
                        &config,
                        &BTreeSet::new(),
                    );
                    batch.put(right.descriptor_key(), here.encode());
                    for (key, value) in held.keys() {
                        batch.put(key, value);
                    }
                    store.engine().write(batch, true).await.expect("its state");
                    if held.open {
                        let (opened, _) = store.open_sibling(right).await.expect("its store");
                        lock(&stores).insert(here.range, Arc::new(opened));
                    }
                }
                let here = here.map(|here| here.range);
                let mut states = [Vec::new(), Vec::new()];
                if let Some(here) = here {
                    states[0] = raft_state(&store, here).await;
                }
                let sock = env
                    .net()
                    .bind(SocketAddr::from(([10, 0, 0, 1], 7000)))
                    .await
                    .expect("a bind");
                let applier = ServerApplier {
                    meta_records: Mutex::default(),
                    last_begun: Arc::default(),
                    base_dir: PathBuf::from("/n1"),
                    placeholders: Arc::default(),
                    env: env.clone(),
                    id,
                    sock: Arc::new(Named::plain(env.clone(), sock)),
                    stores: stores.clone(),
                    replicas: Arc::default(),
                    local: Queue::new(),
                    snaps: Queue::new(),
                    engine_dir: PathBuf::from("/n1"),
                    node_variants,
                    range_variants,
                    cores: Variants::default(),
                    descriptors: table.clone(),
                    applied: Arc::new(Mutex::new(
                        [(
                            p,
                            Applied {
                                index: 8,
                                term: 1,
                                config,
                            },
                        )]
                        .into(),
                    )),
                    id_block: 8,
                    raft: RaftConfig {
                        names_stores: rule,
                        rebuilt_stores_vote: rule,
                        ..RaftConfig::default()
                    },
                    switching: Arc::default(),
                    marks: Marks::as_left(
                        &left.map(|mark| (r, mark)).into_iter().collect::<Vec<_>>(),
                    ),
                    configured: Arc::new(replays.then_some((p, parent)).into_iter().collect()),
                };
                let answered = applier
                    .split(p, 9, 1, &Bytes::from_static(b"k5"), r.get(), &store)
                    .await
                    .expect("the split's apply");
                let engine = store.engine();
                let mut held = Vec::new();
                for range in [p, r] {
                    held.push(
                        engine
                            .get(&KeyPrefix::group(range.get()).descriptor_key())
                            .await
                            .expect("a read")
                            .map(|bytes| RangeDescriptor::decode(bytes).expect("a descriptor")),
                    );
                }
                let right = held.pop().flatten();
                let left = held.pop().flatten();
                let right_state = raft_state(&store, r).await;
                if let Some(here) = here {
                    states[1] = raft_state(&store, here).await;
                }
                let mut values = Vec::new();
                for (key, _) in split_on_keys() {
                    values.push(engine.get(&key).await.expect("a read"));
                }
                let mut beside = Vec::new();
                for (key, _) in beside_keys() {
                    beside.push(engine.get(&key).await.expect("a read"));
                }
                let stands = |range: RangeId| {
                    lock(&stores)
                        .get(&range)
                        .map(|store| (store.applied(), store.term()))
                };
                let mut hosted = Vec::new();
                while let Some(job) = applier.snaps.remove_first(|_| true) {
                    if let SnapJob::Host { range, spans } = job {
                        hosted.push((range, spans));
                    }
                }
                let recorded = open_splits::recorded(&store).await.expect("a list");
                let open = [recorded, applier.switching.open.of(p)];
                *lock(&found) = Some(SplitOn {
                    answered,
                    left,
                    right,
                    right_state,
                    here: states,
                    values,
                    beside,
                    table: lock(&table).clone(),
                    applied: store.applied(),
                    traced: Vec::new(),
                    added: applier
                        .local
                        .count(|local| matches!(local, Local::RangeAdded { .. })),
                    hosted,
                    right_store: stands(r),
                    here_store: here.and_then(stands),
                    open,
                });
            }
        });
        sim.run_for(Duration::from_secs(1));
        let mut found = lock(&found).take().expect("the split's apply finished");
        found.traced = sim.trace().into_iter().map(|record| record.event).collect();
        found
    }

    /// Each of `keys`' values, as [`SplitOn`]'s `values` and `beside` read them where no
    /// key is gone.
    // PROPOSED(D-146)
    fn kept(keys: Vec<(Bytes, Bytes)>) -> Vec<Option<Bytes>> {
        keys.into_iter().map(|(_, value)| Some(value)).collect()
    }

    /// Whether `traced` holds `RangeSplit` of P (range 4) and `RangeCreated` of R (range 9).
    // PROPOSED(D-146)
    fn split_traced(traced: &[TraceEvent]) -> (bool, bool) {
        let split = traced.iter().any(|event| {
            matches!(
                event,
                TraceEvent::RangeSplit {
                    range: 4,
                    right: 9,
                    ..
                }
            )
        });
        let created = traced
            .iter()
            .any(|event| matches!(event, TraceEvent::RangeCreated { range: 9, .. }));
        (split, created)
    }

    /// Q23 at the apply (SHARD.md §5: "the latest configuration entry at or below `s`
    /// plain"). A split whose index lies under a joint configuration, {1, 2, 3} joint with
    /// {1, 2, 4}, applies as nothing, refused `ConfigurationChanging`, on node 1, a voter
    /// of both its halves, and on node 4, a voter of its new half only. Node 4 is not in the
    /// `voters` the apply's choice between a voter and a non-voter reads, so without the
    /// refusal it would take the non-voter's branch and range-delete the right span; node
    /// 1 would take the voter's and write R. On each, the store keeps P's descriptor and
    /// every key, P's and range 5's, R gets no descriptor and no Raft state, the host's
    /// table is unchanged, nothing of the split is traced, and the entry is applied.
    ///
    /// The pair is the same store under the plain configuration the joint one leads to,
    /// {1, 2, 4}, on node 1, and the split takes. As check 18 states (SHARD.md §8; D-100
    /// item 8), R's voters are those of P's plain configuration at `s`, {1, 2, 4}, and P's
    /// descriptor is `[k0, k5)` at the next generation with P's voters, {1, 2, 3}. The
    /// store's descriptor and configuration name different voters, which no correct run
    /// reaches: voters change only by joint consensus, and check 18 gives a descriptor the
    /// voters of the plain configuration that follows a joint one. Only there do the
    /// halves' two sources of voters differ, so the pair is what holds each half to its own.
    ///
    /// No correct run reaches this refusal. The leader refuses the split at proposal on
    /// the same configuration (`Raft::changing` in `local_input`), and the node steps the
    /// proposal in the step that checked it (`node.rs`), so by Log Matching every replica
    /// that applies `s` has a plain configuration at or below it. This test is what holds
    /// the refusal (PROPOSED D-146).
    // PROPOSED(D-146)
    #[test]
    fn a_split_applied_under_a_joint_configuration_is_refused_and_writes_nothing() {
        let case = split_case();
        let joint = Configuration {
            voters: vec![ServerId(1), ServerId(2), ServerId(3)],
            new_voters: Some(vec![ServerId(1), ServerId(2), ServerId(4)]),
            ..Configuration::default()
        };
        for id in [ServerId(1), ServerId(4)] {
            let found = split_on(id, joint.clone());
            assert_eq!(
                found.answered,
                Some((
                    ApplyEffect::Refused,
                    Outcome::Refused(SplitRefusal::ConfigurationChanging)
                )),
                "node {}: a split under a joint configuration is refused",
                id.0
            );
            assert_eq!(
                found.left.as_ref(),
                Some(&case.parent),
                "node {}: P's descriptor is unchanged",
                id.0
            );
            assert_eq!(found.right, None, "node {}: no descriptor of R", id.0);
            assert!(
                found.right_state.is_empty(),
                "node {}: nothing of R's Raft state: {:?}",
                id.0,
                found.right_state
            );
            assert_eq!(
                found.table, case.before,
                "node {}: the host's table is unchanged",
                id.0
            );
            assert_eq!(
                found.applied, 9,
                "node {}: the entry applies as nothing",
                id.0
            );
            assert_eq!(
                found.values,
                kept(split_on_keys()),
                "node {}: every key of P keeps its value",
                id.0
            );
            assert_eq!(
                found.beside,
                kept(beside_keys()),
                "node {}: range 5's k9 and ka keep their values",
                id.0
            );
            assert_eq!(
                split_traced(&found.traced),
                (false, false),
                "node {}: no RangeSplit and no RangeCreated",
                id.0
            );
            assert_eq!(
                (found.added, found.right_store),
                (0, None),
                "node {}: no core and no store of R",
                id.0
            );
        }

        let found = split_on(
            ServerId(1),
            Configuration::of(&[ServerId(1), ServerId(2), ServerId(4)]),
        );
        assert_eq!(
            found.answered,
            Some((ApplyEffect::Took, Outcome::Done)),
            "the same split under the plain configuration the joint one leads to takes"
        );
        assert_eq!(
            found.right.map(|right| right.voters),
            Some(vec![ServerId(1), ServerId(2), ServerId(4)]),
            "R's voters are P's configuration at the split"
        );
        assert_eq!(
            found.left.as_ref(),
            case.after.get(&case.parent.range),
            "P's descriptor is shrunk to [k0, k5) at the next generation and keeps P's voters, \
             not the configuration's (check 18)"
        );
    }

    /// The non-voter's path (SHARD.md §5, Q23; D-107). Node 4, which is not a voter of P's
    /// configuration {1, 2, 3} at `s`, applies the split as P's shrunk descriptor and a
    /// range delete of the right span's keys, and writes nothing of R. `k0` to `k4` keep
    /// their values and `k5` to `k8` are gone, and range 5's `k9`, at P's end, and `ka`
    /// keep theirs: the removal takes the right span's keys and no others. R has no
    /// descriptor and no Raft state on the node, no store, and no core queued. `RangeSplit`
    /// and P's shrunk descriptor are traced, with no `RangeCreated` and no statement of R's
    /// quarantine. The voter's twin follows. Beside these, D-114's
    /// `a_non_voters_split_puts_ps_descriptor_in_the_hosts_table_in_one_acquisition` holds
    /// the host's table, on a store with no user key, and D-107's
    /// `a_non_voters_split_writes_its_batch_and_removes_the_right_span_in_one_step`, in
    /// `ananke-raft`'s `tests/store.rs`, the store's one step across a crash.
    // PROPOSED(D-146)
    #[test]
    fn a_non_voters_split_writes_no_right_half_and_removes_only_the_right_spans_keys() {
        let case = split_case();
        let found = split_on(
            ServerId(4),
            Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)]),
        );
        assert_eq!(
            found.answered,
            Some((ApplyEffect::Took, Outcome::Done)),
            "a non-voter's split"
        );
        assert_eq!(found.applied, 9);
        assert_eq!(
            found.left.as_ref(),
            case.after.get(&case.parent.range),
            "P's descriptor is shrunk to [k0, k5)"
        );
        let expected: Vec<Option<Bytes>> = split_on_keys()
            .into_iter()
            .enumerate()
            .map(|(i, (_, value))| (i < 5).then_some(value))
            .collect();
        assert_eq!(
            found.values, expected,
            "k0 to k4 keep their values and k5 to k8 are removed"
        );
        assert_eq!(
            found.beside,
            kept(beside_keys()),
            "range 5's k9 and ka keep their values"
        );
        assert_eq!(found.right, None, "no descriptor of R");
        assert!(
            found.right_state.is_empty(),
            "nothing of R's Raft state: {:?}",
            found.right_state
        );
        assert_eq!(
            split_traced(&found.traced),
            (true, false),
            "RangeSplit, and no RangeCreated"
        );
        assert!(
            found.traced.iter().any(|event| matches!(
                event,
                TraceEvent::RangeDescriptor { range: 4, index: 9, end, generation, .. }
                    if *end == user_key(b"k5") && *generation == FIRST_GENERATION + 1
            )),
            "P's shrunk descriptor is traced"
        );
        assert!(
            !found.traced.iter().any(|event| matches!(
                event,
                TraceEvent::RaftReseeded { range: 9, .. }
                    | TraceEvent::RaftRecovered { range: 9, .. }
            )),
            "no statement of R's quarantine"
        );
        assert_eq!(
            (found.added, found.right_store),
            (0, None),
            "no core and no store of R"
        );
        assert_eq!(found.table, case.between, "P shrunk and no R in the table");
    }

    /// The right half of a split at entry 9, on a node whose replica of P stands on a store that a re-seed built. It
    /// starts as on any other node where 9 lies behind the index that P's store keeps with its word, since the split was
    /// made after the loss then. In every other case it starts with the mark, on its store and in the trace, and
    /// without a word: R's lost votes are not in P's log. The broken node beside it asks only whether P has the word.
    // D-316: a right half behind the word starts without a mark.
    #[test]
    fn a_right_half_is_marked_unless_the_split_lies_behind_its_parents_word() {
        let mark_of_r = |told_at, rule, variant| {
            let lost = Lost {
                told_at,
                rule,
                variant,
            };
            let before = Before {
                lost: Some(lost),
                ..Before::default()
            };
            let voters = Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)]);
            let found = split_after(ServerId(1), voters, before, RangeVariants::correct());
            let took = Some((ApplyEffect::Took, Outcome::Done));
            assert_eq!(found.answered, took, "{lost:?}");
            let key = KeyPrefix::group(9).key(ananke_raft::store::PURPOSE_META, b"reseeded");
            let mark = found.right_state.iter().find(|(at, _)| *at == key);
            let mark = mark.map(|(_, value)| value.to_vec());
            let states = |event: &_| matches!(event, TraceEvent::RaftReseeded { range: 9, .. });
            let stated = found.traced.iter().any(states);
            assert_eq!(
                mark.is_some(),
                stated,
                "R's store and its statement: {lost:?}"
            );
            mark
        };
        let marked = Some(vec![1]);
        assert_eq!(
            mark_of_r(Some(8), true, None),
            None,
            "the split is behind the word"
        );
        assert_eq!(
            mark_of_r(Some(9), true, None),
            marked,
            "the split is at the word's index"
        );
        assert_eq!(
            mark_of_r(Some(12), true, None),
            marked,
            "the split is before the word"
        );
        assert_eq!(mark_of_r(None, true, None), marked, "P has no word");
        assert_eq!(
            mark_of_r(Some(8), false, None),
            marked,
            "no store votes again here"
        );
        let trusts = Some(NodeVariant::SplitTrustsTheParentsWord);
        assert_eq!(
            mark_of_r(Some(12), true, trusts),
            None,
            "the word alone is asked"
        );
        assert_eq!(mark_of_r(None, true, trusts), marked, "and P has none");
    }

    /// The voter's twin of the non-voter's test above. Node 1, a voter of {1, 2, 3} at `s`,
    /// keeps every key, the right span's and range 5's included, since a split moves no key
    /// (Q2). Beside P's shrunk descriptor it writes R's descriptor and R's Raft state, and
    /// nothing else under R's prefix. R's Raft state is SHARD.md §5's list, as RAFT.md §3
    /// lays out its keys: the hard state, the applied index, the incarnation, the
    /// configuration and the snapshot record, with no quarantine flag, since P's replica has
    /// none. Each key holds what `split_state_into` writes from P's configuration at `s`,
    /// the split's index and the incarnation `RangeCreated` states. The apply opens R's
    /// store at applied index 9 and current term 1, from its floor (9, 1), traces
    /// `RangeCreated` and queues R's core.
    // PROPOSED(D-146)
    #[test]
    fn a_voters_split_keeps_the_right_spans_keys_and_writes_the_right_half() {
        use ananke_raft::store::PURPOSE_SNAPSHOT;

        let case = split_case();
        let config = Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)]);
        let found = split_on(ServerId(1), config.clone());
        assert_eq!(
            found.answered,
            Some((ApplyEffect::Took, Outcome::Done)),
            "a voter's split"
        );
        assert_eq!(found.applied, 9);
        assert_eq!(found.left.as_ref(), case.after.get(&case.parent.range));
        assert_eq!(
            found.values,
            kept(split_on_keys()),
            "no key moves or goes (Q2)"
        );
        assert_eq!(
            found.beside,
            kept(beside_keys()),
            "range 5's k9 and ka keep their values"
        );
        assert_eq!(found.right.as_ref(), Some(&case.right), "R's descriptor");
        // RAFT.md §3's keys, named here, since `KeyPrefix`'s methods for them are
        // `pub(crate)` in `ananke-raft`. The values below are checked against
        // `split_state_into`'s own output, which would pass with a key it fails to write.
        let prefix = KeyPrefix::group(case.r.get());
        let mut named = vec![
            prefix.descriptor_key(),
            prefix.key(PURPOSE_META, b"hard"),
            prefix.key(PURPOSE_META, b"applied"),
            prefix.key(PURPOSE_META, b"incarnation"),
            prefix.key(PURPOSE_CONFIG, b"config"),
            prefix.key(PURPOSE_SNAPSHOT, b"snapshot"),
        ];
        named.sort();
        assert_eq!(
            found
                .right_state
                .iter()
                .map(|(key, _)| key.clone())
                .collect::<Vec<_>>(),
            named,
            "R's descriptor and its Raft state are RAFT.md §3's keys, and nothing else is under \
             R's prefix"
        );
        let incarnation = found
            .traced
            .iter()
            .find_map(|event| match event {
                TraceEvent::RangeCreated {
                    range: 9,
                    incarnation,
                    ..
                } => Some(*incarnation),
                _ => None,
            })
            .expect("R's creation is traced");
        let mut written = WriteBatch::new();
        written.put(prefix.descriptor_key(), case.right.encode());
        split_state_into(
            &prefix,
            &config,
            9,
            (1, None),
            incarnation,
            false,
            &mut written,
        );
        let mut expected: Vec<(Bytes, Bytes)> = written
            .ops()
            .iter()
            .map(|(key, value)| (key.clone(), value.clone().live().expect("a put")))
            .collect();
        expected.sort();
        assert_eq!(
            found.right_state, expected,
            "each of R's keys holds R's state at the split, from P's configuration at s, the \
             split's index and the incarnation RangeCreated states"
        );
        assert_eq!(
            found.right_store,
            Some((9, 1)),
            "R's store at applied index 9 and current term 1, from its floor (9, 1)"
        );
        assert_eq!(
            split_traced(&found.traced),
            (true, true),
            "RangeSplit and RangeCreated"
        );
        assert_eq!(found.added, 1, "R's core is queued");
        assert_eq!(found.table, case.after);
    }

    /// The right half has its voters' addresses from the split on (SHARD.md §7). Server 3 of
    /// {1, 2, 3} joined, and P's configuration says where it is. The split writes that into both
    /// of R's keys that hold a configuration, the configuration's own and the snapshot record's.
    // D-223: a configuration carries its voters' addresses.
    #[test]
    fn a_split_writes_its_voters_addresses_into_the_right_half() {
        use ananke_raft::store::PURPOSE_SNAPSHOT;

        let address = Bytes::from_static(b"10.0.0.3:7000");
        let config = Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)])
            .with_addresses(&BTreeMap::from([(ServerId(3), address.clone())]));
        let found = split_on(ServerId(1), config);
        assert_eq!(found.answered, Some((ApplyEffect::Took, Outcome::Done)));
        let prefix = KeyPrefix::group(split_case().r.get());
        let mut holds = vec![
            prefix.key(PURPOSE_CONFIG, b"config"),
            prefix.key(PURPOSE_SNAPSHOT, b"snapshot"),
        ];
        holds.sort();
        let has_it = |value: &Bytes| value.windows(address.len()).any(|at| at == address);
        let keys: Vec<Bytes> = found
            .right_state
            .iter()
            .filter(|(_, value)| has_it(value))
            .map(|(key, _)| key.clone())
            .collect();
        assert_eq!(keys, holds, "R's keys that say where server 3 is");
    }

    /// A split leaves what its node holds of its right half already as it is (D-214): on node 1,
    /// a voter of {1, 2, 3} at the split, and on node 4, which is none. The node holds R, by an
    /// install at 20 while P held no descriptor, or only the right half of a later split of R.
    /// It is the same for a range that is quarantined, and for one whose store did not open. The
    /// split takes. P's left half is written, traced, in the host's table and with the `snapshot`
    /// task, whose next take of P holds no key of R. Nothing else changes: every key under the
    /// range's prefix, its user keys, its descriptor in the table and its store are what they
    /// were, and so are the other keys of R's span. No creation is traced, and no core is queued.
    ///
    /// Under `SplitIgnoresHeldRightHalf`, the apply as it was built, node 1 makes R. If R was
    /// here, that is a second time: its applied index goes from 20 back to 9, its term from 3 to
    /// 1 and its descriptor two generations back, and a second core is queued. If a part of it
    /// was, R lies over that part. Node 4 deletes every user key of R's span, and the range that
    /// held them is still in the table.
    // D-214
    #[test]
    fn a_split_leaves_a_right_half_the_node_holds_as_it_is() {
        let case = split_case();
        let p = case.parent.range;
        let left = case.after[&p].start.clone()..case.after[&p].end.clone();
        let config = Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)]);
        // P narrowed, and these beside it.
        let table = |others: &[&RangeDescriptor]| {
            let mut table = case.between.clone();
            table.extend(others.iter().map(|other| (other.range, (*other).clone())));
            table
        };
        // The keys of P's old span, the last of them with the values `own` gives.
        let values = |own: Vec<Option<Bytes>>| {
            let mut values = kept(split_on_keys());
            values.truncate(values.len() - own.len());
            values.extend(own);
            values
        };
        for (part, quarantined, open) in [
            (false, false, true),
            (false, true, true),
            (false, true, false),
            (true, false, true),
            (true, true, true),
            (true, true, false),
        ] {
            let held = Held {
                at: (20, 3),
                part,
                quarantined,
                open,
            };
            let here = held.here();
            for id in [ServerId(1), ServerId(4)] {
                let what = format!("node {}, {held:?}", id.0);
                let run = |variants| split_beside(id, config.clone(), Some(held), variants);
                let found = run(RangeVariants::correct());
                assert_eq!(
                    found.answered,
                    Some((ApplyEffect::Took, Outcome::Done)),
                    "{what}: the split takes"
                );
                assert_eq!(found.applied, 9, "{what}");
                assert_eq!(
                    found.left.as_ref(),
                    case.after.get(&p),
                    "{what}: P's left half is written"
                );
                let [before, after] = &found.here;
                assert!(!before.is_empty(), "{what}: the range was here");
                assert_eq!(
                    after, before,
                    "{what}: its descriptor and Raft state are as they were"
                );
                assert_eq!(found.right, (!part).then(|| here.clone()), "{what}");
                assert_eq!(
                    found.right_state,
                    if part { Vec::new() } else { before.clone() },
                    "{what}: nothing is written of R"
                );
                assert_eq!(
                    found.values,
                    values(kept(held.keys())),
                    "{what}: P's keys and the range's own are there"
                );
                assert_eq!(found.beside, kept(beside_keys()), "{what}: range 5's keys");
                assert_eq!(
                    found.table,
                    table(&[&here]),
                    "{what}: the table holds P narrowed, and the range as it was"
                );
                assert_eq!(
                    found.here_store,
                    open.then_some((20, 3)),
                    "{what}: its store, if it was open"
                );
                assert_eq!(found.added, 0, "{what}: no core is queued");
                assert_eq!(
                    found.hosted,
                    [(p, vec![KeyPrefix::group(p.get()).span(), left.clone()])],
                    "{what}: the `snapshot` task has P's left half"
                );
                assert_eq!(
                    split_traced(&found.traced),
                    (true, false),
                    "{what}: RangeSplit, and no RangeCreated"
                );
                assert!(
                    found.traced.iter().any(|event| matches!(
                        event,
                        TraceEvent::RangeDescriptor { range: 4, index: 9, end, .. }
                            if *end == user_key(b"k5")
                    )),
                    "{what}: P's left half is traced"
                );

                let built = run(RangeVariants::of(&[
                    RangeVariant::SplitIgnoresHeldRightHalf,
                ]));
                let what = format!("{what}, as built");
                assert_eq!(built.answered, found.answered, "{what}");
                assert_eq!(built.left, found.left, "{what}");
                assert_eq!(built.hosted, found.hosted, "{what}");
                let [before, after] = &built.here;
                if id == ServerId(1) {
                    assert_eq!(
                        split_traced(&built.traced),
                        (true, true),
                        "{what}: R is made"
                    );
                    assert_eq!(built.right.as_ref(), Some(&case.right), "{what}");
                    assert_eq!(built.table, table(&[&here, &case.right]), "{what}");
                    assert_eq!(built.values, found.values, "{what}: no key goes");
                    assert_eq!(
                        (built.right_store, built.added),
                        (Some((9, 1)), 1),
                        "{what}: R is at the split, in term 1, with a core of its own"
                    );
                    assert_eq!(after == before, part, "{what}: R's state is written anew");
                } else {
                    assert_eq!(split_traced(&built.traced), (true, false), "{what}");
                    let gone = split_on_keys().len() - 5;
                    assert_eq!(
                        built.values,
                        values(vec![None; gone]),
                        "{what}: every key of R's span is deleted"
                    );
                    assert_eq!(
                        (after, &built.table),
                        (before, &found.table),
                        "{what}: and the range is still here"
                    );
                }
            }
        }
    }

    /// A split does not make a right half again that its node has left at a later generation than
    /// the split gives it (SHARD.md §7, D-211). This is P's log on a node that lost its store: it
    /// comes back to the split that made R, after the node was told that it is out of a later R.
    /// The apply takes, P's left half is written, and R's keys, which P's replay wrote and no
    /// replica holds, go in the same step. A voter at the split does what a node that was none
    /// does. At the split's own generation, which is the first that R has, the mark refuses
    /// nothing.
    ///
    /// **Not where a part of R stands.** R has split too since, and the node holds a range of its
    /// own in R's span, which came by a stream while P had no descriptor. The apply then writes
    /// P's half alone, mark or no mark (D-214). The keys of that replica stay.
    ///
    /// Under `ReturnsBelowRemoval` the voter makes R from the split again, with the
    /// configuration of that time.
    // D-211
    #[test]
    fn a_split_makes_no_right_half_that_its_node_has_left() {
        let case = split_case();
        let born = case.right.generation;
        let config = Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)]);
        let correct = RangeVariants::correct();
        let below = RangeVariants::of(&[RangeVariant::ReturnsBelowRemoval]);
        let (voter, other) = (ServerId(1), ServerId(4));
        let all = kept(split_on_keys());
        let mut gone = all.clone();
        gone[5..].fill(None);
        for (id, removed_at, variants, makes, keeps) in [
            (voter, None, correct, true, all.clone()),
            (voter, Some(born), correct, true, all.clone()),
            (voter, Some(born + 1), correct, false, gone.clone()),
            (voter, Some(born + 1), below, true, all.clone()),
            (other, None, correct, false, gone.clone()),
            (other, Some(born), correct, false, gone.clone()),
            (other, Some(born + 1), correct, false, gone.clone()),
            (other, Some(born + 1), below, false, gone.clone()),
        ] {
            let what = format!("node {}, out at {removed_at:?}, under {variants}", id.0);
            let left = removed_at.map(|excluded_at| Mark {
                excluded_at,
                term: 4,
                vote: Some(ServerId(2)),
            });
            let before = Before {
                left,
                ..Before::default()
            };
            let found = split_after(id, config.clone(), before, variants);
            assert_eq!(
                found.answered,
                Some((ApplyEffect::Took, Outcome::Done)),
                "{what}"
            );
            assert_eq!(found.applied, 9, "{what}");
            assert_eq!(
                found.left.as_ref(),
                case.after.get(&case.parent.range),
                "{what}: P's left half is written"
            );
            assert_eq!(split_traced(&found.traced), (true, makes), "{what}");
            assert_eq!(found.right.is_some(), makes, "{what}: R's descriptor");
            assert_eq!(found.right_state.is_empty(), !makes, "{what}: R's state");
            assert_eq!(found.right_store.is_some(), makes, "{what}: R's store");
            assert_eq!(found.added, usize::from(makes), "{what}: R's core");
            let table = if makes { &case.after } else { &case.between };
            assert_eq!(&found.table, table, "{what}: the host's table");
            assert_eq!(found.values, keeps, "{what}: the keys");
            assert_eq!(found.beside, kept(beside_keys()), "{what}: range 5's keys");
        }

        // With a part of R on the node.
        let part = Held {
            at: (20, 3),
            part: true,
            quarantined: true,
            open: true,
        };
        let mut table = case.between.clone();
        table.insert(part.here().range, part.here());
        let keys = [split_on_keys()[..7].to_vec(), part.keys()].concat();
        for id in [voter, other] {
            let before = Before {
                lost: None,
                left: Some(Mark {
                    excluded_at: born + 1,
                    term: 4,
                    vote: None,
                }),
                held: Some(part),
            };
            let found = split_after(id, config.clone(), before, correct);
            assert_eq!(split_traced(&found.traced), (true, false), "node {}", id.0);
            assert_eq!(found.table, table, "node {}", id.0);
            assert_eq!(
                found.values,
                kept(keys.clone()),
                "node {}: the keys of the part of R are as they were",
                id.0
            );
        }
    }

    /// A split is open on the node that applies it until the node knows that R has committed an
    /// entry of its own (SHARD.md §5). P's store has it on record then, and the node goes by it at
    /// once. So it is for a voter, which makes R, for a node that was none at the split, and where
    /// R is here at the split's own entry, by an install of the state that the split makes. It is
    /// so too where the store of that R did not open: what the install brought, nothing here says.
    ///
    /// The node knows better where it has left R at a later generation, where it holds R past the
    /// split's entry, and where it holds a range that R has split into since, with a store or
    /// without. Under `OpenSplitsUnnamed` nothing is on record, and the node goes by nothing.
    // D-262
    #[test]
    fn a_split_is_on_record_as_open_until_its_node_knows_of_an_entry_of_the_right_half() {
        let case = split_case();
        let born = case.right.generation;
        let config = Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)]);
        let correct = RangeVariants::correct();
        let unnamed = RangeVariants::of(&[RangeVariant::OpenSplitsUnnamed]);
        let (voter, other) = (ServerId(1), ServerId(4));
        let fresh = Before::default;
        let holds = |at, part, open| Before {
            held: Some(Held {
                at,
                part,
                quarantined: true,
                open,
            }),
            ..Before::default()
        };
        let has_left = |excluded_at| Before {
            left: Some(Mark {
                excluded_at,
                term: 4,
                vote: None,
            }),
            ..Before::default()
        };
        let (split, past) = ((9, 1), (20, 3));
        for (what, before, open) in [
            ("R is not here", fresh(), true),
            ("R is at the split's entry", holds(split, false, true), true),
            ("so is R with no store", holds(split, false, false), true),
            ("R is past that entry", holds(past, false, true), false),
            ("a part of R is here", holds(past, true, true), false),
            ("a part with no store", holds(past, true, false), false),
            ("R was left as it was made", has_left(born), true),
            ("R was left later", has_left(born + 1), false),
        ] {
            for (id, variants, open) in [
                (voter, correct, open),
                (other, correct, open),
                (voter, unnamed, false),
            ] {
                let what = format!("{what}, node {}, under {variants}", id.0);
                let found = split_after(id, config.clone(), before.clone(), variants);
                let took = Some((ApplyEffect::Took, Outcome::Done));
                assert_eq!(found.answered, took, "{what}");
                let mut splits = Vec::new();
                if open {
                    splits.push(OpenSplit {
                        right: case.r,
                        index: 9,
                        term: 1,
                    });
                }
                let [recorded, known] = found.open;
                assert_eq!(recorded, splits, "{what}: on record");
                assert_eq!(known, splits, "{what}: at the node");
            }
        }
    }

    /// D-210 at the leader. A copy of a request whose entry is in the log and has not applied is
    /// dropped, whatever the command (D-026). Once the entry has applied, a copy of a refill and
    /// one of a meta update are proposed again, and the new entry takes the old one's place: a
    /// third copy is dropped until that one has applied too. A copy of any other applied command
    /// is still dropped, a split's among them. `AppliedCopyDropped` drops all of them. The two
    /// lists hold every command that a leader proposes as an entry.
    ///
    /// The last copy finds server 2 in office. This server proposed the request and applied it,
    /// and leads no more. It hands a copy of the two to its core as well, which refuses it, and
    /// the answer names server 2. A copy of any other command it drops, as before.
    // D-210
    #[test]
    fn a_copy_of_an_applied_refill_or_meta_update_is_proposed_again_and_of_no_other_command() {
        use ananke_env::sim::{Sim, SimConfig};

        const R2: RangeId = RangeId(2);
        /// Whether the host proposed the request, a copy before its entry applied, a copy
        /// after, a copy before that copy's own entry applied, and one after it.
        type Proposed = [bool; 5];

        let mut sim = Sim::new(SimConfig::new(7));
        let node = sim.add_node();
        let env = sim.env(node);
        let host = Arc::new(Mutex::new(None));
        env.clone().spawn("host", {
            let (env, host) = (env.clone(), host.clone());
            async move {
                let built = install_host(&env, 0, NodeVariants::correct()).await;
                *lock(&host) = Some(built);
            }
        });
        sim.run_for(Duration::from_millis(10));
        let mut host = lock(&host).take().expect("the host is built");
        for range in [ROOT_RANGE, META_RANGE, R2] {
            lock(&host.replicas).insert(range, Arc::new(Mutex::new(Replica::new())));
        }
        let span = RangeDescriptor {
            range: R2,
            start: user_key(b"k0"),
            end: user_key(b"kz"),
            generation: FIRST_GENERATION,
            voters: vec![ServerId(1)],
            state: RangeState::Live,
            since: 0,
        };
        lock(&host.descriptors).insert(R2, span.clone());
        assert!(lock(&host.ids).adopt(
            &LeaseRecord {
                run: 1,
                first: 10,
                last: 19,
            },
            false
        ));

        let mut seq = 0;
        let mut proposed = |variants: &[RangeVariant], range: RangeId, command: &Command| {
            host.range_variants = RangeVariants::of(variants);
            seq += 1;
            // A replica of its own, as the core: the place of a `MergeBegin` that it proposed says
            // nothing in another core's log of the same term.
            lock(&host.replicas).insert(range, Arc::new(Mutex::new(Replica::new())));
            let mut core = Raft::new(
                ServerId(1),
                Configuration::of(&[ServerId(1)]),
                RaftConfig {
                    range: range.get(),
                    ..RaftConfig::default()
                },
                7,
            );
            core.step(Input::Campaign);
            assert_eq!(core.role(), Role::Leader, "a voter of one elects itself");
            core.step(Input::Applied(core.commit()));
            let copy = || Local::Request {
                range,
                from: client_addr(),
                request: Request {
                    client: 1,
                    seq,
                    command: command.clone(),
                },
            };
            let mut ask = |applies: bool| {
                if applies {
                    core.step(Input::Applied(core.commit()));
                }
                let input = host.local_input(copy(), &core);
                let last = core.last_index();
                let handed = input.is_some();
                if let Some(input) = input {
                    core.step(input);
                    host.local_stepped(range, &core, env.decision());
                }
                assert_eq!(
                    core.last_index(),
                    last + u64::from(handed),
                    "a copy handed to the core is an entry of its own"
                );
                assert!(host.answers.is_empty(), "nothing is answered here");
                handed
            };
            let asked: Proposed = [ask(false), ask(false), ask(true), ask(false), ask(true)];

            core.step(Input::Applied(core.commit()));
            core.step(Input::Message {
                from: ServerId(2),
                message: Message::AppendEntries {
                    term: core.term() + 1,
                    prev_index: core.last_index(),
                    prev_term: core.term(),
                    entries: Vec::new(),
                    commit: core.commit(),
                    sent: 0,
                    settled: false,
                },
                now: 0,
            });
            assert_eq!(core.role(), Role::Follower, "server 2 leads the next term");
            let refused = host.local_input(copy(), &core).map(|input| {
                let leader = core.step(input).iter().find_map(|output| match output {
                    Output::Rejected { leader } => Some(*leader),
                    _ => None,
                });
                let leader = leader.expect("only a leader proposes");
                let mut told = host.rejected(range, leader, false);
                let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
                let told = told.as_mut().poll(&mut cx);
                assert!(matches!(told, std::task::Poll::Ready(Ok(()))));
                let (_, bytes) = host.answers.remove_first(|_| true).expect("an answer");
                let answer = RangedResponse::decode(bytes).expect("the answer decodes");
                answer.response.reply
            });
            (asked, refused)
        };
        let named = Some(Reply::NotLeader {
            leader: Some(ServerId(2)),
        });

        let again = [
            (ROOT_RANGE, Command::Refill { node: 4, run: 9 }),
            (
                META_RANGE,
                Command::MetaUpdate {
                    descriptors: vec![span.encode()],
                },
            ),
            (
                R2,
                Command::MergeBegin {
                    right: 3,
                    right_generation: FIRST_GENERATION,
                    boundary: span.end.clone(),
                    voters: vec![1],
                },
            ),
            (
                R2,
                Command::Subsume {
                    into: 1,
                    into_start: user_key(b"a"),
                    begun: 4,
                    right_generation: FIRST_GENERATION,
                    voters: vec![1],
                },
            ),
            (R2, Command::MergeAbort { right: 3, begun: 4 }),
            (
                R2,
                Command::Unfreeze {
                    from: 1,
                    begun: 4,
                    index: 5,
                },
            ),
        ];
        let once = [
            (
                R2,
                Command::Put {
                    key: Bytes::from_static(b"k3"),
                    value: Bytes::from_static(b"v"),
                },
            ),
            (
                R2,
                Command::Delete {
                    key: Bytes::from_static(b"k3"),
                },
            ),
            (
                R2,
                Command::Cas {
                    key: Bytes::from_static(b"k3"),
                    expect: None,
                    value: Bytes::from_static(b"v"),
                },
            ),
            (
                R2,
                Command::Split {
                    key: Bytes::from_static(b"k5"),
                    right: 0,
                },
            ),
            (
                ROOT_RANGE,
                Command::AddNode {
                    node: 4,
                    address: Bytes::from_static(b"10.0.0.4:7000"),
                    replaces: Some(1),
                    store: None,
                },
            ),
            (
                ROOT_RANGE,
                Command::RemoveNode {
                    node: 4,
                    address: Bytes::from_static(b"10.0.0.4:7000"),
                    replaces: Some(1),
                },
            ),
        ];
        for (range, command) in &again {
            assert_eq!(
                proposed(&[], *range, command),
                ([true, false, true, false, true], named.clone()),
                "{command:?}: a copy is proposed again once the entry before it applied"
            );
        }
        for (range, command) in &once {
            assert_eq!(
                proposed(&[], *range, command),
                ([true, false, false, false, false], None),
                "{command:?}: applied once"
            );
        }
        for (range, command) in again.iter().chain(&once) {
            assert_eq!(
                proposed(&[RangeVariant::AppliedCopyDropped], *range, command),
                ([true, false, false, false, false], None),
                "{command:?}: under the variant every copy is dropped"
            );
        }
    }

    /// A host that holds one replica, of a live range `[k0, kz)`, and the core that leads it.
    // D-240
    pub(super) fn led_host() -> (
        ananke_env::sim::Sim,
        ServerHost<ananke_env::sim::SimEnv>,
        Raft,
        RangeDescriptor,
    ) {
        use ananke_env::sim::{Sim, SimConfig};

        let mut sim = Sim::new(SimConfig::new(7));
        let node = sim.add_node();
        let env = sim.env(node);
        let host = Arc::new(Mutex::new(None));
        env.clone().spawn("host", {
            let (env, host) = (env.clone(), host.clone());
            async move {
                let built = install_host(&env, 0, NodeVariants::correct()).await;
                *lock(&host) = Some(built);
            }
        });
        sim.run_for(Duration::from_millis(10));
        let host = lock(&host).take().expect("the host is built");
        let own = RangeDescriptor {
            range: RangeId(2),
            start: user_key(b"k0"),
            end: user_key(b"kz"),
            generation: FIRST_GENERATION,
            voters: vec![ServerId(1)],
            state: RangeState::Live,
            since: 0,
        };
        lock(&host.replicas).insert(own.range, Arc::new(Mutex::new(Replica::new())));
        lock(&host.descriptors).insert(own.range, own.clone());
        let mut core = Raft::new(
            ServerId(1),
            Configuration::of(&[ServerId(1)]),
            RaftConfig {
                range: own.range.get(),
                ..RaftConfig::default()
            },
            7,
        );
        core.step(Input::Campaign);
        assert_eq!(core.role(), Role::Leader, "a voter of one elects itself");
        core.step(Input::Applied(core.commit()));
        (sim, host, core, own)
    }

    /// Asks the host for `command` on its range, and gives back whether the core got anything,
    /// and the reply that was made at receipt, if one was.
    // D-240
    pub(super) fn asked_of(
        host: &ServerHost<ananke_env::sim::SimEnv>,
        core: &Raft,
        range: RangeId,
        seq: u64,
        command: Command,
    ) -> (bool, Option<Reply>) {
        let asked = Local::Request {
            range,
            from: client_addr(),
            request: Request {
                client: 1,
                seq,
                command,
            },
        };
        let handed = host.local_input(asked, core).is_some();
        let reply = host.answers.remove_first(|_| true).map(|(to, bytes)| {
            assert_eq!(to, client_addr());
            let answer = RangedResponse::decode(bytes).expect("the answer decodes");
            assert_eq!(
                (answer.range, answer.response.client, answer.response.seq),
                (range, 1, seq)
            );
            answer.response.reply
        });
        assert!(host.answers.is_empty(), "a request is answered once");
        (handed, reply)
    }

    /// A frozen range refuses a key of its own at receipt, and its descriptor is offered to
    /// nobody whom another range refuses. A merging one goes on serving, and is offered.
    // D-240
    #[test]
    fn a_frozen_range_refuses_its_keys_at_receipt_and_a_merging_one_serves_them() {
        let (_sim, host, core, live) = led_host();
        let merging = RangeState::Merging {
            right: 3,
            right_generation: FIRST_GENERATION,
            begun: 4,
        };
        let frozen = RangeState::Subsumed {
            into: 1,
            into_start: user_key(b"a"),
            begun: 4,
            index: 5,
        };
        let key = Bytes::from_static(b"k3");
        for (seq, (state, serves)) in
            (0..).zip([(RangeState::Live, true), (merging, true), (frozen, false)])
        {
            let own = RangeDescriptor {
                state,
                ..live.clone()
            };
            lock(&host.descriptors).insert(own.range, own.clone());
            let put = Command::Put {
                key: key.clone(),
                value: Bytes::from_static(b"v"),
            };
            let refused = Reply::RangeMismatch {
                descriptors: vec![own.encode()],
            };
            assert_eq!(
                asked_of(&host, &core, own.range, seq, put),
                (serves, (!serves).then_some(refused)),
                "{own:?}"
            );
            let offered = descriptors_for(&lock(&host.descriptors), None, &user_key(&key));
            assert_eq!(offered, if serves { vec![own] } else { Vec::new() });
        }
    }

    /// A copy of a write that this replica proposed gets no answer while the range is frozen, also
    /// where the log holds another entry at the place of the write: the freeze can end, and a server
    /// that still holds the write can lead then. In a live range such a write is gone, so a copy
    /// is taken as a new one. Another client's write is refused in the frozen range.
    // D-259
    #[test]
    fn a_frozen_range_never_refuses_a_copy_of_a_write_that_it_proposed() {
        let (_sim, host, core, live) = led_host();
        let last = core.last_index();
        let replaced = core.term_at(last).expect("the log's last entry") + 1;
        let replica = lock(&host.replicas).get(&live.range).cloned();
        let replica = replica.expect("the host's replica");
        let frozen = RangeState::Subsumed {
            into: 1,
            into_start: user_key(b"a"),
            begun: 4,
            index: 5,
        };
        let put = Command::Put {
            key: Bytes::from_static(b"k3"),
            value: Bytes::from_static(b"v"),
        };
        for (seq, (state, handed)) in (0..)
            .step_by(2)
            .zip([(RangeState::Live, true), (frozen, false)])
        {
            let own = RangeDescriptor {
                state,
                ..live.clone()
            };
            lock(&host.descriptors).insert(own.range, own.clone());
            lock(&replica)
                .proposed
                .insert((1, seq), Places::of((last, replaced)));
            assert_eq!(
                asked_of(&host, &core, own.range, seq, put.clone()),
                (handed, None),
                "a copy, {own:?}"
            );
            let refused = Reply::RangeMismatch {
                descriptors: vec![own.encode()],
            };
            assert_eq!(
                asked_of(&host, &core, own.range, seq + 1, put.clone()),
                (handed, (!handed).then_some(refused)),
                "another write, {own:?}"
            );
        }
    }

    /// A `Merge` that somebody else asks for says nothing about the replicas of R, and this node was
    /// given no wait for a merge, so a leader proposes neither that nor what an operator asks. The
    /// asker is told at receipt that the command did not take effect: with the range as the replica
    /// has it, or with the reason. Without the refusal the leader would append the entry, and a range
    /// in that attempt would take R in whatever R's replicas lack.
    // D-240
    // D-261
    // D-267: the node's own coordinator is no stranger.
    #[test]
    fn a_leader_refuses_at_receipt_a_merge_that_its_coordinator_did_not_ask_for() {
        let (_sim, host, core, own) = led_host();
        let merge = Command::Merge {
            right: own.encode(),
            begun: 4,
            right_index: 5,
        };
        let as_it_stands = Reply::RangeMismatch {
            descriptors: vec![own.encode()],
        };
        let no_wait = Reply::Outcome(Outcome::Refused(SplitRefusal::NoMergeWait));
        let commands = [
            (merge, as_it_stands),
            (Command::RequestMerge { right: 3 }, no_wait),
        ];
        for (seq, (command, refused)) in (0..).zip(commands) {
            let what = format!("{command:?}");
            assert_eq!(
                asked_of(&host, &core, own.range, seq, command),
                (false, Some(refused)),
                "{what}"
            );
            let replica = host.replica(own.range).expect("the replica");
            let state = lock(&replica);
            assert!(state.in_flight.is_none(), "{what} is in flight");
            assert!(state.reads.is_empty(), "{what} is a read that waits");
        }
    }

    /// What an errand of the `meta` task can hear or do, one letter of the sequences that the
    /// three tests below run through [`Target`].
    // D-209
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Event {
        Named(u64),
        NamedNobody,
        Mismatch,
        Outcome,
        Tick,
    }

    impl Event {
        fn on(self, target: &mut Target, voters: &[ServerId]) {
            match self {
                Event::Named(leader) => target.hear(&Reply::NotLeader {
                    leader: Some(ServerId(leader)),
                }),
                Event::NamedNobody => target.hear(&Reply::NotLeader { leader: None }),
                Event::Mismatch => target.hear(&Reply::RangeMismatch {
                    descriptors: Vec::new(),
                }),
                Event::Outcome => target.hear(&Reply::Outcome(Outcome::Done)),
                Event::Tick => target.tick(voters, Instant::from_nanos(0)),
            }
        }
    }

    /// Every sequence of `length` letters of `alphabet`, one at a time.
    fn sequences<T: Clone>(alphabet: &[T], length: u32) -> impl Iterator<Item = Vec<T>> {
        let letters = alphabet.len();
        (0..letters.pow(length)).map(move |number| {
            (0..length)
                .map(|place| alphabet[number / letters.pow(place) % letters].clone())
                .collect()
        })
    }

    /// What an errand can hear in one period: every sequence of at most `most` of `answers`.
    fn periods(answers: &[Event], most: u32) -> Vec<Vec<Event>> {
        (0..=most)
            .flat_map(|count| sequences(answers, count))
            .collect()
    }

    /// With both of D-209's variants on, a target is the server the task before D-209 asked: its
    /// hint and its turn as they were written there, over every sequence of six events. That
    /// is what lets a pin found before D-209 run as it was found. Neither variant alone does
    /// that, and the correct node does not either: each leaves the old task's path in some
    /// sequence of three events.
    // D-209
    #[test]
    fn with_both_of_d209s_variants_a_target_is_the_one_the_task_before_it_asked() {
        let voters = [ServerId(1), ServerId(2), ServerId(3)];
        let alphabet = [
            Event::Named(1),
            Event::Named(2),
            Event::Named(3),
            Event::NamedNobody,
            Event::Mismatch,
            Event::Outcome,
            Event::Tick,
        ];
        // The task before D-209: `hint` and `turn`, and what each event did to them.
        let before = |events: &[Event]| -> Vec<ServerId> {
            let (mut hint, mut turn) = (None, 0usize);
            events
                .iter()
                .map(|event| {
                    match event {
                        Event::Named(leader) => hint = Some(ServerId(*leader)),
                        Event::NamedNobody | Event::Mismatch => {
                            hint = None;
                            turn += 1;
                        }
                        Event::Outcome => {}
                        Event::Tick => {
                            if hint.is_none() {
                                turn += 1;
                            }
                        }
                    }
                    hint.unwrap_or(voters[turn % voters.len()])
                })
                .collect()
        };
        let asked = |variants: &[RangeVariant], events: &[Event]| -> Vec<ServerId> {
            let mut target = Target::new(RangeVariants::of(variants));
            target.begin(&voters, Instant::from_nanos(0));
            events
                .iter()
                .map(|event| {
                    event.on(&mut target, &voters);
                    target.server(&voters).expect("there are voters")
                })
                .collect()
        };
        let both = [
            RangeVariant::MetaHintOutlivesItsLeader,
            RangeVariant::RefillTurnMovesTwice,
        ];
        for events in sequences(&alphabet, 6) {
            assert_eq!(asked(&both, &events), before(&events), "{events:?}");
        }
        for variants in [&both[..1], &both[1..], &[]] {
            assert!(
                sequences(&alphabet, 3).any(|events| asked(variants, &events) != before(&events)),
                "{variants:?} asks as the task before D-209 did"
            );
        }
    }

    /// The rule of a tick, over every sequence of three periods with at most two answers in each,
    /// for an errand that begins with a name and for one that begins without. If the last answer
    /// of the period says who leads, the tick asks the server named last, and the same server
    /// again if none was named. If it names nobody, or none came, the tick asks the next voter in
    /// turn. It passes over the server that the tick before asked and over no other: a server
    /// named since then was not asked by that tick.
    ///
    /// A request is handed over after every answer. It goes to the server named last, although a
    /// later answer names nobody, and it changes nothing for the tick.
    // D-209
    #[test]
    fn a_tick_goes_by_the_last_answer_and_passes_over_only_the_server_the_last_tick_asked() {
        let voters = [ServerId(1), ServerId(2), ServerId(3)];
        let request = |target: &mut Target| {
            target.begin(&voters, Instant::from_nanos(0));
            target.server(&voters).expect("there are voters")
        };
        let periods = periods(
            &[
                Event::NamedNobody,
                Event::Mismatch,
                Event::Outcome,
                Event::Named(1),
                Event::Named(2),
                Event::Named(3),
            ],
            2,
        );
        for first in [None, Some(1), Some(2), Some(3)] {
            for heard in sequences(&periods, 3) {
                let mut target = Target::new(RangeVariants::correct());
                if let Some(leader) = first {
                    Event::Named(leader).on(&mut target, &voters);
                }
                let (mut asked, mut turn) = (ServerId(first.unwrap_or(1)), 0);
                assert_eq!(request(&mut target), asked);
                for period in &heard {
                    let mut named = asked;
                    for answer in period {
                        answer.on(&mut target, &voters);
                        if let Event::Named(leader) = answer {
                            named = ServerId(*leader);
                        }
                        assert_eq!(request(&mut target), named, "{first:?}, {heard:?}");
                    }
                    Event::Tick.on(&mut target, &voters);
                    asked = match period.last() {
                        Some(Event::Named(_) | Event::Outcome) => named,
                        _ => {
                            turn += 1;
                            if voters[turn % voters.len()] == asked {
                                turn += 1;
                            }
                            voters[turn % voters.len()]
                        }
                    };
                    assert_eq!(request(&mut target), asked, "{first:?}, {heard:?}");
                }
            }
        }
    }

    /// Two properties of a target, over every sequence of seven periods with at most one answer
    /// in each and of four periods with at most two. A server that a tick asked is not asked by
    /// the next one if no answer came in between, by name or by turn. And every voter has been
    /// asked once three ticks have moved the target: a name changes no turn, so names that keep
    /// pointing at a dead server do not hide the one that leads.
    ///
    /// Two answers can end a period in every way that more can. A tick goes by the server named
    /// last and by what the last answer said, and by nothing else that was heard.
    // D-209
    #[test]
    fn a_silent_server_is_not_asked_twice_running_and_names_hide_no_voter() {
        let voters = [ServerId(1), ServerId(2), ServerId(3)];
        let answers = [
            Event::NamedNobody,
            Event::Named(1),
            Event::Named(2),
            Event::Named(3),
        ];
        for (most, length) in [(1, 7), (2, 4)] {
            for heard in sequences(&periods(&answers, most), length) {
                let mut target = Target::new(RangeVariants::correct());
                target.begin(&voters, Instant::from_nanos(0));
                let mut asked = vec![target.server(&voters).expect("there are voters")];
                for period in &heard {
                    for answer in period {
                        answer.on(&mut target, &voters);
                    }
                    Event::Tick.on(&mut target, &voters);
                    asked.push(target.server(&voters).expect("there are voters"));
                }
                for (first, period) in heard.iter().enumerate() {
                    assert!(
                        !period.is_empty() || asked[first + 1] != asked[first],
                        "{heard:?} asked {asked:?}: the server of period {first} said nothing"
                    );
                    let third = heard[first..]
                        .iter()
                        .enumerate()
                        .filter(|(_, period)| {
                            matches!(period.last(), None | Some(Event::NamedNobody))
                        })
                        .nth(voters.len() - 1);
                    if let Some((third, _)) = third {
                        let window = &asked[first..=first + third + 1];
                        assert!(
                            voters.iter().all(|voter| window.contains(voter)),
                            "{heard:?} asked {asked:?}: from period {first} a voter is not asked"
                        );
                    }
                }
            }
        }
    }

    /// What a test of the `meta` task alone does to it ([`meta_task`]).
    // D-209
    enum Does {
        /// The host hands the task a job.
        Job(MetaJob),
        /// The host asks for a refill if it has none outstanding
        /// ([`ServerHost::refill_if_needed`]).
        Refill,
        /// The answer of a range to the task's request of that number reaches the node.
        Answer(RangeId, u64, Reply),
        /// The node's own replica of range 0 applies a grant to the node.
        Grant(LeaseRecord),
    }

    /// A request that reached a voter: at which millisecond, which server, and the request's
    /// number.
    type Asked = (u64, u64, u64);

    /// What a server says to a request, by its number and the millisecond at which the request
    /// reaches it: how many milliseconds later the answer is at the node, and the answer.
    type Says = Arc<dyn Fn(u64, u64) -> Option<(u64, Reply)> + Send + Sync>;

    /// Node 4's `meta` task alone, for `through` milliseconds. Servers 1 to 3 are the voters of
    /// both system ranges. Each is a socket that notes what reaches it and answers nothing: the
    /// answers are the test's, in `script`, each at its millisecond. The resend period is
    /// 100 ms and a message takes 1. The run's nonce is 1, so the first job's request is
    /// number 2. The node holds a replica of range 0. Returns every request but the lookups of
    /// a peer in the order they arrived, and the node's block of ids.
    // D-209
    fn meta_task(
        variants: &[RangeVariant],
        through: u64,
        script: Vec<(u64, Does)>,
    ) -> (Vec<Asked>, Arc<Mutex<IdBlocks>>) {
        meta_task_among(variants, through, script, Arc::new(|_, _| None))
    }

    /// [`meta_task`] with servers that answer as `says` has it.
    // D-209
    fn meta_task_among(
        variants: &[RangeVariant],
        through: u64,
        script: Vec<(u64, Does)>,
        says: Says,
    ) -> (Vec<Asked>, Arc<Mutex<IdBlocks>>) {
        use ananke_env::sim::{Sim, SimConfig};

        const NODE: ServerId = ServerId(4);
        const RESEND: Duration = Duration::from_millis(100);
        let address = |server: u16| SocketAddr::from(([10, 0, 0, 1], 7000 + server));
        let variants = RangeVariants::of(variants);
        let mut sim = Sim::new(SimConfig::new(7));
        let node = sim.add_node();
        let env = sim.env(node);
        let asked: Arc<Mutex<Vec<Asked>>> = Arc::default();
        let ids = Arc::new(Mutex::new(IdBlocks::new(1)));
        env.clone().spawn("test", {
            let (env, asked, ids) = (env.clone(), asked.clone(), ids.clone());
            async move {
                let (root, _) = RaftStore::open_dir(
                    env.clone(),
                    EngineConfig::new(PathBuf::from("/n4")),
                    KeyPrefix::group(ROOT_RANGE.get()),
                )
                .await
                .expect("the store opens");
                let root = Arc::new(root);
                let (jobs, answers) = (Queue::new(), Queue::new());
                let start = env.clock().now();
                for server in 1..=3 {
                    let socket = env.net().bind(address(server)).await.expect("a bind");
                    let (host, asked) = (env.clone(), asked.clone());
                    let (says, answers) = (says.clone(), answers.clone());
                    env.clone().spawn("voter", async move {
                        while let Ok((_, bytes)) = socket.recv().await {
                            let RangedRequest { range, request, .. } =
                                RangedRequest::decode(bytes).expect("a request");
                            if ![meta_client(NODE), joining_client(NODE)].contains(&request.client)
                            {
                                continue;
                            }
                            let at = host.clock().now() - start;
                            let at = u64::try_from(at.as_millis()).expect("a short run");
                            lock(&asked).push((at, u64::from(server), request.seq));
                            let Some((after, reply)) = says(u64::from(server), at) else {
                                continue;
                            };
                            let (env, answers) = (host.clone(), answers.clone());
                            host.spawn("answer", async move {
                                env.clock().sleep(Duration::from_millis(after)).await;
                                answers.push(RangedResponse {
                                    range,
                                    response: Response {
                                        client: request.client,
                                        seq: request.seq,
                                        reply,
                                    },
                                });
                            });
                        }
                    });
                }
                let sock = env.net().bind(address(4)).await.expect("a bind");
                let (peer_lookup, root_answers) = PeerLookup::new(jobs.clone(), RESEND);
                let addrs = (1..=3)
                    .map(|server| (ServerId(u64::from(server)), address(server)))
                    .collect();
                env.clone().spawn(
                    "meta",
                    meta_sender(
                        env.clone(),
                        NODE,
                        Arc::new(Named::plain(env.clone(), sock)),
                        addrs,
                        (1..=3).map(ServerId).collect(),
                        jobs.clone(),
                        answers.clone(),
                        RESEND,
                        FIRST_GENERATION,
                        ids.clone(),
                        Some(root.clone()),
                        FIRST_GENERATION,
                        variants,
                        peer_lookup,
                        root_answers,
                        Queue::new(),
                    ),
                );
                let mut applied = 0;
                for (at, does) in script {
                    env.clock()
                        .sleep_until(start + Duration::from_millis(at))
                        .await;
                    match does {
                        Does::Job(job) => jobs.push(job),
                        Does::Refill => {
                            if lock(&ids).ask() {
                                jobs.push(MetaJob::Refill { run: 1 });
                            }
                        }
                        Does::Answer(range, seq, reply) => answers.push(RangedResponse {
                            range,
                            response: Response {
                                client: meta_client(NODE),
                                seq,
                                reply,
                            },
                        }),
                        Does::Grant(record) => {
                            applied += 1;
                            let mut batch = WriteBatch::new();
                            batch.put(system::lease_key(NODE), record.encode());
                            root.apply(applied, batch).await.expect("the grant applies");
                        }
                    }
                }
            }
        });
        sim.run_for(Duration::from_millis(through));
        let asked = lock(&asked).clone();
        (asked, ids)
    }

    /// The node hands its task a descriptor of `range`.
    fn update(range: u64) -> Does {
        Does::Job(MetaJob::Send {
            range: RangeId(range),
            descriptor: RangeDescriptor {
                range: RangeId(range),
                start: user_key(b"k0"),
                end: user_key(b"kz"),
                generation: FIRST_GENERATION,
                voters: vec![ServerId(4)],
                state: RangeState::Live,
                since: 0,
            },
        })
    }

    /// The answer to a request asked of `range`: it does not lead, and names `leader`.
    fn not_leader(range: RangeId, seq: u64, leader: Option<u64>) -> Does {
        Does::Answer(
            range,
            seq,
            Reply::NotLeader {
                leader: leader.map(ServerId),
            },
        )
    }

    /// A descriptor that is too long for a packet is never sent, and the task goes on with its
    /// other errands: one that fits is sent in each round, and a refill is asked for. With
    /// `MetaEndsAtAFailedSend` the task has ended at the first, and the node asks for nothing.
    // D-294
    #[test]
    fn a_send_that_fails_does_not_end_the_meta_task() {
        let asked = |variants: &[RangeVariant]| {
            let Does::Job(MetaJob::Send { range, descriptor }) = update(4) else {
                unreachable!("an update is a job of that kind")
            };
            let end = Bytes::from(vec![b'z'; ananke_env::MAX_FRAME_LEN]);
            let descriptor = RangeDescriptor { end, ..descriptor };
            let long = Does::Job(MetaJob::Send { range, descriptor });
            let script = vec![(0, long), (10, update(5)), (20, Does::Refill)];
            let (asked, _) = meta_task(variants, 350, script);
            asked.into_iter().map(|(_, _, seq)| seq).collect::<Vec<_>>()
        };
        // The numbers follow the run's own, which is 1.
        let right = asked(&[]);
        for (seq, least) in [(2, 0), (3, 3), (4, 3)] {
            let times = right.iter().filter(|asked| **asked == seq).count();
            assert!(times >= least && (times > 0) == (least > 0), "{right:?}");
        }
        assert!(asked(&[RangeVariant::MetaEndsAtAFailedSend]).is_empty());
    }

    /// A question about a joining server goes out again under its own number while range 0 is
    /// silent, so it stays one entry of the task's ([`Joining`]). The question of another change
    /// about the same server has a number of its own, and the word that there is no record,
    /// given to the one, is none for the other.
    // D-223: a configuration carries its voters' addresses.
    #[test]
    fn a_question_about_a_joining_server_goes_out_again_under_its_number() {
        let [first, second]: [Arc<AtomicBool>; 2] = Default::default();
        let ask = |asker: &Arc<AtomicBool>| {
            Does::Job(MetaJob::LookupJoining {
                node: ServerId(9),
                no_record: asker.clone(),
            })
        };
        let script = vec![
            (0, ask(&first)),
            (100, ask(&first)),
            (200, ask(&second)),
            (300, ask(&first)),
        ];
        let says: Says = Arc::new(|server, at| {
            (server == 1 && at > 300).then(|| (1, Reply::Outcome(Outcome::Value(None))))
        });
        let (asked, _) = meta_task_among(&[], 320, script, says);
        let of_server_1: Vec<Asked> = asked.into_iter().filter(|asked| asked.1 == 1).collect();
        assert_eq!(
            of_server_1,
            [(1, 1, 2), (101, 1, 2), (201, 1, 3), (301, 1, 2)]
        );
        assert!(first.load(Ordering::Relaxed), "the first has its answer");
        assert!(!second.load(Ordering::Relaxed), "the second waits on");
    }

    const OUTLIVES: RangeVariant = RangeVariant::MetaHintOutlivesItsLeader;
    const TWICE: RangeVariant = RangeVariant::RefillTurnMovesTwice;

    /// A server that says nothing for one period is left at its end (issue #355). Server 1 names
    /// 2, the refill goes there at the tick, and 2 says nothing. The next tick drops the name
    /// and asks 3: not 2 again, although the turn after server 1 is 2's. All that time the task
    /// looks a peer up every half period, and no lookup puts a tick off.
    ///
    /// `MetaHintOutlivesItsLeader` asks 2 for ever. With both variants on, the task as it was
    /// before D-209, each lookup begins the period again, so there is no tick at all and
    /// nothing is sent a second time while the lookups last.
    ///
    /// Nor does a request of the same errand put its tick off. Otherwise updates that come faster
    /// than one in a period would all go to a silent server for ever.
    ///
    /// A name with no address in the node's configuration is a server that says nothing: the
    /// tick that follows it sends nothing, and the next one drops it. The variant sends nothing
    /// ever again.
    // D-209
    #[test]
    fn a_server_that_answers_nothing_is_left_after_one_period_however_busy_the_task_is() {
        let silent = |variants: &[RangeVariant]| {
            let mut script = vec![(0, Does::Refill), (10, not_leader(ROOT_RANGE, 2, Some(2)))];
            script.extend((0..6).map(|n| {
                let lookup = Does::Job(MetaJob::LookupNode(ServerId(9)));
                (25 + 50 * n, lookup)
            }));
            meta_task(variants, 320, script).0
        };
        let left = [(1, 1, 2), (101, 2, 2), (201, 3, 2), (301, 1, 2)];
        assert_eq!(silent(&[]), left);
        assert_eq!(silent(&[TWICE]), left);
        let kept = [(1, 1, 2), (101, 2, 2), (201, 2, 2), (301, 2, 2)];
        assert_eq!(silent(&[OUTLIVES]), kept);
        assert_eq!(silent(&[OUTLIVES, TWICE]), [(1, 1, 2)]);

        let no_address = |variants: &[RangeVariant]| {
            let script = vec![(0, Does::Refill), (10, not_leader(ROOT_RANGE, 2, Some(9)))];
            meta_task(variants, 320, script).0
        };
        assert_eq!(no_address(&[]), [(1, 1, 2), (201, 2, 2), (301, 3, 2)]);
        assert_eq!(no_address(&[OUTLIVES]), [(1, 1, 2)]);

        // Four updates, none of them a period after the one before: each goes out at once, and the
        // ticks come where the first one put them.
        let script = vec![
            (0, update(5)),
            (60, update(6)),
            (130, update(7)),
            (190, update(8)),
        ];
        assert_eq!(
            meta_task(&[], 220, script).0,
            [
                (1, 1, 2),
                (61, 1, 3),
                (101, 2, 2),
                (101, 2, 3),
                (131, 2, 4),
                (191, 2, 5),
                (201, 3, 2),
                (201, 3, 3),
                (201, 3, 4),
                (201, 3, 5),
            ]
        );
    }

    /// An answer that names nobody moves the target once, at the tick (issue #260). It moves
    /// nothing before: an update handed over between the answer and the tick still goes to the
    /// server the errand has. `RefillTurnMovesTwice` moves the turn at the answer and again at
    /// the tick, and passes a server over each time, in both errands.
    // D-209
    #[test]
    fn an_answer_that_names_nobody_moves_the_target_once_and_at_the_tick() {
        let refused = |variants: &[RangeVariant]| {
            let script = vec![
                (0, Does::Refill),
                (10, not_leader(ROOT_RANGE, 2, None)),
                (110, not_leader(ROOT_RANGE, 2, None)),
            ];
            meta_task(variants, 220, script).0
        };
        assert_eq!(refused(&[]), [(1, 1, 2), (101, 2, 2), (201, 3, 2)]);
        assert_eq!(refused(&[OUTLIVES]), refused(&[]));
        assert_eq!(refused(&[TWICE]), [(1, 1, 2), (101, 3, 2), (201, 2, 2)]);

        let updates = |variants: &[RangeVariant]| {
            let script = vec![
                (0, update(5)),
                (10, not_leader(META_RANGE, 2, None)),
                (20, update(6)),
            ];
            meta_task(variants, 120, script).0
        };
        assert_eq!(
            updates(&[]),
            [(1, 1, 2), (21, 1, 3), (101, 2, 2), (101, 2, 3)]
        );
        assert_eq!(
            updates(&[TWICE]),
            [(1, 1, 2), (21, 2, 3), (101, 3, 2), (101, 3, 3)]
        );
    }

    /// A name is the target until a tick, although a later answer names nobody. And the tick
    /// passes over the server that the tick before asked, and over no other. Server 1 is asked
    /// first and is slow to answer. The tick asks 2, which names 3, and then server 1's answer
    /// comes and names nobody. An update handed over now goes to 3. The next tick drops the
    /// name, and the turn comes to 3 itself. The first update has not gone to 3 yet, so the tick
    /// sends both there.
    // D-209
    #[test]
    fn a_server_that_an_answer_named_since_the_last_tick_is_not_passed_over() {
        let script = vec![
            (0, update(5)),
            (110, not_leader(META_RANGE, 2, Some(3))),
            (130, not_leader(META_RANGE, 2, None)),
            (140, update(6)),
        ];
        assert_eq!(
            meta_task(&[], 220, script).0,
            [
                (1, 1, 2),
                (101, 2, 2),
                (141, 3, 3),
                (201, 3, 2),
                (201, 3, 3)
            ]
        );
    }

    /// Several updates are one errand. They go out together at its tick, one answer to one of
    /// them is an answer, and a later one begins no period of its own. A name is followed by the
    /// next request, the tick's or an update handed over before it. An outcome says that its
    /// server led when it took the update, so the updates it left unanswered go there again,
    /// once. And a server that acknowledged is still the target when the next update comes,
    /// however long after: with nothing outstanding there is no tick.
    // D-209
    #[test]
    fn updates_share_one_target_and_one_tick() {
        let named = meta_task(
            &[],
            120,
            vec![
                (0, update(5)),
                (10, not_leader(META_RANGE, 2, Some(3))),
                (20, update(6)),
            ],
        );
        assert_eq!(named.0, [(1, 1, 2), (21, 3, 3), (101, 3, 2), (101, 3, 3)]);

        let one_done = |variants: &[RangeVariant]| {
            let script = vec![
                (0, update(5)),
                (50, update(6)),
                (
                    110,
                    Does::Answer(META_RANGE, 2, Reply::Outcome(Outcome::Done)),
                ),
            ];
            meta_task(variants, 320, script).0
        };
        assert_eq!(
            one_done(&[]),
            [
                (1, 1, 2),
                (51, 1, 3),
                (101, 2, 2),
                (101, 2, 3),
                (201, 2, 3),
                (301, 3, 3)
            ]
        );

        let later = meta_task(
            &[],
            420,
            vec![
                (0, update(5)),
                (
                    110,
                    Does::Answer(META_RANGE, 2, Reply::Outcome(Outcome::Done)),
                ),
                (350, update(6)),
            ],
        );
        assert_eq!(later.0, [(1, 1, 2), (101, 2, 2), (351, 2, 3)]);
    }

    /// Both errands are outstanding together, and each keeps a tick of its own. The refill's
    /// come a period after the refill and the update's a period after the update, so the task
    /// wakes at the earlier of the two and moves the target of that errand alone.
    ///
    /// With both variants on, the task as it was before D-209, the update begins the period of
    /// both again, and the two tick together.
    // D-209
    #[test]
    fn two_errands_outstanding_together_tick_apart() {
        let both = |variants: &[RangeVariant]| {
            let script = vec![(0, Does::Refill), (40, update(5))];
            meta_task(variants, 320, script).0
        };
        assert_eq!(
            both(&[]),
            [
                (1, 1, 2),
                (41, 1, 3),
                (101, 2, 2),
                (141, 2, 3),
                (201, 3, 2),
                (241, 3, 3),
                (301, 1, 2)
            ]
        );
        assert_eq!(
            both(&[OUTLIVES, TWICE]),
            [
                (1, 1, 2),
                (41, 1, 3),
                (141, 2, 2),
                (141, 2, 3),
                (241, 3, 2),
                (241, 3, 3)
            ]
        );
    }

    /// The two errands do not move each other's target, and an errand with nothing outstanding
    /// has no tick. The refill asks 1, 2 and 3 before 3 grants it. An update handed over then
    /// goes to server 1, the first of its own turns. A second answer to the refill, late, names
    /// 3: the update's next tick goes to 2, since nobody answered the update.
    ///
    /// With both variants on, the task as it was before D-209, the refill's ticks moved the
    /// update's turn with nothing of the update's outstanding, and the late answer counts as one
    /// to the update, since the refill it answers is done.
    // D-209
    #[test]
    fn an_answer_moves_the_target_of_its_own_errand_alone() {
        let mixed = |variants: &[RangeVariant]| {
            let grant = LeaseRecord {
                run: 1,
                first: 3,
                last: 10,
            };
            let script = vec![
                (0, Does::Refill),
                (
                    210,
                    Does::Answer(
                        ROOT_RANGE,
                        2,
                        Reply::Outcome(Outcome::Value(Some(grant.encode()))),
                    ),
                ),
                (220, update(5)),
                (230, not_leader(ROOT_RANGE, 2, Some(3))),
            ];
            let (asked, ids) = meta_task(variants, 340, script);
            assert_eq!(lock(&ids).left(), 8, "the grant is adopted");
            asked
        };
        let refills = [(1, 1, 2), (101, 2, 2), (201, 3, 2)];
        assert_eq!(mixed(&[])[..3], refills);
        assert_eq!(mixed(&[])[3..], [(221, 1, 3), (321, 2, 3)]);
        assert_eq!(mixed(&[OUTLIVES, TWICE])[..3], refills);
        assert_eq!(
            mixed(&[OUTLIVES, TWICE])[3..],
            [(221, 3, 3), (331, 3, 3)],
            "the update follows the refill's turns and the refill's answer"
        );
    }

    /// The other way round: an answer to an update leaves the refill's target alone. Server 2 says
    /// that server 3 leads range 1. The next update of the errand goes to server 3, and the refill
    /// goes on in its own order.
    ///
    /// Counted for the refill too, the answer would take range 1's leader for range 0's.
    // D-209
    #[test]
    fn an_answer_to_an_update_leaves_the_refills_target_alone() {
        let script = vec![
            (0, Does::Refill),
            (10, update(5)),
            (20, not_leader(META_RANGE, 3, Some(3))),
        ];
        assert_eq!(
            meta_task(&[], 220, script).0,
            [
                (1, 1, 2),
                (11, 1, 3),
                (101, 2, 2),
                (111, 3, 3),
                (201, 3, 2),
                (211, 2, 3)
            ]
        );
    }

    /// The network makes a second copy of an acknowledgement, and it comes while the next update
    /// is outstanding. It says that server 1 leads still, so the first tick after it stays there.
    // D-209
    #[test]
    fn a_late_answer_to_an_update_is_heard_for_the_next_one() {
        let done = || Does::Answer(META_RANGE, 2, Reply::Outcome(Outcome::Done));
        let script = vec![(0, update(5)), (10, done()), (20, update(6)), (30, done())];
        assert_eq!(
            meta_task(&[], 240, script).0,
            [(1, 1, 2), (21, 1, 3), (121, 1, 3), (221, 2, 3)]
        );
    }

    /// An outcome ends the request that it answers and no other. The network makes a second copy
    /// of the first refill's grant, and it comes while the second refill is outstanding. The
    /// second refill is still asked for. The copy counts as an answer that says who leads, so the
    /// first tick after it stays with server 1.
    ///
    /// Taken for the second refill's own, the copy would end it, and the node would ask no more:
    /// its block counts the second refill as outstanding until a new block comes
    /// ([`IdBlocks::ask`]).
    // D-209
    #[test]
    fn a_second_copy_of_the_last_grant_does_not_end_the_next_refill() {
        let grant = || {
            let block = LeaseRecord {
                run: 1,
                first: 3,
                last: 10,
            };
            Does::Answer(
                ROOT_RANGE,
                2,
                Reply::Outcome(Outcome::Value(Some(block.encode()))),
            )
        };
        let script = vec![
            (0, Does::Refill),
            (10, grant()),
            (20, Does::Refill),
            (30, grant()),
        ];
        assert_eq!(
            meta_task(&[], 320, script).0,
            [(1, 1, 2), (21, 1, 3), (121, 1, 3), (221, 2, 3)]
        );
    }

    /// What a voter that does not lead says to every request.
    // D-209
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Belief {
        Silent,
        NamesNobody,
        NamesTheLeader,
        NamesTheThird,
    }

    /// Three voters, one of which leads for good.
    // D-209
    #[derive(Clone, Debug)]
    struct Steady {
        leader: u64,
        /// The millisecond at which it takes office. Until then all three name nobody.
        from: u64,
        /// How many milliseconds each voter's answer takes.
        after: Vec<u64>,
        /// What the other two say, the one with the lower number first.
        others: Vec<Belief>,
    }

    impl Steady {
        /// What `server` says to a request that reaches it at `at`, where a leader's answer is
        /// `outcome`.
        fn says(&self, server: u64, at: u64, outcome: &Outcome) -> Option<(u64, Reply)> {
            let names = |leader: Option<u64>| Reply::NotLeader {
                leader: leader.map(ServerId),
            };
            let reply = if at < self.from {
                names(None)
            } else if server == self.leader {
                Reply::Outcome(outcome.clone())
            } else {
                let third = 6 - self.leader - server;
                match self.others[usize::from(server > third)] {
                    Belief::Silent => return None,
                    Belief::NamesNobody => names(None),
                    Belief::NamesTheLeader => names(Some(self.leader)),
                    Belief::NamesTheThird => names(Some(third)),
                }
            };
            let after = self.after[usize::try_from(server).expect("small") - 1];
            Some((after, reply))
        }
    }

    /// Once a server leads for good a request reaches it, whatever the other two say and however
    /// late each of the three answers. The states are every choice of these: the leader, and
    /// whether it leads from the start or from 210 ms on; for each voter, whether it answers
    /// after 20 ms or after a period and a half; and for each of the other two, one [`Belief`].
    /// Two servers that name each other are left out, since they cannot for long (D-209).
    ///
    /// Each state runs with a refill and with an update. With the update, one more is handed over
    /// in every period, between two ticks. So the errand never ends, and a server that is named
    /// and then not named again may have got the new update alone. The first must reach the
    /// leader all the same.
    ///
    /// The task before D-209, which both variants together keep, never gets there in some states.
    // D-209
    #[test]
    fn a_request_reaches_a_server_that_leads_for_good_whatever_the_others_say() {
        /// More than twelve periods after the later of the two times of taking office.
        const THROUGH: u64 = 1_500;
        let reaches = |variants: &[RangeVariant], refill: bool, state: &Steady| {
            let (outcome, script) = if refill {
                let block = LeaseRecord {
                    run: 1,
                    first: 3,
                    last: 10,
                };
                let grant = Outcome::Value(Some(block.encode()));
                (grant, vec![(0, Does::Refill)])
            } else {
                let more = (0..THROUGH / 100).map(|n| (100 * n + 30, update(6 + n)));
                let script = std::iter::once((0, update(5))).chain(more);
                (Outcome::Done, script.collect())
            };
            let voters = state.clone();
            let says: Says = Arc::new(move |server, at| voters.says(server, at, &outcome));
            let (asked, _) = meta_task_among(variants, THROUGH, script, says);
            // The first request is number 2.
            asked
                .iter()
                .any(|(at, to, seq)| *at >= state.from && (*to, *seq) == (state.leader, 2))
        };
        let beliefs = [
            Belief::Silent,
            Belief::NamesNobody,
            Belief::NamesTheLeader,
            Belief::NamesTheThird,
        ];
        let mut states = Vec::new();
        for leader in 1..=3 {
            for from in [0, 210] {
                for after in sequences(&[20, 150], 3) {
                    for others in sequences(&beliefs, 2) {
                        if others != [Belief::NamesTheThird; 2] {
                            states.push(Steady {
                                leader,
                                from,
                                after: after.clone(),
                                others,
                            });
                        }
                    }
                }
            }
        }
        for refill in [true, false] {
            for state in &states {
                assert!(reaches(&[], refill, state), "refill {refill}: {state:?}");
            }
            assert!(
                states
                    .iter()
                    .any(|state| !reaches(&[OUTLIVES, TWICE], refill, state)),
                "refill {refill}: the task before D-209 gets there in every state"
            );
        }
    }

    /// How often a leader is asked again when its answers are lost or late. That is what a link
    /// cut one way costs: the leader hears each copy, and proposes it again once the entry before
    /// it has applied (D-210).
    ///
    /// The other two voters name the leader. If each answers within a period, every second
    /// request goes to the leader. One of the two can be the asker's own server, which hears no
    /// leader through such a cut and names nobody. Then it is every third request if the voter
    /// that names the leader comes just before it in the turn, since the name and the leader's
    /// own turn fall on one tick, and every second one if not. With no such server, and the voter
    /// just before the leader answering later than a period, the leader has its own turn first
    /// and the name brings it one more: three requests in five. For one request no delay makes it
    /// more. Between two turns of the leader each of the other two has one, and gives one answer.
    ///
    /// Nothing needs to be lost. A leader whose answer takes two periods and a half is asked a
    /// second time before the answer is there.
    // D-209, D-210
    #[test]
    fn a_leader_whose_answers_are_lost_or_late_is_asked_three_periods_in_five_at_most() {
        const PERIODS: usize = 60;
        // How many of the requests go to the leader. `before` is the voter just before it in the
        // turn and `after` the one just after it: how many milliseconds later it names the
        // leader, or `None` for the asker's own server.
        let asked = |leader: u64, before: Option<u64>, after: Option<u64>| {
            let says: Says = Arc::new(move |server, _| {
                if server == leader {
                    return None;
                }
                let names = if server % 3 + 1 == leader {
                    before
                } else {
                    after
                };
                let leader = names.map(|_| ServerId(leader));
                Some((names.unwrap_or(20), Reply::NotLeader { leader }))
            });
            let through = u64::try_from(100 * PERIODS - 50).expect("small");
            let (asked, _) = meta_task_among(&[], through, vec![(0, Does::Refill)], says);
            assert_eq!(asked.len(), PERIODS, "one request a period");
            asked.iter().filter(|(_, to, _)| *to == leader).count()
        };
        for leader in 1..=3 {
            assert_eq!(asked(leader, Some(20), Some(20)), 30, "leader {leader}");
            assert_eq!(asked(leader, Some(20), None), 20, "leader {leader}");
            assert_eq!(asked(leader, None, Some(20)), 30, "leader {leader}");
            assert_eq!(asked(leader, Some(150), Some(20)), 36, "leader {leader}");
            let waits = [None, Some(20), Some(150), Some(250), Some(350), Some(450)];
            for both in sequences(&waits, 2) {
                let most = asked(leader, both[0], both[1]);
                assert!(most <= 36, "leader {leader}, {both:?}: {most} of {PERIODS}");
            }
        }

        let slow: Says = Arc::new(|server, _| {
            Some(if server == 1 {
                (250, Reply::Outcome(Outcome::Done))
            } else {
                let leader = Some(ServerId(1));
                (20, Reply::NotLeader { leader })
            })
        });
        let (asked, _) = meta_task_among(&[], 1_000, vec![(0, update(5))], slow);
        assert_eq!(asked, [(1, 1, 2), (101, 2, 2), (201, 1, 2)]);
    }

    /// A node with a replica of range 0 reads its lease record back at a tick, and a record that
    /// it has adopted already does not end the refill it waits for. The first refill is answered
    /// and its grant is in the record. The second is not answered within a period: the tick
    /// finds the first grant and sends the refill again, to the next voter. The second grant,
    /// applied here and its answer lost, ends the refill at the tick after, and the node can ask
    /// for a third.
    ///
    /// With both variants on, the task as it was before D-209, the first grant read back ends
    /// the second refill, but the node's block still counts one as outstanding
    /// ([`IdBlocks::ask`]). So nothing is asked for again, the second grant is never adopted, and
    /// once its block is spent the node has no id for the rest of the run.
    // D-209
    #[test]
    fn a_grant_read_back_a_second_time_does_not_end_the_refill_that_followed_it() {
        let read_back = |variants: &[RangeVariant]| {
            let grant = |first| LeaseRecord {
                run: 1,
                first,
                last: first + 7,
            };
            let script = vec![
                (0, Does::Refill),
                (5, Does::Grant(grant(3))),
                (
                    10,
                    Does::Answer(
                        ROOT_RANGE,
                        2,
                        Reply::Outcome(Outcome::Value(Some(grant(3).encode()))),
                    ),
                ),
                (20, Does::Refill),
                (150, Does::Grant(grant(11))),
                (250, Does::Refill),
            ];
            let (asked, ids) = meta_task(variants, 320, script);
            let next = lock(&ids).take();
            (asked, next)
        };
        assert_eq!(
            read_back(&[]),
            (
                vec![(1, 1, 2), (21, 1, 3), (121, 2, 3), (251, 2, 4)],
                Some(11)
            ),
            "the second refill is asked again until its own grant is read back"
        );
        assert_eq!(
            read_back(&[OUTLIVES, TWICE]),
            (vec![(1, 1, 2), (21, 1, 3)], Some(3)),
            "the first grant ends the second refill, and no other follows"
        );
    }
}

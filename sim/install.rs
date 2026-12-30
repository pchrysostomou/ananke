//! The node's snapshot wiring under a directed scenario: **a stream flows and an
//! install completes**, per range and per follower (SHARD.md §12, Stage B's "installs
//! on the node"; §11, storage 5).
//!
//! Nothing in the tree reached this path before. `sim/tests/node.rs` and
//! `sim/tests/ranges.rs` hold `snapshot_threshold` far above what their clients write,
//! on purpose, and assert the *absence* of a snapshot action with its reason: until
//! the wiring existed, a run that reached the path would have dropped a core's take on
//! the floor in silence (D-082). This scenario is the opposite of those: it is built to
//! reach the path on every seed, and it fails if it does not.
//!
//! **The shape.** Five nodes and four ranges. The three bootstrap nodes start; **two
//! nodes that join start late**, after the running three have written past
//! `snapshot_threshold` and their leaders have compacted, and an operator asks every
//! range for the five as voters. A node that joins holds nothing (SHARD.md §2): the
//! leader adding it as a learner makes it a placeholder of the range, and the
//! placeholder's refused server's answer puts it behind the compacted prefix, so each
//! range's leader must stream to *both at once* — four ranges times two followers,
//! eight streams, which is what makes "per range and per follower" a claim this
//! scenario can check rather than a phrase. Until D-109 the five were all
//! bootstrap nodes and the late two bootstrapped their own replicas when they started;
//! there are exactly three bootstrap nodes now (§2; Q7, Q32), and the late two get
//! every replica through an install into a placeholder.
//!
//! Two nodes rather than one is deliberate: with a single follower behind the prefix,
//! a leader that fed its followers one at a time would be indistinguishable from one
//! that fed them all at once, and `NodeVariant::CapStreamsSent` — D-043's rule, and one
//! of the seven D-075 says a single-stream world cannot catch — would have no situation
//! here at all.
//!
//! **What it asserts.**
//!
//! - every one of the eight (range, follower) streams was opened, and the leader that
//!   opened them had more than one running at once;
//! - every one of the eight installs completed, on the right node and under the right
//!   range;
//! - each late node's four replicas were *created by their installs*
//!   (`RangeCreated { cause: snapshot }`, §8), which is the event that says the install
//!   gave the range state on a node that held none;
//! - **what landed is what was taken**: each installed (server, range) is read back
//!   out of the engine and compared with the take that fed it, paired by the
//!   snapshot's identity — the user keys and their digest, the applied index, and the
//!   log keys the repair is supposed to account for. Counting events says a stream
//!   flowed; it says nothing about what is in the store, and a take that dropped the
//!   range's user keys emits every event a correct one does.
//!
//! What it deliberately does **not** assert: that the four ranges' installs
//! interleaved. That claim is SHARD.md §11 storage 5's, and it rests on
//! `InstallHoldsEveryRange`'s deterministic check in `ananke_shard::node`, where the
//! hold's scope is asserted directly — not on anything measurable here.
//! `streams_at_once` counts streams on the *sender*, which is a different thing, and
//! an earlier draft of this file described an assertion it had not written.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Sim, SimConfig, TraceRecord};
use ananke_env::{
    Clock, Either, Environment, Network, NodeId, RangeCause, RecoveredAs, Rng, Socket, StartOver,
    TraceEvent, race,
};
use ananke_raft::ServerId;
use ananke_raft::apply::Command;
use ananke_raft::client::{Reply, Request};
use ananke_raft::core::{RaftConfig, Variants};
use ananke_shard::client::{RangedRequest, RangedResponse};
use ananke_shard::descriptor::FIRST_GENERATION;
use ananke_shard::invariants::{Installed, installs_compared};
use ananke_shard::range::RangeId;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::{READS_OUTSTANDING, ServerConfig};
use ananke_shard::variant::NodeVariants;
use ananke_storage::EngineConfig;
use bytes::Bytes;

use crate::raft::{TICK, client_addr, server_addr};
use crate::ranges::{DIR, FIRST_RANGE, RANGES, SNAPSHOT_CAP, range_of_key};

/// The nodes in the cluster, and every range's voters once the operator's change lands.
pub const NODES: u64 = 5;
/// The three that start at once, the bootstrap nodes (SHARD.md §2; D-109): the
/// cluster's voters until the two that join are added.
pub const NODES_AT_ONCE: u64 = 3;
/// How many keys the writer cycles through.
const KEYS: u64 = 8;

/// The log length one range must pass before its leader takes a snapshot and compacts.
///
/// Low on purpose, and the opposite of the node sweep's `1 << 30`: this scenario is
/// *about* the snapshot path, and a threshold a run cannot reach would make every
/// assertion below an assertion against a silence.
pub const SNAPSHOT_THRESHOLD: u64 = 12;

/// How long the first three nodes run alone: long enough to elect on every range,
/// write past the threshold on every range, and compact.
const BEFORE: Duration = Duration::from_secs(6);
/// How long the five run together: long enough for eight streams and eight installs.
const AFTER: Duration = Duration::from_secs(14);

/// Which replica's claim one state report belongs to: a take writes one and the install
/// it feeds lands one, and they are paired by this.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct StateKey {
    /// The server that reported it.
    pub server: u64,
    /// The range.
    pub range: u64,
    /// The snapshot's last index.
    pub last_index: u64,
    /// That entry's term.
    pub last_term: u64,
}

/// What this scenario asks of a replica when it made that claim. What user keys it held is
/// check 24's to compare (D-216).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Held {
    /// The applied index.
    pub applied: u64,
    /// The Raft log keys it holds.
    pub log_keys: u64,
}

/// What one run of the scenario found.
#[derive(Clone, Debug)]
pub struct Report {
    /// The seed.
    pub seed: u64,
    /// The node's variants.
    pub node_variants: NodeVariants,
    /// Writes the client saw committed before the late nodes joined: what says the run
    /// put work through the cluster at all, rather than electing and idling.
    pub wrote: u64,
    /// The run's trace.
    pub records: Vec<TraceRecord>,
    /// Which server each simulated node is. `RangeCreated` names a range and a cause
    /// and no server (SHARD.md §8 keeps the event per node, and the record's node is
    /// what carries it), so the check reads it through this.
    node_of: BTreeMap<NodeId, u64>,
}

impl Report {
    /// Streams opened, as (leader, range, follower).
    #[must_use]
    pub fn streams(&self) -> BTreeSet<(u64, u64, u64)> {
        self.records
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::RaftSnapshotStreams {
                    server, range, to, ..
                } => Some((*server, *range, *to)),
                _ => None,
            })
            .collect()
    }

    /// The most streams one leader had running at once, over the run.
    #[must_use]
    pub fn streams_at_once(&self) -> u64 {
        self.records
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::RaftSnapshotStreams { streams, .. } => Some(*streams),
                _ => None,
            })
            .max()
            .unwrap_or(0)
    }

    /// Installs completed, as (server, range): a `RaftSnapshot` this server did not
    /// take is one it installed.
    #[must_use]
    pub fn installs(&self) -> BTreeSet<(u64, u64)> {
        self.records
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::RaftSnapshot {
                    server,
                    range,
                    taken: false,
                    ..
                } => Some((*server, *range)),
                _ => None,
            })
            .collect()
    }

    /// Every chunk the node refused, counted by the reason it gave (D-083's
    /// `RaftSnapshotStartOver`).
    ///
    /// The two that matter to RAFT.md:209-212's bounds are `Identity`, which the
    /// restart bound counts, and `Cap`, which it must not: a node's receive cap sits
    /// below its range count on purpose, so a bound that counted cap-waits would
    /// declare a usable checkpoint unusable as a matter of routine (D-090). Reported
    /// rather than asserted: this scenario's cap equals its range count, so what it
    /// measures is the *restart* side, and the cap-wait side is measured where it is
    /// built — the deterministic check in `ananke_shard::install`, and §12's re-seed
    /// shape, which sets the cap below the count.
    // PROPOSED(D-090): the restart and cap-wait counts are readable from a run.
    #[must_use]
    pub fn start_overs(&self) -> BTreeMap<StartOver, u64> {
        let mut counts = BTreeMap::new();
        for record in &self.records {
            if let TraceEvent::RaftSnapshotStartOver { reason, .. } = &record.event {
                *counts.entry(*reason).or_default() += 1;
            }
        }
        counts
    }

    /// Every stream given up on RAFT.md's resend bound, as (leader, range, follower),
    /// once per give-up (`RaftSnapshotGaveUp`).
    ///
    /// Nothing in this scenario silences a receiver: no node crashes, nothing is
    /// partitioned, and a message is lost one time in fifty, so five exchanges of one
    /// chunk lost in a row is the only way the network alone reaches the bound. A
    /// stream given up here is a receiver that held the chunk and did not say so —
    /// #120, which gave up 21 streams on 14 of the 32 seeds before D-127, with every
    /// install landing regardless. [`Report::check`] asserts there are none.
    // PROPOSED(D-127): a stream given up here is the bound tripped by a live receiver.
    #[must_use]
    pub fn gave_up(&self) -> Vec<(u64, u64, u64)> {
        self.records
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::RaftSnapshotGaveUp { server, range, to } => {
                    Some((*server, *range, *to))
                }
                _ => None,
            })
            .collect()
    }

    /// Takes made, as (server, range).
    #[must_use]
    pub fn takes(&self) -> BTreeSet<(u64, u64)> {
        self.records
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::RaftSnapshot {
                    server,
                    range,
                    taken: true,
                    ..
                } => Some((*server, *range)),
                _ => None,
            })
            .collect()
    }

    /// Replicas an install created, as (server, range): §8's
    /// `RangeCreated { cause: snapshot }`.
    #[must_use]
    pub fn created_by_install(&self) -> BTreeSet<(u64, u64)> {
        self.records
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::RangeCreated {
                    range,
                    cause: RangeCause::Snapshot,
                    ..
                } => record
                    .node
                    .and_then(|node| self.node_of.get(&node))
                    .map(|server| (*server, *range)),
                _ => None,
            })
            .collect()
    }

    /// What each replica held when it claimed a snapshot's state: the take that wrote
    /// one and the install that landed one both report it, so the two can be compared.
    #[must_use]
    pub fn states(&self) -> BTreeMap<StateKey, Held> {
        self.records
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::RaftSnapshotState {
                    server,
                    range,
                    last_index,
                    last_term,
                    applied,
                    log_keys,
                    ..
                } => Some((
                    StateKey {
                        server: *server,
                        range: *range,
                        last_index: *last_index,
                        last_term: *last_term,
                    },
                    Held {
                        applied: *applied,
                        log_keys: *log_keys,
                    },
                )),
                _ => None,
            })
            .collect()
    }

    /// The ranges the late nodes are meant to install: every one of them, on each.
    #[must_use]
    pub fn owed() -> BTreeSet<(u64, u64)> {
        let mut owed = BTreeSet::new();
        for server in NODES_AT_ONCE + 1..=NODES {
            for range in FIRST_RANGE..FIRST_RANGE + RANGES {
                owed.insert((server, range));
            }
        }
        owed
    }

    /// Every `RaftServerFailed` of the run, with the server that traced it.
    // PROPOSED(D-081): a scenario that counts events asks whether the node stopped.
    #[must_use]
    pub fn failures(&self) -> Vec<String> {
        self.records
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::RaftServerFailed { server, reason } => {
                    Some(format!("server {server}: {reason}"))
                }
                _ => None,
            })
            .collect()
    }

    /// Whether the run reached the situation at all, which is the first thing to
    /// assert of a scenario built to reach one.
    ///
    /// A run that took no snapshot streamed nothing, and every assertion after it
    /// would pass against a silence — the failure mode CONTRIBUTING.md's pinned-seed rule
    /// exists for and the one `sim/tests/node.rs` guards from the other side.
    ///
    /// # Errors
    ///
    /// Naming what was missing.
    pub fn reached(&self) -> Result<(), String> {
        let takes = self.takes();
        if takes.is_empty() {
            return Err(format!(
                "seed {}: no snapshot was taken at all, so nothing could be streamed: \
                 the scenario did not reach the path it exists to exercise",
                self.seed
            ));
        }
        let ranges: BTreeSet<u64> = takes.iter().map(|(_, range)| *range).collect();
        if ranges.len() < RANGES as usize {
            return Err(format!(
                "seed {}: only {} of {RANGES} ranges took a snapshot ({ranges:?}), so \
                 the ranges that did not are asserted about nothing",
                self.seed,
                ranges.len()
            ));
        }
        Ok(())
    }

    /// The run's verdict: every stream opened, every install completed, and every late
    /// replica created by the install that filled it.
    ///
    /// # Errors
    ///
    /// Naming the first thing that is missing, with the seed.
    pub fn check(&self) -> Result<(), String> {
        let seed = self.seed;
        // SHARD.md §8's checks 7, 9, 10, 16, 17 and 18 — `ananke_shard::invariants`'
        // seven folds — over this node scenario's trace (Q40; D-097, D-098).
        // Every node scenario folds them, the sharded quorum scenario since
        // D-106 (#140).
        // D-168: the operator places replicas on nodes 4 and 5, so check 15 is asked too.
        if let Err(violation) = ananke_shard::invariants::all_for_moves(&self.records) {
            return Err(format!("seed {seed}: {violation}"));
        }
        self.reached()?;

        // Before anything else: no node stopped. This scenario counts streams,
        // installs and creations, and a node that has stopped answering still has all
        // three in its trace — so for a while it traced twelve hundred
        // `RaftServerFailed` a seed and passed, because nothing asked. A fold that
        // costs one pass over the records is what `sim/ranges.rs` and `sim/reseed.rs`
        // both keep, and this is the same fold.
        // PROPOSED(D-081): a scenario that counts events asks whether the node stopped.
        if let Some(reason) = self.failures().first() {
            return Err(format!(
                "seed {seed}: a node stopped during the run: {reason}. Streams, \
                 installs and creations are all still in the trace of a node that has \
                 stopped, so they are not asked about until this is"
            ));
        }
        let owed = Self::owed();

        let streams = self.streams();
        let streamed: BTreeSet<(u64, u64)> =
            streams.iter().map(|(_, range, to)| (*to, *range)).collect();
        let missing: Vec<(u64, u64)> = owed.difference(&streamed).copied().collect();
        if !missing.is_empty() {
            return Err(format!(
                "seed {seed}: no stream was opened for {} of the {} (follower, range) \
                 pairs the late nodes are behind on: {missing:?}",
                missing.len(),
                owed.len()
            ));
        }

        let installs = self.installs();
        let missing: Vec<(u64, u64)> = owed.difference(&installs).copied().collect();
        if !missing.is_empty() {
            return Err(format!(
                "seed {seed}: {} of {} installs did not complete on the node: \
                 {missing:?}. A stream that flows and an install that lands are two \
                 different claims, and this is the second",
                missing.len(),
                owed.len()
            ));
        }

        let created = self.created_by_install();
        let missing: Vec<(u64, u64)> = owed.difference(&created).copied().collect();
        if !missing.is_empty() {
            return Err(format!(
                "seed {seed}: {} of {} replicas were filled by an install without \
                 `RangeCreated {{ cause: snapshot }}` being traced for them: \
                 {missing:?} (SHARD.md §8)",
                missing.len(),
                owed.len()
            ));
        }

        // A leader with two followers behind its compacted prefix feeds both at once
        // (Q14, D-043). One at a time is `CapStreamsSent`, and with a single follower
        // behind the prefix the two would be the same run.
        // The number itself is an observation and varies with the schedule — six on
        // seed 1 — so what is asserted is the property that makes `CapStreamsSent`
        // distinguishable at all: more than one at once, ever.
        if self.streams_at_once() < 2 {
            return Err(format!(
                "seed {seed}: no leader ever had two streams running at once, so a \
                 leader that fed its designated followers one at a time would have \
                 looked exactly like this one (Q14, D-043)"
            ));
        }

        // No stream was given up on the resend bound. Every receiver here is up and
        // answering, so a give-up is a receiver that held the chunk and stayed silent
        // while it installed, and the sender counting that silence as a lost chunk:
        // the install lands anyway and nothing above can tell (#120).
        // PROPOSED(D-127): a stream given up here is the bound tripped by a live receiver.
        let gave_up = self.gave_up();
        if let Some(first) = gave_up.first() {
            return Err(format!(
                "seed {seed}: {} streams were given up on the resend bound, the first \
                 (leader, range, follower) {first:?}, in a scenario where no receiver is \
                 ever down: a receiver that holds a chunk and answers nothing while it \
                 installs is a lost chunk to its sender (#120, D-127)",
                gave_up.len()
            ));
        }

        // And the part no count of events can reach: **what landed**. Each installed
        // (server, range) is compared with the take that fed it, paired by the
        // snapshot's identity. A take that dropped the range's user keys, or carried
        // the leader's log with them, emits every event a correct one does. The range
        // layer's check 24, asked above, compares the keys. What is asked here is that
        // it had each owed install to compare.
        // PROPOSED(D-083): what an install installed is read back and checked.
        // D-216: by the check that every scenario shares.
        let states = self.states();
        let compared = installs_compared(&self.records);
        for (server, range) in &owed {
            let installed = states
                .iter()
                .find(|(key, _)| key.server == *server && key.range == *range);
            let Some((key, held)) = installed else {
                return Err(format!(
                    "seed {seed}: server {server} installed range {range} and reported no \
                     state for it, so nothing says what it installed"
                ));
            };
            // The replica's applied index is the snapshot's last index: an install
            // that left it anywhere else has a state machine out of step with the
            // metadata describing it. An install into a placeholder, which every one
            // owed here is since D-109, reads its state back before its store
            // is opened and traces it after, with the applied index the opened store
            // reports. Until #174's review (N1) it traced the snapshot's own index, and
            // this clause could not fail. A repair planted one index short is now
            // traced one short on all 64 owed installs of seeds 0 to 7; it also stops
            // the node at its next apply, which the check above reports first.
            let (last_index, last_term) = (key.last_index, key.last_term);
            if held.applied != last_index {
                return Err(format!(
                    "seed {seed}: server {server}'s range {range} installed the snapshot at \
                     {last_index} and came back applied at {}",
                    held.applied
                ));
            }
            // The bytes that landed are the bytes that were taken.
            let is_it = |install: &Installed| {
                (install.server, install.range) == (*server, *range)
                    && (install.last_index, install.last_term) == (last_index, last_term)
            };
            if !compared.iter().any(is_it) {
                return Err(format!(
                    "seed {seed}: server {server}'s range {range} installed a snapshot at \
                     ({last_index}, {last_term}) that check 24 compared with no take of it, so \
                     nothing says that the bytes that landed are the bytes that were taken"
                ));
            }
            // A live install streams no log key, so what the receiver holds is its
            // kept tail and nothing else. A take that carried the leader's log would
            // leave those keys here, untombstoned (D-083's first departure). An
            // install into a placeholder is read back before its store is opened, and
            // the open deletes every log key at or below the snapshot's index: what is
            // counted here is what the switch left, which no opened store serves, and
            // the one point at which a carried log can still be seen.
            if held.log_keys > 0 {
                let tail_bound = self.highest_index(*range).saturating_sub(last_index);
                if held.log_keys > tail_bound {
                    return Err(format!(
                        "seed {seed}: server {server}'s range {range} holds {} log keys \
                         after installing at {last_index}, more than the {tail_bound} its \
                         kept tail can account for: the stream carried log keys the repair \
                         does not tombstone",
                        held.log_keys
                    ));
                }
            }
        }
        Ok(())
    }

    /// The highest index any replica of `range` reached: the bound on what a kept tail
    /// past a snapshot can hold.
    #[must_use]
    pub fn highest_index(&self, range: u64) -> u64 {
        self.records
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::RaftAppend {
                    range: what, index, ..
                } if *what == range => Some(*index),
                _ => None,
            })
            .max()
            .unwrap_or(0)
    }
}

/// One node's configuration for this scenario: three bootstrap nodes, four ranges, and
/// a threshold low enough that the path is reached.
#[must_use]
pub fn server_config(id: u64, variants: impl Into<Variants>, node: NodeVariants) -> ServerConfig {
    let mut engine = EngineConfig::new(PathBuf::from(DIR));
    engine.memtable_bytes = 16 * 1024;
    engine.segment_bytes = 16 * 1024;
    engine.background_compaction = true;
    ServerConfig {
        id: ServerId(id),
        listen: server_addr(id),
        servers: (1..=NODES).map(|s| (ServerId(s), server_addr(s))).collect(),
        ranges: crate::ranges::ranges(),
        // D-109: exactly three bootstrap nodes; the late two join.
        bootstrap: (1..=NODES_AT_ONCE).map(ServerId).collect(),
        raft: RaftConfig {
            variants: variants.into(),
            tick_nanos: u64::try_from(TICK.as_nanos()).expect("small"),
            snapshot_threshold: SNAPSHOT_THRESHOLD,
            ..RaftConfig::default()
        },
        engine,
        inbox_bytes: crate::ranges::INBOX_BYTES,
        // Not a scenario about the cap: at the node's range count, so no stream waits
        // by accident (D-075).
        snapshot_cap: SNAPSHOT_CAP,
        id_block: crate::ranges::ID_BLOCK,
        refill_at: crate::ranges::REFILL_AT,
        merge_wait: None,
        merge_without: None,
        reads_outstanding: READS_OUTSTANDING,
        lease_reads: true,
        node,
        // D-105: no range-layer variant runs on this scenario.
        range_variants: RangeVariants::correct(),
        rebalance: None,
        trace_rounds: false,
    }
}

/// The simulator's configuration: a network that loses and delays, and a disk that
/// takes time. No bit rotting — a rotted table refuses a store, and Q15's re-seed is
/// another slice's.
#[must_use]
pub fn config(seed: u64) -> SimConfig {
    let mut config = SimConfig::new(seed);
    config.net.p_drop = 0.02;
    config.net.p_duplicate = 0.02;
    config.net.delay_min = Duration::from_millis(1);
    config.net.delay_max = Duration::from_millis(8);
    config.fs.p_durable = 1.0;
    config.fs.p_bitrot = 0.0;
    config.fs.latency_min = Duration::from_micros(100);
    config.fs.latency_max = Duration::from_millis(2);
    config.run_length_hint =
        SimConfig::run_length_hint_for(u32::try_from(NODES + 1).expect("small"), BEFORE + AFTER);
    config
}

/// A writer that keeps every range's log growing until it is told to stop.
///
/// **It stops when the late nodes join**, and that is what makes this scenario
/// deterministic about the situation it claims. While it writes, every leader retakes
/// every `SNAPSHOT_THRESHOLD` entries; each retake gives the range a new snapshot
/// identity, the node's receiver answers the old stream `start_over`, and the stream
/// begins again at offset zero. Measured on the tree that found it, no stream in this
/// scenario ever resumed from a non-zero offset on any seed, and a stream was
/// re-opened up to twenty-one times before it landed — so whether all eight installs
/// completed inside the run was a race, not a property. Four seeds in two hundred and
/// fifty lost it, and tripling the window did not help.
///
/// Stopping the writer removes the race from *this* scenario. It did not remove it from
/// the node, and that was D-083's finding: a stream that kept being told to start over
/// never exhausted `CHUNK_RESENDS`, because the restart path reset that counter, and the
/// node had no restart bound of its own — which RAFT.md:210-212 specifies and the
/// one-group server honours. **The node has it now** (D-090), which is where that finding
/// went: the restart is counted, the third ask counts the checkpoint unusable, and a
/// cap-wait is a separate answer so the bound counts a start-over and not a stream
/// waiting its turn. The determinism here is kept on its own merits — this scenario is
/// about whether an install lands and what it lands, and it should not also be the only
/// thing standing between a livelock and a green run.
// PROPOSED(D-083): the scenario is deterministic about the situation it claims.
// PROPOSED(D-090): the node's restart bound is where that finding went.
async fn writer<E: Environment>(env: E, up_to: Arc<Mutex<u64>>, stop: Arc<AtomicBool>) {
    let Ok(sock) = env.net().bind(client_addr(1)).await else {
        return;
    };
    let mut leaders: BTreeMap<u64, u64> = BTreeMap::new();
    let mut seq = 0u64;
    loop {
        if stop.load(Ordering::Relaxed) {
            env.clock().sleep(Duration::from_millis(20)).await;
            continue;
        }
        // Round-robin over the ranges, not over the keys. A writer that drew a key at
        // random would leave a range short of `snapshot_threshold` on some seeds, and
        // that range's late replica would then catch up by AppendEntries and need no
        // install at all — which is correct behaviour reported as a missing install.
        // Every range crosses its threshold here by construction, so the scenario
        // reaches the situation it is built to reach on every one of them.
        let key = Bytes::from(format!("k{}", (seq % RANGES) * 2 % KEYS));
        let range = range_of_key(&key);
        let value = Bytes::from(format!("v{seq}"));
        seq += 1;
        let target = leaders
            .get(&range)
            .copied()
            .unwrap_or_else(|| 1 + env.rng().below(NODES_AT_ONCE));
        let request = RangedRequest {
            generation: FIRST_GENERATION,
            range: RangeId(range),
            request: Request {
                client: 1,
                seq,
                command: Command::Put { key, value },
            },
        };
        let _ = sock.send(server_addr(target), request.encode()).await;
        let deadline = env.clock().now() + Duration::from_millis(80);
        loop {
            let recv = pin!(sock.recv());
            let timer = pin!(env.clock().sleep_until(deadline));
            let bytes = match race(&env, recv, timer).await {
                Either::Left(Ok((_, bytes))) => bytes,
                Either::Left(Err(_)) | Either::Right(()) => break,
            };
            let Ok(response) = RangedResponse::decode(bytes) else {
                continue;
            };
            match response.response.reply {
                Reply::NotLeader { leader: Some(who) } => {
                    leaders.insert(range, who.0);
                    break;
                }
                // This writer routes by the scenario's fixed map, which no split
                // moves here, so a mismatch is not a route it can follow: it drops
                // the hint and tries elsewhere, as it does for a leader it lost.
                // D-097
                Reply::NotLeader { leader: None } | Reply::RangeMismatch { .. } => {
                    leaders.remove(&range);
                    break;
                }
                Reply::Outcome(_) => {
                    leaders.insert(range, target);
                    *up_to.lock().expect("the counter") += 1;
                    break;
                }
            }
        }
        env.clock().sleep(Duration::from_millis(4)).await;
    }
}

/// The operator: asks every range, again and again, for all five nodes as its voters,
/// once the two that join have started (RAFT.md §1, D-029). A leader adds the two as
/// learners, which reaches them as placeholders (SHARD.md §5); a leadership change
/// before the joint entry abandons the change (D-032), and the operator's next ask
/// starts it again, which a request for the same voters makes harmless.
// D-109: the late two are added by a change, as a node that joins is.
async fn operator<E: Environment>(env: E) {
    let Ok(sock) = env.net().bind(client_addr(2)).await else {
        return;
    };
    let voters: Vec<u64> = (1..=NODES).collect();
    let mut leaders: BTreeMap<u64, u64> = BTreeMap::new();
    let mut seq = 0u64;
    loop {
        for range in FIRST_RANGE..FIRST_RANGE + RANGES {
            seq += 1;
            let target = leaders
                .get(&range)
                .copied()
                .unwrap_or_else(|| 1 + env.rng().below(NODES_AT_ONCE));
            let request = RangedRequest {
                generation: FIRST_GENERATION,
                range: RangeId(range),
                request: Request {
                    client: 2,
                    seq,
                    command: Command::Change {
                        voters: voters.clone(),
                    },
                },
            };
            let _ = sock.send(server_addr(target), request.encode()).await;
            let deadline = env.clock().now() + Duration::from_millis(80);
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
                let Ok(response) = RangedResponse::decode(bytes) else {
                    continue;
                };
                if response.response.seq != seq {
                    continue;
                }
                match response.response.reply {
                    Reply::NotLeader { leader: Some(who) } => {
                        leaders.insert(range, who.0);
                    }
                    Reply::Outcome(_) => {
                        leaders.insert(range, target);
                    }
                    Reply::NotLeader { leader: None } | Reply::RangeMismatch { .. } => {
                        leaders.remove(&range);
                    }
                }
                break;
            }
        }
        env.clock().sleep(Duration::from_millis(250)).await;
    }
}

/// Runs the scenario for `seed`.
#[must_use]
pub fn run(seed: u64, variants: impl Into<Variants>, node_variants: NodeVariants) -> Report {
    let variants = variants.into();
    let mut sim = Sim::with_panic_decoder(config(seed), &ananke_shard::frame::studio);
    let nodes: Vec<_> = (0..NODES as usize).map(|_| sim.add_node()).collect();
    let client = sim.add_node();
    let committed: Arc<Mutex<u64>> = Arc::default();
    let stop: Arc<AtomicBool> = Arc::default();
    for id in 1..=NODES_AT_ONCE {
        spawn(
            &sim,
            nodes[id as usize - 1],
            id,
            variants,
            node_variants,
            seed,
        );
    }
    {
        let env = sim.env(client);
        let inner = env.clone();
        let committed = committed.clone();
        let stop = stop.clone();
        env.spawn("client", writer(inner, committed, stop));
    }
    // The three run alone: every range elects, writes past its threshold and compacts.
    sim.run_for(BEFORE);
    // The writer stops here, so every leader's last take stands for the rest of the
    // run and no stream races a retake of its own snapshot. What each range holds is
    // now fixed, which is also what makes the installed state comparable with the take
    // that fed it.
    stop.store(true, Ordering::Relaxed);
    let wrote = *committed.lock().expect("the counter");
    // And the other two arrive, holding nothing, and the operator asks every range
    // for them: each range's leader adds them, and feeds each its range's snapshot
    // through the placeholder its first message makes of it (D-109).
    for id in NODES_AT_ONCE + 1..=NODES {
        spawn(
            &sim,
            nodes[id as usize - 1],
            id,
            variants,
            node_variants,
            seed,
        );
    }
    {
        let env = sim.env(client);
        let inner = env.clone();
        env.spawn("operator", operator(inner));
    }
    sim.run_for(AFTER);
    Report {
        seed,
        node_variants,
        wrote,
        records: sim.trace(),
        node_of: nodes
            .iter()
            .enumerate()
            .map(|(at, node)| (*node, at as u64 + 1))
            .collect(),
    }
}

fn spawn(sim: &Sim, at: NodeId, id: u64, variants: Variants, node: NodeVariants, seed: u64) {
    let env = sim.env(at);
    let inner = env.clone();
    env.spawn("node", async move {
        let config = config_on(seed, id, variants, node);
        let _ = ananke_shard::server::run(inner, config).await;
    });
}

/// [`server_config`] for the run of `seed`: on one seed in four an install asks for a round as soon as
/// level 0 is over its own limit, as in the engine's sweep. A late node takes one install for each of
/// four ranges, too few for the number that a store has by default.
// D-282
fn config_on(seed: u64, id: u64, variants: Variants, node: NodeVariants) -> ServerConfig {
    let mut config = server_config(id, variants, node);
    if seed % 4 == 3 {
        config.engine.l0_after_installs = Some(config.engine.l0_trigger);
    }
    config
}

/// The rounds over level 0 that an install asked for, on every node of a run: nothing but an install had
/// put tables into that node's level 0 since its last round or flush.
// D-282
#[must_use]
pub fn rounds_after_installs(records: &[TraceRecord]) -> u64 {
    let mut rounds = 0;
    let mut by_install = BTreeSet::new();
    for record in records {
        match record.event {
            TraceEvent::SpanInstalled { .. } => {
                by_install.insert(record.node);
            }
            TraceEvent::MemtableFlushed { .. } => {
                by_install.remove(&record.node);
            }
            TraceEvent::CompactionWritten { level: 0, .. } => {
                rounds += u64::from(by_install.remove(&record.node));
            }
            _ => {}
        }
    }
    rounds
}

// A node that joined, re-seeded: its replicas come back quarantined (#174's review, B1).

/// The node that joins and then loses its store.
pub const JOINER: u64 = 4;
/// How long the joiner runs on its store before the loss, from its start: its ranges add
/// it as a voter and stream it their snapshots through its placeholders.
const JOINED_FOR: Duration = Duration::from_secs(8);
/// How long the run goes on after the joiner starts again on its lost store, before the
/// bootstrap node leading the most user ranges is crashed.
const REJOINED_FOR: Duration = Duration::from_secs(8);
/// How long the run goes on after that crash: the ranges it led elect among the rest,
/// the re-seeded joiner among the voters asked.
const AFTER_THE_CRASH: Duration = Duration::from_secs(4);

/// What one run of the joiner's re-seed traced ([`run_joiner_reseed`]).
#[derive(Clone, Debug)]
pub struct JoinerReseed {
    /// The seed.
    pub seed: u64,
    /// The run's trace.
    pub records: Vec<TraceRecord>,
    /// The user ranges whose last recorded configuration named the joiner as a voter
    /// when its store was lost.
    pub voter_of: BTreeSet<u64>,
    /// The bootstrap node crashed after the re-seed: the one leading the most user ranges.
    pub crashed: Option<u64>,
    /// Which server each simulated node is.
    node_of: BTreeMap<NodeId, u64>,
}

impl JoinerReseed {
    fn server_of(&self, record: &TraceRecord) -> Option<u64> {
        record
            .node
            .and_then(|node| self.node_of.get(&node).copied())
    }

    /// Where the joiner's refusal stands in the trace.
    #[must_use]
    pub fn refused_at(&self) -> Option<usize> {
        self.records.iter().position(|record| {
            matches!(record.event, TraceEvent::RaftRefused { server, .. } if server == JOINER)
        })
    }

    /// The ranges the joiner was created again by an install after its refusal.
    #[must_use]
    pub fn created_after_refusal(&self) -> BTreeSet<u64> {
        let Some(refused) = self.refused_at() else {
            return BTreeSet::new();
        };
        self.records[refused..]
            .iter()
            .filter(|record| self.server_of(record) == Some(JOINER))
            .filter_map(|record| match &record.event {
                TraceEvent::RangeCreated {
                    range,
                    cause: RangeCause::Snapshot,
                    ..
                } => Some(*range),
                _ => None,
            })
            .collect()
    }

    /// The ranges the joiner stated quarantined after its refusal: a `RaftReseeded` of the
    /// range and a `RaftRecovered` of it saying `Quarantined` (D-035, D-081).
    #[must_use]
    pub fn quarantined_after_refusal(&self) -> BTreeSet<u64> {
        let Some(refused) = self.refused_at() else {
            return BTreeSet::new();
        };
        let after = &self.records[refused..];
        let marked: BTreeSet<u64> = after
            .iter()
            .filter_map(|record| match record.event {
                TraceEvent::RaftReseeded { server, range } if server == JOINER => Some(range),
                _ => None,
            })
            .collect();
        after
            .iter()
            .filter_map(|record| match record.event {
                TraceEvent::RaftRecovered {
                    server,
                    range,
                    state: RecoveredAs::Quarantined,
                    ..
                } if server == JOINER && marked.contains(&range) => Some(range),
                _ => None,
            })
            .collect()
    }

    /// The votes and pre-votes the joiner granted after its refusal, as (range, term, pre).
    #[must_use]
    pub fn granted_after_refusal(&self) -> Vec<(u64, u64, bool)> {
        let Some(refused) = self.refused_at() else {
            return Vec::new();
        };
        self.records[refused..]
            .iter()
            .filter_map(|record| match record.event {
                TraceEvent::RaftVote {
                    server,
                    range,
                    term,
                    granted: true,
                    pre,
                    ..
                } if server == JOINER => Some((range, term, pre)),
                _ => None,
            })
            .collect()
    }

    /// The vote and pre-vote requests the joiner answered after its refusal, granted or
    /// not: what says the ranges asked it.
    #[must_use]
    pub fn answered_after_refusal(&self) -> usize {
        let Some(refused) = self.refused_at() else {
            return 0;
        };
        self.records[refused..]
            .iter()
            .filter(|record| {
                matches!(record.event, TraceEvent::RaftVote { server, .. } if server == JOINER)
            })
            .count()
    }

    /// The run's checks: no node stopped, checks 1 to 4, the commit majority, the range layer's
    /// folds, check 15 among them (D-168), and no vote after a loss.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    pub fn check(&self) -> Result<(), String> {
        let seed = self.seed;
        if let Some((server, reason)) = self.records.iter().find_map(|record| match &record.event {
            TraceEvent::RaftServerFailed { server, reason } => Some((*server, reason.clone())),
            _ => None,
        }) {
            return Err(format!("seed {seed}: server {server} stopped: {reason}"));
        }
        // D-212: the commit majority too, because the joiner loses its store.
        crate::raft_checks(&self.records, NODES_AT_ONCE, Variants::default())
            .map_err(|violation| format!("seed {seed}: {violation}"))?;
        ananke_shard::invariants::all_for_moves(&self.records)
            .map_err(|violation| format!("seed {seed}: {violation}"))?;
        // D-212
        ananke_raft::invariants::no_vote_after_a_loss(crate::traced(&self.records))
            .map_err(|violation| format!("seed {seed}: {violation}"))
    }
}

/// The user ranges whose last recorded `RaftConfig` names `JOINER` as a voter.
/// The record can come from any replica, including one stating an install.
fn joiner_voter_of(records: &[TraceRecord]) -> BTreeSet<u64> {
    let mut last: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    for record in records {
        // The voters in force: the new set while joint, the only one otherwise.
        if let TraceEvent::RaftConfig {
            range,
            old,
            new,
            joint,
            ..
        } = &record.event
        {
            last.insert(*range, if *joint { new.clone() } else { old.clone() });
        }
    }
    last.into_iter()
        .filter(|(range, voters)| {
            (FIRST_RANGE..FIRST_RANGE + RANGES).contains(range) && voters.contains(&JOINER)
        })
        .map(|(range, _)| range)
        .collect()
}

/// The bootstrap node whose latest leadership covers the most user ranges.
fn busiest_leader(records: &[TraceRecord]) -> Option<u64> {
    let mut leader: BTreeMap<u64, (u64, u64)> = BTreeMap::new();
    for record in records {
        if let TraceEvent::RaftLeader {
            server,
            range,
            term,
            ..
        } = &record.event
            && (FIRST_RANGE..FIRST_RANGE + RANGES).contains(range)
            && leader.get(range).is_none_or(|(at, _)| *term >= *at)
        {
            leader.insert(*range, (*term, *server));
        }
    }
    let mut led: BTreeMap<u64, usize> = BTreeMap::new();
    for (_, server) in leader.values() {
        if *server <= NODES_AT_ONCE {
            *led.entry(*server).or_default() += 1;
        }
    }
    led.into_iter()
        .max_by_key(|(server, count)| (*count, std::cmp::Reverse(*server)))
        .map(|(server, _)| server)
}

/// Runs the joiner's re-seed for `seed` on the correct system (#174's review, B1).
///
/// The three bootstrap nodes run as [`run`]'s do. Nodes 4 and 5 join and the operator
/// asks every user range for all five as voters, so each range streams the joiners its
/// snapshot through their placeholders. Once the joiner has run `JOINED_FOR`, it is
/// crashed and starts again on a store marked lost, so it is refused and re-seeded
/// (Q15). It hosts nothing, so the re-seed rebuilds no replica: every replica it held
/// comes back through its placeholder's install, and on a node that runs on an engine a
/// re-seed built that install is quarantined (D-109 §2). Then the bootstrap node
/// leading the most user ranges is crashed, so those ranges elect among the rest and ask
/// the joiner's replicas for votes.
#[must_use]
pub fn run_joiner_reseed(seed: u64) -> JoinerReseed {
    let variants = Variants::default();
    let node_variants = NodeVariants::correct();
    let mut sim = Sim::with_panic_decoder(config(seed), &ananke_shard::frame::studio);
    let nodes: Vec<_> = (0..NODES as usize).map(|_| sim.add_node()).collect();
    let client = sim.add_node();
    let committed: Arc<Mutex<u64>> = Arc::default();
    let stop: Arc<AtomicBool> = Arc::default();
    for id in 1..=NODES_AT_ONCE {
        spawn(
            &sim,
            nodes[id as usize - 1],
            id,
            variants,
            node_variants,
            seed,
        );
    }
    {
        let env = sim.env(client);
        let inner = env.clone();
        env.spawn("client", writer(inner, committed, stop.clone()));
    }
    sim.run_for(BEFORE);
    stop.store(true, Ordering::Relaxed);
    for id in NODES_AT_ONCE + 1..=NODES {
        spawn(
            &sim,
            nodes[id as usize - 1],
            id,
            variants,
            node_variants,
            seed,
        );
    }
    {
        let env = sim.env(client);
        let inner = env.clone();
        env.spawn("operator", operator(inner));
    }
    sim.run_for(JOINED_FOR);
    let voter_of = joiner_voter_of(&sim.trace());
    let at = nodes[JOINER as usize - 1];
    sim.crash(at);
    sim.restart(at);
    {
        let env = sim.env(at);
        let inner = env.clone();
        env.spawn("node", async move {
            if ananke_raft::store::mark_store_lost(
                &inner,
                std::path::Path::new(DIR),
                "the scenario lost the joiner's store",
            )
            .await
            .is_err()
            {
                return;
            }
            let config = config_on(seed, JOINER, variants, node_variants);
            let _ = ananke_shard::server::run(inner, config).await;
        });
    }
    sim.run_for(REJOINED_FOR);
    let crashed = busiest_leader(&sim.trace());
    if let Some(victim) = crashed {
        sim.crash(nodes[victim as usize - 1]);
    }
    sim.run_for(AFTER_THE_CRASH);
    JoinerReseed {
        seed,
        records: sim.trace(),
        voter_of,
        crashed,
        node_of: nodes
            .iter()
            .enumerate()
            .map(|(at, node)| (*node, at as u64 + 1))
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::run_end::two_voters_in_force;

    /// Both runs take the user ranges from three voters to five, and both checks ask check
    /// 15: seed 0 of each run passes, and fails once its records end with a configuration of
    /// two voters in force on a leader. No other check sees that.
    // D-168
    #[test]
    fn both_checks_ask_for_the_replication_factor() {
        let mut installs = run(0, Variants::default(), NodeVariants::correct());
        let mut reseeded = run_joiner_reseed(0);
        assert_eq!(installs.check(), Ok(()));
        assert_eq!(reseeded.check(), Ok(()));
        installs.records = two_voters_in_force(&installs.records);
        reseeded.records = two_voters_in_force(&reseeded.records);
        for why in [installs.check(), reseeded.check()] {
            let why = why.expect_err("two voters are too few");
            assert!(why.starts_with("seed 0: replication factor: "), "{why}");
        }
    }
}

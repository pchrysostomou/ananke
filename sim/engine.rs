//! The Phase 1 crash-injection property (SPEC.md §2.8) for the engine: a write-ahead
//! log in front of memtables, flushed to SSTables under a manifest (D-020 to D-022).
//! Writers put and delete random keys while readers check what they see, the harness
//! crashes the node at random points with every §1.3 fault on, including filesystem
//! latency so a crash lands inside a flush as often as between two, and after each
//! recovery the engine's state is checked against a `BTreeMap` model.
//!
//! The log-level obligation is the WAL scenario's (`wal::check_epoch`), told what the
//! tables cover and which losses the trace explains: a table the manifest lists that
//! could not be read is excused if its sync was lost or bit rot hit it, and a manifest
//! that could not be read likewise, with everything flushed since. Nothing else is:
//! a table or manifest gone without a fault is a bug. On top of it, the state after
//! recovery must equal the model folded over exactly the records that survived, and
//! every live read during the run must return what the model holds for a key with no
//! write in flight. Every [`Variant`] runs through the same checks; the correct
//! engine must pass every seed and each buggy one must fail some (CONTRIBUTING.md).
//!
//! With [`Schedule::install`] it is the live install's crash test (Q2, D-054): a task
//! checkpoints random spans and installs each over its span a little later, every
//! crash is aimed at an install, and each recovery must bring every span back as it
//! was or as installed, never a mixture, with every write after an install read over
//! it. [`Schedule::range_delete`] is the range delete's crash test, the same task
//! deleting spans instead, and [`Schedule::seek`] the bounded seek's, the readers
//! seeking and every recovery walked by seeks (D-055). The default schedule runs all
//! four primitives beside the Phase 1 workload; [`Schedule::phase_1`] runs none, as
//! the sweep did before them.
//!
//! Every install and range delete covers two or three disjoint spans at once, as a
//! range's Raft state and its user keys will be, and every install carries a repair,
//! a batch of the receiver's own writes over the spans (D-066, D-068). Each recovery
//! must then find every span as it was or every span as installed, the spans agreeing
//! with each other, and the repair present exactly when the installed tables are.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use ananke_env::moirae::{Export, bytes_decoder};
use ananke_env::sim::{Sim, SimConfig, SimEnv, TraceRecord};
use ananke_env::{
    Clock, DirEntryOp, Environment, File, FileSystem, NodeId, OpenOptions, Rng, TraceEvent,
};
use ananke_storage::engine;
use ananke_storage::manifest;
use ananke_storage::sst::SstWriter;
use ananke_storage::{Engine, EngineConfig, EngineRecovery, Value, WriteBatch, wal};
use bytes::Bytes;

pub use ananke_storage::engine::{Variant, WalkVariant};

use crate::wal::{Excuse, Model as LogModel, Recovered, check_epoch, rotted, syncs};

/// Where the engine lives on the node's disk.
pub const DIR: &str = "/db";
/// The key space: `k00` to `k47`, small so writes collide and tombstones matter.
pub const KEYS: u64 = 48;

/// How the run is shaped.
#[derive(Clone, Copy, Debug)]
pub struct Schedule {
    /// Crashes per run; each is followed by a recovery that is checked.
    pub crashes: u32,
    /// Tasks writing at once.
    pub writers: u32,
    /// Tasks reading at once.
    pub readers: u32,
    /// The longest value; lengths are uniform from zero.
    pub value_max: u64,
    /// The longest pause between one task's operations, in microseconds.
    pub gap_max_us: u64,
    /// The shortest and longest time between a start and the next crash.
    pub run_min: Duration,
    /// See `run_min`.
    pub run_max: Duration,
    /// The active memtable rotates past this many bytes.
    pub memtable_bytes: u64,
    /// The log's segment size.
    pub segment_bytes: u64,
    /// The least and most time a filesystem operation takes.
    pub io_latency: (Duration, Duration),
    /// Level 0 is compacted at this many tables.
    pub l0_trigger: usize,
    /// Level 0 is compacted after an install at this many tables. `None`: never.
    // D-282
    pub l0_after_installs: Option<usize>,
    /// Level 1's size limit; each deeper level's is ten times the one before.
    pub level_base_bytes: u64,
    /// Compaction outputs are sealed at this size.
    pub sst_bytes: u64,
    /// Whether the engine may fall back to an older intact manifest when `CURRENT`
    /// or the manifest it names cannot be read; off, it refuses the store (D-022).
    pub allow_manifest_fallback: bool,
    /// Whether a task takes checkpoints of random spans and installs each over its
    /// span a little later, while the writers write every key (D-054).
    // PROPOSED(D-054): the live install's crash test.
    pub installs: bool,
    /// Whether each crash is aimed at an install: the harness waits for one to be
    /// asked for and crashes at a time drawn uniformly from the next
    /// `install_window`, so a crash lands in every step of it and past its end.
    // PROPOSED(D-054): the live install's crash test.
    pub aim_at_installs: bool,
    /// See `aim_at_installs`.
    pub install_window: Duration,
    /// How long after an install's replacement is written a crash aimed at its
    /// switch may land.
    pub switch_window: Duration,
    /// Whether the installing task deletes spans: on its own, every time; beside
    /// `installs`, one time in three (D-055).
    // PROPOSED(D-055): the range delete's crash test.
    pub range_deletes: bool,
    /// Whether the readers make bounded seeks, and every recovery is walked by
    /// seeks of a few keys at a time (D-055).
    // PROPOSED(D-055): the bounded seek's crash test.
    pub seeks: bool,
    /// Whether every recovery is also walked over one range of keys after another, and each answer
    /// compared with that part of the walk over all of them, which enters every table.
    // D-282
    pub ranges: bool,
    /// Which tables the engine's reads enter. [`WalkVariant::Correct`] everywhere but in the tests
    /// of that and in the runs that were found before D-282.
    // D-282
    pub walk_variant: WalkVariant,
    /// Which log the engine runs. [`wal::Variant::Correct`] everywhere but the pin
    /// that runs seed 3123 beside the reader that trusts a stale segment (D-062):
    /// the variant changes recovery's decision, never a draw or a byte written, so
    /// it moves no schedule up to the recovery it changes.
    // PROPOSED(D-062): the WAL's supersede rule.
    pub wal_variant: wal::Variant,
}

impl Default for Schedule {
    fn default() -> Self {
        Self {
            crashes: 8,
            writers: 3,
            readers: 2,
            value_max: 48,
            gap_max_us: 500,
            run_min: Duration::from_millis(2),
            run_max: Duration::from_millis(40),
            memtable_bytes: 2048,
            segment_bytes: 1024,
            io_latency: (Duration::from_micros(20), Duration::from_micros(200)),
            l0_trigger: 4,
            l0_after_installs: EngineConfig::new(PathBuf::new()).l0_after_installs,
            // Small enough that level 1 overflows into level 2 with a few kilobytes
            // of live data, so rounds below level 0 happen in every run.
            level_base_bytes: 1024,
            sst_bytes: 2048,
            allow_manifest_fallback: true,
            aim_at_installs: false,
            install_window: Duration::from_millis(12),
            switch_window: Duration::from_millis(3),
            // PROPOSED(D-055): the engine sweep runs all four primitives.
            installs: true,
            range_deletes: true,
            seeks: true,
            // A run with these walks is another run: the default is the one that the pins are on.
            ranges: false,
            walk_variant: WalkVariant::Correct,
            // PROPOSED(D-062): the WAL's supersede rule.
            wal_variant: wal::Variant::Correct,
        }
    }
}

impl Schedule {
    /// The live install's crash test (Q2, D-054): the Phase 1 workload with a task
    /// that checkpoints random spans, of this store or of a second store further
    /// along, and installs each over its span a little later, and every crash
    /// aimed at an install.
    // PROPOSED(D-054): the live install's crash test.
    #[must_use]
    pub fn install() -> Self {
        Self {
            installs: true,
            aim_at_installs: true,
            ..Self::phase_1()
        }
    }

    /// The Phase 1 workload alone, with none of Stage A's primitives: writers,
    /// readers that scan and read, and whole checkpoints. The schedule every seed
    /// ran before them, which the seeds pinned then still run.
    // PROPOSED(D-055): the engine sweep runs all four primitives.
    #[must_use]
    pub fn phase_1() -> Self {
        Self {
            installs: false,
            range_deletes: false,
            seeks: false,
            ..Self::default()
        }
    }

    /// The range delete's crash test (D-055): the Phase 1 workload with a task that
    /// deletes a random span now and then, and every crash aimed at a delete.
    // PROPOSED(D-055): the range delete's crash test.
    #[must_use]
    pub fn range_delete() -> Self {
        Self {
            range_deletes: true,
            aim_at_installs: true,
            ..Self::phase_1()
        }
    }

    /// The bounded seek's crash test (D-055): the Phase 1 workload with readers that
    /// seek, and every recovery walked by seeks.
    // PROPOSED(D-055): the bounded seek's crash test.
    #[must_use]
    pub fn seek() -> Self {
        Self {
            seeks: true,
            ..Self::phase_1()
        }
    }

    /// The nightly's deep-levels shape: level limits so small that a few kilobytes of
    /// live data overflow level 1 into 2 and level 2 into 3 and below, so the rounds
    /// that only deep levels take are exercised. Everything else as the default.
    #[must_use]
    pub fn deep() -> Self {
        Self {
            level_base_bytes: 64,
            sst_bytes: 512,
            ..Self::default()
        }
    }
}

/// The key numbered `i`.
#[must_use]
pub fn key(i: u64) -> Bytes {
    Bytes::from(format!("k{i:02}"))
}

/// One log record's writes, in order: one for a put or a delete, several for a
/// batch (D-024).
pub type Record = Vec<(Bytes, Value)>;

/// The writes a record leaves in the memtable: the last one per key, in key order.
#[must_use]
pub fn effective(record: &[(Bytes, Value)]) -> Vec<(Bytes, Value)> {
    let mut last: BTreeMap<Bytes, Value> = BTreeMap::new();
    for (key, value) in record {
        last.insert(key.clone(), value.clone());
    }
    last.into_iter().collect()
}

/// A checkpoint the run took and what it must hold (D-024).
#[derive(Clone, Debug)]
pub struct Checkpoint {
    /// Its directory.
    pub dir: PathBuf,
    /// The version it was taken at.
    pub version: u64,
    /// The model's state at that version when it was taken.
    pub expected: BTreeMap<Bytes, Value>,
    /// Whether it is a checkpoint of a span (D-054) rather than of the whole store.
    pub span: bool,
}

/// An install the run asked for (D-054): the spans, the state of the spans it
/// installs, the repair it carries, and whether it is taken to be the state.
// PROPOSED(D-054): the live install's crash test.
// PROPOSED(D-068): several spans and a repair.
#[derive(Clone, Debug)]
pub struct InstallRecord {
    /// The spans, sorted and disjoint: each one's first key and the key past its
    /// last.
    pub spans: Vec<(Bytes, Bytes)>,
    /// The live keys the installed source holds, with their values: the spans'
    /// state at the checkpoint the install was taken from.
    pub entries: BTreeMap<Bytes, Bytes>,
    /// The repair's record, the one after the install's, which holds no write;
    /// `None` for a range delete, which carries none.
    pub repair_seq: Option<u64>,
    /// The repair's writes, the last per key: what the receiver writes over the
    /// installed spans in the install's own switch.
    pub repair: BTreeMap<Bytes, Value>,
    /// Whether the fold takes the install as made: during the run once it resolved,
    /// and after a recovery when the manifest in force is in its lineage.
    pub applied: bool,
}

impl InstallRecord {
    /// Whether `key` is in one of the spans.
    #[must_use]
    pub fn covers(&self, key: &[u8]) -> bool {
        self.span_of(key).is_some()
    }

    /// Which span holds `key`, if one does.
    #[must_use]
    pub fn span_of(&self, key: &[u8]) -> Option<usize> {
        self.spans
            .iter()
            .position(|(start, end)| start[..] <= *key && *key < end[..])
    }

    /// The spans as `k00..k04, k30..k33`, for a message.
    #[must_use]
    pub fn describe(&self) -> String {
        describe_spans(&self.spans)
    }
}

/// Spans as `k00..k04, k30..k33`, for a message.
#[must_use]
pub fn describe_spans(spans: &[(Bytes, Bytes)]) -> String {
    spans
        .iter()
        .map(|(start, end)| {
            format!(
                "{}..{}",
                String::from_utf8_lossy(start),
                String::from_utf8_lossy(end)
            )
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// What the writers know, on top of the log model: the ops in log order, which keys
/// have a write in flight, the committed value per key, and which records are gone
/// for good with an explanation.
#[derive(Debug, Default)]
pub struct Model {
    /// The log model: encoded ops and their acknowledgements.
    pub log: LogModel,
    /// The records by position, parallel to `log.appended`.
    pub ops: Vec<Record>,
    /// Writes enqueued and not yet acknowledged, per key.
    pub in_flight: BTreeMap<Bytes, u32>,
    /// The newest acknowledged write per key, by sequence number.
    pub committed: BTreeMap<Bytes, (u64, Value)>,
    /// Records none of whose writes survives: lost with a dropped table or manifest
    /// and not brought back by a log replay, for good.
    pub lost: BTreeSet<u64>,
    /// Writes, as (key, record), that no table in service holds and the log did not
    /// replay: compacted away, or lost. The state folds over the rest (D-024).
    pub lost_writes: BTreeSet<(Bytes, u64)>,
    /// Live reads performed, scans included.
    pub reads: u64,
    /// Of those, scans at a snapshot.
    pub scans: u64,
    /// Live reads that disagreed with the model.
    pub read_violations: Vec<String>,
    /// Checkpoints taken and not yet verified.
    pub checkpoints: Vec<Checkpoint>,
    /// Checkpoints taken over the run.
    pub checkpoints_taken: u64,
    /// Batches of more than one write over the run.
    pub batches: u64,
    /// Writes that asked for no sync over the run.
    pub unsynced: u64,
    /// Installs by the sequence number of their log record, which holds no write
    /// (D-054).
    pub installs: BTreeMap<u64, InstallRecord>,
    /// Installs by the sequence number of their repair's log record, which holds
    /// no write either (D-068).
    pub repairs: BTreeMap<u64, u64>,
    /// The spans of the install asked for and not yet resolved: reads of their
    /// keys are not judged meanwhile.
    pub installing: Option<Vec<(Bytes, Bytes)>>,
    /// Installs asked for over the run.
    pub installs_started: u64,
    /// Installs that resolved over the run.
    pub installs_completed: u64,
    /// Checkpoints of a span taken over the run.
    pub span_checkpoints: u64,
    /// Live reads of a key an install had installed, after it resolved, that a
    /// later write had overwritten, and that agreed with the model.
    pub reads_over_installs: u64,
    /// Of the installs asked for, range deletes (D-055).
    pub deletes_started: u64,
    /// Bounded seeks made during the run, and of those, ones that stopped at their
    /// limit with more keys in the range.
    pub seeks: u64,
    /// See `seeks`.
    pub seeks_limited: u64,
    /// Bounded seeks that walked a recovered engine.
    pub recovery_seeks: u64,
    /// Walks over a range of a recovered engine, and the tables that lay outside the range of one,
    /// each counted once for each walk.
    pub range_walks: (u64, u64),
    /// Live reads, scans and seeks left unjudged, in whole or in part, because an
    /// install or a range delete of their span was in progress (D-054).
    pub reads_unjudged_for_installs: u64,
}

impl Model {
    /// The state after the first `n` records, minus the ones lost for good: the
    /// newest surviving write per key.
    #[must_use]
    pub fn state_after(&self, n: usize) -> BTreeMap<Bytes, Value> {
        let mut state = BTreeMap::new();
        for (i, record) in self.ops[..n].iter().enumerate() {
            let seq = i as u64 + 1;
            // PROPOSED(D-054): an install made replaces its span's keys whole.
            if let Some(install) = self.installs.get(&seq).filter(|i| i.applied) {
                state.retain(|key: &Bytes, _| !install.covers(key));
                for (key, value) in &install.entries {
                    if !self.lost_writes.contains(&(key.clone(), seq)) {
                        state.insert(key.clone(), Value::Live(value.clone()));
                    }
                }
                continue;
            }
            // PROPOSED(D-068): and its repair is written over the installed spans, at
            // the record after the install's, when the install is made.
            if let Some(install) = self
                .repairs
                .get(&seq)
                .and_then(|s| self.installs.get(s))
                .filter(|i| i.applied)
            {
                for (key, value) in &install.repair {
                    if !self.lost_writes.contains(&(key.clone(), seq)) {
                        state.insert(key.clone(), value.clone());
                    }
                }
                continue;
            }
            for (key, value) in effective(record) {
                if self.lost_writes.contains(&(key.clone(), seq)) {
                    continue;
                }
                state.insert(key, value);
            }
        }
        state
    }
}

type SharedModel = Arc<Mutex<Model>>;

/// What the trace says one table holds.
#[derive(Clone, Debug, Default)]
pub struct TableMirror {
    /// Its level.
    pub level: u8,
    /// Its key range.
    pub first_key: Bytes,
    /// See `first_key`.
    pub last_key: Bytes,
    /// The writes it holds, as (key, record number).
    pub writes: BTreeSet<(Bytes, u64)>,
}

/// The trace's account of what every table holds and every manifest lists: flushes
/// and compactions mirrored from the events (D-023). A flushed table holds every
/// write in its sequence range; a compaction's outputs hold what the merge of its
/// inputs kept, by the engine's rules, split by the key ranges the trace gives.
/// Rebuilt from the whole trace each epoch, against the model's ops as they are
/// numbered now: every table a manifest in force lists holds records below the
/// model's base, which are never renumbered.
#[derive(Debug, Default)]
pub struct Mirror {
    /// Every table ever written, by number.
    pub tables: BTreeMap<u64, TableMirror>,
    /// The tables each manifest lists.
    pub manifests: BTreeMap<u64, Vec<u64>>,
    /// Each compaction's manifest and the writes it dropped, in order.
    pub compactions: Vec<(u64, BTreeSet<(Bytes, u64)>)>,
    /// Tables the engine deleted once no manifest in force listed them: inputs of a
    /// compaction that had finished, or orphans an open removed. A deletion before
    /// the manifest stopped listing the table is the bug, and is not here.
    pub deleted: BTreeSet<u64>,
    /// Inputs of every compaction whose manifest the trace saw written: from then on
    /// their deletion is legitimate.
    finished_inputs: BTreeSet<u64>,
    /// Inputs of compactions written out whose manifest is not yet, by manifest.
    pending_inputs: BTreeMap<u64, Vec<u64>>,
    /// Tables the latest open dropped, out of service until the next one.
    dropped_at_open: BTreeSet<u64>,
    /// Every install whose replacement the trace saw written, in order, less those
    /// a fallback's lineage abandoned (D-054).
    pub installs: Vec<InstallMirror>,
    /// Starts of the node seen so far: an install belongs to the start it was
    /// written in, and a manifest another start writes under its number is not
    /// its manifest.
    starts: u64,
}

/// What the trace says one install did (D-054).
// PROPOSED(D-054): the live install's crash test.
#[derive(Clone, Debug)]
pub struct InstallMirror {
    /// The manifest that makes it the state.
    pub manifest: u64,
    /// Its sequence number.
    pub seq: u64,
    /// The spans, each one's first key and the key past its last.
    // PROPOSED(D-068): several spans in one switch.
    pub spans: Vec<(Bytes, Bytes)>,
    /// The writes of the spans below `seq` that the tables it took out held: gone
    /// once its manifest is in force.
    pub dropped: BTreeSet<(Bytes, u64)>,
    /// The installed tables, by number.
    pub added: Vec<u64>,
    /// The repair's number and its table's, if the install carried a repair.
    // PROPOSED(D-068): the repair, a table of its own in the install's switch.
    pub repair: Option<(u64, u64)>,
    /// The start of the node it was written in.
    start_of_node: u64,
}

impl Mirror {
    /// Mirrors `events` against `ops` and the installs the run asked for.
    #[must_use]
    pub fn build(
        events: &[&TraceEvent],
        ops: &[Record],
        installs: &BTreeMap<u64, InstallRecord>,
    ) -> Self {
        let mut mirror = Self::default();
        // PROPOSED(D-068): a repair's writes, by (key, the repair's number): its
        // record holds none, so the model's ops cannot say which is a delete.
        let repairs: BTreeMap<(Bytes, u64), bool> = installs
            .values()
            .filter_map(|i| i.repair_seq.map(|r| (i, r)))
            .flat_map(|(i, r)| {
                i.repair
                    .iter()
                    .map(move |(key, value)| ((key.clone(), r), *value == Value::Tombstone))
            })
            .collect();
        for event in events {
            match event {
                TraceEvent::NodeRestarted { .. } => {
                    mirror.dropped_at_open.clear();
                    mirror.starts += 1;
                }
                TraceEvent::SstDropped { number, .. } => {
                    mirror.dropped_at_open.insert(*number);
                }
                TraceEvent::SstWritten {
                    number,
                    level: 0,
                    first_seq,
                    max_seq,
                    ..
                } => {
                    // PROPOSED(D-054): a number written again is a new table, which
                    // its first life's deletion says nothing about.
                    mirror.deleted.remove(number);
                    mirror.finished_inputs.remove(number);
                    // A flushed table holds what every record in its range left in
                    // the memtable: its last write per key.
                    let writes: BTreeSet<(Bytes, u64)> = (*first_seq..=*max_seq)
                        .filter(|&seq| seq as usize <= ops.len())
                        .flat_map(|seq| {
                            effective(&ops[seq as usize - 1])
                                .into_iter()
                                .map(move |(key, _)| (key, seq))
                        })
                        .collect();
                    let keys = || writes.iter().map(|(k, _)| k);
                    mirror.tables.insert(
                        *number,
                        TableMirror {
                            level: 0,
                            first_key: keys().min().cloned().unwrap_or_default(),
                            last_key: keys().max().cloned().unwrap_or_default(),
                            writes,
                        },
                    );
                }
                TraceEvent::SstWritten { number, level, .. } => {
                    // PROPOSED(D-054): a number written again is a new table.
                    mirror.deleted.remove(number);
                    mirror.finished_inputs.remove(number);
                    // A compaction's output: filled in when the compaction finishes.
                    mirror.tables.insert(
                        *number,
                        TableMirror {
                            level: *level,
                            ..TableMirror::default()
                        },
                    );
                }
                TraceEvent::ManifestWritten { number, tables, .. } => {
                    // A number written again supersedes what was written under it
                    // and after it: a lineage a fallback abandoned. The compaction
                    // this manifest is for was recorded just before it and stays.
                    let current = mirror
                        .compactions
                        .last()
                        .filter(|(n, _)| n == number)
                        .cloned();
                    mirror.manifests.retain(|&n, _| n < *number);
                    mirror.manifests.insert(*number, tables.clone());
                    mirror.compactions.retain(|(n, _)| *n < *number);
                    mirror.compactions.extend(current);
                    // PROPOSED(D-054): an install written in another start of the
                    // node is not this manifest's, whatever its number.
                    let starts = mirror.starts;
                    mirror.installs.retain(|i| {
                        i.manifest < *number || (i.manifest == *number && i.start_of_node == starts)
                    });
                    if let Some(inputs) = mirror.pending_inputs.remove(number) {
                        mirror.finished_inputs.extend(inputs);
                    }
                }
                TraceEvent::CompactionWritten {
                    level,
                    manifest,
                    inputs,
                    outputs,
                    snapshot,
                    ..
                } => {
                    mirror.compaction(ops, &repairs, *level, *manifest, inputs, outputs, *snapshot)
                }
                TraceEvent::SpanInstalled {
                    manifest,
                    spans,
                    seq,
                    removed,
                    rewritten,
                    added,
                    repair,
                } => mirror.install(
                    installs,
                    *manifest,
                    spans,
                    *seq,
                    removed,
                    rewritten,
                    added,
                    repair.as_ref(),
                ),
                TraceEvent::SstDeleted { number } => {
                    if mirror.finished_inputs.contains(number) {
                        mirror.deleted.insert(*number);
                    }
                }
                TraceEvent::OrphanRemoved { path } => {
                    if let Some(number) = manifest::sst_of(path) {
                        mirror.deleted.insert(number);
                    }
                }
                _ => {}
            }
        }
        mirror
    }

    /// An install's replacement: the rewritten tables hold their originals' writes
    /// less the spans' below the install, the installed tables hold the source's
    /// live keys at the install's number, split by the key ranges the trace gives,
    /// the repair's table holds the repair's writes at its own number, and every
    /// write of the spans below the install that a table taken out held is dropped.
    // PROPOSED(D-054): the live install's crash test.
    #[allow(clippy::too_many_arguments)]
    fn install(
        &mut self,
        installs: &BTreeMap<u64, InstallRecord>,
        manifest: u64,
        spans: &[(Bytes, Bytes)],
        seq: u64,
        removed: &[u64],
        rewritten: &[(u64, u64, Bytes, Bytes)],
        added: &[(u64, Bytes, Bytes)],
        repair: Option<&(u64, u64, Bytes, Bytes)>,
    ) {
        let in_span = |key: &Bytes| spans.iter().any(|(start, end)| start <= key && key < end);
        let dropped: BTreeSet<(Bytes, u64)> = removed
            .iter()
            .filter_map(|t| self.tables.get(t))
            .flat_map(|t| t.writes.iter())
            .filter(|(key, s)| in_span(key) && *s < seq)
            .cloned()
            .collect();
        for (from, to, first, last) in rewritten {
            let (level, writes) = self.tables.get(from).map_or((0, BTreeSet::new()), |t| {
                (
                    t.level,
                    t.writes
                        .iter()
                        .filter(|(key, s)| !(in_span(key) && *s < seq))
                        .cloned()
                        .collect(),
                )
            });
            self.tables.insert(
                *to,
                TableMirror {
                    level,
                    first_key: first.clone(),
                    last_key: last.clone(),
                    writes,
                },
            );
        }
        let installed: Vec<Bytes> = installs
            .get(&seq)
            .map(|i| i.entries.keys().cloned().collect())
            .unwrap_or_default();
        for (number, first, last) in added {
            let writes = installed
                .iter()
                .filter(|key| first <= *key && *key <= last)
                .map(|key| (key.clone(), seq))
                .collect();
            self.tables.insert(
                *number,
                TableMirror {
                    level: 0,
                    first_key: first.clone(),
                    last_key: last.clone(),
                    writes,
                },
            );
        }
        // PROPOSED(D-068): the repair's table, at the repair's own number.
        if let Some((repair_seq, number, first, last)) = repair {
            let writes = installs
                .get(&seq)
                .map(|i| {
                    i.repair
                        .keys()
                        .filter(|key| first <= *key && *key <= last)
                        .map(|key| (key.clone(), *repair_seq))
                        .collect()
                })
                .unwrap_or_default();
            self.tables.insert(
                *number,
                TableMirror {
                    level: 0,
                    first_key: first.clone(),
                    last_key: last.clone(),
                    writes,
                },
            );
        }
        self.pending_inputs.insert(manifest, removed.to_vec());
        self.installs.push(InstallMirror {
            manifest,
            seq,
            spans: spans.to_vec(),
            dropped,
            added: added.iter().map(|(number, _, _)| *number).collect(),
            repair: repair.map(|(repair_seq, number, _, _)| (*repair_seq, *number)),
            start_of_node: self.starts,
        });
    }

    /// Merges the inputs by the engine's rules and fills in the outputs.
    #[allow(clippy::too_many_arguments)]
    fn compaction(
        &mut self,
        ops: &[Record],
        repairs: &BTreeMap<(Bytes, u64), bool>,
        level: u8,
        manifest: u64,
        inputs: &[u64],
        outputs: &[(u64, Bytes, Bytes)],
        snapshot: u64,
    ) {
        let output_level = level + 1;
        // The tables in service when the round was picked: the previous manifest's,
        // less those the open dropped. Those deeper than the output level decide
        // whether a tombstone may go. When the trace never saw the previous manifest
        // written (whole on disk without its sync), every table written and not yet
        // deleted stands in.
        let live = self
            .manifests
            .get(&manifest.saturating_sub(1))
            .cloned()
            .unwrap_or_else(|| {
                self.tables
                    .keys()
                    .filter(|t| !self.deleted.contains(t))
                    .copied()
                    .collect()
            });
        let deeper: Vec<(Bytes, Bytes)> = live
            .iter()
            .filter(|t| !self.dropped_at_open.contains(t))
            .filter_map(|t| self.tables.get(t))
            .filter(|t| t.level > output_level)
            .map(|t| (t.first_key.clone(), t.last_key.clone()))
            .collect();
        // Every write the inputs hold, by user key, as (number, is a tombstone).
        let mut by_key: BTreeMap<Bytes, Vec<(u64, bool)>> = BTreeMap::new();
        for table in inputs {
            let Some(table) = self.tables.get(table) else {
                continue;
            };
            for (key, seq) in &table.writes {
                if *seq as usize > ops.len() {
                    continue;
                }
                // PROPOSED(D-068): a repair's delete is in no record of the model's.
                let tombstone = repairs
                    .get(&(key.clone(), *seq))
                    .copied()
                    .unwrap_or_else(|| {
                        ops[*seq as usize - 1]
                            .iter()
                            .rev()
                            .find(|(k, _)| k == key)
                            .is_some_and(|(_, v)| *v == Value::Tombstone)
                    });
                by_key
                    .entry(key.clone())
                    .or_default()
                    .push((*seq, tombstone));
            }
        }
        let mut dropped = BTreeSet::new();
        let mut kept: Vec<(Bytes, u64)> = Vec::new();
        for (key, mut writes) in by_key {
            writes.sort_unstable_by_key(|(seq, _)| std::cmp::Reverse(*seq));
            let mut prev: Option<u64> = None;
            for (seq, tombstone) in writes {
                let drop = match prev {
                    Some(previous) => previous <= snapshot,
                    None => {
                        tombstone
                            && seq <= snapshot
                            && !deeper.iter().any(|(f, l)| *f <= key && key <= *l)
                    }
                };
                if drop {
                    dropped.insert((key.clone(), seq));
                } else {
                    kept.push((key.clone(), seq));
                }
                prev = Some(seq);
            }
        }
        for (number, first, last) in outputs {
            let writes = kept
                .iter()
                .filter(|(k, _)| first <= k && k <= last)
                .cloned()
                .collect();
            self.tables.insert(
                *number,
                TableMirror {
                    level: output_level,
                    first_key: first.clone(),
                    last_key: last.clone(),
                    writes,
                },
            );
        }
        self.compactions.push((manifest, dropped));
        self.pending_inputs.insert(manifest, inputs.to_vec());
    }
}

fn lock(model: &SharedModel) -> MutexGuard<'_, Model> {
    model.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One crash and the recovery after it, checked.
#[derive(Debug)]
pub struct Epoch {
    /// What recovery found.
    pub recovery: EngineRecovery,
    /// Ops in the model when the node crashed.
    pub appended: usize,
    /// Of those, acknowledged.
    pub acked: usize,
    /// Records the state covered when this epoch started.
    pub base: usize,
    /// Memtables rotated but not flushed when the node crashed.
    pub mid_flush: usize,
    /// What let the engine off, if anything did.
    pub excuse: Option<Excuse>,
    /// The first violation, if any.
    pub verdict: Result<(), String>,
    /// The model's records when the node crashed, for diagnosis.
    pub ops: Vec<Record>,
    /// Records counted as lost after this recovery, for diagnosis.
    pub lost: Vec<u64>,
}

/// An open the engine refused, which ends the run: the store cannot be trusted to
/// be a state that existed (D-022). Excused only by a fault on `CURRENT` or the
/// manifest it named.
#[derive(Debug)]
pub struct Refusal {
    /// The epoch whose open was refused, counting crashes from 1.
    pub after_crash: u32,
    /// What the engine said.
    pub reason: String,
    /// Whether a fault explains it.
    pub verdict: Result<(), String>,
}

/// What became of the installs a run asked for, judged at the recovery after the
/// crash that followed each (D-054).
// PROPOSED(D-054): the live install's crash test.
#[derive(Clone, Copy, Debug, Default)]
pub struct InstallOutcomes {
    /// Crashes the harness aimed at an install.
    pub aimed: u64,
    /// Installs that had resolved before the crash and were in force after it.
    pub kept: u64,
    /// Installs that had not resolved when the node crashed and were in force after
    /// it: the crash came after the switch.
    pub crashed_after_switch: u64,
    /// Installs that had not resolved when the node crashed and were not in force
    /// after it, crashed before a sync of the install's own record returned.
    pub crashed_before_record_durable: u64,
    /// Of those not in force, crashed after the install's replacement was written
    /// and traced and before `CURRENT` was switched to its manifest: the window the
    /// one switch closes.
    pub crashed_between_replacement_and_switch: u64,
    /// Of those not in force, every other crash before the switch: flushing the
    /// memtables below the install or writing its tables, or after a switch a
    /// fallback then abandoned.
    pub crashed_otherwise_before_switch: u64,
    /// Installs that had resolved and were not in force after the crash: a fault
    /// sent recovery back to an older manifest.
    pub lost_to_a_fault: u64,
    /// Keys of a span an install in force covered, written again after the install
    /// and present after the crash, which the state check read over the install.
    pub keys_written_after: u64,
    /// Installs over two spans or more judged after the crash that followed them,
    /// every span found as installed or every span as it was, counted when two of
    /// the spans or more held a write to judge by, the source's at the install's
    /// number or one older than it.
    // PROPOSED(D-068): the spans agree with each other.
    pub spans_judged: u64,
    /// Installs in force after the crash that followed them whose repair's every
    /// write was found, or lost to what a fault explains.
    // PROPOSED(D-068): the repair is present exactly when the installed tables are.
    pub repairs_present: u64,
    /// Installs not in force after the crash that followed them whose repair no
    /// table in service held, counted when the crash came between the install's
    /// replacement, the repair's table among it, and its switch: the window in
    /// which a repair could be in service without its tables.
    pub repairs_absent: u64,
}

/// Where in an install that had not resolved the crash came, as the trace shows it.
// PROPOSED(D-054): the live install's crash test.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CrashPoint {
    /// Before a sync of the install's own record returned.
    BeforeRecordDurable,
    /// After its replacement was written and traced, and before `CURRENT` was
    /// switched to the manifest the replacement names.
    BetweenReplacementAndSwitch,
    /// Anywhere else before the switch, or after a switch a fallback abandoned.
    Otherwise,
}

/// What one run produced.
#[derive(Debug)]
pub struct Report {
    /// The seed.
    pub seed: u64,
    /// Which engine ran.
    pub variant: Variant,
    /// Each crash and its recovery, in order.
    pub epochs: Vec<Epoch>,
    /// The open that ended the run early, if one did.
    pub refused: Option<Refusal>,
    /// Live reads over the run, scans included.
    pub reads: u64,
    /// Of those, scans at a snapshot.
    pub scans: u64,
    /// Batches of more than one write.
    pub batches: u64,
    /// Writes that asked for no sync.
    pub unsynced: u64,
    /// Checkpoints taken.
    pub checkpoints_taken: u64,
    /// Whole-store checkpoints opened fresh and checked after a crash.
    pub checkpoints_verified: u64,
    /// Checkpoints of a span opened fresh and checked after a crash (D-054).
    pub span_checkpoints_verified: u64,
    /// Live reads of a key, and scans or seeks over a span, left unjudged because
    /// an install or a range delete of the span was in progress (D-054).
    pub reads_unjudged_for_installs: u64,
    /// Checkpoints a fault touched, not checked.
    pub checkpoints_damaged: u64,
    /// Installs asked for (D-054).
    pub installs_started: u64,
    /// Installs that resolved.
    pub installs_completed: u64,
    /// Checkpoints of a span taken.
    pub span_checkpoints: u64,
    /// Live reads of an installed key that a later write had overwritten, after
    /// the install resolved, that agreed with the model.
    pub reads_over_installs: u64,
    /// What became of the installs.
    pub install_outcomes: InstallOutcomes,
    /// Of the installs asked for, range deletes (D-055).
    pub deletes_started: u64,
    /// Bounded seeks during the run, and those that stopped at their limit.
    pub seeks: (u64, u64),
    /// Bounded seeks that walked a recovered engine.
    pub recovery_seeks: u64,
    /// Walks over a range of a recovered engine, and the tables that lay outside the range of one,
    /// each counted once for each walk.
    pub range_walks: (u64, u64),
    /// The whole trace.
    pub records: Vec<TraceRecord>,
    /// The places among the records where a checkpoint was opened beside the store: that log is
    /// another one.
    pub beside: Vec<usize>,
    /// The trace as moirae JSONL.
    pub jsonl: String,
}

impl Report {
    /// The first violation across the epochs, naming the seed and the variant. Last comes the
    /// rule over the whole trace, [`manifests_behind_the_log`](crate::manifests_behind_the_log).
    ///
    /// # Errors
    ///
    /// A message naming the seed, the variant, the epoch and the violated property.
    pub fn check(&self) -> Result<(), String> {
        for (i, epoch) in self.epochs.iter().enumerate() {
            if let Err(violation) = &epoch.verdict {
                return Err(format!(
                    "seed {} {:?} epoch {i}: {violation}",
                    self.seed, self.variant
                ));
            }
        }
        if let Some(refusal) = &self.refused
            && let Err(violation) = &refusal.verdict
        {
            return Err(format!(
                "seed {} {:?} after crash {}: {violation}",
                self.seed, self.variant, refusal.after_crash
            ));
        }
        // D-266
        let own = self.records.iter().enumerate();
        let own = own.filter(|(at, _)| !self.beside.contains(at));
        crate::manifests_behind_the_log(own.map(|(_, record)| record))
            .map_err(|violation| format!("seed {} {:?}: {violation}", self.seed, self.variant))
    }

    /// Whether the trace has an event matching `f`.
    #[must_use]
    pub fn has(&self, f: impl Fn(&TraceEvent) -> bool) -> bool {
        self.records.iter().any(|r| f(&r.event))
    }

    /// How many trace events match `f`.
    #[must_use]
    pub fn count(&self, f: impl Fn(&TraceEvent) -> bool) -> usize {
        self.records.iter().filter(|r| f(&r.event)).count()
    }
}

/// The simulator configuration: every §1.3 fault on, including latency.
#[must_use]
pub fn config(seed: u64, schedule: &Schedule) -> SimConfig {
    let mut config = SimConfig::new(seed);
    config.fs.p_durable = 0.8;
    config.fs.p_bitrot = 0.05;
    config.fs.latency_min = schedule.io_latency.0;
    config.fs.latency_max = schedule.io_latency.1;
    config.poll_budget = 10_000;
    let total = schedule.run_max * (schedule.crashes + 1);
    config.run_length_hint = SimConfig::run_length_hint_for(1, total);
    config
}

/// Where in `all` the time begins of the file that an open finds under the manifest number `m`. `all` is
/// what the run traced before that open, and `last_epoch` where the open before it began, so what the
/// last crash did lies behind `last_epoch`.
///
/// A number is written again once its first file is gone. An open removes the manifests that a
/// fallback abandoned, as orphans. And a crash can take the entry of a manifest that nothing named
/// yet: the open after it finds no such file, and the engine uses the number again (D-282). What the
/// last crash took does not count, since that file is not there: an engine that names a manifest whose
/// entry it has not synced is still seen.
fn since_its_file_began(all: &[&TraceEvent], last_epoch: usize, dir: &Path, m: u64) -> usize {
    let path = manifest::manifest_path(dir, m);
    let gone = all.iter().enumerate().rposition(|(at, event)| match event {
        TraceEvent::OrphanRemoved { path: removed } => *removed == path,
        TraceEvent::DirectoryEntryLost {
            entry,
            op: DirEntryOp::Link,
            ..
        } => at < last_epoch && *entry == path,
        _ => false,
    });
    gone.map_or(0, |gone| gone + 1)
}

/// Whether the file that an open finds under the manifest number `m` was written to the end and
/// synced: an event since its file began says so, or an open before this one has used it.
///
/// A crash can come between a manifest's last write and the event that reports it. The open after it
/// may find the file whole and use it, and `CURRENT` is switched to it then. From there on it is as
/// any other: only a fault on it excuses an open that cannot read it.
fn whole_on_disk(all: &[&TraceEvent], last_epoch: usize, dir: &Path, m: u64) -> bool {
    let since = since_its_file_began(all, last_epoch, dir, m);
    all[since..].iter().any(|event| match event {
        TraceEvent::ManifestWritten { number, .. }
        | TraceEvent::CurrentSwitched { manifest: number } => *number == m,
        _ => false,
    })
}

/// Runs the scenario for `seed` with the default [`Schedule`].
#[must_use]
pub fn run(seed: u64, variant: Variant) -> Report {
    run_with(seed, Schedule::default(), variant)
}

/// Runs the scenario for `seed` with an explicit [`Schedule`].
#[must_use]
pub fn run_with(seed: u64, schedule: Schedule, variant: Variant) -> Report {
    let mut sim = Sim::with_panic_decoder(config(seed, &schedule), &bytes_decoder);
    let node = sim.add_node();
    let mut harness = moirae_sched::stream(seed, "harness");
    let model = SharedModel::default();
    let mut epochs: Vec<Epoch> = Vec::new();
    let mut base = 0;
    let mut epoch_start = 0;
    // The manifests in force that an open has used, in one lineage: how far each covers the log, and the
    // tables that it lists.
    let mut used: BTreeMap<u64, (u64, Vec<u64>)> = BTreeMap::new();
    let mut refused = None;
    let (mut checkpoints_verified, mut checkpoints_damaged) = (0u64, 0u64);
    let mut span_checkpoints_verified = 0u64;
    let mut install_outcomes = InstallOutcomes::default();
    let mut beside = Vec::new();
    for crash in 0..=schedule.crashes {
        let before_open = sim.trace().len();
        let dir = Path::new(DIR);
        let (db, recovery) = match open(&mut sim, node, &schedule, variant) {
            Ok(opened) => opened,
            Err(error) => {
                // A refused store ends the run. The refusal is excused only if a
                // fault explains why CURRENT or the manifest it named could not be
                // read: its content's sync lost, for the switch or one in flight at
                // the crash, or bit rot.
                let records = sim.trace();
                let events: Vec<&TraceEvent> = records[epoch_start..before_open]
                    .iter()
                    .map(|r| &r.event)
                    .collect();
                let all: Vec<&TraceEvent> =
                    records[..before_open].iter().map(|r| &r.event).collect();
                let synced = syncs(&events, dir);
                let refusal = engine::OpenRefused::from_io(&error);
                let named = match refusal {
                    Some(engine::OpenRefused::ManifestUnreadable(n)) => Some(n),
                    Some(engine::OpenRefused::NoIntactManifest { named }) if named > 0 => {
                        Some(named)
                    }
                    _ => None,
                };
                let explained = match named {
                    Some(n) => {
                        synced.manifest_betrayed.contains(&n)
                            || rotted(&all, &manifest::manifest_path(dir, n))
                    }
                    None => {
                        let from = synced
                            .switched
                            .last()
                            .copied()
                            .or_else(|| used.last_key_value().map(|(&n, _)| n));
                        from.is_some_and(|from| synced.current_betrayed.contains(&from))
                            || synced.current_tmp_lost_in_flight
                            || rotted(&all, &manifest::current_path(dir))
                    }
                };
                refused = Some(Refusal {
                    after_crash: crash,
                    reason: error.to_string(),
                    verdict: if refusal.is_none() {
                        Err(format!(
                            "open failed with something other than a refusal: {error}"
                        ))
                    } else if explained {
                        Ok(())
                    } else {
                        Err(format!("open was refused without a fault: {error}"))
                    },
                });
                break;
            }
        };
        let records = sim.trace();
        let events: Vec<&TraceEvent> = records[epoch_start..before_open]
            .iter()
            .map(|r| &r.event)
            .collect();
        let all: Vec<&TraceEvent> = records[..before_open].iter().map(|r| &r.event).collect();
        let segment_first: BTreeMap<u64, u64> = records
            .iter()
            .filter_map(|r| match r.event {
                TraceEvent::WalSegmentOpened { segment, first } => Some((segment, first)),
                _ => None,
            })
            .collect();
        // What the trace says every table holds and every manifest lists: the mirror
        // of flushes and compactions, rebuilt from the whole trace each epoch. A
        // record is present if a table in service holds it or the log replayed it;
        // every other record the tables owed needs an explanation, else it is a
        // violation.
        let (ops_now, installs_now): (Vec<Record>, BTreeMap<u64, InstallRecord>) = {
            let m = lock(&model);
            (m.ops.clone(), m.installs.clone())
        };
        let mut mirror = Mirror::build(&all, &ops_now, &installs_now);
        // What the manifest in force lists comes from the recovery, not the trace: a
        // manifest can be whole on disk without the sync that would have reported it
        // written, as CURRENT can name it without the sync that reports the switch.
        let dropped_numbers: BTreeSet<u64> = recovery.dropped.iter().map(|m| m.number).collect();
        let in_service: Vec<u64> = recovery
            .tables
            .iter()
            .map(|m| m.number)
            .filter(|n| !dropped_numbers.contains(n))
            .collect();
        let last_recovered = recovery.first_seq_end();
        let replayed = (recovery.flushed_seq + 1).max(recovery.wal.first_seq)..=last_recovered;
        // PROPOSED(D-054): an install is in force when the manifest in force is in
        // the lineage of the manifest that made it: its number at or below, and not
        // abandoned by a fallback. Its writes are then the source's keys at its
        // number, held by the tables it added; and the span's writes below it that
        // the tables it took out held are gone, as a compaction's dropped writes are.
        // An install not in force holds no write: its log record holds none.
        // PROPOSED(D-068): an engine that switches an install in parts traces a
        // replacement per part, each over the spans it switched: the install is in
        // force when any part is, and the spans' agreement below says whether every
        // part is.
        let mut in_force: BTreeMap<u64, Vec<&InstallMirror>> = BTreeMap::new();
        for part in mirror
            .installs
            .iter()
            .filter(|i| i.manifest <= recovery.manifest)
        {
            in_force.entry(part.seq).or_default().push(part);
        }
        // A write is present if a table in service holds it or the log replayed its
        // record; a record is present if any of its writes is. An install's writes
        // are never replayed: its record holds none.
        let held_in_service = |key: &Bytes, seq: u64| {
            in_service.iter().any(|t| {
                mirror
                    .tables
                    .get(t)
                    .is_some_and(|t| t.writes.contains(&(key.clone(), seq)))
            })
        };
        // PROPOSED(D-068): the repairs by their own records' numbers, which hold no
        // write: a repair's writes are in its table or nowhere.
        let repair_of: BTreeMap<u64, u64> = installs_now
            .iter()
            .filter_map(|(&seq, install)| install.repair_seq.map(|r| (r, seq)))
            .collect();
        let present_write = |key: &Bytes, seq: u64| {
            (!recovery.wal.records.is_empty()
                && replayed.contains(&seq)
                && !installs_now.contains_key(&seq)
                && !repair_of.contains_key(&seq))
                || held_in_service(key, seq)
        };
        let writes_of = |seq: u64| -> Vec<Bytes> {
            if let Some(install) = installs_now.get(&seq) {
                return if in_force.contains_key(&seq) {
                    install.entries.keys().cloned().collect()
                } else {
                    Vec::new()
                };
            }
            // PROPOSED(D-068): a repair's writes are the install's when it is in force.
            if let Some(install_seq) = repair_of.get(&seq) {
                return match installs_now.get(install_seq) {
                    Some(install) if in_force.contains_key(install_seq) => {
                        install.repair.keys().cloned().collect()
                    }
                    _ => Vec::new(),
                };
            }
            ops_now
                .get(seq as usize - 1)
                .map(|record| effective(record).into_iter().map(|(k, _)| k).collect())
                .unwrap_or_default()
        };
        // A record with no write in it, an install's not in force or holding
        // nothing, has nothing to lose.
        let present = |seq: u64| {
            let writes = writes_of(seq);
            writes.is_empty() || writes.iter().any(|k| present_write(k, seq))
        };
        let compacted_writes: BTreeSet<(Bytes, u64)> = mirror
            .compactions
            .iter()
            .filter(|(manifest, _)| *manifest <= recovery.manifest)
            .flat_map(|(_, dropped)| dropped.iter().cloned())
            .chain(
                in_force
                    .values()
                    .flatten()
                    .flat_map(|i| i.dropped.iter().cloned()),
            )
            .collect();
        let mut verdict = Ok(());
        let synced = syncs(&events, dir);
        // Damage to a table lasts: a table torn at one crash is dropped at every open
        // after, so its lost sync is looked for in the whole trace.
        let mut all_synced = syncs(&all, dir);
        // An open can have used a manifest that no event calls written, for the crash before it came
        // between the last write and the event. What such a one covers and lists is known from that open.
        // Where an event speaks of the file, the event counts.
        // D-282: seed 4832 of the walks over ranges fell back from one.
        for (&number, (covers, tables)) in &used {
            let since = since_its_file_began(&all, epoch_start, dir, number);
            let told = all[since..].iter().any(
                |event| matches!(event, TraceEvent::ManifestWritten { number: told, .. } if *told == number),
            );
            if !told {
                mirror.manifests.insert(number, tables.clone());
                all_synced.manifest_flushed.insert(number, *covers);
            }
        }
        // A fallback used an older manifest than CURRENT should have named. Every
        // step of it must be explained by a fault, or by a write that was in flight
        // at the crash. The manifest CURRENT named could not be used: CURRENT itself
        // unreadable (its content's sync lost, for the switch or one in flight, or
        // bit rot), or the manifest unreadable (its sync lost, bit rot, or its write
        // never synced before the crash, which the trace shows as no record of it
        // written). And each manifest passed over on the way to the one used was
        // rejected for a fault on it or on a table it lists, or because it lists no
        // table. A fallback that used the last manifest switched to lost nothing,
        // since CURRENT named a switch still in flight; only one that went older
        // lost what was flushed since.
        let mut fallback_why: Option<Excuse> = None;
        // PROPOSED(D-054): the manifests a fallback abandoned, numbered above the one
        // it used and at or below the last one switched to, in the lineage the trace
        // mirrors; only what their tables held, and the log they let go, can the
        // fallback have lost.
        let mut abandoned: Vec<u64> = Vec::new();
        if let Some(named) = recovery.fallback_from {
            let from = synced
                .switched
                .last()
                .copied()
                .or_else(|| used.last_key_value().map(|(&n, _)| n))
                .unwrap_or(0);
            let written = |m: u64| whole_on_disk(&all, epoch_start, dir, m);
            let manifest_fault = |m: u64| -> Option<Excuse> {
                if !written(m) || all_synced.manifest_betrayed.contains(&m) {
                    Some(Excuse::LostFsync)
                } else if rotted(&all, &manifest::manifest_path(dir, m)) {
                    Some(Excuse::BitRot)
                } else {
                    None
                }
            };
            let table_fault = |t: u64| -> Option<Excuse> {
                if all_synced.sst_betrayed.contains(&t) || mirror.deleted.contains(&t) {
                    Some(Excuse::LostFsync)
                } else if rotted(&all, &manifest::sst_path(dir, t)) {
                    Some(Excuse::BitRot)
                } else {
                    None
                }
            };
            let named_why = if named == 0 {
                let current_betrayed =
                    synced.current_betrayed.contains(&from) || synced.current_tmp_lost_in_flight;
                if current_betrayed {
                    Some(Excuse::LostFsync)
                } else if rotted(&all, &manifest::current_path(dir)) {
                    Some(Excuse::BitRot)
                } else {
                    None
                }
            } else {
                manifest_fault(named)
            };
            let mut unexplained: Option<String> = None;
            if named_why.is_none() {
                unexplained = Some(if named == 0 {
                    "CURRENT could not be read and no fault touched it".to_owned()
                } else {
                    format!("manifest {named} could not be read and no fault touched it")
                });
            }
            for (m, why) in &recovery.rejected {
                let explained = match why {
                    engine::Rejected::Unreadable => manifest_fault(*m),
                    engine::Rejected::TableMissing(t) | engine::Rejected::TableDamaged(t) => {
                        table_fault(*t)
                    }
                };
                if explained.is_none() && unexplained.is_none() {
                    unexplained = Some(format!(
                        "manifest {m} was passed over as {why:?} and no fault explains it"
                    ));
                }
            }
            if let Some(what) = unexplained
                && recovery.manifest < from
            {
                verdict = Err(format!(
                    "CURRENT named manifest {named} and recovery used {}, but the last switch was to {from}: {what}",
                    recovery.manifest
                ));
            }
            // PROPOSED(D-054): a fallback excuses only a loss it caused, from a fault
            // it is explained by: one that used the last manifest switched to lost
            // nothing, and one that no fault explains is the violation above.
            if recovery.manifest < from
                && let Some(why) = named_why
            {
                fallback_why = Some(why);
                abandoned = mirror
                    .manifests
                    .range(recovery.manifest + 1..=from)
                    .map(|(&n, _)| n)
                    .collect();
            }
        }
        let abandoned_tables: BTreeSet<u64> = abandoned
            .iter()
            .filter_map(|n| mirror.manifests.get(n))
            .flatten()
            .copied()
            .collect();
        // A dropped table: its sync was lost or bit rot hit it. A table the engine
        // deleted and this open found missing is neither: a correct engine deletes
        // a table only once a durable switch stops listing it, and an open that
        // falls back never reports a dropped table, choosing a manifest whose every
        // table is there. So a missing table the trace shows deleted is the bug,
        // whatever faults its contents met, and the reason this open gave is what
        // says it is missing.
        let mut table_why: BTreeMap<u64, Excuse> = BTreeMap::new();
        for meta in &recovery.dropped {
            let path = manifest::sst_path(dir, meta.number);
            let reason = records[before_open..]
                .iter()
                .find_map(|r| match &r.event {
                    TraceEvent::SstDropped { number, reason, .. } if *number == meta.number => {
                        Some(*reason)
                    }
                    _ => None,
                })
                .unwrap_or("?");
            // PROPOSED(D-054): a deleted table found missing is not excused by a
            // fault on its contents.
            let deleted = reason == "missing" && mirror.deleted.contains(&meta.number);
            let why = if deleted {
                None
            } else if all_synced.sst_betrayed.contains(&meta.number) {
                Some(Excuse::LostFsync)
            } else if rotted(&all, &path) {
                Some(Excuse::BitRot)
            } else {
                None
            };
            match why {
                Some(why) => {
                    table_why.insert(meta.number, why);
                }
                None if verdict.is_ok() && deleted => {
                    verdict = Err(format!(
                        "table {} at level {} covering {}..={}, which manifest {} lists, was deleted before its manifest was in force",
                        meta.number, meta.level, meta.first_seq, meta.max_seq, recovery.manifest
                    ));
                }
                None if verdict.is_ok() => {
                    verdict = Err(format!(
                        "table {} at level {} covering {}..={} was dropped ({reason}) without a fault",
                        meta.number, meta.level, meta.first_seq, meta.max_seq
                    ));
                }
                None => {}
            }
        }
        // Every write the tables owed that is not there, with why: dropped by a
        // compaction in the manifest's lineage, in a dropped table, in a table a
        // fallback left behind, or lost before and not brought back. Judged per
        // write, since a batch can lose one key's write to a table and keep
        // another's; a write that no reason explains is a violation even when the
        // rest of its record is there. What was lost before stays lost unless the log
        // brought it back, wherever it lies.
        let (previously_lost, previously_lost_writes) = {
            let m = lock(&model);
            (m.lost.clone(), m.lost_writes.clone())
        };
        let mut excused: BTreeMap<u64, Excuse> = previously_lost
            .iter()
            .filter(|&&seq| !present(seq))
            .map(|&seq| (seq, Excuse::LostFsync))
            .collect();
        // Past the manifest's flushed point, a fallback left tables behind whose
        // records are owed by nothing but explained by it: the log's head among them.
        let owed_through = if fallback_why.is_some() {
            abandoned_tables
                .iter()
                .filter_map(|t| mirror.tables.get(t))
                .filter_map(|t| t.writes.iter().map(|(_, s)| *s).max())
                .max()
                .unwrap_or(0)
                .max(recovery.flushed_seq)
        } else {
            recovery.flushed_seq
        };
        let held_by = |t: &u64, key: &Bytes, seq: u64| {
            mirror
                .tables
                .get(t)
                .is_some_and(|t| t.writes.contains(&(key.clone(), seq)))
        };
        // Why a write at or below the manifest's flushed point is not there, if
        // anything explains it: dropped by a compaction in the manifest's lineage,
        // in a dropped table, in a table a fallback left behind, or lost before and
        // not brought back.
        let why_missing = |key: &Bytes, seq: u64| -> Option<Excuse> {
            if compacted_writes.contains(&(key.clone(), seq)) {
                Some(Excuse::Compacted)
            } else if let Some(why) = table_why
                .iter()
                .find(|(t, _)| held_by(t, key, seq))
                .map(|(_, why)| *why)
            {
                Some(why)
            } else if fallback_why.is_some()
                && abandoned_tables.iter().any(|t| held_by(t, key, seq))
            {
                fallback_why
            } else if previously_lost_writes.contains(&(key.clone(), seq)) {
                Some(Excuse::LostFsync)
            } else {
                None
            }
        };
        // PROPOSED(D-054): where in an install the crash came, from the trace:
        // before a sync of its own record returned; after its replacement was
        // written and traced and before `CURRENT` was switched to the manifest
        // the replacement names; or anywhere else.
        let crash_point = |seq: u64| -> CrashPoint {
            let durable = synced
                .wal
                .iter()
                .any(|&(_, first, up_to, _)| first <= seq && seq <= up_to);
            let written = events
                .iter()
                .position(|e| matches!(e, TraceEvent::SpanInstalled { seq: s, .. } if *s == seq));
            let switched = written.is_some_and(|at| {
                let manifest = match events[at] {
                    TraceEvent::SpanInstalled { manifest, .. } => *manifest,
                    _ => 0,
                };
                events[at..].iter().any(
                    |e| matches!(e, TraceEvent::CurrentSwitched { manifest: m } if *m == manifest),
                )
            });
            if !durable {
                CrashPoint::BeforeRecordDurable
            } else if written.is_some() && !switched {
                CrashPoint::BetweenReplacementAndSwitch
            } else {
                CrashPoint::Otherwise
            }
        };
        // PROPOSED(D-068): the spans of an install agree with each other, and its
        // repair is there exactly when its installed tables are. Judged from what
        // the tables in service and the log's replay hold, before the per-write
        // account below, so a mixture is named as one.
        for (&seq, install) in &installs_now {
            let span_holds = |i: usize, key: &Bytes| install.span_of(key) == Some(i);
            // What of span `i` is as installed: a write the source put there at the
            // install's number. A repair write at its own number is not counted:
            // the repair is judged on its own below, so a repair in service
            // without its tables is named as that, not as a mixture.
            let installed_in = |i: usize| -> Option<(Bytes, u64)> {
                in_service.iter().find_map(|t| {
                    mirror.tables.get(t).and_then(|table| {
                        table
                            .writes
                            .iter()
                            .find(|(key, s)| span_holds(i, key) && *s == seq)
                            .cloned()
                    })
                })
            };
            // What of span `i` is as it was: a write older than the install, in a
            // table in service or replayed by the log.
            let old_in = |i: usize| -> Option<(Bytes, u64)> {
                let held = in_service.iter().find_map(|t| {
                    mirror.tables.get(t).and_then(|table| {
                        table
                            .writes
                            .iter()
                            .find(|(key, s)| span_holds(i, key) && *s < seq)
                            .cloned()
                    })
                });
                held.or_else(|| {
                    if recovery.wal.records.is_empty() {
                        return None;
                    }
                    replayed.clone().filter(|&s| s < seq).find_map(|s| {
                        writes_of(s)
                            .into_iter()
                            .find(|key| span_holds(i, key))
                            .map(|key| (key, s))
                    })
                })
            };
            if install.spans.len() > 1 {
                // By the trace: a span is in force when a replacement in force
                // switched it. The correct engine switches every span in one.
                let switched: Vec<bool> = install
                    .spans
                    .iter()
                    .map(|span| {
                        in_force
                            .get(&seq)
                            .is_some_and(|parts| parts.iter().any(|p| p.spans.contains(span)))
                    })
                    .collect();
                if verdict.is_ok()
                    && let (Some(a), Some(b)) = (
                        switched.iter().position(|&s| s),
                        switched.iter().position(|&s| !s),
                    )
                {
                    let span = |i: usize| describe_spans(&install.spans[i..=i]);
                    verdict = Err(format!(
                        "the install at record {seq} over {} is in force for {} and not for {} (manifest {}): a mixture across its spans",
                        install.describe(),
                        span(a),
                        span(b),
                        recovery.manifest
                    ));
                }
                // By what the tables and the log hold: a write the install put in
                // one span, and a write older than it in another.
                let installed =
                    (0..install.spans.len()).find_map(|i| installed_in(i).map(|w| (i, w)));
                let old = installed.as_ref().and_then(|(a, _)| {
                    (0..install.spans.len())
                        .filter(|i| i != a)
                        .find_map(|i| old_in(i).map(|w| (i, w)))
                });
                if verdict.is_ok()
                    && let (Some((a, (new_key, new_seq))), Some((b, (old_key, old_seq)))) =
                        (installed, old)
                {
                    let span = |i: usize| describe_spans(&install.spans[i..=i]);
                    verdict = Err(format!(
                        "the install at record {seq} over {} left {} as installed (its write of {} at record {new_seq}) and {} as it was (the write of {} at record {old_seq}), manifest {}: a mixture across its spans",
                        install.describe(),
                        span(a),
                        String::from_utf8_lossy(&new_key),
                        span(b),
                        String::from_utf8_lossy(&old_key),
                        recovery.manifest
                    ));
                }
                // Counted only when two spans or more held something to judge,
                // as installed or as they were: an install whose writes lie in one
                // of its spans, or in none, gives the agreement nothing to compare.
                let judged = (0..install.spans.len())
                    .filter(|&i| installed_in(i).is_some() || old_in(i).is_some())
                    .count();
                if seq > base as u64 && judged >= 2 {
                    install_outcomes.spans_judged += 1;
                }
            }
            let Some(repair_seq) = install.repair_seq.filter(|_| !install.repair.is_empty()) else {
                continue;
            };
            if in_force.contains_key(&seq) {
                let missing = install.repair.keys().find(|key| {
                    !present_write(key, repair_seq) && why_missing(key, repair_seq).is_none()
                });
                if verdict.is_ok()
                    && let Some(key) = missing
                {
                    verdict = Err(format!(
                        "the install at record {seq} is in force (manifest {}) but its repair's write of {} at record {repair_seq} is in no table in service and no fault explains it: the installed tables without their repair",
                        recovery.manifest,
                        String::from_utf8_lossy(key)
                    ));
                }
                if seq > base as u64 {
                    install_outcomes.repairs_present += 1;
                }
            } else {
                let held = install
                    .repair
                    .keys()
                    .find(|key| held_in_service(key, repair_seq));
                if verdict.is_ok()
                    && let Some(key) = held
                {
                    verdict = Err(format!(
                        "the install at record {seq} is not in force (manifest {}) but a table in service holds its repair's write of {} at record {repair_seq}: a repair without its tables",
                        recovery.manifest,
                        String::from_utf8_lossy(key)
                    ));
                }
                // Counted only where a repair without its tables could be seen:
                // a crash after the replacement, the repair's table among it, was
                // written and traced, and before `CURRENT` was switched to it.
                if seq > base as u64
                    && !install.applied
                    && crash_point(seq) == CrashPoint::BetweenReplacementAndSwitch
                {
                    install_outcomes.repairs_absent += 1;
                }
            }
        }
        for seq in 1..=owed_through {
            let mut record_why: Option<Excuse> = None;
            for key in writes_of(seq) {
                if present_write(&key, seq) {
                    continue;
                }
                if seq > recovery.flushed_seq {
                    // Owed by nothing but a fallback that left the table behind.
                    if abandoned_tables.iter().any(|t| held_by(t, &key, seq))
                        && let Some(why) = fallback_why
                    {
                        record_why = record_why.or(Some(why));
                    }
                    continue;
                }
                let why = why_missing(&key, seq);
                match why {
                    Some(why) => record_why = record_why.or(Some(why)),
                    None if verdict.is_ok() => {
                        verdict = Err(format!(
                            "the write of {} at record {seq} is in no table manifest {} lists, no compaction dropped it, and no fault explains it",
                            String::from_utf8_lossy(&key),
                            recovery.manifest
                        ));
                    }
                    None => {}
                }
            }
            if !present(seq)
                && let Some(why) = record_why
            {
                excused.insert(seq, why);
            }
        }
        // PROPOSED(D-054): a record holding no write, an install's, is in no table,
        // so no table a fallback left behind speaks for it; but a manifest that
        // covered it let the log segment holding it go, as it let its neighbours'
        // go. Past the manifest in force, up to the furthest any manifest covered,
        // the fallback that explains its neighbours explains it.
        if let Some(why) = fallback_why {
            let covered = abandoned
                .iter()
                .filter_map(|n| all_synced.manifest_flushed.get(n))
                .copied()
                .max()
                .unwrap_or(0)
                .min(ops_now.len() as u64);
            for seq in (recovery.flushed_seq + 1)..=covered {
                if writes_of(seq).is_empty() {
                    excused.entry(seq).or_insert(why);
                }
            }
        }
        // After a missing head the log is discarded: nothing replays, and the state
        // must be the manifest's prefix and nothing else (D-022).
        if verdict.is_ok()
            && let Some((expected, found)) = recovery.wal.head_gap
            && (recovery.replayed > 0 || !recovery.wal.records.is_empty())
        {
            verdict = Err(format!(
                "the log's head was missing (expected record {expected}, found {found}) but {} records were replayed past it",
                recovery.replayed
            ));
        }
        // PROPOSED(D-054): Q2's criterion. A span an install covered comes back as it
        // was or as installed, never a mixture: with the install in force no table in
        // service and no replayed record holds a write of the span older than it, and
        // without it no table in service holds a write it installed. What is there
        // besides is the model's to judge, key by key, below.
        for (&seq, install) in &installs_now {
            let resolved = install.applied;
            // PROPOSED(D-054): every installed table the manifest in force lists
            // carries the install's own number and no other, which is what reads
            // a later write over it; the mirror stamps the number, so only the
            // manifest's record of the table can show it.
            let parts: &[&InstallMirror] = in_force.get(&seq).map_or(&[], Vec::as_slice);
            if verdict.is_ok()
                && let Some(meta) = recovery.tables.iter().find(|m| {
                    parts.iter().any(|p| p.added.contains(&m.number))
                        && (m.first_seq != seq || m.max_seq != seq)
                })
            {
                verdict = Err(format!(
                    "the install at record {seq} is in force (manifest {}) but its table {} carries records {}..={}, not the install's number",
                    recovery.manifest, meta.number, meta.first_seq, meta.max_seq
                ));
            }
            // PROPOSED(D-068): and the repair's table carries the repair's own
            // number, the record after the install's, and no other.
            if verdict.is_ok()
                && let Some((repair_seq, meta)) =
                    parts
                        .iter()
                        .filter_map(|p| p.repair)
                        .find_map(|(repair_seq, table)| {
                            recovery
                                .tables
                                .iter()
                                .find(|m| {
                                    m.number == table
                                        && (m.first_seq != repair_seq || m.max_seq != repair_seq)
                                })
                                .map(|meta| (repair_seq, meta))
                        })
            {
                verdict = Err(format!(
                    "the install at record {seq} is in force (manifest {}) but its repair's table {} carries records {}..={}, not the repair's number {repair_seq}",
                    recovery.manifest, meta.number, meta.first_seq, meta.max_seq
                ));
            }
            if in_force.contains_key(&seq) {
                let stale = in_service.iter().find_map(|t| {
                    mirror.tables.get(t).and_then(|table| {
                        table
                            .writes
                            .iter()
                            .find(|(key, s)| install.covers(key) && *s < seq)
                            .map(|(key, s)| (*t, key.clone(), *s))
                    })
                });
                let replayed_stale = (1..seq).find(|&s| {
                    !recovery.wal.records.is_empty()
                        && replayed.contains(&s)
                        && writes_of(s).iter().any(|key| install.covers(key))
                });
                if verdict.is_ok() {
                    if let Some((table, key, s)) = stale {
                        verdict = Err(format!(
                            "the install at record {seq} is in force (manifest {}) but table {table} still holds the write of {} at record {s}: a mixture",
                            recovery.manifest,
                            String::from_utf8_lossy(&key)
                        ));
                    } else if let Some(s) = replayed_stale {
                        verdict = Err(format!(
                            "the install at record {seq} is in force (manifest {}) but the log replayed record {s}, which writes its span: a mixture",
                            recovery.manifest
                        ));
                    }
                }
                if seq > base as u64 {
                    if resolved {
                        install_outcomes.kept += 1;
                    } else {
                        install_outcomes.crashed_after_switch += 1;
                    }
                }
            } else {
                let installed = install.entries.keys().find(|key| held_in_service(key, seq));
                if verdict.is_ok()
                    && let Some(key) = installed
                {
                    verdict = Err(format!(
                        "the install at record {seq} is not in force (manifest {}) but a table in service holds its write of {}: a mixture",
                        recovery.manifest,
                        String::from_utf8_lossy(key)
                    ));
                }
                if seq > base as u64 {
                    if resolved {
                        install_outcomes.lost_to_a_fault += 1;
                    } else {
                        match crash_point(seq) {
                            CrashPoint::BeforeRecordDurable => {
                                install_outcomes.crashed_before_record_durable += 1;
                            }
                            CrashPoint::BetweenReplacementAndSwitch => {
                                install_outcomes.crashed_between_replacement_and_switch += 1;
                            }
                            CrashPoint::Otherwise => {
                                install_outcomes.crashed_otherwise_before_switch += 1;
                            }
                        }
                    }
                }
            }
        }
        let end = usize::try_from(recovery.flushed_seq.max(last_recovered)).expect("fits");
        // Keys of a span an install in force covers whose newest write is newer than
        // the install: the state check below reads each over the installed version.
        for (&seq, install) in &installs_now {
            if !in_force.contains_key(&seq) {
                continue;
            }
            let later: BTreeSet<Bytes> = ((seq + 1)..=end as u64)
                .flat_map(|s| {
                    writes_of(s)
                        .into_iter()
                        .filter(move |key| install.covers(key) && present_write(key, s))
                })
                .collect();
            install_outcomes.keys_written_after += later.len() as u64;
        }
        {
            let mut m = lock(&model);
            // PROPOSED(D-054): the fold takes an install as made exactly when it is
            // in force.
            for (seq, install) in m.installs.iter_mut() {
                install.applied = in_force.contains_key(seq);
            }
            m.lost = (1..=end as u64).filter(|&seq| !present(seq)).collect();
            m.lost_writes = (1..=end as u64)
                .flat_map(|seq| {
                    writes_of(seq)
                        .into_iter()
                        .filter(move |k| !present_write(k, seq))
                        .map(move |k| (k, seq))
                })
                .collect();
        }

        if crash > 0 {
            let m = lock(&model);
            if verdict.is_ok() {
                let recovered = Recovered {
                    first_seq: recovery.wal.first_seq,
                    records: &recovery.wal.records,
                    stop: recovery.wal.stop,
                    head_gap: recovery.wal.head_gap,
                    covered_stops: &recovery.wal.covered_stops,
                    segment_first: &segment_first,
                    covered_through: recovery.flushed_seq,
                    excused: excused.clone(),
                };
                let (v, e) = check_epoch(&m.log, base, &recovered, &events, &all, dir);
                verdict = v;
                if verdict.is_ok()
                    && let Some(violation) = m.read_violations.first()
                {
                    verdict = Err(violation.clone());
                }
                let mid_flush = unflushed(&events);
                epochs.push(Epoch {
                    recovery: recovery.clone(),
                    appended: m.ops.len(),
                    acked: m.log.acked.iter().filter(|&&a| a).count(),
                    base,
                    mid_flush,
                    excuse: e,
                    verdict: Ok(()),
                    ops: m.ops.clone(),
                    lost: m.lost.iter().copied().collect(),
                });
            } else {
                let mid_flush = unflushed(&events);
                epochs.push(Epoch {
                    recovery: recovery.clone(),
                    appended: m.ops.len(),
                    acked: m.log.acked.iter().filter(|&&a| a).count(),
                    base,
                    mid_flush,
                    excuse: None,
                    verdict: Ok(()),
                    ops: m.ops.clone(),
                    lost: m.lost.iter().copied().collect(),
                });
            }
        }
        // The state after recovery, key by key, against the model folded over what
        // survived. The engine reads tables from disk, so this takes virtual time.
        if let Some(epoch) = epochs.last_mut()
            && verdict.is_ok()
        {
            let expected = {
                let m = lock(&model);
                let n = end.min(m.ops.len());
                m.state_after(n)
            };
            let state = check_state(&mut sim, node, &db, expected, end, schedule.seeks, &model);
            let state = match (state, schedule.ranges) {
                (Ok(()), true) => check_ranges(&mut sim, node, &db, end, &model),
                (state, _) => state,
            };
            if let Err(violation) = state {
                verdict = Err(match recovery.wal.head_gap {
                    Some((expected, found)) => format!(
                        "after a missing head (expected record {expected}, found {found}) the state is not the manifest's prefix: {violation}"
                    ),
                    None => violation,
                });
            }
            epoch.verdict = verdict.clone();
        } else if let Some(epoch) = epochs.last_mut() {
            epoch.verdict = verdict.clone();
        }
        // Every checkpoint taken before the crash opens fresh at its version, unless
        // a fault touched its files, which the crash's bit rot or a lost sync can.
        let pending: Vec<Checkpoint> = std::mem::take(&mut lock(&model).checkpoints);
        for checkpoint in pending {
            // A torn write alone does not count: every file of a checkpoint is synced
            // before the checkpoint completes, so a crash can tear one only if its
            // sync was lost, which `FsyncLost` says, or never made, which is the bug
            // `SpanCheckpointUnsynced` is.
            // PROPOSED(D-054): a torn checkpoint file needs a lost sync to excuse it.
            let touched = all.iter().any(|e| match e {
                TraceEvent::BlockRotted { path, .. } | TraceEvent::FsyncLost { path } => {
                    path.starts_with(&checkpoint.dir)
                }
                _ => false,
            });
            if touched {
                checkpoints_damaged += 1;
                continue;
            }
            let from = sim.trace_len();
            if let Some(epoch) = epochs.last_mut()
                && epoch.verdict.is_ok()
                && let Err(violation) = check_checkpoint(&mut sim, node, &schedule, &checkpoint)
            {
                epoch.verdict = Err(violation);
            }
            let opened = sim.trace().into_iter().enumerate().skip(from);
            let opened = opened.filter(|(_, r)| matches!(r.event, TraceEvent::WalRecovered { .. }));
            beside.extend(opened.map(|(at, _)| at));
            if checkpoint.span {
                span_checkpoints_verified += 1;
            } else {
                checkpoints_verified += 1;
            }
        }
        // What stands above the manifest that this open used is abandoned.
        used.retain(|&number, _| number < recovery.manifest);
        let listed = recovery.tables.iter().map(|meta| meta.number).collect();
        used.insert(recovery.manifest, (recovery.flushed_seq, listed));
        base = end;
        {
            let mut m = lock(&model);
            m.log.appended.truncate(base);
            m.log.acked.truncate(base);
            m.log.sync_requested.truncate(base);
            m.log.acked.iter_mut().for_each(|a| *a = true);
            m.ops.truncate(base);
            m.installs.retain(|&seq, _| seq <= base as u64);
            // PROPOSED(D-068): a repair whose record the log lost goes with it: its
            // install was never in force, and the number is given again.
            m.repairs.retain(|&repair_seq, _| repair_seq <= base as u64);
            for install in m.installs.values_mut() {
                if install.repair_seq.is_some_and(|r| r > base as u64) {
                    install.repair_seq = None;
                    install.repair.clear();
                }
            }
            m.installing = None;
            m.in_flight.clear();
            m.committed = m
                .state_after(base)
                .into_iter()
                .map(|(k, v)| (k, (0, v)))
                .collect();
            m.read_violations.clear();
        }
        epoch_start = before_open;
        if crash == schedule.crashes {
            break;
        }
        spawn_clients(&sim, node, db, &schedule, &model);
        let span = schedule.run_max.saturating_sub(schedule.run_min);
        let extra = Duration::from_nanos(harness.below(span.as_nanos() as u64 + 1));
        sim.run_for(schedule.run_min + extra);
        // PROPOSED(D-054): the crash aimed at an install. On half the epochs anywhere
        // from the moment the next one is asked for to past its end; on the other
        // half from the moment its replacement is written, just before its switch,
        // to past the switch, where a crash decides between the span as it was and
        // as installed.
        if schedule.aim_at_installs {
            let deadline = sim.now() + Duration::from_millis(50);
            let step = Duration::from_micros(50);
            let (found, window) = if harness.below(2) == 0 {
                let started = lock(&model).installs_started;
                while lock(&model).installs_started == started && sim.now() < deadline {
                    sim.run_for(step);
                }
                (
                    lock(&model).installs_started > started,
                    schedule.install_window,
                )
            } else {
                let mut seen = sim.trace_len();
                let mut found = false;
                while !found && sim.now() < deadline {
                    sim.run_for(step);
                    found = sim
                        .trace_from(seen)
                        .iter()
                        .any(|r| matches!(r.event, TraceEvent::SpanInstalled { .. }));
                    seen = sim.trace_len();
                }
                (found, schedule.switch_window)
            };
            if found {
                let window = window.as_nanos() as u64;
                sim.run_for(Duration::from_nanos(harness.below(window + 1)));
                install_outcomes.aimed += 1;
            }
        }
        // Then a few more scheduling steps, so the crash lands between two polls at
        // one instant and not only where every queue has drained.
        sim.run_steps(harness.below(64));
        sim.crash(node);
        sim.restart(node);
    }
    let (reads, scans, batches, unsynced, checkpoints_taken) = {
        let m = lock(&model);
        (m.reads, m.scans, m.batches, m.unsynced, m.checkpoints_taken)
    };
    let (installs_started, installs_completed, span_checkpoints, reads_over_installs) = {
        let m = lock(&model);
        (
            m.installs_started,
            m.installs_completed,
            m.span_checkpoints,
            m.reads_over_installs,
        )
    };
    let reads_unjudged_for_installs = lock(&model).reads_unjudged_for_installs;
    let (deletes_started, seeks, recovery_seeks, range_walks) = {
        let m = lock(&model);
        (
            m.deletes_started,
            (m.seeks, m.seeks_limited),
            m.recovery_seeks,
            m.range_walks,
        )
    };
    Report {
        seed,
        variant,
        epochs,
        refused,
        reads,
        scans,
        batches,
        unsynced,
        checkpoints_taken,
        checkpoints_verified,
        beside,
        span_checkpoints_verified,
        reads_unjudged_for_installs,
        checkpoints_damaged,
        installs_started,
        installs_completed,
        span_checkpoints,
        reads_over_installs,
        install_outcomes,
        deletes_started,
        seeks,
        recovery_seeks,
        range_walks,
        jsonl: sim
            .to_moirae(&Export::new(&bytes_decoder))
            .expect("the engine trace exports to moirae v2"),
        records: sim.trace(),
    }
}

/// The last sequence number the log recovered, or 0.
trait RecoveryEnd {
    fn first_seq_end(&self) -> u64;
}

impl RecoveryEnd for EngineRecovery {
    fn first_seq_end(&self) -> u64 {
        if self.wal.records.is_empty() {
            0
        } else {
            self.wal.first_seq + self.wal.records.len() as u64 - 1
        }
    }
}

/// Memtables rotated in the epoch and not flushed before its crash.
fn unflushed(events: &[&TraceEvent]) -> usize {
    let rotated = events
        .iter()
        .filter(|e| matches!(e, TraceEvent::MemtableRotated { .. }))
        .count();
    let flushed = events
        .iter()
        .filter(|e| matches!(e, TraceEvent::MemtableFlushed { .. }))
        .count();
    rotated.saturating_sub(flushed)
}

type Db = Arc<Engine<SimEnv>>;

/// Where the open task leaves the engine and what it recovered, or the error.
type Opened = Arc<Mutex<Option<std::io::Result<(Db, EngineRecovery)>>>>;

/// Opens the engine on `node` and runs the open to completion.
fn open(
    sim: &mut Sim,
    node: NodeId,
    schedule: &Schedule,
    variant: Variant,
) -> std::io::Result<(Db, EngineRecovery)> {
    open_as(sim, node, swept(schedule, variant))
}

/// The engine that the sweep opens.
fn swept(schedule: &Schedule, variant: Variant) -> EngineConfig {
    EngineConfig {
        dir: PathBuf::from(DIR),
        memtable_bytes: schedule.memtable_bytes,
        // The writers of this sweep do not ask for room.
        full_memtables: 4,
        segment_bytes: schedule.segment_bytes,
        variant,
        // PROPOSED(D-062): the WAL's supersede rule.
        wal_variant: schedule.wal_variant,
        walk_variant: schedule.walk_variant,
        // A missing head is judged by the oracle, so the run goes on past it.
        refuse_log_damage: false,
        allow_head_gap: true,
        allow_manifest_fallback: schedule.allow_manifest_fallback,
        l0_trigger: schedule.l0_trigger,
        l0_after_installs: schedule.l0_after_installs,
        level_base_bytes: schedule.level_base_bytes,
        sst_bytes: schedule.sst_bytes,
        background_compaction: true,
        // D-044: the engine sweep judges every recovery by its oracle
        // and runs on past a loss, so it keeps flushing.
        quiesce_on_loss: false,
    }
}

/// Starts an open of the store on `node`, which leaves its outcome in what this returns.
fn begin_open(sim: &mut Sim, node: NodeId, config: EngineConfig) -> Opened {
    let env = sim.env(node);
    let opened: Opened = Arc::default();
    let o = opened.clone();
    env.clone().spawn("engine-open", async move {
        let opened = Engine::open(env, config)
            .await
            .map(|(db, recovery)| (Arc::new(db), recovery));
        *o.lock().unwrap_or_else(PoisonError::into_inner) = Some(opened);
    });
    opened
}

fn open_as(
    sim: &mut Sim,
    node: NodeId,
    config: EngineConfig,
) -> std::io::Result<(Db, EngineRecovery)> {
    let opened = begin_open(sim, node, config);
    // Recovery reads files, which take time; nothing else is running yet.
    while opened
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .is_none()
    {
        sim.run_for(Duration::from_millis(1));
    }
    opened
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take()
        .expect("the open completed")
}

/// Reads every key of the space and compares with `expected`.
fn check_state(
    sim: &mut Sim,
    node: NodeId,
    db: &Db,
    expected: BTreeMap<Bytes, Value>,
    end: usize,
    seeks: bool,
    model: &SharedModel,
) -> Result<(), String> {
    let env = sim.env(node);
    let model = model.clone();
    let out: Arc<Mutex<Option<Vec<String>>>> = Arc::default();
    let o = out.clone();
    let db = db.clone();
    env.spawn("state-check", async move {
        let mut violations = Vec::new();
        for i in 0..KEYS {
            let key = key(i);
            let got = db.get(&key).await.expect("tables read");
            let want = expected.get(&key).cloned().and_then(Value::live);
            if got != want {
                violations.push(format!(
                    "after recovering through record {end}, key {} holds {got:?} but the model has {want:?}",
                    String::from_utf8_lossy(&key)
                ));
            }
        }
        // And the same through a scan of the whole space.
        let snapshot = db.snapshot();
        let scanned = db
            .scan(&key(0)[..]..&key(KEYS)[..], &snapshot)
            .await
            .expect("tables read");
        let want: Vec<(Bytes, Bytes)> = expected
            .iter()
            .filter_map(|(k, v)| v.clone().live().map(|v| (k.clone(), v)))
            .collect();
        if scanned != want {
            violations.push(format!(
                "after recovering through record {end}, a scan at version {} saw {} keys but the model has {}",
                snapshot.version(),
                scanned.len(),
                want.len()
            ));
        }
        // PROPOSED(D-055): and walked by bounded seeks of three keys, each starting
        // just past the last key the one before returned.
        if seeks {
            let mut walked: Vec<(Bytes, Bytes)> = Vec::new();
            let mut from = key(0);
            loop {
                let page = db
                    .seek(&from[..]..&key(KEYS)[..], 3, &snapshot)
                    .await
                    .expect("tables read");
                lock(&model).recovery_seeks += 1;
                let Some((last, _)) = page.last() else {
                    break;
                };
                // A page that ends before the key that it was asked from is wrong, and the walk that
                // goes on behind it comes by the same keys for ever.
                // D-282
                if *last < from {
                    violations.push(format!(
                        "after recovering through record {end}, a seek of three from {from:?} at version {} \
                         went back to {last:?}",
                        snapshot.version(),
                    ));
                    break;
                }
                let mut next = last.to_vec();
                next.push(0);
                from = Bytes::from(next);
                let full = page.len() == 3;
                walked.extend(page);
                if !full {
                    break;
                }
            }
            if walked != want {
                violations.push(format!(
                    "after recovering through record {end}, seeks of three at version {} walked {} keys but the model has {}",
                    snapshot.version(),
                    walked.len(),
                    want.len()
                ));
            }
        }
        *o.lock().unwrap_or_else(PoisonError::into_inner) = Some(violations);
    });
    while out.lock().unwrap_or_else(PoisonError::into_inner).is_none() {
        sim.run_for(Duration::from_millis(1));
    }
    let violations = out
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take()
        .expect("the check completed");
    violations.into_iter().next().map_or(Ok(()), Err)
}

/// A walk from `from` to below `to`, with the number of the write that each value is of.
async fn numbered(
    db: &Engine<SimEnv>,
    from: &Bytes,
    to: &Bytes,
    snapshot: &engine::Snapshot<SimEnv>,
) -> Vec<(Bytes, u64, Bytes)> {
    let found = db.scan_numbered(&from[..]..&to[..], snapshot).await;
    found.expect("tables read")
}

/// Walks the recovered engine over ranges that begin at every key, and compares each answer, the
/// writes' numbers included, with that part of the walk over all the keys. That one enters every
/// table, since each holds a key of the space, and [`check_state`] has compared it with the model.
// D-282
fn check_ranges(
    sim: &mut Sim,
    node: NodeId,
    db: &Db,
    end: usize,
    model: &SharedModel,
) -> Result<(), String> {
    /// How many keys a range is long, from each key on.
    const LONG: [u64; 5] = [1, 2, 5, 13, KEYS];
    let env = sim.env(node);
    let (db, model) = (db.clone(), model.clone());
    let out: Arc<Mutex<Option<Result<(), String>>>> = Arc::default();
    let told = out.clone();
    env.spawn("recovery-ranges", async move {
        let check = async {
            let snapshot = db.snapshot();
            let whole = numbered(&db, &key(0), &key(KEYS), &snapshot).await;
            let tables = db.levels().concat();
            for (lo, long) in (0..KEYS).flat_map(|lo| LONG.map(|long| (lo, long))) {
                let (from, to) = (key(lo), key((lo + long).min(KEYS)));
                let mut want = whole.clone();
                want.retain(|(user, ..)| from <= *user && *user < to);
                let walked = numbered(&db, &from, &to, &snapshot).await;
                let sought = db.seek(&from[..]..&to[..], 2, &snapshot).await;
                let sought = sought.expect("tables read");
                let first_two = want.iter().take(2).map(|(user, _, value)| (user, value));
                if walked != want || !sought.iter().map(|(user, value)| (user, value)).eq(first_two) {
                    return Err(format!(
                        "after recovering through record {end}, a walk from {from:?} to {to:?} found {} keys and a seek of two {}, where the walk over all keys has {}",
                        walked.len(),
                        sought.len(),
                        want.len()
                    ));
                }
                let outside = |t: &&manifest::SstMeta| t.last_key < from || t.first_key >= to;
                let mut m = lock(&model);
                m.range_walks.0 += 1;
                m.range_walks.1 += tables.iter().filter(outside).count() as u64;
            }
            Ok(())
        };
        let found = check.await;
        *told.lock().unwrap_or_else(PoisonError::into_inner) = Some(found);
    });
    loop {
        sim.run_for(Duration::from_millis(1));
        if let Some(found) = out.lock().unwrap_or_else(PoisonError::into_inner).take() {
            return found;
        }
    }
}

/// Opens `checkpoint`'s directory as a fresh store and compares every key and a
/// scan with what the model says it holds.
fn check_checkpoint(
    sim: &mut Sim,
    node: NodeId,
    schedule: &Schedule,
    checkpoint: &Checkpoint,
) -> Result<(), String> {
    let env = sim.env(node);
    let out: Arc<Mutex<Option<Result<(), String>>>> = Arc::default();
    let o = out.clone();
    let checkpoint = checkpoint.clone();
    let config = EngineConfig {
        dir: checkpoint.dir.clone(),
        memtable_bytes: schedule.memtable_bytes,
        // The writers of this sweep do not ask for room.
        full_memtables: 4,
        segment_bytes: schedule.segment_bytes,
        variant: Variant::Correct,
        wal_variant: wal::Variant::Correct,
        // The run's own: what this open reads takes the run's time.
        walk_variant: schedule.walk_variant,
        refuse_log_damage: false,
        allow_head_gap: false,
        allow_manifest_fallback: false,
        l0_trigger: schedule.l0_trigger,
        l0_after_installs: schedule.l0_after_installs,
        level_base_bytes: schedule.level_base_bytes,
        sst_bytes: schedule.sst_bytes,
        background_compaction: false,
        // D-044: a checkpoint is opened to be read, not written to.
        quiesce_on_loss: false,
    };
    env.clone().spawn("checkpoint-check", async move {
        let result = async {
            let (db, recovery) = Engine::open(env, config).await.map_err(|e| {
                format!(
                    "checkpoint {} at version {} does not open: {e}",
                    checkpoint.dir.display(),
                    checkpoint.version
                )
            })?;
            if !recovery.dropped.is_empty() || recovery.replayed != 0 {
                return Err(format!(
                    "checkpoint {} at version {} opened with {} tables dropped and {} records replayed",
                    checkpoint.dir.display(),
                    checkpoint.version,
                    recovery.dropped.len(),
                    recovery.replayed
                ));
            }
            for i in 0..KEYS {
                let key = key(i);
                let got = db.get(&key).await.expect("tables read");
                let want = checkpoint.expected.get(&key).cloned().and_then(Value::live);
                if got != want {
                    return Err(format!(
                        "checkpoint {} at version {}: key {} holds {got:?} but the model has {want:?}",
                        checkpoint.dir.display(),
                        checkpoint.version,
                        String::from_utf8_lossy(&key)
                    ));
                }
            }
            let snapshot = db.snapshot();
            let scanned = db
                .scan(&key(0)[..]..&key(KEYS)[..], &snapshot)
                .await
                .expect("tables read");
            let want: Vec<(Bytes, Bytes)> = checkpoint
                .expected
                .iter()
                .filter_map(|(k, v)| v.clone().live().map(|v| (k.clone(), v)))
                .collect();
            if scanned != want {
                return Err(format!(
                    "checkpoint {} at version {}: a scan saw {} keys but the model has {}",
                    checkpoint.dir.display(),
                    checkpoint.version,
                    scanned.len(),
                    want.len()
                ));
            }
            Ok(())
        }
        .await;
        *o.lock().unwrap_or_else(PoisonError::into_inner) = Some(result);
    });
    while out.lock().unwrap_or_else(PoisonError::into_inner).is_none() {
        sim.run_for(Duration::from_millis(1));
    }
    out.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take()
        .expect("the check completed")
}

/// Spans of the key space by key number, each `(lo, hi)` the span `k{lo}..k{hi}`,
/// sorted and disjoint.
// PROPOSED(D-068): an install covers several spans.
type KeySpans = Vec<(u64, u64)>;

/// The spans as keys.
fn span_keys(spans: &[(u64, u64)]) -> Vec<(Bytes, Bytes)> {
    spans.iter().map(|&(lo, hi)| (key(lo), key(hi))).collect()
}

/// The spans as the engine takes them.
fn span_ranges(spans: &[(u64, u64)]) -> Vec<std::ops::Range<Bytes>> {
    spans.iter().map(|&(lo, hi)| key(lo)..key(hi)).collect()
}

/// Every key number the spans hold, in order.
fn span_members(spans: &[(u64, u64)]) -> impl Iterator<Item = u64> + '_ {
    spans.iter().flat_map(|&(lo, hi)| lo..hi)
}

/// Two spans, or three one time in three, sorted and disjoint, as a range's Raft
/// state and its user keys lie apart (D-066): the key space cut into as many equal
/// slices, and in each a span of one to eight keys.
// PROPOSED(D-068): every install and delete covers two spans or more.
fn draw_spans(env: &SimEnv) -> KeySpans {
    let count = 2 + u64::from(env.rng().below(3) == 0);
    let slice = KEYS / count;
    (0..count)
        .map(|j| {
            let base = j * slice;
            let lo = base + env.rng().below(slice);
            let hi = (lo + 1 + env.rng().below(8)).min(base + slice);
            (lo, hi)
        })
        .collect()
}

/// A repair of one to four writes to keys of the spans, one in three a delete: the
/// receiver's own writes, carried in the install's switch (D-066). The batch, and
/// its last write per key.
// PROPOSED(D-068): every install carries a repair.
fn draw_repair(
    env: &SimEnv,
    spans: &[(u64, u64)],
    value_max: u64,
) -> (WriteBatch, BTreeMap<Bytes, Value>) {
    let members: Vec<u64> = span_members(spans).collect();
    let mut batch = WriteBatch::new();
    let mut last = BTreeMap::new();
    for _ in 0..1 + env.rng().below(4) {
        let index = usize::try_from(env.rng().below(members.len() as u64)).expect("fits");
        let k = key(members[index]);
        let value = if env.rng().below(3) == 0 {
            batch.delete(k.clone());
            Value::Tombstone
        } else {
            let len = usize::try_from(env.rng().below(value_max + 1)).expect("fits");
            let mut bytes = vec![0u8; len];
            env.rng().fill_bytes(&mut bytes);
            let bytes = Bytes::from(bytes);
            batch.put(k.clone(), bytes.clone());
            Value::Live(bytes)
        };
        last.insert(k, value);
    }
    (batch, last)
}

/// Installs the checkpoint in `dir` over `spans` of `db` with `repair`, recording it
/// in the model as it is asked for and as it resolves. False when it could not be
/// made, with the violation recorded.
// PROPOSED(D-054): the live install's crash test.
// PROPOSED(D-068): over several spans, with a repair.
async fn install_from(
    db: &Db,
    model: &SharedModel,
    dir: &Path,
    spans: &[(u64, u64)],
    entries: BTreeMap<Bytes, Bytes>,
    repair: (WriteBatch, BTreeMap<Bytes, Value>),
) -> bool {
    let source = match db.open_span_source(dir).await {
        Ok(source) => source,
        Err(error) => {
            lock(model).read_violations.push(format!(
                "the span checkpoint in {} does not read back to install: {error}",
                dir.display()
            ));
            return false;
        }
    };
    let (batch, repair) = repair;
    let install = db.install_spans(span_ranges(spans), source, batch);
    let Some(seq) = install.seq() else {
        lock(model).read_violations.push(format!(
            "an install of {} was refused at once",
            describe_spans(&span_keys(spans))
        ));
        return false;
    };
    begin_install(
        model,
        seq,
        install.repair_seq(),
        spans,
        entries,
        repair,
        false,
    );
    if let Err(error) = install.await {
        lock(model)
            .read_violations
            .push(format!("the install at record {seq} failed: {error}"));
        return false;
    }
    end_install(model, seq, spans);
    true
}

/// A store further along than the live engine, written into `dir` in the engine's
/// own formats, as a checkpoint of `spans` from a range's leader would be: one table
/// at level 0 holding a put of most of the spans' keys, every one numbered above
/// `live`, the newest version the live engine had applied, then its manifest and
/// `CURRENT`, each synced in that order. The live keys it holds, or `None` if a
/// write failed.
///
/// A second engine is not opened for it: on the node under test its log, table and
/// manifest events would reach the trace the oracle reads by segment, table and
/// manifest number, with nothing to say they were another directory's. The
/// storage crate's own test installs from a second engine.
// PROPOSED(D-054): the installed sequence numbers are the install's.
async fn store_further_along(
    env: &SimEnv,
    schedule: &Schedule,
    live: u64,
    spans: &[(u64, u64)],
    dir: &Path,
    model: &SharedModel,
) -> Option<BTreeMap<Bytes, Bytes>> {
    let fs = env.fs();
    fs.create_dir_all(dir).await.ok()?;
    let first = live + 1 + env.rng().below(256);
    let mut seq = first;
    let mut entries = BTreeMap::new();
    let mut writer = SstWriter::new();
    for i in span_members(spans) {
        if env.rng().below(4) == 0 {
            continue;
        }
        let len = usize::try_from(env.rng().below(schedule.value_max + 1)).expect("fits");
        let mut bytes = vec![0u8; len];
        env.rng().fill_bytes(&mut bytes);
        let value = Bytes::from(bytes);
        writer.add(&key(i), seq, &Value::Live(value.clone()));
        entries.insert(key(i), value);
        seq += 1;
    }
    let mut ssts = Vec::new();
    if let (Some((first_key, last_key)), Some((first_seq, max_seq))) =
        (writer.key_range(), writer.seq_range())
    {
        let count = writer.entries();
        let bytes = writer.finish();
        let len = bytes.len() as u64;
        write_synced(fs, &manifest::sst_path(dir, 1), bytes).await?;
        ssts.push(manifest::SstMeta {
            number: 1,
            level: 0,
            first_seq,
            max_seq,
            entries: count,
            bytes: len,
            first_key,
            last_key,
        });
    }
    let version = seq - 1;
    let store = manifest::Manifest {
        number: 1,
        next_sst: 2,
        flushed_seq: version,
        ssts,
    };
    write_synced(fs, &manifest::manifest_path(dir, 1), store.encode()).await?;
    write_synced(
        fs,
        &manifest::current_tmp_path(dir),
        manifest::encode_current(1),
    )
    .await?;
    fs.rename(
        &manifest::current_tmp_path(dir),
        &manifest::current_path(dir),
    )
    .await
    .ok()?;
    fs.sync_dir(dir).await.ok()?;
    lock(model).checkpoints.push(Checkpoint {
        dir: dir.to_path_buf(),
        version,
        expected: entries
            .iter()
            .map(|(k, v)| (k.clone(), Value::Live(v.clone())))
            .collect(),
        span: true,
    });
    Some(entries)
}

/// Writes `bytes` as a new file at `path` and syncs it.
async fn write_synced(fs: &<SimEnv as Environment>::Fs, path: &Path, bytes: Bytes) -> Option<()> {
    let file = fs
        .open(path, OpenOptions::new().write(true).create_new(true))
        .await
        .ok()?;
    file.write_at(0, bytes).await.ok()?;
    file.sync().await.ok()
}

/// Records an install or a range delete of `spans` numbered `seq` as it is asked
/// for: its record, which holds no write, its repair's record after it, which holds
/// none either, what it installs and the repair it carries, and its keys in flight
/// until it resolves.
// PROPOSED(D-054): the live install's crash test.
// PROPOSED(D-068): over several spans, with a repair.
fn begin_install(
    model: &SharedModel,
    seq: u64,
    repair_seq: Option<u64>,
    spans: &[(u64, u64)],
    entries: BTreeMap<Bytes, Bytes>,
    repair: BTreeMap<Bytes, Value>,
    delete: bool,
) {
    let mut m = lock(model);
    for number in std::iter::once(seq).chain(repair_seq) {
        m.log.appended.push(engine::encode_batch(&[]));
        m.log.acked.push(false);
        m.log.sync_requested.push(true);
        m.ops.push(Vec::new());
        assert_eq!(
            m.ops.len() as u64,
            number,
            "the model and the log number the install and its repair alike"
        );
    }
    if let Some(repair_seq) = repair_seq {
        m.repairs.insert(repair_seq, seq);
    }
    m.installs.insert(
        seq,
        InstallRecord {
            spans: span_keys(spans),
            entries,
            repair_seq,
            repair,
            applied: false,
        },
    );
    m.installing = Some(span_keys(spans));
    m.installs_started += 1;
    m.deletes_started += u64::from(delete);
    for i in span_members(spans) {
        *m.in_flight.entry(key(i)).or_default() += 1;
    }
}

/// Records that the install numbered `seq` resolved: acknowledged, made, its keys
/// newer than every write numbered below it, and its repair's writes newer still.
// PROPOSED(D-054): the live install's crash test.
// PROPOSED(D-068): over several spans, with a repair.
fn end_install(model: &SharedModel, seq: u64, spans: &[(u64, u64)]) {
    let mut m = lock(model);
    let (entries, repair_seq, repair) =
        m.installs
            .get_mut(&seq)
            .map_or_else(Default::default, |install| {
                install.applied = true;
                (
                    install.entries.clone(),
                    install.repair_seq,
                    install.repair.clone(),
                )
            });
    for number in std::iter::once(seq).chain(repair_seq) {
        if let Some(acked) = m.log.acked.get_mut(number as usize - 1) {
            *acked = true;
        }
    }
    for i in span_members(spans) {
        let k = key(i);
        if let Some(n) = m.in_flight.get_mut(&k) {
            *n -= 1;
        }
        let newer = m.committed.get(&k).is_none_or(|(s, _)| *s < seq);
        if newer {
            let value = entries
                .get(&k)
                .map_or(Value::Tombstone, |v| Value::Live(v.clone()));
            m.committed.insert(k, (seq, value));
        }
    }
    if let Some(repair_seq) = repair_seq {
        for (k, value) in repair {
            let newer = m.committed.get(&k).is_none_or(|(s, _)| *s < repair_seq);
            if newer {
                m.committed.insert(k, (repair_seq, value));
            }
        }
    }
    m.installing = None;
    m.installs_completed += 1;
}

/// Starts the writers and readers; they run until the crash.
fn spawn_clients(sim: &Sim, node: NodeId, db: Db, schedule: &Schedule, model: &SharedModel) {
    let (value_max, gap_max_us) = (schedule.value_max, schedule.gap_max_us);
    for _ in 0..schedule.writers {
        let (env, db, model) = (sim.env(node), db.clone(), model.clone());
        env.clone().spawn("writer", async move {
            loop {
                // One write in four is a batch of up to four, keys repeating; one in
                // four asks for no sync (D-024).
                let count = if env.rng().below(4) == 0 {
                    1 + env.rng().below(4)
                } else {
                    1
                };
                let sync = env.rng().below(4) != 0;
                let mut record: Record = Vec::new();
                let mut batch = WriteBatch::new();
                for _ in 0..count {
                    let key = key(env.rng().below(KEYS));
                    let value = if env.rng().below(10) < 3 {
                        Value::Tombstone
                    } else {
                        let len = usize::try_from(env.rng().below(value_max + 1)).expect("fits");
                        let mut bytes = vec![0u8; len];
                        env.rng().fill_bytes(&mut bytes);
                        Value::Live(Bytes::from(bytes))
                    };
                    match &value {
                        Value::Live(bytes) => batch.put(key.clone(), bytes.clone()),
                        Value::Tombstone => batch.delete(key.clone()),
                    };
                    record.push((key, value));
                }
                let write = db.write(batch, sync);
                let keys: BTreeSet<Bytes> = record.iter().map(|(k, _)| k.clone()).collect();
                {
                    let mut m = lock(&model);
                    m.log.appended.push(engine::encode_batch(&record));
                    m.log.acked.push(false);
                    m.log.sync_requested.push(sync);
                    m.ops.push(record.clone());
                    m.batches += u64::from(count > 1);
                    m.unsynced += u64::from(!sync);
                    assert_eq!(
                        m.ops.len() as u64,
                        write.seq(),
                        "the model and the log number writes alike"
                    );
                    for key in &keys {
                        *m.in_flight.entry(key.clone()).or_default() += 1;
                    }
                }
                match write.await {
                    Ok(seq) => {
                        let mut m = lock(&model);
                        if let Some(acked) = m.log.acked.get_mut(seq as usize - 1) {
                            *acked = true;
                        }
                        for key in &keys {
                            if let Some(n) = m.in_flight.get_mut(key) {
                                *n -= 1;
                            }
                        }
                        for (key, value) in effective(&record) {
                            let newer = m.committed.get(&key).is_none_or(|(s, _)| *s < seq);
                            if newer {
                                m.committed.insert(key, (seq, value));
                            }
                        }
                    }
                    Err(_) => return,
                }
                let gap = env.rng().below(gap_max_us + 1);
                env.clock().sleep(Duration::from_micros(gap)).await;
            }
        });
    }
    // One task takes checkpoints now and then, into a directory of its own each,
    // and records what each must hold: the model's state at the version the engine
    // reports, which nothing after can change.
    {
        let (env, db, model) = (sim.env(node), db.clone(), model.clone());
        env.clone().spawn("checkpointer", async move {
            loop {
                let gap = 2000 + env.rng().below(6000);
                env.clock().sleep(Duration::from_micros(gap)).await;
                let n = lock(&model).checkpoints_taken;
                let dir = PathBuf::from(format!("/ckpt/{n:04}"));
                lock(&model).checkpoints_taken += 1;
                let Ok(info) = db.checkpoint(&dir).await else {
                    return;
                };
                let mut m = lock(&model);
                let version = usize::try_from(info.version).expect("fits");
                let expected = m.state_after(version.min(m.ops.len()));
                m.checkpoints.push(Checkpoint {
                    dir,
                    version: info.version,
                    expected,
                    span: false,
                });
            }
        });
    }
    // PROPOSED(D-054): one task checkpoints a random span now and then and installs
    // the checkpoint over the span a little later, while the writers go on writing
    // every key: the install rolls the span back to the checkpoint, and every write
    // after the install's number is newer than it.
    // PROPOSED(D-055): the same task deletes spans, when the schedule asks for it.
    // PROPOSED(D-068): each install and delete covers two or three spans at once,
    // and each install carries a repair.
    if schedule.installs || schedule.range_deletes {
        let (installs, range_deletes) = (schedule.installs, schedule.range_deletes);
        let schedule = *schedule;
        let (env, db, model) = (sim.env(node), db.clone(), model.clone());
        env.clone().spawn("installer", async move {
            loop {
                let gap = 1000 + env.rng().below(4000);
                env.clock().sleep(Duration::from_micros(gap)).await;
                let spans = draw_spans(&env);
                let keys = span_keys(&spans);
                let delete = match (installs, range_deletes) {
                    (true, true) => env.rng().below(3) == 0,
                    (false, true) => true,
                    _ => false,
                };
                if delete {
                    let removal = db.delete_ranges(span_ranges(&spans));
                    let Some(seq) = removal.seq() else {
                        lock(&model).read_violations.push(format!(
                            "a range delete of {} was refused at once",
                            describe_spans(&keys)
                        ));
                        return;
                    };
                    begin_install(
                        &model,
                        seq,
                        None,
                        &spans,
                        BTreeMap::new(),
                        BTreeMap::new(),
                        true,
                    );
                    if let Err(error) = removal.await {
                        lock(&model)
                            .read_violations
                            .push(format!("the range delete at record {seq} failed: {error}"));
                        return;
                    }
                    end_install(&model, seq, &spans);
                    continue;
                }
                let n = {
                    let mut m = lock(&model);
                    m.span_checkpoints += 1;
                    m.span_checkpoints - 1
                };
                let dir = PathBuf::from(format!("/stage/{n:04}"));
                // PROPOSED(D-054): one source in two is a store further along than
                // the live engine, as a range's snapshot from a leader is: its
                // numbers are above every number the live engine had given, so an
                // install that kept them would hide the writes that follow it.
                if env.rng().below(2) == 0 {
                    let live = db.snapshot().version();
                    let Some(entries) =
                        store_further_along(&env, &schedule, live, &spans, &dir, &model).await
                    else {
                        return;
                    };
                    let gap = 500 + env.rng().below(3000);
                    env.clock().sleep(Duration::from_micros(gap)).await;
                    let repair = draw_repair(&env, &spans, schedule.value_max);
                    if !install_from(&db, &model, &dir, &spans, entries, repair).await {
                        return;
                    }
                    continue;
                }
                // PROPOSED(D-068): every span of the install checkpointed at one
                // version.
                let ranges: Vec<std::ops::Range<&[u8]>> = keys
                    .iter()
                    .map(|(start, end)| &start[..]..&end[..])
                    .collect();
                let Ok(info) = db.checkpoint_spans(&ranges, &dir).await else {
                    return;
                };
                let in_spans = |k: &Bytes| keys.iter().any(|(start, end)| start <= k && k < end);
                let entries: BTreeMap<Bytes, Bytes> = {
                    let mut m = lock(&model);
                    let version = usize::try_from(info.version).expect("fits");
                    let expected: BTreeMap<Bytes, Value> = m
                        .state_after(version.min(m.ops.len()))
                        .into_iter()
                        .filter(|(k, _)| in_spans(k))
                        .collect();
                    m.checkpoints.push(Checkpoint {
                        dir: dir.clone(),
                        version: info.version,
                        expected: expected.clone(),
                        span: true,
                    });
                    expected
                        .into_iter()
                        .filter_map(|(k, v)| v.live().map(|v| (k, v)))
                        .collect()
                };
                let gap = 500 + env.rng().below(3000);
                env.clock().sleep(Duration::from_micros(gap)).await;
                let repair = draw_repair(&env, &spans, schedule.value_max);
                if !install_from(&db, &model, &dir, &spans, entries, repair).await {
                    return;
                }
            }
        });
    }
    let seeks = schedule.seeks;
    for _ in 0..schedule.readers {
        let (env, db, model) = (sim.env(node), db.clone(), model.clone());
        env.clone().spawn("reader", async move {
            loop {
                // Every other read is a scan at a snapshot: the engine's version pins
                // exactly which ops the model folds, so the answer is exact.
                if env.rng().below(2) == 0 {
                    // PROPOSED(D-055): with seeks on, half of those are bounded seeks
                    // of one to six keys, which must be the first keys the scan
                    // would have returned.
                    let limit = if seeks && env.rng().below(2) == 0 {
                        Some(usize::try_from(1 + env.rng().below(6)).expect("fits"))
                    } else {
                        None
                    };
                    let lo = env.rng().below(KEYS);
                    let hi = lo + env.rng().below(KEYS - lo + 1);
                    let snapshot = db.snapshot();
                    // PROPOSED(D-054): the span of an install in progress is left out
                    // of the comparison: it is the old span until the switch and the
                    // installed one after, and the model learns which when it
                    // resolves.
                    let installing = lock(&model).installing.clone();
                    let judged = |k: &Bytes| {
                        installing.as_ref().is_none_or(|spans| {
                            !spans.iter().any(|(start, end)| start <= k && k < end)
                        })
                    };
                    let mut want: Vec<(Bytes, Bytes)> = {
                        let m = lock(&model);
                        let n = usize::try_from(snapshot.version()).expect("fits");
                        m.state_after(n.min(m.ops.len()))
                            .into_iter()
                            .filter(|(k, _)| *k >= key(lo) && *k < key(hi))
                            .filter_map(|(k, v)| v.live().map(|v| (k, v)))
                            .collect()
                    };
                    let got: Vec<(Bytes, Bytes)> = match limit {
                        None => db.scan(&key(lo)[..]..&key(hi)[..], &snapshot).await,
                        Some(limit) => {
                            let got = db.seek(&key(lo)[..]..&key(hi)[..], limit, &snapshot).await;
                            want.truncate(limit);
                            got
                        }
                    }
                    .expect("tables read");
                    // A seek whose first keys include the span of an install in
                    // progress is not judged at all: which keys fill its limit
                    // depends on the span.
                    let span_touched = installing.is_some() && got.iter().chain(&want).any(|(k, _)| !judged(k));
                    let skip = limit.is_some() && span_touched;
                    let got: Vec<(Bytes, Bytes)> = got.into_iter().filter(|(k, _)| judged(k)).collect();
                    let want: Vec<(Bytes, Bytes)> = want.into_iter().filter(|(k, _)| judged(k)).collect();
                    {
                        let mut m = lock(&model);
                        m.reads += 1;
                        m.reads_unjudged_for_installs += u64::from(span_touched);
                        if let Some(limit) = limit {
                            m.seeks += 1;
                            m.seeks_limited += u64::from(got.len() == limit);
                        } else {
                            m.scans += 1;
                        }
                        if got != want && !skip {
                            m.read_violations.push(format!(
                                "{} of k{lo:02}..k{hi:02} at version {} saw {} keys but the model has {}: {:?} against {:?}",
                                limit.map_or_else(|| "scan".to_owned(), |l| format!("seek of {l}")),
                                snapshot.version(),
                                got.len(),
                                want.len(),
                                got.iter().map(|(k, _)| String::from_utf8_lossy(k).into_owned()).collect::<Vec<_>>(),
                                want.iter().map(|(k, _)| String::from_utf8_lossy(k).into_owned()).collect::<Vec<_>>()
                            ));
                        }
                    }
                    drop(snapshot);
                    let gap = env.rng().below(gap_max_us + 1);
                    env.clock().sleep(Duration::from_micros(gap)).await;
                    continue;
                }
                let key = key(env.rng().below(KEYS));
                let expected = {
                    let mut m = lock(&model);
                    if m.in_flight.get(&key).is_some_and(|&n| n > 0) {
                        let installing = m.installing.as_ref().is_some_and(|spans| {
                            spans.iter().any(|(start, end)| *start <= key && key < *end)
                        });
                        m.reads_unjudged_for_installs += u64::from(installing);
                        None
                    } else {
                        Some(m.committed.get(&key).cloned().and_then(|(_, v)| v.live()))
                    }
                };
                if let Some(want) = expected {
                    let got = db.get(&key).await.expect("tables read");
                    let mut m = lock(&model);
                    m.reads += 1;
                    // A write acknowledged while the read was on its way is not a
                    // disagreement: the read sees before or after it.
                    let now = m.committed.get(&key).cloned().and_then(|(_, v)| v.live());
                    let in_flight = m.in_flight.get(&key).is_some_and(|&n| n > 0);
                    if got != want && got != now && !in_flight {
                        m.read_violations.push(format!(
                            "live read of {} saw {got:?} but the model has {want:?}",
                            String::from_utf8_lossy(&key)
                        ));
                    } else if got == want {
                        // PROPOSED(D-054): a read of a key written after an install
                        // that covered it, read over the installed version.
                        let newest = m.committed.get(&key).map_or(0, |(s, _)| *s);
                        let over = m
                            .installs
                            .iter()
                            .any(|(&s, i)| i.applied && i.covers(&key) && s < newest);
                        m.reads_over_installs += u64::from(over);
                    }
                }
                let gap = env.rng().below(gap_max_us + 1);
                env.clock().sleep(Duration::from_micros(gap)).await;
            }
        });
    }
}

/// Opens the store as [`open_as`] does, a step at a time, and looks at the disk when the open has
/// removed its first file: the manifest that `CURRENT` names there, where a crash would find it.
// D-275
fn open_watched(
    sim: &mut Sim,
    node: NodeId,
    config: EngineConfig,
) -> (std::io::Result<(Db, EngineRecovery)>, Option<Option<u64>>) {
    let opened = begin_open(sim, node, config);
    let (mut seen, mut at_the_first) = (sim.trace_len(), None);
    loop {
        let done = opened.lock().unwrap_or_else(PoisonError::into_inner).take();
        if let Some(done) = done {
            return (done, at_the_first);
        }
        sim.run_steps(1);
        let removed = |r: &TraceRecord| matches!(r.event, TraceEvent::OrphanRemoved { .. });
        if at_the_first.is_none() && sim.trace_from(seen).iter().any(removed) {
            let current = sim.durable_contents(node, &manifest::current_path(Path::new(DIR)));
            at_the_first = Some(current.as_deref().and_then(manifest::parse_current));
        }
        seen = sim.trace_len();
    }
}

/// How often the node of [`run_crash_alone`] crashes.
pub const CRASHES_ALONE: usize = 6;

/// What [`run_crash_alone`] built and traced.
#[derive(Clone, Debug)]
pub struct CrashAlone {
    /// The seed.
    pub seed: u64,
    /// The engine.
    pub variant: Variant,
    /// Its log.
    pub wal_variant: wal::Variant,
    /// Why the store was refused at an open after a crash, which ends the run.
    pub refused: Option<String>,
    /// What an open did not hold, which ends the run too.
    pub lost: Option<String>,
    /// The records of the whole run.
    pub records: Vec<TraceRecord>,
}

impl CrashAlone {
    /// That every open succeeded and held what was synced, and that no manifest was ahead of the
    /// log.
    ///
    /// # Errors
    ///
    /// What was not so, with the seed and the engine.
    pub fn check(&self) -> Result<(), String> {
        let of = format!(
            "seed {} {:?} {:?}",
            self.seed, self.variant, self.wal_variant
        );
        if let Some(refused) = &self.refused {
            return Err(format!("{of}: a crash alone cost the store: {refused}"));
        }
        if let Some(lost) = &self.lost {
            return Err(format!("{of}: {lost}"));
        }
        crate::manifests_behind_the_log(&self.records).map_err(|ahead| format!("{of}: {ahead}"))
    }

    /// How many crashes tore a record of the log.
    #[must_use]
    pub fn torn(&self) -> usize {
        let wal = |path: &Path| path.extension().is_some_and(|extension| extension == "wal");
        let records = self.records.iter();
        records
            .filter(|r| matches!(&r.event, TraceEvent::WriteTorn { path, .. } if wal(path)))
            .count()
    }
}

/// The writes of [`run_crash_alone`], numbered from 1 as the log numbers them.
#[derive(Default)]
struct Written {
    writes: Vec<(Bytes, Bytes)>,
    /// The last write that asked for a sync and was acknowledged.
    acknowledged: usize,
}

/// **A crash alone never costs a store** (D-266), on one seed: an engine that refuses a damaged
/// log, small memtables, two writers of which few or many writes ask for a sync, and a disk that
/// keeps each sync and lets no bit rot. The node crashes [`CRASHES_ALONE`] times, each time at a
/// drawn moment, and a crash tears what was not synced. Each open after it has to succeed, and to
/// hold the writes in their order up to one, which is not before the last synced one.
///
/// Two moments are what this is about, and the load is drawn so that crashes meet both. In the
/// first a manifest names a record that no sync has covered. Under a dense load the next synced
/// write covers it before that, and with small segments the next rotation does. In the second
/// the log holds nothing but the write that the crash cuts short, because a flush has deleted
/// every segment before it. In half of the runs each write or two therefore has a memtable and a
/// segment of its own, and the pauses are long enough that a flush ends before the next write.
#[must_use]
pub fn run_crash_alone(seed: u64, variant: Variant, wal_variant: wal::Variant) -> CrashAlone {
    die_and_open(seed, variant, wal_variant, false)
}

/// **A process that is killed takes nothing with it** (D-275), on one seed: the runs of
/// [`run_crash_alone`], where about half of the deaths are kills. The next process then reads what
/// the killed one had not synced, goes on from there and acknowledges more, until a later crash
/// takes whatever is still not on the disk.
///
/// Each open has to hold what was synced, as there, and what an open goes by has to be on the
/// disk before it removes anything: the `CURRENT` that it read is the one that a crash would
/// leave when the first file goes.
#[must_use]
pub fn run_killed(seed: u64, variant: Variant, wal_variant: wal::Variant) -> CrashAlone {
    die_and_open(seed, variant, wal_variant, true)
}

/// The one body of [`run_crash_alone`] and [`run_killed`].
fn die_and_open(seed: u64, variant: Variant, wal_variant: wal::Variant, kills: bool) -> CrashAlone {
    let mut harness = moirae_sched::stream(seed, "harness");
    let one_in = 1 + harness.below(16);
    let (memtable_bytes, segment_bytes, gap_max_us) = if harness.below(2) == 0 {
        (64, 64, 12_800)
    } else {
        let segment_bytes = 1024 << (6 * harness.below(2));
        (512, segment_bytes, 100 << harness.below(8))
    };
    let schedule = Schedule {
        memtable_bytes,
        segment_bytes,
        gap_max_us,
        wal_variant,
        ..Schedule::default()
    };
    let mut config = SimConfig::new(seed);
    (config.fs.latency_min, config.fs.latency_max) = schedule.io_latency;
    let mut sim = Sim::with_panic_decoder(config, &bytes_decoder);
    let node = sim.add_node();
    let written: Arc<Mutex<Written>> = Arc::default();
    let (mut refused, mut lost) = (None, None);
    for crash in 0..=CRASHES_ALONE {
        let config = EngineConfig {
            refuse_log_damage: true,
            allow_head_gap: false,
            allow_manifest_fallback: false,
            ..swept(&schedule, variant)
        };
        let (opened, at_the_first) = if kills {
            open_watched(&mut sim, node, config)
        } else {
            (open_as(&mut sim, node, config), None)
        };
        let (db, recovery) = match opened {
            Ok(opened) => opened,
            Err(error) => {
                refused = Some(error.to_string());
                break;
            }
        };
        let goes_by = Some(recovery.manifest);
        if let Some(on_disk) = at_the_first
            && on_disk != goes_by
        {
            lost = Some(format!(
                "an open went by {goes_by:?} and removed a file while {on_disk:?} was on the disk"
            ));
            break;
        }
        let held = usize::try_from(recovery.wal.next_seq - 1).expect("small");
        lost = holds(&mut sim, node, &db, &written, held).err();
        if lost.is_some() || crash == CRASHES_ALONE {
            break;
        }
        for _ in 0..2 {
            let env = sim.env(node);
            let load = (one_in, schedule.gap_max_us);
            let writer = write_alone(env.clone(), db.clone(), written.clone(), load);
            env.spawn("writer", writer);
        }
        drop(db);
        let longest = u64::try_from(schedule.run_max.as_nanos()).expect("small");
        sim.run_for(Duration::from_nanos(harness.below(longest)));
        if kills && harness.below(2) == 0 {
            sim.kill(node);
        } else {
            sim.crash(node);
        }
        sim.restart(node);
    }
    CrashAlone {
        seed,
        variant,
        wal_variant,
        refused,
        lost,
        records: sim.trace(),
    }
}

/// One writer of [`run_crash_alone`]: a write at a time, of which one in `one_in` asks for a sync,
/// and a pause of at most `gap` microseconds after each.
async fn write_alone(env: SimEnv, db: Db, written: Arc<Mutex<Written>>, (one_in, gap): (u64, u64)) {
    let written = || written.lock().unwrap_or_else(PoisonError::into_inner);
    loop {
        let (key, sync) = (key(env.rng().below(KEYS)), env.rng().below(one_in) == 0);
        let write = {
            let mut written = written();
            let value = Bytes::from(format!("{:032}", written.writes.len() + 1));
            let mut batch = WriteBatch::new();
            batch.put(key.clone(), value.clone());
            written.writes.push((key, value));
            db.write(batch, sync)
        };
        let seq = write.await.expect("the disk fails no call");
        if sync {
            let mut written = written();
            let seq = usize::try_from(seq).expect("small");
            written.acknowledged = written.acknowledged.max(seq);
        }
        env.clock()
            .sleep(Duration::from_micros(env.rng().below(gap + 1)))
            .await;
    }
}

/// That the store, which holds the writes through number `held`, holds those and all that were
/// synced. The writes after `held` are gone, and their numbers are given again.
fn holds(
    sim: &mut Sim,
    node: NodeId,
    db: &Db,
    written: &Arc<Mutex<Written>>,
    held: usize,
) -> Result<(), String> {
    let synced = sim
        .trace()
        .iter()
        .fold(0, |synced, record| match record.event {
            TraceEvent::WalSynced { up_to, .. } => synced.max(up_to),
            _ => synced,
        });
    let expected: BTreeMap<Bytes, Value> = {
        let mut written = written.lock().unwrap_or_else(PoisonError::into_inner);
        let synced = usize::try_from(synced).expect("small");
        let synced = synced.max(written.acknowledged);
        if held < synced {
            return Err(format!(
                "write {synced} was synced, and write {held} is the last held"
            ));
        }
        written.writes.truncate(held);
        let writes = written.writes.iter().cloned();
        writes
            .map(|(key, value)| (key, Value::Live(value)))
            .collect()
    };
    let model = SharedModel::default();
    check_state(sim, node, db, expected, held, false, &model)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A manifest number has a second file once a crash or an open has taken the first, and what was
    /// written then says nothing of what is on disk now.
    // D-282: on seed 843 of the seeks' sweep a crash took the entry of manifest 9, and the next one
    // caught the engine in the write of another manifest 9.
    #[test]
    fn a_manifest_is_whole_by_the_last_write_of_the_file_that_is_there() {
        let dir = Path::new(DIR);
        let path = manifest::manifest_path(dir, 9);
        let written = TraceEvent::ManifestWritten {
            number: 9,
            flushed_seq: 153,
            tables: vec![6, 7, 8],
        };
        let other = TraceEvent::CurrentSwitched { manifest: 8 };
        let used = TraceEvent::CurrentSwitched { manifest: 9 };
        let removed = TraceEvent::OrphanRemoved { path: path.clone() };
        let lost = |op| TraceEvent::DirectoryEntryLost {
            dir: dir.to_owned(),
            entry: path.clone(),
            op,
        };
        let (link, unlink) = (lost(DirEntryOp::Link), lost(DirEntryOp::Unlink));
        // The events before the open, where the last epoch began, and what is on disk.
        for (events, last_epoch, whole) in [
            (vec![&other], 0, false),
            (vec![&written], 0, true),
            (vec![&written, &removed], 2, false),
            (vec![&written, &removed, &written], 2, true),
            // The crash before the last one took it: a file that is there is another one.
            (vec![&written, &link, &other], 2, false),
            (vec![&written, &link, &written], 2, true),
            // The last crash took it: nothing excuses that it is missed.
            (vec![&written, &link], 1, true),
            (vec![&written, &link, &written, &link], 2, true),
            // A removal that a crash undid leaves the file.
            (vec![&written, &unlink, &other], 2, true),
            // No event calls it written, and an open has used it.
            (vec![&used], 0, true),
            (vec![&used, &removed], 2, false),
            (vec![&used, &link, &other], 2, false),
        ] {
            assert_eq!(
                whole_on_disk(&events, last_epoch, dir, 9),
                whole,
                "{events:?}, the last epoch from {last_epoch}"
            );
        }
    }

    /// Seed 4318 of the seeks' sweep. An open falls back to manifest 1, which lists no table. The rest of
    /// the log starts with segment 10, whose first record is rotted: the open cuts it there and begins
    /// again at record 1 in segment 13. The cut's sync is lost. So the next crash brings segment 10
    /// back, the log stops at its first record once more, and records 1 to 21 behind it are gone.
    ///
    /// The check looked for them from the number on that segment 10 had begun with, and called the
    /// loss a fault of the engine.
    // D-282
    #[test]
    fn seed_4318_a_cut_that_a_crash_undoes_explains_the_records_written_since() {
        let report = run_with(4318, Schedule::seek(), Variant::Correct);
        let events: Vec<&TraceEvent> = report.records.iter().map(|record| &record.event).collect();
        let cuts: Vec<usize> = (0..events.len())
            .filter(|&at| {
                matches!(
                    events[at],
                    TraceEvent::WalTruncated {
                        segment: 10,
                        len: 0
                    }
                )
            })
            .collect();
        let &[first, second, ..] = cuts.as_slice() else {
            panic!(
                "segment 10 is cut at its start {} times: re-audit the pin",
                cuts.len()
            );
        };
        let path = wal::segment_path(Path::new(DIR), 10);
        let lost = matches!(events[first - 1], TraceEvent::FsyncLost { path: of } if *of == path);
        let between = &events[first..second];
        let begun = between.iter().any(|event| {
            matches!(
                event,
                TraceEvent::WalSegmentOpened {
                    segment: 13,
                    first: 1
                }
            )
        });
        let synced = between.iter().any(|event| {
            matches!(
                event,
                TraceEvent::WalSynced {
                    segment: 13,
                    first: 1,
                    up_to: 21
                }
            )
        });
        assert!(
            lost && begun && synced,
            "the first cut's sync lost: {lost}, the log begun again at 1: {begun}, synced through 21: \
             {synced}. Re-audit the pin (CONTRIBUTING.md)"
        );
        report.check().unwrap_or_else(|why| panic!("{why}"));
    }

    /// Seed 4832 of the walks over ranges. A crash comes between the last write of manifest 22 and the
    /// event that reports it, and `CURRENT` rots in it. So does segment 16, and the log is thrown away
    /// for the gap that this leaves, as D-022 has it. The open finds 22 whole and uses it, as it should.
    /// In the next crash 22 rots too, and the open falls back to 21. Table 29 stood in 22 alone and goes
    /// as an orphan. So record 294 is lost with the table and the log's copy, by faults of the disk and by
    /// nothing else.
    ///
    /// The harness knew the lists of the manifests by their events alone, and called that loss a fault
    /// of the engine.
    // D-282
    #[test]
    fn seed_4832_a_manifest_that_no_event_calls_written_explains_what_a_fallback_loses() {
        let schedule = Schedule {
            ranges: true,
            ..Schedule::default()
        };
        let report = run_with(4832, schedule, Variant::Correct);
        let events: Vec<&TraceEvent> = report.records.iter().map(|record| &record.event).collect();
        let at = |what: &str, found: &dyn Fn(&TraceEvent) -> bool| {
            let place = events.iter().position(|event| found(event));
            place.unwrap_or_else(|| panic!("{what}: re-audit the pin (CONTRIBUTING.md)"))
        };
        let path = manifest::manifest_path(Path::new(DIR), 22);
        let taken = at("no open falls back to 22", &|event| {
            matches!(event, TraceEvent::ManifestFallback { to: 22, .. })
        });
        let given_up = at("no open falls back from 22 to 21", &|event| {
            matches!(event, TraceEvent::ManifestFallback { from: 22, to: 21 })
        });
        let written = at("22 is never written", &|event| {
            matches!(event, TraceEvent::ManifestWritten { number: 22, .. })
        });
        let rotted = events[taken..given_up].iter().any(
            |event| matches!(event, TraceEvent::BlockRotted { path: rotted, .. } if *rotted == path),
        );
        assert!(
            taken < given_up && given_up < written && rotted,
            "used at {taken}, given up at {given_up}, called written at {written}, rotted between: \
             {rotted}. Re-audit the pin (CONTRIBUTING.md)"
        );
        report.check().unwrap_or_else(|why| panic!("{why}"));
    }
}

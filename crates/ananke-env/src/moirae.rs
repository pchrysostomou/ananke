//! The moirae bridge (SPEC §1.5): a simulation's trace as a moirae trace, format v2,
//! written through `moirae-trace` so it opens in the moirae studio and hashes like any
//! moirae trace.
//!
//! The mapping, record by record:
//!
//! | ananke                                   | moirae line                                   |
//! |------------------------------------------|-----------------------------------------------|
//! | `MessageSent`                            | `send` with `msgId` and the decoded payload   |
//! | `MessageDelivered`                       | `deliver`, with `dup` for a duplicate's second copy |
//! | `MessageDropped`                         | `drop` with `loss`, `partition`, `crashed`, `queue-full` or `oversized` |
//! | `NodeCrashed` / `NodeRestarted`          | `fault` `crash` (no field lists) / `restart`  |
//! | `PartitionStarted` / `PartitionHealed`   | `fault` `partition` / `heal`                  |
//! | `LinkBlocked` / `LinkUnblocked`          | `log` `ananke.link.blocked` / `.unblocked`    |
//! | `LinkLimited` / `LinkUnlimited`          | `log` `ananke.link.limited` / `.unlimited`    |
//! | `NodePaused` / `NodeResumed`             | `log` `ananke.node.paused` / `.resumed`       |
//! | `NodeKilled`                             | `log` `ananke.node.killed`                    |
//! | `DiskDelaySet` / `WritesSlowed`          | `log` `ananke.fs.delay-set` / `.writes-slowed` |
//! | `DiskTaken` / `DiskPut`                  | `log` `ananke.fs.disk-taken` / `.disk-put`    |
//! | `ClockStarted` / `ClockStopped`          | `log` `ananke.clock.started` / `.stopped`     |
//! | `FramesHeld` / `FramesReleased`          | `log` `ananke.link.held` / `.released`        |
//! | `TaskSpawned` / `TaskPolled` / `TaskCompleted` | `log` `ananke.task.*`; polls are optional |
//! | `PollBudgetExceeded`                     | `log` `ananke.task.budget-exceeded`           |
//! | `FsyncLost` / `WriteTorn`                | `log` `ananke.fs.fsync-lost` / `.write-torn`  |
//! | `BlockRotted`                            | `log` `ananke.fs.bit-rot`                     |
//! | `DirectoryEntryLost`                     | `log` `ananke.fs.dir-entry-lost`              |
//! | `WalSegmentOpened` / `WalSynced`         | `log` `ananke.wal.segment-opened` / `.synced` |
//! | `WalTruncated` / `WalRecovered`          | `log` `ananke.wal.truncated` / `.recovered`   |
//! | `WalSuperseded`                          | `log` `ananke.wal.superseded`                 |
//! | `HeadGap`                                | `log` `ananke.wal.head-gap`                   |
//! | `MemtableRotated` / `MemtableFlushed`    | `log` `ananke.memtable.rotated` / `.flushed`  |
//! | `LongStep` / `DiskCallHangs`             | `log` `ananke.task.long-step` / `ananke.fs.call-hangs` |
//! | `PeerUnreachable` / `PeerReached`        | `log` `ananke.net.peer-unreachable` / `.peer-reached` |
//! | `PeerConnectionBroken`                   | `log` `ananke.net.peer-connection-broken` |
//! | `FlusherFailed`                          | `log` `ananke.engine.flusher-failed`          |
//! | `CheckpointWritten`                      | `log` `ananke.engine.checkpoint-written`      |
//! | `SstWritten` / `SstDropped` / `SstDeleted` | `log` `ananke.sst.written` / `.dropped` / `.deleted` |
//! | `CompactionWritten`                      | `log` `ananke.compaction.written`             |
//! | `SpanInstalled`                          | `log` `ananke.engine.span-installed`          |
//! | `InstallCleanupFailed`                   | `log` `ananke.engine.install-cleanup-failed`  |
//! | `ManifestWritten` / `CurrentSwitched` / `ManifestFallback` | `log` `ananke.manifest.written` / `.switched` / `.fallback` |
//! | `OpenRefused` / `EngineQuiesced` / `EngineRetired` | `log` `ananke.engine.open-refused` / `.quiesced` / `.retired` |
//! | `EngineFull` / `EngineHasRoom` / `EngineWaitGivenUp` | `log` `ananke.engine.full` / `.has-room` / `.wait-given-up` |
//! | `OrphanRemoved` / `WalSegmentDeleted`    | `log` `ananke.fs.orphan-removed` / `ananke.wal.segment-deleted` |
//! | `RaftTerm` / `RaftVote` / `RaftLeader` / `RaftAppend` / `RaftTruncate` / `RaftCommit` / `RaftApply` | `log` `ananke.raft.term` / `.vote` / `.leader` / `.append` / `.truncate` / `.commit` / `.apply` |
//! | `NodeIs` / `NodeWritten` | `log` `ananke.node.is` / `.written` |
//! | `NodeWaits` | `log` `ananke.node.waits` |
//! | `NodeOrdered` / `NodeTold` | `log` `ananke.node.ordered` / `.told` |
//! | `NodeReplaceWaits` | `log` `ananke.node.replace-waits` |
//! | `NodeHears` / `NodeDrops` | `log` `ananke.node.hears` / `.drops` |
//! | `NodeElsewhere` / `NodeOlder` | `log` `ananke.node.elsewhere` / `.older` |
//! | `NodeTwoStores` | `log` `ananke.node.two-stores` |
//! | `NodeUnsettled` | `log` `ananke.node.unsettled` |
//! | `RaftRecovered` / `RaftProposed` / `RaftRefused` / `RaftServerFailed` / `RaftInboxDropped` | `log` `ananke.raft.recovered` / `.proposed` / `.refused` / `.failed` / `.inbox-dropped` |
//! | `RaftReplicaRefused`                     | `log` `ananke.raft.replica-refused`           |
//! | `RaftReadsOutstanding` / `RaftReadsFull` | `log` `ananke.raft.reads-outstanding` / `.reads-full` |
//! | `RaftMessageTooLarge`                    | `log` `ananke.raft.message-too-large`         |
//! | `RaftReadsConfirmable` / `RaftReadRefused` | `log` `ananke.raft.reads-confirmable` / `.read-refused` |
//! | `RaftReadRound`                          | `log` `ananke.raft.read-round`                |
//! | `RaftRead` / `RaftLeaseRevoked` / `RaftQuorumLost` / `RaftTransfer` | `log` `ananke.raft.read` / `.lease-revoked` / `.quorum-lost` / `.transfer` |
//! | `RaftHandOver` / `RaftHandOverEnded` | `log` `ananke.raft.hand-over` / `.hand-over-ended` |
//! | `RaftConfig` / `RaftSnapshot`            | `log` `ananke.raft.config` / `.snapshot`      |
//! | `RaftCompacted` / `RaftReseeded` / `RaftSnapshotResumed` / `RaftAdopted` | `log` `ananke.raft.compacted` / `.reseeded` / `.snapshot-resumed` / `.adopted` |
//! | `RaftProgressReset`                      | `log` `ananke.raft.progress-reset`            |
//! | `RaftFenced` / `RaftReseedSettled`       | `log` `ananke.raft.fenced` / `.reseed-settled` |
//! | `RaftVotesAgain`                         | `log` `ananke.raft.votes-again`       |
//! | `RaftSnapshotDeleted` / `RaftSnapshotReused` / `RaftSnapshotStreams` | `log` `ananke.raft.snapshot-deleted` / `.snapshot-reused` / `.snapshot-streams` |
//! | `RaftSnapshotStartOver` / `RaftSnapshotState` | `log` `ananke.raft.snapshot-start-over` / `.snapshot-state` |
//! | `RaftSnapshotLeft`                       | `log` `ananke.raft.snapshot-left`             |
//! | `RaftSnapshotHeld`                       | `log` `ananke.raft.snapshot-held`             |
//! | `RaftSnapshotReleased`                   | `log` `ananke.raft.snapshot-released`         |
//! | `RaftSwitchWaited`                       | `log` `ananke.raft.switch-waited`             |
//! | `RaftSnapshotOverlapped` / `RaftSnapshotRestream` | `log` `ananke.raft.snapshot-overlapped` / `.snapshot-restream` |
//! | `RaftSnapshotGaveUp`                     | `log` `ananke.raft.snapshot-gave-up`          |
//! | `RaftSnapshotSlotPassed`                 | `log` `ananke.raft.snapshot-slot-passed`      |
//! | `RaftMatchStarted` / `RaftLearnerRound` / `RaftChangeAccepted` | `log` `ananke.raft.match-started` / `.learner-round` / `.change-accepted` |
//! | `RaftChangeGivenUp`                      | `log` `ananke.raft.change-given-up`           |
//! | `RangeCreated` / `RangeDescriptor` / `RangesRestated` / `RangeReplicaCreated` | `log` `ananke.range.created` / `.descriptor` / `.restated` / `.replica-created` |
//! | `RangePromised`                         | `log` `ananke.range.promised`                 |
//! | `RaftAnswerBeyondLog`                   | `log` `ananke.raft.answer-beyond-log`         |
//! | `RangeSplit` / `RangeSubsumed` / `RangeMerged`           | `log` `ananke.range.split` / `.subsumed` / `.merged` |
//! | `RangeMergeAborted` / `RangeMergeStalled` / `RangeUnfrozen` | `log` `ananke.range.merge-aborted` / `.merge-stalled` / `.unfrozen` |
//! | `RangeMergeProposed`                     | `log` `ananke.range.merge-proposed`           |
//! | `RangeRemoved` / `RangeMismatchSent` / `RangeIdsLeased`  | `log` `ananke.range.removed` / `.mismatch-sent` / `.ids-leased` |
//! | `RangeUnheldAnswered`                    | `log` `ananke.range.unheld-answered`          |
//! | `RangeDescriptorRead` / `RangeCollectionAnswered` / `RangeCollectionRefused` | `log` `ananke.range.descriptor-read` / `.collection-answered` / `.collection-refused` |
//! | `RangeCollectionHeld` / `RangeCollectionReleased` | `log` `ananke.range.collection-held` / `.collection-released` |
//! | `PlaceholderRefusalReturned`             | `log` `ananke.range.refusal-returned`         |
//! | `AnswerReturned`                         | `log` `ananke.range.answer-returned`          |
//! | `FrameUnrouted`                          | `log` `ananke.range.frame-unrouted`           |
//! | `NodeRound`                              | `log` `ananke.node.round`                     |
//! | `MetaApplied` / `RebalanceMove`          | `log` `ananke.meta.applied` / `ananke.rebalance.move` |
//! | `RebalancerOffice` / `LeaderTransferDecided` | `log` `ananke.rebalance.office` / `.transfer` |
//! | `NodeAdded` / `NodeRemoved`              | `log` `ananke.node.added` / `.removed`        |
//! | `NodeDrained`                            | `log` `ananke.node.drained`                   |
//! | `ClientInvoke` / `ClientReturn`          | `log` `ananke.client.invoke` / `.return`      |
//! | `ClientSend` / `ClientMismatch`          | `log` `ananke.client.send` / `.mismatch`      |
//! | `TimeAdvanced`                           | nothing: every line carries `t`               |
//!
//! Every `Raft*` line about a replica carries `range` after `server`, and the three
//! that are about a node's store — `ananke.raft.refused`, `.adopted` and `.failed` —
//! carry none (SHARD.md §8). `ananke.raft.apply` carries `effect` and, where the
//! entry names one, `key`; `ananke.raft.read` is written by the server that serves
//! the read and carries `key` and `applied`, the applied index of the engine version
//! it was served from. A span bound goes out as hex, as `ananke.engine.span-installed`
//! writes its keys, and a key a client named as text, as `ananke.client.invoke` writes
//! its own.
//!
//! A `send` line's `msg` is whatever the export's [`Decoder`] makes of the payload. One
//! frame is one `send` line, since moirae pairs a send with its delivery by `msgId`, so
//! a frame that carries several messages — a node's batch frame, which holds the
//! messages of every range it has for that peer (SHARD.md §4) — puts them in a `msgs`
//! array inside that one object, each with its own `type` and `range`. A frame of six
//! messages of three ranges then reads in the studio as six messages and not as one
//! (`ananke_shard::frame::studio`).
//!
//! `t` is global virtual time in nanoseconds and the header says `unit: "ns"`. Node ids
//! pass through unchanged: ananke numbers nodes from 1 exactly because moirae does
//! (see [`NodeId`]). Addresses become node ids through the table of every address a
//! node ever bound; a message to an address nobody ever bound becomes a
//! `ananke.net.unmapped` log line, since moirae has no lane for it. The header's
//! `ananke` object records the version, the policy, the fault configuration as
//! integers, each node's clock skew and drift, and the address table.
//!
//! `t` is a record's durability time, when it was traced (D-047). A record
//! whose step was decided earlier — a term adopted, persisted and traced when the
//! sync returned — carries its decision time as `decidedNs`, global virtual time in
//! nanoseconds, inside its `log` line's `data`, which moirae leaves open (moirae SPEC
//! §5); `data` is made an object holding only that field when the event has none.
//! The field is written only when the two times differ, so a trace whose records are
//! all decided as they are recorded exports byte for byte as it did before, and no
//! moirae format version moves. Sends, deliveries, drops and faults are recorded as
//! they happen and never carry it.
//!
//! An `ananke.raft.term` line whose step took a peer's message that had waited for
//! it carries `receivedNs`, global virtual time in nanoseconds when the server
//! received that message, after the event's own fields and before `decidedNs`, and
//! only where it differs from the decision time (D-050, proposed).

use std::collections::BTreeMap;
use std::net::SocketAddr;

use moirae_trace::{Cause, Collect, Error, Event, Header, Json, Sink, TimeUnit, Verify, Writer};

use crate::sim::{RunHeader, Sim, TraceRecord};
use crate::{
    ClientOp, ClientResult, DirEntryOp, DropReason, NodeId, Payload, RangeState, TraceEvent,
    WalStopReason,
};

/// Turns a message payload into the `msg` object of a `send` line: an object whose
/// `type` is a string, which is what the studio labels and filters by.
///
/// A decoder for a frame that carries several messages puts them in a `msgs` array of
/// that object, each with its own `type`, rather than describing the frame alone; see
/// the module documentation.
pub type Decoder = dyn Fn(&[u8]) -> Json + Send + Sync;

/// The decoder for payloads nobody can read: `{"type":"bytes","len":N}`.
#[must_use]
pub fn bytes_decoder(payload: &[u8]) -> Json {
    Json::obj(vec![
        ("type", Json::str("bytes")),
        (
            "len",
            Json::Int(i64::try_from(payload.len()).unwrap_or(i64::MAX)),
        ),
    ])
}

/// How to export a trace.
#[derive(Clone, Copy)]
pub struct Export<'a> {
    /// Decodes each message payload for the `send` line.
    pub decoder: &'a Decoder,
    /// Whether every `TaskPolled` becomes a `log` line. On, the trace records every
    /// scheduling decision (SPEC §1.1); off, it is a third the size for the studio.
    pub polls: bool,
}

impl<'a> Export<'a> {
    /// Every scheduling decision included.
    #[must_use]
    pub fn new(decoder: &'a Decoder) -> Self {
        Self {
            decoder,
            polls: true,
        }
    }

    /// Without the `ananke.task.polled` lines.
    #[must_use]
    pub fn without_polls(self) -> Self {
        Self {
            polls: false,
            ..self
        }
    }
}

impl std::fmt::Debug for Export<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Export")
            .field("polls", &self.polls)
            .finish_non_exhaustive()
    }
}

impl Sim {
    /// The trace so far as moirae JSONL, format v2. Two runs with the same config
    /// produce identical bytes; CI pins their hash.
    ///
    /// # Errors
    ///
    /// A seed, time or integer beyond what a JavaScript reader keeps exact, or a decoder
    /// that returned something other than an object.
    pub fn to_moirae(&self, export: &Export<'_>) -> Result<String, Error> {
        self.run_header().to_moirae(&self.trace(), export)
    }

    /// Replays the export against a recorded trace and stops at the first line that
    /// differs. This is how a recording proves it still reproduces after a change, and
    /// says where it stopped doing so.
    ///
    /// # Errors
    ///
    /// [`Error::Divergence`] naming the first differing line, or
    /// [`Error::LongerThanRecording`]; a recording longer than this trace is reported as
    /// a divergence at the first missing line.
    pub fn verify_moirae(&self, recorded: &str, export: &Export<'_>) -> Result<(), Error> {
        let sink = write(
            &self.run_header(),
            &self.trace(),
            export,
            Verify::against(recorded),
        )?;
        if sink.complete() {
            Ok(())
        } else {
            Err(Error::Divergence {
                line: sink.matched() + 1,
                expected: "<a further recorded line>".to_owned(),
                actual: "<end of this trace>".to_owned(),
            })
        }
    }
}

impl RunHeader {
    /// `records`, a run's trace or a prefix of it, as moirae JSONL, format v2, under
    /// this run's header: the bytes [`Sim::to_moirae`] writes for the same records.
    ///
    /// # Errors
    ///
    /// As [`Sim::to_moirae`].
    // PROPOSED(D-052): a scenario's moirae JSONL is written when it is asked for.
    pub fn to_moirae(&self, records: &[TraceRecord], export: &Export<'_>) -> Result<String, Error> {
        Ok(write(self, records, export, Collect::default())?.jsonl())
    }
}

fn write<S: Sink>(
    run: &RunHeader,
    records: &[TraceRecord],
    export: &Export<'_>,
    sink: S,
) -> Result<S, Error> {
    let mut w = Writer::new(sink);
    w.header(&header(run))?;
    for (node, _) in &run.clocks {
        w.emit(&Event::Init {
            t: 0,
            node: node.get(),
        })?;
    }
    let addrs: BTreeMap<SocketAddr, NodeId> = run.addrs.iter().copied().collect();
    for record in records {
        if let Some(event) = convert(record, &addrs, export) {
            w.emit(&event)?;
        }
    }
    Ok(w.into_sink())
}

fn header(run: &RunHeader) -> Header {
    let c = &run.config;
    let ppm = |p: f64| Json::Int((p * 1_000_000.0).round() as i64);
    let ns = |d: std::time::Duration| Json::Int(i64::try_from(d.as_nanos()).unwrap_or(i64::MAX));
    let config = Json::obj(vec![
        ("pDropPpm", ppm(c.net.p_drop)),
        ("delayMinNs", ns(c.net.delay_min)),
        ("delayMaxNs", ns(c.net.delay_max)),
        // PROPOSED(D-056): the send queue's bound and its link's drain rate.
        (
            "sendQueueLen",
            Json::Int(i64::try_from(c.net.send_queue_len).unwrap_or(i64::MAX)),
        ),
        (
            "linkBytesPerSec",
            Json::Int(i64::try_from(c.net.link_bytes_per_sec).unwrap_or(i64::MAX)),
        ),
        ("pDurablePpm", ppm(c.fs.p_durable)),
        ("maxSkewNs", ns(c.clock.max_skew)),
        ("maxDriftPpm", Json::Int(i64::from(c.clock.max_drift_ppm))),
        (
            "runLengthHint",
            Json::Int(i64::try_from(c.run_length_hint).unwrap_or(i64::MAX)),
        ),
    ]);
    let clocks = run
        .clocks
        .iter()
        .map(|(node, clock)| {
            Json::obj(vec![
                ("node", node_json(*node)),
                ("skewNs", Json::Int(clock.skew_nanos)),
                ("driftPpm", Json::Int(clock.drift_ppm)),
            ])
        })
        .collect();
    let addrs = run
        .addrs
        .iter()
        .map(|(addr, node)| {
            Json::obj(vec![
                ("node", node_json(*node)),
                ("addr", Json::str(&addr.to_string())),
            ])
        })
        .collect();
    Header {
        seed: c.seed,
        nodes: u32::try_from(run.clocks.len()).expect("node count fits u32"),
        unit: TimeUnit::Ns,
        network: None,
        extra: vec![(
            "ananke".to_owned(),
            Json::obj(vec![
                ("version", Json::str(env!("CARGO_PKG_VERSION"))),
                ("policy", Json::str(&run.policy.name())),
                ("config", config),
                ("clocks", Json::Array(clocks)),
                ("addrs", Json::Array(addrs)),
            ]),
        )],
    }
}

fn node_json(node: NodeId) -> Json {
    Json::Int(i64::from(node.get()))
}

/// An integer for the trace. Past 2^53 the writer emits it as a decimal string
/// (moirae SPEC §5, moirae-trace 0.0.2); past `i64` it is a string from here, since
/// `Json::Int` cannot hold it. A rotted sequence number is still data, and the studio
/// must still open the trace.
/// Key bytes as lowercase hex, since a key is not necessarily text.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn int(v: u64) -> Json {
    i64::try_from(v).map_or_else(|_| Json::Str(v.to_string()), Json::Int)
}

/// A number that a node has drawn, as its files write it.
// D-306
fn drawn(number: u64) -> Json {
    Json::Str(format!("{number:016x}"))
}

/// Key or value bytes as text, as the client events have always written them: a
/// key a client named is text here, and the studio filters and groups by it.
fn text(bytes: &[u8]) -> Json {
    Json::str(&String::from_utf8_lossy(bytes))
}

/// A list of server or range ids.
fn ids(list: &[u64]) -> Json {
    Json::Array(list.iter().map(|&id| int(id)).collect())
}

fn convert(
    record: &TraceRecord,
    addrs: &BTreeMap<SocketAddr, NodeId>,
    export: &Export<'_>,
) -> Option<Event> {
    let t = record.at.as_nanos();
    // Every record below except the partition ones is recorded with its node; 0 never
    // occurs and would be visible in the studio as an unknown lane if it did.
    let node = record.node.map_or(0, NodeId::get);
    // D-047: the decision time, inside `data`, only when it is not `t`.
    let decided = (record.decided != record.at).then(|| int(record.decided.as_nanos()));
    let log = |event: &str, data: Option<Json>| {
        let data = match (data, decided.clone()) {
            (data, None) => data,
            (Some(Json::Object(mut fields)), Some(decided)) => {
                fields.push(("decidedNs".to_owned(), decided));
                Some(Json::Object(fields))
            }
            (None, Some(decided)) => Some(Json::obj(vec![("decidedNs", decided)])),
            (Some(other), Some(_)) => Some(other),
        };
        Some(Event::Log {
            t,
            node,
            event: event.to_owned(),
            data,
        })
    };
    let path_data =
        |path: &std::path::Path| Json::obj(vec![("path", Json::str(&path.display().to_string()))]);
    match &record.event {
        TraceEvent::TaskSpawned { task, name } => log(
            "ananke.task.spawned",
            Some(Json::obj(vec![
                ("task", int(task.get())),
                ("name", Json::str(name)),
            ])),
        ),
        TraceEvent::TaskPolled { task } => {
            if export.polls {
                log(
                    "ananke.task.polled",
                    Some(Json::obj(vec![("task", int(task.get()))])),
                )
            } else {
                None
            }
        }
        TraceEvent::TaskCompleted { task } => log(
            "ananke.task.completed",
            Some(Json::obj(vec![("task", int(task.get()))])),
        ),
        TraceEvent::PollBudgetExceeded { task, polls } => log(
            "ananke.task.budget-exceeded",
            Some(Json::obj(vec![
                ("task", int(task.get())),
                ("polls", int(*polls)),
            ])),
        ),
        TraceEvent::TimeAdvanced { .. } => None,
        TraceEvent::MessageSent {
            id,
            from,
            to,
            payload,
        } => match (addrs.get(from), addrs.get(to)) {
            (Some(f), Some(to_node)) => Some(Event::Send {
                t,
                from: f.get(),
                to: to_node.get(),
                msg_id: id.get(),
                msg: match payload {
                    Payload::Whole(bytes) => (export.decoder)(bytes),
                    Payload::Lean(summary) => Json::obj(vec![
                        ("type", Json::str("lean")),
                        ("len", int(summary.frame_len() as u64)),
                        ("messages", int(summary.said().count() as u64)),
                    ]),
                },
            }),
            _ => log(
                "ananke.net.unmapped",
                Some(Json::obj(vec![
                    ("msgId", int(id.get())),
                    ("from", Json::str(&from.to_string())),
                    ("to", Json::str(&to.to_string())),
                ])),
            ),
        },
        TraceEvent::MessageDelivered { id, dup, .. } => Some(Event::Deliver {
            t,
            msg_id: id.get(),
            dup: *dup,
        }),
        TraceEvent::MessageDropped { id, reason, .. } => Some(Event::Drop {
            t,
            msg_id: id.get(),
            reason: match reason {
                DropReason::Injected => "loss",
                DropReason::Partitioned => "partition",
                DropReason::Unreachable => "crashed",
                DropReason::QueueFull => "queue-full",
                DropReason::Oversized => "oversized",
            }
            .to_owned(),
        }),
        TraceEvent::FsyncLost { path } => log("ananke.fs.fsync-lost", Some(path_data(path))),
        TraceEvent::BlockRotted {
            path,
            block,
            offset,
            bit,
        } => log(
            "ananke.fs.bit-rot",
            Some(Json::obj(vec![
                ("path", Json::str(&path.display().to_string())),
                ("block", int(*block)),
                ("offset", int(*offset)),
                ("bit", Json::Int(i64::from(*bit))),
            ])),
        ),
        TraceEvent::WriteTorn {
            path,
            offset,
            written,
            kept,
        } => log(
            "ananke.fs.write-torn",
            Some(Json::obj(vec![
                ("path", Json::str(&path.display().to_string())),
                ("offset", int(*offset)),
                ("written", int(*written as u64)),
                ("kept", int(*kept as u64)),
            ])),
        ),
        TraceEvent::DirectoryEntryLost { dir, entry, op } => log(
            "ananke.fs.dir-entry-lost",
            Some(Json::obj(vec![
                ("dir", Json::str(&dir.display().to_string())),
                ("entry", Json::str(&entry.display().to_string())),
                (
                    "op",
                    Json::str(match op {
                        DirEntryOp::Link => "link",
                        DirEntryOp::Unlink => "unlink",
                        DirEntryOp::Rename => "rename",
                    }),
                ),
            ])),
        ),
        TraceEvent::WalSegmentOpened { segment, first } => log(
            "ananke.wal.segment-opened",
            Some(Json::obj(vec![
                ("segment", int(*segment)),
                ("first", int(*first)),
            ])),
        ),
        TraceEvent::WalSynced {
            segment,
            first,
            up_to,
        } => log(
            "ananke.wal.synced",
            Some(Json::obj(vec![
                ("segment", int(*segment)),
                ("first", int(*first)),
                ("upTo", int(*up_to)),
            ])),
        ),
        TraceEvent::WalTruncated { segment, len } => log(
            "ananke.wal.truncated",
            Some(Json::obj(vec![
                ("segment", int(*segment)),
                ("len", int(*len)),
            ])),
        ),
        TraceEvent::WalSuperseded {
            segment,
            expected,
            found,
            dropped,
        } => log(
            "ananke.wal.superseded",
            Some(Json::obj(vec![
                ("segment", int(*segment)),
                ("expected", int(*expected)),
                ("found", int(*found)),
                ("dropped", int(*dropped)),
            ])),
        ),
        TraceEvent::HeadGap {
            expected,
            found,
            discarded,
        } => log(
            "ananke.wal.head-gap",
            Some(Json::obj(vec![
                ("expected", int(*expected)),
                ("found", int(*found)),
                ("discarded", Json::Bool(*discarded)),
            ])),
        ),
        TraceEvent::WalRecovered {
            records,
            stop,
            discarded,
        } => log(
            "ananke.wal.recovered",
            Some(Json::obj(vec![
                ("records", int(*records)),
                (
                    "stop",
                    stop.map_or(Json::Null, |stop| {
                        let mut fields = vec![
                            ("segment", int(stop.segment)),
                            ("offset", int(stop.offset)),
                            ("reason", Json::str(stop.reason.as_str())),
                        ];
                        if let WalStopReason::Gap { expected, found } = stop.reason {
                            fields.push(("expected", int(expected)));
                            fields.push(("found", int(found)));
                        }
                        Json::obj(fields)
                    }),
                ),
                ("discarded", int(*discarded)),
            ])),
        ),
        TraceEvent::MemtableRotated {
            memtable,
            entries,
            bytes,
            up_to,
        } => log(
            "ananke.memtable.rotated",
            Some(Json::obj(vec![
                ("memtable", int(*memtable)),
                ("entries", int(*entries)),
                ("bytes", int(*bytes)),
                ("upTo", int(*up_to)),
            ])),
        ),
        TraceEvent::SstWritten {
            number,
            level,
            entries,
            bytes,
            first_seq,
            max_seq,
        } => log(
            "ananke.sst.written",
            Some(Json::obj(vec![
                ("number", int(*number)),
                ("level", Json::Int(i64::from(*level))),
                ("entries", int(*entries)),
                ("bytes", int(*bytes)),
                ("firstSeq", int(*first_seq)),
                ("maxSeq", int(*max_seq)),
            ])),
        ),
        TraceEvent::SstDropped {
            number,
            first_seq,
            max_seq,
            first_key,
            last_key,
            reason,
        } => log(
            "ananke.sst.dropped",
            Some(Json::obj(vec![
                ("number", int(*number)),
                ("firstSeq", int(*first_seq)),
                ("maxSeq", int(*max_seq)),
                ("firstKey", Json::str(&hex(first_key))),
                ("lastKey", Json::str(&hex(last_key))),
                ("reason", Json::str(reason)),
            ])),
        ),
        TraceEvent::ManifestWritten {
            number,
            flushed_seq,
            tables,
        } => log(
            "ananke.manifest.written",
            Some(Json::obj(vec![
                ("number", int(*number)),
                ("flushedSeq", int(*flushed_seq)),
                (
                    "tables",
                    Json::Array(tables.iter().map(|&t| int(t)).collect()),
                ),
            ])),
        ),
        TraceEvent::CompactionWritten {
            level,
            manifest,
            inputs,
            outputs,
            snapshot,
            dropped_versions,
            dropped_tombstones,
        } => log(
            "ananke.compaction.written",
            Some(Json::obj(vec![
                ("level", Json::Int(i64::from(*level))),
                ("manifest", int(*manifest)),
                (
                    "inputs",
                    Json::Array(inputs.iter().map(|&t| int(t)).collect()),
                ),
                (
                    "outputs",
                    Json::Array(
                        outputs
                            .iter()
                            .map(|(number, first, last)| {
                                Json::obj(vec![
                                    ("number", int(*number)),
                                    ("firstKey", Json::str(&hex(first))),
                                    ("lastKey", Json::str(&hex(last))),
                                ])
                            })
                            .collect(),
                    ),
                ),
                ("snapshot", int(*snapshot)),
                ("droppedVersions", int(*dropped_versions)),
                ("droppedTombstones", int(*dropped_tombstones)),
            ])),
        ),
        // PROPOSED(D-054): the live install of a span, in one manifest switch.
        // PROPOSED(D-068): several spans and the receiver's repair, in that one switch.
        TraceEvent::SpanInstalled {
            manifest,
            spans,
            seq,
            removed,
            rewritten,
            added,
            repair,
        } => log(
            "ananke.engine.span-installed",
            Some(Json::obj(vec![
                ("manifest", int(*manifest)),
                (
                    "spans",
                    Json::Array(
                        spans
                            .iter()
                            .map(|(start, end)| {
                                Json::obj(vec![
                                    ("start", Json::str(&hex(start))),
                                    ("end", Json::str(&hex(end))),
                                ])
                            })
                            .collect(),
                    ),
                ),
                ("seq", int(*seq)),
                (
                    "removed",
                    Json::Array(removed.iter().map(|&t| int(t)).collect()),
                ),
                (
                    "rewritten",
                    Json::Array(
                        rewritten
                            .iter()
                            .map(|(from, to, first, last)| {
                                Json::obj(vec![
                                    ("from", int(*from)),
                                    ("to", int(*to)),
                                    ("firstKey", Json::str(&hex(first))),
                                    ("lastKey", Json::str(&hex(last))),
                                ])
                            })
                            .collect(),
                    ),
                ),
                (
                    "added",
                    Json::Array(
                        added
                            .iter()
                            .map(|(number, first, last)| {
                                Json::obj(vec![
                                    ("number", int(*number)),
                                    ("firstKey", Json::str(&hex(first))),
                                    ("lastKey", Json::str(&hex(last))),
                                ])
                            })
                            .collect(),
                    ),
                ),
                (
                    "repair",
                    repair
                        .as_ref()
                        .map_or(Json::Null, |(seq, number, first, last)| {
                            Json::obj(vec![
                                ("seq", int(*seq)),
                                ("number", int(*number)),
                                ("firstKey", Json::str(&hex(first))),
                                ("lastKey", Json::str(&hex(last))),
                            ])
                        }),
                ),
            ])),
        ),
        TraceEvent::SstDeleted { number } => log(
            "ananke.sst.deleted",
            Some(Json::obj(vec![("number", int(*number))])),
        ),
        TraceEvent::CurrentSwitched { manifest } => log(
            "ananke.manifest.switched",
            Some(Json::obj(vec![("manifest", int(*manifest))])),
        ),
        TraceEvent::OpenRefused { reason } => log(
            "ananke.engine.open-refused",
            Some(Json::obj(vec![("reason", Json::str(reason))])),
        ),
        // D-044: a refused engine does no work.
        TraceEvent::EngineQuiesced { dir, reason } => log(
            "ananke.engine.quiesced",
            Some(Json::obj(vec![
                ("path", Json::str(&dir.display().to_string())),
                ("reason", Json::str(reason)),
            ])),
        ),
        // D-303: the engine that an install replaces.
        TraceEvent::EngineRetired { dir } => log(
            "ananke.engine.retired",
            Some(Json::obj(vec![(
                "path",
                Json::str(&dir.display().to_string()),
            )])),
        ),
        // D-331: the full memtables have a bound.
        TraceEvent::EngineFull { dir, memtables } => log(
            "ananke.engine.full",
            Some(Json::obj(vec![
                ("path", Json::str(&dir.display().to_string())),
                ("memtables", int(*memtables)),
            ])),
        ),
        TraceEvent::EngineHasRoom { dir, waited } => log(
            "ananke.engine.has-room",
            Some(Json::obj(vec![
                ("path", Json::str(&dir.display().to_string())),
                (
                    "waitedNs",
                    int(u64::try_from(waited.as_nanos()).unwrap_or(u64::MAX)),
                ),
            ])),
        ),
        TraceEvent::EngineWaitGivenUp { dir, waited } => log(
            "ananke.engine.wait-given-up",
            Some(Json::obj(vec![
                ("path", Json::str(&dir.display().to_string())),
                (
                    "waitedNs",
                    int(u64::try_from(waited.as_nanos()).unwrap_or(u64::MAX)),
                ),
            ])),
        ),
        TraceEvent::ManifestFallback { from, to } => log(
            "ananke.manifest.fallback",
            Some(Json::obj(vec![("from", int(*from)), ("to", int(*to))])),
        ),
        TraceEvent::OrphanRemoved { path } => {
            log("ananke.fs.orphan-removed", Some(path_data(path)))
        }
        TraceEvent::WalSegmentDeleted { segment } => log(
            "ananke.wal.segment-deleted",
            Some(Json::obj(vec![("segment", int(*segment))])),
        ),
        TraceEvent::RaftTerm {
            server,
            range,
            term,
            role,
            received,
        } => {
            let mut fields = vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("term", int(*term)),
                ("role", Json::str(role)),
            ];
            // PROPOSED(D-050): when the message the step took was received,
            // written only where it is not the decision time, as `decidedNs` is
            // written only where that is not `t`.
            if let Some(received) = received
                && received.instant() != record.decided
            {
                fields.push(("receivedNs", int(received.instant().as_nanos())));
            }
            log("ananke.raft.term", Some(Json::obj(fields)))
        }
        TraceEvent::RaftVote {
            server,
            range,
            term,
            candidate,
            granted,
            pre,
        } => log(
            "ananke.raft.vote",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("term", int(*term)),
                ("candidate", int(*candidate)),
                ("granted", Json::Bool(*granted)),
                ("pre", Json::Bool(*pre)),
            ])),
        ),
        TraceEvent::RaftLeader {
            server,
            range,
            term,
            last_index,
        } => log(
            "ananke.raft.leader",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("term", int(*term)),
                ("lastIndex", int(*last_index)),
            ])),
        ),
        TraceEvent::RaftAppend {
            server,
            range,
            index,
            entry_term,
            hash,
        } => log(
            "ananke.raft.append",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("index", int(*index)),
                ("entryTerm", int(*entry_term)),
                ("hash", int(*hash)),
            ])),
        ),
        TraceEvent::RaftTruncate {
            server,
            range,
            from_index,
        } => log(
            "ananke.raft.truncate",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("fromIndex", int(*from_index)),
            ])),
        ),
        TraceEvent::RaftCommit {
            server,
            range,
            term,
            index,
        } => log(
            "ananke.raft.commit",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("term", int(*term)),
                ("index", int(*index)),
            ])),
        ),
        // PROPOSED(D-069): `key` and `effect` on `RaftApply`. The key is written
        // as text, as `ananke.client.invoke`'s is, so the studio lines an
        // operation up with its apply; `key` is absent where the entry names none.
        TraceEvent::RaftApply {
            server,
            range,
            index,
            entry_term,
            hash,
            key,
            effect,
        } => {
            let mut fields = vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("index", int(*index)),
                ("entryTerm", int(*entry_term)),
                ("hash", int(*hash)),
            ];
            if let Some(key) = key {
                fields.push(("key", text(key)));
            }
            fields.push(("effect", Json::str(effect.as_str())));
            log("ananke.raft.apply", Some(Json::obj(fields)))
        }
        TraceEvent::RaftConfig {
            server,
            range,
            index,
            old,
            new,
            joint,
            learners,
        } => log(
            "ananke.raft.config",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("index", int(*index)),
                ("old", ids(old)),
                ("new", ids(new)),
                ("joint", Json::Bool(*joint)),
                ("learners", ids(learners)),
            ])),
        ),
        TraceEvent::RaftSnapshot {
            server,
            range,
            last_index,
            last_term,
            taken,
        } => log(
            "ananke.raft.snapshot",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("lastIndex", int(*last_index)),
                ("lastTerm", int(*last_term)),
                ("taken", Json::Bool(*taken)),
            ])),
        ),
        // PROPOSED(D-069): traced by the server that serves the read, with the key
        // and the applied index of the engine version it was served from.
        TraceEvent::RaftRead {
            server,
            range,
            index,
            lease,
            key,
            applied,
        } => log(
            "ananke.raft.read",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("index", int(*index)),
                ("lease", Json::Bool(*lease)),
                ("key", text(key)),
                ("applied", int(*applied)),
            ])),
        ),
        TraceEvent::RangeDescriptorRead {
            server,
            range,
            index,
            lease,
            applied,
            generation,
            voters,
        } => log(
            "ananke.range.descriptor-read",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("index", int(*index)),
                ("lease", Json::Bool(*lease)),
                ("applied", int(*applied)),
                ("generation", generation.map_or(Json::Null, int)),
                ("voters", ids(voters)),
            ])),
        ),
        TraceEvent::RangeCollectionAnswered {
            server,
            range,
            asker,
            seq,
            index,
            lease,
            applied,
            generation,
            voters,
        } => log(
            "ananke.range.collection-answered",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("asker", int(*asker)),
                ("seq", int(*seq)),
                ("index", int(*index)),
                ("lease", Json::Bool(*lease)),
                ("applied", int(*applied)),
                ("generation", generation.map_or(Json::Null, int)),
                ("voters", ids(voters)),
            ])),
        ),
        TraceEvent::RangeCollectionRefused {
            server,
            range,
            asker,
            cause,
        } => log(
            "ananke.range.collection-refused",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("asker", int(*asker)),
                ("cause", Json::str(cause.as_str())),
            ])),
        ),
        TraceEvent::RangeCollectionHeld { server, range } => log(
            "ananke.range.collection-held",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
            ])),
        ),
        TraceEvent::RangeCollectionReleased { server, range } => log(
            "ananke.range.collection-released",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
            ])),
        ),
        TraceEvent::RaftLeaseRevoked {
            server,
            range,
            follower,
            offset_moved,
        } => log(
            "ananke.raft.lease-revoked",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("follower", int(*follower)),
                ("offsetMovedNs", int(*offset_moved)),
            ])),
        ),
        TraceEvent::RaftTransfer { server, range, to } => log(
            "ananke.raft.transfer",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("to", int(*to)),
            ])),
        ),
        TraceEvent::RaftHandOver { server, range, to } => log(
            "ananke.raft.hand-over",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("to", int(*to)),
            ])),
        ),
        TraceEvent::RaftHandOverEnded { server, range, to } => log(
            "ananke.raft.hand-over-ended",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("to", int(*to)),
            ])),
        ),
        TraceEvent::RaftQuorumLost {
            server,
            range,
            term,
            uncounted,
        } => {
            let mut fields = vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("term", int(*term)),
            ];
            // D-049: written only when a follower that answered went uncounted, so a
            // step-down the rule did not touch exports as it did before.
            if !uncounted.is_empty() {
                fields.push((
                    "uncounted",
                    Json::Array(uncounted.iter().map(|&s| int(s)).collect()),
                ));
            }
            log("ananke.raft.quorum-lost", Some(Json::obj(fields)))
        }
        TraceEvent::RaftRecovered {
            server,
            range,
            term,
            applied,
            last_index,
            incarnation,
            state,
        } => log(
            "ananke.raft.recovered",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("term", int(*term)),
                ("applied", int(*applied)),
                ("lastIndex", int(*last_index)),
                ("incarnation", int(*incarnation)),
                ("state", Json::str(state.as_str())),
            ])),
        ),
        TraceEvent::RaftProposed {
            server,
            range,
            client,
            seq,
            index,
            term,
        } => log(
            "ananke.raft.proposed",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("client", int(*client)),
                ("seq", int(*seq)),
                ("index", int(*index)),
                ("term", int(*term)),
            ])),
        ),
        // D-306: the numbers of a cluster and of a store are random and use all 64 bits, which a
        // number in JSON does not hold, so they are texts.
        TraceEvent::NodeIs {
            node,
            found,
            does,
            store,
            cluster,
            run,
        } => log(
            "ananke.node.is",
            Some(Json::obj(vec![
                ("node", int(*node)),
                ("found", Json::str(found)),
                ("does", Json::str(does)),
                ("store", drawn(*store)),
                ("cluster", drawn(*cluster)),
                ("run", int(*run)),
            ])),
        ),
        TraceEvent::NodeWaits {
            node,
            first,
            one,
            other,
            cluster,
        } => log(
            "ananke.node.waits",
            Some(Json::obj(vec![
                ("node", int(*node)),
                ("first", int(*first)),
                ("one", int(*one)),
                ("other", int(*other)),
                ("cluster", drawn(*cluster)),
            ])),
        ),
        TraceEvent::NodeOrdered {
            node,
            order,
            gives_up,
        } => log(
            "ananke.node.ordered",
            Some(Json::obj(vec![
                ("node", int(*node)),
                ("order", Json::str(order)),
                ("gives_up", drawn(*gives_up)),
            ])),
        ),
        TraceEvent::NodeTold {
            node,
            told,
            about,
            cluster,
        } => log(
            "ananke.node.told",
            Some(Json::obj(vec![
                ("node", int(*node)),
                ("told", Json::str(told)),
                ("about", int(*about)),
                ("cluster", drawn(*cluster)),
            ])),
        ),
        TraceEvent::NodeReplaceWaits {
            node,
            why,
            of,
            ranges,
        } => log(
            "ananke.node.replace-waits",
            Some(Json::obj(vec![
                ("node", int(*node)),
                ("why", Json::str(why)),
                ("of", int(*of)),
                (
                    "ranges",
                    ranges.map_or(Json::Null, |ranges| int(u64::from(ranges))),
                ),
            ])),
        ),
        TraceEvent::NodeHears {
            node,
            from,
            store,
            at,
        } => log(
            "ananke.node.hears",
            Some(Json::obj(vec![
                ("node", int(*node)),
                ("from", int(*from)),
                ("store", drawn(*store)),
                ("at", Json::str(&at.to_string())),
            ])),
        ),
        TraceEvent::NodeOlder {
            node,
            answers,
            at,
            start,
            known,
        } => log(
            "ananke.node.older",
            Some(Json::obj(vec![
                ("node", int(*node)),
                ("answers", int(*answers)),
                ("at", Json::str(&at.to_string())),
                ("start", int(*start)),
                ("known", int(*known)),
            ])),
        ),
        TraceEvent::NodeTwoStores {
            node,
            of,
            at,
            count,
            store,
            kept_count,
            kept,
        } => log(
            "ananke.node.two-stores",
            Some(Json::obj(vec![
                ("node", int(*node)),
                ("of", int(*of)),
                ("at", Json::str(&at.to_string())),
                ("count", int(*count)),
                ("store", drawn(*store)),
                ("kept_count", int(*kept_count)),
                ("kept", drawn(*kept)),
            ])),
        ),
        TraceEvent::NodeUnsettled { node, ranges, loud } => log(
            "ananke.node.unsettled",
            Some(Json::obj(vec![
                ("node", int(*node)),
                (
                    "ranges",
                    ranges.map_or(Json::Null, |ranges| int(u64::from(ranges))),
                ),
                ("loud", Json::Bool(*loud)),
            ])),
        ),
        TraceEvent::NodeElsewhere {
            node,
            thought,
            at,
            answers,
        } => log(
            "ananke.node.elsewhere",
            Some(Json::obj(vec![
                ("node", int(*node)),
                ("thought", int(*thought)),
                ("at", Json::str(&at.to_string())),
                ("answers", int(*answers)),
            ])),
        ),
        TraceEvent::NodeDrops {
            node,
            at,
            from,
            store,
            cluster,
            why,
        } => log(
            "ananke.node.drops",
            Some(Json::obj(vec![
                ("node", int(*node)),
                ("at", Json::str(&at.to_string())),
                ("from", int(*from)),
                ("store", drawn(*store)),
                ("cluster", drawn(*cluster)),
                ("why", Json::str(why)),
            ])),
        ),
        TraceEvent::NodeWritten {
            node,
            cluster,
            store,
            run,
            state,
            rebuilt,
            known,
            counts,
            stores,
        } => log(
            "ananke.node.written",
            Some(Json::obj(vec![
                ("node", int(*node)),
                ("cluster", drawn(*cluster)),
                ("store", drawn(*store)),
                ("run", int(*run)),
                ("state", Json::str(state)),
                ("rebuilt", Json::Bool(*rebuilt)),
                ("known", ids(known)),
                ("counts", ids(counts)),
                (
                    "stores",
                    Json::Array(stores.iter().map(|store| drawn(*store)).collect()),
                ),
            ])),
        ),
        TraceEvent::RaftRefused { server, reason } => log(
            "ananke.raft.refused",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("reason", Json::str(reason)),
            ])),
        ),
        // PROPOSED(D-077): Q15's whole-node refusal, and the re-seed per replica.
        TraceEvent::RaftReplicaRefused { server, range } => log(
            "ananke.raft.replica-refused",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
            ])),
        ),
        TraceEvent::RaftReadsOutstanding {
            server,
            range,
            outstanding,
        } => log(
            "ananke.raft.reads-outstanding",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("outstanding", int(*outstanding)),
            ])),
        ),
        // D-295: a server above its setting refuses a read and goes on.
        TraceEvent::RaftReadsFull {
            server,
            range,
            waiting,
        } => log(
            "ananke.raft.reads-full",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("waiting", int(*waiting)),
            ])),
        ),
        // D-329: a message that fits no frame.
        TraceEvent::RaftMessageTooLarge {
            server,
            range,
            to,
            len,
        } => log(
            "ananke.raft.message-too-large",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("to", int(*to)),
                ("len", int(*len as u64)),
            ])),
        ),
        // D-129: a leader refuses a read it can never confirm.
        TraceEvent::RaftReadsConfirmable {
            server,
            range,
            term,
            confirmable,
            follower,
            dropped,
        } => log(
            "ananke.raft.reads-confirmable",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("term", int(*term)),
                ("confirmable", Json::Bool(*confirmable)),
                ("follower", int(*follower)),
                ("dropped", int(*dropped)),
            ])),
        ),
        // D-297: reads share a round.
        TraceEvent::RaftReadRound {
            server,
            range,
            term,
            reads,
        } => log(
            "ananke.raft.read-round",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("term", int(*term)),
                ("reads", int(*reads)),
            ])),
        ),
        // D-129: a leader refuses a read it can never confirm.
        TraceEvent::RaftReadRefused {
            server,
            range,
            term,
        } => log(
            "ananke.raft.read-refused",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("term", int(*term)),
            ])),
        ),
        TraceEvent::RaftServerFailed { server, reason } => log(
            "ananke.raft.failed",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("reason", Json::str(reason)),
            ])),
        ),
        TraceEvent::RaftInboxDropped {
            server,
            range,
            kind,
        } => log(
            "ananke.raft.inbox-dropped",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("kind", Json::str(kind)),
            ])),
        ),
        TraceEvent::RaftCompacted {
            server,
            range,
            through,
        } => log(
            "ananke.raft.compacted",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("through", int(*through)),
            ])),
        ),
        TraceEvent::RaftReseeded { server, range } => log(
            "ananke.raft.reseeded",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
            ])),
        ),
        // D-041: the crash-safe adoption and the store identity marker.
        TraceEvent::RaftAdopted { server } => log(
            "ananke.raft.adopted",
            Some(Json::obj(vec![("server", int(*server))])),
        ),
        TraceEvent::RaftSnapshotResumed {
            server,
            range,
            to,
            offset,
        } => log(
            "ananke.raft.snapshot-resumed",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("to", int(*to)),
                ("offset", int(*offset)),
            ])),
        ),
        // PROPOSED(D-127): the resend bound's give-up is traced.
        TraceEvent::RaftSnapshotGaveUp { server, range, to } => log(
            "ananke.raft.snapshot-gave-up",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("to", int(*to)),
            ])),
        ),
        // D-042: store incarnations.
        TraceEvent::RaftProgressReset {
            server,
            range,
            follower,
            incarnation,
        } => log(
            "ananke.raft.progress-reset",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("follower", int(*follower)),
                ("incarnation", int(*incarnation)),
            ])),
        ),
        // D-212: a re-seeded follower counts behind a fence.
        TraceEvent::RaftFenced {
            server,
            range,
            term,
            follower,
            index,
        } => log(
            "ananke.raft.fenced",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("term", int(*term)),
                ("follower", int(*follower)),
                ("index", int(*index)),
            ])),
        ),
        // D-212: a re-seeded follower counts behind a fence.
        TraceEvent::RaftReseedSettled {
            server,
            range,
            term,
        } => log(
            "ananke.raft.reseed-settled",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("term", int(*term)),
            ])),
        ),
        // D-315: a store that was built after a loss votes again.
        TraceEvent::RaftVotesAgain {
            server,
            range,
            term,
            last_index,
            restored,
        } => log(
            "ananke.raft.votes-again",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("term", int(*term)),
                ("last_index", int(*last_index)),
                ("restored", Json::Bool(*restored)),
            ])),
        ),
        // D-043: snapshot versions and the streams pinned to them.
        TraceEvent::RaftSnapshotDeleted {
            server,
            range,
            last_index,
            take,
        } => log(
            "ananke.raft.snapshot-deleted",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("lastIndex", int(*last_index)),
                ("take", int(*take)),
            ])),
        ),
        TraceEvent::RaftSnapshotReused {
            server,
            range,
            last_index,
            take,
        } => log(
            "ananke.raft.snapshot-reused",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("lastIndex", int(*last_index)),
                ("take", int(*take)),
            ])),
        ),
        TraceEvent::RaftSnapshotStartOver {
            server,
            range,
            from,
            reason,
        } => log(
            "ananke.raft.snapshot-start-over",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("from", int(*from)),
                ("reason", Json::str(reason.as_str())),
            ])),
        ),
        TraceEvent::RaftSnapshotState {
            server,
            range,
            last_index,
            last_term,
            applied,
            user_keys,
            user_digest,
            log_keys,
        } => log(
            "ananke.raft.snapshot-state",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("last_index", int(*last_index)),
                ("last_term", int(*last_term)),
                ("applied", int(*applied)),
                ("user_keys", int(*user_keys)),
                ("user_digest", int(*user_digest)),
                ("log_keys", int(*log_keys)),
            ])),
        ),
        // D-216: what stands in the part of the span that an install gave up.
        TraceEvent::RaftSnapshotLeft {
            server,
            range,
            last_index,
            last_term,
            older,
            newer,
        } => log(
            "ananke.raft.snapshot-left",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("last_index", int(*last_index)),
                ("last_term", int(*last_term)),
                (
                    "older",
                    Json::Array(older.iter().map(|key| Json::str(&hex(key))).collect()),
                ),
                (
                    "newer",
                    Json::Array(newer.iter().map(|key| Json::str(&hex(key))).collect()),
                ),
            ])),
        ),
        // D-237: where an install takes its hold.
        TraceEvent::RaftSnapshotHeld { server, range } => log(
            "ananke.raft.snapshot-held",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
            ])),
        ),
        // PROPOSED(D-134): a hold let go with no switch is traced.
        TraceEvent::RaftSnapshotReleased { server, range } => log(
            "ananke.raft.snapshot-released",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
            ])),
        ),
        // D-220: a job of a range and the range's install, one of which waited.
        TraceEvent::RaftSwitchWaited {
            server,
            range,
            install,
        } => log(
            "ananke.raft.switch-waited",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("install", Json::Bool(*install)),
            ])),
        ),
        // D-110: the leader's half of the overlap rule.
        TraceEvent::RaftSnapshotOverlapped {
            server,
            range,
            to,
            last_index,
        } => log(
            "ananke.raft.snapshot-overlapped",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("to", int(*to)),
                ("last_index", int(*last_index)),
            ])),
        ),
        // D-110: the leader's half of the overlap rule.
        TraceEvent::RaftSnapshotRestream {
            server,
            range,
            to,
            retake,
        } => log(
            "ananke.raft.snapshot-restream",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("to", int(*to)),
                ("retake", Json::Bool(*retake)),
            ])),
        ),
        // D-238: a slot whose stream stands still goes to one that asks.
        TraceEvent::RaftSnapshotSlotPassed {
            server,
            range,
            from,
            by_range,
            by,
        } => log(
            "ananke.raft.snapshot-slot-passed",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("from", int(*from)),
                ("by_range", int(*by_range)),
                ("by", int(*by)),
            ])),
        ),
        TraceEvent::RaftSnapshotStreams {
            server,
            range,
            to,
            streams,
        } => log(
            "ananke.raft.snapshot-streams",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("to", int(*to)),
                ("streams", int(*streams)),
            ])),
        ),
        TraceEvent::ClientInvoke { client, seq, op } => {
            let mut fields = vec![
                ("client", int(*client)),
                ("seq", int(*seq)),
                ("op", Json::str(op.name())),
                ("key", text(op.key())),
            ];
            match op {
                ClientOp::Put { value, .. } => fields.push(("value", text(value))),
                ClientOp::Cas { expect, value, .. } => {
                    fields.push(("expect", expect.as_ref().map_or(Json::Null, |e| text(e))));
                    fields.push(("value", text(value)));
                }
                ClientOp::Get { .. } | ClientOp::Delete { .. } => {}
            }
            log("ananke.client.invoke", Some(Json::obj(fields)))
        }
        TraceEvent::ClientReturn {
            client,
            seq,
            result,
        } => {
            let mut fields = vec![("client", int(*client)), ("seq", int(*seq))];
            match result {
                ClientResult::Done => fields.push(("result", Json::str("done"))),
                ClientResult::Value(value) => {
                    fields.push(("result", Json::str("value")));
                    fields.push(("value", value.as_ref().map_or(Json::Null, |v| text(v))));
                }
                ClientResult::Swapped(swapped) => {
                    fields.push(("result", Json::str("swapped")));
                    fields.push(("swapped", Json::Bool(*swapped)));
                }
            }
            log("ananke.client.return", Some(Json::obj(fields)))
        }
        // PROPOSED(D-069): SHARD.md §8's new events. Three are emitted by this
        // commit; the rest are defined and exported here and emitted by the stage
        // that builds what each reports. Span bounds go out as hex, as
        // `ananke.engine.span-installed`'s keys do, since a bound is not
        // necessarily text; a key a client named goes out as text.
        TraceEvent::RaftMatchStarted {
            range,
            follower,
            incarnation,
            matched,
        } => log(
            "ananke.raft.match-started",
            Some(Json::obj(vec![
                ("range", int(*range)),
                ("follower", int(*follower)),
                ("incarnation", int(*incarnation)),
                ("matched", int(*matched)),
            ])),
        ),
        // D-251
        TraceEvent::RaftAnswerBeyondLog {
            server,
            range,
            term,
            follower,
            matched,
            last,
        } => log(
            "ananke.raft.answer-beyond-log",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("term", int(*term)),
                ("follower", int(*follower)),
                ("matched", int(*matched)),
                ("last", int(*last)),
            ])),
        ),
        TraceEvent::RaftLearnerRound {
            range,
            learner,
            from_index,
            to_index,
            ticks,
            caught_up,
        } => log(
            "ananke.raft.learner-round",
            Some(Json::obj(vec![
                ("range", int(*range)),
                ("learner", int(*learner)),
                ("fromIndex", int(*from_index)),
                ("toIndex", int(*to_index)),
                ("ticks", int(*ticks)),
                ("caughtUp", Json::Bool(*caught_up)),
            ])),
        ),
        TraceEvent::RaftChangeAccepted {
            range,
            voters,
            applied,
            term,
        } => log(
            "ananke.raft.change-accepted",
            Some(Json::obj(vec![
                ("range", int(*range)),
                ("voters", ids(voters)),
                ("applied", int(*applied)),
                ("term", int(*term)),
            ])),
        ),
        TraceEvent::RaftChangeGivenUp {
            range,
            voters,
            silent,
            term,
        } => log(
            "ananke.raft.change-given-up",
            Some(Json::obj(vec![
                ("range", int(*range)),
                ("voters", ids(voters)),
                ("silent", int(*silent)),
                ("term", int(*term)),
            ])),
        ),
        TraceEvent::RangeCreated {
            range,
            cause,
            parent,
            start,
            end,
            generation,
            voters,
            floor_index,
            floor_term,
            incarnation,
        } => log(
            "ananke.range.created",
            Some(Json::obj(vec![
                ("range", int(*range)),
                ("cause", Json::str(cause.as_str())),
                ("parent", parent.map_or(Json::Null, int)),
                ("start", Json::str(&hex(start))),
                ("end", Json::str(&hex(end))),
                ("generation", int(*generation)),
                ("voters", ids(voters)),
                ("floorIndex", int(*floor_index)),
                ("floorTerm", int(*floor_term)),
                ("incarnation", int(*incarnation)),
            ])),
        ),
        TraceEvent::RangeDescriptor {
            range,
            index,
            applied,
            start,
            end,
            generation,
            voters,
            state,
        } => {
            let mut fields = vec![
                ("range", int(*range)),
                ("index", int(*index)),
                ("applied", int(*applied)),
                ("start", Json::str(&hex(start))),
                ("end", Json::str(&hex(end))),
                ("generation", int(*generation)),
                ("voters", ids(voters)),
                ("state", Json::str(state.as_str())),
            ];
            // D-240: a merge's attempt, named as its own events name it. A live range has
            // none, so its line is what it was.
            match state {
                RangeState::Live => {}
                RangeState::Merging {
                    right,
                    right_generation,
                    begun,
                } => fields.extend([
                    ("right", int(*right)),
                    ("rightGeneration", int(*right_generation)),
                    ("begun", int(*begun)),
                ]),
                RangeState::Subsumed {
                    into,
                    into_start,
                    begun,
                    index,
                } => fields.extend([
                    ("into", int(*into)),
                    ("intoStart", Json::str(&hex(into_start))),
                    ("begun", int(*begun)),
                    ("subsumed", int(*index)),
                ]),
            }
            log("ananke.range.descriptor", Some(Json::obj(fields)))
        }
        // PROPOSED(D-137): the run stated at the node's start.
        TraceEvent::RangesRestated {
            ranges,
            run,
            departed,
        } => {
            let mut fields = vec![("ranges", ids(ranges)), ("run", int(*run))];
            // D-211: written only by a node that has left a range, so every other start
            // exports as it did before.
            if !departed.is_empty() {
                fields.push((
                    "departed",
                    Json::Array(
                        departed
                            .iter()
                            .map(|(range, generation)| {
                                Json::obj(vec![
                                    ("range", int(*range)),
                                    ("generation", int(*generation)),
                                ])
                            })
                            .collect(),
                    ),
                ));
            }
            log("ananke.range.restated", Some(Json::obj(fields)))
        }
        TraceEvent::RangeReplicaCreated { range } => log(
            "ananke.range.replica-created",
            Some(Json::obj(vec![("range", int(*range))])),
        ),
        // D-251
        TraceEvent::RangePromised { range, term, vote } => {
            let mut fields = vec![("range", int(*range)), ("term", int(*term))];
            fields.extend(vote.map(|vote| ("vote", int(vote))));
            log("ananke.range.promised", Some(Json::obj(fields)))
        }
        // D-180
        TraceEvent::PlaceholderRefusalReturned {
            server,
            leader,
            range,
            term,
            prev_index,
        } => log(
            "ananke.range.refusal-returned",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("leader", int(*leader)),
                ("range", int(*range)),
                ("term", int(*term)),
                ("prev_index", int(*prev_index)),
            ])),
        ),
        // D-230
        TraceEvent::AnswerReturned {
            server,
            range,
            to,
            kind,
        } => log(
            "ananke.range.answer-returned",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("to", int(*to)),
                ("kind", Json::str(kind)),
            ])),
        ),
        // D-223
        TraceEvent::FrameUnrouted {
            server,
            range,
            to,
            answer,
        } => log(
            "ananke.range.frame-unrouted",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("to", int(*to)),
                ("answer", Json::Bool(*answer)),
            ])),
        ),
        // D-274
        TraceEvent::NodeRound {
            server,
            persists,
            frames,
        } => log(
            "ananke.node.round",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("persists", int(*persists)),
                (
                    "frames",
                    Json::Array(
                        frames
                            .iter()
                            .map(|(to, count)| {
                                Json::obj(vec![("to", int(*to)), ("count", int(*count))])
                            })
                            .collect(),
                    ),
                ),
            ])),
        ),
        TraceEvent::RangeSplit {
            range,
            right,
            key,
            index,
        } => log(
            "ananke.range.split",
            Some(Json::obj(vec![
                ("range", int(*range)),
                ("right", int(*right)),
                ("key", Json::str(&hex(key))),
                ("index", int(*index)),
            ])),
        ),
        TraceEvent::RangeSubsumed {
            range,
            into,
            begun,
            index,
            generation,
            voters,
        } => log(
            "ananke.range.subsumed",
            Some(Json::obj(vec![
                ("range", int(*range)),
                ("into", int(*into)),
                ("begun", int(*begun)),
                ("index", int(*index)),
                ("generation", int(*generation)),
                ("voters", ids(voters)),
            ])),
        ),
        TraceEvent::RangeMerged {
            range,
            right,
            begun,
            index,
            right_index,
            right_generation,
            right_applied,
        } => log(
            "ananke.range.merged",
            Some(Json::obj(vec![
                ("range", int(*range)),
                ("right", int(*right)),
                ("begun", int(*begun)),
                ("index", int(*index)),
                ("rightIndex", int(*right_index)),
                ("rightGeneration", int(*right_generation)),
                ("rightApplied", int(*right_applied)),
            ])),
        ),
        TraceEvent::RangeMergeAborted {
            range,
            right,
            begun,
            index,
        } => log(
            "ananke.range.merge-aborted",
            Some(Json::obj(vec![
                ("range", int(*range)),
                ("right", int(*right)),
                ("begun", int(*begun)),
                ("index", int(*index)),
            ])),
        ),
        TraceEvent::RangeMergeStalled {
            range,
            right,
            index,
        } => log(
            "ananke.range.merge-stalled",
            Some(Json::obj(vec![
                ("range", int(*range)),
                ("right", int(*right)),
                ("index", int(*index)),
            ])),
        ),
        TraceEvent::RangeMergeProposed {
            server,
            range,
            right,
            begun,
            end,
            index,
            term,
            own_term_applied,
        } => log(
            "ananke.range.merge-proposed",
            Some(Json::obj(vec![
                ("server", int(*server)),
                ("range", int(*range)),
                ("right", int(*right)),
                ("begun", int(*begun)),
                ("end", Json::str(end.as_str())),
                ("index", int(*index)),
                ("term", int(*term)),
                ("ownTermApplied", Json::Bool(*own_term_applied)),
            ])),
        ),
        TraceEvent::RangeUnfrozen {
            range,
            from,
            begun,
            subsumed,
            index,
        } => log(
            "ananke.range.unfrozen",
            Some(Json::obj(vec![
                ("range", int(*range)),
                ("from", int(*from)),
                ("begun", int(*begun)),
                ("subsumed", int(*subsumed)),
                ("index", int(*index)),
            ])),
        ),
        TraceEvent::RangeRemoved {
            range,
            generation,
            incarnation,
            cause,
            kept,
        } => {
            let mut fields = vec![
                ("range", int(*range)),
                ("generation", int(*generation)),
                ("incarnation", int(*incarnation)),
                ("cause", Json::str(cause.as_str())),
            ];
            // D-211: what a collected replica leaves behind.
            if let Some(kept) = kept {
                fields.push(("answer", int(kept.seq)));
                fields.push(("excludedAt", int(kept.excluded_at)));
                fields.push(("term", int(kept.term)));
                fields.push(("vote", kept.vote.map_or(Json::Null, int)));
            }
            log("ananke.range.removed", Some(Json::obj(fields)))
        }
        TraceEvent::RangeMismatchSent {
            range,
            client,
            seq,
            at,
            descriptors,
        } => log(
            "ananke.range.mismatch-sent",
            Some(Json::obj(vec![
                ("range", int(*range)),
                ("client", int(*client)),
                ("seq", int(*seq)),
                ("at", Json::str(at.as_str())),
                (
                    "descriptors",
                    Json::Array(
                        descriptors
                            .iter()
                            .map(|(range, generation)| {
                                Json::obj(vec![
                                    ("range", int(*range)),
                                    ("generation", int(*generation)),
                                ])
                            })
                            .collect(),
                    ),
                ),
            ])),
        ),
        TraceEvent::RangeUnheldAnswered {
            range,
            client,
            seq,
            creating,
            descriptors,
        } => log(
            "ananke.range.unheld-answered",
            Some(Json::obj(vec![
                ("range", int(*range)),
                ("client", int(*client)),
                ("seq", int(*seq)),
                ("creating", Json::Bool(*creating)),
                (
                    "descriptors",
                    Json::Array(
                        descriptors
                            .iter()
                            .map(|(range, generation)| {
                                Json::obj(vec![
                                    ("range", int(*range)),
                                    ("generation", int(*generation)),
                                ])
                            })
                            .collect(),
                    ),
                ),
            ])),
        ),
        TraceEvent::MetaApplied { index, descriptors } => log(
            "ananke.meta.applied",
            Some(Json::obj(vec![
                ("index", int(*index)),
                (
                    "descriptors",
                    Json::Array(
                        descriptors
                            .iter()
                            .map(|descriptor| {
                                Json::obj(vec![
                                    ("range", int(descriptor.range)),
                                    ("start", Json::str(&hex(&descriptor.start))),
                                    ("end", Json::str(&hex(&descriptor.end))),
                                    ("generation", int(descriptor.generation)),
                                    ("voters", ids(&descriptor.voters)),
                                    (
                                        "won",
                                        Json::Array(
                                            descriptor
                                                .won
                                                .iter()
                                                .map(|(start, end)| {
                                                    Json::obj(vec![
                                                        ("start", Json::str(&hex(start))),
                                                        ("end", Json::str(&hex(end))),
                                                    ])
                                                })
                                                .collect(),
                                        ),
                                    ),
                                ])
                            })
                            .collect(),
                    ),
                ),
            ])),
        ),
        TraceEvent::RebalanceMove {
            range,
            from,
            to,
            phase,
        } => log(
            "ananke.rebalance.move",
            Some(Json::obj(vec![
                ("range", int(*range)),
                ("from", int(*from)),
                ("to", int(*to)),
                ("phase", Json::str(phase.as_str())),
            ])),
        ),
        TraceEvent::RebalancerOffice { term, began } => log(
            "ananke.rebalance.office",
            Some(Json::obj(vec![
                ("term", int(*term)),
                ("began", Json::Bool(*began)),
            ])),
        ),
        TraceEvent::LeaderTransferDecided {
            range,
            from,
            to,
            term,
        } => log(
            "ananke.rebalance.transfer",
            Some(Json::obj(vec![
                ("range", int(*range)),
                ("from", int(*from)),
                ("to", int(*to)),
                ("term", int(*term)),
            ])),
        ),
        TraceEvent::NodeAdded { node } => log(
            "ananke.node.added",
            Some(Json::obj(vec![("node", int(*node))])),
        ),
        TraceEvent::NodeRemoved { node } => log(
            "ananke.node.removed",
            Some(Json::obj(vec![("node", int(*node))])),
        ),
        TraceEvent::NodeDrained { node } => log(
            "ananke.node.drained",
            Some(Json::obj(vec![("node", int(*node))])),
        ),
        TraceEvent::RangeIdsLeased {
            node,
            run,
            first,
            last,
            index,
        } => log(
            "ananke.range.ids-leased",
            Some(Json::obj(vec![
                ("node", int(*node)),
                ("run", int(*run)),
                ("first", int(*first)),
                ("last", int(*last)),
                ("index", int(*index)),
            ])),
        ),
        TraceEvent::ClientSend {
            client,
            seq,
            range,
            generation,
            to,
            invoked,
        } => log(
            "ananke.client.send",
            Some(Json::obj(vec![
                ("client", int(*client)),
                ("seq", int(*seq)),
                ("range", int(*range)),
                ("generation", int(*generation)),
                ("to", int(*to)),
                ("invoked", int(*invoked)),
            ])),
        ),
        TraceEvent::ClientMismatch {
            client,
            seq,
            descriptors,
        } => log(
            "ananke.client.mismatch",
            Some(Json::obj(vec![
                ("client", int(*client)),
                ("seq", int(*seq)),
                (
                    "descriptors",
                    Json::Array(
                        descriptors
                            .iter()
                            .map(|(range, generation, start, end)| {
                                Json::obj(vec![
                                    ("range", int(*range)),
                                    ("generation", int(*generation)),
                                    ("start", Json::str(&hex(start))),
                                    ("end", Json::str(&hex(end))),
                                ])
                            })
                            .collect(),
                    ),
                ),
            ])),
        ),
        TraceEvent::CheckpointWritten {
            dir,
            version,
            tables,
        } => log(
            "ananke.engine.checkpoint-written",
            Some(Json::obj(vec![
                ("dir", Json::str(&dir.display().to_string())),
                ("version", int(*version)),
                ("tables", int(*tables)),
            ])),
        ),
        TraceEvent::LongStep { name, nanos, ended } => log(
            "ananke.task.long-step",
            Some(Json::obj(vec![
                ("name", Json::str(name)),
                ("nanos", int(*nanos)),
                ("ended", Json::Bool(*ended)),
            ])),
        ),
        TraceEvent::DiskCallHangs { call, path, nanos } => log(
            "ananke.fs.call-hangs",
            Some(Json::obj(vec![
                ("call", Json::str(call)),
                ("path", Json::str(path)),
                ("nanos", int(*nanos)),
            ])),
        ),
        TraceEvent::PeerUnreachable { node, addr, error } => log(
            "ananke.net.peer-unreachable",
            Some(Json::obj(vec![
                ("node", int(*node)),
                ("addr", Json::str(&addr.to_string())),
                ("error", Json::str(error)),
            ])),
        ),
        TraceEvent::PeerConnectionBroken { node, addr, error } => log(
            "ananke.net.peer-connection-broken",
            Some(Json::obj(vec![
                ("node", int(*node)),
                ("addr", Json::str(&addr.to_string())),
                ("error", Json::str(error)),
            ])),
        ),
        TraceEvent::PeerReached { node, addr } => log(
            "ananke.net.peer-reached",
            Some(Json::obj(vec![
                ("node", int(*node)),
                ("addr", Json::str(&addr.to_string())),
            ])),
        ),
        TraceEvent::FlusherFailed { error } => log(
            "ananke.engine.flusher-failed",
            Some(Json::obj(vec![("error", Json::str(error))])),
        ),
        // PROPOSED(D-054): an error after the switch does not undo the install.
        TraceEvent::InstallCleanupFailed { seq, error } => log(
            "ananke.engine.install-cleanup-failed",
            Some(Json::obj(vec![
                ("seq", int(*seq)),
                ("error", Json::str(error)),
            ])),
        ),
        TraceEvent::MemtableFlushed { memtable, up_to } => log(
            "ananke.memtable.flushed",
            Some(Json::obj(vec![
                ("memtable", int(*memtable)),
                ("upTo", int(*up_to)),
            ])),
        ),
        TraceEvent::NodeCrashed { node } => Some(Event::Crash {
            t,
            node: node.get(),
            cause: Cause::Schedule,
            fields: None,
        }),
        TraceEvent::NodeRestarted { node } => Some(Event::Restart {
            t,
            node: node.get(),
        }),
        TraceEvent::NodeKilled { node } => Some(Event::Log {
            t,
            node: node.get(),
            event: "ananke.node.killed".to_owned(),
            data: None,
        }),
        TraceEvent::NodePaused { node } => Some(Event::Log {
            t,
            node: node.get(),
            event: "ananke.node.paused".to_owned(),
            data: None,
        }),
        TraceEvent::NodeResumed { node } => Some(Event::Log {
            t,
            node: node.get(),
            event: "ananke.node.resumed".to_owned(),
            data: None,
        }),
        // D-331
        TraceEvent::WritesSlowed { node, least } => Some(Event::Log {
            t,
            node: node.get(),
            event: "ananke.fs.writes-slowed".to_owned(),
            data: Some(Json::obj(vec![(
                "leastNs",
                int(u64::try_from(least.as_nanos()).unwrap_or(u64::MAX)),
            )])),
        }),
        TraceEvent::DiskDelaySet { node, min, max } => Some(Event::Log {
            t,
            node: node.get(),
            event: "ananke.fs.delay-set".to_owned(),
            data: Some(Json::obj(vec![
                (
                    "minNs",
                    int(u64::try_from(min.as_nanos()).unwrap_or(u64::MAX)),
                ),
                (
                    "maxNs",
                    int(u64::try_from(max.as_nanos()).unwrap_or(u64::MAX)),
                ),
            ])),
        }),
        TraceEvent::DiskTaken { node, files } => {
            Some(disk_of("ananke.fs.disk-taken", t, *node, *files))
        }
        TraceEvent::DiskPut { node, files } => {
            Some(disk_of("ananke.fs.disk-put", t, *node, *files))
        }
        TraceEvent::ClockStarted { node } => Some(Event::Log {
            t,
            node: node.get(),
            event: "ananke.clock.started".to_owned(),
            data: None,
        }),
        TraceEvent::ClockStopped { node } => Some(Event::Log {
            t,
            node: node.get(),
            event: "ananke.clock.stopped".to_owned(),
            data: None,
        }),
        TraceEvent::FramesHeld { from, to, frames } => {
            Some(frames_of("ananke.link.held", t, *from, *to, *frames))
        }
        TraceEvent::FramesReleased { from, to, frames } => {
            Some(frames_of("ananke.link.released", t, *from, *to, *frames))
        }
        TraceEvent::PartitionStarted { groups } => Some(Event::Partition {
            t,
            groups: groups_of(groups),
        }),
        TraceEvent::PartitionHealed { groups } => Some(Event::Heal {
            t,
            groups: groups_of(groups),
        }),
        TraceEvent::LinkBlocked { from, to } => Some(Event::Log {
            t,
            node: from.get(),
            event: "ananke.link.blocked".to_owned(),
            data: Some(Json::obj(vec![
                ("from", node_json(*from)),
                ("to", node_json(*to)),
            ])),
        }),
        TraceEvent::LinkUnblocked { from, to } => Some(Event::Log {
            t,
            node: from.get(),
            event: "ananke.link.unblocked".to_owned(),
            data: Some(Json::obj(vec![
                ("from", node_json(*from)),
                ("to", node_json(*to)),
            ])),
        }),
        TraceEvent::LinkLimited { from, to, max_len } => Some(Event::Log {
            t,
            node: from.get(),
            event: "ananke.link.limited".to_owned(),
            data: Some(Json::obj(vec![
                ("from", node_json(*from)),
                ("to", node_json(*to)),
                ("maxLen", int(u64::try_from(*max_len).unwrap_or(u64::MAX))),
            ])),
        }),
        TraceEvent::LinkUnlimited { from, to } => Some(Event::Log {
            t,
            node: from.get(),
            event: "ananke.link.unlimited".to_owned(),
            data: Some(Json::obj(vec![
                ("from", node_json(*from)),
                ("to", node_json(*to)),
            ])),
        }),
    }
}

/// A disk with `files` files, taken out of `node` or put into it.
// D-305
fn disk_of(event: &str, t: u64, node: NodeId, files: usize) -> Event {
    Event::Log {
        t,
        node: node.get(),
        event: event.to_owned(),
        data: Some(Json::obj(vec![(
            "files",
            int(u64::try_from(files).unwrap_or(u64::MAX)),
        )])),
    }
}

/// A line of the sender about the frames that the network holds between two nodes.
fn frames_of(event: &str, t: u64, from: NodeId, to: NodeId, frames: usize) -> Event {
    Event::Log {
        t,
        node: from.get(),
        event: event.to_owned(),
        data: Some(Json::obj(vec![
            ("from", node_json(from)),
            ("to", node_json(to)),
            ("frames", int(u64::try_from(frames).unwrap_or(u64::MAX))),
        ])),
    }
}

fn groups_of(groups: &[Vec<NodeId>]) -> Vec<Vec<u32>> {
    groups
        .iter()
        .map(|g| g.iter().map(|n| n.get()).collect())
        .collect()
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::path::Path;
    use std::time::Duration;

    use bytes::Bytes;

    use super::*;
    use crate::sim::{Sim, SimConfig};
    use crate::{
        Clock, CollectionRefusal, Environment, File, FileSystem, Instant, Network, OpenOptions,
        RangeRemovedCause, RemovalKept, Socket,
    };

    fn addr(n: u16) -> SocketAddr {
        SocketAddr::from(([10, 0, 0, 1], n))
    }

    /// Two nodes: a delivered message, one to nobody, one into a partition, a lost
    /// fsync, a crash and a restart.
    fn scenario() -> Sim {
        let mut config = SimConfig::new(11);
        config.fs.p_durable = 0.0;
        config.net.delay_min = Duration::from_millis(1);
        config.net.delay_max = Duration::from_millis(1);
        let mut sim = Sim::new(config);
        let (a, b) = (sim.add_node(), sim.add_node());
        let env_b = sim.env(b);
        env_b.clone().spawn("receiver", async move {
            let sock = env_b.net().bind(addr(2)).await.unwrap();
            loop {
                sock.recv().await.unwrap();
            }
        });
        let env_a = sim.env(a);
        env_a.clone().spawn("sender", async move {
            let sock = env_a.net().bind(addr(1)).await.unwrap();
            let f = env_a
                .fs()
                .open(
                    Path::new("/journal"),
                    OpenOptions::new().write(true).create(true),
                )
                .await
                .unwrap();
            f.write_at(0, Bytes::from_static(b"entry")).await.unwrap();
            f.sync().await.unwrap();
            sock.send(addr(2), Bytes::from_static(b"hi")).await.unwrap();
            sock.send(addr(9), Bytes::from_static(b"void"))
                .await
                .unwrap();
            env_a.clock().sleep(Duration::from_millis(10)).await;
            sock.send(addr(2), Bytes::from_static(b"walled"))
                .await
                .unwrap();
        });
        sim.run_until(Instant::from_nanos(5_000_000));
        sim.partition(&[a], &[b]);
        sim.run_until(Instant::from_nanos(20_000_000));
        sim.heal();
        sim.crash(b);
        sim.restart(b);
        sim.run_until(Instant::from_nanos(30_000_000));
        sim
    }

    #[test]
    fn exports_every_kind_in_moirae_v2() {
        let sim = scenario();
        let jsonl = sim.to_moirae(&Export::new(&bytes_decoder)).unwrap();
        let lines: Vec<&str> = jsonl.lines().collect();
        assert!(lines[0].starts_with("{\"kind\":\"header\",\"v\":2,\"seed\":11,\"nodes\":2,\"unit\":\"ns\",\"ananke\":{\"version\":\""), "{}", lines[0]);
        assert!(
            lines[0].contains("\"policy\":\"")
                && lines[0].contains("\"clocks\":[{\"node\":1,")
                && lines[0].contains("\"addrs\":[{\"node\":1,\"addr\":\"10.0.0.1:1\"}")
        );
        assert_eq!(lines[1], "{\"t\":0,\"seq\":0,\"kind\":\"init\",\"node\":1}");
        assert_eq!(lines[2], "{\"t\":0,\"seq\":1,\"kind\":\"init\",\"node\":2}");
        let has = |needle: &str| jsonl.contains(needle);
        assert!(has(
            "\"kind\":\"send\",\"from\":1,\"to\":2,\"msgId\":0,\"msg\":{\"type\":\"bytes\",\"len\":2}}"
        ));
        assert!(has("\"kind\":\"deliver\",\"msgId\":0}"));
        assert!(has(
            "\"event\":\"ananke.net.unmapped\",\"data\":{\"msgId\":1,\"from\":\"10.0.0.1:1\",\"to\":\"10.0.0.1:9\"}"
        ));
        assert!(has("\"kind\":\"drop\",\"msgId\":1,\"reason\":\"crashed\"}"));
        assert!(has(
            "\"kind\":\"drop\",\"msgId\":2,\"reason\":\"partition\"}"
        ));
        assert!(has(
            "\"kind\":\"fault\",\"fault\":\"partition\",\"groups\":[[1],[2]]}"
        ));
        assert!(has(
            "\"kind\":\"fault\",\"fault\":\"heal\",\"groups\":[[1],[2]]}"
        ));
        assert!(has(
            "\"kind\":\"fault\",\"fault\":\"crash\",\"node\":2,\"cause\":\"schedule\"}"
        ));
        assert!(has("\"kind\":\"fault\",\"fault\":\"restart\",\"node\":2}"));
        assert!(has(
            "\"event\":\"ananke.fs.fsync-lost\",\"data\":{\"path\":\"/journal\"}"
        ));
        assert!(has(
            "\"event\":\"ananke.task.spawned\",\"data\":{\"task\":1,\"name\":\"receiver\"}"
        ));
        assert!(has("\"event\":\"ananke.task.polled\""));
        assert!(has("\"event\":\"ananke.task.completed\""));
        assert!(
            !has("TimeAdvanced") && !has("ananke.time"),
            "time advances are not lines"
        );
        assert!(
            has("\"unit\":\"ns\"") && has("\"t\":20000000,"),
            "t is in nanoseconds"
        );
    }

    /// What a scenario did to a node's process, its disk or its clock, and to what was under
    /// way from it, is on the node's own line.
    // D-215
    #[test]
    fn what_a_scenario_does_to_a_node_is_a_line_of_the_node() {
        let mut sim = Sim::new(SimConfig::new(1));
        let (peer, node) = (sim.add_node(), sim.add_node());
        sim.set_disk_delay(node, Duration::from_millis(1), Duration::from_millis(2));
        sim.pause(node);
        sim.run_until(Instant::from_nanos(5));
        sim.resume(node);
        let env = sim.env(node);
        env.clone().spawn("sender", async move {
            let socket = env.net().bind(addr(2)).await.unwrap();
            socket
                .send(addr(1), Bytes::from_static(b"m"))
                .await
                .unwrap();
        });
        let env = sim.env(peer);
        env.clone().spawn("receiver", async move {
            let _bound = env.net().bind(addr(1)).await.unwrap();
            env.clock().sleep(Duration::from_millis(9)).await;
        });
        sim.run_for(Duration::from_micros(500));
        assert_eq!(sim.hold_frames(node, peer), 1);
        assert_eq!(sim.release_frames(node, peer), 1);
        sim.kill(node);
        sim.crash(node);
        sim.start_clock(node);
        sim.suspend(node);
        let jsonl = sim.to_moirae(&Export::new(&bytes_decoder)).unwrap();
        let has = |needle: &str| jsonl.contains(needle);
        assert!(
            has(
                "\"node\":2,\"event\":\"ananke.fs.delay-set\",\"data\":{\"minNs\":1000000,\"maxNs\":2000000}"
            ),
            "{jsonl}"
        );
        assert!(
            has("\"node\":2,\"event\":\"ananke.node.paused\""),
            "{jsonl}"
        );
        assert!(
            has("\"node\":2,\"event\":\"ananke.node.killed\""),
            "{jsonl}"
        );
        assert!(
            has("\"node\":2,\"event\":\"ananke.node.resumed\""),
            "{jsonl}"
        );
        for held in ["ananke.link.held", "ananke.link.released"] {
            let line = format!(
                "\"node\":2,\"event\":\"{held}\",\"data\":{{\"from\":2,\"to\":1,\"frames\":1}}"
            );
            assert!(has(&line), "{jsonl}");
        }
        for clock in ["ananke.clock.started", "ananke.clock.stopped"] {
            let line = format!("\"node\":2,\"event\":\"{clock}\"");
            assert!(has(&line), "{jsonl}");
        }
    }

    #[test]
    fn polls_can_be_left_out_and_the_decoder_is_used() {
        let sim = scenario();
        let full = sim.to_moirae(&Export::new(&bytes_decoder)).unwrap();
        let slim = sim
            .to_moirae(&Export::new(&bytes_decoder).without_polls())
            .unwrap();
        assert!(full.lines().count() > slim.lines().count());
        assert!(!slim.contains("ananke.task.polled"));
        let custom = |payload: &[u8]| {
            Json::obj(vec![(
                "type",
                Json::str(std::str::from_utf8(payload).unwrap_or("?")),
            )])
        };
        let decoded = sim.to_moirae(&Export::new(&custom)).unwrap();
        assert!(decoded.contains("\"msg\":{\"type\":\"hi\"}"));
    }

    #[test]
    fn verify_accepts_its_own_export_and_names_the_first_divergent_line() {
        let sim = scenario();
        let export = Export::new(&bytes_decoder);
        let jsonl = sim.to_moirae(&export).unwrap();
        sim.verify_moirae(&jsonl, &export).unwrap();
        let mut lines: Vec<String> = jsonl.lines().map(str::to_owned).collect();
        lines[4] = lines[4].replace("\"t\":", "\"t\":1");
        let tampered = lines.join("\n") + "\n";
        match sim.verify_moirae(&tampered, &export) {
            Err(Error::Divergence { line: 5, .. }) => {}
            other => panic!("expected a divergence at line 5, got {other:?}"),
        }
        let truncated = jsonl.lines().take(10).collect::<Vec<_>>().join("\n") + "\n";
        assert!(matches!(
            sim.verify_moirae(&truncated, &export),
            Err(Error::LongerThanRecording { line: 11 })
        ));
        let extended = jsonl.clone() + "{\"t\":99,\"seq\":999,\"kind\":\"init\",\"node\":1}\n";
        assert!(matches!(
            sim.verify_moirae(&extended, &export),
            Err(Error::Divergence { .. })
        ));
    }

    /// One node that takes a term, waits out a sync, and traces the term after it:
    /// with a decision stamp taken before the wait when `stamped`, decided now when
    /// not. (D-047).
    fn decided_scenario(stamped: bool) -> Sim {
        received_scenario(stamped, None)
    }

    /// [`decided_scenario`] with the wait before the step split at `receipt`'s
    /// millisecond, where a stamp is taken, and the term's record saying so when
    /// `receipt`'s flag is set. (D-050).
    fn received_scenario(stamped: bool, receipt: Option<(u64, bool)>) -> Sim {
        let mut config = SimConfig::new(5);
        config.fs.latency_min = Duration::from_millis(2);
        config.fs.latency_max = Duration::from_millis(2);
        let mut sim = Sim::new(config);
        let node = sim.add_node();
        let env = sim.env(node);
        env.clone().spawn("raft", async move {
            let stamp = match receipt {
                None => {
                    env.clock().sleep(Duration::from_millis(3)).await;
                    None
                }
                Some((at, recorded)) => {
                    env.clock().sleep(Duration::from_millis(at)).await;
                    let stamp = env.decision();
                    if at < 3 {
                        env.clock().sleep(Duration::from_millis(3 - at)).await;
                    }
                    recorded.then_some(stamp)
                }
            };
            let decided = env.decision();
            let file = env
                .fs()
                .open(
                    Path::new("/hard"),
                    OpenOptions::new().write(true).create(true),
                )
                .await
                .unwrap();
            file.write_at(0, Bytes::from_static(b"term 7"))
                .await
                .unwrap();
            file.sync().await.unwrap();
            let event = TraceEvent::RaftTerm {
                server: 1,
                range: 2,
                term: 7,
                role: "follower",
                received: stamp,
            };
            if stamped {
                env.trace_decided(decided, event);
            } else {
                env.trace(event);
            }
        });
        sim.run_until(Instant::from_nanos(50_000_000));
        sim
    }

    /// D-047: a record traced after a wait carries the time its step
    /// decided, and the export writes it as `decidedNs` inside `data`, after the
    /// event's own fields; a record decided as it is recorded writes nothing new;
    /// and taking a stamp moves nothing — the two runs agree on every record's time,
    /// node and event, and their exports differ by that one field.
    #[test]
    fn a_decided_record_carries_its_decision_time_and_exports_it_only_when_it_differs() {
        let (stamped, plain) = (decided_scenario(true), decided_scenario(false));
        let term = |sim: &Sim| {
            sim.trace()
                .into_iter()
                .find(|r| matches!(r.event, TraceEvent::RaftTerm { .. }))
                .expect("the term is traced")
        };
        let (s, p) = (term(&stamped), term(&plain));
        assert_eq!(s.decided, Instant::from_nanos(3_000_000));
        assert!(s.at > s.decided, "the sync took time: {s:?}");
        assert_eq!(p.decided, p.at, "trace() is decided now");
        assert_eq!((s.at, s.node, &s.event), (p.at, p.node, &p.event));
        let strip = |sim: &Sim| -> Vec<(Instant, Option<NodeId>, TraceEvent)> {
            sim.trace()
                .into_iter()
                .map(|r| (r.at, r.node, r.event))
                .collect()
        };
        assert_eq!(strip(&stamped), strip(&plain), "a stamp moves no schedule");
        let differing: Vec<TraceRecord> = stamped
            .trace()
            .into_iter()
            .filter(|r| r.decided != r.at)
            .collect();
        assert_eq!(
            differing.len(),
            1,
            "only the stamped record differs: {differing:?}"
        );

        let export = Export::new(&bytes_decoder);
        let (s_jsonl, p_jsonl) = (
            stamped.to_moirae(&export).unwrap(),
            plain.to_moirae(&export).unwrap(),
        );
        let field = "\"event\":\"ananke.raft.term\",\"data\":{\"server\":1,\"range\":2,\"term\":7,\"role\":\"follower\",\"decidedNs\":3000000}";
        assert!(s_jsonl.contains(field), "{s_jsonl}");
        assert!(!p_jsonl.contains("decidedNs"), "{p_jsonl}");
        assert_eq!(s_jsonl.replace(",\"decidedNs\":3000000", ""), p_jsonl);
        stamped.verify_moirae(&s_jsonl, &export).unwrap();
    }

    /// PROPOSED(D-050): a term's record says when the message its step
    /// took was received. The harness reads it through [`TraceRecord::received`];
    /// the export writes it as `receivedNs`, after the event's own fields and before
    /// `decidedNs`, only where it differs from the decision time; and a record that
    /// carries none, or one received as its step decided, exports as it did.
    #[test]
    fn a_term_record_carries_when_its_message_was_received_and_exports_it_only_when_it_differs() {
        let export = Export::new(&bytes_decoder);
        let term = |sim: &Sim| {
            sim.trace()
                .into_iter()
                .find(|r| matches!(r.event, TraceEvent::RaftTerm { .. }))
                .expect("the term is traced")
        };
        let early = received_scenario(true, Some((1, true)));
        let record = term(&early);
        assert_eq!(record.received(), Some(Instant::from_nanos(1_000_000)));
        assert_eq!(record.decided, Instant::from_nanos(3_000_000));
        let jsonl = early.to_moirae(&export).unwrap();
        let field = "\"data\":{\"server\":1,\"range\":2,\"term\":7,\"role\":\"follower\",\"receivedNs\":1000000,\"decidedNs\":3000000}";
        assert!(jsonl.contains(field), "{jsonl}");
        let plain = received_scenario(true, Some((1, false)));
        assert_eq!(term(&plain).received(), None);
        assert_eq!(
            jsonl.replace(",\"receivedNs\":1000000", ""),
            plain.to_moirae(&export).unwrap(),
            "the field is the only difference a stamp makes"
        );
        let at_the_step = received_scenario(true, Some((3, true)));
        assert_eq!(
            term(&at_the_step).received(),
            Some(term(&at_the_step).decided)
        );
        assert!(
            !at_the_step
                .to_moirae(&export)
                .unwrap()
                .contains("receivedNs"),
            "a message received as its step decided writes nothing new"
        );
        early.verify_moirae(&jsonl, &export).unwrap();
    }

    /// A collection's records are exported field by field. The number of an answered read
    /// starts at a nonce, so one past what an integer line holds goes out as text; a version
    /// with no descriptor has no generation; and a refusal says why. The hold that a collection
    /// takes, and the one it lets go with nothing deleted, name the replica.
    // D-166
    #[test]
    fn a_collectors_answer_its_refusal_and_its_hold_are_exported_by_name() {
        let mut sim = Sim::new(SimConfig::new(5));
        let node = sim.add_node();
        let env = sim.env(node);
        let answered = |seq, generation, voters| TraceEvent::RangeCollectionAnswered {
            server: 1,
            range: 2,
            asker: 3,
            seq,
            index: 7,
            lease: true,
            applied: 8,
            generation,
            voters,
        };
        env.trace(answered(18, Some(5), vec![1, 2, 4]));
        env.trace(answered(u64::MAX, None, Vec::new()));
        for cause in [
            CollectionRefusal::Named,
            CollectionRefusal::InChange,
            CollectionRefusal::Voided,
            CollectionRefusal::Mismatch,
        ] {
            env.trace(TraceEvent::RangeCollectionRefused {
                server: 1,
                range: 2,
                asker: 3,
                cause,
            });
        }
        let (server, range) = (3, 2);
        env.trace(TraceEvent::RangeCollectionHeld { server, range });
        env.trace(TraceEvent::RangeCollectionReleased { server, range });
        env.trace(TraceEvent::RaftSnapshotHeld { server, range });
        let jsonl = sim.to_moirae(&Export::new(&bytes_decoder)).unwrap();
        assert!(
            jsonl.contains(
                "\"event\":\"ananke.raft.snapshot-held\",\"data\":{\"server\":3,\"range\":2}}"
            ),
            "{jsonl}"
        );
        let lines: Vec<&str> = jsonl
            .lines()
            .filter_map(|line| {
                line.split_once("\"event\":\"ananke.range.")
                    .map(|cut| cut.1)
            })
            .collect();
        assert_eq!(
            lines,
            [
                "collection-answered\",\"data\":{\"server\":1,\"range\":2,\"asker\":3,\"seq\":18,\"index\":7,\"lease\":true,\"applied\":8,\"generation\":5,\"voters\":[1,2,4]}}",
                "collection-answered\",\"data\":{\"server\":1,\"range\":2,\"asker\":3,\"seq\":\"18446744073709551615\",\"index\":7,\"lease\":true,\"applied\":8,\"generation\":null,\"voters\":[]}}",
                "collection-refused\",\"data\":{\"server\":1,\"range\":2,\"asker\":3,\"cause\":\"named\"}}",
                "collection-refused\",\"data\":{\"server\":1,\"range\":2,\"asker\":3,\"cause\":\"in-change\"}}",
                "collection-refused\",\"data\":{\"server\":1,\"range\":2,\"asker\":3,\"cause\":\"voided\"}}",
                "collection-refused\",\"data\":{\"server\":1,\"range\":2,\"asker\":3,\"cause\":\"mismatch\"}}",
                "collection-held\",\"data\":{\"server\":3,\"range\":2}}",
                "collection-released\",\"data\":{\"server\":3,\"range\":2}}",
            ]
        );
    }

    /// A descriptor's line names the state, and the attempt where the state is a merge's. The
    /// line of a live range is byte for byte what it was before the states had fields.
    // D-240
    #[test]
    fn a_descriptors_line_names_the_merge_its_range_is_in() {
        let mut sim = Sim::new(SimConfig::new(5));
        let node = sim.add_node();
        let env = sim.env(node);
        for state in [
            RangeState::Live,
            RangeState::Merging {
                right: 3,
                right_generation: 6,
                begun: 40,
            },
            RangeState::Subsumed {
                into: 2,
                into_start: Bytes::from_static(b"\x02a"),
                begun: 40,
                index: 17,
            },
        ] {
            env.trace(TraceEvent::RangeDescriptor {
                range: 4,
                index: 9,
                applied: 9,
                start: Bytes::from_static(b"\x02k"),
                end: Bytes::from_static(b"\x03"),
                generation: 5,
                voters: vec![1, 2, 3],
                state,
            });
        }
        let jsonl = sim.to_moirae(&Export::new(&bytes_decoder)).unwrap();
        let lines: Vec<&str> = jsonl
            .lines()
            .filter_map(|line| {
                line.split_once("\"event\":\"ananke.range.descriptor\",\"data\":")
                    .map(|cut| cut.1)
            })
            .collect();
        let shared = "{\"range\":4,\"index\":9,\"applied\":9,\"start\":\"026b\",\"end\":\"03\",\"generation\":5,\"voters\":[1,2,3],\"state\":";
        assert_eq!(
            lines,
            [
                format!("{shared}\"live\"}}}}"),
                format!("{shared}\"merging\",\"right\":3,\"rightGeneration\":6,\"begun\":40}}}}"),
                format!(
                    "{shared}\"subsumed\",\"into\":2,\"intoStart\":\"0261\",\"begun\":40,\"subsumed\":17}}}}"
                ),
            ]
        );
    }

    /// What a node keeps of a replica it collected is on the removal's line, and a start names
    /// each range it has left. A start that has left none, and a replica that a merge ended,
    /// are exported as before there was anything to keep.
    // D-211
    #[test]
    fn what_a_collection_leaves_behind_is_exported_where_there_is_any() {
        let mut sim = Sim::new(SimConfig::new(5));
        let node = sim.add_node();
        let env = sim.env(node);
        let removed = |cause, kept| TraceEvent::RangeRemoved {
            range: 2,
            generation: 4,
            incarnation: 9,
            cause,
            kept,
        };
        let kept = |vote| {
            Some(RemovalKept {
                seq: 18,
                excluded_at: 5,
                term: 7,
                vote,
            })
        };
        env.trace(removed(RangeRemovedCause::Merged, None));
        env.trace(removed(RangeRemovedCause::Collected, kept(Some(3))));
        env.trace(removed(RangeRemovedCause::Collected, kept(None)));
        env.trace(removed(RangeRemovedCause::Replaced, None));
        let never = kept(None).map(|kept| RemovalKept {
            excluded_at: u64::MAX,
            ..kept
        });
        env.trace(removed(RangeRemovedCause::Ended, never));
        for departed in [Vec::new(), vec![(2, 5), (7, 1)]] {
            env.trace(TraceEvent::RangesRestated {
                ranges: vec![0, 1],
                run: 6,
                departed,
            });
        }
        let jsonl = sim.to_moirae(&Export::new(&bytes_decoder)).unwrap();
        let lines: Vec<&str> = jsonl
            .lines()
            .filter_map(|line| {
                line.split_once("\"event\":\"ananke.range.")
                    .map(|cut| cut.1)
            })
            .collect();
        assert_eq!(
            lines,
            [
                "removed\",\"data\":{\"range\":2,\"generation\":4,\"incarnation\":9,\"cause\":\"merged\"}}",
                "removed\",\"data\":{\"range\":2,\"generation\":4,\"incarnation\":9,\"cause\":\"collected\",\"answer\":18,\"excludedAt\":5,\"term\":7,\"vote\":3}}",
                "removed\",\"data\":{\"range\":2,\"generation\":4,\"incarnation\":9,\"cause\":\"collected\",\"answer\":18,\"excludedAt\":5,\"term\":7,\"vote\":null}}",
                "removed\",\"data\":{\"range\":2,\"generation\":4,\"incarnation\":9,\"cause\":\"replaced\"}}",
                "removed\",\"data\":{\"range\":2,\"generation\":4,\"incarnation\":9,\"cause\":\"ended\",\"answer\":18,\"excludedAt\":\"18446744073709551615\",\"term\":7,\"vote\":null}}",
                "restated\",\"data\":{\"ranges\":[0,1],\"run\":6}}",
                "restated\",\"data\":{\"ranges\":[0,1],\"run\":6,\"departed\":[{\"range\":2,\"generation\":5},{\"range\":7,\"generation\":1}]}}",
            ]
        );
    }

    #[test]
    fn same_seed_same_bytes() {
        let a = scenario().to_moirae(&Export::new(&bytes_decoder)).unwrap();
        let b = scenario().to_moirae(&Export::new(&bytes_decoder)).unwrap();
        assert_eq!(a, b);
        assert_eq!(moirae_trace::trace_hash(&a), moirae_trace::trace_hash(&b));
    }
}

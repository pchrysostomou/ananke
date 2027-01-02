//! [`TraceEvent`]: what the environment records for moirae (SPEC.md §1.5).

use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use bytes::Bytes;

use crate::{Instant, NodeId, Payload, TaskId};

/// Identifies one message from its send to its delivery or drop, within one
/// environment. Assigned at send; the same id appears on the receiving side, so the
/// three events of a message correlate (moirae's `msgId`, SPEC §1.5).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MessageId(u64);

impl MessageId {
    /// Wraps a raw id.
    #[must_use]
    pub const fn new(raw: u64) -> Self {
        Self(raw)
    }

    /// The raw id.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for MessageId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(&format!("msg#{}", self.0))
    }
}

/// When a step took the decision whose events it traces: an opaque stamp from
/// [`Environment::decision`](crate::Environment::decision), handed back to
/// [`Environment::trace_decided`](crate::Environment::trace_decided) once the
/// events may be recorded (D-047).
///
/// A node traces a step's events only once what they report is durable (D-026), so
/// the time a record is written is its *durability* time, and the step that produced
/// it may have been taken well before: a term adopted from a message, persisted, and
/// traced when the sync returned. The stamp carries the *decision* time across that
/// wait. Under the simulator it is global virtual time, never a node's own clock,
/// which is skewed and drifting; that is why the environment issues it and why it is
/// opaque. Under [`RealEnv`](crate::RealEnv) it is the monotonic clock the node's
/// `clock()` reads. Taking one reads the time and nothing else: no await, no poll, no
/// draw.
// D-047: every trace record carries its decision time and its durability time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Decision(Instant);

impl Decision {
    /// A stamp for `at`, on whichever clock the environment issuing it runs.
    pub(crate) const fn at(at: Instant) -> Self {
        Self(at)
    }

    /// The time the stamp holds.
    pub(crate) const fn instant(self) -> Instant {
        self.0
    }
}

/// A state transition worth seeing in the moirae studio.
///
/// The environment stamps each event with the node and the time it was recorded, so
/// those are not part of the event. The enum grows with each phase (range id, term, log
/// index, transaction id); it is `non_exhaustive` so downstream matches carry a wildcard
/// arm and keep compiling.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum TraceEvent {
    /// A task was handed to the scheduler.
    TaskSpawned {
        /// The new task's id.
        task: TaskId,
        /// The name given to `Environment::spawn`.
        name: &'static str,
    },
    /// The scheduler chose this task to poll next. Simulation only: this is the
    /// scheduling decision SPEC.md §1.1 says must be in the trace.
    TaskPolled {
        /// The polled task's id.
        task: TaskId,
    },
    /// A task's future ran to completion. Aborted tasks do not produce this event.
    TaskCompleted {
        /// The finished task's id.
        task: TaskId,
    },
    /// Virtual time jumped forward to the next timer or delivery. Simulation only.
    TimeAdvanced {
        /// The new global virtual time.
        to: Instant,
    },
    /// A socket accepted a message for sending. It may still be lost.
    MessageSent {
        /// The message's id.
        id: MessageId,
        /// The sending socket's bound address.
        from: SocketAddr,
        /// The destination address.
        to: SocketAddr,
        /// The payload, so the trace can be decoded later, or a summary of it where the
        /// trace is lean (D-264).
        payload: Payload,
    },
    /// A message reached the destination socket's receive queue.
    MessageDelivered {
        /// The message's id.
        id: MessageId,
        /// The sending socket's bound address.
        from: SocketAddr,
        /// The receiving socket's bound address.
        to: SocketAddr,
        /// Payload length in bytes.
        len: usize,
        /// Whether this is a second delivery of a message the fault model
        /// duplicated (SPEC §1.4); the first carries `false`.
        dup: bool,
    },
    /// A message was discarded and will never be delivered.
    MessageDropped {
        /// The message's id.
        id: MessageId,
        /// The sending socket's bound address.
        from: SocketAddr,
        /// The destination address.
        to: SocketAddr,
        /// Why it was discarded.
        reason: DropReason,
    },
    /// `fsync` returned Ok but the data did not become durable (SPEC.md §1.3).
    FsyncLost {
        /// The file that was synced.
        path: PathBuf,
    },
    /// At a crash one bit of a block flipped on disk (SPEC.md §1.3, bit rot). Checksums
    /// must catch this.
    BlockRotted {
        /// The file.
        path: PathBuf,
        /// Which block, counting from zero in `FsFaults::block_size` units.
        block: u64,
        /// The byte offset of the flipped bit, from the start of the file.
        offset: u64,
        /// Which bit of that byte, 0 to 7.
        bit: u8,
    },
    /// At a crash only a prefix of a pending write survived (SPEC.md §1.3).
    WriteTorn {
        /// The file that was written.
        path: PathBuf,
        /// Where the write started.
        offset: u64,
        /// How many bytes the write carried.
        written: usize,
        /// How many of them reached the disk.
        kept: usize,
    },
    /// At a crash a directory operation that was never followed by `sync_dir` was lost
    /// (SPEC.md §1.3, directory-entry loss).
    DirectoryEntryLost {
        /// The directory whose entries the operation changed.
        dir: PathBuf,
        /// The entry the operation concerned; for a rename, the destination.
        entry: PathBuf,
        /// What was lost.
        op: DirEntryOp,
    },
    /// The write-ahead log opened a segment file for appending (SPEC §2.2).
    WalSegmentOpened {
        /// The segment number, which names the file.
        segment: u64,
        /// The sequence number the first record written to it will have.
        first: u64,
    },
    /// One `sync` covered every record from `first` to `up_to` in `segment`: a group
    /// commit. Recorded after the call returned, so a `FsyncLost` for the segment's
    /// file immediately before it says the call lied.
    WalSynced {
        /// The segment.
        segment: u64,
        /// The first record in the segment.
        first: u64,
        /// The last record the sync covered.
        up_to: u64,
    },
    /// Recovery cut a segment after its last good record and synced it. Recorded after
    /// the sync, so a `FsyncLost` immediately before it says the cut may not hold.
    WalTruncated {
        /// The segment.
        segment: u64,
        /// The length it was cut to.
        len: u64,
    },
    /// Recovery met a segment whose first record is numbered *behind* the reading so
    /// far. Segments are created in increasing number order, so this segment was
    /// written after every one read before it and its copies of those numbers are the
    /// live ones: the earlier copies are dropped and the numbering resumes here
    /// (D-062). What produces the shape is a previous recovery's cut whose sync the
    /// disk lied about, bringing a discarded segment back whole.
    // PROPOSED(D-062): the WAL's supersede rule.
    WalSuperseded {
        /// The segment whose first record superseded the reading.
        segment: u64,
        /// The number the reading had reached: what the next record would have been.
        expected: u64,
        /// The number this segment's first record carries.
        found: u64,
        /// Records already read that this segment supersedes, now dropped.
        dropped: u64,
    },
    /// The log's first record was numbered past the head its caller expected: the
    /// records between are gone with their segments. Replaying past the gap would
    /// give a state that never existed (D-022), so the open was refused, or the whole
    /// log discarded when the caller allowed that.
    HeadGap {
        /// The sequence number the caller expected the log to start at.
        expected: u64,
        /// The one the first record carried.
        found: u64,
        /// Whether the log was discarded (else the open failed).
        discarded: bool,
    },
    /// Recovery finished.
    WalRecovered {
        /// Records recovered, in order from the first segment.
        records: u64,
        /// Where reading stopped, if not at the end of the last segment.
        stop: Option<WalStop>,
        /// Segments after the stop that were discarded.
        discarded: u64,
    },
    /// The active memtable was full and became immutable; a fresh one took its place
    /// (SPEC §2.3). It stays readable until `MemtableFlushed` says the flush completed.
    MemtableRotated {
        /// The memtable's number, counting from 1 per engine open.
        memtable: u64,
        /// Keys it holds.
        entries: u64,
        /// Bytes it accounts for.
        bytes: u64,
        /// The highest log sequence number it holds.
        up_to: u64,
    },
    /// An SSTable was written and synced (SPEC §2.4). Recorded after the sync
    /// returned, so a `FsyncLost` for its file immediately before it says it lied.
    SstWritten {
        /// The table's number, which names the file.
        number: u64,
        /// The level it is written for: 0 for a flushed memtable, deeper for a
        /// compaction's output.
        level: u8,
        /// Writes it holds.
        entries: u64,
        /// Its size.
        bytes: u64,
        /// The lowest and highest log sequence numbers of the writes it holds.
        first_seq: u64,
        /// See `first_seq`.
        max_seq: u64,
    },
    /// A manifest was written and synced. Recorded after the sync returned, like
    /// `SstWritten`.
    ManifestWritten {
        /// The manifest's number, which names the file.
        number: u64,
        /// Every log record up to this is in an SSTable it lists.
        flushed_seq: u64,
        /// The tables it lists, by number.
        tables: Vec<u64>,
    },
    /// A compaction's outputs are written and synced (SPEC §2.5, D-023); the manifest
    /// listing them in place of the inputs is written next, `CURRENT` switched to it,
    /// the outputs put in service and the inputs deleted. Recorded before the manifest
    /// is written, since a crash can leave the manifest whole on disk, and `CURRENT`
    /// naming it, without the syncs that would have reported either.
    CompactionWritten {
        /// The level compacted; the outputs sit one deeper.
        level: u8,
        /// The manifest that will list the outputs.
        manifest: u64,
        /// The tables merged: the level's and the deeper level's that overlapped.
        inputs: Vec<u64>,
        /// The tables written, each with the first and last user key it holds.
        outputs: Vec<(u64, Bytes, Bytes)>,
        /// The oldest snapshot version live when the merge began: a write hidden by
        /// a newer one at or below it was dropped.
        snapshot: u64,
        /// Writes dropped because a newer write of the key hid them.
        dropped_versions: u64,
        /// Tombstones dropped because no older write of the key lay below.
        dropped_tombstones: u64,
    },
    /// The replacement of a set of spans is written and synced: the tables that held
    /// the spans' writes below `seq` taken out, those that also held keys outside
    /// them rewritten without them, the installed tables written, every write in
    /// them at `seq`, and the repair's table, if the install carries one, every
    /// write in it at the repair's own number. The manifest that makes all of it the
    /// state in one switch is written next. Recorded before that manifest is
    /// written, like `CompactionWritten`.
    // PROPOSED(D-054): the live install of a span, in one manifest switch.
    // PROPOSED(D-068): several spans and the receiver's repair, in that one switch.
    SpanInstalled {
        /// The manifest that lists the result.
        manifest: u64,
        /// The spans, sorted and disjoint: each one's first key and the key past its
        /// last.
        spans: Vec<(Bytes, Bytes)>,
        /// The sequence number every installed write carries: the install's own log
        /// record, above every write the engine had taken when it was asked.
        seq: u64,
        /// Every table taken out of service, the rewritten ones' originals included.
        removed: Vec<u64>,
        /// Each rewritten table: its original, its replacement, and the
        /// replacement's first and last user key.
        rewritten: Vec<(u64, u64, Bytes, Bytes)>,
        /// The installed tables, each with its first and last user key.
        added: Vec<(u64, Bytes, Bytes)>,
        /// The repair's table, if the install carries a repair: the number every
        /// write in it carries, the record after `seq`, which holds no write; the
        /// table's number; and its first and last user key.
        repair: Option<(u64, u64, Bytes, Bytes)>,
    },
    /// An install or a range delete was in force, its switch durable, and deleting
    /// the tables it took out or the log segments at or below its number failed.
    /// The install still resolves as made; what it left is removed as orphans at
    /// the next open, or by the next flush's deletion of the log.
    // PROPOSED(D-054): an error after the switch does not undo the install.
    InstallCleanupFailed {
        /// The install's sequence number.
        seq: u64,
        /// The error's text.
        error: String,
    },
    /// A compaction deleted an input table once the manifest no longer listed it.
    SstDeleted {
        /// The table's number.
        number: u64,
    },
    /// `CURRENT` was pointed at a manifest by rename and the directory synced: the
    /// manifest is now the one recovery reads.
    CurrentSwitched {
        /// The manifest's number.
        manifest: u64,
    },
    /// Recovery refused the store: `CURRENT` or the manifest it names cannot be read
    /// and no fallback was allowed or intact (D-022). Nothing on disk was touched.
    OpenRefused {
        /// Why, as the error says it.
        reason: String,
    },
    /// The engine was quiesced: no flush, no compaction and no log segment
    /// deleted from here on. An engine whose recovery lost writes in the middle
    /// of the state is itself the damaged thing, and a flush of what that
    /// recovery replayed would rewrite the manifest without the dropped table
    /// and delete the log segments that held its records — the loss laundered
    /// away (D-044).
    // D-044: a durable refusal, and a refused engine that does no work.
    EngineQuiesced {
        /// The store directory.
        dir: PathBuf,
        /// Why it was quiesced.
        reason: &'static str,
    },
    /// Another store takes the place of this engine's, while a flush or a compaction of it was under
    /// way or a memtable waited for one. The engine begins nothing more, and the owner waits for
    /// the end of what was under way before it touches the directory. An engine that had nothing to
    /// do is replaced without this.
    // D-303: the engine that an install replaces.
    EngineRetired {
        /// The store directory.
        dir: PathBuf,
    },
    /// New work waits for the engine from here on: as many full memtables wait for its flusher as
    /// may, or will once what is under way has come to its memtable. The disk is slower than the
    /// writers. The first that waits says it, for all that come while somebody waits.
    // D-331: the full memtables have a bound.
    EngineFull {
        /// The store directory.
        dir: PathBuf,
        /// How many full memtables wait for the flusher.
        memtables: u64,
    },
    /// The last of those who waited for the engine goes on. This or
    /// [`EngineWaitGivenUp`](Self::EngineWaitGivenUp) is the end of each [`EngineFull`](Self::EngineFull).
    // D-331: the full memtables have a bound.
    EngineHasRoom {
        /// The store directory.
        dir: PathBuf,
        /// For how long somebody has waited without a break.
        waited: Duration,
    },
    /// The last of those who waited for the engine waits no more and did not go on. So nobody waits, and
    /// whether the engine has room is not said.
    // D-331: the full memtables have a bound.
    EngineWaitGivenUp {
        /// The store directory.
        dir: PathBuf,
        /// For how long somebody has waited without a break.
        waited: Duration,
    },
    /// Recovery could not read the manifest `CURRENT` names, or `CURRENT` itself, and
    /// used an older manifest whose every table is intact; everything flushed after
    /// it is lost.
    ManifestFallback {
        /// The manifest `CURRENT` named; 0 when `CURRENT` could not be read.
        from: u64,
        /// The one used instead; 0 is the empty state.
        to: u64,
    },
    /// Recovery could not read an SSTable the manifest lists, or found another table in
    /// its place, and dropped it; the writes in its sequence range are lost.
    SstDropped {
        /// The table's number.
        number: u64,
        /// The lowest sequence number the manifest says it held.
        first_seq: u64,
        /// The highest.
        max_seq: u64,
        /// The smallest key the manifest says it held: what attributes the loss to the
        /// ranges whose keys it covers (#45; D-113).
        first_key: Bytes,
        /// The largest.
        last_key: Bytes,
        /// What was wrong with it: `missing`, `unreadable`, `corrupt`, or the first field
        /// in which an intact table differs from the manifest's entry (D-233).
        reason: &'static str,
    },
    /// Recovery removed a file no manifest refers to: an SSTable or manifest whose
    /// flush or switch did not complete.
    OrphanRemoved {
        /// The file.
        path: PathBuf,
    },
    /// The log deleted a segment whose records are all in SSTables.
    WalSegmentDeleted {
        /// The segment.
        segment: u64,
    },
    /// One step of a task of the real program took longer than its watch lets pass without a word. The
    /// program has one thread, so nothing else ran meanwhile. Never in the simulator, where a step takes no
    /// time.
    // D-298
    LongStep {
        /// The task: `main` for the program's own, `net` for one of the transport.
        name: &'static str,
        /// How long the step took, or has taken so far.
        nanos: u64,
        /// Whether it is over. The watch traces one that goes on, once.
        ended: bool,
    },
    /// A call of the real program to the disk has not returned for longer than its watch allows. The process
    /// ends after this event. Never in the simulator.
    // D-298
    DiskCallHangs {
        /// What was asked of the disk.
        call: &'static str,
        /// The file or the directory that it was about.
        path: String,
        /// How long the call has been open.
        nanos: u64,
    },
    /// A node of the cluster cannot be reached. The real transport tries again and again, and says this once,
    /// until [`PeerReached`](TraceEvent::PeerReached) ends it. Never in the simulator.
    // D-299
    PeerUnreachable {
        /// The node that cannot be reached.
        node: u64,
        /// Its address.
        addr: SocketAddr,
        /// Why not.
        error: String,
    },
    /// A node that could not be reached is there again. Never in the simulator.
    // D-299
    PeerReached {
        /// The node that is there.
        node: u64,
        /// Its address.
        addr: SocketAddr,
    },
    /// The connection to a node of the cluster has broken. The real transport makes another once it has something to
    /// send, and says this once a minute at most for each node. Never in the simulator.
    // D-328
    PeerConnectionBroken {
        /// The node at the other end.
        node: u64,
        /// Its address.
        addr: SocketAddr,
        /// Why.
        error: String,
    },
    /// The engine's flusher task stopped on an I/O error. The engine takes no write
    /// from here on, and the server on it ends with that error (D-294). In the
    /// simulator a correct engine has one only where a run refuses it a call to the
    /// disk.
    FlusherFailed {
        /// The error's text.
        error: String,
    },
    /// A checkpoint was written whole into a directory (SPEC §2.7, D-024): its
    /// tables, manifest and `CURRENT`, all synced.
    CheckpointWritten {
        /// The directory.
        dir: PathBuf,
        /// The version it is the state at.
        version: u64,
        /// Tables in it.
        tables: u64,
    },
    /// An immutable memtable was flushed and released.
    MemtableFlushed {
        /// The memtable's number.
        memtable: u64,
        /// The highest log sequence number it held.
        up_to: u64,
    },
    /// A Raft server's current term changed, with the role it took (RAFT.md §2).
    RaftTerm {
        /// The server.
        server: u64,
        /// The range the replica is of (SHARD.md §8). Today a server holds one
        /// group and every replica event carries its id.
        // PROPOSED(D-069): `range` on every `Raft*` event about a replica.
        range: u64,
        /// The new term.
        term: u64,
        /// The role: `follower`, `pre-candidate`, `candidate` or `leader`.
        role: &'static str,
        /// When the peer's message that the step behind this record took reached the
        /// server: the stamp its `net` task took as it received the frame, before the
        /// message waited in the inbox for the step. `None` when the step's input was
        /// no peer's message — a tick, a completion, a restatement at a start. It is
        /// at or before the record's decision time, and it lets a check ask whether
        /// the cause of a term change arrived before some instant without modelling
        /// the inbox (D-050).
        // PROPOSED(D-050): a term's record carries when the message its step took
        // was received.
        received: Option<Decision>,
    },
    /// A Raft server granted or refused a vote or a pre-vote.
    RaftVote {
        /// The server voting.
        server: u64,
        /// The range the replica is of (SHARD.md §8). Today a server holds one
        /// group and every replica event carries its id.
        // PROPOSED(D-069): `range` on every `Raft*` event about a replica.
        range: u64,
        /// The term voted in (the prospective term, for a pre-vote).
        term: u64,
        /// The candidate.
        candidate: u64,
        /// Whether the vote was granted.
        granted: bool,
        /// Whether it was a pre-vote.
        pre: bool,
    },
    /// A Raft server became leader.
    RaftLeader {
        /// The server.
        server: u64,
        /// The range the replica is of (SHARD.md §8). Today a server holds one
        /// group and every replica event carries its id.
        // PROPOSED(D-069): `range` on every `Raft*` event about a replica.
        range: u64,
        /// Its term.
        term: u64,
        /// Its last log index on election.
        last_index: u64,
    },
    /// A Raft server wrote an entry to its log.
    RaftAppend {
        /// The server.
        server: u64,
        /// The range the replica is of (SHARD.md §8). Today a server holds one
        /// group and every replica event carries its id.
        // PROPOSED(D-069): `range` on every `Raft*` event about a replica.
        range: u64,
        /// The entry's index.
        index: u64,
        /// The entry's term.
        entry_term: u64,
        /// A hash of the entry's payload, for log matching across servers.
        hash: u64,
    },
    /// A Raft server removed entries from its log on a conflict.
    RaftTruncate {
        /// The server.
        server: u64,
        /// The range the replica is of (SHARD.md §8). Today a server holds one
        /// group and every replica event carries its id.
        // PROPOSED(D-069): `range` on every `Raft*` event about a replica.
        range: u64,
        /// The first index removed.
        from_index: u64,
    },
    /// A Raft server's commit index advanced.
    RaftCommit {
        /// The server.
        server: u64,
        /// The range the replica is of (SHARD.md §8). Today a server holds one
        /// group and every replica event carries its id.
        // PROPOSED(D-069): `range` on every `Raft*` event about a replica.
        range: u64,
        /// Its term.
        term: u64,
        /// The new commit index.
        index: u64,
    },
    /// A Raft server applied an entry to its state machine.
    RaftApply {
        /// The server.
        server: u64,
        /// The range the replica is of (SHARD.md §8). Today a server holds one
        /// group and every replica event carries its id.
        // PROPOSED(D-069): `range` on every `Raft*` event about a replica.
        range: u64,
        /// The entry's index.
        index: u64,
        /// The entry's term.
        entry_term: u64,
        /// The hash of the entry's payload.
        hash: u64,
        /// The key a single-key command touches (SHARD.md §8); `None` for a no-op,
        /// a configuration entry, or a command that names no key.
        // PROPOSED(D-069): `key` and `effect` on `RaftApply`.
        key: Option<Bytes>,
        /// What applying the entry did (SHARD.md §8).
        // PROPOSED(D-069): `key` and `effect` on `RaftApply`.
        effect: ApplyEffect,
    },
    /// The membership in force on a server (RAFT.md §1). A configuration entry
    /// was appended, a truncation reverted to an earlier configuration, or
    /// startup or snapshot install restored the core's effective membership.
    RaftConfig {
        /// The server.
        server: u64,
        /// The range the replica is of (SHARD.md §8). Today a server holds one
        /// group and every replica event carries its id.
        // PROPOSED(D-069): `range` on every `Raft*` event about a replica.
        range: u64,
        /// The latest retained configuration entry's index, the snapshot floor
        /// when its configuration is in force, or zero for the initial configuration.
        index: u64,
        /// The voters, or the old voters while joint.
        old: Vec<u64>,
        /// The new voters while joint; empty otherwise.
        new: Vec<u64>,
        /// Whether the configuration is joint: elections and commits then need
        /// majorities of both voter sets.
        joint: bool,
        /// Members that receive entries and count for nothing (thesis §4.2.1).
        learners: Vec<u64>,
    },
    /// A Raft server took a snapshot of its state machine, or installed one a
    /// leader streamed to it (RAFT.md §1).
    RaftSnapshot {
        /// The server.
        server: u64,
        /// The range the replica is of (SHARD.md §8). Today a server holds one
        /// group and every replica event carries its id.
        // PROPOSED(D-069): `range` on every `Raft*` event about a replica.
        range: u64,
        /// The snapshot's last applied index.
        last_index: u64,
        /// That entry's term.
        last_term: u64,
        /// Whether the snapshot was taken here, rather than installed.
        taken: bool,
    },
    /// A Raft leader served a linearizable read (RAFT.md §1): at `index`, by its
    /// lease or after a read-index round.
    ///
    /// Traced by the server where the read is served, not by the core that
    /// confirmed it (SHARD.md §8): the value and `applied` are read at one engine
    /// version, so the record says which state the client was answered from.
    // PROPOSED(D-069): `RaftRead` moved from the core to the server, with `key`
    // and the applied index of the engine version it was served from.
    RaftRead {
        /// The server.
        server: u64,
        /// The range the replica is of (SHARD.md §8). Today a server holds one
        /// group and every replica event carries its id.
        // PROPOSED(D-069): `range` on every `Raft*` event about a replica.
        range: u64,
        /// The read index.
        index: u64,
        /// Whether the lease served it, rather than a heartbeat round.
        lease: bool,
        /// The key read.
        // PROPOSED(D-069)
        key: Bytes,
        /// The applied index of the engine version the value was read at: the
        /// value and this index come from one snapshot of the engine, so a check
        /// can place the read in the log's order.
        // PROPOSED(D-069)
        applied: u64,
    },
    /// The range leader served its applied descriptor through a confirmed Raft read (Q31), to
    /// whoever asked under a client's tag: the operator's record. The answer to a node that
    /// asks about its own replica is [`TraceEvent::RangeCollectionAnswered`].
    RangeDescriptorRead {
        /// The serving leader.
        server: u64,
        /// The addressed range.
        range: u64,
        /// The index confirmed by the lease or heartbeat round.
        index: u64,
        /// Whether the lease confirmed the read.
        lease: bool,
        /// The applied index of the engine version that supplied the descriptor.
        applied: u64,
        /// The returned generation, or none when this version carries no descriptor.
        generation: Option<u64>,
        /// The voters in the returned descriptor.
        voters: Vec<u64>,
    },
    /// The range leader served its applied descriptor to the collector of node `asker`, which
    /// asks whether the range dropped its replica (SHARD.md §7, Q27). Traced in place of
    /// `RangeDescriptorRead`, where the read is served and before the answer is sent. Voters
    /// that leave `asker` out are what it can delete that replica on, so check 14 asks of every
    /// one of these what the leader held then.
    // D-166
    RangeCollectionAnswered {
        /// The serving leader.
        server: u64,
        /// The range asked about.
        range: u64,
        /// The node whose collector asked.
        asker: u64,
        /// The read's number. A run's reads are numbered from the nonce its `RangesRestated`
        /// states, the first with the number after it, so this says which run of `asker` the
        /// answer is for.
        seq: u64,
        /// The index confirmed by the lease or heartbeat round.
        index: u64,
        /// Whether the lease confirmed the read.
        lease: bool,
        /// The applied index of the engine version that supplied the descriptor.
        applied: u64,
        /// The returned generation, or none when this version carries no descriptor.
        generation: Option<u64>,
        /// The voters in the returned descriptor.
        voters: Vec<u64>,
    },
    /// A node refused the descriptor read of `asker`'s collector, or took back one it had
    /// admitted: the asker hears `NotLeader`, naming nobody (SHARD.md §7, Q27). A core that does
    /// not lead refuses such a read at its step as it does any other, and that is not one of
    /// these.
    // D-166
    RangeCollectionRefused {
        /// The refusing server.
        server: u64,
        /// The range asked about.
        range: u64,
        /// The node the read names as its asker.
        asker: u64,
        /// Why.
        cause: CollectionRefusal,
    },
    /// A node holds the core of its own replica, which it is about to delete on a leader's
    /// answer that the range dropped it (SHARD.md §7, Q27). A held core takes no tick, no
    /// message and no request. The hold ends at the replica's `RangeRemoved`, at its
    /// [`TraceEvent::RangeCollectionReleased`], or where the node stops, which has neither
    /// record: at a crash, or on an error, such as a deletion that quiesces the engine. No other
    /// record says when it began: the answer comes before it and may be followed by none.
    // D-166
    RangeCollectionHeld {
        /// The server.
        server: u64,
        /// The range whose replica it holds.
        range: u64,
    },
    /// A node let the hold of a collection go with nothing deleted: something had changed since
    /// the leader's answer, or the mark or the deletion failed. The core goes on from where it
    /// stood.
    // D-166
    RangeCollectionReleased {
        /// The server.
        server: u64,
        /// The range whose replica it held.
        range: u64,
    },
    /// A Raft leader's drift guard stopped trusting a follower's promise (RAFT.md
    /// §1): the follower's clock moved against the leader's by more than the bound.
    RaftLeaseRevoked {
        /// The leader.
        server: u64,
        /// The range the replica is of (SHARD.md §8). Today a server holds one
        /// group and every replica event carries its id.
        // PROPOSED(D-069): `range` on every `Raft*` event about a replica.
        range: u64,
        /// The follower.
        follower: u64,
        /// How far the offset moved, in nanoseconds.
        offset_moved: u64,
    },
    /// A Raft leader asked a follower to take over (thesis §3.10): it sent TimeoutNow.
    RaftTransfer {
        /// The leader.
        server: u64,
        /// The range the replica is of (SHARD.md §8). Today a server holds one
        /// group and every replica event carries its id.
        // PROPOSED(D-069): `range` on every `Raft*` event about a replica.
        range: u64,
        /// The follower asked to lead.
        to: u64,
    },
    /// A Raft leader began to hand over (thesis §3.10): an operator asked for it. From here on
    /// it takes no new write and no change of voters. This ends with its office, or with
    /// [`TraceEvent::RaftHandOverEnded`].
    // D-250: a leader takes no new write while it hands over.
    RaftHandOver {
        /// The leader.
        server: u64,
        /// The range the replica is of (SHARD.md §8). Today a server holds one
        /// group and every replica event carries its id.
        // PROPOSED(D-069): `range` on every `Raft*` event about a replica.
        range: u64,
        /// The follower asked to lead.
        to: u64,
    },
    /// A Raft leader stopped handing over and was not replaced: one minimum election timeout
    /// has passed by its own ticks, or the other server is no voter any more. It takes writes
    /// again.
    // D-250: a leader takes no new write while it hands over.
    RaftHandOverEnded {
        /// The leader.
        server: u64,
        /// The range the replica is of (SHARD.md §8). Today a server holds one
        /// group and every replica event carries its id.
        // PROPOSED(D-069): `range` on every `Raft*` event about a replica.
        range: u64,
        /// The follower asked to lead.
        to: u64,
    },
    /// A Raft leader stepped down for want of a majority within an election timeout
    /// (check quorum, RAFT.md §1).
    RaftQuorumLost {
        /// The server.
        server: u64,
        /// The range the replica is of (SHARD.md §8). Today a server holds one
        /// group and every replica event carries its id.
        // PROPOSED(D-069): `range` on every `Raft*` event about a replica.
        range: u64,
        /// The term it led.
        term: u64,
        /// The followers that answered in the window and were not counted: those that
        /// answered only as refused servers, with no chunk of the leader's re-seed stream
        /// to them acknowledged in it (D-049), and re-seeded ones whose fence was not
        /// committed yet (D-212). Empty when no answer went uncounted.
        uncounted: Vec<u64>,
    },
    /// A Raft server started on what its store held: the term, the applied index
    /// and the last log index it resumes from. An apply durable at a crash but not
    /// yet traced shows here as the applied index being past the last `RaftApply`.
    RaftRecovered {
        /// The server.
        server: u64,
        /// The range the replica is of (SHARD.md §8). Today a server holds one
        /// group and every replica event carries its id.
        // PROPOSED(D-069): `range` on every `Raft*` event about a replica.
        range: u64,
        /// The term it resumes in.
        term: u64,
        /// The applied index on disk.
        applied: u64,
        /// The last log index on disk.
        last_index: u64,
        /// The store's incarnation number: 1 for a store started fresh, a fresh
        /// value on every store a re-seed rebuilt (RAFT.md §3). A leader that
        /// sees a follower answer with a different one forgets what it knew of
        /// the follower's log.
        // D-042: store incarnations, so a leader forgets what a
        // re-seeded follower forgot.
        incarnation: u64,
        /// What the disk said this replica is: marked refused and waiting for its
        /// re-seed, re-seeded and quarantined for the rest of its life on that
        /// store, or neither ([`RecoveredAs`]).
        ///
        /// A refusal is the node's and is traced once ([`TraceEvent::RaftRefused`]);
        /// what a *replica* carries out of it is per replica, and a restart is where
        /// it can be read. Without this field a replica that lost its refused mark
        /// in a crash restates exactly like one that never had anything to lose.
        // PROPOSED(D-081): a restatement says whether the replica is refused,
        // quarantined or neither (D-067).
        state: RecoveredAs,
    },
    /// A Raft leader proposed a client's request as a log entry (RAFT.md §4): the
    /// link from an operation of the history to the entry that carries it, so an
    /// abandoned operation can be closed by the entry's fate.
    RaftProposed {
        /// The server.
        server: u64,
        /// The range the replica is of (SHARD.md §8). Today a server holds one
        /// group and every replica event carries its id.
        // PROPOSED(D-069): `range` on every `Raft*` event about a replica.
        range: u64,
        /// The client process.
        client: u64,
        /// The operation's number within the process.
        seq: u64,
        /// The entry's index.
        index: u64,
        /// The entry's term.
        term: u64,
    },
    /// What a node found on its disk at a start, or at the look of a minute while it waits, and
    /// what it does about it (ananke#43).
    // D-306
    NodeIs {
        /// The node, as the program's configuration has it.
        node: u64,
        /// What was found, or why the node ends.
        found: String,
        /// Whether it runs, waits, goes on with what it had begun, or ends.
        does: &'static str,
        /// The number of its store, 0 where its disk has none.
        store: u64,
        /// The number of its cluster, 0 where it knows none.
        cluster: u64,
        /// How often the store was started, with this start.
        run: u64,
    },
    /// For whom a node waits that is a member of no cluster yet: as its wait begins, and each minute
    /// (ananke#43).
    // D-310
    NodeWaits {
        /// The node.
        node: u64,
        /// The first of the three that found. It alone takes the order to do so.
        first: u64,
        /// The node that has to do its part next. Before anything is founded that is the first of the
        /// three, which waits for its order.
        one: u64,
        /// The other one of whom that is so, 0 for none.
        other: u64,
        /// The number of its cluster, 0 where it knows none.
        cluster: u64,
    },
    /// A node that waits has taken an operator's order (ananke#43).
    // D-309
    NodeOrdered {
        /// The node.
        node: u64,
        /// The order.
        order: &'static str,
        /// The founding that the operator gives up with it, 0 for none.
        gives_up: u64,
    },
    /// What a node has told who gave it the last order, each time that this is something new.
    // D-309
    NodeTold {
        /// The node.
        node: u64,
        /// What the order comes to.
        told: &'static str,
        /// The node that it is about, or that the founding waits for. 0 is none.
        about: u64,
        /// The cluster that it is about, or the other node that the founding waits for. 0 is none.
        cluster: u64,
    },
    /// For what the order `replace` waits at this node, each time that this is something new (ananke#43).
    // D-323
    NodeReplaceWaits {
        /// The node that gets a new store.
        node: u64,
        /// For what.
        why: &'static str,
        /// The node that it waits for. 0 is none.
        of: u64,
        /// In how many ranges that node is not settled, where the order waits for this and it says so.
        ranges: Option<u32>,
    },
    /// A node has taken the first packet of another store since its start (ananke#43).
    // D-308
    NodeHears {
        /// The node.
        node: u64,
        /// The node that sent it.
        from: u64,
        /// That one's store.
        store: u64,
        /// The address that it came from.
        at: SocketAddr,
    },
    /// A node was thought to be at an address, and another one answers there (ananke#43).
    // D-311
    NodeElsewhere {
        /// The node that thought so.
        node: u64,
        /// The one that it thought to be there.
        thought: u64,
        /// The address.
        at: SocketAddr,
        /// The node that is there.
        answers: u64,
    },
    /// A node has answered another one, and its start cannot follow the last one that was known before it was
    /// asked. So it runs on an older copy of its disk (ananke#460).
    // D-311
    NodeOlder {
        /// The node that asked.
        node: u64,
        /// The one that has answered.
        answers: u64,
        /// The address where it did.
        at: SocketAddr,
        /// The number of its start.
        start: u64,
        /// That of the last one that was known.
        known: u64,
    },
    /// Another store has a node's number, and this node keeps to the one that it has on file (ananke#43).
    // D-314
    NodeTwoStores {
        /// The node that says so.
        node: u64,
        /// The node whose number it is. It can be the one that says so.
        of: u64,
        /// The address that told of the other store.
        at: SocketAddr,
        /// How many stores that number has had by what was told.
        count: u64,
        /// The other store.
        store: u64,
        /// How many it has had by what is on file.
        kept_count: u64,
        /// The store on file.
        kept: u64,
    },
    /// In how many ranges a node is not settled has changed, on one whose engine was built after a loss: it lacks
    /// them, or its replica there waits for its word (ananke#43).
    // D-320
    NodeUnsettled {
        /// The node.
        node: u64,
        /// How many. `None` is a node that does not know.
        ranges: Option<u32>,
        /// Whether the log has a line of it: once a minute at most, and as the node is settled.
        loud: bool,
    },
    /// A node drops packets of an address for this reason. It says so once a minute (ananke#43).
    // D-308
    NodeDrops {
        /// The node.
        node: u64,
        /// The address that they come from, or that they were to go to.
        at: SocketAddr,
        /// The node that the first one names as its sender, 0 for a client's and for one without a head.
        from: u64,
        /// The store that it names.
        store: u64,
        /// The cluster that it names.
        cluster: u64,
        /// Why.
        why: &'static str,
    },
    /// A node has written the file that says who it is, and the file is on its disk (ananke#43).
    // D-306
    NodeWritten {
        /// The node.
        node: u64,
        /// Its cluster's number.
        cluster: u64,
        /// Its store's.
        store: u64,
        /// How often the store was started.
        run: u64,
        /// Whether it is a member, or what order it is carrying out.
        state: &'static str,
        /// Whether its engine was built after a loss.
        // D-309
        rebuilt: bool,
        /// The nodes that it knows, itself too, in order.
        known: Vec<u64>,
        /// For each of them, how many stores its number has had.
        counts: Vec<u64>,
        /// For each of them, the last of those stores.
        stores: Vec<u64>,
    },
    /// A Raft server refused to start because its store's recovery lost state
    /// (RAFT.md §3): it takes part in nothing, no votes and no responses, until a
    /// snapshot re-seeds it.
    RaftRefused {
        /// The server.
        server: u64,
        /// Why.
        reason: String,
    },
    /// The most reads a replica has held registered at once so far, traced each time
    /// that high-water mark rises: at the registration, where the map is at its
    /// largest, and at a refusal, where a registration left behind first shows. A
    /// handful of records a run. The simulator holds it to `READS_OUTSTANDING`, the
    /// most that its clients can have in flight, so it names a server that leaves a
    /// read behind and a leader that keeps what it can never confirm (D-076, D-295).
    /// The server itself refuses by its own setting ([`TraceEvent::RaftReadsFull`]).
    /// A read that is confirmed and waits for its turn in the loop does not count
    /// (D-279).
    // PROPOSED(D-086): a replica's registered reads' high-water mark is traced.
    RaftReadsOutstanding {
        /// The server.
        server: u64,
        /// The range the replica is of.
        range: u64,
        /// The reads it holds registered now, more than it ever held before.
        outstanding: u64,
    },
    /// A replica refused a read as it came, since as many as its node's setting allows wait
    /// there for their confirmation. The client is told that it may ask again. The server is
    /// in order, and takes the next read once one of those has its answer.
    // D-295
    RaftReadsFull {
        /// The server.
        server: u64,
        /// The range the replica is of.
        range: u64,
        /// The reads that wait there, without the one that was refused.
        waiting: u64,
    },
    /// A server made a Raft message that does not fit into a frame, so it was not sent, and a copy of it never
    /// will be. Appends are cut to fit and nothing larger gets into a log, so no server should trace this. A
    /// node with ranges traces the first of a range and a receiver, and a server with one group each.
    // D-329: an append is cut by its bytes too.
    RaftMessageTooLarge {
        /// The server that made it.
        server: u64,
        /// The range that it is about.
        range: u64,
        /// The server that it is for.
        to: u64,
        /// Its length in bytes.
        len: usize,
    },
    /// A leader's reads changed sides, at an answer that showed it (RAFT.md §1): it and
    /// the followers able to confirm a read stopped, or started again, to form a majority
    /// of every voter set in force. A follower is able unless its latest AppendEntries
    /// answer echoed 0. Traced too where the answer dropped reads with no change of side.
    // D-129: a leader refuses a read it can never confirm.
    RaftReadsConfirmable {
        /// The leader.
        server: u64,
        /// The range the replica is of.
        range: u64,
        /// The leader's term.
        term: u64,
        /// Whether the leader can confirm a read now.
        confirmable: bool,
        /// The follower whose answer showed it.
        follower: u64,
        /// The pending unconfirmed reads this answer dropped.
        dropped: u64,
    },
    /// A leader began a round of heartbeats for the reads that wait for one, where reads share
    /// their rounds (RAFT.md §1).
    // D-297: reads share a round.
    RaftReadRound {
        /// The leader.
        server: u64,
        /// The range the replica is of.
        range: u64,
        /// The leader's term.
        term: u64,
        /// How many reads the round is for.
        reads: u64,
    },
    /// A leader refused a read no round can ever confirm: no lease held, and it and the
    /// followers able to confirm form no majority of some voter set in force (RAFT.md §1).
    // D-129: a leader refuses a read it can never confirm.
    RaftReadRefused {
        /// The leader.
        server: u64,
        /// The range the replica is of.
        range: u64,
        /// The leader's term.
        term: u64,
    },
    /// One replica of a node whose shared engine was refused whole (Q15; SHARD.md
    /// §11, storage 8, §12's "A loss in the shared engine").
    ///
    /// A node owns one engine (Q2), so a loss in it is not one range's: every replica
    /// the node holds is refused with it. `RaftRefused` says the *node* refused and
    /// stays range-less, as §8 fixes it (SHARD.md:1132-1136); this event names one
    /// replica the refusal took down, one per range the node holds, traced with it.
    ///
    /// It exists because of *when* a refusal is known. `RaftRefused` is traced before
    /// the store opens — the refusal is what stops it opening — so at that instant the
    /// node has restated nothing and holds no store to ask. What it does have is its
    /// configuration: the ranges §2 fixes at bootstrap are in `ServerConfig` before
    /// anything touches a disk, so the node names them here and a reader of the trace
    /// need not guess. That is the whole reason this event carries `range` while
    /// `RaftRefused` does not: a reader that took "the ranges it holds" from the run's
    /// ranges instead would mark a node down for ranges it never held and for ranges
    /// created after it was refused, and silently exempt those ranges from the checks
    /// about time (`Report::ranges_with_a_majority_up`).
    ///
    /// The replica is down from here until its own re-seed installs and its
    /// restatement's `RaftRecovered` says so (RAFT.md §3), per replica and not per
    /// node. The durable per-replica refused mark the re-seed then writes into the
    /// node's *new* engine is `RaftReseeded`, which §8 already keeps per replica: this
    /// event is the refusal, that one is the mark.
    // PROPOSED(D-077): Q15's whole-node refusal, and the re-seed per replica.
    RaftReplicaRefused {
        /// The node.
        server: u64,
        /// The range this refused replica holds.
        range: u64,
    },
    /// A Raft server says that it has failed. In a start that means that the start has ended. After
    /// that it means that the server stops: at an error of an append, of a read, of an apply, of
    /// its engine's flusher or of its socket (D-294). In two cases it goes on: where it finds that it
    /// has left confirmed reads behind, and where the store of one range does not open after its
    /// install, which a node with ranges then serves no more until its next start. The simulator
    /// raises an I/O error only where a test asks its disk to refuse an operation, or ends a socket.
    RaftServerFailed {
        /// The server.
        server: u64,
        /// The error.
        reason: String,
    },
    /// A Raft server's inbox was full and a message was dropped before the core saw
    /// it (RAFT.md §3): the oldest heartbeat first, never an AppendEntries with
    /// entries.
    RaftInboxDropped {
        /// The server.
        server: u64,
        /// The range the replica is of (SHARD.md §8). Today a server holds one
        /// group and every replica event carries its id.
        // PROPOSED(D-069): `range` on every `Raft*` event about a replica.
        range: u64,
        /// The kind of message dropped.
        kind: &'static str,
    },
    /// A Raft server compacted its log to a snapshot (RAFT.md §1): every entry at
    /// or below `through` is deleted from the log, the snapshot standing in for
    /// them.
    RaftCompacted {
        /// The server.
        server: u64,
        /// The range the replica is of (SHARD.md §8). Today a server holds one
        /// group and every replica event carries its id.
        // PROPOSED(D-069): `range` on every `Raft*` event about a replica.
        range: u64,
        /// The highest index removed: the snapshot's last index.
        through: u64,
    },
    /// A Raft server that refused to start on a store that lost state is running in
    /// re-seed mode, or serving on a store a re-seed rebuilt (RAFT.md §3): it
    /// replicates and applies, and counts for commit majorities once its leader has
    /// committed a fence behind the loss ([`TraceEvent::RaftFenced`]), but grants no vote
    /// and no pre-vote and makes no lease promise for the rest of its life on that
    /// store, because the lost state may have included a vote.
    RaftReseeded {
        /// The server.
        server: u64,
        /// The range the replica is of (SHARD.md §8). Today a server holds one
        /// group and every replica event carries its id.
        // PROPOSED(D-069): `range` on every `Raft*` event about a replica.
        range: u64,
    },
    /// A Raft leader put a fence behind a follower's loss (RAFT.md §1): the follower
    /// answered with the re-seeded mark, so the store it lost may have voted for a candidate
    /// that has not taken office yet. The leader appends a no-op at `index` in the same step,
    /// traced after this, and counts the follower in no majority until that entry is
    /// committed without it. Once for a leader's term and a follower, and once more for a
    /// server that a change of the voters brings back.
    // D-212: a re-seeded follower counts behind a fence.
    RaftFenced {
        /// The leader.
        server: u64,
        /// The range the replica is of (SHARD.md §8).
        range: u64,
        /// The leader's term.
        term: u64,
        /// The follower whose loss it is.
        follower: u64,
        /// The index of the leader's no-op.
        index: u64,
    },
    /// A replica on a store a re-seed built took its leader's word that its loss is settled
    /// (RAFT.md §1): the fence behind the loss is committed, so the vote that the lost store
    /// may have given can elect nobody any more. The word is durable with the replica's
    /// quarantine mark, and its answers carry the re-seeded mark no more. It stays
    /// quarantined. Traced once the word is durable, so at most once for a store. A restart
    /// does not state it again.
    // D-212: a re-seeded follower counts behind a fence.
    RaftReseedSettled {
        /// The server.
        server: u64,
        /// The range the replica is of (SHARD.md §8).
        range: u64,
        /// The term of the leader that said so.
        term: u64,
    },
    /// A replica on a store that a re-seed built votes again (RAFT.md §1): the word that its loss is settled said too
    /// that this store holds the leader's fence. It is a store like any other from then on. Traced beside
    /// [`TraceEvent::RaftReseedSettled`], and only where such a store votes again.
    ///
    /// A start whose store keeps the word says it once more, with `restored`, right after its
    /// [`TraceEvent::RaftRecovered`], and so does an install into such a store: a crash can come between the word on the
    /// disk and its first line here.
    // D-315: a store that was built after a loss votes again.
    RaftVotesAgain {
        /// The server.
        server: u64,
        /// The range the replica is of (SHARD.md §8).
        range: u64,
        /// The term of the leader that said so, or the store's own where the word was restored.
        term: u64,
        /// Where the store's log ended when the word came.
        last_index: u64,
        /// Whether the word was read from the store, and no leader has just said it.
        // D-316
        restored: bool,
    },
    /// A receiver told a sender to start its snapshot stream over (RAFT.md:203-212),
    /// and **why**.
    ///
    /// The node has two reasons to say it and the sender cannot tell them apart from
    /// the message alone: the stream's identity changed under the assembly, or the
    /// node is assembling as many streams as its per-node cap allows and this is not
    /// one of them (Q14, D-075). They mean different things — the first is a stream
    /// that must begin again, the second is a stream that must wait — and a trace that
    /// did not separate them could not tell a node making no progress from a node
    /// politely queueing. Without this event the whole path is invisible: a run that
    /// restarted a stream six hundred times looked exactly like one that restarted
    /// none.
    // PROPOSED(D-083): the node's start-over is traced, with its reason.
    RaftSnapshotStartOver {
        /// The receiving server.
        server: u64,
        /// The range the replica is of (SHARD.md §8).
        range: u64,
        /// The sender being told to start over.
        from: u64,
        /// Why: see [`StartOver`].
        reason: StartOver,
    },
    /// What a range's replica holds after a live install switched (D-066), read back
    /// from the engine at the switch and reported so a check can compare it with what
    /// the take that fed it put in.
    ///
    /// Counting events says a stream flowed; it says nothing about what landed. A take
    /// that dropped the range's user keys, or one that carried the leader's log into
    /// the receiver's store, produces exactly the same events as a correct one — which
    /// is why this carries the state rather than the fact.
    // PROPOSED(D-083): what an install installed is read back and traced.
    RaftSnapshotState {
        /// The server.
        server: u64,
        /// The range.
        range: u64,
        /// The snapshot's last index: what pairs this with the take that made it.
        last_index: u64,
        /// That entry's term.
        last_term: u64,
        /// The applied index the replica carries after the switch.
        applied: u64,
        /// How many of the range's user keys it holds.
        user_keys: u64,
        /// An order-independent digest of those keys and their values.
        user_digest: u64,
        /// How many Raft log keys it holds. A live install streams none, so this is
        /// the kept tail's length and nothing else (D-083).
        log_keys: u64,
    },
    /// The keys that a node reads, behind an install onto a replica, in the part of the range's
    /// span that the install gave up: the switch replaced the span that the range had, and the
    /// snapshot's is less. `RaftSnapshotState` beside it is of the snapshot's span alone. Traced
    /// only where there is such a key.
    ///
    /// **Decided where the engine numbered the switch** (D-047). The keys are of two kinds, by the
    /// number of the write that the engine serves each from. An older one is a key that the
    /// switch left. A newer one was written since. It is not the install's if another range's
    /// entry wrote it, and SHARD.md §8's check 24 asks that.
    // D-216
    RaftSnapshotLeft {
        /// The server.
        server: u64,
        /// The range.
        range: u64,
        /// The snapshot's last index.
        last_index: u64,
        /// That entry's term.
        last_term: u64,
        /// The keys, as the engine holds them and in order, whose write is numbered no later than
        /// the switch and the repair that it carried.
        older: Vec<Bytes>,
        /// Those whose write is numbered after that.
        newer: Vec<Bytes>,
    },
    /// A node holds the core of its own replica for a live install of the range (D-066): the
    /// stream is whole, and the core takes no tick, no message and no request until the hold ends.
    /// It ends at the switch, with the restored replica's `RaftRecovered`, or with no switch, at a
    /// [`TraceEvent::RaftSnapshotReleased`]. A crash ends it with neither record, and so does the
    /// run's end.
    ///
    /// Traced by the node's `raft` task in the step that takes the hold. The records at the two
    /// ends are dated back to that step, so they say as much of a hold that ends in one of them.
    /// Of one that a crash cuts, or that the node never ends, this is the only record.
    // D-237
    RaftSnapshotHeld {
        /// The server.
        server: u64,
        /// The range whose replica it holds.
        range: u64,
    },
    /// A range's live install let the range's hold go with no replica restored
    /// (D-066): the install was abandoned (the staged bytes unusable, the snapshot
    /// overlapping, the store caught up, the stream gone) or its switch rebuilt no
    /// replica, and the range goes on with the core it had, which now steps the work
    /// held meanwhile.
    ///
    /// Traced by the node's `raft` task where it lets the hold go, and **decided at the
    /// install's decision**, the step that took the hold (D-047). So the one record
    /// carries both ends of the hold: its decision time is where the core stopped
    /// taking ticks and its durability time where it took them again. A hold that ends
    /// in a switch says the same with two records, the switch's completion
    /// (`RaftSnapshot`, decided at the hold) and the restored replica's
    /// `RaftRecovered`. Without this record a hold that ended with no switch could not
    /// be told from a core that was running. Where the hold begins has a record of its own
    /// since D-237, [`TraceEvent::RaftSnapshotHeld`].
    // PROPOSED(D-134): a hold let go with no switch is traced.
    RaftSnapshotReleased {
        /// The server.
        server: u64,
        /// The range whose hold was let go.
        range: u64,
    },
    /// A job of a range waited on its node for the range's install or its collection, or the
    /// install for a job, and the one that waited goes on (SHARD.md §5). The node's `apply` task
    /// holds the range for each job of it, an entry, a take or a record. Its `snapshot` task holds
    /// it from the install's last look at the store until the replica that the switch built is in
    /// place, and for the whole of a collection. The two never run together. A collection waits
    /// for no job: it is given up. An install into a placeholder that waits says nothing.
    ///
    /// Traced where the wait ended, and **decided where it began** (D-047), so the one record
    /// says how long it was. Where the range was free nothing is traced, so a run in which the
    /// two never meet has no such record.
    // D-220
    RaftSwitchWaited {
        /// The server.
        server: u64,
        /// The range that was held.
        range: u64,
        /// Whether the install waited, for a job. If not, a job waited, for the install or for a
        /// collection of the range.
        install: bool,
    },
    /// A snapshot stream was resumed (RAFT.md §1): the sender re-sent from the last
    /// acknowledged offset of the last file after loss, rather than from zero.
    RaftSnapshotResumed {
        /// The sending server.
        server: u64,
        /// The range the replica is of (SHARD.md §8). Today a server holds one
        /// group and every replica event carries its id.
        // PROPOSED(D-069): `range` on every `Raft*` event about a replica.
        range: u64,
        /// The receiver.
        to: u64,
        /// The offset within the current file the stream resumed from.
        offset: u64,
    },
    /// A leader gave a snapshot stream up on RAFT.md's resend bound: the chunk outstanding
    /// on it fell due once more than the bound allows with no answer from the follower
    /// since it was last answered, and the stream ends without asking for a fresh take.
    /// It is the bound reached, and on a receiver that answers what it holds it means the
    /// follower went silent or the network lost every exchange in that time.
    // PROPOSED(D-127): the resend bound's give-up is traced.
    RaftSnapshotGaveUp {
        /// The leader.
        server: u64,
        /// The range.
        range: u64,
        /// The follower.
        to: u64,
    },
    /// A Raft server adopted a completed snapshot install at its start (RAFT.md
    /// §1): the staged store was copied into the server's store directory and
    /// its `CURRENT` switched to it, and the incarnation that follows runs on the
    /// installed state. The switch is the store's point of no return, so it is
    /// traced like every other store switch (D-024).
    // D-041: the crash-safe adoption and the store identity marker.
    RaftAdopted {
        /// The server.
        server: u64,
    },
    /// A Raft leader forgot what it knew of a follower's log: the follower
    /// answered with a store incarnation other than the one the leader had
    /// recorded for it, so its log may have lost entries it once acknowledged
    /// (a re-seed, RAFT.md §3), and the leader's match index, next index,
    /// pipeline, probe and snapshot designation for it start over.
    // D-042: store incarnations, so a leader forgets what a re-seeded
    // follower forgot.
    RaftProgressReset {
        /// The leader.
        server: u64,
        /// The range the replica is of (SHARD.md §8). Today a server holds one
        /// group and every replica event carries its id.
        // PROPOSED(D-069): `range` on every `Raft*` event about a replica.
        range: u64,
        /// The follower whose progress was reset.
        follower: u64,
        /// The incarnation the follower answered with.
        incarnation: u64,
    },
    /// A Raft server deleted an old version of a snapshot: a checkpoint directory
    /// that is no longer the record's and that no stream reads (D-043).
    RaftSnapshotDeleted {
        /// The server.
        server: u64,
        /// The range the replica is of (SHARD.md §8). Today a server holds one
        /// group and every replica event carries its id.
        // PROPOSED(D-069): `range` on every `Raft*` event about a replica.
        range: u64,
        /// The version's last applied index.
        last_index: u64,
        /// The version's take number.
        take: u64,
    },
    /// A Raft leader was asked for a checkpoint at the index its record already
    /// names, and answered with the recorded version instead of taking a second
    /// one of the same state (D-043).
    RaftSnapshotReused {
        /// The server.
        server: u64,
        /// The range the replica is of (SHARD.md §8). Today a server holds one
        /// group and every replica event carries its id.
        // PROPOSED(D-069): `range` on every `Raft*` event about a replica.
        range: u64,
        /// The version's last applied index.
        last_index: u64,
        /// The version's take number.
        take: u64,
    },
    /// A Raft leader opened a snapshot stream to a follower (D-043):
    /// `streams` is how many streams it now services at once, each pinned to
    /// the version it opened.
    RaftSnapshotStreams {
        /// The leader.
        server: u64,
        /// The range the replica is of (SHARD.md §8). Today a server holds one
        /// group and every replica event carries its id.
        // PROPOSED(D-069): `range` on every `Raft*` event about a replica.
        range: u64,
        /// The follower the new stream feeds.
        to: u64,
        /// Streams in flight from this leader, the new one included.
        streams: u64,
    },
    /// A leader's stream to a follower was answered `Overlaps` (SHARD.md §5's overlap
    /// rule, Q27): the follower's node holds another initialised replica the snapshot's
    /// span overlaps, so nothing was installed. Or the follower's node has left the range,
    /// and the snapshot is from before that (SHARD.md §7). The follower's own
    /// [`TraceEvent::RaftSnapshotStartOver`] says which. The leader ends the stream here and
    /// streams again after a minimum election timeout
    /// ([`TraceEvent::RaftSnapshotRestream`]); nothing is counted against RAFT.md's
    /// restart bound.
    // D-110: the leader's half of the overlap rule.
    // D-211: and of the rule on a node that comes back.
    RaftSnapshotOverlapped {
        /// The leader.
        server: u64,
        /// The range.
        range: u64,
        /// The follower that refused.
        to: u64,
        /// The refused snapshot's last index.
        last_index: u64,
    },
    /// The minimum election timeout after a [`TraceEvent::RaftSnapshotOverlapped`] has
    /// passed and the leader lets its range's core stream again: from a fresh take
    /// when `retake`, because the checkpoint predates the range's last split, merge or change
    /// of voters and only a newer snapshot can stop overlapping, or can be from after the
    /// follower's removal, and otherwise from the same checkpoint, the overlap being the
    /// receiver's to clear (SHARD.md §5, Q27; §7).
    // D-110: the leader's half of the overlap rule.
    // D-211: and of the rule on a node that comes back.
    RaftSnapshotRestream {
        /// The leader.
        server: u64,
        /// The range.
        range: u64,
        /// The follower.
        to: u64,
        /// Whether the next stream is from a fresh take.
        retake: bool,
    },
    /// A node gave the receive slot of one snapshot stream to another: every slot was taken,
    /// `by`'s stream asked for one, and `from`'s had got no further for longer than a leader
    /// goes on with a chunk that nobody answers, and as long again (RAFT.md §1).
    // D-238: a slot whose stream stands still goes to one that asks.
    RaftSnapshotSlotPassed {
        /// The receiving node.
        server: u64,
        /// The range whose stream lost the slot.
        range: u64,
        /// The sender of that stream.
        from: u64,
        /// The range whose stream has the slot now.
        by_range: u64,
        /// The sender of that one.
        by: u64,
    },
    /// A leader's `matched` for a follower rose for the first time under the store
    /// incarnation the follower's answer carried: the first rise after the leader
    /// recorded that incarnation, whether as its first record or by a change
    /// (D-042). The re-add window assertion of SHARD.md §8 reads it, and the
    /// leader is the record's node.
    // PROPOSED(D-069): SHARD.md §8's event, emitted here; the core already does
    // the work it reports.
    RaftMatchStarted {
        /// The range.
        range: u64,
        /// The follower whose match rose.
        follower: u64,
        /// The store incarnation the follower's answer carried.
        incarnation: u64,
        /// The match index the rise reached.
        matched: u64,
    },
    /// A leader left out an answer by which a follower holds more of the log than the leader has
    /// itself. A leader only appends, so no such answer is about its log. It takes a range id that
    /// two ranges were given, and the correct node never traces it.
    // D-251: a leader counts no answer that says more than its own log holds.
    RaftAnswerBeyondLog {
        /// The leader.
        server: u64,
        /// The range.
        range: u64,
        /// The leader's term.
        term: u64,
        /// Whose answer it was.
        follower: u64,
        /// How far the follower holds the log, by the answer.
        matched: u64,
        /// Where the leader's log ends.
        last: u64,
    },
    /// A leader ended a catch-up round for a learner (SHARD.md §7, thesis §4.2.1). An
    /// answer with the re-seeded mark ends none, and none ends while the learner's fence is
    /// open (D-212). The leader is the record's node.
    // PROPOSED(D-069): SHARD.md §8's event, emitted here; the core already does
    // the work it reports.
    RaftLearnerRound {
        /// The range.
        range: u64,
        /// The learner.
        learner: u64,
        /// Where the round started from: 0 for the first round, and for a later one
        /// the match index of the answer that ended the round before it (D-196). 0 again
        /// where the learner lost its store and its catch-up started over (D-212).
        from_index: u64,
        /// The index the round ran to, which the answer that ends the round
        /// acknowledges: for the first round, the no-op the leader appended when it
        /// accepted the change; for a later one, the leader's last index when the
        /// round started (D-196). For a catch-up that started over, the no-op that the
        /// leader appended for it (D-212).
        to_index: u64,
        /// How many of the leader's ticks the round took.
        ticks: u64,
        /// Whether the round ended the catch-up: it ran inside the minimum
        /// election timeout.
        caught_up: bool,
    },
    /// A leader accepted a `Change` (SHARD.md §8): it held none in flight, so the
    /// change became this leader's. The leader is the record's node.
    // PROPOSED(D-069): SHARD.md §8's event, emitted here; the core already does
    // the work it reports.
    RaftChangeAccepted {
        /// The range.
        range: u64,
        /// The voters the change asks for.
        voters: Vec<u64>,
        /// The leader's applied index when it accepted.
        applied: u64,
        /// The leader's term.
        term: u64,
    },
    /// A leader gave up a change that it had accepted and not proposed yet, because a server
    /// that the change was to add had been silent for ten maximum election timeouts
    /// (RAFT.md §1, thesis §4.2.1), or a voter that it keeps and cannot do without had given no
    /// answer without the re-seeded mark for as long (D-317). The change is over: no joint entry
    /// follows for it, and the leader takes another change. The configuration in force is what
    /// it was. The leader is the record's node.
    // D-245: a change whose new server is silent is given up.
    RaftChangeGivenUp {
        /// The range.
        range: u64,
        /// The voters that the change asked for.
        voters: Vec<u64>,
        /// The server that was silent, or the voter that had no store or not the word: the first in
        /// order where several were. One that the change was to add comes before one that it keeps.
        silent: u64,
        /// The leader's term.
        term: u64,
    },
    /// A replica of a range was initialised (SHARD.md §8): at bootstrap, at a
    /// split's apply, or at an install on a node that held no initialised replica
    /// of the range.
    // PROPOSED(D-069): defined and exported here; emitted by the stage that
    // builds what it reports (SHARD.md §11, raft 12; Stages B to E).
    RangeCreated {
        /// The range.
        range: u64,
        /// Why the replica was created.
        cause: RangeCause,
        /// The range it was split from, for a split; `None` otherwise.
        parent: Option<u64>,
        /// The span's first key.
        start: Bytes,
        /// The key past the span's last.
        end: Bytes,
        /// The descriptor's generation.
        generation: u64,
        /// The descriptor's voters.
        voters: Vec<u64>,
        /// The replica's floor index: the log starts above it.
        floor_index: u64,
        /// That index's term.
        floor_term: u64,
        /// The replica's incarnation, drawn at this creation (Q26).
        incarnation: u64,
    },
    /// A replica's descriptor changed at an apply, was changed by an install onto
    /// an initialised replica, or was restated at its node's start (SHARD.md §8).
    // PROPOSED(D-069): defined and exported here; emitted by the stage that
    // builds what it reports.
    RangeDescriptor {
        /// The range.
        range: u64,
        /// The index the descriptor took this value at: the apply's. A restatement
        /// and an install do not keep it and carry the replica's applied index here
        /// too, as `applied` (D-107).
        index: u64,
        /// The replica's applied index: the snapshot's last index for an install,
        /// the replica's own at a restatement.
        applied: u64,
        /// The span's first key.
        start: Bytes,
        /// The key past the span's last.
        end: Bytes,
        /// The descriptor's generation.
        generation: u64,
        /// The descriptor's voters.
        voters: Vec<u64>,
        /// The range's state.
        state: RangeState,
    },
    /// A node has restated every replica it holds (SHARD.md §8): the end of its
    /// restatement at a start.
    // PROPOSED(D-069): defined and exported here; emitted by the stage that
    // builds what it reports.
    // D-107: emitted at every start of a node.
    RangesRestated {
        /// The ranges restated, sorted: every initialised replica the node holds, one
        /// with a descriptor (D-107).
        ranges: Vec<u64>,
        /// The run nonce this start drew (SHARD.md §5, Q17), which every refill the run
        /// sends carries and every `RangeIdsLeased` granted to the run names: check 18
        /// holds a split's right half to a block of the run that led it. The run's collection
        /// reads are numbered from it too, and check 14 reads which run an answer is for
        /// (D-166).
        // PROPOSED(D-137): the run stated at the node's start.
        run: u64,
        /// Every range that the node has left, sorted, with the generation at which it was told
        /// that it is out: the marks that the start read back (SHARD.md §7). No replica of the
        /// range is made on the node from a state below that. The deletion that a mark was
        /// written for may not have happened, and the node may hold the range again since. Then
        /// it is in `ranges` too. A range that has ended has its
        /// mark at `u64::MAX`, which stands for *never* ([`RemovalKept::excluded_at`]).
        // D-211
        departed: Vec<(u64, u64)>,
    },
    /// A node made a placeholder for a range it does not hold (SHARD.md §5).
    // PROPOSED(D-069): defined and exported here; emitted by the stage that
    // builds what it reports.
    RangeReplicaCreated {
        /// The range the placeholder stands for.
        range: u64,
    },
    /// What the placeholder of a range has promised on its node, as the node's disk has it: the
    /// term that it voted in and for whom (SHARD.md §5, Q22). A placeholder that may vote says it
    /// when it is made, before it answers anybody, and again after each vote's write, before the
    /// vote. One that may not vote says nothing. The record is of the step that made the
    /// placeholder or took the request for the vote, so its decision time is the vote's, and its
    /// own time is when the write was durable.
    // D-251: a placeholder votes where its engine has never held the range.
    RangePromised {
        /// The range the placeholder stands for.
        range: u64,
        /// The highest term in which the node gave its vote, 0 where it gave none.
        term: u64,
        /// Whom it voted for in that term.
        vote: Option<u64>,
    },
    /// A placeholder's rejection of an AppendEntries went back to the transport sender of
    /// the frame that carried it, because the node holds no route to the leader it
    /// answers: no address in configuration, and none range 0 registered that the node
    /// has looked up (SHARD.md §5; D-180). Traced once per such rejection, as it is put in
    /// the frame that leaves in the same round, and never where a route exists.
    // D-180
    PlaceholderRefusalReturned {
        /// The node whose placeholder rejected the append.
        server: u64,
        /// The leader whose append it rejected, as the Raft frame named it. The rejection
        /// went to the address that frame came from, which `MessageSent` carries.
        leader: u64,
        /// The range the placeholder stands for.
        range: u64,
        /// The append's term, which the rejection repeats.
        term: u64,
        /// The append's previous index, which the rejection repeats.
        prev_index: u64,
    },
    /// An answer to a peer's Raft request went back to the transport sender of the frame that
    /// carried the request, because the node has no route to the server that asked (SHARD.md §5;
    /// D-230). Traced once per answer, as it is put in the frame that leaves, and never where a
    /// route exists. A placeholder's rejection of an append is [`PlaceholderRefusalReturned`]
    /// instead.
    ///
    /// [`PlaceholderRefusalReturned`]: TraceEvent::PlaceholderRefusalReturned
    // D-230
    AnswerReturned {
        /// The node that answered.
        server: u64,
        /// The range the answer is about.
        range: u64,
        /// The server that asked, as the Raft frame named it. `MessageSent` carries the address.
        to: u64,
        /// What the answer is, as `RaftInboxDropped` names a message.
        kind: &'static str,
    },
    /// A node dropped a Raft message because it has no route to the server it is for: no
    /// address in configuration, none in the configuration of a range on the node, and none
    /// range 0 registered that the node has looked up (SHARD.md §2, Q8; §7). Traced at the
    /// first such drop for a range, a server and a kind, and again once the range's
    /// configuration has changed.
    // D-223
    FrameUnrouted {
        /// The node that dropped it.
        server: u64,
        /// The range the message is about.
        range: u64,
        /// The server the message was for.
        to: u64,
        /// Whether it answers a message of that server's. A request asks for a vote, sends
        /// entries or a snapshot, or tells a follower to campaign.
        answer: bool,
    },
    /// A round of a node's `raft` task is over (SHARD.md §4, Q41): it has sent what it had, and each
    /// persist that it submitted has resolved. A round is a tick's steps, the messages that had come,
    /// or one input of the node's own (a client's request, an applied index, a replica that an
    /// install or a split made). Only a node that is configured to traces it, since it has some
    /// hundred rounds a second with nothing to do. A round that sent no frame and submitted nothing
    /// is not traced, and neither is one that a crash cuts off.
    // D-274
    NodeRound {
        /// The node.
        server: u64,
        /// How many persists the round submitted, each the write of one range.
        persists: u64,
        /// The frames of Raft messages that the round made, by the server that they are for. It makes
        /// at most one for a server before its sync, and one more as each persist resolves. A frame
        /// that the node then drops for want of an address is among them. A snapshot's chunks are in
        /// none of them, nor is an answer that goes back to a request's sender for want of an address
        /// ([`AnswerReturned`]).
        ///
        /// [`AnswerReturned`]: TraceEvent::AnswerReturned
        frames: Vec<(u64, u64)>,
    },
    /// A replica applied a split that took effect (SHARD.md §5).
    // PROPOSED(D-069): defined and exported here; emitted by the stage that
    // builds what it reports.
    RangeSplit {
        /// The range that split.
        range: u64,
        /// The right half's range id.
        right: u64,
        /// The key the split is at: the right half's first.
        key: Bytes,
        /// The split entry's index.
        index: u64,
    },
    /// A replica of R applied a `Subsume` that took effect (SHARD.md §6).
    // PROPOSED(D-069): defined and exported here; emitted by the stage that
    // builds what it reports.
    RangeSubsumed {
        /// The range subsumed.
        range: u64,
        /// The range it is subsumed into.
        into: u64,
        /// The merge attempt's index on the left range.
        begun: u64,
        /// The `Subsume` entry's index.
        index: u64,
        /// The merge's right generation.
        generation: u64,
        /// The voters that the entry names. They are the range's own, or it takes no effect.
        voters: Vec<u64>,
    },
    /// A replica of L applied a `Merge` that took effect (SHARD.md §6).
    // PROPOSED(D-069): defined and exported here; emitted by the stage that
    // builds what it reports.
    RangeMerged {
        /// The left range, which grows.
        range: u64,
        /// The right range, which goes.
        right: u64,
        /// The merge attempt's index.
        begun: u64,
        /// The `Merge` entry's index.
        index: u64,
        /// The right range's `Subsume` index.
        right_index: u64,
        /// The right range's generation at the subsume.
        right_generation: u64,
        /// The right replica's applied index on this node.
        right_applied: u64,
    },
    /// A replica of L applied a `MergeAbort`, or a `Merge` whose shared checks
    /// failed, that moved L from `Merging` back to `Live` (SHARD.md §6); never for
    /// one that applied as nothing.
    // PROPOSED(D-069): defined and exported here; emitted by the stage that
    // builds what it reports.
    RangeMergeAborted {
        /// The left range.
        range: u64,
        /// The right range the attempt named.
        right: u64,
        /// The merge attempt's index.
        begun: u64,
        /// The entry's index.
        index: u64,
    },
    /// A replica of L stopped at `m − 1` on its own node's check (SHARD.md §6).
    // PROPOSED(D-069): defined and exported here; emitted by the stage that
    // builds what it reports.
    RangeMergeStalled {
        /// The left range.
        range: u64,
        /// The right range.
        right: u64,
        /// The index it stopped below.
        index: u64,
    },
    /// The coordinator of a merge, which is L's leader, proposed the end of an attempt: its core
    /// has appended the entry (SHARD.md §6, "When a coordinator may propose"). Traced right after
    /// the entry's [`TraceEvent::RaftProposed`], which does not say what the entry is.
    // D-261
    RangeMergeProposed {
        /// The proposer.
        server: u64,
        /// The left range, in whose log the entry stands.
        range: u64,
        /// The right range.
        right: u64,
        /// The merge attempt's index.
        begun: u64,
        /// Which of the two entries it is.
        end: MergeEnd,
        /// The entry's index.
        index: u64,
        /// The term in which the proposer led.
        term: u64,
        /// Whether the proposer had applied an entry of that term by then.
        own_term_applied: bool,
    },
    /// A replica of R applied an `Unfreeze` that took effect (SHARD.md §6).
    // PROPOSED(D-069): defined and exported here; emitted by the stage that
    // builds what it reports.
    RangeUnfrozen {
        /// The range unfrozen.
        range: u64,
        /// The range whose merge froze it.
        from: u64,
        /// The merge attempt's index.
        begun: u64,
        /// The index of the `Subsume` the unfreeze ends.
        subsumed: u64,
        /// The `Unfreeze` entry's index.
        index: u64,
    },
    /// A replica's state was deleted (SHARD.md §8). Traced where the deletion is durable, right
    /// after the [`TraceEvent::CurrentSwitched`] of its switch, by the engine that made it. A
    /// crash can fall between that switch's rename and the sync of its directory, and leave a
    /// replica gone with no record of it. The node's next [`TraceEvent::RangesRestated`] says
    /// then that it has left the range.
    // PROPOSED(D-069): defined and exported here; emitted by the stage that
    // builds what it reports.
    // D-167: traced at the switch.
    RangeRemoved {
        /// The range.
        range: u64,
        /// The descriptor's generation when it went.
        generation: u64,
        /// The replica's incarnation (Q26).
        incarnation: u64,
        /// Why it went.
        cause: RangeRemovedCause,
        /// What the node keeps of a collected replica, durable before this. One that is collected
        /// because its range has ended ([`RangeRemovedCause::Ended`]) names the answer of the
        /// other range here, and keeps a mark at *never*. One that a merge or an install ends says
        /// nothing here: its range has ended too, so its node raised the mark to *never* before,
        /// and the next start states it.
        // D-211
        kept: Option<RemovalKept>,
    },
    /// A replica answered `RangeMismatch` (SHARD.md §3). A node with no replica of the
    /// range traces [`TraceEvent::RangeUnheldAnswered`] instead (D-195).
    // PROPOSED(D-069): defined and exported here; emitted by the stage that
    // builds what it reports.
    RangeMismatchSent {
        /// The range asked for.
        range: u64,
        /// The client process.
        client: u64,
        /// The operation's number within the process.
        seq: u64,
        /// Where the mismatch was seen.
        at: MismatchAt,
        /// The descriptors the answer carried, as (range, generation).
        descriptors: Vec<(u64, u64)>,
    },
    /// A node with no replica of `range` answered a client's request for it at receipt
    /// (SHARD.md §3; D-195): `NotLeader` with no leader while the range is being
    /// created here, its descriptor or its store in place and its core not yet, and
    /// otherwise `RangeMismatch` with `descriptors`. A kind of its own beside a replica's
    /// `RangeMismatchSent`, whose counts it leaves to replicas' refusals.
    // D-195
    RangeUnheldAnswered {
        /// The range asked for.
        range: u64,
        /// The client process.
        client: u64,
        /// The operation's number within the process.
        seq: u64,
        /// Whether the range was being created here, so the answer was `NotLeader`
        /// with no leader and carried no descriptor.
        creating: bool,
        /// The descriptors the `RangeMismatch` carried, as (range, generation): every
        /// one the node holds, but a subsumed one, whose span contains the key, often
        /// none, and none for a command that touches no key.
        descriptors: Vec<(u64, u64)>,
    },
    /// A replica of the meta range applied a `MetaUpdate`, and at bootstrap for
    /// range 1's initial record at index 0 (SHARD.md §8).
    // PROPOSED(D-069): defined and exported here; emitted by the stage that
    // builds what it reports.
    MetaApplied {
        /// The meta entry's index.
        index: u64,
        /// The descriptors the apply names.
        descriptors: Vec<MetaDescriptor>,
    },
    /// The rebalancer began a move, saw it done, or gave it up (SHARD.md §8).
    // PROPOSED(D-069): defined and exported here; emitted by the stage that
    // builds what it reports.
    RebalanceMove {
        /// The range moved.
        range: u64,
        /// The node it leaves.
        from: u64,
        /// The node it goes to.
        to: u64,
        /// Which of the three this record is.
        phase: RebalancePhase,
    },
    /// A node's rebalancer took or lost its office, which is the lead of range 0 (SHARD.md §7,
    /// Q29). The rebalancer traces it when it learns of it. So a node that has lost range 0 and
    /// has not heard of the later term yet has traced no end.
    // D-257
    RebalancerOffice {
        /// The term in which the node leads range 0, or led it.
        term: u64,
        /// Whether the office began here. `false` is its end.
        began: bool,
    },
    /// The rebalancer decided on a hand-over and asks the range's leader for it (SHARD.md §7,
    /// Q42). It says nothing of whether the leader hands over.
    // D-257
    LeaderTransferDecided {
        /// The range.
        range: u64,
        /// The node that leads it.
        from: u64,
        /// The voter that is to lead it.
        to: u64,
        /// The term of range 0 in which the one who decided leads.
        term: u64,
    },
    /// A replica of range 0 applied an operator's `AddNode` (SHARD.md §8).
    // PROPOSED(D-069): defined and exported here; emitted by the stage that
    // builds what it reports.
    NodeAdded {
        /// The node added.
        node: u64,
    },
    /// A replica of range 0 applied an operator's `RemoveNode` (SHARD.md §8).
    // PROPOSED(D-069): defined and exported here; emitted by the stage that
    // builds what it reports.
    NodeRemoved {
        /// The node removed.
        node: u64,
    },
    /// A rebalancer saw that a node which is to go is empty: no range names it any more, it says
    /// itself that it holds nothing, and no leader has named a change that can bring it a replica since
    /// the node is to go (SHARD.md §7, Q8). An operator can stop the node then. It is said once in an
    /// office, and again if the node was taken back and is to go again, or if a replica came to it after
    /// the word and has left it.
    // D-277
    NodeDrained {
        /// The node that is to go.
        node: u64,
    },
    /// A replica of range 0 applied a refill of a node's block of range ids
    /// (SHARD.md §5, Q17).
    // PROPOSED(D-069): defined and exported here; emitted by the stage that
    // builds what it reports.
    RangeIdsLeased {
        /// The node the block is granted to.
        node: u64,
        /// The nonce the refill carried.
        run: u64,
        /// The block's first id.
        first: u64,
        /// The block's last id.
        last: u64,
        /// The entry's index in range 0's log.
        index: u64,
    },
    /// A client operation started (RAFT.md §2): the invocation end of one operation
    /// of the linearizability history. Its time is the record's.
    ClientInvoke {
        /// The client process. A client that abandons an operation whose fate it
        /// does not know continues as a new process, so every process's history is
        /// sequential.
        client: u64,
        /// The operation's number within the process.
        seq: u64,
        /// The operation.
        op: ClientOp,
    },
    /// A client operation returned with a definite result. An operation with no
    /// return is pending: it may have taken effect or not.
    ClientReturn {
        /// The client process.
        client: u64,
        /// The operation's number within the process.
        seq: u64,
        /// The result.
        result: ClientResult,
    },
    /// A client sent an operation's request (SHARD.md §8).
    // PROPOSED(D-069): defined and exported here; emitted by the stage that
    // builds what it reports (SHARD.md §11, raft 16).
    ClientSend {
        /// The client process.
        client: u64,
        /// The number this send carries. A resend after a replica's `RangeMismatch` raises
        /// it, and so does a get's resend after any; a write's resend after a node with no
        /// replica of the range refused it keeps it (Q10, SHARD.md §9; D-195).
        seq: u64,
        /// The range it is addressed to.
        range: u64,
        /// The generation the client believes that range is at.
        generation: u64,
        /// The server it is sent to.
        to: u64,
        /// The `seq` of the operation's `ClientInvoke`, which differs from `seq` on a resend
        /// that raised the number.
        invoked: u64,
    },
    /// A client received `RangeMismatch` (SHARD.md §8).
    // PROPOSED(D-069): defined and exported here; emitted by the stage that
    // builds what it reports.
    ClientMismatch {
        /// The client process.
        client: u64,
        /// The number of the send that was refused.
        seq: u64,
        /// The descriptors the answer carried, as (range, generation, start, end).
        descriptors: Vec<(u64, u64, Bytes, Bytes)>,
    },
    /// A node's tasks were killed and the filesystem fault model applied to its disk. Right
    /// behind a `NodeKilled` only the tasks were killed.
    NodeCrashed {
        /// The crashed node.
        node: NodeId,
    },
    /// The end of a node's process, whose `NodeCrashed` follows at once, is no loss of power:
    /// what the process wrote and did not sync is still pending on the node's disk, where the
    /// next process reads it and a later crash can tear it.
    // D-275
    NodeKilled {
        /// The node.
        node: NodeId,
    },
    /// A task was polled more than `SimConfig::poll_budget` times at one virtual instant
    /// without letting time move: a busy loop. The run fails right after this is recorded.
    PollBudgetExceeded {
        /// The looping task.
        task: TaskId,
        /// How many polls it took at that instant.
        polls: u64,
    },
    /// A crashed node is about to be started again from what survived on its disk.
    NodeRestarted {
        /// The node.
        node: NodeId,
    },
    /// A node's process stands still from now until `NodeResumed` or `NodeCrashed`: none of
    /// its tasks runs, while its clock goes on, its timers fall due and what its peers send
    /// waits at its sockets.
    // D-215
    NodePaused {
        /// The node.
        node: NodeId,
    },
    /// A node's process runs again after `NodePaused`.
    // D-215
    NodeResumed {
        /// The node.
        node: NodeId,
    },
    /// Every filesystem operation that a node issues from now on takes between `min` and
    /// `max`, whatever the run's configuration says.
    // D-215
    DiskDelaySet {
        /// The node.
        node: NodeId,
        /// The least time an operation takes.
        min: Duration,
        /// The most time an operation takes.
        max: Duration,
    },
    /// Every write that a node issues from now on to one of the files that a scenario means takes
    /// this long or longer.
    // D-331
    WritesSlowed {
        /// The node.
        node: NodeId,
        /// The least time such a write takes. Zero ends it.
        least: Duration,
    },
    /// The disk of a node without power was taken out. The node has an empty one now.
    // D-305
    DiskTaken {
        /// The node.
        node: NodeId,
        /// How many files the disk has.
        files: usize,
    },
    /// A disk was put into a node without power, in place of the one that it had.
    // D-305
    DiskPut {
        /// The node.
        node: NodeId,
        /// How many files the disk has. None: it is empty.
        files: usize,
    },
    /// A node's clock starts again from zero, as the clock of a process that starts does
    /// (D-013). Its wall clock runs on.
    // D-215
    ClockStarted {
        /// The node.
        node: NodeId,
    },
    /// A node's clock and its wall clock stand still with its machine from now until `NodeResumed`
    /// or `NodeCrashed`, and go on then from what they read now. The machine's process stands still
    /// for as long: a `NodePaused` says so.
    // D-296
    ClockStopped {
        /// The node.
        node: NodeId,
    },
    /// The network keeps what is under way from one node to another there until
    /// `FramesReleased`. What is sent later passes it.
    // D-215
    FramesHeld {
        /// Frames from this node...
        from: NodeId,
        /// ...to this node stay under way.
        to: NodeId,
        /// How many there are.
        frames: usize,
    },
    /// What the network held from one node to another arrives now.
    // D-215
    FramesReleased {
        /// The sender.
        from: NodeId,
        /// The receiver.
        to: NodeId,
        /// How many frames arrive.
        frames: usize,
    },
    /// A symmetric partition began: the groups cannot reach each other, and together
    /// they cover every node.
    PartitionStarted {
        /// The groups, each sorted.
        groups: Vec<Vec<NodeId>>,
    },
    /// The symmetric partition ended.
    PartitionHealed {
        /// The groups that just ended.
        groups: Vec<Vec<NodeId>>,
    },
    /// One direction of one link was blocked: an asymmetric or partial partition, which
    /// moirae's group partitions cannot express.
    LinkBlocked {
        /// Messages from this node...
        from: NodeId,
        /// ...to this node are dropped.
        to: NodeId,
    },
    /// A blocked link direction was reopened.
    LinkUnblocked {
        /// The sender.
        from: NodeId,
        /// The receiver.
        to: NodeId,
    },
    /// From now until the next heal, frames longer than `max_len` bytes from one
    /// node to another are lost while shorter ones pass: a path-MTU black hole,
    /// which loses a snapshot stream's chunks and lets its heartbeats through
    /// (D-049).
    LinkLimited {
        /// Frames from this node...
        from: NodeId,
        /// ...to this node...
        to: NodeId,
        /// ...longer than this many bytes are dropped.
        max_len: usize,
    },
    /// A link direction's frame-length limit was lifted.
    LinkUnlimited {
        /// The sender.
        from: NodeId,
        /// The receiver.
        to: NodeId,
    },
}

/// What applying a Raft entry did (SHARD.md §8): the `effect` of
/// [`TraceEvent::RaftApply`], which state machine safety folds beside the entry's
/// term and hash, so two replicas that apply one entry differently are seen at the
/// second.
///
/// Only [`Applied`](Self::Applied) and [`None`](Self::None) are reachable today: a
/// range has no span to refuse a key against and no range commands, so the other
/// five are defined here and emitted by the stages that build what they report —
/// [`OutOfSpan`](Self::OutOfSpan) and [`Frozen`](Self::Frozen) with §3's
/// re-check at apply, [`Took`](Self::Took), [`Aborted`](Self::Aborted) and
/// [`Refused`](Self::Refused) with §5's split and §6's merge.
// PROPOSED(D-069): `effect` on `RaftApply`, with SHARD.md §8's values.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum ApplyEffect {
    /// A client command executed within its range's span, whatever it wrote: a
    /// `Cas` whose compare failed writes nothing and is still `applied`.
    Applied,
    /// A client command refused at apply for a key outside its range's span
    /// (SHARD.md §3).
    OutOfSpan,
    /// A client command refused at apply because its range is frozen
    /// (SHARD.md §3).
    Frozen,
    /// A range command that took effect (SHARD.md §5, §6).
    Took,
    /// A `Merge` that applied as an abort (SHARD.md §6).
    Aborted,
    /// A range command whose re-check failed, which applied as nothing.
    Refused,
    /// A no-op or a configuration entry.
    None,
    /// A client's write refused at apply because it is from before the last merge that gave its
    /// range keys (SHARD.md §3).
    // D-267
    Fenced,
}

impl ApplyEffect {
    /// The name the moirae bridge writes, as SHARD.md §8's table spells it.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            ApplyEffect::Applied => "applied",
            ApplyEffect::OutOfSpan => "out_of_span",
            ApplyEffect::Frozen => "frozen",
            ApplyEffect::Took => "took",
            ApplyEffect::Aborted => "aborted",
            ApplyEffect::Refused => "refused",
            ApplyEffect::None => "none",
            ApplyEffect::Fenced => "fenced",
        }
    }
}

/// How a replica restated at its node's start: the `state` of
/// [`TraceEvent::RaftRecovered`].
///
/// The three are what the store can tell apart, and the order they happen in. A
/// replica of a node whose shared engine lost state is marked refused before it
/// serves (Q15, D-077): the quarantine flag and a fresh incarnation in one synced
/// batch. It waits in that state for its leader's stream, and once the stream's
/// install fills it the flag stays for the rest of its life on that store (D-035),
/// which is [`RecoveredAs::Quarantined`]. [`RecoveredAs::Neither`] is every replica
/// that never lost anything — and, on a node that wrote its mark unsynced, the
/// replica that lost the mark in a crash, which is the whole of what
/// `ReseedMarkNotSynced` does (D-067).
// PROPOSED(D-081): a restatement says whether the replica is refused, quarantined
// or neither (D-067).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum RecoveredAs {
    /// Marked refused, with no state of its own yet: the mark a re-seed wrote is on
    /// the disk and no install has filled the replica.
    Refused,
    /// Quarantined on state an install gave it: the mark is on the disk and the
    /// replica holds a snapshot the install left (D-035).
    Quarantined,
    /// Neither: a replica whose store carries no mark.
    Neither,
}

impl RecoveredAs {
    /// The name the moirae bridge writes.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            RecoveredAs::Refused => "refused",
            RecoveredAs::Quarantined => "quarantined",
            RecoveredAs::Neither => "neither",
        }
    }
}

/// Why a replica was created (SHARD.md §8): the `cause` of
/// [`TraceEvent::RangeCreated`].
// PROPOSED(D-069): defined here; emitted by the stage that builds what it reports.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum RangeCause {
    /// The cluster's ranges as configuration fixes them at bootstrap.
    Bootstrap,
    /// A split's apply made the right half.
    Split,
    /// An install onto a node that held no initialised replica of the range.
    Snapshot,
}

impl RangeCause {
    /// The name the moirae bridge writes.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            RangeCause::Bootstrap => "bootstrap",
            RangeCause::Split => "split",
            RangeCause::Snapshot => "snapshot",
        }
    }
}

/// Why a receiver told a sender to start its stream over
/// ([`TraceEvent::RaftSnapshotStartOver`]).
// PROPOSED(D-083): the node's start-over is traced, with its reason.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum StartOver {
    /// The chunk's identity is not the one this (range, sender)'s assembly holds, so
    /// the assembly starts again, empty (RAFT.md:203-207).
    Identity,
    /// The node is assembling as many streams as its per-node cap allows and this is
    /// not one of them. Nothing was written and no other assembly was disturbed; the
    /// stream takes a slot by asking again once one is free (Q14, D-075).
    ///
    /// This one is answered `SnapshotStatus::Waiting` rather than `Restart`, and is
    /// **not** counted against RAFT.md:210-212's restart bound: a stream waiting its
    /// turn has covered no ground it must cover again, and a node's receive cap sits
    /// below its range count on purpose, so counting these would declare a usable
    /// checkpoint unusable as a matter of routine (D-090). The event is still this
    /// event — a reason on it is how a check tells a cap-wait from an identity change.
    // PROPOSED(D-090): a cap-wait is answered as a wait, not as a start-over.
    Cap,
    /// The staged bytes could not be used: the directory was short, the engine refused
    /// the source, or the stream carried no snapshot record for this range.
    Unusable,
    /// The chunk named a range this node does not host, so it was refused before
    /// anything was admitted: it took no slot under the cap and disturbed no assembly.
    /// The sender starts over and finds the range where it now lives (D-075).
    NotHosted,
    /// The stream completed, and it names a split whose entry this replica holds and has not
    /// applied (SHARD.md §5). The install would take the entry away, and the right half with it. So
    /// the replica is told that the entry is committed and applies its log up to there. The stream
    /// stays as it is meanwhile, and its sender is told to wait: this counts against no bound, as
    /// [`Cap`](Self::Cap) does not.
    // D-262
    SplitFirst,
    /// The stream completed, and the snapshot's span overlaps another initialised
    /// replica on this node: SHARD.md §5's overlap rule (Q27), which keeps one owner per
    /// key on a node (check 8). Nothing was installed and the staged bytes are cleared.
    /// The answer is `SnapshotStatus::Overlaps`, not a start-over: the sender ends the
    /// stream, counts nothing against its restart bound, and streams again after a
    /// minimum election timeout, by when the replica it overlapped may have moved on
    /// (D-110). Until D-110 it was answered `Restart` (#177).
    // D-109: a placeholder's install is refused where it would overlap.
    // D-110: and so is an install onto an initialised replica, with an
    // answer of its own.
    Overlaps,
    /// The stream completed, and its snapshot is of a generation below the one at which this
    /// node was told that it is out of the range (SHARD.md §7), so no replica is made from it.
    /// Nothing was installed and the staged bytes are cleared. The answer is
    /// `SnapshotStatus::Overlaps`, because the sender has to do the same: it ends the stream,
    /// counts nothing, waits, and takes a new checkpoint where the range's generation has moved
    /// on. This event alone says which of the two it was.
    // D-211
    Outdated,
}

impl StartOver {
    /// The name the moirae bridge writes.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            StartOver::Identity => "identity",
            StartOver::Cap => "cap",
            StartOver::Unusable => "unusable",
            StartOver::NotHosted => "not-hosted",
            StartOver::SplitFirst => "split-first",
            StartOver::Overlaps => "overlaps",
            StartOver::Outdated => "outdated",
        }
    }
}

/// Why a replica's state was deleted (SHARD.md §8): the `cause` of
/// [`TraceEvent::RangeRemoved`].
// PROPOSED(D-069): defined here; emitted by the stage that builds what it reports.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum RangeRemovedCause {
    /// The range was merged into its left neighbour.
    Merged,
    /// The replica was collected, once its range's leader answered with a committed descriptor
    /// that leaves the node out (D-033, D-166).
    Collected,
    /// The range was merged away, and a snapshot of the range that took it in, or of an heir of
    /// that one, has replaced the replica (SHARD.md §6, the two exceptions to the overlap rule).
    // D-256: no node writes it before a server merges.
    Replaced,
    /// The range was merged away, and the node has collected its replica on the word of the range
    /// that holds its first key now (SHARD.md §6, the second proof of D-208).
    // D-256: no node writes it before a server merges.
    Ended,
}

impl RangeRemovedCause {
    /// The name the moirae bridge writes.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            RangeRemovedCause::Merged => "merged",
            RangeRemovedCause::Collected => "collected",
            RangeRemovedCause::Replaced => "replaced",
            RangeRemovedCause::Ended => "ended",
        }
    }
}

/// What a node keeps of a replica that it collected (SHARD.md §7): the `kept` of
/// [`TraceEvent::RangeRemoved`].
// D-211
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RemovalKept {
    /// The number of the answer that told the node it was out: the `seq` of the
    /// [`TraceEvent::RangeCollectionAnswered`] that a leader traced for this node.
    pub seq: u64,
    /// The generation of the descriptor in that answer. The node makes no replica of the range
    /// from a state below it. It is `u64::MAX`, which stands for *never*, where the range has
    /// ended. A generation grows by one at a time and does not come there.
    // D-256: never.
    pub excluded_at: u64,
    /// The last term that the replica stood in. The next one starts in no lower term.
    pub term: u64,
    /// Its vote in that term. The next one gives no other in it.
    pub vote: Option<u64>,
}

/// Why a node refused a silent replica's descriptor read (SHARD.md §7, Q27): the `cause` of
/// [`TraceEvent::RangeCollectionRefused`]. The asker hears the same whatever it is, and asks
/// again after another ten timeouts.
// D-166
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum CollectionRefusal {
    /// The leader's configuration in force names the asker, on either side of it while it
    /// is joint.
    Named,
    /// The leader's change in flight names the asker: it is one of the learners the change
    /// adds, and no entry of the log names it yet.
    InChange,
    /// The leader had admitted the read and still held it when a change of the range was
    /// asked, whomever that change names.
    Voided,
    /// The request does not carry the asker's collection client.
    Mismatch,
}

impl CollectionRefusal {
    /// The name the moirae bridge writes.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            CollectionRefusal::Named => "named",
            CollectionRefusal::InChange => "in-change",
            CollectionRefusal::Voided => "voided",
            CollectionRefusal::Mismatch => "mismatch",
        }
    }
}

/// A range's state (SHARD.md §1, §6): the `state` of
/// [`TraceEvent::RangeDescriptor`], which moves along `Live` → `Merging` → `Live`
/// or `Live` → `Subsumed` → `Live`.
///
/// Both states of a merge name its attempt: the range on the left, L, and the index of the
/// `MergeBegin` entry in L's log. Two attempts of one pair of ranges are two states.
// PROPOSED(D-069): defined here; emitted by the stage that builds what it reports.
// D-240: the fields of the two states, one of which is a key, so the type is not `Copy`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum RangeState {
    /// Serving.
    Live,
    /// A merge of the range to its right is under way. The range serves, and takes no split
    /// and no change of voters.
    Merging {
        /// The range to the right, which the merge would end.
        right: u64,
        /// The right range's generation when the attempt began.
        right_generation: u64,
        /// The index of the `MergeBegin` entry in this range's log.
        begun: u64,
    },
    /// The range is frozen for its left neighbour's merge. It serves nothing.
    Subsumed {
        /// The range to the left, which would take this one in.
        into: u64,
        /// That range's start key, encoded. Meta answers by key and not by range id, and the
        /// start of a range never changes while it lives, so this key finds it, or the range
        /// that took it in.
        into_start: Bytes,
        /// The index of the `MergeBegin` entry in that range's log.
        begun: u64,
        /// The index of the `Subsume` entry in this range's log.
        index: u64,
    },
}

impl RangeState {
    /// The name the moirae bridge writes.
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            RangeState::Live => "live",
            RangeState::Merging { .. } => "merging",
            RangeState::Subsumed { .. } => "subsumed",
        }
    }

    /// Whether the range is frozen for a merge, whichever attempt froze it.
    #[must_use]
    pub fn is_subsumed(&self) -> bool {
        matches!(self, RangeState::Subsumed { .. })
    }
}

/// Where a server saw a range mismatch (SHARD.md §3): the `at` of
/// [`TraceEvent::RangeMismatchSent`].
// PROPOSED(D-069): defined here; emitted by the stage that builds what it reports.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum MismatchAt {
    /// When the request was received.
    Receipt,
    /// When a read was served.
    Read,
    /// When the entry applied.
    Apply,
}

impl MismatchAt {
    /// The name the moirae bridge writes.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            MismatchAt::Receipt => "receipt",
            MismatchAt::Read => "read",
            MismatchAt::Apply => "apply",
        }
    }
}

/// Which of a move's three records this is (SHARD.md §8): the `phase` of
/// [`TraceEvent::RebalanceMove`].
// PROPOSED(D-069): defined here; emitted by the stage that builds what it reports.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum RebalancePhase {
    /// The rebalancer began the move.
    Began,
    /// It saw the move done.
    Done,
    /// It gave the move up.
    Abandoned,
}

impl RebalancePhase {
    /// The name the moirae bridge writes.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            RebalancePhase::Began => "began",
            RebalancePhase::Done => "done",
            RebalancePhase::Abandoned => "abandoned",
        }
    }
}

/// The entry that ends an attempt at a merge, one way or the other:
/// [`TraceEvent::RangeMergeProposed`].
// D-261
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MergeEnd {
    /// `Merge`: the left range takes the right one in.
    Merge,
    /// `MergeAbort`: the attempt is given up.
    Abort,
}

impl MergeEnd {
    /// The name the moirae bridge writes.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            MergeEnd::Merge => "merge",
            MergeEnd::Abort => "abort",
        }
    }
}

/// One descriptor a meta apply names (SHARD.md §8): a row of
/// [`TraceEvent::MetaApplied`].
// PROPOSED(D-069): defined here; emitted by the stage that builds what it reports.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetaDescriptor {
    /// The range.
    pub range: u64,
    /// The span's first key.
    pub start: Bytes,
    /// The key past the span's last.
    pub end: Bytes,
    /// The descriptor's generation.
    pub generation: u64,
    /// The descriptor's voters.
    pub voters: Vec<u64>,
    /// The sub-intervals this descriptor won in the apply, each a first key and
    /// the key past its last.
    pub won: Vec<(Bytes, Bytes)>,
}

/// A key-value operation as a client issues it (RAFT.md §4): the single-key
/// operations of the linearizability model.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClientOp {
    /// Set `key` to `value`.
    Put {
        /// The key.
        key: Bytes,
        /// The value.
        value: Bytes,
    },
    /// Read `key`.
    Get {
        /// The key.
        key: Bytes,
    },
    /// Remove `key`.
    Delete {
        /// The key.
        key: Bytes,
    },
    /// Set `key` to `value` if it holds `expect`, none for absent.
    Cas {
        /// The key.
        key: Bytes,
        /// What it must hold.
        expect: Option<Bytes>,
        /// The value to set.
        value: Bytes,
    },
}

impl ClientOp {
    /// The key the operation touches.
    #[must_use]
    pub fn key(&self) -> &Bytes {
        match self {
            ClientOp::Put { key, .. }
            | ClientOp::Get { key }
            | ClientOp::Delete { key }
            | ClientOp::Cas { key, .. } => key,
        }
    }

    /// The operation's name: `put`, `get`, `delete` or `cas`.
    #[must_use]
    pub fn name(&self) -> &'static str {
        match self {
            ClientOp::Put { .. } => "put",
            ClientOp::Get { .. } => "get",
            ClientOp::Delete { .. } => "delete",
            ClientOp::Cas { .. } => "cas",
        }
    }

    /// Whether the operation changes the key.
    #[must_use]
    pub fn is_write(&self) -> bool {
        !matches!(self, ClientOp::Get { .. })
    }
}

/// What a client operation returned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClientResult {
    /// A put or delete took effect.
    Done,
    /// What a get found.
    Value(Option<Bytes>),
    /// Whether a compare-and-set took effect.
    Swapped(bool),
}

/// A directory operation that must be followed by `sync_dir` to be durable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum DirEntryOp {
    /// A file was created.
    Link,
    /// A file was removed.
    Unlink,
    /// A file was renamed.
    Rename,
}

/// Where write-ahead log recovery stopped short of the end.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WalStop {
    /// The segment.
    pub segment: u64,
    /// The offset of the record that could not be read.
    pub offset: u64,
    /// What was wrong with it.
    pub reason: WalStopReason,
}

/// Why write-ahead log recovery stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum WalStopReason {
    /// The segment ended inside a record: a torn write.
    TornRecord,
    /// The record's checksum did not match: bit rot, or a torn write of an earlier
    /// crash that was never cut.
    BadChecksum,
    /// The record carries a sequence number other than the one expected next: a
    /// record before it never reached the disk, typically because the sync that
    /// covered it was lost before the segment was rotated (D-019), or the whole
    /// segment before it is gone with a lost directory entry.
    Gap {
        /// The sequence number recovery expected.
        expected: u64,
        /// The one the record carried.
        found: u64,
    },
}

impl WalStopReason {
    /// The name the moirae bridge writes.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            WalStopReason::TornRecord => "torn-record",
            WalStopReason::BadChecksum => "bad-checksum",
            WalStopReason::Gap { .. } => "gap",
        }
    }
}

/// Why a message was discarded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum DropReason {
    /// The per-destination send queue was full; the oldest frame made room (D-015).
    QueueFull,
    /// The simulated network has the link partitioned.
    Partitioned,
    /// The simulated network chose to lose it (random drop).
    Injected,
    /// No socket is bound at the destination.
    Unreachable,
    /// The link direction loses frames longer than a limit, and this one was
    /// (D-049).
    Oversized,
}

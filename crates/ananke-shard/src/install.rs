//! The node's `snapshot` task: the streams' bytes, the engine's calls and the trace
//! events that [`mod@crate::snapshot`]'s planner deliberately has none of.
//!
//! [`Snapshots`] (D-075) is the discipline — which directory a range stages under,
//! which assembly a chunk belongs to, what a stream over the receive cap is told,
//! what a completed stream asks for — with no clock, no socket and no disk. This
//! module is the other half: one task beside `net`, `answers` and `apply`, on a
//! fourth handle of the one socket, that puts the planner's decisions into effect.
//!
//! What it does, in the order a snapshot travels:
//!
//! 1. **A take is not here.** It is the `apply` task's, between two applies, so the
//!    index, term and configuration its record carries are exactly the state a
//!    snapshot at that index captures (RAFT.md §1, D-036). The node's take
//!    checkpoints the range's *own* key intervals
//!    (`Engine::checkpoint_spans`, D-068) into
//!    [`Snapshots::version`](crate::snapshot::Snapshots::version), never the whole
//!    engine directory, which on a node holds every other range as well
//!    ([`NodeVariant::TakeCheckpointsTheWholeNode`]).
//! 2. **A stream out** is an [`ananke_raft::snapshot::Sender`] per (range,
//!    follower), opened on the version directory the range's own snapshot record
//!    names and pinned to it for the stream's life (D-043). Nothing caps the sends,
//!    so a leader feeds every designated follower of a range at once (Q14).
//! 3. **A chunk out** goes through
//!    [`Snapshots::route`](crate::snapshot::Snapshots::route), which cuts it into a
//!    frame of its own on this task's socket handle — never the per-peer outbox,
//!    where a 256 KiB chunk would take the frame a round's heartbeats needed (Q41).
//! 4. **A chunk in** was diverted by the `net` task *before* the inbox, so it is
//!    charged to this task and not to the node's byte bound, and so it arrives at
//!    all: `Raft::on_message`'s arm for `InstallSnapshot` is empty, because the
//!    server is supposed to route these away before the core sees them, and the
//!    node's `net` task did not. That was **issue #96** — a chunk cost a heartbeat
//!    its place under the bound and then vanished — and the divert is its fix
//!    ([`NodeVariant::ChunksToTheInbox`] keeps the hole beside the fix).
//! 5. **A completed stream is D-066's live install**: the staged directory opened as
//!    a span source, the range's two key intervals and the receiver's repair in
//!    **one** manifest switch, the engine left open and the node's other ranges
//!    untouched. The range is held across it ([`CoreWork::Hold`]) and its replica is
//!    replaced by the one the switch built ([`CoreWork::Restore`]).
//!
//! [`CoreWork::Hold`]: crate::node::CoreWork::Hold
//! [`CoreWork::Restore`]: crate::node::CoreWork::Restore
//!
//! **What the stream carries, and what it does not.** The sender checkpoints the
//! range's Raft state *except its log*, and the range's user keys. The install's
//! spans are still the range's two whole intervals, so the switch removes the
//! receiver's own log with everything else; what replaces it is the repair's kept
//! tail and nothing more. The one-group install streams the leader's log and then
//! tombstones every key of it the tail does not replace (`Assembler::finish`), which
//! needs the receiver to enumerate what the sender sent. Not sending it is the same
//! end state, fewer bytes on the wire, and one fewer thing for the two ends to
//! disagree about. See D-083, where it is recorded as a departure from D-082's
//! design.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::SocketAddr;
use std::ops::Range as KeyRange;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use ananke_env::{
    Clock, Decision, Either, Environment, File, FileSystem, OpenOptions, Socket, StartOver,
    TraceEvent, race,
};
use ananke_raft::core::{RaftConfig, SnapshotAction};
use ananke_raft::message::{Frame, Message, SnapshotStatus, take_mark};
use ananke_raft::queue::Queue;
use ananke_raft::snapshot::{self, Repair, Sender};
use ananke_raft::store::{KeyPrefix, PURPOSE_LOG, RaftStore};
use ananke_raft::types::{Configuration, Index, ServerId, Term};
use ananke_storage::Seq;
use bytes::Bytes;

use crate::collection::{Collection, Mark, Marks};
use crate::descriptor::RangeDescriptor;
use crate::identity::Named;
use crate::made_after::{self, Gone, Known, MadeAfter, speaks};
use crate::merge::{self, Rules};
use crate::offices::{Office, Offices};
use crate::open_splits::{self, OpenSplit, OpenSplits};
use crate::promise::Promise;
use crate::range::RangeId;
use crate::range_variant::{RangeVariant, RangeVariants};
use crate::round::Unheld;
use crate::server::lock;
use crate::snapshot::{Identity, Install, Landing, Moment, Route, Snapshots, Started};
use crate::variant::{NodeVariant, NodeVariants};
use ended::{Cores, Ending, over_the_ended, read_behind};

mod ended;
mod fresh;

/// What the node's `snapshot` task takes from its queue.
pub enum SnapJob {
    /// Sweep what a crash after a durable removal left of a range in the engine's directory: the
    /// versions of its checkpoint, and what its streams staged where the range has ended for good
    /// (`Task::sweep_gone`). A start pushes it for every marked range that it does not host, before
    /// it spawns the task that takes them. The `net` task runs before that and may have queued a
    /// chunk. It can be staged only for a placeholder, and nothing of a range that has ended is
    /// installed.
    // D-260: and the staging directories of a range that was merged away.
    SweepRetired(RangeId),
    /// A merge has taken this range in, and its replica has left the node: its batch is durable and
    /// `leave_the_tables` has run, both in the `apply` task, which does not wait for this. What
    /// the `snapshot` task alone keeps of the range goes now. Then the word goes to the `raft`
    /// task, which has held the range's core until here.
    // D-260: one way to take a replica off a node.
    TakenIn(RangeId),
    /// The answer to [`Local::InstallAsks`](crate::server::Local::InstallAsks): the core of `right`
    /// is held and the `apply` task has nothing of it left, or this node has none.
    // D-272: a snapshot replaces a replica whose range has ended.
    CoreOf {
        /// The range that the install ends.
        right: RangeId,
        /// The range that is installed.
        range: RangeId,
        /// The sender whose stream completed.
        from: ServerId,
        /// Whether the core is held for the install.
        held: bool,
    },
    /// Delete this incarnation after its Raft core is held and earlier applies finish.
    Collect(Collection),
    /// A core asked for a stream of `range`'s snapshot to a follower behind its
    /// compacted prefix ([`SnapshotAction::Install`]).
    Stream {
        /// The range.
        range: RangeId,
        /// The follower to feed.
        to: ServerId,
        /// The snapshot's last index.
        index: Index,
        /// That entry's term.
        term: Term,
    },
    /// The core has given up the change that brought `to` in ([`SnapshotAction::Stop`]): the
    /// stream to it ends, and so does a wait to stream to it again.
    // D-245: a change whose new server is silent is given up.
    Stop {
        /// The range.
        range: RangeId,
        /// The follower that is fed no more.
        to: ServerId,
    },
    /// An `InstallSnapshot` chunk, diverted by the `net` task before the inbox.
    Chunk {
        /// The range the frame tagged it with.
        range: RangeId,
        /// The sender.
        from: ServerId,
        /// The transport sender of the frame it came in, where its answer goes back to if the
        /// node has no route to `from` (SHARD.md §5; D-230).
        // D-230
        sender: SocketAddr,
        /// The chunk.
        message: Message,
    },
    /// An `InstallSnapshotResponse`, diverted the same way.
    Response {
        /// The range the frame tagged it with.
        range: RangeId,
        /// The follower answering.
        from: ServerId,
        /// The answer.
        message: Message,
    },
    /// The `raft` task's decision on a stream that completed: the range is held, and
    /// this is the repair to carry in the switch (RAFT.md:225-233).
    Finish {
        /// The range being installed.
        range: RangeId,
        /// The sender whose stream completed.
        from: ServerId,
        /// The receiver's own identity, which must survive the switch.
        repair: Box<Repair>,
        /// The `raft` task's decision at the step that took the hold, which is when
        /// the install is decided (D-047): the switch is traced as decided here and
        /// not when this task gets to the repair, since a node behind on every range
        /// queues an install per range and the last one's hold began a queue ago.
        // D-098
        held: Decision,
    },
    /// The `raft` task's other answer to a stream that completed: the replica holds the entry of a
    /// split that the stream names, and applies it first. The range is not held, and the stream
    /// waits as it is.
    // D-262
    SplitFirst {
        /// The range that is to be installed.
        range: RangeId,
        /// The sender whose stream completed.
        from: ServerId,
        /// Whether the replica stands still at a merge. Then it applies no split behind that, and
        /// waits until the sender names the split no longer.
        // D-276
        stands_still: bool,
    },
    /// A take of `range` completed: its versions are swept, and only its own
    /// (D-075).
    Taken {
        /// The range.
        range: RangeId,
        /// The version that the take wrote, as its record names it: the snapshot's last index
        /// and the take's number. The range's core is about to stream it. The sweep empties
        /// what is older, and this one only once the record is no take's any more.
        // D-217
        version: (Index, u64),
    },
    /// The node holds `range` from now: a split's right half, with the spans an
    /// install of it switches (SHARD.md §5; D-100).
    Host {
        /// The range.
        range: RangeId,
        /// Its Raft interval and its span.
        spans: Vec<KeyRange<Bytes>>,
    },
}

/// What the `snapshot` task has to tell the `raft` task.
///
/// Four of these become an [`Input`](ananke_raft::Input) for the range's core, as the
/// `apply` task's `Applied` does. The last three are not inputs at all: they are what
/// a live install asks of the core itself ([`CoreWork`](crate::node::CoreWork)),
/// because replacing one range's replica is not a step of it (D-066).
pub enum SnapAnswer {
    /// The `apply` task took a checkpoint at `index`.
    Taken {
        /// The range.
        range: RangeId,
        /// The index.
        index: Index,
        /// That entry's term.
        term: Term,
    },
    /// The `apply` task wrote a compaction record at `index`, with no copy under it.
    // D-301: the core hears which of the two it was.
    Recorded {
        /// The range.
        range: RangeId,
        /// The index.
        index: Index,
        /// That entry's term.
        term: Term,
    },
    /// The follower `to` installed the snapshot this node streamed it.
    Installed {
        /// The range.
        range: RangeId,
        /// The follower.
        to: ServerId,
        /// The snapshot's last index.
        index: Index,
        /// The store incarnation its answer carried (D-042).
        incarnation: u64,
    },
    /// The stream to `to` was given up.
    Failed {
        /// The range.
        range: RangeId,
        /// The follower.
        to: ServerId,
        /// Whether the checkpoint itself is unusable and the next need retakes.
        retake: bool,
    },
    /// The stream to `to` was acknowledged past the furthest point it had reached:
    /// the re-seed progress check quorum asks of a refused follower (D-049).
    Acked {
        /// The range.
        range: RangeId,
        /// The follower.
        to: ServerId,
    },
    /// A stream completed and the node has its bytes: the range is to be held, and
    /// the repair built from its core, before anything switches.
    Ready {
        /// The range.
        range: RangeId,
        /// The sender.
        from: ServerId,
        /// The snapshot.
        at: Identity,
        /// The index and the term of each entry that the stream named as an open split's.
        // D-262
        open: Vec<(Index, Term)>,
    },
    /// The install switched: the range's replica is replaced by the one it built.
    Switched {
        /// The range.
        range: RangeId,
        /// The snapshot installed.
        at: Identity,
        /// The configuration in force at the snapshot's last index, read out of the
        /// streamed bytes (`ananke_raft::snapshot::staged_record`).
        config: Box<Configuration>,
        /// The descriptor the switch put in place, read back from the store. The host's table
        /// has it since the switch, which is what the receipt check reads (SHARD.md §3).
        // D-097, D-220
        descriptor: Option<Box<RangeDescriptor>>,
        /// The descriptor that the host's table held of the range until the switch. `None` for a
        /// range that it held none of. `None` too under `JobsRunInsideTheSwitch`, where the host
        /// writes the table itself when it steps this.
        // D-220
        before: Option<Box<RangeDescriptor>>,
        /// The install's decision: for a range the node held, the step that took the
        /// hold (D-047). A switch that rebuilds no replica lets the hold go with the
        /// core it had, and traces that decided here.
        // PROPOSED(D-134): a hold let go with no switch is traced.
        decided: Decision,
    },
    /// The install did not switch: the range goes on with the replica it has, and its
    /// hold is released.
    Abandoned {
        /// The range.
        range: RangeId,
        /// The install's decision, the step that took the hold (D-047): the release
        /// is traced decided here, so the record carries both ends of the hold.
        // PROPOSED(D-134): a hold let go with no switch is traced.
        decided: Decision,
    },
}

impl SnapAnswer {
    /// The range this answer is about.
    #[must_use]
    pub fn range(&self) -> RangeId {
        match self {
            SnapAnswer::Taken { range, .. }
            | SnapAnswer::Recorded { range, .. }
            | SnapAnswer::Installed { range, .. }
            | SnapAnswer::Failed { range, .. }
            | SnapAnswer::Acked { range, .. }
            | SnapAnswer::Ready { range, .. }
            | SnapAnswer::Switched { range, .. }
            | SnapAnswer::Abandoned { range, .. } => *range,
        }
    }
}

/// How many times one chunk is resent before its stream is given up, as the
/// one-group task counts them (RAFT.md §1).
///
/// **The correct node no longer trips it, and the number is still 4** (PROPOSED D-127).
/// What D-090 found below was the receiver, not the bound: it held a chunk and said
/// nothing — while the install a stream completed was pending, and for the whole of any
/// install its `snapshot` task made — and the sender counted that silence as a lost
/// chunk. On `c5cd18d`, `sim/install.rs`'s 32 seeds gave up 21 streams on 14 seeds with
/// every receiver up; with the receiver answering what it holds (`Task::held`,
/// [`Installing`]) and an answer counted once it has reached the node (`answered_in`),
/// they give up none, and the longest run of resends of one chunk is 3.
/// `NodeVariant::SilentWhileInstalling` keeps the silence beside the fix.
///
/// D-090's finding, as it stood: **the correct node trips this bound, and it is left
/// alone on purpose.** It reads 4 while RAFT.md:210 says eight and the one-group task
/// counts to eight, so correcting it looked like part of D-090's sentence — until it
/// was measured. `sim/install.rs`,
/// 32 seeds in release, correct node: **2 112 streams given up on this bound**, with
/// runs of up to **nine** consecutive resends of one chunk, so raising 4 to 8 would not
/// have stopped it either. The cause is not the number: the receiver answers *nothing*
/// while an install decision is pending (`Inbound::pending`, "the sender retries once
/// the switch settles"), and the sender counts that silence as a lost chunk. A bound
/// the correct system trips is a model error to fix and never a bound to widen (D-030,
/// D-039), the model error is in the wiring this branch stacks on rather than in this
/// slice, and it is reported rather than papered over: **issue #120**, and D-090's
/// consequences.
// PROPOSED(D-090): measured, tripped by the correct node, and deliberately not widened.
// PROPOSED(D-127): the trip was the receiver's silence, and the number is unchanged.
const CHUNK_RESENDS: u32 = 4;

/// Whether the node's `snapshot` task is making an install, shared with the node's
/// `net` task.
///
/// The `snapshot` task is the only part of the node that answers a chunk, and it makes
/// an install inline — a placeholder's whole creation, a live install's switch — and
/// answers nothing else until it is done. Measured on `sim/install.rs` before D-127,
/// one install took 80 to 145 ms of the task's time there, and installs that land
/// together run back to back, so a chunk that reached the node behind two of them sat
/// unanswered for longer than the 250 ms a sender's `CHUNK_RESENDS` allows a receiver
/// gone silent. The `net` task takes every chunk off the wire, and it answers one that
/// arrives while this is set with [`queued`]: the chunk is held, behind an install,
/// and nothing about its stream has changed.
// PROPOSED(D-127): the node answers a chunk while its `snapshot` task is installing.
#[derive(Clone, Debug, Default)]
pub struct Installing(Arc<AtomicBool>);

impl Installing {
    /// Whether an install is being made now.
    #[must_use]
    pub fn now(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }

    /// Marks an install as being made until the mark is dropped, which it is however
    /// the install ends.
    pub(crate) fn mark(&self) -> Making {
        self.0.store(true, Ordering::SeqCst);
        Making(self.0.clone())
    }
}

/// One install being made: see [`Installing::mark`].
pub(crate) struct Making(Arc<AtomicBool>);

impl Drop for Making {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

/// What the node's `net` task answers a chunk that reaches the node while an install is
/// being made ([`Installing`]): `Waiting` at the chunk's own term and identity, framed
/// for its range and sent as from `id`. `None` for anything but a chunk.
///
/// It is the answer the `snapshot` task gives a stream it holds and has not finished
/// with (`Task::held`), and the sender takes it the same way: the resend count starts
/// again, nothing is counted against either bound, and the chunk falls due on the
/// ordinary resend timer (`booked`, `Step::Wait`). The `snapshot` task still takes
/// the chunk itself once the install is made and answers it as it always did, so a
/// sender hears this first and the chunk's own answer after. The incarnation is 0: a
/// sender reads only an `Installed` answer's (D-042), and this one has no store to
/// read it from.
// PROPOSED(D-127): the node answers a chunk while its `snapshot` task is installing.
#[must_use]
pub fn queued(id: ServerId, range: RangeId, message: &Message, largest: usize) -> Option<Bytes> {
    let Message::InstallSnapshot {
        term,
        last_index,
        last_term,
        take,
        ..
    } = message
    else {
        return None;
    };
    let encoded = Frame {
        from: id,
        message: snapshot::waiting(*term, (*last_index, *last_term, *take)),
    }
    .encode();
    let mut builder = crate::frame::Builder::new(largest);
    if !builder.fits(encoded.len()) {
        return None;
    }
    builder.push(range, &encoded);
    Some(builder.finish())
}

/// How many times a stream is restarted from its first byte before the sender counts
/// the checkpoint unusable and asks for a fresh take: RAFT.md:210-212, "restarted from
/// its first byte, twice, and at the third such ask the leader counts the checkpoint
/// as unusable", and `STREAM_RESTARTS` in the one-group task.
///
/// It counts a [`SnapshotStatus::Restart`] and nothing else. A cap-wait is a different
/// answer with a different bound — see [`Step::Wait`].
// PROPOSED(D-090): the node honours RAFT.md's restart bound.
const STREAM_RESTARTS: u32 = 2;

/// The two counters RAFT.md:209-212's give-up bounds are made of.
///
/// A value of its own so that [`booked`] — everything one answer does to them — is a
/// pure function a check can drive, for the same reason [`step_for`] is one. The
/// distinction matters and was found by review: driving `step_for` alone proves what
/// the node *decides* about an answer and nothing about what it then *records*, and
/// the recording is where both bounds actually live.
// PROPOSED(D-090): the bounds' arithmetic is a value a check can drive.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Counted {
    /// Resends of the chunk outstanding on this stream, which [`CHUNK_RESENDS`]
    /// bounds. Any answer at all clears it: that bound is for a receiver gone silent,
    /// and a receiver that answers is not silent. An answer counts from when it reaches
    /// the node, not from when this task reads it (`answered_in`, PROPOSED D-127).
    resends: u32,
    /// How many times this stream has been restarted from its first byte at a
    /// receiver's ask, which [`STREAM_RESTARTS`] bounds. Cap-waits are not counted
    /// here: a stream waiting its turn has covered no ground it must cover again.
    // PROPOSED(D-090): the node honours RAFT.md's restart bound.
    restarts: u32,
}

/// One stream being sent to one follower of one range: the sender's bookkeeping, and
/// when the chunk outstanding on it falls due for a resend.
struct Outbound {
    sender: Sender,
    deadline: ananke_env::Instant,
    /// The two counters the give-up bounds are made of.
    // PROPOSED(D-090): the bounds' arithmetic is a value a check can drive.
    counted: Counted,
    /// The furthest point the stream reached, as (file position, offset): an
    /// acknowledgement past it is progress, and progress is what check quorum counts
    /// for a refused follower (D-049). It is of this office: the next one begins again.
    furthest: (usize, u64),
    /// The chunk outstanding, as it was read. The office that takes the stream over sends it
    /// without a file operation.
    // D-270: a stream outlives the office that opened it.
    chunk: Option<Message>,
    /// When a chunk of the stream was last sent, or when it was opened.
    // D-270
    used: ananke_env::Instant,
}

/// For how many longest election timeouts a stream waits for an office that uses it. A node waits
/// as long for a word of a range's leader before it asks whether the range is still its own
/// (D-166), and a leader for one of the server that it brings in (D-245).
// D-270: a stream outlives the office that opened it.
const UNUSED_FOR: u64 = 10;

/// What one arriving answer asks of the stream it answers (RAFT.md:209-212).
///
/// A free function over the status and the restarts already counted, so that the bound
/// is a thing a check can drive directly rather than a branch buried in an async
/// receive loop.
// PROPOSED(D-090): the node honours RAFT.md's restart bound, and a cap-wait has one of
// its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    /// Send on from where the answer points.
    Resume,
    /// The stream is installed and ends here.
    Done,
    /// Start the stream again from its first byte, and count the restart.
    Restart,
    /// Wait for a slot under the receiver's cap: nothing is restarted, because nothing
    /// was staged and this stream stands exactly where it stood. The chunk outstanding
    /// falls due on the ordinary resend timer and is asked again.
    ///
    /// **It is counted against no give-up bound at all**, and the measurement is what
    /// says so. Bounding it by [`CHUNK_RESENDS`], on the reading that a cap-wait is an
    /// unanswered chunk from the sender's side, was tried first: with four ranges over
    /// a cap of two and this bound at 8, the *correct* node ran to ten consecutive waits
    /// on one stream and two streams in thirty-two seeds were given up for waiting; at
    /// the 4 this tree ships, its worst run of waits over a hundred seeds is 5, which is
    /// over that as well. A bound the correct system trips is a
    /// model error and not a bound to widen (D-030, D-039), and the model error is
    /// plain in RAFT.md:218-220 — "a slot the cap frees is granted to a stream that is
    /// asking for it, never reserved for one that asked earlier". A stream that has
    /// stopped asking cannot be granted the slot it is waiting for, so a bound on the
    /// asking is a bound on the mechanism.
    ///
    /// What bounds it instead is already there, and is two things. A receiver that
    /// answers is alive and is queueing this stream, which is why the answer resets
    /// the resend counter; a receiver that goes *silent* leaves the chunk unanswered
    /// and `CHUNK_RESENDS` bounds it exactly as it bounds any other. And the stream is
    /// ended from above when its range's Raft supersedes it — a leader change, a new
    /// term, a follower that caught up — which is where a stream that should stop
    /// waiting is stopped.
    Wait,
    /// The restart bound is spent: count the checkpoint unusable and ask for a fresh
    /// take (RAFT.md:210-212).
    Unusable,
    /// The receiver refused the completed stream under the overlap rule (SHARD.md §5,
    /// Q27): the stream ends, nothing is counted against either bound, and the range's
    /// core is let stream again only after a minimum election timeout, from a fresh
    /// take where the checkpoint predates the range's last split or merge.
    ///
    /// A receiver that has left the range answers the same to a checkpoint from before that
    /// (SHARD.md §7, D-211). Its removal raised the range's generation, so the checkpoint
    /// predates that too, and a fresh take is what the receiver can install.
    ///
    /// Until D-110 this answer was a [`Step::Restart`], which spent RAFT.md:210-212's
    /// bound on a checkpoint nothing was wrong with: at the third refusal the leader
    /// counted it unusable and retook (#177).
    // D-110: the overlap rule's refusal ends the stream and counts nothing.
    Overlapped,
}

/// The step one answer takes, given how many restarts this stream has already been
/// through.
///
/// `restarts` is the count *before* this answer, so the third `Restart` of a stream —
/// arriving with two already counted — is the one that spends the bound, which is what
/// RAFT.md:210-212 says in words.
// PROPOSED(D-090): the node honours RAFT.md's restart bound.
fn step_for(status: SnapshotStatus, restarts: u32, variants: NodeVariants) -> Step {
    // The variant: the node as it stood before this bound, where a restart reset the
    // resend counter and nothing counted the restarts, so a stream told to start over
    // restarted for as long as it was told to and neither bound was ever reached.
    let bounded = !variants.contains(NodeVariant::RestartsNotCounted);
    match status {
        SnapshotStatus::More => Step::Resume,
        SnapshotStatus::Installed => Step::Done,
        SnapshotStatus::Waiting => Step::Wait,
        // D-110: the overlap rule's refusal, counted against no bound.
        SnapshotStatus::Overlaps => Step::Overlapped,
        SnapshotStatus::Restart if bounded && restarts >= STREAM_RESTARTS => Step::Unusable,
        SnapshotStatus::Restart => Step::Restart,
    }
}

/// What one step does to the sender's two counters: the whole of RAFT.md:209-212's
/// bookkeeping on the node, in one place.
///
/// Hoisted out of [`Task::response`]'s arms, and the review that asked for it gave the
/// reason. A check that drives [`step_for`] alone asserts the *decision* and leaves the
/// *record* free: the two lines that make these bounds real — the reset of the resend
/// counter on a wait, and the increment of the restart counter — could each be deleted
/// with the whole workspace suite still green. Deleting either one here now fails
/// `a_wait_clears_the_resend_counter_and_a_restart_is_the_only_step_that_counts_one`,
/// and the first also fails the four-ranges-over-two-slots check, which is where it
/// shows what it costs: the correct node starts giving streams up for *waiting*.
///
/// What is still not asserted is the one statement below that calls this, and the async
/// loop around it. That wants a simulated environment driving the task and is named as
/// owed rather than papered over.
// PROPOSED(D-090): the bounds' arithmetic is a value a check can drive.
fn booked(step: Step, counted: Counted) -> Counted {
    match step {
        // An answered chunk, whichever answer it was: the receiver is alive, so the
        // silence [`CHUNK_RESENDS`] is for has not happened and its count starts again.
        Step::Resume | Step::Wait => Counted {
            resends: 0,
            ..counted
        },
        // RAFT.md:210-212's count, and the reset beside it: the stream begins again at
        // its first byte, so the chunk outstanding on it is a new one.
        Step::Restart => Counted {
            resends: 0,
            restarts: counted.restarts + 1,
        },
        // The stream ends here, and its bookkeeping ends with it. An overlap refusal
        // ends it too and counts nothing: the next stream after the wait opens with
        // counters of its own (D-110).
        Step::Done | Step::Unusable | Step::Overlapped => counted,
    }
}

/// The answer one refusal carries: the wait a cap-wait gets, and the start-over every
/// other refusal gets.
///
/// A free function for the reason [`step_for`] and [`booked`] are, and this one was
/// found by review rather than reasoned to. It is the whole of this entry *on the
/// wire*, it is one `match`, and inside an async method that also traces, stamps an
/// incarnation, frames and sends, nothing in the tree could assert it —
/// [`snapshot::waiting`] has exactly one caller and the committed scenario answers no
/// cap-wait at all, so making this arm send [`snapshot::start_over`] again reinstated
/// the conflation with every test still passing.
// PROPOSED(D-090): the answer says which refusal it is, not only the trace.
fn refusal(status: SnapshotStatus, term: Term, at: snapshot::Echoed) -> Message {
    match status {
        SnapshotStatus::Waiting => snapshot::waiting(term, at),
        // D-110: the overlap rule's refusal says so on the wire.
        SnapshotStatus::Overlaps => snapshot::overlaps(term, at),
        _ => snapshot::start_over(term, at),
    }
}

/// Whether an answer from `to` about `range`'s stream waits in the `snapshot` task's
/// queue: a stream whose answer has reached the node, which RAFT.md:231-233's resend
/// bound does not count as unanswered (`Task::due`).
///
/// A free function over the queue for the reason [`step_for`] is one: the bound's
/// reading is a thing a check drives directly rather than a branch inside an async loop.
// PROPOSED(D-127): an answer in the queue is an answer.
fn answered_in(snaps: &Queue<SnapJob>, range: RangeId, to: ServerId) -> bool {
    snaps.count(|job| {
        matches!(job, SnapJob::Response { range: of, from, .. } if *of == range && *from == to)
    }) > 0
}

/// Whether a chunk of `range`'s stream from `from` waits in the `snapshot` task's queue: it has
/// reached the node, and the task has been too busy to take it.
// D-238: a slot whose stream stands still goes to one that asks.
fn chunk_waits(snaps: &Queue<SnapJob>, range: RangeId, from: ServerId) -> bool {
    snaps.count(|job| {
        matches!(job, SnapJob::Chunk { range: of, from: sender, .. } if *of == range && *sender == from)
    }) > 0
}

/// Whether the stream a refusal for overlap ended is streamed again from a fresh take,
/// once its wait is over (SHARD.md §5, Q27): "from a fresh take if its checkpoint lies
/// below the last split or merge its range applied, since only a newer snapshot can stop
/// overlapping, and otherwise from the same checkpoint, since the overlap is the
/// receiver's to clear".
///
/// `streamed` is the descriptor the refused checkpoint carries, read out of its version
/// directory, and `now` the descriptor the range holds now. The generation rises at every
/// split and merge, and at the end of every change of voters (Q6). So a checkpoint that lies
/// below the last split or merge has a generation below the range's, and so has one that lies
/// below the removal of a node which refused it for that (SHARD.md §7, D-211). One that lies
/// below another change of voters alone is retaken without need, at the cost of one take.
/// Any other answer retakes: a generation above the range's own is no checkpoint this
/// replica took, and a checkpoint or a descriptor that cannot be read says nothing of
/// when the checkpoint was taken. A wrong "no" is the costly mistake — the leader
/// streams the same refused checkpoint again after every wait, for as long as nothing
/// else moves the range's record on — and a wrong "yes" costs one take, so every doubt
/// is a retake.
///
/// A free function for the reason [`step_for`] and [`booked`] are (D-090), and #180's
/// review is why: inside the task's loop the decision was one expression that no test
/// could fail, since no run of the tree computed anything but "no".
// D-110: the fresh take, read by the checkpoint's generation.
// D-211: the same for a checkpoint from before the receiver's removal.
fn retake_after_overlap(streamed: Option<&RangeDescriptor>, now: Option<&RangeDescriptor>) -> bool {
    match (streamed, now) {
        (Some(streamed), Some(now)) => streamed.generation != now.generation,
        _ => true,
    }
}

/// What SHARD.md §5's overlap rule (Q27) says of a completed stream of `range`, on a
/// node whose initialised replicas' descriptors are `held`.
// D-110: one decision for both install paths, failing closed.
// D-114: read by the split's test in `server.rs`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Admission {
    /// Install it.
    Install,
    /// Refuse it with `Overlaps`: its span overlaps another initialised replica on the
    /// node, or, for an install into a placeholder, the range itself was created on the
    /// node meanwhile.
    Overlaps,
    /// Refuse it with a start-over (`Unusable`): its staged bytes name no span, so the
    /// rule has nothing to check. No take of this tree makes such a snapshot.
    NoSpan,
    /// Refuse it with `Overlaps`, traced `Outdated`: the node has left the range, at a later
    /// generation than the snapshot's (SHARD.md §7).
    // D-211
    Outdated,
}

impl Admission {
    /// Why a placeholder's install is refused, as its start over is traced, or `None` where it
    /// is let in.
    fn refused(self) -> Option<StartOver> {
        match self {
            Admission::Install => None,
            Admission::Overlaps => Some(StartOver::Overlaps),
            Admission::NoSpan => Some(StartOver::Unusable),
            Admission::Outdated => Some(StartOver::Outdated),
        }
    }
}

/// The overlap rule's decision for a completed stream of `range` whose staged bytes
/// carry the descriptor `streamed`, on a node holding `held` (SHARD.md §5, Q27): "a
/// snapshot is installed on a node only if its span overlaps no other initialised
/// replica there". One decision for both paths, an install into a placeholder
/// (`into_placeholder`, D-109 §2) and an install onto a replica the node holds. The install
/// into a placeholder asks it twice, the second time under the range's hold (D-214).
///
/// **An install into a placeholder makes a replica**, so it asks the node's marks too, which is
/// why it hands them in (SHARD.md §7). A snapshot from before the node left the range is
/// refused, whatever its span. A node that holds the range asks no mark, and that is looked
/// at first: the replica that is here is the later word.
///
/// **It fails closed.** A snapshot whose descriptor cannot be found, or whose span is
/// empty or inverted, is refused, on both
/// paths, as the placeholder's path always refused one: before #180's review the second
/// path installed it "as before", so a walk that missed the descriptor switched the rule
/// off with every test still green. `SnapshotOverlapsReplica` installs whatever the span
/// overlaps; it keeps the refusal of a placeholder's install of a range created on the
/// node meanwhile, which is the same replica made twice rather than an overlap, and it
/// keeps the refusal of a snapshot that names no span.
// D-110: one decision for both install paths, failing closed.
// D-114: read by the split's test in `server.rs`, which holds what a reader of
// the host's table sees at a split against this rule.
// D-211: the marks, at an install that makes a replica.
pub(crate) fn admission(
    range: RangeId,
    streamed: Option<&RangeDescriptor>,
    held: &BTreeMap<RangeId, RangeDescriptor>,
    into_placeholder: Option<&Marks>,
    variants: RangeVariants,
) -> Admission {
    // A span that is empty or inverted names no key either, on either path: the filter
    // stood on the placeholder's path alone until #185's review (NB4).
    let Some(streamed) = streamed.filter(|streamed| streamed.start < streamed.end) else {
        return Admission::NoSpan;
    };
    if let Some(marks) = into_placeholder {
        if held.contains_key(&range) {
            return Admission::Overlaps;
        }
        if marks.refuse(range, streamed.generation, variants) {
            return Admission::Outdated;
        }
    }
    if variants.contains(RangeVariant::SnapshotOverlapsReplica) {
        return Admission::Install;
    }
    if over_the_span(range, streamed, held).next().is_some() {
        Admission::Overlaps
    } else {
        Admission::Install
    }
}

/// The replicas among `held` that lie over the span of `streamed`, a snapshot of `range`. The
/// overlap rule refuses the snapshot for them ([`admission`]), and it is them that the node asks
/// about when it has refused a new replica for them (`SnapshotTask::ask_about`), so that the two
/// name the same.
// D-110
// D-255: the node asks about them.
fn over_the_span<'a>(
    range: RangeId,
    streamed: &'a RangeDescriptor,
    held: &'a BTreeMap<RangeId, RangeDescriptor>,
) -> impl Iterator<Item = RangeId> + 'a {
    held.iter()
        .filter(move |&(other, held)| {
            *other != range && held.start < streamed.end && streamed.start < held.end
        })
        .map(|(other, _)| *other)
}

/// The spans the switch of an install onto a store of `prefix` replaces, where the host
/// holds `in_force` for the range at the switch, the plan hosted the range at `hosted`
/// when its stream completed, and the snapshot's descriptor is `streamed`.
///
/// **A replica the node holds a descriptor of** (`in_force`) replaces that descriptor's
/// span, as the host holds it at the switch and not as the plan held it at the stream's
/// last chunk: a split's apply can land between the two (an apply job queued before the
/// hold), and so can another stream's `Switched`, and the copy then names a span the
/// replica no longer holds and the keys of a right half beside it. P's post-split snapshot
/// onto a P that never applied the split takes the right half's keys out with the rest,
/// since no replica on the node owns them (the overlap rule keeps it so, SHARD.md §5,
/// Q27). [`NodeVariant::InstallReplacesCopiedSpan`] replaces the copy (D-132).
///
/// **A replica with none** is not the correct node's: a bootstrap, a split's batch and an
/// install each write a descriptor, and a re-seed makes no user range (D-225). Only
/// [`NodeVariant::ReseedMakesUserRanges`] makes one, hosted at configuration's span, and the
/// branch for it is there for that variant alone. It replaces the snapshot's span, as D-128 had
/// it, so that the variant is the node as it was before D-225.
///
/// A free function for the reason [`admission`] is: inside `finish` this was one field
/// of the install read at one call, and no run of the tree told the two apart until the
/// sharded sweep linearized a key that span had removed.
// D-128: a span-less replica's install replaces the snapshot's span alone. The variant's, D-225.
// D-132: an initialised replica's, the host's descriptor's span at the switch.
fn switched_spans(
    prefix: &KeyPrefix,
    hosted: &[KeyRange<Bytes>],
    in_force: Option<&RangeDescriptor>,
    streamed: &RangeDescriptor,
    variants: NodeVariants,
) -> Vec<KeyRange<Bytes>> {
    if in_force.is_some() && variants.contains(NodeVariant::InstallReplacesCopiedSpan) {
        return hosted.to_vec();
    }
    let span = in_force.unwrap_or(streamed);
    vec![prefix.span(), span.start.clone()..span.end.clone()]
}

/// For each range, its install's switch and the jobs that the `apply` task runs for it
/// exclude each other: an entry, a take or a record runs before the switch reads what it
/// replaces, or after the installed replica is in place, and never between (D-220; for a split
/// alone since PROPOSED D-133). Shared by the `snapshot` task, which holds a range from its
/// switch's re-check, the `apply` task, which holds it from before it asks whether an entry is
/// applied already until the apply has ended, and the host, which lets go of a switched
/// range's hold when it steps `Switched`. A collection holds its range for the whole of its
/// removal, which is a switch of the same kind (`Task::collect`).
///
/// **So do the two that can make a replica in the span of a right half R** (D-214): the split
/// that makes R, and an install into a placeholder, of R or of a range that R has split into
/// since. Each holds its range and the span it makes it over (`enter_to_make`), so two of
/// them wait for each other where their spans share a key. The split holds R from its look at
/// the host's table to both descriptors in it, and the install from its last look at the table
/// to its range's descriptor in it (`Task::install_placeholder`). So the later of the two finds
/// what the earlier one made. This hold ends in the table and not at `Switched`, since the
/// split writes nothing of a replica that it finds.
///
/// **A collection takes that hold as well**, over the span that it deletes, until its range is
/// out of the table (D-167). The range can be one that R has split into. Then the split of
/// R's parent finds it, and it stays until the split is traced, or the split finds it gone and
/// makes R. Without the hold the split could find it when its deletion was in force already. The
/// trace then had a node that held neither R nor a part of it, and whose split made no R.
///
/// **What ends a split holds P for its one write** (D-262, `open_splits::close`), since an install
/// and a deletion of P write the same record. The task that does it can hold R then, so it waits
/// for nobody: where another has P, the split stays open until the next entry of R comes that way
/// or the node starts again.
///
/// **No wait is circular.** The `apply` task is the only one that waits for a second range with one
/// in hand: it has the parent and then R. The `snapshot` task holds nothing while it waits for a
/// range or for the span that an install gave up, and once it holds one it waits only for the
/// engine and the disk, and for no job of the `apply` task: a take or a record that it needs is one
/// that has ended. A collection waits for no hold: where another has its range or a key of its
/// span, it ends, and the collector asks again later. The host waits for no hold, and it steps
/// `Switched` whatever waits. The engine runs one install at a time, and an install that runs has
/// every hold it needs.
///
/// The node's hold stops a range's core and not the `apply` task, so without this one an apply
/// job queued before that hold lands while the switch runs (`Task::finish`, the re-checks).
/// `Engine::install_spans` numbers an install at the call and switches tens of milliseconds
/// later (D-107), and a split's apply landing there wrote its batch at a higher number and
/// narrowed the host's table after the switch had read it: the switch removed the right
/// half's keys, and where the apply carried the store past the snapshot's index the switch
/// took it back there (seed 13283 of the sharded sweep, #225). A split in flight at the
/// switch's reads is the same, from the other side. Any other job that lands there leaves what
/// it wrote on top of the snapshot. A delete takes a key that the snapshot has again (seed 2047
/// of the node sweep under `SharedSnapshotDir`), a write puts an older value over the
/// snapshot's, range 0's id counter goes back, and a record below the snapshot is what the
/// next start opens the store by.
///
/// **The switch's hold ends at `Switched`, not at the switch.** The host restates the
/// range's applied index, in the store and in the `apply` task's state, when it steps
/// `Switched` (`ServerHost::installed`). Without D-126 it took the index back to the snapshot's
/// there, and an entry past the snapshot that the `apply` task applied between the switch and
/// that step was applied again after it. Let go at the switch, seed 13283's split waited out
/// the switch, was the install's, and the job's next entry, 168, applied before the host
/// stepped `Switched` and again after it: "applied index 168 of group 44 after 166". Held to
/// `Switched`, every entry of the job waits until the range's applied index is the installed
/// one.
///
/// **The span that the range had before the switch is held as long** (`Inside::until_switched`).
/// The table has the installed descriptor from the switch on, and the trace gets it at the host's
/// step. Where the install narrowed the range, a replica that an install into a placeholder made
/// in between over the part given up would overlap the range in the trace, and check 8 would
/// name it. So `enter_to_make` waits there until `Switched`. Before D-220 the table had the
/// whole span until then, and the overlap rule refused such an install.
///
/// **Two holds are taken in the order of the ranges' start keys, the left one first**, by
/// whichever task takes them. So two tasks that each want two ranges never wait for each other.
/// A split holds P and then R, whose span begins above P's start, and a merge holds L and then R.
/// Where a second hold is taken the order is asserted (`SwitchOrSplit::left_first`). Nobody
/// waits for a range's core with a hold in hand. A core is asked for in the core's own queue of
/// inputs, and the `raft` task, which steps that queue, waits for no hold.
///
/// Each side asks again every `INSTALL_RETRY` (`server.rs`, a millisecond) while the
/// other holds the range, as a non-voter's split waits out another install
/// (`apply_removing_unless_installed`). Nothing awaits where the range is free, so a run in
/// which the two never meet is the run it was. A job that waited says so in the trace, and so
/// does an install onto a replica that is there (`RaftSwitchWaited`). What waits in
/// `enter_to_make` waits in silence. While a job waits, the node's other jobs wait behind it,
/// those of its other ranges too, since one task runs them all in order (Q14). The `apply` task
/// takes one job at a time and the `snapshot` task one switch, so a range is never held twice by
/// one side.
/// [`NodeVariant::SplitAppliesInsideTheSwitch`] takes neither side's hold of the range that is
/// installed, and [`RangeVariant::SplitIgnoresHeldRightHalf`] neither side's hold of the right
/// half. [`NodeVariant::JobsRunInsideTheSwitch`] holds a range for a split, a change of voters
/// and a registration alone.
// PROPOSED(D-133)
// D-214: the right half, held by its parent's split and by an install into a placeholder.
// D-167: and a part of it, by its collection.
// D-220: every job of the range.
// D-260: the order of two holds.
#[derive(Debug, Default)]
pub struct SwitchOrSplit {
    state: std::sync::Mutex<Holds>,
    /// The open splits of every range here. Whoever writes a range's record holds the range.
    // D-262
    pub(crate) open: OpenSplits,
    /// What shows that a range was made after the loss of this node's engine.
    // D-326
    pub(crate) made_after: MadeAfter,
}

/// The ranges a [`SwitchOrSplit`] holds, and of those the switched ones the host lets go of
/// at `Switched`, and the span of each that no one else may make or delete a replica over: the
/// one that its holder makes one over or deletes, or the one that a switched range had before its
/// switch.
#[derive(Debug, Default)]
struct Holds {
    held: BTreeSet<RangeId>,
    until_switched: BTreeSet<RangeId>,
    // D-214, D-167, D-220
    spans: BTreeMap<RangeId, KeyRange<Bytes>>,
    /// What the node has promised of the ranges that it holds nothing of yet, as the engine has
    /// it (SHARD.md §5, Q22).
    // D-251: a placeholder votes where its engine has never held the range.
    promises: BTreeMap<RangeId, Promise>,
    /// The request for a vote that came for a range while another held it, or while its new core
    /// was on its way to the `raft` task. One a range, and none outlives what it waits for.
    // D-251
    asked: BTreeMap<RangeId, Unheld>,
    /// The ranges that have a new replica here whose core the `raft` task does not have yet.
    // D-251
    made: BTreeSet<RangeId>,
}

impl SwitchOrSplit {
    /// Asserts, where one that holds the range starting at `left` is about to wait for the hold of
    /// the one starting at `right`, that the second lies to the right of the first.
    // D-260: the order of two holds.
    pub(crate) fn left_first(left: &Bytes, right: &Bytes) {
        debug_assert!(
            left < right,
            "the hold of the range at {right:?} is asked for behind that of the one at {left:?}"
        );
    }

    /// Holds `range` if no one does. A placeholder's vote is given and written under this hold:
    /// the `raft` task waits for nobody, so where another has the range it stays silent.
    // D-251
    pub(crate) fn try_enter(self: &Arc<Self>, range: RangeId) -> Option<Inside> {
        lock(&self.state).held.insert(range).then(|| Inside {
            owner: Some(self.clone()),
            range,
        })
    }

    /// Holds `range` for one that may make a replica of it over `span`, or delete one there, if
    /// no one holds `range` and no one else has such a hold over any key of `span`.
    // D-214, D-167
    fn try_enter_over(self: &Arc<Self>, range: RangeId, span: &KeyRange<Bytes>) -> Option<Inside> {
        let mut state = lock(&self.state);
        let meets = |other: &KeyRange<Bytes>| other.start < span.end && span.start < other.end;
        if state.spans.values().any(meets) || !state.held.insert(range) {
            return None;
        }
        state.spans.insert(range, span.clone());
        Some(Inside {
            owner: Some(self.clone()),
            range,
        })
    }

    /// Holds `range` for the caller once no one holds it, until the [`Inside`] handed back
    /// is dropped or handed to the host ([`Inside::until_switched`]).
    pub(crate) async fn enter<E: Environment>(self: &Arc<Self>, env: &E, range: RangeId) -> Inside {
        loop {
            if let Some(inside) = self.try_enter(range) {
                return inside;
            }
            env.clock().sleep(crate::server::INSTALL_RETRY).await;
        }
    }

    /// Holds `range` as [`enter`](Self::enter) does, for one of its jobs on `server` or, with
    /// `install`, for its install. One that had to wait says so once it holds the range, in a
    /// record decided where the wait began (D-047).
    // D-220
    pub(crate) async fn enter_and_say<E: Environment>(
        self: &Arc<Self>,
        env: &E,
        server: ServerId,
        range: RangeId,
        install: bool,
    ) -> Inside {
        if let Some(inside) = self.try_enter(range) {
            return inside;
        }
        let asked = env.decision();
        let inside = self.enter(env, range).await;
        env.trace_decided(
            asked,
            TraceEvent::RaftSwitchWaited {
                server: server.0,
                range: range.get(),
                install,
            },
        );
        inside
    }

    /// Holds `range` as [`enter`](Self::enter) does, for one that may make a replica of it over
    /// `span`: once no one else may make one over any key of `span` either, or delete one there,
    /// and the host has stepped the `Switched` of every range that had a key of it before its
    /// switch. While it waits for that it holds nothing.
    // D-214, D-167, D-220
    pub(crate) async fn enter_to_make<E: Environment>(
        self: &Arc<Self>,
        env: &E,
        range: RangeId,
        span: KeyRange<Bytes>,
    ) -> Inside {
        loop {
            if let Some(inside) = self.try_enter_over(range, &span) {
                return inside;
            }
            env.clock().sleep(crate::server::INSTALL_RETRY).await;
        }
    }

    /// The host stepped `range`'s `Switched`: the hold its switch handed over is let go. A
    /// range held by anyone else, or by no one, is left as it is.
    pub(crate) fn switched(&self, range: RangeId) {
        let mut state = lock(&self.state);
        if state.until_switched.remove(&range) {
            state.held.remove(&range);
            state.spans.remove(&range);
        }
    }

    /// What the node has promised of `range`, of which it holds nothing (SHARD.md §5, Q22).
    /// It stands still for whoever holds the range.
    // D-251
    pub(crate) fn promise(&self, range: RangeId) -> Promise {
        let state = lock(&self.state);
        state.promises.get(&range).copied().unwrap_or_default()
    }

    /// `promise` is on the disk. The start says so of what it found there, and a placeholder's
    /// vote once it is written, under its hold.
    // D-251
    pub(crate) fn promised(&self, range: RangeId, promise: Promise) {
        lock(&self.state).promises.insert(range, promise);
    }

    /// The term and the vote that a replica of `range` starts with, where whoever makes it, under
    /// the hold of the range, would write `hard`: the later term, and the promise's own vote with
    /// the promise's term ([`Promise::replica`]). `ReplicaForgetsPromise` writes `hard`.
    // D-251
    pub(crate) fn hard_state(
        &self,
        range: RangeId,
        hard: (Term, Option<ServerId>),
        variants: RangeVariants,
    ) -> (Term, Option<ServerId>) {
        if variants.contains(RangeVariant::ReplicaForgetsPromise) {
            return hard;
        }
        let (term, vote) = self.promise(range).replica(hard.0);
        if (term, vote) == (hard.0, None) {
            hard
        } else {
            (term, vote)
        }
    }

    /// The replica of `range` is made, and its own hard state holds the promise from here on.
    // D-251
    pub(crate) fn kept(&self, range: RangeId) {
        let mut state = lock(&self.state);
        state.promises.remove(&range);
        state.made.insert(range);
    }

    /// Keeps `request`, which asks for a vote, while its range is held or its new core is on its
    /// way. A server gives its vote to the first that asks in a term, so the one that is kept
    /// goes only for one of a later term. The `raft` task has it from [`asked`](Self::asked). It
    /// goes unanswered where the hold ends with no replica and no vote ([`Inside`]).
    // D-251
    pub(crate) fn keep(&self, request: Unheld) {
        let term = |of: &Unheld| match of.message {
            Message::RequestVote { term, .. } => term,
            _ => 0,
        };
        let mut state = lock(&self.state);
        let range = request.range;
        let waits = state.held.contains(&range) || state.made.contains(&range);
        let kept = state.asked.get(&range).map_or(0, term);
        if waits && term(&request) > kept {
            state.asked.insert(range, request);
        }
    }

    /// The request that was kept for `range`, once.
    // D-251
    pub(crate) fn asked(&self, range: RangeId) -> Option<Unheld> {
        lock(&self.state).asked.remove(&range)
    }

    /// The `raft` task has the core of `range`, and what comes for it from here on is the core's.
    // D-251
    pub(crate) fn taken(&self, range: RangeId) {
        lock(&self.state).made.remove(&range);
    }

    /// Whether anyone holds `range` now: what a directed test waits on.
    #[cfg(test)]
    pub(crate) fn holds(&self, range: RangeId) -> bool {
        lock(&self.state).held.contains(&range)
    }
}

/// One hold of a range in a [`SwitchOrSplit`], let go when dropped.
// PROPOSED(D-133)
pub(crate) struct Inside {
    owner: Option<Arc<SwitchOrSplit>>,
    range: RangeId,
}

impl Inside {
    /// No hold at all, for a variant that takes none where the correct node takes one.
    // D-220
    pub(crate) fn of_none(range: RangeId) -> Self {
        Self { owner: None, range }
    }

    /// A switch made: the hold is the host's to let go of, when it steps `Switched` and
    /// the range's applied index is restated (`SwitchOrSplit::switched`). Until then no replica
    /// is made over `had` either, the span that the range had in the table before the switch.
    pub(crate) fn until_switched(mut self, had: Option<KeyRange<Bytes>>) {
        if let Some(owner) = self.owner.take() {
            let mut state = lock(&owner.state);
            state.until_switched.insert(self.range);
            state.spans.extend(had.map(|span| (self.range, span)));
        }
    }
}

impl Inside {
    /// Lets go of the range once a placeholder's vote is written. The request that came meanwhile
    /// stays, and the `raft` task asks for it as soon as it has the write's end.
    // D-251
    pub(crate) fn voted(mut self) {
        if let Some(owner) = self.owner.take() {
            lock(&owner.state).held.remove(&self.range);
        }
    }
}

impl Drop for Inside {
    fn drop(&mut self) {
        if let Some(owner) = self.owner.take() {
            let mut state = lock(&owner.state);
            state.held.remove(&self.range);
            state.spans.remove(&self.range);
            // D-251
            if !state.made.contains(&self.range) {
                state.asked.remove(&self.range);
            }
        }
    }
}

/// The status a receiver answers a cap-wait with: a wait of its own, or — under the
/// variant — the start-over the node answered it with before this bound existed.
// PROPOSED(D-090): a cap-wait is answered as a wait, not as a start-over.
fn cap_status(variants: NodeVariants) -> SnapshotStatus {
    if variants.contains(NodeVariant::CapWaitIsAStartOver) {
        // The variant: the conflation as it stood. The sender cannot tell a receiver
        // that is busy from one whose checkpoint identity moved, so a stream merely
        // waiting its turn spends the restart bound and its leader retakes a
        // checkpoint that was never unusable.
        return SnapshotStatus::Restart;
    }
    SnapshotStatus::Waiting
}

/// A stream its receiver refused under the overlap rule (SHARD.md §5, Q27), or for a
/// checkpoint from before the receiver left the range (§7, D-211), ended and waiting out a
/// minimum election timeout before its range's core may stream again.
// D-110: the leader's wait.
struct Overlapped {
    /// When the wait is over.
    due: ananke_env::Instant,
    /// The version directory the refused stream read: what says whether the checkpoint
    /// predates the range's last split or merge. Pinned against the range's sweeps
    /// until the wait is over, as a stream's version is for the stream's life.
    version: PathBuf,
}

/// Whom an answer to a chunk is for: the server that sent the chunk, and the transport sender
/// of the chunk's frame, where the answer goes back to if this node has no route to that
/// server (SHARD.md §5; D-230).
// D-230: an answer without a route goes back to its request's sender.
#[derive(Clone, Copy, Debug)]
struct Asker {
    id: ServerId,
    sender: SocketAddr,
}

/// One stream being assembled from one sender of one range: where its bytes are going
/// and what to acknowledge next.
///
/// The planner keys the assembly and counts its bytes; this is the file-level detail
/// an acknowledgement needs, which no chunk carries on its own.
#[derive(Default)]
struct Inbound {
    /// Files fully received, with their sizes.
    done: BTreeMap<Bytes, u64>,
    /// The file arriving now: name, bytes received, total.
    current: Option<(Bytes, u64, u64)>,
    /// The last file completed: where an acknowledgement points between files.
    last_done: Option<(Bytes, u64)>,
    /// The install this stream completed into, waiting on the `raft` task's repair.
    /// While it is set the sender's further chunks are answered `Waiting` and nothing
    /// else (`Task::held`): the install's own answer ends the stream once it is made.
    /// Until PROPOSED D-127 they were ignored, as the one-group receiver ignores them
    /// (node.rs:1956-1959), and the sender gave the stream up for the silence (#120).
    ///
    /// Beside it stands the transport sender of the chunk that completed the stream. The
    /// install's answer is that chunk's, and it waits until the install is durable.
    // D-230: an answer without a route goes back to its request's sender.
    pending: Option<(Box<Install>, SocketAddr)>,
    /// The splits of the range that the stream named as open with the chunk that this assembly
    /// began with (SHARD.md §5). The install puts them on record here.
    // D-262
    open: Vec<OpenSplit>,
    /// Whether the install that is `pending` waits for the replica to apply one of those splits.
    /// The next chunk of the stream has the `raft` task look again.
    // D-262
    split_first: bool,
    /// Whether it waits in vain for that, since the replica stands still at a merge. What the
    /// stream's last chunk names then stands in the place of what the first one named.
    // D-276
    stands_still: bool,
}

/// In which staging directories something may lie. Those an assembly empties before it begins,
/// and for the others it makes no file operation.
// D-226: an assembly begins with an empty directory.
struct Stagings {
    /// Whether something may lie there, for each directory that the engine's open found, that
    /// the task staged a chunk into, or that it emptied.
    known: BTreeMap<PathBuf, bool>,
    /// The same for every other one: true where nobody listed the engine directory.
    others: bool,
}

impl Stagings {
    /// What the open of `engine` found under `engine_dir`. An engine of another directory says
    /// nothing of this one.
    fn found<E: Environment>(engine_dir: &Path, engine: &ananke_storage::Engine<E>) -> Self {
        let listed = engine.dir() == engine_dir;
        let names = if listed { engine.found() } else { &[] };
        let known = names
            .iter()
            .filter(|name| name.to_string_lossy().starts_with("staging"))
            .map(|name| (engine_dir.join(name), true))
            .collect();
        Self {
            known,
            others: !listed,
        }
    }

    fn may_hold(&self, dir: &Path) -> bool {
        self.known.get(dir).copied().unwrap_or(self.others)
    }

    /// The directories known to be of `range` in which something may lie.
    // D-260: one way to take a replica off a node.
    fn of(&self, range: RangeId) -> Vec<PathBuf> {
        let its = |dir: &Path| {
            let name = dir.file_name().map(|name| name.to_string_lossy());
            name.is_some_and(|name| crate::snapshot::stages(&name, range))
        };
        let known = self.known.iter();
        let holding = known.filter(|(dir, holds)| **holds && its(dir));
        holding.map(|(dir, _)| dir.clone()).collect()
    }
}

/// Takes `range`, whose replica has left this node, out of the tables that all the node's tasks
/// read. Whoever took the replica off the disk calls it, a collection or a merge that took the
/// range in, always in this order:
///
/// 1. it holds the range ([`SwitchOrSplit`]), and keeps the hold until this has returned;
/// 2. the range's mark is durable. The caller decides what it says, and what the batch holds and
///    which cause its record names;
/// 3. the batch is durable, and `RangeRemoved` traced with it;
/// 4. this, and then the `snapshot` task lets go of what it alone keeps of the range
///    (`Task::forget`) and says the word that ends the hold of the core. A collection does both in
///    its own job. For a merge it is [`SnapJob::TakenIn`], which the caller pushes.
// D-260: one way to take a replica off a node.
pub(crate) fn leave_the_tables<E: Environment>(
    range: RangeId,
    stores: &std::sync::Mutex<BTreeMap<RangeId, Arc<RaftStore<E>>>>,
    descriptors: &std::sync::Mutex<BTreeMap<RangeId, RangeDescriptor>>,
    applied: &std::sync::Mutex<BTreeMap<RangeId, crate::server::Applied>>,
    placeholders: &std::sync::Mutex<BTreeSet<RangeId>>,
    open: &OpenSplits,
) {
    lock(stores).remove(&range);
    lock(descriptors).remove(&range);
    lock(applied).remove(&range);
    lock(placeholders).remove(&range);
    // D-262: the record of its open splits went with its keys.
    open.set(range, Vec::new());
}

/// The node's `snapshot` task.
pub struct Task<E: Environment> {
    env: E,
    id: ServerId,
    sock: Arc<Named<E>>,
    addrs: BTreeMap<ServerId, SocketAddr>,
    pub(crate) peer_lookup: Option<crate::registry::PeerLookup>,
    /// The ranges that this node leads, by the `raft` task's word. `None` where no such task
    /// runs beside this one: every range is led then, in the term that its store has.
    // D-270: a stream outlives the office that opened it.
    pub(crate) offices: Option<Offices>,
    pub(crate) quiet: Option<Arc<std::sync::Mutex<crate::collection::QuietRanges>>>,
    /// What this node keeps of the ranges it has left. This task raises a mark before it
    /// deletes a replica, and asks it before an install makes one. Shared with the `apply`
    /// task, whose splits ask it.
    // D-211
    pub(crate) marks: Marks,
    stores: Arc<std::sync::Mutex<BTreeMap<RangeId, Arc<RaftStore<E>>>>>,
    config: RaftConfig,
    variants: NodeVariants,
    engine_dir: PathBuf,
    pub(crate) base_dir: PathBuf,
    /// The host's descriptors: a switched range's span is read here (SHARD.md §3;
    /// D-100, where the node's ranges stopped being configuration's).
    descriptors: Arc<std::sync::Mutex<BTreeMap<RangeId, RangeDescriptor>>>,
    /// Shared with the `apply` task: a live install moves a range's applied index,
    /// term and configuration without an apply, and both tasks read this.
    // PROPOSED(D-083): a live install moves the apply task's state with it.
    applied: Arc<std::sync::Mutex<BTreeMap<RangeId, crate::server::Applied>>>,
    plan: Snapshots,
    local: Queue<crate::server::Local>,
    snaps: Queue<SnapJob>,
    sending: BTreeMap<(RangeId, ServerId), Outbound>,
    receiving: BTreeMap<(RangeId, ServerId), Inbound>,
    // D-226: an assembly begins with an empty directory.
    stagings: Stagings,
    /// The streams refused under the overlap rule, waiting out a minimum election
    /// timeout before their range's core may ask for them again (SHARD.md §5, Q27).
    // D-110: the leader's wait.
    overlapped: BTreeMap<(RangeId, ServerId), Overlapped>,
    /// The installs that wait for the core of a replica which they end.
    // D-272
    ending: BTreeMap<(RangeId, ServerId), Ending>,
    /// The host's, for who waits at a replica that an install ends.
    // D-272
    pub(crate) replicas: Arc<std::sync::Mutex<crate::server::Replicas>>,
    /// The index of this task's last install into each range, onto a replica or making one. A
    /// sweep behind an older take reads it.
    // D-217
    installed: BTreeMap<RangeId, Index>,
    /// The host's placeholders (SHARD.md §5, Q22): the ranges this node holds no
    /// replica of and has had messages for, whose streams this task assembles and
    /// installs into a replica of its own creating.
    // D-109
    placeholders: Arc<std::sync::Mutex<BTreeSet<RangeId>>>,
    /// The ranges the plan hosts as placeholders, at their Raft interval alone: a
    /// placeholder's span is the snapshot's, and unknown until its stream completes.
    // D-109
    as_placeholder: BTreeSet<RangeId>,
    /// The store the node's engine was opened through — its first range's, or its
    /// anchor on a node that hosts none — which a placeholder's install opens the new
    /// replica's store beside (D-109).
    anchor: Arc<RaftStore<E>>,
    /// Whether the node runs on an engine a re-seed built: a placeholder's install then
    /// writes the quarantine (the host's `on_a_reseed`; D-035).
    // D-109
    on_a_reseed: bool,
    /// The range layer's variants: a placeholder's install is a creation, and draws its
    /// incarnation as `IncarnationPerRangeStream` says (PROPOSED D-108, D-109).
    range_variants: RangeVariants,
    /// Set while this task makes an install, for the node's `net` task to read.
    // PROPOSED(D-127): the node answers a chunk while its `snapshot` task is installing.
    installing: Installing,
    /// What a directed test lands at the switch, after the last await of the task's own
    /// and before what the switch reads: where an apply job queued before the hold lands.
    /// Timing it by the simulator's disk would move with every read on the path. An install
    /// into a placeholder has the same place, before its second ask of the overlap rule.
    // D-132
    // D-214: the placeholder's install.
    #[cfg(test)]
    at_the_switch:
        std::sync::Mutex<Option<std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>>>,
    /// Shared with the `apply` task: a range's switch and its jobs exclude each other
    /// (PROPOSED D-133, D-220), and so do an install into a placeholder and a split whose right
    /// half shares a key with it (D-214).
    switching: Arc<SwitchOrSplit>,
    /// What a directed test spawns once the switch is numbered, at `Engine::install_spans`'s
    /// call, and before it is awaited: where a split's apply that begins inside the switch
    /// lands. Spawned and not awaited, since on the correct node that apply waits out the
    /// switch. An install into a placeholder has the same place.
    // PROPOSED(D-133)
    // D-214: the placeholder's install.
    #[cfg(test)]
    at_the_numbering:
        std::sync::Mutex<Option<std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>>>,
    /// What a directed test lands while the switch is in flight, after the engine has
    /// numbered it and before this task restates the applied state: where a job the
    /// replaced core queued before the hold lands when it applies past the snapshot
    /// during `install_spans` (#113's review, F1).
    // PROPOSED(D-126)
    #[cfg(test)]
    after_the_switch:
        std::sync::Mutex<Option<std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>>>,
    /// What a directed test lands in a sweep of a range's versions, between its listing of the
    /// directories and its read of the record: where the `apply` task can start the range's
    /// next take.
    // D-217
    #[cfg(test)]
    between_the_reads:
        std::sync::Mutex<Option<std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>>>,
}

/// The spans that a switch replaced, and the last number of that switch in the engine.
// D-272
type Replaced = (Vec<KeyRange<Bytes>>, Seq);

impl<E: Environment> Task<E> {
    /// The task, with a planner already told which key intervals each range it hosts
    /// lives in.
    #[must_use]
    #[expect(
        clippy::too_many_arguments,
        reason = "the task names every end it is wired to: socket, stores, planner, queues"
    )]
    pub fn new(
        env: E,
        id: ServerId,
        sock: Arc<Named<E>>,
        addrs: BTreeMap<ServerId, SocketAddr>,
        stores: Arc<std::sync::Mutex<BTreeMap<RangeId, Arc<RaftStore<E>>>>>,
        config: RaftConfig,
        variants: NodeVariants,
        engine_dir: PathBuf,
        descriptors: Arc<std::sync::Mutex<BTreeMap<RangeId, RangeDescriptor>>>,
        applied: Arc<std::sync::Mutex<BTreeMap<RangeId, crate::server::Applied>>>,
        plan: Snapshots,
        local: Queue<crate::server::Local>,
        snaps: Queue<SnapJob>,
        placeholders: Arc<std::sync::Mutex<BTreeSet<RangeId>>>,
        anchor: Arc<RaftStore<E>>,
        on_a_reseed: bool,
        range_variants: RangeVariants,
        switching: Arc<SwitchOrSplit>,
        installing: Installing,
    ) -> Self {
        Self {
            stagings: Stagings::found(&engine_dir, anchor.engine()),
            env,
            id,
            sock,
            addrs,
            peer_lookup: None,
            offices: None,
            quiet: None,
            marks: Marks::default(),
            stores,
            config,
            variants,
            base_dir: engine_dir.clone(),
            engine_dir,
            descriptors,
            applied,
            plan,
            local,
            snaps,
            sending: BTreeMap::new(),
            receiving: BTreeMap::new(),
            overlapped: BTreeMap::new(),
            ending: BTreeMap::new(),
            replicas: Arc::default(),
            installed: BTreeMap::new(),
            placeholders,
            as_placeholder: BTreeSet::new(),
            anchor,
            on_a_reseed,
            range_variants,
            installing,
            #[cfg(test)]
            at_the_switch: std::sync::Mutex::new(None),
            switching,
            #[cfg(test)]
            at_the_numbering: std::sync::Mutex::new(None),
            #[cfg(test)]
            after_the_switch: std::sync::Mutex::new(None),
            #[cfg(test)]
            between_the_reads: std::sync::Mutex::new(None),
        }
    }

    /// Runs until the queue closes.
    ///
    /// The loop takes whichever comes first of a job and the nearest outstanding
    /// chunk's deadline, so a stream whose chunk was lost resends rather than waiting
    /// on a job that may never come.
    pub async fn run(&mut self) {
        loop {
            let job = match self.deadline() {
                Some(deadline) => {
                    let pop = std::pin::pin!(self.snaps.pop());
                    let timer = std::pin::pin!(self.env.clock().sleep_until(deadline));
                    match race(&self.env, pop, timer).await {
                        Either::Left(Some(job)) => Some(job),
                        Either::Left(None) => return,
                        Either::Right(()) => None,
                    }
                }
                None => match self.snaps.pop().await {
                    Some(job) => Some(job),
                    None => return,
                },
            };
            match job {
                Some(job) => self.job(job).await,
                None => self.due().await,
            }
        }
    }

    /// The nearest deadline of a chunk outstanding on any stream, or of a wait after
    /// an overlap refusal.
    // D-110: the leader's wait is a deadline of the task's loop.
    fn deadline(&self) -> Option<ananke_env::Instant> {
        self.sending
            .values()
            .map(|out| out.deadline)
            .chain(self.overlapped.values().map(|wait| wait.due))
            .min()
    }

    /// One job.
    async fn job(&mut self, job: SnapJob) {
        match job {
            SnapJob::SweepRetired(range) => {
                if !lock(&self.stores).contains_key(&range) {
                    self.sweep_gone(range, Vec::new()).await;
                }
            }
            SnapJob::CoreOf {
                right,
                range,
                from,
                held,
            } => self.core_came(right, range, from, held).await,
            SnapJob::TakenIn(range) => self.taken_in(range).await,
            SnapJob::Collect(order) => {
                let range = order.descriptor().range;
                let result = self.collect(order).await;
                self.local
                    .push(crate::server::Local::CollectionFinished { range, result });
            }
            SnapJob::Stream {
                range,
                to,
                index,
                term,
            } => self.open(range, to, index, term).await,
            SnapJob::Stop { range, to } => {
                self.sending.remove(&(range, to));
                self.overlapped.remove(&(range, to));
                self.plan.sent(range, to);
            }
            SnapJob::Chunk {
                range,
                from,
                sender,
                message,
            } => self.chunk(range, Asker { id: from, sender }, message).await,
            SnapJob::Response {
                range,
                from,
                message,
            } => self.response(range, from, message).await,
            SnapJob::Finish {
                range,
                from,
                repair,
                held,
            } => {
                let began = self.env.clock().now();
                self.finish(range, from, *repair, held).await;
                self.installed_since(began);
            }
            SnapJob::SplitFirst {
                range,
                from,
                stands_still,
            } => self.split_first(range, from, stands_still).await,
            SnapJob::Taken { range, version } => self.sweep(range, version).await,
            SnapJob::Host { range, spans } => self.plan.host(range, spans),
        }
    }

    /// A replica whose range has ended has left the tables, by a merge or by a snapshot: what this
    /// task alone keeps of it goes, and then the word goes to its core.
    // D-272: one way out for both.
    async fn taken_in(&mut self, range: RangeId) {
        debug_assert!(
            self.marks.ended(range),
            "a range taken in is marked for good"
        );
        debug_assert!(
            !lock(&self.stores).contains_key(&range),
            "a range taken in has left the tables"
        );
        self.end_what_names(range);
        let result = self.forget(range).await.map(|()| true);
        self.local
            .push(crate::server::Local::MergeFinished { range, result });
    }

    /// Ends each stream that names the split which made `right`, now that `right` has ended. The
    /// split was open when the stream began. A follower that has not applied it does so before it
    /// installs, and it would make a replica of a range that is no more.
    ///
    /// The core that asked for the stream hears that it was given up. It asks again, and that stream
    /// names what is open then. No core hears of a stream that waits for an office.
    ///
    /// A stream from before the merge that does not name `right` goes on. Its follower can have the
    /// frozen replica of `right` that the merge takes, and then the log leads it past the merge.
    // D-272: a stream outlives its office (D-270) and may not outlive what it names (D-262).
    fn end_what_names(&mut self, right: RangeId) {
        let names = |out: &Outbound| {
            let open = open_splits::decode(out.sender.named().clone()).unwrap_or_default();
            open.iter().any(|split| split.right == right)
        };
        let of_it = self.sending.iter().filter(|(_, out)| names(out));
        let ended: Vec<_> = of_it.map(|(&key, _)| key).collect();
        for (range, to) in ended {
            let waits = self.waits(range, to);
            self.sending.remove(&(range, to));
            self.plan.sent(range, to);
            if !waits {
                self.give_up(range, to);
            }
        }
    }

    /// The apply queue drained before this job and the Raft core remains held.
    /// Serialize the switch with the range's jobs, with split applies and with this task's
    /// installs: of this range, and of every range whose span shares a key with it
    /// (`SwitchOrSplit`).
    ///
    /// The core is held from the step that asked for this, and that step found no committed
    /// entry unapplied, so the `apply` task has no job of the range. If it had one, the two
    /// would exclude each other all the same (D-220). A job in flight here has the range, and
    /// this collection is given up: the collector asks again. A job that comes later waits for
    /// the whole removal, finds the range's store gone and writes nothing. What it wrote after
    /// the engine had numbered the removal would stay on a node that has left the range.
    ///
    /// The range's mark is written first, and is durable before anything goes ([`Mark`]): the
    /// answer's generation, and the replica's last term and vote. Its core is held and its last
    /// persist is over, so the store has the last of both. A replica that turns out to be
    /// wanted after all, because its leader was heard while the mark was written, stays with
    /// the mark beside it. While it is here nothing asks the mark, and its next removal raises
    /// it.
    ///
    /// The replica goes in this order: its keys and its Raft state, durably and in one
    /// switch; then its store and its descriptor, out of the host's tables; then its core,
    /// once the host steps the `CollectionFinished` this ends in. A request for the range
    /// that arrives in between waits behind the hold, and is answered as one that arrives
    /// later is, by what the tables hold for a range with no core
    /// (`ServerHost::refuse_unheld`). A descriptor or a store left there would read as a
    /// replica being created here, and the client would hear `NotLeader` for as long as it
    /// stayed.
    ///
    /// The engine traces the replica's `RangeRemoved` at the switch, before it deletes the
    /// tables and the log that the switch let go (`Engine::delete_ranges_traced`). So the trace
    /// says that the replica is gone from the instant from which a start finds none. A deletion
    /// that is refused, or that fails, traces none. A crash can still fall after the rename of
    /// `CURRENT` and before its directory is synced. The replica can then be gone with no
    /// record of it, and the mark is all that tells the next start.
    // D-166, D-195
    // D-211: the mark, and all that it keeps.
    // D-167: the record at the switch, and the hold of the span.
    // D-220: held against every job of the range.
    async fn collect(&mut self, order: Collection) -> io::Result<bool> {
        let descriptor = order.descriptor();
        let range = descriptor.range;
        let span = descriptor.start.clone()..descriptor.end.clone();
        let Some(_hold) = self.switching.try_enter_over(range, &span) else {
            return Ok(false);
        };
        if !self.may_delete(&order) {
            return Ok(false);
        }
        let Some(store) = lock(&self.stores).get(&range).cloned() else {
            return Ok(false);
        };
        if store.incarnation() != order.incarnation() {
            return Ok(false);
        }
        let (seq, excluded_at) = order.out_at();
        let mark = Mark {
            excluded_at,
            term: store.term(),
            vote: store.vote(),
        };
        if self
            .marks
            .raise(&self.env, &self.base_dir, range, mark, self.range_variants)
            .await
            .is_err()
            || !self.may_delete(&order)
        {
            return Ok(false);
        }
        let spans = vec![store.prefix().span(), span];
        let removed = TraceEvent::RangeRemoved {
            range: range.get(),
            generation: descriptor.generation,
            incarnation: order.incarnation(),
            cause: if order.heir().is_some() {
                ananke_env::RangeRemovedCause::Ended
            } else {
                ananke_env::RangeRemovedCause::Collected
            },
            kept: Some(ananke_env::RemovalKept {
                seq,
                excluded_at: mark.excluded_at,
                term: mark.term,
                vote: mark.vote.map(|vote| vote.0),
            }),
        };
        // D-167: traced at the switch, by the engine.
        let deleted = if self
            .range_variants
            .contains(RangeVariant::RemovalNotDurable)
        {
            self.delete_unsynced(&store, spans, removed).await
        } else {
            let deletion = store.engine().delete_ranges_traced(spans, removed);
            deletion.await.map(|_| ())
        };
        if let Err(error) = deleted {
            if store.engine().quiesced() {
                return Err(error);
            }
            return Ok(false);
        }
        // Who waits here is told of the range that has the keys now, as after a merge.
        // D-272
        let waited_for = lock(&self.replicas).get(&range).cloned();
        if let (Some(heir), Some(replica)) = (order.heir(), waited_for) {
            lock(&replica).replaced_by(heir, descriptor);
        }
        leave_the_tables(
            range,
            &self.stores,
            &self.descriptors,
            &self.applied,
            &self.placeholders,
            &self.switching.open,
        );
        self.forget(range).await?;
        Ok(true)
    }

    /// What this task alone keeps of a range goes, once the range's replica has left the node and
    /// [`leave_the_tables`] has run: its streams, in and out, and then its files.
    ///
    /// Between the two no stream of the range begins here. The tables have no replica of it, and it
    /// is no placeholder: the `raft` task makes one only of a range with no core, and it holds the
    /// core until this has ended.
    ///
    /// And what the range came out of has that split open no more: an entry of the range's own put
    /// this node out of it, or ended it.
    ///
    /// A crash before this, or inside it, needs no repair. The streams are in memory only, and the
    /// files are what the next start sweeps for a range that has a mark and no replica
    /// ([`SnapJob::SweepRetired`], which `server::run` pushes for each of `marks.departed()`). By
    /// the same mark it closes the split ([`open_splits::start`]).
    ///
    /// # Errors
    ///
    /// The engine's, from the write that closes the split.
    // D-260: one way to take a replica off a node.
    // D-262: and one way for its split to close.
    async fn forget(&mut self, range: RangeId) -> io::Result<()> {
        self.as_placeholder.remove(&range);
        let staged: Vec<_> = self
            .receiving
            .keys()
            .filter(|(r, _)| *r == range)
            .map(|&(_, peer)| self.plan.staging(range, peer))
            .collect();
        self.plan.forget(range);
        self.sending.retain(|&(r, _), _| r != range);
        self.receiving.retain(|&(r, _), _| r != range);
        self.overlapped.retain(|&(r, _), _| r != range);
        self.ending.retain(|&(r, _), _| r != range);
        self.sweep_gone(range, staged).await;
        open_splits::close(&self.switching, &self.stores, range, Index::MAX).await
    }

    /// Empties what a replica that has left the node leaves in the engine's directory: every
    /// version of its checkpoint, and staging directories.
    ///
    /// Of these the ones in `staged`, whose streams have just ended. What an earlier stream or an
    /// earlier run staged is left where the range may come back: the next stream from the same
    /// server empties it before it begins ([`Stagings`]). A range that has ended for good has no
    /// next stream, so there every directory goes in which something may lie. Where the open found
    /// none and this task staged nothing, the disk is not asked for them.
    // D-260: one way to take a replica off a node.
    async fn sweep_gone(&mut self, range: RangeId, mut staged: Vec<PathBuf>) {
        if self.marks.of(range).is_some_and(Mark::never) {
            staged = self.stagings.of(range);
        }
        for dir in staged {
            let _ = self.empty(&dir).await;
        }
        self.sweep_versions(range, &BTreeSet::new()).await;
    }

    /// The splits of `range` that the stream from `from` named as open, but for those that this node
    /// knows to be closed: what an install of the stream puts on record here, and what the
    /// table has from then on. `None` where no split is named.
    // D-262
    fn named(&self, range: RangeId, from: ServerId) -> Option<Vec<OpenSplit>> {
        let unnamed = RangeVariant::OpenSplitsUnnamed;
        (!self.range_variants.contains(unnamed)).then(|| {
            let inbound = self.receiving.get(&(range, from));
            let mut named = inbound.map_or_else(Vec::new, |inbound| inbound.open.clone());
            open_splits::retain_open(&mut named, &self.stores, &self.marks);
            named
        })
    }

    /// The replica of `range` here is at the entry `installed`. Where a split made `range` and this
    /// node has that split open, an entry past it closes it. A write that fails here says nothing:
    /// the engine takes no other after it, and the next one that asks for its answer ends the node.
    // D-262
    async fn closes(&self, range: RangeId, installed: Index) {
        let _ = open_splits::close(&self.switching, &self.stores, range, installed).await;
    }

    /// The deletion of [`RangeVariant::RemovalNotDurable`]: a tombstone for each key that
    /// `spans` hold, all in one batch of `store`'s engine, which is not synced. `removed` is
    /// traced as soon as the batch can be read.
    // D-167
    async fn delete_unsynced(
        &self,
        store: &RaftStore<E>,
        spans: Vec<KeyRange<Bytes>>,
        removed: TraceEvent,
    ) -> io::Result<()> {
        let engine = store.engine();
        let now = engine.snapshot();
        let mut deletes = ananke_storage::WriteBatch::new();
        for span in spans {
            for (key, _) in engine.scan(&span.start[..]..&span.end[..], &now).await? {
                deletes.delete(key);
            }
        }
        engine.write(deletes, false).await?;
        self.env.trace(removed);
        Ok(())
    }

    /// Whether the replica may still go on `order`, asked where the deletion starts and once
    /// more when the mark is durable. What the collector asked of the leader's answer is asked
    /// again: an answer of a generation below the replica's own is behind what it applied, and
    /// one of the same generation proves nothing for a replica whose own descriptor still names
    /// this node. The answer of another range is asked the whole second proof, with the replicas that
    /// the node has now: one of the left range may still need this one ([`merge::second_proof`]). No
    /// leader may have been heard since. A configuration that was only appended is asked nothing
    /// ([`RangeVariant::GcBeforeRemovalCommitted`]).
    // D-166
    // D-229: one place for both times, and the variant.
    fn may_delete(&self, order: &Collection) -> bool {
        let descriptor = order.descriptor();
        let out = match order {
            Collection::Proven(proof) => {
                let proves = match &proof.heir {
                    Some(heir) => {
                        let held = self.holds();
                        self.knows_ends()
                            && merge::second_proof(self.id, descriptor, heir, &held, Rules::ALL)
                    }
                    None => {
                        proof.excluded_at >= descriptor.generation
                            && !(proof.excluded_at == descriptor.generation
                                && descriptor.voters.contains(&self.id))
                    }
                };
                self.id == proof.candidate.node
                    && proves
                    && self
                        .quiet
                        .as_ref()
                        .is_some_and(|q| lock(q).still_quiet(&proof.candidate))
            }
            Collection::Appended { .. } => true,
        };
        out && self.can_delete_span(descriptor)
    }

    fn can_delete_span(&self, local: &RangeDescriptor) -> bool {
        let inventory = lock(&self.descriptors);
        inventory.get(&local.range) == Some(local)
            && !inventory.values().any(|other| {
                other.range != local.range && other.start < local.end && local.start < other.end
            })
    }

    /// Every stream whose chunk is past its deadline: resent from where its receiver
    /// last stood, or given up. Every one of them is serviced here, none behind
    /// another's.
    async fn due(&mut self) {
        let now = self.env.clock().now();
        // D-110: every overlap refusal's wait that is over, first.
        self.waited(now).await;
        let due: Vec<(RangeId, ServerId)> = self
            .sending
            .iter()
            .filter(|(_, out)| out.deadline <= now)
            .map(|(key, _)| *key)
            .collect();
        let timeout = self.chunk_timeout();
        for (range, to) in due {
            // D-270: a stream that no office uses is neither resent nor counted. It waits.
            if self.waits(range, to) {
                self.unused(range, to, now).await;
                continue;
            }
            // A stream whose receiver's answer has reached the node and waits in this
            // task's queue is not unanswered, whatever this task's clock says: the
            // answer was late only in being read, because the task was busy. It is
            // neither resent nor counted, and falls due again a chunk timeout on, by
            // which time its answer has said where it stands. Before D-127 the bound
            // counted from the last answer *read*, and it gave up streams whose answer
            // was in hand (#120).
            // PROPOSED(D-127): an answer in the queue is an answer.
            if answered_in(&self.snaps, range, to) {
                if let Some(out) = self.sending.get_mut(&(range, to)) {
                    out.deadline = now + timeout;
                }
                continue;
            }
            let give_up = {
                let Some(out) = self.sending.get_mut(&(range, to)) else {
                    continue;
                };
                out.counted.resends += 1;
                out.counted.resends > CHUNK_RESENDS
            };
            if give_up {
                // PROPOSED(D-127): the resend bound's give-up is traced.
                self.env.trace(TraceEvent::RaftSnapshotGaveUp {
                    server: self.id.0,
                    range: range.get(),
                    to: to.0,
                });
                self.sending.remove(&(range, to));
                self.plan.sent(range, to);
                self.local
                    .push(crate::server::Local::Snapshot(SnapAnswer::Failed {
                        range,
                        to,
                        retake: false,
                    }));
                continue;
            }
            self.env.trace(TraceEvent::RaftSnapshotResumed {
                server: self.id.0,
                range: range.get(),
                to: to.0,
                offset: self.sending.get(&(range, to)).map_or(0, |out| {
                    out.sender.position_offset(self.config.snapshot_chunk)
                }),
            });
            self.send_chunk(range, to).await;
        }
    }

    /// Opens a stream of `range`'s snapshot at `index` to `to`.
    async fn open(&mut self, range: RangeId, to: ServerId, index: Index, term: Term) {
        // A range this node does not host has no version to stream and no core to
        // answer; the ask cannot have come from here.
        let Some(store) = lock(&self.stores).get(&range).cloned() else {
            return;
        };
        // A stream refused under the overlap rule waits out its minimum election
        // timeout whoever asks meanwhile — a core that changed role asks again at once
        // — and the wait's end lets the core ask again (`waited`).
        // D-110: the leader's wait.
        if self.overlapped.contains_key(&(range, to)) {
            return;
        }
        // A snapshot from before the range's last merge is as good as missing (`fresh`). This is
        // asked first, so no later office takes a stream over that an earlier one opened before the
        // merge. That stream ends where the core asks for the new snapshot.
        // D-272, D-208
        if self.before_its_merge(range, index, &store).await {
            return self.retake(range, to);
        }
        // D-270: the term of the office that asks, which can be over by now, and not the store's:
        // that one can be of another server's office. What an earlier office opened goes on in it.
        let one_office = self.variants.contains(NodeVariant::StreamOfOneOffice);
        let at = Identity {
            term: match self.office(range) {
                Some(office) if !one_office => office.term,
                _ => store.term(),
            },
            last_index: index,
            last_term: term,
            take: 0,
        };
        if !one_office && self.taken_over(range, to, at).await {
            return;
        }
        // What the record names, if it names a take of its own: the fast path through
        // `find_version`, which falls back to scanning the engine directory.
        let recorded = match store.snapshot_record().await {
            Ok(Some(record)) if record.taken => Some((record.last_index, record.take)),
            _ => None,
        };
        // The version to stream is a **complete version directory of the index the core
        // asked for**, and a stream pins it for its whole life (D-043). This is the
        // one-group server's own rule (`start_stream` and `snapshot::find_version`,
        // crates/ananke-raft/src/node.rs:2182 and snapshot.rs:165-191), keyed by range:
        // `snap-r<range>-<index>-<take>` names survive later takes, which is exactly
        // what the take counter is for, so a version of the asked index is still there
        // after the record has moved on. A range that has no complete version of it —
        // the store compacted without checkpointing (D-065, D-078), or a crash landed
        // between the record and the checkpoint — is not a stream to open but a take to
        // ask for, which `retake` does.
        //
        // **Complete is D-083's requirement and `find_version` is where it is now
        // enforced**, on every candidate it considers rather than on the record's
        // directory alone. The record is written *before* the checkpoint under it
        // (RAFT.md §1, D-036), so a record naming a version is not a promise the
        // version is there yet, and opening a half-written one is not a slow start but
        // a permanent one: `Sender::open` lists the directory once and keeps that list
        // for the stream's life, so a stream opened on a directory holding one table
        // streams that table, says `done`, and hands the receiver a staged directory
        // with no `CURRENT` that `open_span_source` refuses — for ever, because the
        // identity never changes and the sender is never re-opened. Eleven seeds in two
        // hundred and fifty lost an install to exactly that (D-083). `find_version`
        // calls `ananke_raft::snapshot::checkpoint_complete` on each candidate and
        // returns only one that passes, so the incomplete directory is skipped for a
        // complete take of the same index where there is one and answered with `retake`
        // where there is not — which is D-083's answer, reached by a lookup that can
        // also see past the record.
        // PROPOSED(D-083): a stream opens only a complete version.
        //
        // **It is emphatically not the store's snapshot record**, and PROPOSED D-086
        // tried both of the other readings first. Matching the record's index *exactly*
        // made a take landing between the core's ask and this read answer `retake`, and
        // the core then took, asked and lost the race again: `sim/install.rs`'s seed 7,
        // an install that never completed at any run length. Taking the record's
        // identity *instead* fixed that and broke something worse — the identity then
        // moved with every take, so each re-open of one logical install carried a new
        // one, `is_streaming` never suppressed the duplicate, and each fresh stream
        // restarted the receiver's assembly under it (RAFT.md:203-207). Three leaders
        // of one range were opening streams at three identities at once. The index the
        // core asked for is the only one of the three that is **stable**, which is why
        // it is the one the version is looked up by.
        // PROPOSED(D-086): a stream opens on a complete version of the index asked for.
        let dir = match crate::snapshot::find_version(
            &self.env,
            &self.engine_dir,
            range,
            index,
            recorded,
        )
        .await
        {
            Ok(Some(dir)) => dir,
            _ => return self.retake(range, to),
        };
        // D-226: a stream is known by its take as well, which its directory's name says. The
        // variant's streams do not say it, which is the node as it was, on both ends.
        let take = if self.variants.contains(NodeVariant::StreamOfNoTake) {
            0
        } else {
            take_of(&dir)
        };
        let at = Identity {
            take: take_mark(take),
            ..at
        };
        if self.plan.is_streaming(range, to, at) {
            return;
        }
        let started = self.plan.stream(range, to, at);
        if matches!(started, Started::Waiting) {
            // Only `CapStreamsSent` answers this: Q14 puts no cap on streams sent.
            return self.give_up(range, to);
        }
        let sender = match Sender::open(&self.env, &dir, to, index, term, at.term).await {
            // D-262: and it says which splits behind the snapshot may not be on a majority yet, as
            // this node has them now.
            Ok(sender) => sender.of_take(take).naming(open_splits::encode(
                &self.switching.open.up_to(range, index),
            )),
            Err(_) => {
                self.plan.sent(range, to);
                return self.retake(range, to);
            }
        };
        let streams = u64::try_from(self.plan.meters().sending).expect("small");
        self.env.trace(TraceEvent::RaftSnapshotStreams {
            server: self.id.0,
            range: range.get(),
            to: to.0,
            streams,
        });
        self.sending.insert(
            (range, to),
            Outbound {
                sender,
                deadline: self.env.clock().now(),
                counted: Counted::default(),
                furthest: (0, 0),
                chunk: None,
                used: self.env.clock().now(),
            },
        );
        self.send_chunk(range, to).await;
    }

    /// The last office of this node in `range`, or `None` where it has not led it.
    // D-270: a stream outlives the office that opened it.
    fn office(&self, range: RangeId) -> Option<Office> {
        let Some(offices) = &self.offices else {
            let store = lock(&self.stores).get(&range).cloned()?;
            let term = store.term();
            return Some(Office { term, lasts: true });
        };
        offices.of(range)
    }

    /// Whether the stream to `to` waits: the office that used it is over, and no later one has
    /// asked for it yet. What its follower answers has it go on in the term of that office, as a
    /// chunk that was late on its way would. What it does not answer waits for the next office.
    // D-270: a stream outlives the office that opened it.
    fn waits(&self, range: RangeId, to: ServerId) -> bool {
        let of = self.sending.get(&(range, to)).map(|out| out.sender.term);
        !self.variants.contains(NodeVariant::StreamOfOneOffice)
            && of.is_some_and(|term| self.office(range) != Some(Office { term, lasts: true }))
    }

    /// Has the stream that is there go on for the office whose core asks for the snapshot `at`: in
    /// its term, with the chunk that is outstanding, and at once, since no file is read. So each
    /// office has one chunk sent at least, and one whose ask came too late has it too. The
    /// follower's answer says where it stands. A follower that is gone is given up after as many
    /// resends as ever, and one that keeps asking for the first byte after as many restarts, in
    /// however many offices. A stream of another snapshot ends here.
    ///
    /// Whether there is nothing to open.
    // D-270: a stream outlives the office that opened it.
    async fn taken_over(&mut self, range: RangeId, to: ServerId, at: Identity) -> bool {
        let Some(out) = self.sending.get_mut(&(range, to)) else {
            return false;
        };
        if (out.sender.last_index, out.sender.last_term) != (at.last_index, at.last_term) {
            self.sending.remove(&(range, to));
            self.plan.sent(range, to);
            return false;
        }
        if out.sender.term == at.term {
            return true;
        }
        out.sender.term = at.term;
        out.counted.resends = 0;
        out.furthest = (0, 0);
        let take = out.sender.take;
        let offset = out.sender.position_offset(self.config.snapshot_chunk);
        self.plan.stream(range, to, Identity { take, ..at });
        self.env.trace(TraceEvent::RaftSnapshotResumed {
            server: self.id.0,
            range: range.get(),
            to: to.0,
            offset,
        });
        self.send(range, to).await;
        true
    }

    /// The stream to `to` fell due and waits. It ends once no chunk of it was sent for
    /// [`UNUSED_FOR`] longest election timeouts, and what its checkpoint has on the disk goes with
    /// it, unless something else keeps that. No core hears of it: the one that asked for the stream
    /// is out of office, and a later one has not asked.
    // D-270: a stream outlives the office that opened it.
    async fn unused(&mut self, range: RangeId, to: ServerId, now: ananke_env::Instant) {
        let lasts = self.unused_for();
        let Some(out) = self.sending.get_mut(&(range, to)) else {
            return;
        };
        let until = out.used + lasts;
        if now < until {
            out.deadline = until;
            return;
        }
        let version = (out.sender.last_index, take_of(out.sender.dir()) + 1);
        self.sending.remove(&(range, to));
        self.plan.sent(range, to);
        self.sweep(range, version).await;
    }

    /// For how long a stream waits for an office that uses it.
    // D-270: a stream outlives the office that opened it.
    fn unused_for(&self) -> Duration {
        let timeout = self.config.tick_nanos * self.config.election_ticks.1;
        Duration::from_nanos(timeout * UNUSED_FOR)
    }

    /// Reads the chunk outstanding on this stream, and sends it.
    async fn send_chunk(&mut self, range: RangeId, to: ServerId) {
        let Some(out) = self.sending.get(&(range, to)) else {
            return;
        };
        let chunk = match out
            .sender
            .chunk(&self.env, self.config.snapshot_chunk)
            .await
        {
            Ok(chunk) => chunk,
            Err(_) => {
                self.sending.remove(&(range, to));
                self.plan.sent(range, to);
                return self.retake(range, to);
            }
        };
        if let Some(out) = self.sending.get_mut(&(range, to)) {
            out.chunk = Some(chunk);
        }
        self.send(range, to).await;
    }

    /// Sends the chunk outstanding on this stream, in a frame of its own (Q41), and
    /// arms its deadline.
    // D-270: a stream outlives the office that opened it.
    async fn send(&mut self, range: RangeId, to: ServerId) {
        let now = self.env.clock().now();
        let Some(out) = self.sending.get_mut(&(range, to)) else {
            return;
        };
        out.used = now;
        let Some(mut chunk) = out.chunk.clone() else {
            return;
        };
        if let Message::InstallSnapshot {
            term,
            last_index,
            open,
            done,
            ..
        } = &mut chunk
        {
            *term = out.sender.term;
            // The last chunk says what is open now, as far as this node knows, which can be less than
            // when the stream began. A follower that stands still at a merge waits for that word
            // (`split_first`).
            // D-276
            if *done {
                let mut still = self.switching.open.up_to(range, *last_index);
                open_splits::retain_open(&mut still, &self.stores, &self.marks);
                *open = open_splits::encode(&still);
            }
        }
        let encoded = Frame {
            from: self.id,
            message: chunk,
        }
        .encode();
        let frame = match self.plan.route(range, to, &encoded, self.sock.largest()) {
            Ok(Route::OwnFrame(frame)) => frame,
            Ok(Route::Outbox) => {
                // The variant: the chunk goes through the per-peer outbox. The node has
                // no outbox handle here, so what the variant costs is measured where it
                // is decided — in the planner's `frames` count, which no longer moves
                // with `chunks` — and the chunk is shipped unframed-with-others so the
                // stream still runs and the check reads a count, not a hang.
                let mut builder = crate::frame::Builder::new(self.sock.largest());
                builder.push(range, &encoded);
                builder.finish()
            }
            Err(_) => {
                // A chunk that does not fit a frame at all: nothing splits a message
                // across frames, so the stream cannot run and the checkpoint is not the
                // problem.
                self.sending.remove(&(range, to));
                self.plan.sent(range, to);
                return self.give_up(range, to);
            }
        };
        if !self.ship(to, frame).await {
            self.plan.count_unrouted();
        }
        let timeout = self.chunk_timeout();
        if let Some(out) = self.sending.get_mut(&(range, to)) {
            out.deadline = self.env.clock().now() + timeout;
        }
    }

    /// One arriving chunk.
    async fn chunk(&mut self, range: RangeId, asker: Asker, message: Message) {
        let from = asker.id;
        let Message::InstallSnapshot {
            term,
            last_index,
            last_term,
            take,
            open,
            file,
            offset,
            total,
            done,
            data,
        } = message
        else {
            return;
        };
        // D-226: every answer names the stream of its chunk, the take included.
        let echoed = (last_index, last_term, take);
        let store = lock(&self.stores).get(&range).cloned();
        // A placeholder's stream (SHARD.md §5, Q22): the node holds no replica of the
        // range, and its placeholder asked for the snapshot with a refused server's
        // answer. It is assembled as any stream is, and answered with the stream's own
        // term and store incarnation 0, since there is no store; a range that is
        // neither is not this node's to answer for. A range whose descriptor is in place
        // and whose store is not yet is being created here — a split's apply traced its
        // creation and is opening its store — and is no placeholder's any more: the
        // chunk goes unanswered, and the sender's resend lands on the replica.
        // D-109
        let creating = store.is_none() && lock(&self.descriptors).contains_key(&range);
        let placeholder = store.is_none() && !creating && lock(&self.placeholders).contains(&range);
        if store.is_none() && !placeholder {
            return;
        }
        // The host makes no placeholder of a range that has ended for good. Should there be one, a
        // stream to it could never be installed.
        // D-260: one way to take a replica off a node.
        if placeholder && self.marks.ended(range) {
            return;
        }
        self.host_as(range, placeholder);
        // The term and the store incarnation every answer carries: the store's, read
        // where each answer is made, as they always were, and a placeholder's, which are
        // the stream's own term and 0.
        let held_term = || store.as_ref().map_or(term, |store| store.term());
        let incarnation = || store.as_ref().map_or(0, |store| store.incarnation());
        if term < held_term() {
            // A stale leader's stream: let it time out.
            return;
        }
        let dropped = RangeVariant::UnroutedAnswerDropped;
        if self.range_variants.contains(dropped) && self.route(from).is_none() {
            // The variant: the node before D-230, which could not answer such a stream. It took
            // no slot for one, because only the receiver frees a slot, and two such streams
            // would have kept every other one out of a receive cap of two (D-180). Now every
            // answer has a way, so every stream runs and ends as any does.
            self.plan.count_unrouted();
            return;
        }
        if store
            .as_ref()
            .is_some_and(|store| store.applied() >= last_index)
        {
            // Everything the snapshot carries is already here: say so.
            let answer = snapshot::installed(held_term(), echoed);
            return self.answer(range, asker, answer, incarnation()).await;
        }
        if let Some(inbound) = self.receiving.get_mut(&(range, from))
            && inbound.split_first
            && let Some((install, _)) = &inbound.pending
        {
            // The stream waits for a split of this replica's own log. Its sender asks, and so the
            // `raft` task is asked again: what it finds is this chunk's answer.
            // D-262
            //
            // One that stands still goes by what the sender has open now, and the last chunk alone
            // says that. So a sender that comes with another chunk of the same snapshot is told that
            // all is here but the last: it has begun its stream anew, or an answer that was late has
            // taken it back. One that comes with a later snapshot has ended this stream. Its last
            // chunk will never come, so what it sends now takes the place of what waits. Later is
            // what was sent later: by the sender's term, and in one term by the index and the take.
            // A sender that has lost its store counts both from the beginning.
            // D-276
            let at = install.at;
            let of_it = at.echoed() == echoed;
            if inbound.stands_still && of_it && !done {
                let (want, at_offset) = wanted(inbound);
                let answer = snapshot::ack(held_term(), echoed, want, at_offset);
                return self.answer(range, asker, answer, incarnation()).await;
            }
            if inbound.stands_still
                && !of_it
                && (term, last_index, take) > (at.term, at.last_index, at.take)
            {
                self.receiving.remove(&(range, from));
                self.plan.not_begun(range, from);
            } else {
                if inbound.stands_still
                    && of_it
                    && let Ok(open) = open_splits::decode(open)
                {
                    inbound.open = open;
                }
                inbound.split_first = false;
                return self.ready(range, from);
            }
        }
        if self
            .receiving
            .get(&(range, from))
            .is_some_and(|inbound| inbound.pending.is_some())
        {
            // Mid-decision: the install this stream completed is being decided, and
            // whatever it decides is answered once it is made. Until then the chunk
            // is answered as what it is — held, nothing changed, ask again — and
            // never left to silence, which the sender cannot tell from a lost chunk
            // and counts against `CHUNK_RESENDS` (#120).
            // PROPOSED(D-127): a stream whose install is pending is answered `Waiting`.
            return self
                .held(range, asker, held_term(), echoed, incarnation())
                .await;
        }
        let at = Identity {
            term,
            last_index,
            last_term,
            // D-226: a stream is known by its take as well.
            take,
        };
        let bytes = data.len();
        let begins = self.plan.begins(range, from);
        let landing = {
            // D-238: a slot whose stream stands still goes to one that asks.
            let when = Moment {
                now: self.env.clock().now(),
                patience: self.slot_patience(),
                waits: &|range, from| chunk_waits(&self.snaps, range, from),
            };
            self.plan.on_chunk(range, from, at, bytes, done, &when)
        };
        if let Some((passed, had)) = self.plan.passed_on() {
            self.env.trace(TraceEvent::RaftSnapshotSlotPassed {
                server: self.id.0,
                range: passed.get(),
                from: had.0,
                by_range: range.get(),
                by: from.0,
            });
            // D-262: a stream that waited for a split of its range begins again, as any that
            // gave its slot up does.
            if (self.receiving.get(&(passed, had))).is_some_and(|inbound| inbound.split_first) {
                self.receiving.remove(&(passed, had));
            }
        }
        // D-226: an assembly begins with the first byte of a file and in an empty directory.
        // What may lie there is of a stream that this task no longer holds: one from before the
        // node's restart, which the task forgets and the disk does not, one whose assembly was
        // displaced or abandoned, or one whose files could not be cleared. It can be another
        // take's, and a file of it would stand in this stream's store. It goes here, in front of
        // the first write, so a crash on the way leaves files that the next open finds. Where
        // nothing can lie, no file operation is made. A chunk from the middle of a stream begins
        // no assembly: what came before it is gone, and the sender starts over at once.
        let as_before = self.variants.contains(NodeVariant::StreamOfNoTake);
        let into = if begins && !as_before {
            landing.stages_into()
        } else {
            None
        };
        if let Some(dir) = into {
            // D-262: the chunk that an assembly begins with names the open splits.
            let open = open_splits::decode(open);
            let refused = if offset != 0 {
                Some(StartOver::Identity)
            } else if open.is_err()
                || (self.stagings.may_hold(dir) && self.empty(dir).await.is_err())
            {
                Some(StartOver::Unusable)
            } else {
                None
            };
            if let Some(reason) = refused {
                self.plan.not_begun(range, from);
                return self
                    .start_over(range, asker, reason, held_term(), echoed)
                    .await;
            }
            let began = Inbound {
                open: open.unwrap_or_default(),
                ..Inbound::default()
            };
            self.receiving.insert((range, from), began);
        }
        match landing {
            Landing::Waiting { .. } => {
                // The node is assembling as many streams as its cap allows and this is
                // not one of them: nothing was written and no other assembly was
                // disturbed. The sender waits, and takes a slot the next time it asks
                // while one is free (D-075).
                //
                // It is told to *wait* and not to start over, because the two are
                // different things to a sender and only one of them is what
                // RAFT.md:210-212's restart bound counts. A node's cap is routinely
                // below its range count — §12's re-seed shape sets it there on
                // purpose — so cap-waits are ordinary here in a way they never are on
                // the one-group server, which has no cap at all.
                // PROPOSED(D-090): a cap-wait is answered as a wait, not as a
                // start-over.
                self.refuse(
                    range,
                    asker,
                    cap_status(self.variants),
                    StartOver::Cap,
                    held_term(),
                    echoed,
                )
                .await;
            }
            Landing::NotHosted => {
                // `range` is a peer's word, not this node's: a leader that has not
                // learned the range moved (Q33), or a garbled range id, names a range
                // the task does not host. It is refused before admission, so it takes
                // no slot under the cap and disturbs no assembly, and it is refused
                // rather than fatal — failing on it would let any peer abort the node.
                // The sender starts over and finds the range where it now lives
                // (D-075). The reason is its own, so a run refusing unhosted ranges
                // does not read in the trace as one starved of slots.
                self.start_over(range, asker, StartOver::NotHosted, held_term(), echoed)
                    .await;
            }
            Landing::Installed { .. } => {
                // This stream's last chunk again, at the identity this assembly has
                // already completed: its answer was lost, so the node answers the
                // resend what it answered the first — installed — and installs
                // nothing a second time (D-075).
                let answer = snapshot::installed(held_term(), echoed);
                self.answer(range, asker, answer, incarnation()).await;
            }
            Landing::Restarted { dir, .. } => {
                // What stays after an error goes where the assembly begins anew (D-226).
                let _ = self.empty(&dir).await;
                self.receiving.insert((range, from), Inbound::default());
                self.start_over(range, asker, StartOver::Identity, held_term(), echoed)
                    .await;
            }
            Landing::Staged { dir, .. } => {
                if self.stage(&dir, &file, offset, &data).await.is_err() {
                    return self
                        .start_over(range, asker, StartOver::Unusable, held_term(), echoed)
                        .await;
                }
                let inbound = self.receiving.entry((range, from)).or_default();
                advance(inbound, &file, offset, total, data.len());
                let (want, at_offset) = wanted(inbound);
                let held = holding(inbound);
                self.plan.holds(range, from, held, self.env.clock().now());
                let answer = snapshot::ack(held_term(), echoed, want, at_offset);
                self.answer(range, asker, answer, incarnation()).await;
            }
            Landing::Complete(install) => {
                if self
                    .stage(&install.source, &file, offset, &data)
                    .await
                    .is_err()
                {
                    // The planner took the stream for complete as its last chunk came. It is
                    // not: nothing is installed, and the sender comes with its first byte.
                    // D-238: a last chunk that could not be written completes nothing (#393).
                    self.plan.not_begun(range, from);
                    return self
                        .start_over(range, asker, StartOver::Unusable, held_term(), echoed)
                        .await;
                }
                if placeholder {
                    // No core to hold and no replica's state to repair: the install is
                    // made here (SHARD.md §5, Q22).
                    // D-109
                    let began = self.env.clock().now();
                    self.install_placeholder(range, asker, *install).await;
                    return self.installed_since(began);
                }
                let inbound = self.receiving.entry((range, from)).or_default();
                advance(inbound, &file, offset, total, data.len());
                inbound.pending = Some((install, asker.sender));
                self.ready(range, from);
            }
        }
    }

    /// Tells the `raft` task of the complete stream of `range` from `from`. That task holds the
    /// range and builds the repair from its core, and the switch waits for it: nothing here may
    /// write to this range's store until that hold is taken (D-066). Or it finds that the replica
    /// has a split to apply first, and takes no hold ([`SnapJob::SplitFirst`]).
    fn ready(&mut self, range: RangeId, from: ServerId) {
        let Some(inbound) = self.receiving.get(&(range, from)) else {
            return;
        };
        let Some((install, _)) = &inbound.pending else {
            return;
        };
        // D-262
        self.plan.split_first(range, from, false);
        let open = inbound.open.iter().map(|split| (split.index, split.term));
        self.local
            .push(crate::server::Local::Snapshot(SnapAnswer::Ready {
                range,
                from,
                at: install.at,
                open: open.collect(),
            }));
    }

    /// One arriving answer to a stream this node is sending.
    async fn response(&mut self, range: RangeId, from: ServerId, message: Message) {
        let Message::InstallSnapshotResponse {
            term,
            last_index,
            last_term,
            take,
            file,
            offset,
            status,
            incarnation,
            ..
        } = message
        else {
            return;
        };
        let variants = self.variants;
        let waits = self.waits(range, from);
        let Some(out) = self.sending.get_mut(&(range, from)) else {
            return;
        };
        if out.sender.last_index != last_index || out.sender.last_term != last_term {
            // An answer to a stream this node is no longer sending: stale.
            return;
        }
        // D-226: a stream is known by its take as well. What an answer to a stream of
        // another take says of its place or its files is nothing about this stream's. That
        // the snapshot is installed is true whichever take it came from.
        if out.sender.take != take && status != SnapshotStatus::Installed {
            return;
        }
        // D-270: an answer from before this office says where the follower stands, and so moves the
        // stream. It is no evidence that the follower answers this office, and so counts nothing
        // for its check quorum. The last answer of all would count there, so it is left: this
        // office's own chunk is answered the same.
        let one_office = variants.contains(NodeVariant::StreamOfOneOffice);
        let earlier = !one_office && (waits || term < out.sender.term);
        if earlier && status == SnapshotStatus::Installed {
            return;
        }
        // The step, and then the record of it: one statement each, so the counters the
        // two bounds are made of are `booked`'s arithmetic and not an arm's.
        // PROPOSED(D-090): the bounds' arithmetic is a value a check can drive.
        let step = step_for(status, out.counted.restarts, variants);
        out.counted = booked(step, out.counted);
        match step {
            Step::Resume => {
                let before = out.sender.acknowledged();
                out.sender.on_more(&file, offset);
                let now = out.sender.acknowledged();
                if earlier {
                    // The chunk that it asks for may be the one that is outstanding.
                    if now != before {
                        self.send_chunk(range, from).await;
                    }
                    return;
                }
                let progressed = now > out.furthest;
                out.furthest = out.furthest.max(now);
                if progressed {
                    // D-049: a refused follower counts for check quorum only while its
                    // re-seed stream progresses, and this is what progress means. It
                    // is progress of *this range's* stream, and it answers this range's
                    // core alone (issue #103, `acked_for`).
                    let hosted: Vec<RangeId> = lock(&self.stores).keys().copied().collect();
                    for one in acked_for(range, &hosted, self.variants) {
                        self.local
                            .push(crate::server::Local::Snapshot(SnapAnswer::Acked {
                                range: one,
                                to: from,
                            }));
                    }
                }
                self.send_chunk(range, from).await;
            }
            Step::Done => {
                self.sending.remove(&(range, from));
                self.plan.sent(range, from);
                self.local
                    .push(crate::server::Local::Snapshot(SnapAnswer::Installed {
                        range,
                        to: from,
                        index: last_index,
                        incarnation,
                    }));
            }
            Step::Restart => {
                // RAFT.md:210-212: restarted from its first byte. The count that
                // `booked` took above is what makes the give-up below reachable at all
                // — without it the reset of the resend counter beside it puts a stream
                // that keeps being told to start over into a loop with no bound on
                // either counter, which is the hole D-083 found and this closes.
                // PROPOSED(D-090): the node honours RAFT.md's restart bound.
                out.sender.restart();
                self.send_chunk(range, from).await;
            }
            Step::Unusable => {
                // The third such ask: the leader counts the checkpoint unusable and
                // asks for a fresh take (RAFT.md:210-212), which is what the one-group
                // task does with `StreamFailed { retake: true }`.
                // PROPOSED(D-090): the node honours RAFT.md's restart bound.
                self.sending.remove(&(range, from));
                self.plan.sent(range, from);
                self.retake(range, from);
            }
            Step::Overlapped => {
                // SHARD.md §5's overlap rule (Q27): the receiver's node holds another
                // initialised replica this snapshot's span overlaps, and installed
                // nothing. The stream ends here, counted against neither bound, and its
                // version is kept for the wait: after a minimum election timeout the
                // core is let ask again, and `waited` says whether from a fresh take.
                // The core's own ask stays outstanding meanwhile, so it asks nothing
                // else of this follower until then.
                // D-110: the leader's half of the overlap rule.
                let version = out.sender.dir().to_path_buf();
                self.sending.remove(&(range, from));
                self.plan.sent(range, from);
                self.env.trace(TraceEvent::RaftSnapshotOverlapped {
                    server: self.id.0,
                    range: range.get(),
                    to: from.0,
                    last_index,
                });
                let due = self.env.clock().now() + self.election_min();
                self.overlapped
                    .insert((range, from), Overlapped { due, version });
            }
            Step::Wait => {
                // A slot, not a start-over: nothing was staged, so this stream stands
                // exactly where it stood and there is nothing to cover again. The
                // chunk outstanding is left to fall due on the ordinary resend timer,
                // which paces the next ask — and the ask is what takes the slot, since
                // a freed slot is granted to a stream that is asking for it
                // (RAFT.md:218-220). `booked` above reset the resend counter, because
                // this chunk was answered: a receiver saying "wait" is alive and
                // queueing this stream, and it is a receiver gone *silent* that
                // `CHUNK_RESENDS` is for. Only the timer is re-armed here.
                // PROPOSED(D-090): a cap-wait is counted against no give-up bound.
                let deadline = self.env.clock().now() + self.chunk_timeout();
                if let Some(out) = self.sending.get_mut(&(range, from)) {
                    out.deadline = deadline;
                }
            }
        }
    }

    /// The `raft` task's repair for a stream that completed: D-066's live install, in
    /// one manifest switch, with the node's other ranges left running.
    async fn finish(&mut self, range: RangeId, from: ServerId, repair: Repair, held: Decision) {
        let cores = Cores::default();
        self.install_onto(range, from, repair, held, cores).await;
    }

    /// An install can leave a range behind that no answer has named yet. So a rebuilt node does not know in how many
    /// ranges it is not settled, until it counts again after it.
    // D-320
    fn leaves_the_count(&self) {
        if self.on_a_reseed {
            self.sock.unsettled(None);
        }
    }

    /// The install onto a replica that is here, with the cores that it has so far of the replicas
    /// that it ends (`install/ended.rs`).
    async fn install_onto(
        &mut self,
        range: RangeId,
        from: ServerId,
        repair: Repair,
        held: Decision,
        cores: Cores,
    ) {
        // Until this returns, the task answers nothing, and the `net` task answers for it.
        // PROPOSED(D-127): the node answers a chunk while its `snapshot` task is installing.
        let _making = self.installing.mark();
        self.leaves_the_count();
        let Some((install, sender)) = self
            .receiving
            .get_mut(&(range, from))
            .and_then(|inbound| inbound.pending.take())
        else {
            return self.abandon(range, from, held).await;
        };
        let asker = Asker { id: from, sender };
        let Some(store) = lock(&self.stores).get(&range).cloned() else {
            return self.abandon(range, from, held).await;
        };
        // The store may have caught up while the repair was being built: the one-group
        // server cannot have this window, because it quiesces its `apply` task before
        // it decides (node.rs, `install_decision`), and the node's hold stops the
        // *core* rather than the `apply` task, so a job queued before the hold can
        // still land. Its rule applies here unchanged — "the store already holds
        // everything the snapshot carries: answer installed without switching" — and
        // applied at the switch rather than only at the chunk, which is where the
        // window actually is. Switching anyway would take the store backwards.
        // PROPOSED(D-083): the switch re-checks what the chunk path checks.
        if store.applied() >= install.at.last_index {
            return self
                .caught_up(range, asker, &install, repair.term, &store, held)
                .await;
        }
        // D-047: the install is decided when the `raft` task hands the repair over
        // and takes the range's hold, and it is traced once the manifest switch that
        // carries it is durable. The decision was this task's own until
        // D-098, taken when it got to the repair: on a node behind on every range —
        // five streams landing at once, the meta range's among them for the first
        // time — the fifth's hold began a queue of installs earlier, and the timer
        // check's exemption (D-091), which opens at this decision, opened after the
        // replica's bound had passed and flagged a core that had no timer to fire
        // (seed 368 of the raft sweep's arms on the correct node).
        let installing = held;
        // The configuration in force at the snapshot's last index, out of the streamed
        // bytes: no message carries it, and the receiver's own view of the membership
        // is a replica's that is behind by definition (D-029). And the snapshot's
        // descriptor beside it, read in the record's own walk
        // so the walk's reads, and the run's schedule, are what they were before the
        // overlap rule read it (`staged_record_and_next`).
        // D-110
        let (config, streamed) = match snapshot::staged_record_and_next(
            &self.env,
            &install.source,
            store.prefix(),
            &store.prefix().descriptor_key(),
        )
        .await
        {
            Ok((Some(record), descriptor)) => (
                record.config,
                descriptor.and_then(|bytes| RangeDescriptor::decode(bytes).ok()),
            ),
            // A stream whose bytes carry no snapshot record for this range is a stream
            // of a store that never took one; there is nothing to install from it.
            Ok((None, _)) | Err(_) => {
                return self
                    .restart(range, asker, &install, &store, installing)
                    .await;
            }
        };
        // The overlap rule (SHARD.md §5, Q27) on an install onto a replica the node
        // holds: P's pre-split snapshot, whose span is P's whole span, on a node where R
        // is initialised. Refused with `Overlaps`, the range's hold released, and the
        // sender streams again after a minimum election timeout, from a fresh take,
        // since only a newer snapshot can stop overlapping. **A snapshot whose
        // descriptor cannot be found is refused** as a start-over, as the placeholder's
        // path refuses one (`admission`): it was installed "as before" until #180's
        // review, so a walk that missed the descriptor switched the rule off unseen.
        // D-110: the same rule for an install onto an initialised replica,
        // failing closed.
        //
        // A replica in the way whose range was merged away does not keep the install out: it ends
        // with the switch (SHARD.md §6).
        // D-272
        let (admitted, ended) = self.asked(range, streamed.as_ref(), false);
        if admitted == Admission::NoSpan {
            return self
                .restart(range, asker, &install, &store, installing)
                .await;
        }
        if admitted == Admission::Overlaps {
            return self
                .overlaps(range, asker, &install, repair.term, installing)
                .await;
        }
        // Admitted, so the descriptor names a span (`admission`): the snapshot's, which a
        // replica with no descriptor is made of, and what its switch replaces.
        // D-128
        let Some(streamed) = streamed else {
            return self
                .restart(range, asker, &install, &store, installing)
                .await;
        };
        // The core of each replica that this ends is held before any hold is asked for.
        // D-272
        if let Some(right) = cores.lacks(&ended) {
            if cores.has_none(right) {
                return self
                    .overlaps(range, asker, &install, repair.term, installing)
                    .await;
            }
            let repair = Some((repair, installing));
            let ending = Ending { repair, cores };
            return self.wait_for_core(range, asker, install, ending, right);
        }
        let span = streamed.start.clone()..streamed.end.clone();
        let source = match store.engine().open_span_source(&install.source).await {
            Ok(source) => source,
            // The staged directory is short — a crash inside the stream, a table left
            // half-written — and the engine's own checks are what say so. The stream
            // starts again from its first byte, which is what `Fault::CrashInstalling`
            // aims at.
            Err(_) => {
                return self
                    .restart(range, asker, &install, &store, installing)
                    .await;
            }
        };
        #[cfg(test)]
        {
            let landing = lock(&self.at_the_switch).take();
            if let Some(landing) = landing {
                landing.await;
            }
        }
        // Everything an apply job queued before the hold can move is read from here on,
        // and nothing awaits between these reads and the engine's numbering of the switch
        // (`Engine::install_spans` numbers it at the call). Two awaits lie between the
        // re-check above and here, and on seed 5620 of S11's sweep a split's apply landed
        // inside the second, `open_span_source`: at the re-check the store stood at 111 of
        // the snapshot's 113 and the table held `[k03, k10)`, and here at 113 and
        // `[k03, k05)` with the right half made. So the store is asked again, which keeps a
        // snapshot at or below an entry applied meanwhile from taking the replica
        // backwards, and the span is what the host holds now. `InstallReplacesCopiedSpan`
        // asks neither (D-132).
        //
        // And from here to the host's `Switched` the range is held against every job of it
        // that the `apply` task runs, an entry, a take or a record. Each waits for this, as this
        // waits for one that is in flight. The engine numbers the switch at the call and makes
        // it tens of milliseconds later, and what a job wrote between lay over the switch
        // (#225). A split narrowed the table after it was read, so the switch removed the right
        // half's keys (seed 13283 of the sharded sweep), and a delete took a key that the
        // snapshot had again (seed 2047 of the node sweep under `SharedSnapshotDir`).
        // `SplitAppliesInsideTheSwitch` holds nothing. Under `JobsRunInsideTheSwitch` this side
        // is as here, and of the jobs a split, a change of voters and a registration alone wait
        // for it.
        // PROPOSED(D-133)
        // D-220
        let inside = if self
            .variants
            .contains(NodeVariant::SplitAppliesInsideTheSwitch)
        {
            Inside::of_none(range)
        } else if self.variants.contains(NodeVariant::JobsRunInsideTheSwitch) {
            self.switching.enter(&self.env, range).await
        } else {
            self.switching
                .enter_and_say(&self.env, self.id, range, true)
                .await
        };
        // Nobody makes a replica meanwhile in the part of the snapshot's span that the range had not.
        // Another install cannot: they come one after the other in this task. A split can only cut
        // it off a range that the table has over it, and then that range kept this install out, or
        // ends with it and is held here.
        // D-272
        let holds = self.hold_ended(&streamed, &ended).await;
        let copied = self
            .variants
            .contains(NodeVariant::InstallReplacesCopiedSpan);
        // The store at the numbering, which the restatement after the switch reads again:
        // an index past the snapshot there was applied after the numbering only if the
        // store stood below the snapshot here (PROPOSED D-126).
        let at_the_numbering = store.applied();
        if !copied && at_the_numbering >= install.at.last_index {
            drop(inside);
            drop(source);
            return self
                .caught_up(range, asker, &install, repair.term, &store, installing)
                .await;
        }
        // The first question was asked before the hold, and two awaits lie between. So it is asked
        // again, now that nobody else changes the range: the node still has the replica that this
        // install replaces, and still nothing beside it that the snapshot's span meets. Today
        // neither can have changed. A collection is this task's own job, a merge that would take
        // the range in waits for the core that this install holds, and what a split of the range
        // changed is in a snapshot above it. An install made on an old answer would bring a range
        // back beside the one that took it in, so the answer is not left to those three. Nothing
        // awaits between here and the engine's numbering, but where replicas end: their marks are
        // written then, with the core and the hold of each in hand. The variant asks neither.
        // D-260: a finished install asks again under its hold.
        let still_here = lock(&self.stores)
            .get(&range)
            .is_some_and(|here| Arc::ptr_eq(here, &store));
        let (admitted, now) = self.asked(range, Some(&streamed), false);
        let as_asked = admitted == Admission::Install && now == ended;
        if !copied && !(still_here && as_asked) {
            drop(inside);
            drop(source);
            return self
                .overlaps(range, asker, &install, repair.term, installing)
                .await;
        }
        let Some(ended) = self.mark_ended(ended).await else {
            drop(inside);
            return self
                .overlaps(range, asker, &install, repair.term, installing)
                .await;
        };
        let in_force = lock(&self.descriptors).get(&range).cloned();
        let initialised = in_force.is_some();
        let spans = switched_spans(
            store.prefix(),
            &install.spans,
            in_force.as_ref(),
            &streamed,
            self.variants,
        );
        let spans = if copied {
            spans
        } else {
            over_the_ended(spans, &streamed, &ended)
        };
        let mut batch = snapshot::repair_writes(
            store.prefix(),
            &repair,
            install.at.last_index,
            install.at.last_term,
            &config,
            // No log key is streamed, so there is none for the tail not to replace:
            // the switch removes the receiver's whole log with the rest of the span and
            // the repair's tail is all that goes back (D-083).
            &BTreeSet::new(),
        );
        // What the stream named is this node's record from here on, and the sender's own, which the
        // files can hold, goes.
        // D-262
        let named = self.named(range, from);
        if let Some(named) = &named {
            open_splits::record_into(store.prefix(), named, &mut batch);
        }
        // The part that the range gives away here shows later that what comes there was made after the loss. The sender's
        // own record tells of another loss, so it goes in any case.
        // D-326
        let gone = self.config.votes_again().then(|| {
            let speaks = self.on_a_reseed && speaks(&store, self.range_variants);
            let old = in_force.as_ref().filter(|_| speaks);
            let made_after = &self.switching.made_after;
            made_after.after(range, old, &streamed, |gone| self.is_needed(gone))
        });
        if let Some(gone) = &gone {
            made_after::record_into(store.prefix(), repair.incarnation, gone, &mut batch);
        }
        // Phase 2's `SnapshotWithoutCurrentLast` on the node's install path, by its own
        // bit (Q37). RAFT.md:694 has it break "the staged `CURRENT` written last, after
        // the repair"; on the node the commit point of an install is this manifest
        // switch, and the rule becomes that the switch is made only with the range's
        // repair carried in it (SHARD.md §12, question 2; D-066). That is exactly what
        // [`NodeVariant::InstallWithoutRepair`] does, and D-075 named it "the node's
        // translation" of the Phase 2 variant — but nothing read the Phase 2 bit, so a
        // node whose cores carried it installed correctly. This is the same shape D-082
        // found `SendBeforePersist` in: a bit set, carried, and read by nothing.
        //
        // The two are kept apart rather than merged. `InstallWithoutRepair` is the
        // node's own variant and is asserted deterministically by D-083's checks; this
        // is Phase 2's, re-asserted under `Fault::CrashInstalling` at its Phase 2 tier,
        // and either alone breaks the rule.
        // PROPOSED(D-086): Phase 2's `SnapshotWithoutCurrentLast` on the node's switch.
        let with_repair = install.repair_in_switch
            && !self
                .config
                .variants
                .contains(ananke_raft::core::Variant::SnapshotWithoutCurrentLast);
        let numbering = self.env.decision();
        let numbered = if with_repair {
            store.engine().install_spans(spans.clone(), source, batch)
        } else {
            // The variant: the switch is made without the range's repair carried in it
            // (D-066), so the store comes back holding the *leader's* tenant 0 — its
            // term, its vote, its log — under this replica's prefix.
            store
                .engine()
                .install_spans(spans.clone(), source, ananke_storage::WriteBatch::new())
        };
        #[cfg(test)]
        {
            let landing = lock(&self.at_the_numbering).take();
            if let Some(landing) = landing {
                self.env.spawn("landing", landing);
            }
        }
        // The last number of the switch: the repair's, or its own where it carries none.
        // D-216
        let last_number = numbered.repair_seq().or(numbered.seq());
        let switched = numbered.await;
        if switched.is_err() {
            drop(inside);
            return self
                .restart(range, asker, &install, &store, installing)
                .await;
        }
        // The host's table has the installed descriptor from the switch on, before anything else
        // is awaited, as an install into a placeholder puts it there. The host steps `Switched`
        // later, once this task has read back what it installed and the `raft` task gets to it.
        // This task goes on meanwhile, and a placeholder's install that it admitted in between
        // found the table as it stood before the switch. Where the table had no descriptor of the
        // range it saw no overlap, and the range's next install took the new replica's keys
        // (route 2 of #225).
        // D-220
        let late = self.variants.contains(NodeVariant::JobsRunInsideTheSwitch);
        let before = if late && ended.is_empty() {
            None
        } else {
            self.leaves(&streamed, &ended)
        };
        drop(holds);
        #[cfg(test)]
        {
            let landing = lock(&self.after_the_switch).take();
            if let Some(landing) = landing {
                landing.await;
            }
        }
        // The switch moved this range's applied index, its term and the configuration
        // in force, without an apply: the store's cached index and the `apply` task's
        // own state are both the replaced replica's until they are told. The first
        // showed up as an install reporting `applied 0` at snapshot 48; the second
        // would have had the next take of this range write a record with the old
        // replica's term and configuration in it.
        // PROPOSED(D-083): a live install moves the applied state with it.
        //
        // On the correct node no job of the range has run since the numbering (D-220), so
        // both stand below the snapshot and both move up to it. What follows is for a node that
        // lets one in, as D-126 built it.
        //
        // Up to the snapshot, and never back, as the host's restatement at `Switched`
        // does. The engine numbered the switch at the call, and under
        // `JobsRunInsideTheSwitch` a job the replaced core queued before the hold can apply
        // past the snapshot while `install_spans` is in flight: its batches are numbered
        // above the switch's and survive it, the store's applied-index key among them
        // (`Engine::install_spans`). Taken back here, both the store and the task stand at
        // the snapshot, the restatement at `Switched` then finds nothing past it to keep,
        // and the new replica's first `Apply` hands those entries out a second time (#113's
        // review, F1). `SwitchForgetsLateApplies` takes it back.
        //
        // That an index past the snapshot was applied after the numbering rests on the
        // re-check before the switch: it sends a store at or past the snapshot to
        // `caught_up`, and nothing awaits between it and the numbering, so the correct
        // node's store stood below the snapshot there and every apply past it was
        // numbered above the switch. `InstallReplacesCopiedSpan` skips that re-check, so
        // its store can stand at or past the snapshot at the numbering, with what it
        // applied there numbered below the switch and overwritten by it. Kept, the store
        // and the task would stand above the applied-index key the switch wrote and no
        // `Apply` would hand those entries out again, so their writes would be gone for
        // good. So only a store below the snapshot at the numbering keeps, which on the
        // correct node is every store that reaches here, and under that variant this
        // restatement takes back as it did before D-132 (#113's second review, N1).
        //
        // What no index rule here closes: a late job's entries at or below the snapshot that
        // land between the numbering and this restatement apply again over the installed
        // state, and one that passed the `apply` task's head before it and reaches the store
        // after it is refused ("applying N after N") and fails the range. The hold above
        // closes both (#225; D-220). Seed 13283 of the sharded sweep, past the nightly's
        // range, reached the late job on this route on D-126's own tree (D-126 section 6); on
        // the Stage C integration's tree it reaches it on neither schedule,
        // `SwitchForgetsLateApplies` leaving both runs the correct node's (D-126 section 7).
        // PROPOSED(D-126): the snapshot task's restatement takes nothing back either.
        let below_at_the_numbering = at_the_numbering < install.at.last_index;
        let keeps_the_store = below_at_the_numbering
            && crate::server::kept_past_the_switch(
                store.applied(),
                install.at.last_index,
                self.variants,
            );
        if !keeps_the_store {
            store.installed_at(install.at.last_index);
        }
        if let Some(named) = named {
            self.switching.open.set(range, named);
        }
        // D-326
        if let Some(gone) = gone {
            self.switching.made_after.set(range, gone);
        }
        if let Ok(mut applied) = self.applied.lock() {
            let kept = applied
                .get(&range)
                .filter(|held| {
                    below_at_the_numbering
                        && crate::server::kept_past_the_switch(
                            held.index,
                            install.at.last_index,
                            self.variants,
                        )
                })
                .cloned();
            applied.insert(
                range,
                kept.unwrap_or_else(|| crate::server::Applied {
                    index: install.at.last_index,
                    term: install.at.last_term,
                    config: config.clone(),
                }),
            );
        }
        // The hold is the host's from here: it lets go when it steps `Switched` and has
        // restated the range's applied index. A job that waits on the range goes on after that.
        // An entry at or below the snapshot's index is the install's, and one past it applies
        // once, after the restate (PROPOSED D-133, D-220). An install into a placeholder waits as
        // long where it would make a replica over a key that the range had until the switch.
        let had = before
            .as_ref()
            .map(|before| before.start.clone()..before.end.clone());
        inside.until_switched(had.clone());
        // D-217: what this install replaced is from before it.
        self.installed.insert(range, install.at.last_index);
        self.closes(range, install.at.last_index).await;
        self.clear_staging(&install.source).await;
        self.plan.finish(range, from);
        self.receiving.remove(&(range, from));
        // A replica that had no descriptor has one now, whose span is the snapshot's: its
        // next install replaces that, here and now, as a placeholder's install hosts its
        // replica. The host's comparison at `Switched` is for a replica that had a
        // descriptor before the switch; waiting for it left the plan at configuration's span
        // for as long as the raft task took to step.
        // D-128: the re-host in this task.
        if !initialised {
            self.plan
                .host(range, vec![store.prefix().span(), span.clone()]);
        }
        // What actually landed, read back from the engine before this range is let go
        // again, so a check can compare it with what the take that fed it put in.
        // Counting events says a stream flowed; it says nothing about what is in the
        // store, and a take that dropped the range's user keys produces exactly the
        // same events as a correct one (D-083).
        // PROPOSED(D-083): what an install installed is read back and traced.
        //
        // The descriptor the switch put in place, for the host's receipt check
        // (SHARD.md §3), read back rather than carried in the stream's record: it is
        // what the store holds now, whatever the take put in (D-097). It is
        // read **before** the state, because the timer check's live-install arm reads
        // `RaftSnapshotState` and `RaftSnapshot` as one switch only at one instant
        // (`Report::reads_back`, D-091), and D-097 put this read between them: every
        // node install since traced the two an engine read apart, the arm matched
        // none of them, and the hold it exempts was measured against the bound again
        // — which seed 368 of the raft sweep's arms found, a node streamed five
        // snapshots at once holding one range through four other installs
        // (D-098).
        let descriptor = store
            .engine()
            .get(&KeyPrefix::group(range.get()).descriptor_key())
            .await
            .ok()
            .flatten()
            .and_then(|bytes| RangeDescriptor::decode(bytes).ok())
            .map(Box::new);
        // The state, over the installed span, as the take read it (D-083). And beside it every
        // key in the rest of what the switch replaced: the span that the range had in the table
        // until then. On the correct node no job of the range and no new replica has put one
        // there, since both wait until `Switched`. The entry of a replica that its log brought
        // back after a lost store can: it has no descriptor, and is held to no span (#248,
        // window 2). So the keys are named, those that the switch left apart from those written
        // since, and check 24 asks whose entries named the later ones. Under
        // `JobsRunInsideTheSwitch` the table still has the descriptor from before the switch.
        // D-128: the creation's read-back reads the streamed span.
        // D-216
        // D-220
        //
        // Where the snapshot's span is the wider one, or the install has ended replicas, the rest is
        // all that the switch replaced beside the range's own table: nothing of such a replica may
        // be left, of its table or of its span, and also not where the snapshot ends before it.
        // D-272
        let replaced = if late && ended.is_empty() {
            self.user_span(range).map(|had| vec![had])
        } else {
            had.map(|had| read_behind(had, &streamed, &ended))
        };
        let replaced = replaced.zip(last_number);
        self.state_of(range, install.at, &store, (span, replaced), numbering)
            .await;
        self.env.trace_decided(
            installing,
            TraceEvent::RaftSnapshot {
                server: self.id.0,
                range: range.get(),
                last_index: install.at.last_index,
                last_term: install.at.last_term,
                taken: false,
            },
        );
        if install.adopted {
            // The variant: `RaftAdopted` traced for a replica's live install. On the
            // node that event records a node taking a fresh directory after a
            // whole-node refusal, and nothing else (D-066).
            self.env
                .trace_decided(installing, TraceEvent::RaftAdopted { server: self.id.0 });
        }
        let answer = snapshot::installed(repair.term, install.at.echoed());
        self.answer(range, asker, answer, store.incarnation()).await;
        self.local
            .push(crate::server::Local::Snapshot(SnapAnswer::Switched {
                range,
                at: install.at,
                config: Box::new(config),
                descriptor,
                before: before.map(Box::new),
                decided: installing,
            }));
        self.let_go(cores, &ended).await;
    }

    /// A completed stream the store has caught up with: "the store already holds
    /// everything the snapshot carries: answer installed without switching", at the two
    /// places `finish` asks it.
    async fn caught_up(
        &mut self,
        range: RangeId,
        asker: Asker,
        install: &Install,
        term: Term,
        store: &RaftStore<E>,
        decided: Decision,
    ) {
        let _ = self.empty(&install.source).await;
        self.plan.finish(range, asker.id);
        self.receiving.remove(&(range, asker.id));
        let answer = snapshot::installed(term, install.at.echoed());
        self.answer(range, asker, answer, store.incarnation()).await;
        self.release(range, decided);
    }

    /// A completed stream that must not be installed as the node stands: its span meets another
    /// replica, or the replica that it was for has gone. Its files go, the sender streams again
    /// from a fresh take after a minimum election timeout, and the range's hold, taken at
    /// `decided`, ends without a switch.
    // D-110
    // D-260: also where the question is asked again.
    async fn overlaps(
        &mut self,
        range: RangeId,
        asker: Asker,
        install: &Install,
        term: Term,
        decided: Decision,
    ) {
        let _ = self.empty(&install.source).await;
        self.plan.finish(range, asker.id);
        self.receiving.remove(&(range, asker.id));
        self.refuse(
            range,
            asker,
            SnapshotStatus::Overlaps,
            StartOver::Overlaps,
            term,
            install.at.echoed(),
        )
        .await;
        self.release(range, decided);
    }

    /// Keeps the plan's hosting of `range` in step with what the range is on this node
    /// (SHARD.md §5, Q22): a placeholder is hosted at its Raft interval alone, since its
    /// span is the snapshot's and unknown until a stream of it completes; a range hosted
    /// as a placeholder that has a store now — its node applied the split that makes it
    /// — is hosted at its descriptor's span, as the split's own `Host` job hosts it, so
    /// a stream that completes into it replaces its whole span.
    // D-109
    fn host_as(&mut self, range: RangeId, placeholder: bool) {
        if placeholder {
            if self.as_placeholder.insert(range) {
                self.plan
                    .host(range, vec![KeyPrefix::group(range.get()).span()]);
            }
        } else if self.as_placeholder.contains(&range)
            && let Some(span) = self.user_span(range)
        {
            self.as_placeholder.remove(&range);
            self.plan
                .host(range, vec![KeyPrefix::group(range.get()).span(), span]);
        }
    }

    /// A placeholder's stream completed (SHARD.md §5, Q22): the install that creates
    /// the replica. There is no core to hold and no replica's state to repair, so it is
    /// made here, in this task, and the `raft` task is handed the replica it made.
    ///
    /// The snapshot's span is read out of the staged bytes first, and the install is
    /// refused where that span overlaps an initialised replica on this node: §5's
    /// overlap rule (Q27), which keeps one owner per key on a node (check 8). A node
    /// whose replica of a parent has not applied the split is fed the right half's
    /// snapshot whenever the right half's leader reaches its placeholder first, and
    /// installing it would put two owners on the right half's keys until the parent
    /// moved on. The refusal is answered `Overlaps` (traced `StartOver::Overlaps`), and
    /// the leader streams again after a minimum election timeout, counting nothing
    /// against its restart bound (D-110): by then the parent here may have
    /// applied the split, which creates the right half and ends the placeholder, or
    /// installed a snapshot past it, which moves its span off the right half's.
    ///
    /// **A node that has left the range refuses a snapshot from before that**, whatever its span
    /// (SHARD.md §7, D-211). The mark that its removal left says at which generation it was out.
    /// Strictly below that the replica would stand in a configuration that still names the
    /// node. The refusal is answered `Overlaps` as well, since the leader has the same to do,
    /// and traced `StartOver::Outdated`.
    ///
    /// **The rule is asked twice**, the second time under the hold of the range and its span and
    /// right before the engine numbers the switch (D-214). A parent that holds no descriptor is
    /// not in the host's table, so the rule lets the right half in beside it, or a range that
    /// the right half has split into since. That parent's split can apply at any moment. The
    /// hold keeps such a split out from the second ask until the range's descriptor is in the
    /// table: it waits, finds the range here and leaves it as it is. And this install waits for
    /// a split that is in flight. If that split made the right half, the second ask refuses the
    /// install. If it removed the right half's span, on a node that was no voter, the install
    /// goes in after it. The second ask also refuses the install where the parent has got a
    /// descriptor over that span since the first: by its log, or when the host stepped an install
    /// of its own (D-133). `SplitIgnoresHeldRightHalf` asks once and holds nothing.
    ///
    /// Otherwise the repair is a placeholder's: the stream's term, no vote, no kept
    /// tail and an incarnation drawn fresh from the node's generator (Q26, D-042). **A node
    /// that has left the range goes on from there**: the term is the mark's where that is
    /// not lower, and the vote is the one given in it (`Marks::hard_state`). It
    /// writes **the quarantine on a node that runs on an engine a re-seed built**, and
    /// none elsewhere. Q26's reason for none — R is a new group, none of whose votes a
    /// re-seed of P *before the split* can have lost — holds on a node that has lost no
    /// engine, where every replica of the range it ever held is in the engine it runs
    /// on, or left its term and its vote in the range's mark when it was collected. A
    /// re-seeded node may have held the range before its loss, a right half its
    /// own split made, and voted in it; configuration never names a right half and the
    /// fresh engine holds no key of one, so it cannot tell such a range from one it
    /// never held, and quarantines both (D-035). The switch writes the replica's whole
    /// state under its prefix and replaces its span's keys, in one manifest switch
    /// (D-066), and the store is opened on what it wrote.
    // D-109: a placeholder's install creates the replica, quarantined on a
    // re-seeded node, and is refused where it would overlap.
    // D-211: and where the node has left the range since, whose term and vote go on.
    // D-214: held against the split that makes the same range.
    async fn install_placeholder(&mut self, range: RangeId, asker: Asker, install: Install) {
        let cores = Cores::default();
        self.make_replica(range, asker, install, cores).await;
    }

    /// Whether the range of `descriptor` was made after the loss of this node's engine, as what installs took from the
    /// replicas here shows. No replica here has its start key any more, since this install waited for that.
    // D-326
    fn is_young(&self, descriptor: &RangeDescriptor) -> bool {
        let variants = self.range_variants;
        let known = Known::of_descriptor(descriptor);
        self.config.votes_again()
            && !variants.contains(RangeVariant::YoungRangeMarked)
            && self.switching.made_after.proves(&known, variants)
    }

    /// Whether `gone` can still show something: until one replica here that speaks covers it all. A range that is found
    /// there later and is younger than that one is shown by it.
    // D-326
    fn is_needed(&self, gone: &Gone) -> bool {
        let covers = |of: &RangeDescriptor| of.start <= gone.start && gone.end <= of.end;
        let over = {
            let table = lock(&self.descriptors);
            let over = table.iter().find(|&(_, of)| covers(of));
            over.map(|(range, of)| (*range, of.generation))
        };
        let by = over.filter(|(_, generation)| *generation >= gone.generation);
        let by = by.and_then(|(range, _)| lock(&self.stores).get(&range).cloned());
        !by.is_some_and(|store| speaks(&store, self.range_variants))
    }

    /// The install that makes a replica, with the cores that it has so far of the replicas that it
    /// ends (`install/ended.rs`).
    async fn make_replica(&mut self, range: RangeId, asker: Asker, install: Install, cores: Cores) {
        let from = asker.id;
        // PROPOSED(D-127): the node answers a chunk while its `snapshot` task is installing.
        let _making = self.installing.mark();
        self.leaves_the_count();
        let installing = self.env.decision();
        let prefix = KeyPrefix::group(range.get());
        let at = install.at;
        let config = match snapshot::staged_record(&self.env, &install.source, &prefix).await {
            Ok(Some(record)) => record.config,
            Ok(None) | Err(_) => {
                return self
                    .placeholder_refused(range, asker, &install, StartOver::Unusable)
                    .await;
            }
        };
        let descriptor = match snapshot::staged_value(
            &self.env,
            &install.source,
            &prefix.descriptor_key(),
        )
        .await
        {
            Ok(Some(bytes)) => RangeDescriptor::decode(bytes).ok(),
            Ok(None) | Err(_) => None,
        };
        // A stream that carries no descriptor says nothing of the span it would install,
        // and nothing can be checked against it: no take of this tree makes one. The
        // range itself initialised meanwhile — this node applied the split that makes it
        // while the stream was read — is refused as an overlap: the replica is here now,
        // and the sender's next stream lands on it (`admission`).
        // D-110: the overlap rule's one decision.
        let (admitted, ended) = self.asked(range, descriptor.as_ref(), true);
        let descriptor = match (admitted.refused(), descriptor) {
            (None, Some(descriptor)) => descriptor,
            (reason, descriptor) => {
                let reason = reason.unwrap_or(StartOver::Unusable);
                if let Some(descriptor) = descriptor {
                    self.ask_about(range, &descriptor, reason);
                }
                return self
                    .placeholder_refused(range, asker, &install, reason)
                    .await;
            }
        };
        // D-272
        if let Some(right) = cores.lacks(&ended) {
            if cores.has_none(right) {
                return self
                    .placeholder_refused(range, asker, &install, StartOver::Overlaps)
                    .await;
            }
            let repair = None;
            let ending = Ending { repair, cores };
            return self.wait_for_core(range, asker, Box::new(install), ending, right);
        }
        // The engine, through the store it was opened through: the node has one engine
        // (Q2), and a node that joined holds no other store until this install.
        let beside = self.anchor.clone();
        let Ok(source) = beside.engine().open_span_source(&install.source).await else {
            return self
                .placeholder_refused(range, asker, &install, StartOver::Unusable)
                .await;
        };
        #[cfg(test)]
        {
            let landing = lock(&self.at_the_switch).take();
            if let Some(landing) = landing {
                landing.await;
            }
        }
        // The rule again, under the hold of the range and its span: nothing awaits between it
        // and the engine's numbering of the switch below.
        // D-214
        let inside = if self
            .range_variants
            .contains(RangeVariant::SplitIgnoresHeldRightHalf)
        {
            None
        } else {
            let span = descriptor.start.clone()..descriptor.end.clone();
            let inside = self.switching.enter_to_make(&self.env, range, span).await;
            // D-272
            let holds = self.hold_ended(&descriptor, &ended).await;
            let (admitted, now) = self.asked(range, Some(&descriptor), true);
            // A range that has a store here is no placeholder, whatever the table says of it.
            // D-260: a finished install asks again under its hold.
            let made = lock(&self.stores).contains_key(&range) || now != ended;
            let reason = admitted.refused();
            if let Some(reason) = reason.or(made.then_some(StartOver::Overlaps)) {
                self.ask_about(range, &descriptor, reason);
                drop(inside);
                drop(source);
                return self
                    .placeholder_refused(range, asker, &install, reason)
                    .await;
            }
            Some((inside, holds))
        };
        let Some(ended) = self.mark_ended(ended).await else {
            drop(inside);
            return self
                .placeholder_refused(range, asker, &install, StartOver::Overlaps)
                .await;
        };
        // The incarnation belongs to the new local replica (Q26).
        let incarnation = self.range_variants.new_incarnation(&self.env, range.get());
        // The term and the vote go on from the replica that this node collected, if it did.
        // D-211
        let hard = self.marks.hard_state(range, at.term, self.range_variants);
        // Or from what its placeholder has promised here. The two never stand side by side, since
        // a node that has left the range promises nothing of it.
        // D-251
        let (term, vote) = self.switching.hard_state(range, hard, self.range_variants);
        // D-326
        let young = self.on_a_reseed && self.is_young(&descriptor);
        let repair = Repair {
            term,
            vote,
            tail: Vec::new(),
            quarantined: self.on_a_reseed && !young,
            // The word belongs to the store that was told it, and this one is new (D-212).
            settled: false,
            votes_again: None,
            incarnation,
        };
        let mut batch = snapshot::repair_writes(
            &prefix,
            &repair,
            at.last_index,
            at.last_term,
            &config,
            &BTreeSet::new(),
        );
        // D-262
        let named = self.named(range, from);
        if let Some(named) = &named {
            open_splits::record_into(&prefix, named, &mut batch);
        }
        // D-326: what the sender has there tells of its own loss.
        if self.config.votes_again() {
            made_after::record_into(&prefix, incarnation, &[], &mut batch);
        }
        let spans = vec![
            prefix.span(),
            descriptor.start.clone()..descriptor.end.clone(),
        ];
        let switched = over_the_ended(spans.clone(), &descriptor, &ended);
        let numbering = self.env.decision();
        let numbered = beside.engine().install_spans(switched, source, batch);
        let last_number = numbered.repair_seq().or(numbered.seq());
        #[cfg(test)]
        {
            let landing = lock(&self.at_the_numbering).take();
            if let Some(landing) = landing {
                self.env.spawn("landing", landing);
            }
        }
        if numbered.await.is_err() {
            drop(inside);
            return self
                .placeholder_refused(range, asker, &install, StartOver::Unusable)
                .await;
        }
        // The replica exists from the switch, durably, so its creation is traced here,
        // before anything else is awaited (SHARD.md §8: an event is traced once the
        // batch it reports is durable). Traced later, with the core, a crash between
        // the two would leave the node restating a replica the trace never saw made,
        // which check 20 reads as a placeholder's the day it grants a vote. It names
        // the snapshot's descriptor, its last index and term as the floor, and the
        // fresh incarnation (Q26).
        // D-272: and the replicas that it ended went before it, since it lies over their keys.
        if !ended.is_empty() {
            self.leaves(&descriptor, &ended);
        }
        self.env.trace_decided(
            installing,
            TraceEvent::RangeCreated {
                range: range.get(),
                cause: ananke_env::RangeCause::Snapshot,
                parent: None,
                start: descriptor.start.clone(),
                end: descriptor.end.clone(),
                generation: descriptor.generation,
                voters: descriptor.voters.iter().map(|voter| voter.0).collect(),
                floor_index: at.last_index,
                floor_term: at.last_term,
                incarnation,
            },
        );
        // The descriptor the switch put in place, at the creation's trace and before
        // the open is awaited, as a split's apply puts its right half's: from here the
        // range is initialised on the node, so the host drops its messages rather than
        // answer them as its placeholder's, and a chunk of it is no placeholder's either
        // (SHARD.md §5: the placeholder becomes a replica at the install). It is what the
        // host's receipt check reads from here on.
        // D-109
        lock(&self.descriptors).insert(range, descriptor.clone());
        // D-251
        self.switching.kept(range);
        if let Some(named) = named {
            self.switching.open.set(range, named);
        }
        // D-326
        self.switching.made_after.set(range, Vec::new());
        self.switching.made_after.makes(range, young);
        // A split that waited, of the range's parent or of a range before it, finds the range
        // here now (D-214).
        drop(inside);
        // What landed, read back out of the engine before the store is opened on it
        // (`read_back`): counting events says a stream flowed, and nothing about what is
        // in the store (D-083). It is traced once the store is open, with the applied
        // index the store reports (`trace_state`).
        // Where the install has ended replicas, nothing of them may be left either.
        // D-272
        let span = descriptor.start.clone()..descriptor.end.clone();
        let replaced = (!ended.is_empty())
            .then(|| read_behind(span.clone(), &descriptor, &ended))
            .zip(last_number);
        let read = self
            .read_back(span, replaced, beside.engine(), &prefix)
            .await;
        if let Some(read) = &read {
            self.trace_left(range, at, read, numbering);
        }
        self.env.trace_decided(
            installing,
            TraceEvent::RaftSnapshot {
                server: self.id.0,
                range: range.get(),
                last_index: at.last_index,
                last_term: at.last_term,
                taken: false,
            },
        );
        // The store the switch wrote, opened beside the node's others: everything it
        // reads the repair wrote, so on the correct node the open writes nothing.
        let store = match beside.open_sibling(prefix.clone()).await {
            Ok((store, _)) => Arc::new(store),
            Err(error) => {
                // The replica is on disk and its descriptor in place, so the node
                // answers for it as for a replica whose store is not open, and makes no
                // placeholder of it again: a restart opens it from its keys. The stream
                // is done with.
                self.plan.finish(range, from);
                self.receiving.remove(&(range, from));
                self.as_placeholder.remove(&range);
                self.env.trace(TraceEvent::RaftServerFailed {
                    server: self.id.0,
                    reason: format!("opening {range}'s store after its install: {error}"),
                });
                return self.let_go(cores, &ended).await;
            }
        };
        if let Some(read) = read {
            self.trace_state(range, at, store.applied(), read);
        }
        lock(&self.stores).insert(range, store.clone());
        if let Ok(mut applied) = self.applied.lock() {
            applied.insert(
                range,
                crate::server::Applied {
                    index: at.last_index,
                    term: at.last_term,
                    config: config.clone(),
                },
            );
        }
        // D-217: a clean-up of a replica that this node removed can wait in the queue still.
        self.installed.insert(range, at.last_index);
        self.closes(range, at.last_index).await;
        self.clear_staging(&install.source).await;
        self.plan.finish(range, from);
        self.receiving.remove(&(range, from));
        self.as_placeholder.remove(&range);
        self.plan.host(range, spans);
        let answer = snapshot::installed(at.term, at.echoed());
        self.answer(range, asker, answer, store.incarnation()).await;
        self.local
            .push(crate::server::Local::Snapshot(SnapAnswer::Switched {
                range,
                at,
                config: Box::new(config),
                descriptor: Some(Box::new(descriptor)),
                before: None,
                decided: installing,
            }));
        self.let_go(cores, &ended).await;
    }

    /// A placeholder's install refused: its staged bytes go, and the sender is asked
    /// for the stream again, saying why. A refusal under the overlap rule is answered
    /// `Overlaps`, which the sender counts against no bound and streams again after a
    /// minimum election timeout (D-110). So is one of a snapshot from before this node left
    /// the range (D-211), since the sender does the same with it, and the reason that is
    /// traced says which it was. Every other is a start-over.
    // D-109
    // D-110: the overlap rule's refusal answered as itself.
    // D-211: the outdated snapshot's answered as that one.
    async fn placeholder_refused(
        &mut self,
        range: RangeId,
        asker: Asker,
        install: &Install,
        reason: StartOver,
    ) {
        let _ = self.empty(&install.source).await;
        self.plan.finish(range, asker.id);
        self.receiving.remove(&(range, asker.id));
        let status = match reason {
            StartOver::Overlaps | StartOver::Outdated => SnapshotStatus::Overlaps,
            _ => SnapshotStatus::Restart,
        };
        self.refuse(
            range,
            asker,
            status,
            reason,
            install.at.term,
            install.at.echoed(),
        )
        .await;
    }

    /// The node has just refused, for `reason`, to make a replica of `range` with the span of
    /// `streamed`. Where that is for replicas of its own over that span, each may be one that its
    /// range dropped and that nobody feeds any more, and until it is gone `range` has no replica
    /// here. So the node asks at once whether it is still a voter there
    /// ([`QuietRanges::in_the_way`](crate::collection::QuietRanges::in_the_way)). The stream comes
    /// again after every wait of its leader's, so where a question or its answer is lost, a later
    /// refusal asks again.
    ///
    /// **An install onto a replica that the node holds asks nobody.** What it is refused for is as
    /// a rule the replica that belongs there, a right half beside its parent's old snapshot, and a
    /// newer take of the parent ends it. `ReplicaInTheWayWaits` asks nobody here either.
    // D-255
    fn ask_about(&self, range: RangeId, streamed: &RangeDescriptor, reason: StartOver) {
        if reason != StartOver::Overlaps
            || (self.range_variants).contains(RangeVariant::ReplicaInTheWayWaits)
        {
            return;
        }
        let Some(quiet) = &self.quiet else { return };
        let in_the_way: Vec<RangeId> =
            over_the_span(range, streamed, &lock(&self.descriptors)).collect();
        let now = self.env.clock().now();
        for old in in_the_way {
            lock(quiet).in_the_way(old, now);
        }
    }

    /// The install did not switch: the staging directory starts over, the sender is
    /// asked for the stream again, and the range's hold, taken at `decided`, is
    /// released.
    async fn restart(
        &mut self,
        range: RangeId,
        asker: Asker,
        install: &Install,
        store: &RaftStore<E>,
        decided: Decision,
    ) {
        let _ = self.empty(&install.source).await;
        self.plan.finish(range, asker.id);
        self.receiving.remove(&(range, asker.id));
        self.start_over(
            range,
            asker,
            StartOver::Unusable,
            store.term(),
            install.at.echoed(),
        )
        .await;
        self.local
            .push(crate::server::Local::Snapshot(SnapAnswer::Abandoned {
                range,
                decided,
            }));
    }

    /// Has the complete stream of `range` from `from` wait: the replica here applies a split of its
    /// own log first ([`SnapJob::SplitFirst`]). The sender is told `Waiting`, held and nothing
    /// changed, and each time that it asks again the `raft` task looks again.
    ///
    /// **It is not told to start over.** The split waits in the `apply` task's queue, behind the
    /// entries and the takes of every range of the node, and for an install that is being made over
    /// its right half's keys (D-214). A core that leads an older term takes nothing from the word
    /// until it has stepped down. None of that is over sooner because the stream comes a second
    /// time, and three streams of a small range are over long before one take is. The sender would
    /// count the third as an unusable checkpoint ([`STREAM_RESTARTS`]) and take another one, which
    /// names the same split.
    ///
    /// The stream may wait for as long as it takes, and its slot need not wait with it: a slot whose
    /// stream stands still goes to one that asks (D-238), and this one stands still.
    ///
    /// **A replica that `stands_still` at a merge never applies a split behind it** (SHARD.md §6).
    /// Only this install brings it on. It goes ahead once the right half has committed an entry of
    /// its own, for then a majority has what the split's entry stands for. The sender learns that
    /// from its own replica of the right half, and the last chunk, which it sends again, no longer
    /// names the split. A sender that comes with anything but that chunk is brought there, or its
    /// later snapshot takes the place of this one (`Task::chunk`).
    // D-262, D-276
    async fn split_first(&mut self, range: RangeId, from: ServerId, stands_still: bool) {
        let Some(inbound) = self.receiving.get_mut(&(range, from)) else {
            return;
        };
        let Some((install, sender)) = &inbound.pending else {
            return;
        };
        let asker = Asker {
            id: from,
            sender: *sender,
        };
        let echoed = install.at.echoed();
        inbound.split_first = true;
        inbound.stands_still = stands_still;
        self.plan.split_first(range, from, true);
        let Some(term) = lock(&self.stores).get(&range).map(|store| store.term()) else {
            return;
        };
        let (wait, reason) = (SnapshotStatus::Waiting, StartOver::SplitFirst);
        self.refuse(range, asker, wait, reason, term, echoed).await;
    }

    /// Lets a held range go without a switch: the hold taken at `decided`.
    // PROPOSED(D-134): a hold let go with no switch is traced, decided at the hold.
    fn release(&self, range: RangeId, decided: Decision) {
        self.local
            .push(crate::server::Local::Snapshot(SnapAnswer::Abandoned {
                range,
                decided,
            }));
    }

    /// The range was held, at `decided`, for an install that is no longer there: let
    /// it go.
    async fn abandon(&mut self, range: RangeId, from: ServerId, decided: Decision) {
        self.plan.finish(range, from);
        self.local
            .push(crate::server::Local::Snapshot(SnapAnswer::Abandoned {
                range,
                decided,
            }));
    }

    /// A take of `range` completed: its versions are swept, and only its own. A sweep
    /// that took every unpinned version, as the one-group's does against a single
    /// snapshot record, would delete every *other* range's checkpoints (D-075).
    ///
    /// **The directories are listed before the record is read**, as
    /// `ananke_raft::snapshot::sweep_versions` lists them. The `apply` task can start the
    /// range's next take while this runs. A take writes its record before it creates its
    /// directory (D-036). So once the listing has seen a take's directory, the record names
    /// that take or what came after it, and a version that the record does not name is an old
    /// one. The other way round a take can fall between the two reads. The listing sees its
    /// directory, the record that was read does not name it, and the sweep empties it under the
    /// take. The take then writes the rest, and the version reads complete with a table missing
    /// (#363, [`NodeVariant::SweepReadsTheRecordFirst`]).
    ///
    /// **While the record is a take's, every version from `ended` to the record's stays**, where
    /// `ended` is the version of the take that this sweep runs behind. When the next take has
    /// begun, the record names a version that is not whole yet, and `ended` is whole. The core
    /// has just heard of it and opens its streams there. A stream that finds no whole version of
    /// its index asks for one more take, and the sweep behind that one could do the same again.
    /// So a sweep empties only what is older than a whole version. A search takes the newest
    /// whole one, so it never comes to a version that a crash left half emptied. Once an install
    /// or a compaction point has replaced the take's record, `ended` goes too. No stream finds it
    /// half emptied: this sweep was queued before the core was told of the take.
    ///
    /// **An install after `ended` counts in its place**, once a later take has written its own
    /// record. The versions stay from the install on, and `ended` goes. It can have a table
    /// missing: an earlier sweep that read the install's record may have emptied it while its
    /// take wrote it.
    ///
    /// A record that cannot be read names no version, neither the newest one nor one in
    /// flight. So nothing goes, and the next take's sweep finds what this one left.
    // D-217: the directories first, then the record; and nothing from the take that ended on.
    async fn sweep(&mut self, range: RangeId, ended: (Index, u64)) {
        let Some(store) = lock(&self.stores).get(&range).cloned() else {
            return;
        };
        let (names, record) = if self
            .variants
            .contains(NodeVariant::SweepReadsTheRecordFirst)
        {
            // The variant: the record first, and one that cannot be read names nothing to keep.
            let record = store.snapshot_record().await.unwrap_or_default();
            #[cfg(test)]
            self.land_between_the_reads().await;
            (self.env.fs().read_dir(&self.engine_dir).await, Ok(record))
        } else {
            let names = self.env.fs().read_dir(&self.engine_dir).await;
            #[cfg(test)]
            self.land_between_the_reads().await;
            (names, store.snapshot_record().await)
        };
        let (Ok(names), Ok(record)) = (names, record) else {
            return;
        };
        let names: Vec<String> = names
            .iter()
            .filter_map(|name| name.to_str().map(str::to_owned))
            .collect();
        let mut keep: BTreeSet<(Index, u64)> = BTreeSet::new();
        if let Some(record) = record {
            keep.insert((record.last_index, record.take));
            if record.taken
                && !self
                    .variants
                    .contains(NodeVariant::SweepReadsTheRecordFirst)
            {
                // The takes in the order in which they were made: by the index, and by the
                // number where two have one index. An install starts the numbers again. One onto
                // a replica is above every take before it, and one that makes a replica comes
                // after a removal that has emptied them all.
                let first = match self.installed.get(&range) {
                    Some(&at) if ended.0 < at => (at, 0),
                    _ => ended,
                };
                let takes = first..=(record.last_index, record.take);
                keep.extend(
                    names
                        .iter()
                        .filter_map(|name| crate::snapshot::parse_version(name))
                        .map(|(_, index, take)| (index, take))
                        .filter(|version| takes.contains(version)),
                );
            }
        }
        // What this task's streams read, and below what its waits will read. Both are the
        // task's own and a sweep is one job of the task, so no stream opens and no wait begins
        // while it runs: none is missed, wherever in the sweep they are read.
        //
        // A version a stream is reading is pinned for that stream's whole life (D-043).
        for (key, out) in &self.sending {
            if key.0 == range {
                keep.insert((out.sender.last_index, take_of(out.sender.dir())));
            }
        }
        // And a version an overlap refusal's wait will read, until the wait is over.
        // D-110
        for (key, wait) in &self.overlapped {
            if key.0 == range
                && let Some((_, index, take)) = wait
                    .version
                    .file_name()
                    .and_then(|name| name.to_str())
                    .and_then(crate::snapshot::parse_version)
            {
                keep.insert((index, take));
            }
        }
        for name in self.plan.sweep(&names, range, &keep) {
            let _ = self.clear(&self.engine_dir.join(&name)).await;
        }
    }

    async fn sweep_versions(&self, range: RangeId, keep: &BTreeSet<(Index, u64)>) {
        let Ok(names) = self.env.fs().read_dir(&self.engine_dir).await else {
            return;
        };
        let names: Vec<String> = names
            .iter()
            .filter_map(|name| name.to_str().map(str::to_owned))
            .collect();
        for name in self.plan.sweep(&names, range, keep) {
            let _ = self.clear(&self.engine_dir.join(&name)).await;
        }
    }

    /// Lets what a directed test put between a sweep's two reads happen there.
    // D-217
    #[cfg(test)]
    async fn land_between_the_reads(&self) {
        let landing = lock(&self.between_the_reads).take();
        if let Some(landing) = landing {
            landing.await;
        }
    }

    /// Writes one chunk's bytes into the staging directory.
    async fn stage(
        &mut self,
        dir: &Path,
        file: &Bytes,
        offset: u64,
        data: &Bytes,
    ) -> io::Result<()> {
        // D-226: before the write, since one that fails can leave a file.
        self.stagings.known.insert(dir.to_path_buf(), true);
        let fs = self.env.fs();
        fs.create_dir_all(dir).await?;
        let name = str::from_utf8(file)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "a chunk's file name"))?;
        let handle = fs
            .open(&dir.join(name), OpenOptions::new().write(true).create(true))
            .await?;
        if !data.is_empty() {
            handle.write_at(offset, data.clone()).await?;
        }
        handle.sync().await?;
        Ok(())
    }

    /// Empties one directory, leaving it there. After an error something may lie in it still.
    async fn clear(&self, dir: &Path) -> io::Result<()> {
        let fs = self.env.fs();
        let names = match fs.read_dir(dir).await {
            Ok(names) => names,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        };
        let mut cleared = Ok(());
        for name in names {
            cleared = cleared.and(fs.remove_file(&dir.join(name)).await);
        }
        cleared.and(fs.sync_dir(dir).await)
    }

    /// Empties one staging directory. Where that fails, the next assembly in it empties it
    /// first, or begins not at all.
    // D-226: an assembly begins with an empty directory.
    async fn empty(&mut self, dir: &Path) -> io::Result<()> {
        self.clear(dir).await?;
        self.stagings.known.insert(dir.to_path_buf(), false);
        Ok(())
    }

    /// Empties the staging directory an install has just read: this one alone.
    async fn clear_staging(&mut self, source: &Path) {
        let Ok(names) = self.env.fs().read_dir(&self.engine_dir).await else {
            let _ = self.empty(source).await;
            return;
        };
        let names: Vec<String> = names
            .iter()
            .filter_map(|name| name.to_str().map(str::to_owned))
            .collect();
        for name in swept_on_install(source, &names, self.variants) {
            let _ = self.empty(&self.engine_dir.join(name)).await;
        }
    }

    /// Reads a range's replica back out of the engine and traces what it holds.
    ///
    /// Called at the two points where a range's state is claimed to be a snapshot's:
    /// the take that writes one, and the live install that lands one. Pairing the two
    /// by `(range, last_index, last_term)` is what lets a check say the bytes that
    /// landed are the bytes that were taken — which no count of events can say.
    ///
    /// The state is what stands in `installed`, the snapshot's span. A key in the rest of
    /// `replaced`, the span that the range had until the switch, is named beside it, as decided
    /// at `numbering`: when the engine numbered the switch. The number beside that span is the
    /// switch's last, and says which of the keys the switch left.
    // PROPOSED(D-083): what an install installed is read back and traced.
    // D-216: and what stands in the part of the span that it gave up.
    async fn state_of(
        &self,
        range: RangeId,
        at: Identity,
        store: &RaftStore<E>,
        (installed, replaced): (KeyRange<Bytes>, Option<Replaced>),
        numbering: Decision,
    ) {
        let applied = store.applied();
        let (engine, prefix) = (store.engine(), store.prefix());
        let Some(read) = self.read_back(installed, replaced, engine, prefix).await else {
            return;
        };
        self.trace_left(range, at, &read, numbering);
        self.trace_state(range, at, applied, read);
    }

    /// Names the keys that were read back outside the installed span, if there are any.
    fn trace_left(&self, range: RangeId, at: Identity, read: &ReadBack, numbering: Decision) {
        if read.older.is_empty() && read.newer.is_empty() {
            return;
        }
        self.env.trace_decided(
            numbering,
            TraceEvent::RaftSnapshotLeft {
                server: self.id.0,
                range: range.get(),
                last_index: at.last_index,
                last_term: at.last_term,
                older: read.older.clone(),
                newer: read.newer.clone(),
            },
        );
    }

    /// What [`state_of`](Self::state_of) reads, over an engine and a range's prefix
    /// rather than its store: what a placeholder's install reads back before the store
    /// is opened on what it wrote, since the open itself deletes the log keys it finds
    /// at or below the snapshot's index, and a take that streamed the log would be read
    /// back already tidied (`TakeStreamsTheLogToo`; D-109). What it reads there
    /// is therefore the state the switch left, which no opened store serves: the log
    /// keys at or below the snapshot's index it counts are gone once the open runs, and
    /// everything else it reads the open leaves as it is. `installed` is the range's span: the
    /// caller's to say, since a creation's descriptor is not yet the host's when this
    /// reads it (D-128). It lies in `replaced`, the spans that the switch replaced beside
    /// the range's own table, with the last number of that switch. Where the range had no span
    /// before and the switch ended no replica, there is nothing beside it. `None` where the scan of
    /// the user keys fails, and nothing is traced.
    async fn read_back(
        &self,
        installed: KeyRange<Bytes>,
        replaced: Option<Replaced>,
        engine: &ananke_storage::Engine<E>,
        prefix: &KeyPrefix,
    ) -> Option<ReadBack> {
        let version = engine.snapshot();
        let (spans, last_number) = replaced.unwrap_or_else(|| (vec![installed.clone()], Seq::MAX));
        // By key, since the spans can overlap.
        let mut whole = BTreeMap::new();
        for span in &spans {
            let found = engine
                .scan_numbered(&span.start[..]..&span.end[..], &version)
                .await;
            let found = found.ok()?.into_iter();
            whole.extend(found.map(|(key, number, value)| (key, (number, value))));
        }
        let (user, left): (Vec<_>, Vec<_>) = whole
            .into_iter()
            .map(|(key, (number, value))| (key, number, value))
            .partition(|(key, _, _)| installed.contains(key));
        let (older, newer): (Vec<_>, Vec<_>) = left
            .into_iter()
            .partition(|(_, number, _)| *number <= last_number);
        let keys = |of: Vec<(Bytes, Seq, Bytes)>| of.into_iter().map(|(key, ..)| key).collect();
        let log_span = prefix.purpose_span(PURPOSE_LOG);
        let log = engine
            .scan(&log_span.start[..]..&log_span.end[..], &version)
            .await
            .unwrap_or_default();
        drop(version);
        // Order-independent so the digest does not depend on how the scan happened to
        // walk, and so two replicas of one range agree when they hold the same keys.
        let user_digest = user.iter().fold(0u64, |acc, (key, _, value)| {
            acc.wrapping_add(fnv(key).rotate_left(1) ^ fnv(value))
        });
        Some(ReadBack {
            user_keys: user.len() as u64,
            user_digest,
            log_keys: log.len() as u64,
            older: keys(older),
            newer: keys(newer),
        })
    }

    /// Traces what was read back, with the applied index the replica's store reports:
    /// on a placeholder's install, the store opened after the read-back, so the traced
    /// index is the one the replica serves from and not the snapshot's own, which would
    /// make the check that compares the two unable to fail (#174's review, N1).
    fn trace_state(&self, range: RangeId, at: Identity, applied: Index, read: ReadBack) {
        self.env.trace(TraceEvent::RaftSnapshotState {
            server: self.id.0,
            range: range.get(),
            last_index: at.last_index,
            last_term: at.last_term,
            applied,
            user_keys: read.user_keys,
            user_digest: read.user_digest,
            log_keys: read.log_keys,
        });
    }

    /// The range's span, from its descriptor as the host holds it.
    fn user_span(&self, range: RangeId) -> Option<KeyRange<Bytes>> {
        lock(&self.descriptors)
            .get(&range)
            .map(|descriptor| descriptor.start.clone()..descriptor.end.clone())
    }

    /// Tells a sender to start its stream over, and traces **why** (RAFT.md:203-212).
    // PROPOSED(D-083): the node's start-over is traced, with its reason.
    async fn start_over(
        &self,
        range: RangeId,
        asker: Asker,
        reason: StartOver,
        term: Term,
        at: snapshot::Echoed,
    ) {
        self.refuse(range, asker, SnapshotStatus::Restart, reason, term, at)
            .await;
    }

    /// Refuses one chunk: the answer that says so, and the trace that says **why**
    /// (RAFT.md:203-218).
    ///
    /// The node refuses a chunk for conditions that mean different things — a changed
    /// identity, staged bytes it could not use, a range it does not host, and no slot
    /// under its receive cap — and until D-083 the message carried only
    /// `SnapshotStatus::Restart` for every one of them. The trace tells them apart, and
    /// has since D-083: until it did, a run whose streams restarted six hundred times
    /// and one whose streams restarted none produced the same trace, which is how a
    /// livelock sat under a green check.
    ///
    /// The *answer* now tells the last of them apart too, because the sender has to act
    /// differently on it: three of these say the ground this stream covered is gone and
    /// are counted against RAFT.md:210-212's restart bound, and a cap-wait says the
    /// receiver is busy, changes nothing, and is bounded as an unanswered chunk is
    /// ([`Step::Wait`]). The event stays one event with a reason on it, because a check
    /// that wants to tell a cap-wait from an identity change reads the reason (D-090).
    // PROPOSED(D-090): the answer says which refusal it is, not only the trace.
    async fn refuse(
        &self,
        range: RangeId,
        asker: Asker,
        status: SnapshotStatus,
        reason: StartOver,
        term: Term,
        at: snapshot::Echoed,
    ) {
        self.env.trace(TraceEvent::RaftSnapshotStartOver {
            server: self.id.0,
            range: range.get(),
            from: asker.id.0,
            reason,
        });
        let incarnation = lock(&self.stores)
            .get(&range)
            .cloned()
            .map_or(0, |store| store.incarnation());
        self.answer(range, asker, refusal(status, term, at), incarnation)
            .await;
    }

    /// Answers a chunk of a stream whose install is pending — staged whole, the `raft`
    /// task holding the range or about to — with `Waiting`: held, nothing changed, ask
    /// again. The sender's resend count starts again and nothing is counted against
    /// either bound (`booked`, [`Step::Wait`]); what ends the stream is the answer the
    /// install gives once it is made.
    ///
    /// Before D-127 these chunks were answered nothing, and the sender, which cannot
    /// tell a receiver's silence from a lost chunk, gave the stream up on
    /// [`CHUNK_RESENDS`] while its install was being made (#120).
    /// [`NodeVariant::SilentWhileInstalling`] is that node.
    // PROPOSED(D-127): a stream the node holds is answered while its install is made.
    async fn held(
        &self,
        range: RangeId,
        asker: Asker,
        term: Term,
        at: snapshot::Echoed,
        incarnation: u64,
    ) {
        if self.variants.contains(NodeVariant::SilentWhileInstalling) {
            return;
        }
        self.answer(range, asker, snapshot::waiting(term, at), incarnation)
            .await;
    }

    /// Answers a sender, stamped with this store's incarnation (D-042).
    async fn answer(&self, range: RangeId, asker: Asker, message: Message, incarnation: u64) {
        let message = match message {
            Message::InstallSnapshotResponse {
                term,
                last_index,
                last_term,
                take,
                file,
                offset,
                status,
                ..
            } => Message::InstallSnapshotResponse {
                term,
                last_index,
                last_term,
                take,
                file,
                offset,
                status,
                incarnation,
            },
            other => other,
        };
        let answer = Frame {
            from: self.id,
            message,
        };
        if let Some(addr) = self.route(asker.id) {
            let mut builder = crate::frame::Builder::new(self.sock.largest());
            let encoded = answer.encode();
            if builder.fits(encoded.len()) {
                builder.push(range, &encoded);
                let _ = self.sock.send(addr, builder.finish()).await;
            }
            return;
        }
        // No route: back to the sender of the chunk's frame. The question about the route has
        // range 0 asked, and the next answer goes over the route once there is one.
        // D-230: an answer without a route goes back to its request's sender.
        let mut returns = crate::returned::Returns::new(self.sock.largest());
        if returns.push((asker.sender, asker.id), range, &answer) {
            self.env
                .trace(crate::returned::event(asker.id, range, &answer));
        }
        for (sender, frame) in returns.take() {
            let _ = self.sock.send(sender, frame).await;
        }
    }

    /// The address this task's frames to `to` go to, and a lookup asked for where the
    /// node has none ([`crate::registry::route`]).
    // D-180
    fn route(&self, to: ServerId) -> Option<SocketAddr> {
        let now = self.env.clock().now();
        crate::registry::route(&self.addrs, self.peer_lookup.as_ref(), to, now)
    }

    /// Puts one frame on this task's handle of the node's socket. `false` is a frame
    /// dropped for want of a route, as [`crate::node::Host::ship`] drops one.
    async fn ship(&self, to: ServerId, frame: Bytes) -> bool {
        let Some(addr) = self.route(to) else {
            return false;
        };
        let _ = self.sock.send(addr, frame).await;
        true
    }

    /// Gives a stream up without asking for a fresh take.
    fn give_up(&mut self, range: RangeId, to: ServerId) {
        self.local
            .push(crate::server::Local::Snapshot(SnapAnswer::Failed {
                range,
                to,
                retake: false,
            }));
    }

    /// Gives a stream up and asks for a fresh take: the version it would have opened
    /// is not there or is not whole.
    fn retake(&mut self, range: RangeId, to: ServerId) {
        self.local
            .push(crate::server::Local::Snapshot(SnapAnswer::Failed {
                range,
                to,
                retake: true,
            }));
    }

    /// A minimum election timeout: how long a stream refused under the overlap rule
    /// waits before its range's core may stream again (SHARD.md §5, Q27).
    // D-110
    fn election_min(&self) -> Duration {
        Duration::from_nanos(self.config.tick_nanos * self.config.election_ticks.0)
    }

    /// Every overlap refusal's wait that is over at `now`: the range's core is let
    /// stream to that follower again (`SnapAnswer::Failed`, which clears the ask it
    /// had outstanding), from a fresh take where the refused checkpoint predates the
    /// range's last split or merge (SHARD.md §5, Q27), or the follower's removal from the
    /// range (§7, D-211).
    ///
    /// "Predates" is read off the checkpoint itself: its descriptor, out of the version
    /// directory the refused stream read, is at a generation below the one the range's
    /// descriptor is at now ([`retake_after_overlap`]).
    // D-110: the leader's wait, and the fresh take.
    async fn waited(&mut self, now: ananke_env::Instant) {
        let over: Vec<(RangeId, ServerId)> = self
            .overlapped
            .iter()
            .filter(|(_, wait)| wait.due <= now)
            .map(|(key, _)| *key)
            .collect();
        for (range, to) in over {
            let Some(wait) = self.overlapped.remove(&(range, to)) else {
                continue;
            };
            let streamed = snapshot::staged_value(
                &self.env,
                &wait.version,
                &KeyPrefix::group(range.get()).descriptor_key(),
            )
            .await
            .ok()
            .flatten()
            .and_then(|bytes| RangeDescriptor::decode(bytes).ok());
            let now = lock(&self.descriptors).get(&range).cloned();
            // The variant: the refused checkpoint is streamed again, whatever it is.
            // D-110: the fresh take's variant (#185's review, NB2).
            let retake = !self.variants.contains(NodeVariant::RetakeNeverAfterOverlap)
                && retake_after_overlap(streamed.as_ref(), now.as_ref());
            self.env.trace(TraceEvent::RaftSnapshotRestream {
                server: self.id.0,
                range: range.get(),
                to: to.0,
                retake,
            });
            self.local
                .push(crate::server::Local::Snapshot(SnapAnswer::Failed {
                    range,
                    to,
                    retake,
                }));
        }
    }

    /// How long a chunk may be outstanding before it is resent, as the one-group task
    /// sets it: half an election timeout's worth of ticks.
    fn chunk_timeout(&self) -> Duration {
        Duration::from_nanos(self.config.tick_nanos * self.config.election_ticks.0 / 2)
    }

    /// For how long a stream may get no further before its receive slot goes to another one
    /// that asks and finds every slot taken: as long as a leader goes on with a chunk that
    /// nobody answers, which is once and [`CHUNK_RESENDS`] times again, and as long once more.
    /// That is for what the network adds, and for clocks that do not run alike.
    // D-238: a slot whose stream stands still goes to one that asks.
    fn slot_patience(&self) -> Duration {
        self.chunk_timeout() * (CHUNK_RESENDS + 1) * 2
    }

    /// An install that began at `began` is over. The task took in no chunk meanwhile, so that
    /// time counts against no stream.
    // D-238: a slot whose stream stands still goes to one that asks.
    fn installed_since(&mut self, began: ananke_env::Instant) {
        let now = self.env.clock().now();
        self.plan.held_up(now.duration_since(began));
    }
}

/// Which staging directories a completed install clears: **its own assembly's, and no
/// other**.
///
/// The names are every entry in the engine directory; the answer is the names to
/// clear. An install has just read one (range, sender)'s staged bytes into the engine
/// and they are debris; every *other* staging directory under the same engine
/// directory belongs to a stream that is still running, and clearing it destroys the
/// bytes that stream has assembled without telling its sender, which then goes on
/// writing the rest of a snapshot into a directory that no longer holds its first
/// ones (D-075's keys, undone at the moment they matter).
///
/// It is a decision rather than a loop because it is the whole of what the variant
/// changes, and because what the variant costs does not show up in a run: the wrecked
/// stream's next chunk fails the engine's own check at `open_span_source`, the node
/// asks its sender to start over, and the stream completes a round trip later. The
/// scenario sees an install that landed either way. So the mutation is caught here,
/// where it is made, and the entry says so rather than claiming a sweep catches it.
// PROPOSED(D-083): an install clears its own assembly's directory and no other.
#[must_use]
pub fn swept_on_install(source: &Path, names: &[String], variants: NodeVariants) -> Vec<String> {
    let mine = source.file_name().and_then(|name| name.to_str());
    if variants.contains(NodeVariant::InstallSweepsEveryStaging) {
        // The variant: every staging directory under the engine directory.
        return names
            .iter()
            .filter(|name| name.starts_with("staging-"))
            .cloned()
            .collect();
    }
    mine.map(|name| vec![name.to_owned()]).unwrap_or_default()
}

/// Which cores one stream's acknowledgement is stepped into: **the stream's range,
/// and no other** (issue #103).
///
/// `Input::SnapshotAcked { to }` names the follower and not the range. On a server
/// with one core that is complete information; on a node with four it is not, and a
/// wiring that took the follower's identity as the address would set `stream_acked` on
/// every range's progress for that follower. D-049's rule — a *refused* follower counts
/// for check quorum only while its re-seed stream progresses (core.rs:1607-1613) —
/// would then hold on one range and be void on the other three, with nothing to show
/// for it: no event, no counter, and every check green.
///
/// The address is the range, and it travels the way every other node-local input's
/// range travels: on the `Local` itself, read back by `Host::local_range`, which is
/// what picks the one core (D-073, D-076). The range is deliberately *not* added to
/// `Input::SnapshotAcked` — see D-083: all four of the snapshot inputs have the same
/// shape, the field would be read by nothing, and one of the four carrying it would
/// make the other three look addressed when they are not.
// PROPOSED(D-083): a stream's answers are stepped into the stream's range alone.
#[must_use]
pub fn acked_for(range: RangeId, hosted: &[RangeId], variants: NodeVariants) -> Vec<RangeId> {
    if variants.contains(NodeVariant::SnapshotAckToEveryCore) {
        // The variant: the follower's identity taken as the address, so one range's
        // chunks answer for every range on the node.
        return hosted.to_vec();
    }
    vec![range]
}

/// The take number a version directory's name carries, for the pin a running stream
/// puts on it.
fn take_of(dir: &Path) -> u64 {
    dir.file_name()
        .and_then(|name| name.to_str())
        .and_then(crate::snapshot::parse_version)
        .map_or(0, |(_, _, take)| take)
}

/// Moves one assembly's file bookkeeping on by the chunk that just landed.
fn advance(inbound: &mut Inbound, file: &Bytes, offset: u64, total: u64, len: usize) {
    let at = offset + len as u64;
    if at >= total {
        inbound.done.insert(file.clone(), total);
        inbound.last_done = Some((file.clone(), total));
        inbound.current = None;
        return;
    }
    inbound.current = Some((file.clone(), at, total));
}

/// How many bytes of its snapshot an assembly holds: the files that are whole, and what is
/// there of the one arriving now. That can be a whole one again, whose sender has begun anew.
// D-238: a slot whose stream stands still goes to one that asks.
fn holding(inbound: &Inbound) -> u64 {
    let whole: u64 = inbound.done.values().sum();
    let arriving = inbound
        .current
        .as_ref()
        .filter(|(file, ..)| !inbound.done.contains_key(file));
    whole + arriving.map_or(0, |(_, at, _)| *at)
}

/// What an assembly wants next: the file it is in the middle of, or the one it last
/// completed, which is where a sender between files resumes.
fn wanted(inbound: &Inbound) -> (Bytes, u64) {
    match &inbound.current {
        Some((file, at, _)) => (file.clone(), *at),
        None => match &inbound.last_done {
            Some((file, at)) => (file.clone(), *at),
            None => (Bytes::new(), 0),
        },
    }
}

/// What a snapshot action from a core becomes for the node's tasks.
///
/// A take and a follower's compaction record are the `apply` task's, between two
/// applies (RAFT.md §1, D-036); a stream is this task's. The node routes a take
/// before this is reached ([`crate::node::Node`]), so what arrives here is a stream —
/// and a take that arrives anyway is [`NodeVariant::TakeToSnapshotTask`], which is
/// answered by doing nothing, exactly as the one-group task does (node.rs:1912-1915).
#[must_use]
pub fn job_of(range: RangeId, action: SnapshotAction) -> Option<SnapJob> {
    match action {
        SnapshotAction::Install { to, index, term } => Some(SnapJob::Stream {
            range,
            to,
            index,
            term,
        }),
        SnapshotAction::Stop { to } => Some(SnapJob::Stop { range, to }),
        SnapshotAction::Take | SnapshotAction::Record => None,
    }
}

/// What a replica's read-back found (`read_back`): what `RaftSnapshotState` carries
/// beside the snapshot's identity and the applied index, and the keys of `RaftSnapshotLeft`.
struct ReadBack {
    /// The range's user keys.
    user_keys: u64,
    /// An order-free digest of those keys and their values.
    user_digest: u64,
    /// The range's Raft log keys.
    log_keys: u64,
    /// The keys in the rest of the span that the range had before, and which the switch left.
    // D-216
    older: Vec<Bytes>,
    /// Those written there since the switch was numbered.
    // D-216
    newer: Vec<Bytes>,
}

/// A small order-free hash for the state digest: FNV-1a over the bytes.
///
/// It is not a cryptographic hash and does not need to be. It exists so two replicas
/// of one range can be compared in a trace without the trace carrying every value.
pub(crate) fn fnv(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325u64, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x1000_0000_01b3)
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::snapshot::ONCE;
    use ananke_env::{MAX_FRAME_LEN, Network};

    /// A snapshot from before the last merge of its range.
    // D-272, D-208
    mod fresh;
    /// A stream that names a split which its receiver holds and has not applied.
    // D-262
    mod split_first;
    /// Two takes at one index, and a late message of the older one's stream.
    // D-226
    mod takes;

    /// The mark of the take that every stream of these tests is of, so that an answer that
    /// names no take is seen.
    // D-226
    pub(crate) const TAKE: u32 = 7;
    /// `server` as it asks, from an address that no route here names.
    fn asker(server: ServerId) -> Asker {
        let host = u8::try_from(server.0).expect("a test's server");
        Asker {
            id: server,
            sender: SocketAddr::from(([10, 0, 9, host], 7000)),
        }
    }

    const R2: RangeId = RangeId(2);
    const R5: RangeId = RangeId(5);
    const HOSTED: [RangeId; 3] = [RangeId(1), R2, R5];

    /// A completed install clears the staging directory it read, and no other.
    ///
    /// The mutation beside it needs more than one range — with one range and one
    /// sender there is only ever one staging directory under the engine directory, and
    /// "every" one of them is the right one.
    // PROPOSED(D-083): an install clears its own assembly's directory and no other.
    #[test]
    fn a_completed_install_clears_its_own_assemblys_directory_alone() {
        // Two ranges assembling from two senders: r2 from node 1, r5 from node 3.
        let names = [
            "staging-r2-s1".to_owned(),
            "staging-r5-s3".to_owned(),
            "snap-r2-40-1".to_owned(),
            "CURRENT".to_owned(),
        ];
        let source = Path::new("/node/staging-r2-s1");

        let correct = swept_on_install(source, &names, NodeVariants::correct());
        assert_eq!(
            correct,
            vec!["staging-r2-s1".to_owned()],
            "the install cleared {} directories, not its own alone",
            correct.len()
        );

        // The pair: r5's half-assembled stream is destroyed by r2's install, and its
        // sender is never told.
        let every = swept_on_install(
            source,
            &names,
            NodeVariants::of(&[NodeVariant::InstallSweepsEveryStaging]),
        );
        assert!(
            every.contains(&"staging-r5-s3".to_owned()),
            "the variant is meant to clear another range's staging directory: {every:?}"
        );

        // And with one range and one sender the two are the same sweep, which is why
        // this mutation needs a node of several.
        let one = ["staging-r2-s1".to_owned()];
        assert_eq!(
            swept_on_install(source, &one, NodeVariants::correct()),
            swept_on_install(
                source,
                &one,
                NodeVariants::of(&[NodeVariant::InstallSweepsEveryStaging])
            ),
            "with one staging directory the variant is the correct sweep"
        );
    }

    /// Issue #103: a stream's acknowledgement answers the stream's range and no other.
    ///
    /// The variant beside it is the mutation the issue describes, and it is one a node
    /// of a single range could not be wrong about: with one core, "every core on the
    /// node" and "the stream's range's core" name the same core.
    // PROPOSED(D-083): a stream's answers are stepped into the stream's range alone.
    #[test]
    fn a_streams_acknowledgement_answers_its_own_ranges_core_alone() {
        let correct = acked_for(R2, &HOSTED, NodeVariants::correct());
        assert_eq!(
            correct,
            vec![R2],
            "an acknowledgement of r2's stream answered {} cores",
            correct.len()
        );

        // The pair. Every range on the node is answered, including the two whose
        // stream was never opened — which is exactly what makes D-049's rule void
        // there: `stream_acked` is set on a follower's progress in a core that is
        // streaming nothing to it.
        let fanned = acked_for(
            R2,
            &HOSTED,
            NodeVariants::of(&[NodeVariant::SnapshotAckToEveryCore]),
        );
        assert_eq!(
            fanned, HOSTED,
            "the variant is meant to answer every core on the node"
        );
        let unasked: Vec<RangeId> = fanned.iter().copied().filter(|one| *one != R2).collect();
        assert_eq!(
            unasked,
            vec![RangeId(1), R5],
            "the variant is meant to answer ranges that opened no stream at all"
        );

        // And the property the issue is really about: on a node of one range the two
        // are the same answer, so no single-range scenario can tell them apart.
        let one = [R2];
        assert_eq!(
            acked_for(R2, &one, NodeVariants::correct()),
            acked_for(
                R2,
                &one,
                NodeVariants::of(&[NodeVariant::SnapshotAckToEveryCore])
            ),
            "with one range the fan-out is the correct route, which is why this \
             mutation needs a node of several"
        );
    }

    // ---- RAFT.md:209-212's bounds on the node, and the cap-wait they must not count.

    /// The four ranges of the check below, and the two slots they share.
    const FOUR: [RangeId; 4] = [RangeId(1), R2, RangeId(3), RangeId(4)];
    /// The receive cap: below the range count, which is where D-075 puts it and where
    /// §12's re-seed shape puts it on purpose.
    const SLOTS: usize = 2;
    /// The leader streaming to this node, one per range.
    const LEADER: ServerId = ServerId(7);
    /// How many chunks one stream carries here, and therefore how many rounds a stream
    /// that waits is made to wait. Long enough that the two ranges holding slots are
    /// still streaming while the two that wait spend a bound — **either** bound — so the
    /// check reads which bound was spent and not who finished first.
    ///
    /// It is written against [`CHUNK_RESENDS`] rather than as a number, and that is the
    /// whole point of the value. At 4 it sat one round *under* the resend bound, so a
    /// cap-wait that failed to clear the resend counter was still not given up here and
    /// the mutation went uncaught — which is exactly what the review found by planting
    /// it. Above the resend bound, the same mutation ends two of these four streams with
    /// `retake: false`, which is what it costs on a running node.
    // PROPOSED(D-090): a cap-wait that stopped clearing the resend counter is caught.
    const CHUNKS: usize = CHUNK_RESENDS as usize + 2;

    /// Where one stream of the check below ended.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Ended {
        /// Installed: the stream got its slot and ran to its last chunk.
        Installed,
        /// Given up, and whether its leader was told to take a fresh checkpoint.
        GaveUp {
            /// `true` is RAFT.md:210-212's "counts the checkpoint as unusable".
            retake: bool,
        },
    }

    /// One (range, sender) stream as its sender sees it.
    struct Stream {
        range: RangeId,
        /// The sender's own two counters, stepped by [`booked`] and by the resend the
        /// round below stands for — the node's arithmetic, not a copy of it.
        // PROPOSED(D-090): the bounds' arithmetic is a value a check can drive.
        counted: Counted,
        waits: u32,
        chunks: usize,
        ended: Option<Ended>,
    }

    /// A range's two key intervals: its Raft state under tenant 0, its user keys under
    /// tenant 2 (D-066).
    fn spans(range: RangeId) -> Vec<KeyRange<Bytes>> {
        let at = |tenant: u64, g: u64| {
            Bytes::copy_from_slice(&[tenant.to_be_bytes(), g.to_be_bytes()].concat())
        };
        let g = range.get();
        vec![at(0, g)..at(0, g + 1), at(2, g)..at(2, g + 1)]
    }

    /// Runs `ranges` streams into one node of `cap` slots, each stream sending one chunk
    /// per round, and says where each ended and how often it was made to wait.
    ///
    /// The receiver is the real planner — the cap, the queue and the slot granting are
    /// `Snapshots`' own — and the three halves this entry adds are the real functions:
    /// [`cap_status`] for the answer a cap-wait gets, [`step_for`] for what the sender
    /// does with an answer, and [`booked`] for what it then records. What the harness
    /// stands in for is the I/O between them and the clock that paces a resend.
    ///
    /// **Each round is one stream's chunk falling due**, so the round counts a resend
    /// exactly as `Task::due` counts one and gives the stream up on `CHUNK_RESENDS`
    /// exactly as `Task::due` gives it up. That is not decoration: it is what makes a
    /// cap-wait that fails to clear the resend counter show up here as the correct node
    /// giving streams up for *waiting*, which is the outcome this entry's design
    /// section rejects and which nothing in the tree could see before.
    fn run(
        ranges: &[RangeId],
        cap: usize,
        variants: NodeVariants,
    ) -> BTreeMap<RangeId, (Ended, u32)> {
        let mut plan = Snapshots::new("/n1", ServerId(9), cap, variants);
        for range in ranges {
            plan.host(*range, spans(*range));
        }
        let at = Identity {
            term: 4,
            last_index: 40,
            last_term: 4,
            take: TAKE,
        };
        let mut streams: Vec<Stream> = ranges
            .iter()
            .map(|range| Stream {
                range: *range,
                counted: Counted::default(),
                waits: 0,
                chunks: 0,
                ended: None,
            })
            .collect();
        // A bound on the harness itself, so a stream that neither lands nor gives up
        // fails this check rather than hanging it. Nothing correct comes near it.
        for _ in 0..1_000 {
            if streams.iter().all(|s| s.ended.is_some()) {
                break;
            }
            for stream in &mut streams {
                if stream.ended.is_some() {
                    continue;
                }
                // This round is this stream's chunk falling due, and a resend is what
                // `Task::due` counts and what it gives a stream up on. A stream whose
                // answers stop clearing the counter dies here, without a retake asked
                // for, because the checkpoint was never what was wrong.
                // PROPOSED(D-090): a cap-wait is counted against no give-up bound.
                stream.counted.resends += 1;
                if stream.counted.resends > CHUNK_RESENDS {
                    stream.ended = Some(Ended::GaveUp { retake: false });
                    continue;
                }
                let last = stream.chunks + 1 == CHUNKS;
                let landing = plan.on_chunk(stream.range, LEADER, at, 16, last, &ONCE);
                let status = match landing {
                    Landing::Staged { .. } => SnapshotStatus::More,
                    Landing::Waiting { .. } => cap_status(variants),
                    Landing::Restarted { .. } => SnapshotStatus::Restart,
                    Landing::Complete(_) => {
                        // The install's switch is made and the slot given back, which
                        // is `finish`'s job on the running node too.
                        plan.finish(stream.range, LEADER);
                        SnapshotStatus::Installed
                    }
                    Landing::Installed { .. } | Landing::NotHosted => {
                        panic!(
                            "{} landed {landing:?}, which this check does not build",
                            stream.range
                        )
                    }
                };
                let step = step_for(status, stream.counted.restarts, variants);
                stream.counted = booked(step, stream.counted);
                match step {
                    Step::Resume => stream.chunks += 1,
                    Step::Done => stream.ended = Some(Ended::Installed),
                    Step::Restart => stream.chunks = 0,
                    Step::Unusable => stream.ended = Some(Ended::GaveUp { retake: true }),
                    Step::Overlapped => {
                        panic!(
                            "{} was refused for overlap, which this check does not build",
                            stream.range
                        )
                    }
                    Step::Wait => {
                        // The chunk falls due on the resend timer and is asked again,
                        // and the ask is what takes the slot. Nothing is given up for
                        // waiting: the answer resets the resend counter, because a
                        // receiver that answers is not a receiver gone silent.
                        stream.waits += 1;
                    }
                }
            }
        }
        streams
            .iter()
            .map(|s| {
                let ended = s.ended.unwrap_or_else(|| {
                    panic!(
                        "{} neither installed nor gave up in a thousand rounds",
                        s.range
                    )
                });
                (s.range, (ended, s.waits))
            })
            .collect()
    }

    /// A stream waiting for a slot is not a stream whose checkpoint is unusable.
    ///
    /// Four ranges share two slots. Under the correct node the two that wait are told
    /// to *wait*, keep their place and install when a slot frees. Under the variant
    /// they are told to start over, which is what the node said before this entry, and
    /// RAFT.md:210-212's bound spends itself on them: at the third ask their leader
    /// throws away a checkpoint nothing was ever wrong with and takes a fresh one. On
    /// the running node that is not a permanent failure — the leader retakes and opens
    /// the stream again — which is worse than it reads here, because the cycle repeats
    /// for as long as the cap is contended, and the cap is contended by design.
    ///
    /// **A single-range world cannot catch it.** With one range there is no cap-wait to
    /// answer at all: the only sender that could contend the slot is a stale leader of
    /// that same range, and a chunk at a higher term displaces the assembly
    /// (`Snapshots::superseded`) rather than queueing behind it. The last clause below
    /// is that statement as a check — one range, one slot, and the two answers
    /// identical.
    // PROPOSED(D-090): a cap-wait is answered as a wait, not as a start-over.
    #[test]
    fn a_stream_waiting_for_a_slot_is_not_a_checkpoint_counted_unusable() {
        let correct = run(&FOUR, SLOTS, NodeVariants::correct());
        assert!(
            correct.values().all(|(end, _)| *end == Ended::Installed),
            "every range should install once a slot frees: {correct:?}"
        );
        // And the situation was reached: two ranges over two slots did wait, so the
        // clause above is not a green against a cap that was never contended.
        let waited = correct.values().filter(|(_, waits)| *waits > 0).count();
        assert_eq!(
            waited,
            FOUR.len() - SLOTS,
            "two of four ranges should have waited for a slot: {correct:?}"
        );

        // The pair: the conflation as it stood. The two ranges over the cap are given
        // up with a retake asked for, which is RAFT.md's answer to an unusable
        // checkpoint and the wrong answer to a busy receiver.
        let conflated = run(
            &FOUR,
            SLOTS,
            NodeVariants::of(&[NodeVariant::CapWaitIsAStartOver]),
        );
        let retaken = conflated
            .values()
            .filter(|(end, _)| *end == Ended::GaveUp { retake: true })
            .count();
        assert_eq!(
            retaken,
            FOUR.len() - SLOTS,
            "the variant is meant to count a cap-wait against the restart bound: \
             {conflated:?}"
        );

        // And the property this rests on, at its tightest: one range on a node of
        // **one** slot — the smallest cap there is — never waits either, because the
        // range's own stream takes the slot and the only sender that could contend it
        // is a stale leader the assembly displaces or the store's term refuses. The
        // variant and the correct node are the same node there, which is why four
        // ranges sharing one cap is what this mutation needs.
        let one = [R2];
        let waited = run(&one, 1, NodeVariants::correct());
        assert!(
            waited
                .values()
                .all(|(end, waits)| *end == Ended::Installed && *waits == 0),
            "one range on one slot should install without ever waiting: {waited:?}"
        );
        assert_eq!(
            waited,
            run(
                &one,
                1,
                NodeVariants::of(&[NodeVariant::CapWaitIsAStartOver])
            ),
            "with one range no chunk ever waits, so neither answer is ever sent"
        );
    }

    /// RAFT.md:210-212's restart bound, which the node did not have: a stream is
    /// restarted from its first byte twice, and the third such ask counts the
    /// checkpoint unusable.
    ///
    /// The variant is the node as it stood — nothing counted the restarts and every
    /// restart reset the resend counter, so neither bound was reachable for a stream
    /// that kept being told to start over. That is the shape of the livelock D-083
    /// found: 669 start-overs in a run, and no bound between it and forever.
    // PROPOSED(D-090): the node honours RAFT.md's restart bound.
    #[test]
    fn a_stream_restarted_twice_has_its_checkpoint_counted_unusable_at_the_third_ask() {
        let correct = NodeVariants::correct();
        assert_eq!(step_for(SnapshotStatus::Restart, 0, correct), Step::Restart);
        assert_eq!(step_for(SnapshotStatus::Restart, 1, correct), Step::Restart);
        assert_eq!(
            step_for(SnapshotStatus::Restart, 2, correct),
            Step::Unusable,
            "the third ask is the one RAFT.md:210-212 gives up on"
        );

        // The pair: unbounded. A receiver that answers `Restart` forever is answered
        // forever, which is the loop this bound exists to cut.
        let unbounded = NodeVariants::of(&[NodeVariant::RestartsNotCounted]);
        for restarts in [0, 1, 2, 3, 100, 669] {
            assert_eq!(
                step_for(SnapshotStatus::Restart, restarts, unbounded),
                Step::Restart,
                "the variant is meant to restart however many times it is asked"
            );
        }
    }

    /// A cap-wait is a wait however many restarts a stream has behind it: the two
    /// bounds do not share a counter.
    ///
    /// This is the half of the ruling that keeps the re-seed shape working. §12 sets
    /// the cap below the range count deliberately, so a stream that has restarted twice
    /// for an honest reason — its leader retook while it streamed — and then finds the
    /// cap full must still be told to wait, not counted out.
    // PROPOSED(D-090): a cap-wait is not counted against the restart bound.
    #[test]
    fn a_cap_wait_is_a_wait_whatever_the_stream_has_restarted() {
        let correct = NodeVariants::correct();
        for restarts in [0, 1, 2, 3, 100] {
            assert_eq!(
                step_for(SnapshotStatus::Waiting, restarts, correct),
                Step::Wait,
                "a stream with {restarts} restarts behind it is still only waiting"
            );
        }
        // And the answer the node sends for one, which is what makes the sender able to
        // tell the two apart at all.
        assert_eq!(cap_status(correct), SnapshotStatus::Waiting);
        assert_eq!(
            cap_status(NodeVariants::of(&[NodeVariant::CapWaitIsAStartOver])),
            SnapshotStatus::Restart,
            "the variant is meant to be the one answer the node had for both"
        );
    }

    /// The sender's two counters, which are what the two bounds are actually made of.
    ///
    /// [`step_for`] says what an answer *means*; this says what the node then
    /// *records*, and a check that drives only the first proves nothing about the
    /// second. The review of this entry found that gap by planting it: both lines
    /// below could be deleted with the entire workspace suite green in release.
    /// Deleting the reset makes the correct node give streams up for waiting — the
    /// outcome this entry's design section spends a section rejecting — and deleting
    /// the increment is `RestartsNotCounted` at the site the node actually runs, rather
    /// than inside the function the check above drives.
    // PROPOSED(D-090): the bounds' arithmetic is a value a check can drive.
    #[test]
    fn a_wait_clears_the_resend_counter_and_a_restart_is_the_only_step_that_counts_one() {
        // A stream one resend from the bound, with two restarts behind it.
        let spent = Counted {
            resends: CHUNK_RESENDS,
            restarts: 2,
        };

        // A cap-wait clears the resends and counts against nothing — whatever the
        // restarts, because the two bounds do not share a counter.
        assert_eq!(
            booked(Step::Wait, spent),
            Counted {
                resends: 0,
                restarts: 2
            },
            "a cap-wait must clear the resend counter and count against no bound"
        );

        // And it never runs out, which is the claim "counted against no give-up bound"
        // actually makes: a stream answered `Waiting` for ever, its chunk falling due
        // between each answer as `Task::due` makes it, never reaches either bound.
        let mut counted = Counted::default();
        for ask in 0..CHUNK_RESENDS * 100 {
            counted.resends += 1;
            counted = booked(Step::Wait, counted);
            assert!(
                counted.resends <= CHUNK_RESENDS,
                "ask {ask}: a waiting stream reached the resend bound at {counted:?}"
            );
        }
        assert_eq!(
            counted.restarts, 0,
            "a wait is counted against no give-up bound at all"
        );

        // A restart is counted, and starts its stream's resends afresh because the
        // chunk outstanding is a new one: the first byte again.
        assert_eq!(
            booked(Step::Restart, spent),
            Counted {
                resends: 0,
                restarts: 3
            },
            "a restart is the one step RAFT.md:210-212's bound counts"
        );
        // Any other answer clears the resends and counts nothing; a stream that has
        // ended carries its bookkeeping nowhere.
        assert_eq!(
            booked(Step::Resume, spent),
            Counted {
                resends: 0,
                restarts: 2
            }
        );
        assert_eq!(booked(Step::Done, spent), spent);
        assert_eq!(booked(Step::Unusable, spent), spent);

        // The two together are the bound, driven as the node drives them: three asks,
        // and the third is the one that gives the stream up.
        let mut counted = Counted::default();
        let correct = NodeVariants::correct();
        for expected in [Step::Restart, Step::Restart, Step::Unusable] {
            let step = step_for(SnapshotStatus::Restart, counted.restarts, correct);
            assert_eq!(step, expected, "at {counted:?}");
            counted = booked(step, counted);
        }
        assert_eq!(
            counted.restarts, STREAM_RESTARTS,
            "the bound is spent by exactly the restarts RAFT.md:210-212 allows"
        );
    }

    /// An overlap refusal leaves the restart count where it was, at any count, ends the
    /// stream, and on the wire is an `Overlaps` and not a start-over: the done-when of
    /// #177, where the refusal was a `Restart` that spent RAFT.md:210-212's bound, so
    /// that at the third refusal of a sound checkpoint the leader retook it.
    // D-110: the overlap rule's refusal is counted against no bound.
    #[test]
    fn an_overlap_refusal_ends_the_stream_and_leaves_the_restart_count_unchanged() {
        let correct = NodeVariants::correct();
        for restarts in 0..=STREAM_RESTARTS + 2 {
            assert_eq!(
                step_for(SnapshotStatus::Overlaps, restarts, correct),
                Step::Overlapped,
                "an overlap refusal after {restarts} restarts"
            );
            let counted = Counted {
                resends: 1,
                restarts,
            };
            assert_eq!(
                booked(Step::Overlapped, counted),
                counted,
                "an overlap refusal must count nothing against either bound"
            );
        }
        // The three refusals seed 595 of the correct node drew before D-110 (#177): as a
        // `Restart` the third spent the bound; as itself, none does.
        let mut counted = Counted::default();
        for _ in 0..3 {
            let step = step_for(SnapshotStatus::Overlaps, counted.restarts, correct);
            assert_ne!(step, Step::Unusable);
            counted = booked(step, counted);
        }
        assert_eq!(counted.restarts, 0);
        assert!(matches!(
            refusal(SnapshotStatus::Overlaps, 4, (40, 3, TAKE)),
            Message::InstallSnapshotResponse {
                status: SnapshotStatus::Overlaps,
                take: TAKE,
                ..
            }
        ));
    }

    /// The answer a cap-wait carries **on the wire**, which is the half of this entry a
    /// sender actually reads.
    ///
    /// [`cap_status`] chooses the status and [`refusal`] turns it into the message, and
    /// a check of the first alone leaves the second free to send `start_over` for a
    /// `Waiting` — `CapWaitIsAStartOver` reinstated one line further down, and
    /// invisible: [`snapshot::waiting`] has exactly one caller in the tree, the
    /// committed scenario answers no cap-wait at all, and the review planted exactly
    /// this with the whole suite green.
    // PROPOSED(D-090): the answer says which refusal it is, not only the trace.
    #[test]
    fn a_cap_wait_is_refused_with_a_waiting_answer_and_every_other_refusal_with_a_start_over() {
        const TERM: Term = 4;
        const AT: snapshot::Echoed = (40, 3, TAKE);
        let read = |message: Message| match message {
            Message::InstallSnapshotResponse {
                term,
                last_index,
                last_term,
                take: TAKE,
                status,
                ..
            } => (term, last_index, last_term, status),
            other => panic!("a refusal is an InstallSnapshotResponse of its take, not {other:?}"),
        };

        // The cap-wait, taken through the function that chooses the status: the two
        // halves joined, which is what the node does at `Landing::Waiting`.
        assert_eq!(
            read(refusal(cap_status(NodeVariants::correct()), TERM, AT)),
            (TERM, AT.0, AT.1, SnapshotStatus::Waiting),
            "a cap-wait must go out as `Waiting`, and carry the staged identity"
        );

        // The three refusals that are start-overs — a changed identity, staged bytes
        // the node could not use, a range it does not host — all carry `Restart`, which
        // is what RAFT.md:210-212's bound counts.
        assert_eq!(
            read(refusal(SnapshotStatus::Restart, TERM, AT)),
            (TERM, AT.0, AT.1, SnapshotStatus::Restart)
        );

        // The pair: under the variant the same site sends the one answer the node had
        // for both, so the sender cannot tell a busy receiver from a moved checkpoint.
        assert_eq!(
            read(refusal(
                cap_status(NodeVariants::of(&[NodeVariant::CapWaitIsAStartOver])),
                TERM,
                AT
            ))
            .3,
            SnapshotStatus::Restart,
            "the variant is meant to answer a cap-wait with a start-over"
        );
    }

    // --- The overlap rule (SHARD.md §5, Q27; D-110, #180's review) ---

    fn key(name: &str) -> Bytes {
        ananke_raft::apply::user_key(name.as_bytes())
    }

    /// A live descriptor of `range` over `[start, end)` at `generation`.
    fn described(range: RangeId, start: &str, end: &str, generation: u64) -> RangeDescriptor {
        RangeDescriptor {
            range,
            start: key(start),
            end: key(end),
            generation,
            voters: vec![ServerId(1), ServerId(2), ServerId(3)],
            state: ananke_env::RangeState::Live,
            since: 0,
        }
    }

    const R9: RangeId = RangeId(9);

    /// The fresh take after an overlap refusal's wait, decided by the checkpoint's
    /// generation (#180's review, B1 and N2). The decision was one expression in the
    /// task's loop, read by span, and no run of the tree computed anything but "no", so
    /// `||` planted as `&&` — the bug a split's left half meets, its start kept and its
    /// end moved — passed everything. Each case here is one that reading gets wrong.
    // D-110: the fresh take, read by the checkpoint's generation.
    #[test]
    fn a_refused_checkpoint_is_retaken_exactly_when_its_generation_is_not_the_ranges() {
        let before = described(R2, "k0", "k2", 1);
        let left = described(R2, "k0", "k1", 2);
        // The checkpoint the range holds now: streamed again as it is.
        assert!(!retake_after_overlap(Some(&left), Some(&left)));
        // A split's left half: the start kept, the end moved.
        assert!(retake_after_overlap(Some(&before), Some(&left)));
        // A span moved at both ends.
        assert!(retake_after_overlap(
            Some(&described(R2, "k1", "k2", 2)),
            Some(&described(R2, "k0", "k3", 4))
        ));
        // A split and then a merge back: the span is the checkpoint's again, at a
        // higher generation. The span reading streamed the pre-split checkpoint (N2).
        assert!(retake_after_overlap(
            Some(&before),
            Some(&described(R2, "k0", "k2", 3))
        ));
        // A checkpoint that cannot be read, and a range with no descriptor: nothing says
        // the checkpoint postdates either, and a wrong "no" streams it for ever.
        assert!(retake_after_overlap(None, Some(&left)));
        assert!(retake_after_overlap(Some(&left), None));
        assert!(retake_after_overlap(None, None));
        // A generation above the range's own is no checkpoint this replica took.
        assert!(retake_after_overlap(Some(&left), Some(&before)));
    }

    /// The overlap rule's one decision for both install paths (#180's review, B2): a
    /// snapshot is installed only where its span overlaps no other initialised replica
    /// on the node, a snapshot naming no span is refused on both, and the variant
    /// installs whatever its span overlaps and nothing else.
    // D-110: one decision for both install paths, failing closed.
    #[test]
    fn the_overlap_rule_admits_an_install_only_where_its_span_overlaps_no_other_replica() {
        let correct = RangeVariants::correct();
        let every = RangeVariants::of(&[RangeVariant::SnapshotOverlapsReplica]);
        let split: BTreeMap<RangeId, RangeDescriptor> = [
            (R2, described(R2, "k0", "k1", 2)),
            (R9, described(R9, "k1", "k2", 2)),
        ]
        .into_iter()
        .collect();
        let before = described(R2, "k0", "k2", 1);
        // An install that makes a replica, on a node that has left no range.
        let none = Marks::default();
        let made = Some(&none);
        // Onto a held replica: P's pre-split snapshot where R is initialised overlaps R;
        // P's post-split snapshot overlaps nothing but P itself, which it replaces.
        assert_eq!(
            admission(R2, Some(&before), &split, None, correct),
            Admission::Overlaps
        );
        assert_eq!(
            admission(R2, Some(&split[&R2]), &split, None, correct),
            Admission::Install
        );
        // Into a placeholder: R's snapshot where P still covers R's span, and R's where R
        // was created here meanwhile.
        let lagging: BTreeMap<RangeId, RangeDescriptor> =
            [(R2, before.clone())].into_iter().collect();
        assert_eq!(
            admission(R9, Some(&split[&R9]), &lagging, made, correct),
            Admission::Overlaps
        );
        assert_eq!(
            admission(R9, Some(&split[&R9]), &split, made, correct),
            Admission::Overlaps
        );
        assert_eq!(
            admission(R9, Some(&split[&R9]), &BTreeMap::new(), made, correct),
            Admission::Install
        );
        // No span named, or an empty or inverted one: refused on both paths, whatever the
        // variant (#185's review, NB4).
        let inverted = described(R2, "k2", "k0", 3);
        let empty = described(R9, "k1", "k1", 3);
        for variants in [correct, every] {
            assert_eq!(
                admission(R2, Some(&inverted), &split, None, variants),
                Admission::NoSpan
            );
            assert_eq!(
                admission(R9, Some(&empty), &lagging, made, variants),
                Admission::NoSpan
            );
            assert_eq!(
                admission(R2, None, &split, None, variants),
                Admission::NoSpan
            );
            assert_eq!(
                admission(R9, None, &lagging, made, variants),
                Admission::NoSpan
            );
        }
        // The variant installs over an overlap, and still refuses the same replica made
        // twice.
        assert_eq!(
            admission(R2, Some(&before), &split, None, every),
            Admission::Install
        );
        assert_eq!(
            admission(R9, Some(&split[&R9]), &lagging, made, every),
            Admission::Install
        );
        assert_eq!(
            admission(R9, Some(&split[&R9]), &split, made, every),
            Admission::Overlaps
        );
    }

    /// An install that makes a replica asks whether its node has left the range since
    /// (SHARD.md §7). A snapshot from below that generation is refused and one from it is not. A
    /// node that holds the range asks no mark, so the replica that is here is what the refusal
    /// names, and an install onto it is no question of the mark's. An outdated snapshot is called
    /// that where it overlaps another replica too, since no wait would make it one to install.
    // D-211
    #[test]
    fn an_install_that_makes_a_replica_asks_the_mark_and_one_onto_a_replica_does_not() {
        let correct = RangeVariants::correct();
        let below = RangeVariants::of(&[RangeVariant::ReturnsBelowRemoval]);
        let left = Mark {
            excluded_at: 4,
            term: 7,
            vote: None,
        };
        let marks = Marks::as_left(&[(R9, left)]);
        let at = |generation| described(R9, "k1", "k2", generation);
        let nothing = BTreeMap::new();
        let itself: BTreeMap<_, _> = [(R9, at(5))].into_iter().collect();
        let over = [(R2, described(R2, "k0", "k2", 1))].into_iter().collect();
        for (generation, held, into, variants, admitted) in [
            (3, &nothing, Some(&marks), correct, Admission::Outdated),
            (4, &nothing, Some(&marks), correct, Admission::Install),
            (5, &nothing, Some(&marks), correct, Admission::Install),
            (3, &nothing, Some(&marks), below, Admission::Install),
            (3, &itself, Some(&marks), correct, Admission::Overlaps),
            (3, &itself, None, correct, Admission::Install),
            (3, &over, Some(&marks), correct, Admission::Outdated),
            (4, &over, Some(&marks), correct, Admission::Overlaps),
        ] {
            assert_eq!(
                admission(R9, Some(&at(generation)), held, into, variants),
                admitted,
                "generation {generation}, holding {held:?}, under {variants}"
            );
        }
        assert_eq!(
            admission(R9, None, &nothing, Some(&marks), correct),
            Admission::NoSpan
        );
    }

    /// Runs `body` on one simulated node, and hands back its result and the trace.
    pub(crate) fn on_a_node<T, F>(
        body: impl FnOnce(ananke_env::sim::SimEnv) -> F + Send + 'static,
    ) -> (T, Vec<ananke_env::sim::TraceRecord>)
    where
        T: Send + 'static,
        F: std::future::Future<Output = T> + Send + 'static,
    {
        on_a_node_of(ananke_env::sim::SimConfig::new(3), body)
    }

    /// [`on_a_node`] on a disk whose every operation takes a millisecond or two, so that a
    /// switch takes tens of them and a task spawned beside it runs inside it.
    // PROPOSED(D-133)
    pub(crate) fn on_a_node_with_a_disk<T, F>(
        body: impl FnOnce(ananke_env::sim::SimEnv) -> F + Send + 'static,
    ) -> (T, Vec<ananke_env::sim::TraceRecord>)
    where
        T: Send + 'static,
        F: std::future::Future<Output = T> + Send + 'static,
    {
        let mut config = ananke_env::sim::SimConfig::new(3);
        config.fs.latency_min = Duration::from_millis(1);
        config.fs.latency_max = Duration::from_millis(2);
        on_a_node_of(config, body)
    }

    /// [`on_a_node`] under `config`.
    fn on_a_node_of<T, F>(
        config: ananke_env::sim::SimConfig,
        body: impl FnOnce(ananke_env::sim::SimEnv) -> F + Send + 'static,
    ) -> (T, Vec<ananke_env::sim::TraceRecord>)
    where
        T: Send + 'static,
        F: std::future::Future<Output = T> + Send + 'static,
    {
        let mut sim = ananke_env::sim::Sim::new(config);
        let node = sim.add_node();
        let env = sim.env(node);
        let out: Arc<std::sync::Mutex<Option<T>>> = Arc::default();
        env.clone().spawn("test", {
            let out = out.clone();
            async move {
                let value = body(env).await;
                *lock(&out) = Some(value);
            }
        });
        sim.run_for(Duration::from_secs(10));
        let value = lock(&out).take().expect("the body finished");
        (value, sim.trace())
    }

    /// The follower the directed tests stream from, and the socket its answers reach.
    pub(crate) const FOLLOWER: ServerId = ServerId(3);

    /// The stream of `range` from [`FOLLOWER`] to `task` ends at `at`, and its install waits for
    /// the `raft` task's repair. The directory its files are staged in, still empty.
    // D-220
    pub(crate) fn completed<E: Environment>(
        task: &mut Task<E>,
        range: RangeId,
        at: Identity,
    ) -> PathBuf {
        let Landing::Complete(install) = task.plan.on_chunk(range, FOLLOWER, at, 16, true, &ONCE)
        else {
            panic!("the stream completes");
        };
        let staged = install.source.clone();
        task.receiving.entry((range, FOLLOWER)).or_default().pending =
            Some((install, asker(FOLLOWER).sender));
        staged
    }

    /// `task` makes the install of `range` that [`completed`] left waiting, with the repair of a
    /// core at `term`. `beside` starts right behind the numbering of its switch.
    // D-216
    pub(crate) async fn finished_with<E: Environment>(
        task: &mut Task<E>,
        range: RangeId,
        term: Term,
        beside: impl std::future::Future<Output = ()> + Send + 'static,
    ) {
        *lock(&task.at_the_numbering) = Some(Box::pin(beside));
        let repair = Repair {
            term,
            ..r2_repair()
        };
        let decided = task.env.decision();
        task.finish(range, FOLLOWER, repair, decided).await;
    }

    /// A stream of `range` is taken as on a node that has no replica of it.
    // D-272
    pub(crate) fn takes_as_a_placeholder<E: Environment>(task: &mut Task<E>, range: RangeId) {
        task.host_as(range, true);
    }

    /// `task` makes the replica of `range` out of the stream that [`completed`] left at its end, or
    /// refuses it, or puts it aside until it has a core that it needs.
    // D-272
    pub(crate) async fn makes<E: Environment>(task: &mut Task<E>, range: RangeId) {
        let inbound = task.receiving.get_mut(&(range, FOLLOWER));
        let ended = inbound.and_then(|inbound| inbound.pending.take());
        let (install, _) = ended.expect("a stream has ended");
        let asker = asker(FOLLOWER);
        task.install_placeholder(range, asker, *install).await;
    }

    /// As [`completed`], for a stream that begins once more, and so in an empty directory.
    // D-272
    pub(crate) async fn completed_again<E: Environment>(
        task: &mut Task<E>,
        range: RangeId,
        at: Identity,
    ) -> PathBuf {
        let staged = completed(task, range, at);
        task.empty(&staged).await.expect("the directory is emptied");
        staged
    }

    /// The stream of `range` that [`completed`] left at its end names `open`, and the `raft` task hears
    /// that it has ended.
    // D-262
    pub(crate) fn ends_and_names<E: Environment>(
        task: &mut Task<E>,
        range: RangeId,
        open: Vec<OpenSplit>,
    ) {
        let inbound = task.receiving.get_mut(&(range, FOLLOWER));
        inbound.expect("a stream has ended").open = open;
        task.ready(range, FOLLOWER);
    }

    /// The sender of the stream of `range` asks again, as it does while a split goes first.
    // D-262
    pub(crate) fn asked_again<E: Environment>(task: &mut Task<E>, range: RangeId) {
        let inbound = task.receiving.get_mut(&(range, FOLLOWER));
        if inbound.is_some_and(|inbound| std::mem::take(&mut inbound.split_first)) {
            task.ready(range, FOLLOWER);
        }
    }

    /// `task` does the first of the jobs that wait. Whether there was one.
    // D-272
    pub(crate) async fn one_job<E: Environment>(task: &mut Task<E>) -> bool {
        let Some(job) = task.snaps.remove_first(|_| true) else {
            return false;
        };
        task.job(job).await;
        true
    }

    /// The ranges that `task` has streams of.
    // D-272
    pub(crate) fn streams_of<E: Environment>(task: &Task<E>) -> Vec<RangeId> {
        let staged = task.receiving.keys();
        staged.map(|(range, _)| *range).collect()
    }

    /// [`FOLLOWER`], which leads the range of `streamed` in `term`, has streamed it to `task`, whose
    /// node has no replica of it: the install that then refuses it or makes the replica.
    // D-255
    pub(crate) async fn placeholder_streamed<E: Environment>(
        task: &mut Task<E>,
        streamed: &RangeDescriptor,
        term: Term,
    ) {
        let range = streamed.range;
        let source = PathBuf::from(format!("/n1/staging-r{}-s3", range.get()));
        let env = task.env.clone();
        checkpoint_of(&env, range, 40, Some(streamed), &source).await;
        let install = Install {
            range,
            from: FOLLOWER,
            at: Identity {
                term,
                last_index: 40,
                last_term: 2,
                take: TAKE,
            },
            source,
            spans: vec![KeyPrefix::group(range.get()).span()],
            repair_in_switch: true,
            reopens_engine: false,
            adopted: false,
        };
        let asker = asker(FOLLOWER);
        task.install_placeholder(range, asker, install).await;
    }

    /// `task` is to delete the replica that `proof` is of. Whether it did.
    // D-255
    pub(crate) async fn collects<E: Environment>(
        task: &mut Task<E>,
        proof: crate::collection::RemovalProof,
    ) -> bool {
        let collected = task.collect(Collection::Proven(proof)).await;
        collected.expect("the engine stays up")
    }

    /// The socket a task built by [`task_on`] answers [`FOLLOWER`] on.
    type Follower<E> = Arc<<<E as Environment>::Net as Network>::Socket>;

    /// One node's `snapshot` task at `/n1`, holding `range`'s store, with `held` in the
    /// host's descriptors: what the overlap rule's directed tests drive. Its answers to
    /// [`FOLLOWER`] reach the socket handed back with it, so a test reads the status the
    /// task sent and not only the trace (#185's review, NB3).
    async fn task_on<E: Environment>(
        env: &E,
        range: RangeId,
        held: &[RangeDescriptor],
    ) -> (
        Task<E>,
        Arc<RaftStore<E>>,
        Queue<crate::server::Local>,
        Follower<E>,
    ) {
        let config = ananke_storage::EngineConfig::new(PathBuf::from("/n1"));
        task_at(env, config, 7000, range, held).await
    }

    /// [`task_on`], with its engine under `config` and its socket at `port`: the socket handed
    /// back is three ports above it. A test that needs both ends of a stream builds two.
    // D-226
    async fn task_at<E: Environment>(
        env: &E,
        config: ananke_storage::EngineConfig,
        port: u16,
        range: RangeId,
        held: &[RangeDescriptor],
    ) -> (
        Task<E>,
        Arc<RaftStore<E>>,
        Queue<crate::server::Local>,
        Follower<E>,
    ) {
        let prefix = KeyPrefix::group(range.get());
        let dir = config.dir.clone();
        let (store, _) = RaftStore::open_dir(env.clone(), config, prefix.clone())
            .await
            .expect("the store opens");
        let store = Arc::new(store);
        let here = |port: u16| SocketAddr::from(([10, 0, 0, 1], port));
        let sock = env.net().bind(here(port)).await.expect("a socket");
        let sock = Arc::new(Named::plain(env.clone(), sock));
        let at = here(port + 3);
        let follower = Arc::new(env.net().bind(at).await.expect("the follower's socket"));
        let stores = Arc::new(std::sync::Mutex::new(
            [(range, store.clone())].into_iter().collect(),
        ));
        let descriptors = Arc::new(std::sync::Mutex::new(
            held.iter().map(|held| (held.range, held.clone())).collect(),
        ));
        let mut plan = Snapshots::new(&dir, ServerId(1), 4, NodeVariants::correct());
        let span = held.iter().find(|held| held.range == range).map_or_else(
            || key("k0")..key("k9"),
            |held| held.start.clone()..held.end.clone(),
        );
        plan.host(range, vec![prefix.span(), span]);
        let local = Queue::new();
        let task = Task::new(
            env.clone(),
            ServerId(1),
            sock,
            [(FOLLOWER, at)].into_iter().collect(),
            stores,
            RaftConfig::default(),
            NodeVariants::correct(),
            dir,
            descriptors,
            Arc::default(),
            plan,
            local.clone(),
            Queue::new(),
            Arc::default(),
            store.clone(),
            false,
            RangeVariants::correct(),
            Arc::default(),
            Installing::default(),
        );
        (task, store, local, follower)
    }

    /// The status of the first snapshot answer `follower` receives within a second, if
    /// one arrives.
    async fn answered<E: Environment>(env: &E, follower: &Follower<E>) -> Option<SnapshotStatus> {
        let recv = std::pin::pin!(follower.recv());
        let timer = std::pin::pin!(env.clock().sleep(Duration::from_secs(1)));
        let Either::Left(Ok((_, frame))) = race(env, recv, timer).await else {
            return None;
        };
        crate::frame::decode(&frame)
            .ok()?
            .messages
            .into_iter()
            .find_map(|tagged| match tagged.frame.message {
                Message::InstallSnapshotResponse { status, take, .. } => {
                    // D-226: the sender drops an answer that names another take than its
                    // stream's, so a stream whose answers do not echo it never ends.
                    assert_eq!(take, TAKE, "{status:?} names the take of its chunk");
                    Some(status)
                }
                _ => None,
            })
    }

    /// The switch asks the collector's question of a proof again before it deletes anything. It
    /// takes one of a later generation than the replica's descriptor, and one of the same
    /// generation for a replica whose own descriptor leaves this node out. It refuses one of an
    /// earlier generation, and one of the same generation for a replica whose own descriptor
    /// names this node, and then what the replica holds stays as it was.
    // D-166
    #[test]
    fn a_collection_refuses_a_proof_behind_its_replica_or_that_its_replica_contradicts() {
        use crate::collection::{Candidate, QuietRanges, RemovalProof};

        let (named, left_out) = ([1, 2, 3], [2, 3, 4]);
        for (voters, excluded_at, collects) in [
            (named, 3, true),
            (named, 2, false),
            (named, 1, false),
            (left_out, 3, true),
            (left_out, 2, true),
            (left_out, 1, false),
        ] {
            let what = format!("voters {voters:?} at generation 2, a proof at {excluded_at}");
            let (_, trace) = on_a_node({
                let what = what.clone();
                move |env| async move {
                    let held = RangeDescriptor {
                        voters: voters.map(ServerId).to_vec(),
                        ..described(R2, "k0", "k9", 2)
                    };
                    let (mut task, store, _, _follower) =
                        task_on(&env, R2, std::slice::from_ref(&held)).await;
                    let mut writes = ananke_storage::WriteBatch::new();
                    writes.put(store.prefix().descriptor_key(), held.encode());
                    store.apply(1, writes).await.expect("an apply");
                    let last_contact = env.clock().now();
                    let quiet = QuietRanges::silent_since(R2, last_contact);
                    task.quiet = Some(Arc::new(std::sync::Mutex::new(quiet)));
                    let proof = RemovalProof {
                        excluded_at,
                        seq: 18,
                        open: Vec::new(),
                        heir: None,
                        candidate: Candidate {
                            descriptor: held.clone(),
                            node: ServerId(1),
                            incarnation: store.incarnation(),
                            last_contact,
                        },
                    };
                    let collected = task
                        .collect(Collection::Proven(proof))
                        .await
                        .expect("the engine stays up");
                    assert_eq!(collected, collects, "{what}");
                    let kept = (!collects).then_some(held);
                    assert_eq!(lock(&task.descriptors).get(&R2), kept.as_ref(), "{what}");
                    assert_eq!(lock(&task.stores).contains_key(&R2), !collects, "{what}");
                    let key = store.prefix().descriptor_key();
                    let stored = store.engine().get(&key).await.expect("a read");
                    assert_eq!(stored, kept.map(|held| held.encode()), "{what}");
                }
            });
            let removed = trace
                .iter()
                .filter(|record| matches!(record.event, TraceEvent::RangeRemoved { .. }))
                .count();
            assert_eq!(removed, usize::from(collects), "{what}");
        }
    }

    /// A node with a replica of R2 at generation 2, whose core stood in `promised` last, and
    /// the proof that the group left the node out at generation 4: what the tests of a removal
    /// and of what comes after it begin with.
    // D-211
    async fn out_at_four<E: Environment>(
        env: &E,
        promised: (Term, Option<ServerId>),
    ) -> (
        Task<E>,
        Follower<E>,
        crate::collection::RemovalProof,
        RangeDescriptor,
    ) {
        use crate::collection::{Candidate, QuietRanges, RemovalProof};

        let held = described(R2, "k0", "k9", 2);
        let (mut task, store, _, follower) = task_on(env, R2, std::slice::from_ref(&held)).await;
        let mut writes = ananke_storage::WriteBatch::new();
        writes.put(store.prefix().descriptor_key(), held.encode());
        store.apply(1, writes).await.expect("an apply");
        let hard = ananke_raft::core::Persist {
            term: promised.0,
            vote: promised.1,
            truncate_from: None,
            append: Vec::new(),
            config: None,
            compact_to: None,
            settled: false,
            votes_again: None,
        };
        store.persist(&hard).await.expect("a persist");
        let last_contact = env.clock().now();
        let quiet = QuietRanges::silent_since(R2, last_contact);
        task.quiet = Some(Arc::new(std::sync::Mutex::new(quiet)));
        let proof = RemovalProof {
            excluded_at: 4,
            seq: 18,
            open: Vec::new(),
            heir: None,
            candidate: Candidate {
                descriptor: held.clone(),
                node: ServerId(1),
                incarnation: store.incarnation(),
                last_contact,
            },
        };
        (task, follower, proof, held)
    }

    /// A node that collected its replica of R2 on an answer of generation 4 makes one again from
    /// a state of generation 4 or later, and from none before it. The replica that it deleted had
    /// applied generation 2, and that is not what counts. The new one goes on in the old one's
    /// term with its vote, unless the stream's term, 2 here, is later.
    ///
    /// The refusal is answered as an overlap, which the leader waits out and takes a new
    /// checkpoint after. The trace says which of the two it was. Each variant leaves out its own
    /// half of the rule and keeps the other.
    // D-211
    #[test]
    fn a_range_comes_back_to_a_node_only_at_or_above_its_removal() {
        let correct = RangeVariants::correct();
        let below = RangeVariants::of(&[RangeVariant::ReturnsBelowRemoval]);
        let streams = RangeVariants::of(&[RangeVariant::ReturnsInTheStreamsTerm]);
        let voted = |term| (term, Some(ServerId(3)));
        let outdated = (SnapshotStatus::Overlaps, None);
        let back = |term, vote| (SnapshotStatus::Installed, Some((term, vote)));
        let vote = Some(ServerId(3));
        for (streamed, variants, promised, answer) in [
            (2, correct, (1, None), outdated),
            (3, correct, (1, None), outdated),
            (4, correct, (1, None), back(2, None)),
            (5, correct, (1, None), back(2, None)),
            (4, correct, voted(1), back(2, None)),
            (4, correct, voted(2), back(2, vote)),
            (4, correct, (5, None), back(5, None)),
            (4, correct, voted(5), back(5, vote)),
            (2, below, voted(5), back(5, vote)),
            (4, streams, voted(5), back(2, None)),
            (2, streams, voted(5), outdated),
        ] {
            let what = format!(
                "a checkpoint of generation {streamed} under {variants}, after {promised:?}"
            );
            let ((answered, stands, left, staged), trace) = on_a_node(move |env| async move {
                let (mut task, follower, proof, held) = out_at_four(&env, promised).await;
                task.range_variants = variants;
                assert!(
                    task.collect(Collection::Proven(proof))
                        .await
                        .expect("the engine stays up")
                );
                let left: Vec<PathBuf> = env
                    .fs()
                    .read_dir(Path::new("/"))
                    .await
                    .expect("the engine's parent")
                    .into_iter()
                    .filter(|name| name.to_string_lossy().contains("dynamic"))
                    .collect();
                // A message of the range makes a placeholder of it.
                lock(&task.placeholders).insert(R2);
                task.host_as(R2, true);
                let source = PathBuf::from("/n1/staging-r2-s3");
                let at_streamed = RangeDescriptor {
                    generation: streamed,
                    ..held
                };
                checkpoint_of(&env, R2, 40, Some(&at_streamed), &source).await;
                let install = Install {
                    range: R2,
                    from: FOLLOWER,
                    at: Identity {
                        term: 2,
                        last_index: 40,
                        last_term: 2,
                        take: TAKE,
                    },
                    source: source.clone(),
                    spans: vec![KeyPrefix::group(R2.get()).span()],
                    repair_in_switch: true,
                    reopens_engine: false,
                    adopted: false,
                };
                task.install_placeholder(R2, asker(FOLLOWER), install).await;
                let stands = lock(&task.stores)
                    .get(&R2)
                    .map(|store| (store.term(), store.vote()));
                let staged = env
                    .fs()
                    .read_dir(&source)
                    .await
                    .is_ok_and(|l| !l.is_empty());
                (answered(&env, &follower).await, stands, left, staged)
            });
            assert_eq!((answered, stands), (Some(answer.0), answer.1), "{what}");
            assert!(!staged, "{what}: the staged bytes are gone");
            let (term, vote) = promised;
            let name = vote.map_or("none".to_owned(), |vote| vote.0.to_string());
            assert_eq!(
                left,
                [PathBuf::from(format!("n1-dynamic-r2-g4-t{term}-v{name}"))],
                "{what}: the mark"
            );
            let kept: Vec<_> = trace
                .iter()
                .filter_map(|record| match &record.event {
                    TraceEvent::RangeRemoved { kept, .. } => *kept,
                    _ => None,
                })
                .collect();
            assert_eq!(
                kept,
                [ananke_env::RemovalKept {
                    seq: 18,
                    excluded_at: 4,
                    term,
                    vote: vote.map(|vote| vote.0),
                }],
                "{what}: what the removal's event says is kept"
            );
            let refused: Vec<StartOver> = trace
                .iter()
                .filter_map(|record| match record.event {
                    TraceEvent::RaftSnapshotStartOver { reason, .. } => Some(reason),
                    _ => None,
                })
                .collect();
            let made = trace
                .iter()
                .filter(|record| matches!(record.event, TraceEvent::RangeCreated { .. }))
                .count();
            let expected = match answer.1 {
                None => (vec![StartOver::Outdated], 0),
                Some(_) => (Vec::new(), 1),
            };
            assert_eq!((refused, made), expected, "{what}");
        }
    }

    /// A replica never goes without its mark. A node that crashes inside a collection has the
    /// replica or the mark when it starts again, and mostly both or the mark alone: the mark is
    /// durable before the engine drops anything. On sixty seeds the crash lands before the mark,
    /// between the two and after the deletion.
    ///
    /// The trace says that the replica went exactly where it holds the deletion's
    /// `CurrentSwitched`, however long before the end of the clean-up the crash falls (D-167).
    // D-211, D-167
    #[test]
    fn a_crash_in_a_collection_never_leaves_a_deleted_replica_without_its_mark() {
        let mut seen: BTreeMap<(bool, bool), u64> = BTreeMap::new();
        for seed in 0..60 {
            let CollectedAndCrashed {
                held,
                marked,
                said,
                switched,
            } = collected_and_crashed(seed, RangeVariants::correct());
            assert!(
                held || marked,
                "seed {seed}: the replica is gone and nothing says that it was here"
            );
            assert_eq!(said, switched, "seed {seed}: the record and the switch");
            assert!(!said || !held, "seed {seed}: the replica said to be gone");
            *seen.entry((held, marked)).or_default() += 1;
        }
        println!("collected: (the replica is there, the mark is there) {seen:?}");
        for crash in [(true, false), (true, true), (false, true)] {
            assert!(
                seen.contains_key(&crash),
                "no crash landed at {crash:?}: {seen:?}"
            );
        }
    }

    /// What the node asked of a proof as it took the hold, this task asks again before it does
    /// anything, since the job waited for others. Its leader may have been heard after all, the
    /// replica of another range may stand in the span, the store may be another or gone, and
    /// another task may have the range. Then nothing is deleted and no mark is written. And the
    /// task says so. The node holds the replica's core from the proof on, and only this answer lets
    /// the core go on: without it the core would stay held for good.
    // D-166
    #[test]
    fn a_collection_that_deletes_nothing_says_so() {
        #[derive(Clone, Copy, Debug, PartialEq)]
        enum Since {
            Nothing,
            ALeaderWasHeard,
            AnotherRangeStandsThere,
            TheStoreIsAnother,
            TheStoreIsGone,
            AnotherTaskHasTheRange,
        }
        for since in [
            Since::Nothing,
            Since::ALeaderWasHeard,
            Since::AnotherRangeStandsThere,
            Since::TheStoreIsAnother,
            Since::TheStoreIsGone,
            Since::AnotherTaskHasTheRange,
        ] {
            let collects = since == Since::Nothing;
            let ((), trace) = on_a_node(move |env| async move {
                let (mut task, _follower, mut proof, _) = out_at_four(&env, (5, None)).await;
                let mut other = None;
                match since {
                    Since::Nothing => {}
                    Since::ALeaderWasHeard => {
                        let later = env.clock().now().checked_add(Duration::from_millis(1));
                        let quiet = task.quiet.as_ref().expect("a clock for each range");
                        lock(quiet).heard(R2, later.expect("a time"));
                    }
                    Since::AnotherRangeStandsThere => {
                        lock(&task.descriptors).insert(R9, described(R9, "k5", "k7", 3));
                    }
                    Since::TheStoreIsAnother => proof.candidate.incarnation += 1,
                    Since::TheStoreIsGone => {
                        lock(&task.stores).remove(&R2);
                    }
                    Since::AnotherTaskHasTheRange => other = task.switching.try_enter(R2),
                }
                task.job(SnapJob::Collect(Collection::Proven(proof))).await;
                drop(other);
                let told = task.local.remove_first(|local| {
                    matches!(local, crate::server::Local::CollectionFinished { range, .. } if *range == R2)
                });
                let Some(crate::server::Local::CollectionFinished { result, .. }) = told else {
                    panic!("{since:?}: no answer, so the core stays held");
                };
                let deleted = result.expect("the engine stays up");
                let marked = task.marks.of(R2).is_some();
                assert_eq!((deleted, marked), (collects, collects), "{since:?}");
            });
            let removed = trace
                .iter()
                .filter(|record| matches!(record.event, TraceEvent::RangeRemoved { .. }))
                .count();
            assert_eq!(removed, usize::from(collects), "{since:?}");
        }
    }

    /// The engine does one install or deletion at a time and refuses another meanwhile. A replica
    /// whose deletion it refuses stays whole, with its mark beside it. The task says that nothing
    /// was deleted, so the core goes on, and the next try deletes it. Where the switch of the
    /// deletion itself fails, nobody knows which state the disk holds, and the engine does no more
    /// work (D-054). Then the task answers with the error, which stops the node.
    // D-166
    #[test]
    fn a_deletion_that_the_engine_refuses_or_fails_never_counts_as_done() {
        #[derive(Clone, Copy, Debug, PartialEq)]
        enum Engine {
            DeletesElsewhere,
            CannotSwitch,
        }
        for engine in [Engine::DeletesElsewhere, Engine::CannotSwitch] {
            let ((), trace) = on_a_node_with_a_disk(move |env| async move {
                let (mut task, _follower, proof, held) = out_at_four(&env, (5, None)).await;
                let store = lock(&task.stores)[&R2].clone();
                let elsewhere = || store.engine().delete_range(key("x0")..key("x9"));
                let answer = |task: &Task<ananke_env::sim::SimEnv>| {
                    let told = task.local.remove_first(|local| {
                        matches!(local, crate::server::Local::CollectionFinished { range, .. } if *range == R2)
                    });
                    let Some(crate::server::Local::CollectionFinished { result, .. }) = told else {
                        panic!("{engine:?}: no answer, so the core stays held");
                    };
                    result
                };
                let whole = |task: &Task<ananke_env::sim::SimEnv>| {
                    lock(&task.stores).contains_key(&R2)
                        && lock(&task.descriptors).get(&R2) == Some(&held)
                };
                match engine {
                    Engine::DeletesElsewhere => {
                        let other = elsewhere();
                        task.job(SnapJob::Collect(Collection::Proven(proof.clone())))
                            .await;
                        let answered = env.clock().now();
                        let deleted = answer(&task).expect("the engine stays up");
                        assert!(!deleted, "the engine refused it");
                        other.await.expect("the other deletion");
                        assert!(env.clock().now() > answered, "the other one ran on");
                        assert!(whole(&task) && task.marks.of(R2).is_some());
                        let stored = store.engine().get(&store.prefix().descriptor_key()).await;
                        assert_eq!(stored.expect("a read"), Some(held.encode()));
                        task.job(SnapJob::Collect(Collection::Proven(proof))).await;
                        assert!(answer(&task).expect("the engine stays up"));
                        assert!(!whole(&task));
                    }
                    Engine::CannotSwitch => {
                        // One first, so that the next writes no manifest before its own.
                        elsewhere().await.expect("a deletion");
                        // A directory where the switch makes its file.
                        let in_the_way = Path::new("/n1/CURRENT.tmp");
                        let made = env.fs().create_dir_all(in_the_way).await;
                        made.expect("a directory");
                        task.job(SnapJob::Collect(Collection::Proven(proof))).await;
                        assert!(answer(&task).is_err(), "the node has to stop");
                        assert!(store.engine().quiesced() && whole(&task));
                    }
                }
            });
            if engine == Engine::DeletesElsewhere {
                let removed = trace
                    .iter()
                    .filter(|record| matches!(record.event, TraceEvent::RangeRemoved { .. }))
                    .count();
                assert_eq!(removed, 1, "the next try alone deletes it");
            }
        }
    }

    /// Under `RemovalNotDurable` a node says that its replica is gone, and a crash can bring the
    /// replica back. Its mark is beside it then.
    // D-167
    #[test]
    fn a_collection_that_is_not_synced_can_lose_the_removal_that_it_said() {
        let variants = RangeVariants::of(&[RangeVariant::RemovalNotDurable]);
        let (mut said, mut back) = (0, Vec::new());
        for seed in 0..60 {
            let run = collected_and_crashed(seed, variants);
            assert!(!run.switched, "seed {seed}: the variant switches nothing");
            if run.said {
                assert!(run.marked, "seed {seed}: the mark comes first");
                said += 1;
                back.extend(run.held.then_some(seed));
            }
        }
        println!(
            "RemovalNotDurable: {said} of 60 runs say that the replica is gone, and it is back at \
             the next start on {}: {back:?}",
            back.len()
        );
        assert!(!back.is_empty(), "no crash lost the unsynced deletion");
    }

    /// What a crash in or after a collection of R2 left: whether the next start finds the
    /// replica and its mark, whether the trace says that the replica is gone, and whether it
    /// holds the switch of a deletion.
    // D-167
    struct CollectedAndCrashed {
        held: bool,
        marked: bool,
        said: bool,
        switched: bool,
    }

    /// A node under `variants` with a replica of R2 at generation 2 collects it on an answer of
    /// generation 4 and crashes `2 * seed` milliseconds later or about that, on a disk whose
    /// operations take one or two milliseconds each. Then it starts again.
    // D-211, D-167
    fn collected_and_crashed(seed: u64, variants: RangeVariants) -> CollectedAndCrashed {
        let mut config = ananke_env::sim::SimConfig::new(seed);
        config.fs.latency_min = Duration::from_millis(1);
        config.fs.latency_max = Duration::from_millis(2);
        let mut sim = ananke_env::sim::Sim::new(config);
        let node = sim.add_node();
        let ready: Arc<std::sync::Mutex<bool>> = Arc::default();
        sim.env(node).spawn("collects", {
            let (env, ready) = (sim.env(node), ready.clone());
            async move {
                let (mut task, _, proof, _) = out_at_four(&env, (5, Some(ServerId(3)))).await;
                task.range_variants = variants;
                *lock(&ready) = true;
                env.clock().sleep(Duration::from_millis(5)).await;
                let _ = task.collect(Collection::Proven(proof)).await;
                std::future::pending::<()>().await;
            }
        });
        while !*lock(&ready) {
            sim.run_for(Duration::from_millis(1));
        }
        sim.run_for(Duration::from_millis(4 + seed * 2));
        sim.crash(node);
        sim.restart(node);
        let found: Arc<std::sync::Mutex<Option<(bool, bool)>>> = Arc::default();
        sim.env(node).spawn("starts again", {
            let (env, found) = (sim.env(node), found.clone());
            async move {
                let names = env
                    .fs()
                    .read_dir(Path::new("/"))
                    .await
                    .expect("a directory");
                let marked = names
                    .iter()
                    .any(|name| name.as_path() == Path::new("n1-dynamic-r2-g4-t5-v3"));
                let prefix = KeyPrefix::group(R2.get());
                let (store, _) = RaftStore::open_dir(
                    env.clone(),
                    ananke_storage::EngineConfig::new(PathBuf::from("/n1")),
                    prefix.clone(),
                )
                .await
                .expect("the store opens");
                let descriptor = store.engine().get(&prefix.descriptor_key()).await;
                let held = descriptor.expect("a read").is_some();
                *lock(&found) = Some((held, marked));
            }
        });
        sim.run_for(Duration::from_secs(5));
        let (held, marked) = lock(&found).expect("the node started again");
        let (mut deletes, mut switched, mut said) = (None, false, false);
        for record in sim.trace() {
            match record.event {
                TraceEvent::SpanInstalled {
                    manifest,
                    added,
                    repair: None,
                    ..
                } if added.is_empty() => deletes = Some(manifest),
                TraceEvent::CurrentSwitched { manifest } => {
                    switched |= deletes == Some(manifest);
                }
                TraceEvent::RangeRemoved { .. } => said = true,
                _ => {}
            }
        }
        CollectedAndCrashed {
            held,
            marked,
            said,
            switched,
        }
    }

    /// What a collection asks before it writes the mark it asks again after that: a file and its
    /// directory take the disk's time to become durable. A replica that heard its leader
    /// meanwhile stays, and so does one whose span another range's replica came to stand in. The
    /// mark stays beside it, and the replica's next removal raises it. A replica whose mark cannot
    /// be written stays too, and there is no mark then.
    // D-211
    #[test]
    fn a_collection_asks_again_after_the_mark_what_it_asked_before_it() {
        #[derive(Clone, Copy, Debug)]
        enum Meanwhile {
            Nothing,
            ALeaderIsHeard,
            AnotherRangeStandsThere,
            TheMarkHasNoDirectory,
        }
        let mark = |excluded_at| Mark {
            excluded_at,
            term: 5,
            vote: Some(ServerId(3)),
        };
        for (meanwhile, collects, marked) in [
            (Meanwhile::Nothing, true, true),
            (Meanwhile::ALeaderIsHeard, false, true),
            (Meanwhile::AnotherRangeStandsThere, false, true),
            (Meanwhile::TheMarkHasNoDirectory, false, false),
        ] {
            let what = format!("{meanwhile:?}");
            let (found, trace) = on_a_node_with_a_disk(move |env| async move {
                let (mut task, _follower, proof, held) =
                    out_at_four(&env, (5, Some(ServerId(3)))).await;
                let store = lock(&task.stores)[&R2].clone();
                let quiet = task.quiet.clone().expect("a clock for each range");
                let heard = {
                    let (env, quiet) = (env.clone(), quiet.clone());
                    let descriptors = task.descriptors.clone();
                    let heard: Arc<std::sync::Mutex<Option<ananke_env::Instant>>> = Arc::default();
                    let at = heard.clone();
                    env.clone().spawn("meanwhile", async move {
                        env.clock().sleep(Duration::from_micros(500)).await;
                        let now = env.clock().now();
                        match meanwhile {
                            Meanwhile::Nothing | Meanwhile::TheMarkHasNoDirectory => {}
                            Meanwhile::ALeaderIsHeard => lock(&quiet).heard(R2, now),
                            Meanwhile::AnotherRangeStandsThere => {
                                let beside = described(R9, "k5", "k7", 3);
                                lock(&descriptors).insert(R9, beside);
                            }
                        }
                        *lock(&at) = Some(now);
                    });
                    heard
                };
                let base = task.base_dir.clone();
                if let Meanwhile::TheMarkHasNoDirectory = meanwhile {
                    task.base_dir = PathBuf::from("/gone/n1");
                }
                let started = env.clock().now();
                let first = task
                    .collect(Collection::Proven(proof.clone()))
                    .await
                    .expect("the engine is up");
                task.base_dir = base;
                let between = lock(&heard).is_some_and(|at| at > started);
                let holds = |task: &Task<ananke_env::sim::SimEnv>| {
                    let table = lock(&task.descriptors).contains_key(&R2);
                    (
                        table && lock(&task.stores).contains_key(&R2),
                        task.marks.of(R2),
                    )
                };
                let after = holds(&task);
                let stored = store.engine().get(&store.prefix().descriptor_key()).await;
                let stored = stored.expect("a read") == Some(held.encode());
                // The leader falls silent again, or the other range's replica goes, and the range
                // answers a later question at a later generation.
                lock(&task.descriptors).remove(&R9);
                let mut later = proof;
                later.excluded_at = 6;
                if let (Meanwhile::ALeaderIsHeard, Some(at)) = (meanwhile, *lock(&heard)) {
                    later.candidate.last_contact = at;
                }
                let second = task
                    .collect(Collection::Proven(later))
                    .await
                    .expect("the engine is up");
                let names = env.fs().read_dir(Path::new("/")).await.expect("a listing");
                let marks: Vec<String> = names
                    .iter()
                    .map(|name| name.to_string_lossy().into_owned())
                    .filter(|name| name.contains("dynamic"))
                    .collect();
                (between, first, after, stored, second, holds(&task), marks)
            });
            let (between, first, after, stored, second, last, marks) = found;
            assert!(between || !marked, "{what}: while the mark is written");
            assert_eq!(first, collects, "{what}");
            assert_eq!(after, (!collects, marked.then(|| mark(4))), "{what}");
            assert_eq!(stored, !collects, "{what}: the engine's own descriptor");
            // The later question finds the replica that stayed, and nothing where it went.
            let at = if collects { 4 } else { 6 };
            assert_eq!(second, !collects, "{what}");
            assert_eq!(last, (false, Some(mark(at))), "{what}");
            assert_eq!(marks, [format!("n1-dynamic-r2-g{at}-t5-v3")], "{what}");
            let removed = trace
                .iter()
                .filter(|record| matches!(record.event, TraceEvent::RangeRemoved { .. }))
                .count();
            assert_eq!(removed, 1, "{what}");
        }
    }

    /// A checkpoint of `range`'s Raft state into `dir`, as a leader at `/leader` holds it
    /// at `index`: its snapshot record and, where given, its descriptor.
    pub(crate) async fn checkpoint_of<E: Environment>(
        env: &E,
        range: RangeId,
        index: Index,
        descriptor: Option<&RangeDescriptor>,
        dir: &Path,
    ) {
        checkpoint_with(env, range, index, descriptor, &[], dir).await;
    }

    /// [`checkpoint_of`], over the descriptor's span too where `user` names keys to put
    /// in it: what a take of a range holding those keys leaves.
    // D-128
    async fn checkpoint_with<E: Environment>(
        env: &E,
        range: RangeId,
        index: Index,
        descriptor: Option<&RangeDescriptor>,
        user: &[&str],
        dir: &Path,
    ) {
        let voters = Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)]);
        checkpoint_naming(env, range, index, descriptor, user, voters, dir).await;
    }

    /// [`checkpoint_with`], of a range whose configuration is `voters`.
    // D-223: a configuration carries its voters' addresses.
    async fn checkpoint_naming<E: Environment>(
        env: &E,
        range: RangeId,
        index: Index,
        descriptor: Option<&RangeDescriptor>,
        user: &[&str],
        voters: Configuration,
        dir: &Path,
    ) {
        let prefix = KeyPrefix::group(range.get());
        let (leader, _) = RaftStore::open_dir(
            env.clone(),
            ananke_storage::EngineConfig::new(PathBuf::from("/leader")),
            prefix.clone(),
        )
        .await
        .expect("the leader's store opens");
        let mut batch = ananke_storage::WriteBatch::new();
        if let Some(descriptor) = descriptor {
            batch.put(prefix.descriptor_key(), descriptor.encode());
        } else {
            batch.delete(prefix.descriptor_key());
        }
        for name in user {
            batch.put(key(name), Bytes::from_static(b"v"));
        }
        leader
            .engine()
            .write(batch, true)
            .await
            .expect("the descriptor");
        leader
            .record_snapshot(&ananke_raft::store::SnapshotRecord {
                last_index: index,
                last_term: 2,
                config: voters,
                dir: String::new(),
                taken: true,
                take: 1,
            })
            .await
            .expect("the record");
        let span = prefix.span();
        let mut spans = vec![&span.start[..]..&span.end[..]];
        if let (false, Some(descriptor)) = (user.is_empty(), descriptor) {
            spans.push(&descriptor.start[..]..&descriptor.end[..]);
        }
        leader
            .engine()
            .checkpoint_spans(&spans, dir)
            .await
            .expect("the checkpoint");
    }

    /// A resent chunk of `R2`'s stream from [`FOLLOWER`]'s side at (2, 30, 2): what a
    /// sender puts on the wire while it waits on that stream's install.
    // PROPOSED(D-127)
    fn resent_last_chunk() -> Message {
        Message::InstallSnapshot {
            term: 2,
            last_index: 30,
            last_term: 2,
            take: TAKE,
            open: Bytes::new(),
            file: Bytes::from_static(b"CURRENT"),
            offset: 0,
            total: 16,
            done: true,
            data: Bytes::from(vec![0u8; 16]),
        }
    }

    /// #120's first silence, through the task's chunk path: a chunk of a stream whose
    /// install is pending — staged whole, its range held for the repair — is answered
    /// `Waiting`, which clears its sender's resend count (`booked`). Before D-127 it was
    /// answered nothing, and the sender, which cannot tell that from a lost chunk, gave
    /// the stream up on `CHUNK_RESENDS` while the install it waited on was being made.
    /// `SilentWhileInstalling` is that node: nothing reaches the follower under it.
    // PROPOSED(D-127): a stream whose install is pending is answered `Waiting`.
    #[test]
    fn a_chunk_of_a_stream_whose_install_is_pending_is_answered_waiting() {
        let heard = |variants: NodeVariants| {
            on_a_node(move |env| async move {
                let (mut task, _store, _local, follower) = task_on(&env, R2, &[]).await;
                task.variants = variants;
                let at = Identity {
                    term: 2,
                    last_index: 30,
                    last_term: 2,
                    take: TAKE,
                };
                let Landing::Complete(install) =
                    task.plan.on_chunk(R2, FOLLOWER, at, 16, true, &ONCE)
                else {
                    panic!("the stream completes");
                };
                task.receiving.entry((R2, FOLLOWER)).or_default().pending =
                    Some((install, asker(FOLLOWER).sender));
                task.chunk(R2, asker(FOLLOWER), resent_last_chunk()).await;
                answered(&env, &follower).await
            })
            .0
        };
        assert_eq!(
            heard(NodeVariants::correct()),
            Some(SnapshotStatus::Waiting),
            "a chunk of a stream whose install is pending is answered, `Waiting`"
        );
        assert_eq!(
            heard(NodeVariants::of(&[NodeVariant::SilentWhileInstalling])),
            None,
            "under `SilentWhileInstalling` it is answered nothing, the node before D-127"
        );
    }

    /// The order of events that a merge could bring. An install of R has passed its questions, and
    /// before it has R's hold, the range on the left takes R in. The install asks again under the
    /// hold and is given up, so R does not come back beside the range that has its keys. Either of
    /// the two questions is enough where the other sees nothing: R's replica is another one now, or
    /// its neighbour has grown over the snapshot's span.
    // D-260: a finished install asks again under its hold.
    #[test]
    fn an_install_whose_range_changed_before_its_switch_is_given_up() {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        enum Meanwhile {
            Nothing,
            TakenIn,
            MadeAnew,
            NeighbourGrew,
        }
        let ended = |meanwhile: Meanwhile| {
            let (ended, _) = on_a_node(move |env| async move {
                let own = described(R2, "k2", "k4", 1);
                let held = [described(R9, "k0", "k2", 1), own.clone()];
                let (mut task, store, local, follower) = task_on(&env, R2, &held).await;
                let at = Identity {
                    term: 2,
                    last_index: 30,
                    last_term: 2,
                    take: TAKE,
                };
                let staged = completed(&mut task, R2, at);
                checkpoint_of(&env, R2, 30, Some(&own), &staged).await;
                let sibling = store.open_sibling(KeyPrefix::group(R2.get())).await;
                let another = Arc::new(sibling.expect("it opens").0);
                let (stores, descriptors) = (task.stores.clone(), task.descriptors.clone());
                *lock(&task.at_the_switch) = Some(Box::pin(async move {
                    let grown = described(R9, "k0", "k4", 2);
                    match meanwhile {
                        Meanwhile::Nothing => {}
                        Meanwhile::TakenIn => {
                            lock(&stores).remove(&R2);
                            lock(&descriptors).remove(&R2);
                            lock(&descriptors).insert(R9, grown);
                        }
                        Meanwhile::MadeAnew => {
                            lock(&stores).insert(R2, another);
                        }
                        Meanwhile::NeighbourGrew => {
                            lock(&descriptors).insert(R9, grown);
                        }
                    }
                }));
                task.finish(R2, FOLLOWER, r2_repair(), env.decision()).await;
                assert!(
                    !task.switching.holds(R2) || meanwhile == Meanwhile::Nothing,
                    "{meanwhile:?}: an install that is given up holds its range no longer"
                );
                let switched = match local.remove_first(|_| true) {
                    Some(crate::server::Local::Snapshot(SnapAnswer::Switched { .. })) => true,
                    Some(crate::server::Local::Snapshot(SnapAnswer::Abandoned { .. })) => false,
                    _ => panic!("the install says how it ended"),
                };
                (switched, answered(&env, &follower).await)
            });
            ended
        };
        let installed = ended(Meanwhile::Nothing);
        assert!(installed.0 && installed.1 != Some(SnapshotStatus::Overlaps));
        for meanwhile in [
            Meanwhile::TakenIn,
            Meanwhile::MadeAnew,
            Meanwhile::NeighbourGrew,
        ] {
            assert_eq!(
                ended(meanwhile),
                (false, Some(SnapshotStatus::Overlaps)),
                "{meanwhile:?}: the install is given up, and its sender streams again"
            );
        }
    }

    /// Between the two halves of what follows a merge's batch. The `apply` task has the batch
    /// durable and R out of the tables, and the `snapshot` task has not come to its own part. A
    /// chunk of R that comes now begins nothing and is answered by nobody, as on any node that has
    /// no replica of the range. Then the task lets go of the stream that it was receiving and
    /// empties what that had staged, and of the one that it was sending with the checkpoint that it
    /// was read from. Only then the `raft` task hears the word that ends the hold of R's core, on
    /// which it could take the range for one that it does not know.
    ///
    /// R has a split of its own open here, and what R came out of has R's. The first leaves the table
    /// with R. The second closes with the word, in the table and on the disk: no entry of R's comes
    /// any more that would close it, and a range with an open split does not merge.
    // D-260: one way to take a replica off a node.
    // D-262: and one way for its split to close.
    #[test]
    fn a_range_that_a_merge_took_in_is_let_go_whole_before_the_word_for_its_core() {
        let files = |env: ananke_env::sim::SimEnv, dir: &'static str| async move {
            let names = env.fs().read_dir(Path::new(dir)).await;
            names.map_or(0, |names| names.len())
        };
        let staged = move |env| files(env, "/n1/staging-r2-s3");
        let sent = move |env| files(env, "/n1/snap-r2-30-1");
        let chunk = |take| Message::InstallSnapshot {
            term: 2,
            last_index: 30,
            last_term: 2,
            take,
            open: Bytes::new(),
            file: Bytes::from_static(b"CURRENT"),
            offset: 0,
            total: 8,
            done: false,
            data: Bytes::from_static(b"MANI"),
        };
        on_a_node_with_a_disk(move |env| async move {
            let own = described(R2, "k2", "k4", 1);
            let (mut task, store, local, follower) = task_on(&env, R2, &[own]).await;
            task.chunk(R2, asker(FOLLOWER), chunk(TAKE)).await;
            assert!(answered(&env, &follower).await.is_some());
            assert_eq!(staged(env.clone()).await, 1, "a stream of R under way");

            // This node sends R to another server too, and waits to stream to a third.
            let version = PathBuf::from("/n1/snap-r2-30-1");
            checkpoint_of(&env, R2, 30, Some(&described(R2, "k2", "k4", 1)), &version).await;
            let format = ananke_raft::format::write_checkpoint_record(&env, &version).await;
            format.expect("the version's format record");
            task.open(R2, ServerId(2), 30, 2).await;
            assert!(task.sending.contains_key(&(R2, ServerId(2))), "it opens");
            let due = env.clock().now() + Duration::from_secs(60);
            let wait = Overlapped { due, version };
            task.overlapped.insert((R2, ServerId(4)), wait);
            let at = crate::server::Applied {
                index: 30,
                term: 2,
                config: Configuration::of(&[ServerId(1), ServerId(2), FOLLOWER]),
            };
            lock(&task.applied).insert(R2, at);
            lock(&task.placeholders).insert(R2);
            let parent = store.open_sibling(KeyPrefix::group(R9.get())).await;
            let parent = Arc::new(parent.expect("it opens").0);
            lock(&task.stores).insert(R9, parent.clone());
            let split = |right, index| OpenSplit {
                right,
                index,
                term: 1,
            };
            let made_r = vec![split(R2, 20)];
            for (of, range, open) in [
                (&parent, R9, made_r.clone()),
                (&store, R2, vec![split(RangeId(7), 25)]),
            ] {
                let mut batch = ananke_storage::WriteBatch::new();
                open_splits::record_into(of.prefix(), &open, &mut batch);
                of.engine().write(batch, true).await.expect("on record");
                task.switching.open.set(range, open);
            }

            // What the merge's apply does, in its order.
            let hold = task.switching.try_enter(R2).expect("nobody has R");
            let mark = Mark {
                excluded_at: crate::collection::NEVER,
                term: 2,
                vote: None,
            };
            let (dir, variants) = (task.base_dir.clone(), RangeVariants::correct());
            let raised = task.marks.raise(&env, &dir, R2, mark, variants).await;
            raised.expect("the mark is durable");
            let span = Bytes::from_static(b"k2")..Bytes::from_static(b"k4");
            let batch = store
                .engine()
                .delete_ranges(vec![store.prefix().span(), span]);
            batch.await.expect("the batch is durable");
            leave_the_tables(
                R2,
                &task.stores,
                &task.descriptors,
                &task.applied,
                &task.placeholders,
                &task.switching.open,
            );
            drop(hold);
            assert!(
                !lock(&task.stores).contains_key(&R2)
                    && !lock(&task.descriptors).contains_key(&R2)
                    && !lock(&task.applied).contains_key(&R2)
                    && !lock(&task.placeholders).contains(&R2)
                    && task.switching.open.of(R2).is_empty(),
                "a table still has R"
            );
            assert_eq!(task.switching.open.of(R9), made_r, "not closed yet");

            task.chunk(R2, asker(FOLLOWER), chunk(TAKE + 1)).await;
            assert_eq!(staged(env.clone()).await, 1, "a chunk in between");
            assert_eq!(answered(&env, &follower).await, None, "and no answer");
            assert!(local.remove_first(|_| true).is_none(), "and no word yet");

            let heard = Queue::new();
            env.spawn("raft", {
                let (env, local, heard) = (env.clone(), local.clone(), heard.clone());
                async move {
                    let word = local.pop().await;
                    let left = (staged(env.clone()).await, sent(env).await);
                    heard.push((word, left));
                }
            });
            task.job(SnapJob::TakenIn(R2)).await;
            let (word, left) = heard.pop().await.expect("the raft task hears");
            assert!(matches!(
                word,
                Some(crate::server::Local::MergeFinished {
                    range: R2,
                    result: Ok(true)
                })
            ));
            assert_eq!(left, (0, 0), "what the streams staged and read was gone");
            assert_eq!(task.switching.open.of(R9), [], "R has ended");
            let recorded = open_splits::recorded(&parent).await;
            assert_eq!(recorded.expect("a record that reads"), []);
            assert!(task.receiving.is_empty() && task.stagings.of(R2).is_empty());
            assert!(
                task.sending.is_empty() && task.deadline().is_none(),
                "no chunk of R falls due any more, and no wait to send one"
            );

            // R's leader, where the merge has not applied, writes again. No placeholder is made for
            // it (`ServerHost::unheld`), and one that were there would stage nothing.
            for by_hand in [false, true] {
                if by_hand {
                    lock(&task.placeholders).insert(R2);
                }
                task.chunk(R2, asker(FOLLOWER), chunk(TAKE + 2)).await;
                assert_eq!(staged(env.clone()).await, 0, "a chunk after the word");
                assert!(task.receiving.is_empty(), "it began no stream");
                assert_eq!(answered(&env, &follower).await, None, "and no answer");
            }
        });
    }

    /// #120's second silence: the task answers nothing while it makes an install, so it
    /// marks one as being made for the node's `net` task, from the top of `finish` until
    /// it returns, and the `net` task answers a chunk that arrives meanwhile with
    /// [`queued`] — `Waiting`, at the chunk's own identity, framed for its range. Planted
    /// away, the mark in `finish` is false at the switch here, and the one in
    /// `install_placeholder` is what `sim/install.rs`'s check of no stream given up
    /// reads, since every install there is a placeholder's.
    // PROPOSED(D-127): the node answers a chunk while its `snapshot` task is installing.
    #[test]
    fn an_install_is_marked_while_it_is_made_and_a_chunk_meanwhile_is_answered_waiting() {
        let ((before, during, after), _) = on_a_node(|env| async move {
            let parent = described(R2, "k0", "k2", 1);
            let (mut task, _store, _local, _follower) =
                task_on(&env, R2, std::slice::from_ref(&parent)).await;
            let at = Identity {
                term: 2,
                last_index: 30,
                last_term: 2,
                take: TAKE,
            };
            let Landing::Complete(install) = task.plan.on_chunk(R2, FOLLOWER, at, 16, true, &ONCE)
            else {
                panic!("the stream completes");
            };
            checkpoint_of(&env, R2, 30, Some(&parent), &install.source).await;
            task.receiving.entry((R2, FOLLOWER)).or_default().pending =
                Some((install, asker(FOLLOWER).sender));
            let installing = task.installing.clone();
            let before = installing.now();
            let seen = Arc::new(AtomicBool::new(false));
            *lock(&task.at_the_switch) = Some(Box::pin({
                let installing = installing.clone();
                let seen = seen.clone();
                async move { seen.store(installing.now(), Ordering::SeqCst) }
            }));
            task.finish(R2, FOLLOWER, r2_repair(), env.decision()).await;
            (before, seen.load(Ordering::SeqCst), installing.now())
        });
        assert!(!before, "nothing is marked before the install");
        assert!(
            during,
            "an install is marked while it is made: the switch saw no mark"
        );
        assert!(!after, "and the mark goes with it");
        let frame = queued(ServerId(1), R2, &resent_last_chunk(), MAX_FRAME_LEN)
            .expect("a chunk is answered");
        let decoded = crate::frame::decode(&frame).expect("one frame");
        let [tagged] = &decoded.messages[..] else {
            panic!("one message in the frame");
        };
        assert_eq!((tagged.range, tagged.frame.from), (R2, ServerId(1)));
        assert!(
            matches!(
                tagged.frame.message,
                Message::InstallSnapshotResponse {
                    status: SnapshotStatus::Waiting,
                    last_index: 30,
                    last_term: 2,
                    take: TAKE,
                    ..
                }
            ),
            "the `net` task's answer is `Waiting` at the chunk's identity, not {:?}",
            tagged.frame.message
        );
        assert!(
            queued(
                ServerId(1),
                R2,
                &snapshot::waiting(2, (30, 2, TAKE)),
                MAX_FRAME_LEN
            )
            .is_none(),
            "an answer is not a chunk, and is not answered"
        );
    }

    /// A chunk whose sender this node has no route to is taken as any other, and its answer
    /// goes back to the address its frame came from (SHARD.md §5; D-230), in a frame that names
    /// the sender. At a receive cap of two, the first chunks of two such streams take both
    /// slots and are answered, and range 0 is asked for each leader's address. The stream that
    /// has a route waits for a slot, as beside any two that run, and is answered over its route.
    ///
    /// Under `UnroutedAnswerDropped`, the node before D-230, neither takes a slot: nothing could
    /// answer it, so nothing would end it here (D-180). Both chunks are dropped and counted, and
    /// the one with a route is taken.
    ///
    /// The two are streams to placeholders, which this node's own rejections draw, and then
    /// streams to replicas that it holds.
    // D-180
    // D-230: an answer without a route goes back to its request's sender.
    #[test]
    fn streams_without_a_route_are_answered_where_their_chunks_came_from() {
        /// The two streams this node has no route for: the range of each, and its leader.
        const UNROUTED: [(RangeId, ServerId); 2] =
            [(RangeId(8), ServerId(4)), (RangeId(9), ServerId(5))];
        /// The slots that the two hold, the slots once the one with a route has asked, what that
        /// one was answered, the chunks dropped, and the lookups made.
        type Seen = (usize, usize, Option<SnapshotStatus>, usize, usize);
        let run = |ranges: RangeVariants, replicas: bool| -> (Seen, Vec<(SocketAddr, u64)>) {
            let variants = NodeVariants::correct();
            let (seen, trace) = on_a_node(move |env| async move {
                let (mut task, store, _local, follower) = task_on(&env, R2, &[]).await;
                let spans = task.plan.hosted_at(R2).expect("hosted").to_vec();
                task.plan = Snapshots::new("/n1", ServerId(1), 2, variants);
                task.plan.host(R2, spans);
                task.range_variants = ranges;
                let lookups = Queue::new();
                let (lookup, _answers) =
                    crate::registry::PeerLookup::new(lookups.clone(), Duration::from_secs(1));
                task.peer_lookup = Some(lookup);
                let first_chunk = Message::InstallSnapshot {
                    term: 2,
                    last_index: 30,
                    last_term: 2,
                    take: TAKE,
                    open: Bytes::new(),
                    file: Bytes::from_static(b"CURRENT"),
                    offset: 0,
                    total: 16,
                    done: false,
                    data: Bytes::from_static(b"first"),
                };
                for (range, leader) in UNROUTED {
                    if replicas {
                        let prefix = KeyPrefix::group(range.get());
                        let (replica, _) = store
                            .open_sibling(prefix.clone())
                            .await
                            .expect("the replica's store opens");
                        lock(&task.stores).insert(range, Arc::new(replica));
                        task.plan.host(range, vec![prefix.span()]);
                    } else {
                        lock(&task.placeholders).insert(range);
                    }
                    task.chunk(range, asker(leader), first_chunk.clone()).await;
                }
                let held = task.plan.meters().receiving;
                task.chunk(R2, asker(FOLLOWER), first_chunk).await;
                let reply = answered(&env, &follower).await;
                let meters = task.plan.meters();
                let asked = lookups.count(|job| {
                    matches!(job, crate::server::MetaJob::LookupNode(node)
                        if UNROUTED.iter().any(|(_, leader)| leader == node))
                });
                (held, meters.receiving, reply, meters.unrouted, asked)
            });
            let sent = trace.iter().filter_map(|record| match &record.event {
                TraceEvent::MessageSent { to, payload, .. } => Some((*to, payload)),
                _ => None,
            });
            // Whom each frame that names a server is for, and where it went.
            let back = sent.filter_map(|(at, payload)| {
                let decoded = crate::frame::decode(payload.bytes()).ok()?;
                let to = decoded.to?;
                let [answer] = &decoded.messages[..] else {
                    panic!("one answer to one chunk: {decoded:?}");
                };
                assert!(
                    matches!(
                        answer.frame.message,
                        Message::InstallSnapshotResponse {
                            status: SnapshotStatus::More,
                            ..
                        }
                    ),
                    "{answer:?}"
                );
                Some((at, to.0))
            });
            (seen, back.collect())
        };
        let two = UNROUTED.map(|(_, leader)| (asker(leader).sender, leader.0));
        for replicas in [false, true] {
            assert_eq!(
                run(RangeVariants::correct(), replicas),
                ((2, 2, Some(SnapshotStatus::Waiting), 0, 2), two.to_vec()),
                "streams to replicas the node holds: {replicas}"
            );
            assert_eq!(
                run(
                    RangeVariants::of(&[RangeVariant::UnroutedAnswerDropped]),
                    replicas
                ),
                ((0, 1, Some(SnapshotStatus::More), 2, 2), Vec::new()),
                "the node before D-230, streams to replicas the node holds: {replicas}"
            );
        }
    }

    /// The answers to chunks that the task sent back, all for `to`: where each went, and what it
    /// says.
    // D-230: an answer without a route goes back to its request's sender.
    fn sent_back(
        trace: &[ananke_env::sim::TraceRecord],
        to: ServerId,
    ) -> Vec<(SocketAddr, SnapshotStatus)> {
        trace
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::MessageSent { to, payload, .. } => Some((*to, payload)),
                _ => None,
            })
            .filter_map(|(at, payload)| {
                let decoded = crate::frame::decode(payload.bytes()).ok()?;
                assert_eq!(decoded.to, Some(to), "no route names that server");
                match &decoded.messages[..] {
                    [answer] => match answer.frame.message {
                        Message::InstallSnapshotResponse { status, .. } => Some((at, status)),
                        _ => None,
                    },
                    _ => None,
                }
            })
            .collect()
    }

    /// The answer that an install waits with is the completing chunk's, and it goes back to
    /// that chunk's sender, whatever chunk comes meanwhile and from where (D-230). The sender's
    /// server started again at another address while the install was pending, and its resend is
    /// answered there.
    // D-230: an answer without a route goes back to its request's sender.
    #[test]
    fn a_pending_installs_answer_goes_back_to_the_chunk_that_completed_it() {
        const FROM: ServerId = ServerId(4);
        let ((), trace) = on_a_node(|env| async move {
            let (mut task, _store, _local, _follower) = task_on(&env, R2, &[]).await;
            let at = Identity {
                term: 2,
                last_index: 30,
                last_term: 2,
                take: TAKE,
            };
            let first = asker(FROM);
            let again = Asker {
                id: FROM,
                sender: SocketAddr::from(([10, 0, 9, 44], 7000)),
            };
            let Landing::Complete(install) = task.plan.on_chunk(R2, FROM, at, 16, true, &ONCE)
            else {
                panic!("the stream completes");
            };
            let inbound = task.receiving.entry((R2, FROM)).or_default();
            inbound.pending = Some((install, first.sender));
            task.chunk(R2, again, resent_last_chunk()).await;
            // The stream carried no snapshot of the range, so the install ends in a start-over.
            let decided = env.decision();
            task.finish(R2, FROM, r2_repair(), decided).await;
        });
        assert_eq!(
            sent_back(&trace, FROM),
            [
                (
                    SocketAddr::from(([10, 0, 9, 44], 7000)),
                    SnapshotStatus::Waiting
                ),
                (asker(FROM).sender, SnapshotStatus::Restart),
            ]
        );
    }

    /// However a stream starts over, the answer goes back to the chunk that drew it (D-230).
    /// The stream's server has another address at each chunk. A chunk from the middle of a file
    /// begins no assembly, and a chunk of another take has the assembly start over (D-226).
    // D-230: an answer without a route goes back to its request's sender.
    #[test]
    fn every_start_over_goes_back_to_the_chunk_that_drew_it() {
        const FROM: ServerId = ServerId(4);
        /// The host each chunk came from, the take it is of, its offset, and what it is answered.
        const CHUNKS: [(u8, u32, u64, SnapshotStatus); 5] = [
            (41, TAKE, 5, SnapshotStatus::Restart),
            (42, TAKE, 0, SnapshotStatus::More),
            (43, TAKE + 1, 0, SnapshotStatus::Restart),
            (44, TAKE + 1, 5, SnapshotStatus::Restart),
            (45, TAKE + 1, 0, SnapshotStatus::More),
        ];
        let at = |host| SocketAddr::from(([10, 0, 9, host], 7000));
        let ((), trace) = on_a_node(move |env| async move {
            let (mut task, _store, _local, _follower) = task_on(&env, R2, &[]).await;
            for (host, take, offset, _) in CHUNKS {
                let chunk = Message::InstallSnapshot {
                    term: 2,
                    last_index: 30,
                    last_term: 2,
                    take,
                    open: Bytes::new(),
                    file: Bytes::from_static(b"CURRENT"),
                    offset,
                    total: 16,
                    done: false,
                    data: Bytes::from_static(b"first"),
                };
                let asker = Asker {
                    id: FROM,
                    sender: at(host),
                };
                task.chunk(R2, asker, chunk).await;
            }
        });
        assert_eq!(
            sent_back(&trace, FROM),
            CHUNKS.map(|(host, _, _, status)| (at(host), status))
        );
    }

    /// The other two ways to start over go back to their chunk too (D-230): a chunk that cannot be
    /// written, also where it is its stream's last, and a directory that cannot be emptied.
    // D-230: an answer without a route goes back to its request's sender.
    #[test]
    fn a_start_over_that_the_disk_draws_goes_back_to_its_chunk() {
        const FROM: ServerId = ServerId(4);
        /// The host each chunk came from, its take, its file, whether it is the last, and what it
        /// is answered. No file can have the name of the second and the third. The one behind them
        /// begins the stream again, though the third was its last one (D-238).
        const CHUNKS: [(u8, u32, &[u8], bool, SnapshotStatus); 6] = [
            (41, TAKE, b"CURRENT", false, SnapshotStatus::More),
            (42, TAKE, b"\xff", false, SnapshotStatus::Restart),
            (43, TAKE, b"\xff", true, SnapshotStatus::Restart),
            (46, TAKE, b"CURRENT", false, SnapshotStatus::More),
            (44, TAKE + 1, b"CURRENT", false, SnapshotStatus::Restart),
            (45, TAKE + 1, b"CURRENT", false, SnapshotStatus::Restart),
        ];
        let at = |host| SocketAddr::from(([10, 0, 9, host], 7000));
        let ((), trace) = on_a_node(move |env| async move {
            let (mut task, _store, _local, _follower) = task_on(&env, R2, &[]).await;
            for (host, take, file, done, _) in CHUNKS {
                if take != TAKE {
                    // A directory is not removed as a file is.
                    let stays = task.plan.staging(R2, FROM).join("stays");
                    env.fs().create_dir_all(&stays).await.expect("a directory");
                }
                let chunk = Message::InstallSnapshot {
                    term: 2,
                    last_index: 30,
                    last_term: 2,
                    take,
                    open: Bytes::new(),
                    file: Bytes::from_static(file),
                    offset: 0,
                    total: 16,
                    done,
                    data: Bytes::from_static(b"first"),
                };
                let sender = at(host);
                task.chunk(R2, Asker { id: FROM, sender }, chunk).await;
            }
        });
        let why = trace.iter().filter_map(|record| match record.event {
            TraceEvent::RaftSnapshotStartOver { reason, .. } => Some(reason),
            _ => None,
        });
        use StartOver::{Identity, Unusable};
        assert_eq!(
            why.collect::<Vec<_>>(),
            [Unusable, Unusable, Identity, Unusable]
        );
        assert_eq!(
            sent_back(&trace, FROM),
            CHUNKS.map(|(host, _, _, _, status)| (at(host), status))
        );
    }

    /// The bound's reading (#120's third finding): a stream whose answer has reached the
    /// node and waits in the task's queue is not unanswered. `due` neither resends nor
    /// counts it and lets it fall due a chunk timeout on; the same stream with nothing
    /// queued is resent and counted. Before D-127 the count ran from the last answer
    /// *read*, and on `sim/install.rs` one of the 21 streams given up was given up with
    /// its answer already queued behind the task's own work.
    // PROPOSED(D-127): an answer in the queue is an answer.
    #[test]
    fn a_stream_whose_answer_is_queued_is_not_counted_as_unanswered() {
        let ((queued_count, queued_deadline, bare_count), trace) = on_a_node(|env| async move {
            let parent = described(R2, "k0", "k2", 1);
            let (mut task, _store, _local, _follower) =
                task_on(&env, R2, std::slice::from_ref(&parent)).await;
            // A take's version, whole: its checkpoint and its own RAFT-FORMAT record,
            // which `find_version` asks of every candidate (D-060, D-083).
            let version = Path::new("/n1/snap-r2-30-1");
            checkpoint_of(&env, R2, 30, Some(&parent), version).await;
            ananke_raft::format::write_checkpoint_record(&env, version)
                .await
                .expect("the version's format record");
            task.open(R2, FOLLOWER, 30, 2).await;
            assert!(
                task.sending.contains_key(&(R2, FOLLOWER)),
                "the stream opens"
            );
            let now = env.clock().now();
            task.sending
                .get_mut(&(R2, FOLLOWER))
                .expect("the stream")
                .deadline = now;
            task.snaps.push(SnapJob::Response {
                range: R2,
                from: FOLLOWER,
                message: snapshot::ack(2, (30, 2, 1), Bytes::new(), 0),
            });
            task.due().await;
            let out = &task.sending[&(R2, FOLLOWER)];
            let queued = (out.counted.resends, out.deadline > now);
            let _ = task.snaps.remove_first(|_| true);
            task.sending
                .get_mut(&(R2, FOLLOWER))
                .expect("the stream")
                .deadline = now;
            task.due().await;
            (
                queued.0,
                queued.1,
                task.sending[&(R2, FOLLOWER)].counted.resends,
            )
        });
        assert_eq!(
            queued_count, 0,
            "a stream whose answer is queued is not counted"
        );
        assert!(queued_deadline, "and falls due again later, not at once");
        assert_eq!(
            bare_count, 1,
            "the same stream with nothing queued is counted"
        );
        let resent = trace
            .iter()
            .filter(|record| matches!(record.event, TraceEvent::RaftSnapshotResumed { .. }))
            .count();
        assert_eq!(resent, 1, "and only that one is resent");
    }

    /// The core's order to stop a stream ends it, and ends the wait to stream to that follower
    /// again. Once the chunk under way is overdue it is not sent again, and once the wait is over
    /// the core is not told that it may stream. Without the order both happen.
    // D-245: a change whose new server is silent is given up.
    #[test]
    fn a_stream_that_the_core_stops_sends_nothing_more() {
        let after = |stop: bool| {
            let ((streams, told), trace) = on_a_node(move |env| async move {
                let held = described(R2, "k0", "k2", 1);
                let (mut task, _store, local, _follower) =
                    task_on(&env, R2, std::slice::from_ref(&held)).await;
                let version = PathBuf::from("/n1/snap-r2-30-1");
                checkpoint_of(&env, R2, 30, Some(&held), &version).await;
                ananke_raft::format::write_checkpoint_record(&env, &version)
                    .await
                    .expect("the version's format record");
                task.open(R2, FOLLOWER, 30, 2).await;
                let now = env.clock().now();
                task.sending
                    .get_mut(&(R2, FOLLOWER))
                    .expect("the stream opens")
                    .deadline = now;
                task.overlapped
                    .insert((R2, FOLLOWER), Overlapped { due: now, version });
                if stop {
                    task.job(SnapJob::Stop {
                        range: R2,
                        to: FOLLOWER,
                    })
                    .await;
                }
                task.due().await;
                (task.sending.len(), local.len())
            });
            let resent = trace
                .iter()
                .filter(|record| matches!(record.event, TraceEvent::RaftSnapshotResumed { .. }))
                .count();
            (streams, told, resent)
        };
        assert_eq!(after(false), (1, 1, 1), "without the order");
        assert_eq!(after(true), (0, 0, 0), "the streams, the words, the chunks");
    }

    /// A core's ask for a stream to a follower whose overlap refusal's wait is still
    /// running is dropped (#180's review, N1): the wait stands whoever asks, and its end
    /// lets the core ask again. Planted away (`&& false` on the drop), (i) stayed green
    /// with the same figures, because no core of the tree asks inside a wait. The
    /// control is the same ask outside a wait, which gets as far as finding no version
    /// of the index and giving the stream up for a take.
    // D-110: the leader's wait drops an ask inside it.
    #[test]
    fn a_cores_ask_for_a_stream_inside_an_overlap_refusals_wait_is_dropped() {
        let ((outside, inside), _) = on_a_node(|env| async move {
            let (mut task, _store, local, _follower) =
                task_on(&env, R2, &[described(R2, "k0", "k2", 1)]).await;
            let to = ServerId(3);
            let gave_up = |local: &Queue<crate::server::Local>| {
                local.count(|answer| {
                    matches!(answer, crate::server::Local::Snapshot(SnapAnswer::Failed {
                        range, to: follower, retake: true
                    }) if *range == R2 && *follower == to)
                })
            };
            task.open(R2, to, 5, 1).await;
            let outside = gave_up(&local);
            let _ = local.remove_first(|_| true);
            task.overlapped.insert(
                (R2, to),
                Overlapped {
                    due: env.clock().now() + Duration::from_secs(60),
                    version: PathBuf::from("/n1/snap-r2-5-1"),
                },
            );
            task.open(R2, to, 5, 1).await;
            let inside = (local.len(), task.sending.len());
            (outside, inside)
        });
        assert_eq!(outside, 1, "outside a wait the ask is acted on");
        assert_eq!(
            inside,
            (0, 0),
            "inside a wait the ask is dropped: nothing answered, nothing opened"
        );
    }

    /// A wait's end, through the task (#180's review, B1): the refused checkpoint's
    /// descriptor is read out of its version directory and held to the range's, so the
    /// core is told to retake one from before the range's last split, to stream again
    /// one at its present generation, and to retake one that cannot be read — and each
    /// is traced as it is told.
    // D-110: the leader's wait, and the fresh take.
    #[test]
    fn a_waits_end_retakes_a_checkpoint_from_before_the_ranges_split_and_no_other() {
        let left = described(R2, "k0", "k1", 2);
        let (told, trace) = on_a_node({
            let left = left.clone();
            move |env| async move {
                let (mut task, _store, local, _follower) =
                    task_on(&env, R2, std::slice::from_ref(&left)).await;
                let to = ServerId(3);
                let before = PathBuf::from("/n1/snap-r2-30-1");
                let after = PathBuf::from("/n1/snap-r2-60-2");
                checkpoint_of(&env, R2, 30, Some(&described(R2, "k0", "k2", 1)), &before).await;
                checkpoint_of(&env, R2, 60, Some(&left), &after).await;
                let mut told = Vec::new();
                for version in [before, after, PathBuf::from("/n1/snap-r2-90-3")] {
                    let now = env.clock().now();
                    task.overlapped
                        .insert((R2, to), Overlapped { due: now, version });
                    task.waited(now).await;
                    told.push(
                        local
                            .remove_first(|_| true)
                            .and_then(|answer| match answer {
                                crate::server::Local::Snapshot(SnapAnswer::Failed {
                                    range,
                                    to: follower,
                                    retake,
                                }) if range == R2 && follower == to => Some(retake),
                                _ => None,
                            }),
                    );
                }
                told
            }
        });
        assert_eq!(
            told,
            [Some(true), Some(false), Some(true)],
            "a checkpoint from before the split is retaken, one at the range's generation \
             streamed again, and one that cannot be read retaken"
        );
        let traced: Vec<bool> = trace
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::RaftSnapshotRestream { retake, .. } => Some(*retake),
                _ => None,
            })
            .collect();
        assert_eq!(
            traced,
            [true, false, true],
            "each wait's end is traced as told"
        );
    }

    /// The versions that [`task_with_versions`] puts beside R2's store, in order: one that
    /// nobody reads, one that a stream reads, one that an overlap refusal's wait will read, and
    /// one of another range.
    // D-217
    const VERSIONS: [&str; 4] = [
        "snap-r2-10-1",
        "snap-r2-20-1",
        "snap-r2-30-1",
        "snap-r9-10-1",
    ];

    /// The `snapshot` task of a node that holds R2, under `node`, with [`VERSIONS`] beside its
    /// store.
    // D-217
    async fn task_with_versions<E: Environment>(
        env: &E,
        node: NodeVariants,
    ) -> (Task<E>, Arc<RaftStore<E>>) {
        let held = described(R2, "k0", "k2", 1);
        let (mut task, store, _local, _follower) =
            task_on(env, R2, std::slice::from_ref(&held)).await;
        task.variants = node;
        let dir = |name: &str| PathBuf::from("/n1").join(name);
        for name in VERSIONS {
            checkpoint_of(env, R2, 20, Some(&held), &dir(name)).await;
            ananke_raft::format::write_checkpoint_record(env, &dir(name))
                .await
                .expect("the version's format record");
        }
        task.open(R2, FOLLOWER, 20, 2).await;
        assert!(
            task.sending.contains_key(&(R2, FOLLOWER)),
            "the stream opens"
        );
        task.overlapped.insert(
            (R2, ServerId(4)),
            Overlapped {
                due: env.clock().now() + Duration::from_secs(60),
                version: dir(VERSIONS[2]),
            },
        );
        (task, store)
    }

    /// Which of `names` under `/n1` the engine opens as a snapshot to install: the version is
    /// there with every table that it names.
    // D-217
    async fn whole<E: Environment>(store: &RaftStore<E>, names: &[&'static str]) -> Vec<bool> {
        let mut whole = Vec::new();
        for name in names {
            let dir = Path::new("/n1").join(name);
            whole.push(store.engine().open_span_source(&dir).await.is_ok());
        }
        whole
    }

    /// The range's next take meets the clean-up of its old versions (#363, D-217). The `apply`
    /// task's real take ([`take_made`](crate::server::take_made)) ends a version at 40 and asks
    /// for the clean-up. The next take, at 50, starts before the clean-up or between its two
    /// reads. It has written its record, its directory and its table, and nothing after that,
    /// when the clean-up goes on.
    ///
    /// The version at 50 is whole once its take has ended, whenever that take started. So is
    /// what the stream reads, what the wait will read, and the other range's. The version at 10,
    /// which nobody reads, is gone. The one at 40 is still whole when the clean-up behind its
    /// take has ended, since the core streams it and the one at 50 may not be whole yet. The
    /// clean-up behind the take at 50 empties it.
    ///
    /// **`SweepReadsTheRecordFirst` fails it twice.** Where the take at 50 starts between the
    /// reads, its record names 40 and its listing has 50. It takes the table away under the
    /// take. The version at 50 then reads complete, which is all that a stream asks of it, and
    /// the engine of the follower would refuse it: a table is missing. Where that take starts
    /// before the clean-up, the record names 50, and the one at 40 goes before the one at 50 is
    /// whole.
    // D-217
    #[test]
    fn a_take_that_starts_inside_a_clean_up_keeps_its_version_whole() {
        const OF_THE_FIRST_TAKE: &str = "snap-r2-40-1";
        const OF_THE_NEXT_TAKE: &str = "snap-r2-50-2";
        // What is whole of `VERSIONS`, and of the versions at 40 and 50, and whether the one at
        // 50 reads complete; and what is whole of the two behind the next clean-up.
        let run = |node: NodeVariants, between: bool| {
            let (left, _) = on_a_node_with_a_disk(move |env| async move {
                let (mut task, store) = task_with_versions(&env, node).await;
                let ended: Arc<std::sync::Mutex<bool>> = Arc::default();
                let take = |index| {
                    crate::server::take_made(
                        env.clone(),
                        store.clone(),
                        task.sock.clone(),
                        task.descriptors.clone(),
                        task.snaps.clone(),
                        (R2, index),
                    )
                };
                take(40).await;
                let next = {
                    let (env, take, ended) = (env.clone(), take(50), ended.clone());
                    async move {
                        env.clone().spawn("take", {
                            let ended = ended.clone();
                            async move {
                                take.await;
                                *lock(&ended) = true;
                            }
                        });
                        let dir = Path::new("/n1").join(OF_THE_NEXT_TAKE);
                        let table = ananke_storage::manifest::sst_path(&dir, 1);
                        while env
                            .fs()
                            .open(&table, OpenOptions::new().read(true))
                            .await
                            .is_err()
                        {
                            env.clock().sleep(Duration::from_micros(100)).await;
                        }
                        assert!(!*lock(&ended), "the take is still writing");
                    }
                };
                if between {
                    *lock(&task.between_the_reads) = Some(Box::pin(next));
                } else {
                    next.await;
                }
                let job = task
                    .snaps
                    .pop()
                    .await
                    .expect("the take asks for a clean-up");
                task.job(job).await;
                while !*lock(&ended) {
                    env.clock().sleep(Duration::from_millis(1)).await;
                }
                let next = Path::new("/n1").join(OF_THE_NEXT_TAKE);
                let complete = ananke_raft::snapshot::checkpoint_complete(&env, &next)
                    .await
                    .expect("a read");
                let of_the_takes = [OF_THE_FIRST_TAKE, OF_THE_NEXT_TAKE];
                let left = whole(&store, &VERSIONS).await;
                let behind_the_first = whole(&store, &of_the_takes).await;
                let job = task.snaps.pop().await.expect("so does the next one");
                task.job(job).await;
                let behind_the_next = whole(&store, &of_the_takes).await;
                (left, behind_the_first, complete, behind_the_next)
            });
            left
        };
        let others = vec![false, true, true, true];
        for between in [false, true] {
            assert_eq!(
                run(NodeVariants::correct(), between),
                (others.clone(), vec![true, true], true, vec![false, true]),
                "the next take starts between the reads: {between}"
            );
        }
        let variant = NodeVariants::of(&[NodeVariant::SweepReadsTheRecordFirst]);
        assert_eq!(
            run(variant, false),
            (others.clone(), vec![false, true], true, vec![false, true]),
            "the variant, a take before it: the version of the take that ended goes"
        );
        assert_eq!(
            run(variant, true),
            (others, vec![true, false], true, vec![false, false]),
            "the variant, a take between its reads: the version that the take wrote reads \
             complete, with its table gone"
        );
    }

    /// A clean-up that runs late empties only what is older than the take it runs behind (D-217).
    /// Three takes of a range end before the first of their clean-ups begins, as where the task
    /// was long at another range's install. Each clean-up then empties the versions before its
    /// own take's.
    ///
    /// `SweepReadsTheRecordFirst` keeps what the record names and nothing else, so its first
    /// clean-up empties two whole versions.
    // D-217
    #[test]
    fn a_clean_up_that_runs_late_empties_only_what_is_older_than_its_take() {
        const OF_THE_TAKES: [&str; 3] = ["snap-r2-40-1", "snap-r2-40-2", "snap-r2-50-3"];
        let run = |node: NodeVariants| {
            let (left, _) = on_a_node_with_a_disk(move |env| async move {
                let (mut task, store) = task_with_versions(&env, node).await;
                for index in [40, 40, 50] {
                    crate::server::take_made(
                        env.clone(),
                        store.clone(),
                        task.sock.clone(),
                        task.descriptors.clone(),
                        task.snaps.clone(),
                        (R2, index),
                    )
                    .await;
                }
                assert_eq!(whole(&store, &OF_THE_TAKES).await, [true; 3]);
                let mut left = Vec::new();
                for _ in OF_THE_TAKES {
                    let job = task.snaps.pop().await.expect("one for each take");
                    task.job(job).await;
                    left.push(whole(&store, &OF_THE_TAKES).await);
                }
                left
            });
            left
        };
        assert_eq!(
            run(NodeVariants::correct()),
            [
                [true, true, true],
                [false, true, true],
                [false, false, true]
            ]
        );
        assert_eq!(
            run(NodeVariants::of(&[NodeVariant::SweepReadsTheRecordFirst])),
            [[false, false, true]; 3],
            "the variant"
        );
    }

    /// The version of a take whose record is no take's any more goes with the clean-up behind
    /// that take (D-217). An install's record names a snapshot that this node did not take, and
    /// a follower's compaction point names an index alone. A stream that the core still asks for
    /// at the take's index opens behind this clean-up and finds no version. A compaction point at
    /// the take's own index still names its version, which stays.
    // D-217
    #[test]
    fn a_version_whose_record_was_replaced_goes_with_the_clean_up_behind_its_take() {
        let run = |last_index: Index, take: u64| {
            let (left, _) = on_a_node_with_a_disk(move |env| async move {
                let (mut task, store) = task_with_versions(&env, NodeVariants::correct()).await;
                crate::server::take_made(
                    env.clone(),
                    store.clone(),
                    task.sock.clone(),
                    task.descriptors.clone(),
                    task.snaps.clone(),
                    (R2, 40),
                )
                .await;
                assert_eq!(whole(&store, &["snap-r2-40-1"]).await, [true]);
                let replaced = ananke_raft::store::SnapshotRecord {
                    last_index,
                    last_term: 1,
                    config: Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)]),
                    dir: String::new(),
                    taken: false,
                    take,
                };
                store.record_snapshot(&replaced).await.expect("a record");
                let job = task.snaps.pop().await.expect("a clean-up is asked for");
                task.job(job).await;
                assert_eq!(whole(&store, &VERSIONS).await, [false, true, true, true]);
                whole(&store, &["snap-r2-40-1"]).await
            });
            left
        };
        assert_eq!(run(45, 0), [false], "an install at 45");
        assert_eq!(run(45, 1), [false], "a compaction point at 45");
        assert_eq!(run(40, 1), [true], "a compaction point at the take's index");
    }

    /// What the clean-up behind the range's take at 40 leaves of the version `name`, which an
    /// earlier replica of the range left on the node, and of the take's own.
    // D-217
    fn left_beside_a_take(name: &'static str) -> Vec<bool> {
        let (left, _) = on_a_node_with_a_disk(move |env| async move {
            let (mut task, store) = task_with_versions(&env, NodeVariants::correct()).await;
            let dir = Path::new("/n1").join(name);
            let held = described(R2, "k0", "k2", 1);
            checkpoint_of(&env, R2, 20, Some(&held), &dir).await;
            ananke_raft::format::write_checkpoint_record(&env, &dir)
                .await
                .expect("the version's format record");
            crate::server::take_made(
                env.clone(),
                store.clone(),
                task.sock.clone(),
                task.descriptors.clone(),
                task.snaps.clone(),
                (R2, 40),
            )
            .await;
            let versions = [name, "snap-r2-40-1"];
            assert_eq!(whole(&store, &versions).await, [true; 2]);
            let job = task.snaps.pop().await.expect("a clean-up is asked for");
            task.job(job).await;
            whole(&store, &versions).await
        });
        left
    }

    /// A version at a higher index than the record's goes with the next clean-up (D-217).
    /// Otherwise it would stay until the takes of the replica that is there pass it.
    // D-217
    #[test]
    fn a_version_at_a_higher_index_than_the_records_goes() {
        assert_eq!(left_beside_a_take("snap-r2-60-1"), [false, true]);
    }

    /// So does one at the record's index with a higher number than the record's (D-217).
    // D-217
    #[test]
    fn a_version_with_a_higher_number_than_the_records_goes() {
        assert_eq!(left_beside_a_take("snap-r2-40-9"), [false, true]);
    }

    /// An install that makes a replica again counts like one onto a replica (D-217, D-211). The
    /// node's replica of R2 takes at 40, and the group has left the node out. The node removes
    /// the replica before the clean-up behind that take has run. The removal empties the
    /// version. Here its deletions failed, so the version is there after it. The replica
    /// comes back by an install at 45, takes at 50 and has written the record of a take at 60.
    ///
    /// The clean-up behind the take at 40 runs now. It empties that version, which no replica of
    /// this node can use, and leaves the one at 50.
    // D-217
    #[test]
    fn a_clean_up_of_a_removed_replica_behind_the_install_that_makes_it_again_empties_its_version()
    {
        const OF_THE_TAKES: [&str; 2] = ["snap-r2-40-1", "snap-r2-50-1"];
        let (left, _) = on_a_node_with_a_disk(|env| async move {
            let (mut task, _follower, proof, held) = out_at_four(&env, (1, None)).await;
            let (sock, table, snaps) = (
                task.sock.clone(),
                task.descriptors.clone(),
                task.snaps.clone(),
            );
            let take = |store: &Arc<RaftStore<_>>, index| {
                crate::server::take_made(
                    env.clone(),
                    store.clone(),
                    sock.clone(),
                    table.clone(),
                    snaps.clone(),
                    (R2, index),
                )
            };
            let removed = lock(&task.stores)[&R2].clone();
            take(&removed, 40).await;
            assert!(
                task.collect(Collection::Proven(proof))
                    .await
                    .expect("the engine stays up")
            );
            let back = RangeDescriptor {
                generation: 4,
                ..held
            };
            let version = Path::new("/n1").join(OF_THE_TAKES[0]);
            checkpoint_of(&env, R2, 40, Some(&back), &version).await;
            ananke_raft::format::write_checkpoint_record(&env, &version)
                .await
                .expect("the version's format record");

            lock(&task.placeholders).insert(R2);
            task.host_as(R2, true);
            let source = PathBuf::from("/n1/staging-r2-s3");
            checkpoint_of(&env, R2, 45, Some(&back), &source).await;
            let install = Install {
                range: R2,
                from: FOLLOWER,
                at: Identity {
                    term: 2,
                    last_index: 45,
                    last_term: 2,
                    take: TAKE,
                },
                source,
                spans: vec![KeyPrefix::group(R2.get()).span()],
                repair_in_switch: true,
                reopens_engine: false,
                adopted: false,
            };
            task.install_placeholder(R2, asker(FOLLOWER), install).await;
            let store = lock(&task.stores)[&R2].clone();
            take(&store, 50).await;
            let begun = ananke_raft::store::SnapshotRecord {
                last_index: 60,
                last_term: 2,
                config: Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)]),
                dir: String::from("/n1/snap-r2-60-2"),
                taken: true,
                take: 2,
            };
            store.record_snapshot(&begun).await.expect("a record");
            let before = whole(&store, &OF_THE_TAKES).await;
            let waiting = task
                .snaps
                .pop()
                .await
                .expect("the one behind the first take");
            task.job(waiting).await;
            [before, whole(&store, &OF_THE_TAKES).await]
        });
        assert_eq!(left, [[true, true], [false, true]]);
    }

    /// An install between a take and its clean-up counts in the take's place (D-217). Two takes
    /// at 40 end, and the range installs a snapshot at 45 before their clean-ups run. The
    /// numbers start again there. A take at 50 ends, and the next one, at 60, has written its
    /// record and nothing more. Its number is that of the second take at 40.
    ///
    /// The clean-ups behind the two at 40 empty both all the same. An earlier clean-up, which
    /// read the install's record, could have emptied such a version while its take wrote it.
    /// They leave the one at 50, the newest whole one, and so does the clean-up behind its own
    /// take.
    // D-217
    #[test]
    fn a_clean_up_behind_a_take_from_before_an_install_keeps_what_came_after_the_install() {
        const OF_THE_TAKES: [&str; 3] = ["snap-r2-40-1", "snap-r2-40-2", "snap-r2-50-1"];
        let (left, _) = on_a_node_with_a_disk(move |env| async move {
            let (mut task, store) = task_with_versions(&env, NodeVariants::correct()).await;
            let (sock, table, snaps) = (
                task.sock.clone(),
                task.descriptors.clone(),
                task.snaps.clone(),
            );
            let take = |index| {
                crate::server::take_made(
                    env.clone(),
                    store.clone(),
                    sock.clone(),
                    table.clone(),
                    snaps.clone(),
                    (R2, index),
                )
            };
            take(40).await;
            take(40).await;

            let source = PathBuf::from("/n1/staging-r2-s3");
            let held = described(R2, "k0", "k2", 1);
            checkpoint_of(&env, R2, 45, Some(&held), &source).await;
            let install = Install {
                range: R2,
                from: FOLLOWER,
                at: Identity {
                    term: 2,
                    last_index: 45,
                    last_term: 2,
                    take: TAKE,
                },
                source,
                spans: vec![
                    KeyPrefix::group(R2.get()).span(),
                    held.start.clone()..held.end.clone(),
                ],
                repair_in_switch: true,
                reopens_engine: false,
                adopted: false,
            };
            task.receiving.entry((R2, FOLLOWER)).or_default().pending =
                Some((Box::new(install), asker(FOLLOWER).sender));
            let repair = Repair {
                term: 2,
                vote: None,
                tail: Vec::new(),
                quarantined: false,
                settled: false,
                votes_again: None,
                incarnation: 7,
            };
            task.finish(R2, FOLLOWER, repair, env.decision()).await;
            assert_eq!(store.applied(), 45, "the install switched");

            take(50).await;
            let begun = ananke_raft::store::SnapshotRecord {
                last_index: 60,
                last_term: 2,
                config: Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)]),
                dir: String::from("/n1/snap-r2-60-2"),
                taken: true,
                take: 2,
            };
            store.record_snapshot(&begun).await.expect("a record");
            let mut left = vec![whole(&store, &OF_THE_TAKES).await];
            for _ in OF_THE_TAKES {
                let job = task
                    .snaps
                    .pop()
                    .await
                    .expect("one for each take that ended");
                task.job(job).await;
                left.push(whole(&store, &OF_THE_TAKES).await);
            }
            left
        });
        assert_eq!(
            left,
            [
                [true, true, true],
                [false, false, true],
                [false, false, true],
                [false, false, true]
            ]
        );
    }

    /// A clean-up that a crash cuts leaves a whole version for the next search (D-217). A take
    /// at 40 has ended, the next one at 40 has written its record and nothing more, and the
    /// clean-up behind the first is at work when the node goes down. The core of the restarted
    /// node reads 40 off the record. The search for a version at 40 finds the first take's, with
    /// its table, wherever the crash fell.
    ///
    /// `SweepReadsTheRecordFirst` was emptying that version. A clean-up removes the table first,
    /// and `CURRENT` and the format record after it, so what some crashes leave reads complete
    /// with its table gone.
    // D-217
    #[test]
    fn a_clean_up_that_a_crash_cuts_leaves_a_whole_version_to_find() {
        const OF_THE_TAKE: &str = "snap-r2-40-1";
        const CRASHES: u64 = 72;
        // Whether the search found a version, and whether that version had its table, after a
        // crash `at` into the clean-up.
        let run = |node: NodeVariants, seed: u64, at: Duration| {
            let mut config = ananke_env::sim::SimConfig::new(seed);
            config.fs.latency_min = Duration::from_millis(1);
            config.fs.latency_max = Duration::from_millis(2);
            let mut sim = ananke_env::sim::Sim::new(config);
            let on = sim.add_node();
            let env = sim.env(on);
            let begun: Arc<std::sync::Mutex<bool>> = Arc::default();
            env.clone().spawn("clean-up", {
                let (env, begun) = (env.clone(), begun.clone());
                async move {
                    let (mut task, store) = task_with_versions(&env, node).await;
                    crate::server::take_made(
                        env.clone(),
                        store.clone(),
                        task.sock.clone(),
                        task.descriptors.clone(),
                        task.snaps.clone(),
                        (R2, 40),
                    )
                    .await;
                    let mut next = store
                        .snapshot_record()
                        .await
                        .expect("a read")
                        .expect("the take's record");
                    next.take = 2;
                    next.dir = "/n1/snap-r2-40-2".to_owned();
                    store.record_snapshot(&next).await.expect("a record");
                    let job = task.snaps.pop().await.expect("a clean-up is asked for");
                    *lock(&begun) = true;
                    task.job(job).await;
                    std::future::pending::<()>().await;
                }
            });
            while !*lock(&begun) {
                sim.run_for(Duration::from_micros(100));
            }
            sim.run_for(at);
            sim.crash(on);
            sim.restart(on);
            let env = sim.env(on);
            let found: Arc<std::sync::Mutex<Option<(bool, bool)>>> = Arc::default();
            env.clone().spawn("search", {
                let found = found.clone();
                async move {
                    let engine = Path::new("/n1");
                    let version =
                        crate::snapshot::find_version(&env, engine, R2, 40, Some((40, 2)))
                            .await
                            .expect("a search");
                    let table = match &version {
                        Some(dir) => env
                            .fs()
                            .read_dir(dir)
                            .await
                            .expect("a listing")
                            .iter()
                            .any(|name| name.extension().is_some_and(|end| end == "sst")),
                        None => false,
                    };
                    *lock(&found) =
                        Some((version.is_some_and(|dir| dir.ends_with(OF_THE_TAKE)), table));
                }
            });
            sim.run_for(Duration::from_secs(1));
            let found = lock(&found).take();
            found.expect("the search ended")
        };
        let mut without_its_table = 0;
        for seed in 0..CRASHES {
            let at = Duration::from_millis(seed % 24);
            assert_eq!(
                run(NodeVariants::correct(), seed, at),
                (true, true),
                "a crash {at:?} into the clean-up, seed {seed}"
            );
            let variant = NodeVariants::of(&[NodeVariant::SweepReadsTheRecordFirst]);
            without_its_table += usize::from(run(variant, seed, at) == (true, false));
        }
        println!(
            "the variant's version had no table after {without_its_table} of {CRASHES} crashes"
        );
        assert!(
            without_its_table > 0,
            "the variant left no version that reads complete without its table"
        );
    }

    /// A clean-up that cannot read the record empties nothing (D-217). The record alone says
    /// which version is the newest and whether one is in flight, so without it every version
    /// may be one of them. The node before D-217 took such a record for none, and emptied every
    /// version that no stream and no wait reads.
    // D-217
    #[test]
    fn a_clean_up_that_cannot_read_the_record_empties_nothing() {
        let run = |node: NodeVariants| {
            let (left, _) = on_a_node(move |env| async move {
                let (mut task, store) = task_with_versions(&env, node).await;
                let key = store
                    .prefix()
                    .key(ananke_raft::store::PURPOSE_SNAPSHOT, b"snapshot");
                let mut batch = ananke_storage::WriteBatch::new();
                batch.put(key, Bytes::from_static(b"no record"));
                store.engine().write(batch, true).await.expect("a write");
                assert!(store.snapshot_record().await.is_err(), "no record reads");
                task.job(SnapJob::Taken {
                    range: R2,
                    version: (10, 1),
                })
                .await;
                whole(&store, &VERSIONS).await
            });
            left
        };
        assert_eq!(run(NodeVariants::correct()), [true; 4]);
        assert_eq!(
            run(NodeVariants::of(&[NodeVariant::SweepReadsTheRecordFirst])),
            [false, true, true, true]
        );
    }

    /// An install onto a replica the node holds, through the task's `finish` (#180's
    /// review, B2): P's pre-split snapshot, on a node where R is initialised, is refused
    /// `Overlaps` and the range let go; a snapshot naming no span is refused as a
    /// start-over, failing closed; and P's post-split snapshot, overlapping nothing,
    /// switches. Before the review a walk that never found the descriptor installed the
    /// first two with every test green.
    ///
    /// The node has a mark of P at generation 4 in every case. A collection leaves one beside its
    /// replica where it finds, once the mark is written, that the replica is in use again.
    /// Nothing asks the mark while P is here: P takes the snapshot of generation 2.
    // D-110: the overlap rule on an install onto an initialised replica.
    // D-211: the mark that nothing asks.
    #[test]
    fn an_install_onto_a_held_replica_is_refused_where_it_overlaps_another_or_names_no_span() {
        use crate::collection::{QuietRanges, followers};

        let before = described(R2, "k0", "k2", 1);
        let left = described(R2, "k0", "k1", 2);
        let right = described(R9, "k1", "k2", 2);
        let cases: [(Vec<RangeDescriptor>, Option<RangeDescriptor>); 3] = [
            (vec![left.clone(), right], Some(before.clone())),
            (vec![before.clone()], None),
            (vec![before], Some(left)),
        ];
        for (case, (held, streamed)) in cases.into_iter().enumerate() {
            let (outcome, trace) = on_a_node(move |env| async move {
                let (mut task, store, local, follower) = task_on(&env, R2, &held).await;
                let mark = Mark {
                    excluded_at: 4,
                    term: 7,
                    vote: None,
                };
                task.marks = Marks::as_left(&[(R2, mark)]);
                // D-255: what refuses this install asks about nobody, however long the silence.
                let quiet = QuietRanges::new(Duration::from_secs(2));
                let quiet = Arc::new(std::sync::Mutex::new(quiet));
                task.quiet = Some(quiet.clone());
                let cores = followers(&[R2, R9]);
                assert!(lock(&quiet).due(&cores, env.clock().now()).is_empty());
                env.clock().sleep(Duration::from_secs(1)).await;
                let from = FOLLOWER;
                let source = PathBuf::from("/n1/staging-r2-s3");
                checkpoint_of(&env, R2, 30, streamed.as_ref(), &source).await;
                let span = held
                    .iter()
                    .find(|held| held.range == R2)
                    .map(|held| held.start.clone()..held.end.clone())
                    .expect("R2 is held");
                let install = Install {
                    range: R2,
                    from,
                    at: Identity {
                        term: 2,
                        last_index: 30,
                        last_term: 2,
                        take: TAKE,
                    },
                    source,
                    spans: vec![KeyPrefix::group(R2.get()).span(), span],
                    repair_in_switch: true,
                    reopens_engine: false,
                    adopted: false,
                };
                task.receiving.entry((R2, from)).or_default().pending =
                    Some((Box::new(install), asker(from).sender));
                let repair = Repair {
                    term: 2,
                    vote: None,
                    tail: Vec::new(),
                    quarantined: false,
                    incarnation: 7,
                    settled: false,
                    votes_again: None,
                };
                task.finish(R2, from, repair, env.decision()).await;
                let let_go = local.remove_first(|_| true).map(|answer| match answer {
                    crate::server::Local::Snapshot(SnapAnswer::Abandoned { .. }) => "let go",
                    crate::server::Local::Snapshot(SnapAnswer::Switched { .. }) => "switched",
                    _ => "something else",
                });
                assert!(lock(&quiet).due(&cores, env.clock().now()).is_empty());
                let sent = answered(&env, &follower).await;
                (let_go, store.applied(), sent)
            });
            let refused: Vec<StartOver> = trace
                .iter()
                .filter_map(|record| match &record.event {
                    TraceEvent::RaftSnapshotStartOver { reason, .. } => Some(*reason),
                    _ => None,
                })
                .collect();
            // What the sender is told, beside what the trace says (#185's review, NB3):
            // the held path's refusal is `Overlaps`, which no bound counts, and not #177's
            // `Restart`; a snapshot naming no span is a start-over.
            let expected = match case {
                0 => (
                    (Some("let go"), 0, Some(SnapshotStatus::Overlaps)),
                    vec![StartOver::Overlaps],
                ),
                1 => (
                    (Some("let go"), 0, Some(SnapshotStatus::Restart)),
                    vec![StartOver::Unusable],
                ),
                _ => (
                    (Some("switched"), 30, Some(SnapshotStatus::Installed)),
                    vec![],
                ),
            };
            assert_eq!(
                (outcome, refused),
                expected,
                "case {case}: P's pre-split snapshot where R is held, a snapshot naming no \
                 span, and P's post-split snapshot"
            );
        }
    }

    /// What the switch of an install replaces, read off the things that decide it
    /// (D-128, D-132): a replica the node holds a descriptor of replaces that
    /// descriptor's span, whatever the plan's copy says, and one with none the snapshot's
    /// span, however wide configuration's, unless a variant says to read the copy.
    /// `an_install_replaces_its_hosted_span_only_on_a_replica_the_node_holds_a_descriptor_of`
    /// until D-132, which made its name false.
    // D-128
    // D-132
    #[test]
    fn an_install_replaces_the_hosts_descriptors_span_and_the_snapshots_where_it_holds_none() {
        let prefix = KeyPrefix::group(R2.get());
        let copy = vec![prefix.span(), key("k0")..key("k9")];
        let snapshot = described(R2, "k0", "k1", 2);
        let host = described(R2, "k0", "k2", 2);
        let correct = NodeVariants::correct();
        let copied = NodeVariants::of(&[NodeVariant::InstallReplacesCopiedSpan]);
        let of_host = vec![prefix.span(), key("k0")..key("k2")];
        let of_snapshot = vec![prefix.span(), key("k0")..key("k1")];
        for (held, variants, expected) in [
            (Some(&host), correct, &of_host),
            (None, correct, &of_snapshot),
            (Some(&host), copied, &copy),
            // A replica with no descriptor has no such copy, under this one too.
            (None, copied, &of_snapshot),
        ] {
            assert_eq!(
                switched_spans(&prefix, &copy, held, &snapshot, variants),
                *expected,
                "{variants}, a descriptor held: {}",
                held.is_some()
            );
        }
    }

    /// The spans every `SpanInstalled` of `trace` replaced, in order.
    fn switches(trace: &[ananke_env::sim::TraceRecord]) -> Vec<Vec<(Bytes, Bytes)>> {
        trace
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::SpanInstalled { spans, .. } => Some(spans.clone()),
                _ => None,
            })
            .collect()
    }

    /// The spans a switch of R2's replaces when it reaches `end`: R2's Raft interval and
    /// `[k0, end)`.
    fn r2_replaced(end: &str) -> Vec<(Bytes, Bytes)> {
        let raft = KeyPrefix::group(R2.get()).span();
        vec![(raft.start, raft.end), (key("k0"), key(end))]
    }

    /// R2's repair at a stream's switch, as the `raft` task hands it over.
    fn r2_repair() -> Repair {
        Repair {
            term: 2,
            vote: None,
            tail: Vec::new(),
            quarantined: false,
            incarnation: 7,
            settled: false,
            votes_again: None,
        }
    }

    /// One user key written straight to the engine, as an earlier apply left it.
    async fn one_key<E: Environment>(store: &RaftStore<E>, name: &str) {
        let mut batch = ananke_storage::WriteBatch::new();
        batch.put(key(name), Bytes::from_static(b"v"));
        store.engine().write(batch, true).await.expect("a key");
    }

    /// Check 8's install clause over a directed test's trace; `first` the record that states
    /// the node's holding where the trace does not.
    fn install_clause(
        trace: &[ananke_env::sim::TraceRecord],
        first: Option<ananke_env::sim::TraceRecord>,
    ) -> Result<(), String> {
        let mut checker = crate::invariants::Checker::new(true);
        if let Some(first) = first {
            checker.push(&first);
        }
        checker.extend(trace);
        checker.verdict_of(crate::invariants::Fold::InstallSpan)
    }

    /// #215, the two-stream route, through `on_chunk` and `finish`. `/n1` hosts R2 at
    /// configuration's `[k0, k9)` with no descriptor, as a re-seed leaves a user range, and
    /// holds R9 over `[k1, k2)` with a key. Two senders' streams of R2 both complete before
    /// either switch, so each `on_chunk` copies configuration's span. The first switches: it
    /// is D-128's, and it replaces the snapshot's `[k0, k1)`. The host's table has the
    /// descriptor from that switch on (D-220), so the second replica counts as initialised.
    /// The host lets go of the range at `Switched`, and only then the second is stepped, as a
    /// `Ready` deferred by the first's hold is.
    ///
    /// On the correct node the second switch replaces the descriptor the host holds, and R9
    /// keeps its key. Under `InstallReplacesCopiedSpan` it replaces its copy, the whole of
    /// `[k0, k9)`, and R9's key is gone, with every descriptor right, and check 8's install
    /// clause reads that off the switch's spans. (`review-200-two-streams-test.rs`, which
    /// #215 names, is not on this machine; this is built from the issue's account of it.)
    // D-132
    #[test]
    fn a_second_streams_copy_of_configurations_span_leaves_the_right_half_beside_it() {
        for (variants, second_end, right_kept) in [
            (NodeVariants::correct(), "k1", true),
            (
                NodeVariants::of(&[NodeVariant::InstallReplacesCopiedSpan]),
                "k9",
                false,
            ),
        ] {
            let ((after_first, after_second, copies), trace) = on_a_node(move |env| async move {
                let right = described(R9, "k1", "k2", 2);
                let left = described(R2, "k0", "k1", 2);
                let (mut task, store, local, _follower) =
                    task_on(&env, R2, std::slice::from_ref(&right)).await;
                task.variants = variants;
                one_key(&store, "k1x").await;
                let mut copies = Vec::new();
                for (from, index) in [(FOLLOWER, 30), (ServerId(2), 40)] {
                    let at = Identity {
                        term: 2,
                        last_index: index,
                        last_term: 2,
                        take: TAKE,
                    };
                    let Landing::Complete(install) =
                        task.plan.on_chunk(R2, from, at, 16, true, &ONCE)
                    else {
                        panic!("the stream from {from:?} completes");
                    };
                    checkpoint_with(&env, R2, index, Some(&left), &["k0x"], &install.source).await;
                    copies.push(install.spans.clone());
                    task.receiving.entry((R2, from)).or_default().pending =
                        Some((install, asker(from).sender));
                }
                task.finish(R2, FOLLOWER, r2_repair(), env.decision()).await;
                let after_first = store.engine().get(&key("k1x")).await.expect("a read");
                let Some(crate::server::Local::Snapshot(SnapAnswer::Switched { .. })) =
                    local.remove_first(|_| true)
                else {
                    panic!("the first stream switched");
                };
                assert_eq!(lock(&task.descriptors).get(&R2), Some(&left), "the table");
                // What the host does at `Switched`, before the deferred `Ready` is stepped.
                // PROPOSED(D-133): the switch's hold on R2.
                task.switching.switched(R2);
                task.finish(R2, ServerId(2), r2_repair(), env.decision())
                    .await;
                let after_second = store.engine().get(&key("k1x")).await.expect("a read");
                (after_first, after_second, copies)
            });
            let configuration = vec![KeyPrefix::group(R2.get()).span(), key("k0")..key("k9")];
            assert_eq!(
                copies,
                vec![configuration.clone(), configuration],
                "both streams took their copy before either switch"
            );
            assert!(after_first.is_some(), "the first switch is D-128's");
            assert_eq!(
                switches(&trace),
                vec![r2_replaced("k1"), r2_replaced(second_end)],
                "what the two switches replaced"
            );
            assert_eq!(after_second.is_some(), right_kept, "R9's key");
            let node = trace
                .iter()
                .find_map(|record| record.node)
                .expect("a record on the node");
            let right = described(R9, "k1", "k2", 2);
            let holds_r9 = ananke_env::sim::TraceRecord {
                at: ananke_env::Instant::from_nanos(0),
                decided: ananke_env::Instant::from_nanos(0),
                node: Some(node),
                event: TraceEvent::RangeCreated {
                    range: R9.get(),
                    cause: ananke_env::RangeCause::Snapshot,
                    parent: None,
                    start: right.start,
                    end: right.end,
                    generation: 2,
                    voters: vec![1, 2, 3],
                    floor_index: 9,
                    floor_term: 1,
                    incarnation: 3,
                },
            };
            let clause = install_clause(&trace, Some(holds_r9));
            if right_kept {
                assert_eq!(clause, Ok(()), "check 8's install clause");
            } else {
                let why = clause.expect_err("check 8's install clause catches the second switch");
                assert!(
                    why.contains("one owner per key") && why.contains("its replica of range 9"),
                    "{why}"
                );
            }
        }
    }

    /// Where a split's apply, queued before the hold, lands against a switch.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum SplitLands {
        /// After the stream's last chunk, and before the task reaches the repair.
        AfterTheLastChunk,
        /// After the switch's last await of the task's own, as seed 5620's did.
        AtTheSwitch,
    }

    /// A split applied through the log between a stream's last chunk and its switch, through
    /// the real [`ServerApplier::split`](crate::server::split_applied): the route seed 5620 of
    /// S11's sweep found, where node 3 applied range 3's split at 113 during the install of
    /// range 3's snapshot at 113 and the switch removed range 20's keys (D-132). R2
    /// over `[k0, k9)` holds `k7x`; the split cuts at `k5` and makes R9.
    ///
    /// Four cases on the correct node, and all four under the variant. A snapshot past the
    /// split (the first two) switches, and replaces the left half. A snapshot at the split
    /// (seed 5620's) or below it finds the store moved past it at the switch, answers
    /// installed and replaces nothing, which is the re-check a snapshot below a split needs:
    /// by the time the replica holds the split, a snapshot from before it has nothing to
    /// add and is the only install whose span is wider than the replica's. Under
    /// `InstallReplacesCopiedSpan` each replaces the copy from its last chunk, `[k0, k9)`, and
    /// R9's key is gone with every descriptor right, and check 8's install clause names it.
    // D-132
    #[test]
    fn a_split_applied_through_the_log_before_a_switch_leaves_the_right_halfs_keys() {
        #[derive(Clone, Copy, Debug)]
        struct Case {
            lands: SplitLands,
            /// The entry the store stands at when the stream completes.
            applied: Index,
            split: Index,
            snapshot: Index,
            /// On the correct node: whether the install switches, and to which index it
            /// leaves the store.
            switches: bool,
            ends_at: Index,
        }
        let cases = [
            Case {
                lands: SplitLands::AfterTheLastChunk,
                applied: 8,
                split: 9,
                snapshot: 30,
                switches: true,
                ends_at: 30,
            },
            Case {
                lands: SplitLands::AtTheSwitch,
                applied: 8,
                split: 9,
                snapshot: 30,
                switches: true,
                ends_at: 30,
            },
            Case {
                lands: SplitLands::AtTheSwitch,
                applied: 8,
                split: 9,
                snapshot: 9,
                switches: false,
                ends_at: 9,
            },
            Case {
                lands: SplitLands::AtTheSwitch,
                applied: 5,
                split: 9,
                snapshot: 6,
                switches: false,
                ends_at: 9,
            },
        ];
        for case in cases {
            for buggy in [false, true] {
                let variants = if buggy {
                    NodeVariants::of(&[NodeVariant::InstallReplacesCopiedSpan])
                } else {
                    NodeVariants::correct()
                };
                let ((right_key, copy, let_go, sent, applied), trace) =
                    on_a_node(move |env| async move {
                        let parent = described(R2, "k0", "k9", 1);
                        let (mut task, store, local, follower) =
                            task_on(&env, R2, std::slice::from_ref(&parent)).await;
                        task.variants = variants;
                        let prefix = KeyPrefix::group(R2.get());
                        let mut first = ananke_storage::WriteBatch::new();
                        first.put(prefix.descriptor_key(), parent.encode());
                        store.apply(1, first).await.expect("an apply");
                        for index in 2..=case.applied {
                            store
                                .apply(index, ananke_storage::WriteBatch::new())
                                .await
                                .expect("an apply");
                        }
                        one_key(&store, "k7x").await;
                        let at = Identity {
                            term: 2,
                            last_index: case.snapshot,
                            last_term: 2,
                            take: TAKE,
                        };
                        let Landing::Complete(install) =
                            task.plan.on_chunk(R2, FOLLOWER, at, 16, true, &ONCE)
                        else {
                            panic!("the stream completes");
                        };
                        let copy = install.spans.clone();
                        let streamed = if case.snapshot >= case.split {
                            described(R2, "k0", "k5", 2)
                        } else {
                            parent.clone()
                        };
                        checkpoint_with(
                            &env,
                            R2,
                            case.snapshot,
                            Some(&streamed),
                            &["k0x"],
                            &install.source,
                        )
                        .await;
                        task.receiving.entry((R2, FOLLOWER)).or_default().pending =
                            Some((install, asker(FOLLOWER).sender));
                        let split = {
                            let wired = (
                                task.descriptors.clone(),
                                task.snaps.clone(),
                                task.switching.clone(),
                                variants,
                            );
                            let (env, store) = (env.clone(), store.clone());
                            async move {
                                // The entries the job carries up to the split, then the split.
                                for index in (case.applied + 1)..case.split {
                                    store
                                        .apply(index, ananke_storage::WriteBatch::new())
                                        .await
                                        .expect("an apply");
                                }
                                assert!(
                                    crate::server::split_applied(
                                        &env,
                                        &store,
                                        wired,
                                        (R2, R9),
                                        (case.split, b"k5"),
                                    )
                                    .await,
                                    "the split takes"
                                );
                            }
                        };
                        match case.lands {
                            SplitLands::AfterTheLastChunk => {
                                split.await;
                                // The job the split pushed: the plan moves, the copy does not.
                                let job = task.snaps.pop().await.expect("the split's Host job");
                                task.job(job).await;
                            }
                            SplitLands::AtTheSwitch => {
                                *lock(&task.at_the_switch) = Some(Box::pin(split));
                            }
                        }
                        task.finish(R2, FOLLOWER, r2_repair(), env.decision()).await;
                        let let_go = matches!(
                            local.remove_first(|_| true),
                            Some(crate::server::Local::Snapshot(SnapAnswer::Abandoned { .. }))
                        );
                        let sent = answered(&env, &follower).await;
                        let right_key = store.engine().get(&key("k7x")).await.expect("a read");
                        (right_key, copy, let_go, sent, store.applied())
                    });
                let name = format!("{case:?}, buggy: {buggy}");
                assert_eq!(
                    copy,
                    vec![KeyPrefix::group(R2.get()).span(), key("k0")..key("k9")],
                    "{name}: the copy from the last chunk is the whole of P"
                );
                assert_eq!(sent, Some(SnapshotStatus::Installed), "{name}");
                let clause = install_clause(&trace, None);
                if buggy {
                    assert_eq!(switches(&trace), vec![r2_replaced("k9")], "{name}");
                    assert!(right_key.is_none(), "{name}: R9's key is gone");
                    let why = clause.expect_err("check 8's install clause catches the switch");
                    assert!(
                        why.contains("one owner per key") && why.contains("its replica of range 9"),
                        "{name}: {why}"
                    );
                } else {
                    let expected = if case.switches {
                        vec![r2_replaced("k5")]
                    } else {
                        Vec::new()
                    };
                    assert_eq!(
                        switches(&trace),
                        expected,
                        "{name}: what the switch replaced"
                    );
                    assert!(right_key.is_some(), "{name}: R9's key stays");
                    assert_eq!(let_go, !case.switches, "{name}: the hold let go unswitched");
                    assert_eq!(applied, case.ends_at, "{name}: the store's applied index");
                    assert_eq!(clause, Ok(()), "{name}: check 8's install clause");
                }
            }
        }
    }

    /// Where a split's apply meets a switch of its range inside the switch (#225).
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Meets {
        /// The apply begins once the switch is numbered, at `Engine::install_spans`'s call,
        /// and before the switch: seed 13283's.
        AfterTheNumbering,
        /// The apply is in flight, its batch being written, when the switch reaches the
        /// reads it is made of.
        InFlightAtTheSwitch,
    }

    /// A split's apply and a switch of its range, inside the switch: route 1 of #225, which
    /// seed 13283 of the sharded sweep reached, node 2 applying range 44's split at 167 after
    /// its install of range 44's snapshot at 167 was numbered and before the switch, which
    /// replaced the pre-split span and range 3's keys with it and took the store back from 168
    /// to 167 (PROPOSED D-133). R2 over `[k0, k9)` holds `k7x`; the split, at 9 through the real
    /// [`ServerApplier::split`](crate::server::split_applied), cuts at `k5` and makes R9. On a disk
    /// of a millisecond or two an operation, so the switch takes tens of them.
    ///
    /// On the correct node the two exclude each other. An apply that begins after the numbering
    /// waits out the switch and the host's step of `Switched`, which restates the range's applied
    /// index, then finds the store at or past its entry and leaves it to the install, which made the node's R2 the snapshot's left half and owns no right half here: so
    /// `k7x`, which no replica on the node owns, goes, R9 is never made here, and the job's next
    /// entry applies after the switch, the store not taken back (the second case is seed 13283's
    /// shape, the snapshot at the split's own index). A switch that reaches its reads with the
    /// apply in flight waits for it, then replaces the left half the table now holds, or, the
    /// store being at the snapshot's index, answers installed and switches nothing; R9 keeps
    /// `k7x`. Under `SplitAppliesInsideTheSwitch`, the order before this entry, every case lands
    /// the split between the numbering and the switch, the switch replaces `[k0, k9)` with R9
    /// made, and check 8's install clause names it; in seed 13283's shape the store is taken back
    /// below the entry the job applied after the split where the switch's restatement may move
    /// down, the tree before PROPOSED D-126 too (`SwitchForgetsLateApplies` beside the variant).
    /// D-126's rule alone keeps the entry the job applied (the Stage C integration).
    // PROPOSED(D-133)
    // PROPOSED(D-126): the restatement moves only up, so the take-back needs its variant too.
    #[test]
    fn a_split_applied_inside_a_switch_of_its_range_waits_for_it_or_is_waited_for() {
        #[derive(Clone, Copy, Debug)]
        struct Case {
            meets: Meets,
            snapshot: Index,
            /// Whether the job carries the entry after the split, as seed 13283's did.
            next: bool,
            /// On the correct node: the end of the span the switch replaced, if it switched,
            /// whether the split took here, and the store's applied index after it all.
            switched: Option<&'static str>,
            took: bool,
            ends_at: Index,
        }
        const SPLIT: Index = 9;
        let cases = [
            Case {
                meets: Meets::AfterTheNumbering,
                snapshot: 30,
                next: false,
                switched: Some("k9"),
                took: false,
                ends_at: 30,
            },
            Case {
                meets: Meets::AfterTheNumbering,
                snapshot: SPLIT,
                next: true,
                switched: Some("k9"),
                took: false,
                ends_at: SPLIT + 1,
            },
            Case {
                meets: Meets::InFlightAtTheSwitch,
                snapshot: 30,
                next: false,
                switched: Some("k5"),
                took: true,
                ends_at: 30,
            },
            Case {
                meets: Meets::InFlightAtTheSwitch,
                snapshot: SPLIT,
                next: false,
                switched: None,
                took: true,
                ends_at: SPLIT,
            },
        ];
        for case in cases {
            // `forgets`: D-126's `SwitchForgetsLateApplies` beside the variant, the tree before
            // both entries, whose restatement takes the store back (the Stage C integration).
            for (buggy, forgets) in [(false, false), (true, false), (true, true)] {
                let variants = if buggy && forgets {
                    NodeVariants::of(&[
                        NodeVariant::SplitAppliesInsideTheSwitch,
                        NodeVariant::SwitchForgetsLateApplies,
                    ])
                } else if buggy {
                    NodeVariants::of(&[NodeVariant::SplitAppliesInsideTheSwitch])
                } else {
                    NodeVariants::correct()
                };
                let (
                    (
                        right_key,
                        job,
                        (held_in_flight, waits_for_switched, free),
                        let_go,
                        sent,
                        applied,
                    ),
                    trace,
                ) = on_a_node_with_a_disk(move |env| async move {
                    let parent = described(R2, "k0", "k9", 1);
                    let (mut task, store, local, follower) =
                        task_on(&env, R2, std::slice::from_ref(&parent)).await;
                    task.variants = variants;
                    let prefix = KeyPrefix::group(R2.get());
                    let mut first = ananke_storage::WriteBatch::new();
                    first.put(prefix.descriptor_key(), parent.encode());
                    store.apply(1, first).await.expect("an apply");
                    for index in 2..SPLIT {
                        store
                            .apply(index, ananke_storage::WriteBatch::new())
                            .await
                            .expect("an apply");
                    }
                    one_key(&store, "k7x").await;
                    let at = Identity {
                        term: 2,
                        last_index: case.snapshot,
                        last_term: 2,
                        take: TAKE,
                    };
                    let Landing::Complete(install) =
                        task.plan.on_chunk(R2, FOLLOWER, at, 16, true, &ONCE)
                    else {
                        panic!("the stream completes");
                    };
                    checkpoint_with(
                        &env,
                        R2,
                        case.snapshot,
                        Some(&described(R2, "k0", "k5", 2)),
                        &["k0x"],
                        &install.source,
                    )
                    .await;
                    task.receiving.entry((R2, FOLLOWER)).or_default().pending =
                        Some((install, asker(FOLLOWER).sender));
                    // What the job reports: whether the split took, and the store's
                    // applied index once the job is done.
                    let job: Arc<std::sync::Mutex<Option<(bool, Index)>>> = Arc::default();
                    let started = Arc::new(std::sync::atomic::AtomicBool::new(false));
                    let split = {
                        let wired = (
                            task.descriptors.clone(),
                            task.snaps.clone(),
                            task.switching.clone(),
                            variants,
                        );
                        let (env, store, job, started) =
                            (env.clone(), store.clone(), job.clone(), started.clone());
                        async move {
                            started.store(true, std::sync::atomic::Ordering::SeqCst);
                            let took = crate::server::split_applied(
                                &env,
                                &store,
                                wired,
                                (R2, R9),
                                (SPLIT, b"k5"),
                            )
                            .await;
                            // The job's next entry, skipped where the store is past it,
                            // as the apply loop skips it.
                            if case.next && store.applied() < SPLIT + 1 {
                                store
                                    .apply(SPLIT + 1, ananke_storage::WriteBatch::new())
                                    .await
                                    .expect("the entry after the split");
                            }
                            *lock(&job) = Some((took, store.applied()));
                        }
                    };
                    let held_in_flight: Arc<std::sync::Mutex<Option<bool>>> = Arc::default();
                    match case.meets {
                        Meets::AfterTheNumbering => {
                            *lock(&task.at_the_numbering) = Some(Box::pin(split));
                        }
                        Meets::InFlightAtTheSwitch => {
                            let (env, switching, held_in_flight) =
                                (env.clone(), task.switching.clone(), held_in_flight.clone());
                            *lock(&task.at_the_switch) = Some(Box::pin(async move {
                                env.spawn("landing", split);
                                while !started.load(std::sync::atomic::Ordering::SeqCst) {
                                    env.clock().sleep(Duration::from_micros(10)).await;
                                }
                                // Inside the batch's write, a disk operation of a
                                // millisecond or more.
                                env.clock().sleep(Duration::from_micros(100)).await;
                                *lock(&held_in_flight) = Some(switching.holds(R2));
                            }));
                        }
                    }
                    task.finish(R2, FOLLOWER, r2_repair(), env.decision()).await;
                    let answer = local.remove_first(|_| true);
                    let let_go = matches!(
                        answer,
                        Some(crate::server::Local::Snapshot(SnapAnswer::Abandoned { .. }))
                    );
                    // A little later, and before the host steps `Switched`: whether the
                    // job is still waiting.
                    env.clock().sleep(Duration::from_millis(5)).await;
                    let waits_for_switched = lock(&job).is_none();
                    // What the host does at `Switched`, once it has restated the range.
                    if matches!(
                        answer,
                        Some(crate::server::Local::Snapshot(SnapAnswer::Switched { .. }))
                    ) {
                        task.switching.switched(R2);
                    }
                    let sent = answered(&env, &follower).await;
                    while lock(&job).is_none() {
                        env.clock().sleep(Duration::from_millis(1)).await;
                    }
                    let job = lock(&job).take();
                    let right_key = store.engine().get(&key("k7x")).await.expect("a read");
                    let held_in_flight = lock(&held_in_flight).take();
                    let free = !task.switching.holds(R2);
                    (
                        right_key,
                        job,
                        (held_in_flight, waits_for_switched, free),
                        let_go,
                        sent,
                        store.applied(),
                    )
                });
                let name = format!("{case:?}, buggy: {buggy}, forgets: {forgets}");
                let (took, after_job) = job.expect("the job finished");
                assert_eq!(sent, Some(SnapshotStatus::Installed), "{name}");
                let at = |want: &dyn Fn(&TraceEvent) -> bool| {
                    trace.iter().position(|record| want(&record.event))
                };
                let numbered = at(
                    &|event| matches!(event, TraceEvent::TaskSpawned { name, .. } if *name == "span-install"),
                );
                let split = at(&|event| matches!(event, TraceEvent::RangeSplit { .. }));
                let switched = at(&|event| matches!(event, TraceEvent::SpanInstalled { .. }));
                let clause = install_clause(&trace, None);
                if buggy {
                    // The shape: the split lands between the numbering and the switch.
                    assert!(
                        numbered < split && split < switched && numbered.is_some(),
                        "{name}: numbered at {numbered:?}, split at {split:?}, switched at \
                         {switched:?}"
                    );
                    assert!(took, "{name}: the split takes inside the switch");
                    assert_eq!(switches(&trace), vec![r2_replaced("k9")], "{name}");
                    assert!(right_key.is_none(), "{name}: R9's key is gone");
                    let why = clause.expect_err("check 8's install clause catches the switch");
                    assert!(
                        why.contains("one owner per key") && why.contains("its replica of range 9"),
                        "{name}: {why}"
                    );
                    if case.next {
                        // The switch's restatement takes the store back below the job's entry
                        // only where it may move down, as before D-126; D-126's rule, in the
                        // tree since the Stage C integration, keeps the entry the job applied.
                        let kept = if forgets { case.snapshot } else { SPLIT + 1 };
                        assert_eq!(
                            (after_job, applied),
                            (SPLIT + 1, kept),
                            "{name}: the switch's restatement of the store past the job's entry"
                        );
                    }
                } else {
                    assert_eq!(took, case.took, "{name}: whether the split took here");
                    match case.meets {
                        // The apply waited out the switch, and the host's `Switched` after
                        // it: it took nothing, and traced nothing, inside either.
                        Meets::AfterTheNumbering => {
                            assert!(waits_for_switched, "{name}: the job waits for `Switched`");
                            assert_eq!(split, None, "{name}: the entry is the install's");
                        }
                        // The switch waited for the apply: its numbering, if it switched,
                        // comes after the split, which held the range while in flight.
                        Meets::InFlightAtTheSwitch => {
                            assert_eq!(held_in_flight, Some(true), "{name}: the split held R2");
                            assert!(
                                split.is_some()
                                    && numbered.is_none_or(|numbered| split < Some(numbered)),
                                "{name}: split at {split:?}, numbered at {numbered:?}"
                            );
                        }
                    }
                    let expected = case
                        .switched
                        .map(r2_replaced)
                        .into_iter()
                        .collect::<Vec<_>>();
                    assert_eq!(
                        switches(&trace),
                        expected,
                        "{name}: what the switch replaced"
                    );
                    assert_eq!(
                        right_key.is_some(),
                        case.took,
                        "{name}: R9's key stays where R9 is made here, and goes with the switch \
                         where no replica here owns it"
                    );
                    assert_eq!(
                        let_go,
                        case.switched.is_none(),
                        "{name}: the hold let go unswitched"
                    );
                    assert_eq!(applied, case.ends_at, "{name}: the store's applied index");
                    if case.meets == Meets::AfterTheNumbering {
                        assert_eq!(
                            after_job, case.ends_at,
                            "{name}: the job ends after the switch"
                        );
                    }
                    assert_eq!(clause, Ok(()), "{name}: check 8's install clause");
                }
                assert!(free, "{name}: nothing holds R2 once the job is done");
            }
        }
    }

    /// Check 8's install clause beside what the node holds, wherever in the trace the split of a
    /// range falls around that range's switch (D-220; route 4 of #225). R2 over `[k0, k9)` holds
    /// `k7x`, and an install brings its snapshot of after its split at 9. The split's apply begins
    /// at every point of the switch in turn, half a millisecond apart, on a disk of a millisecond
    /// or two an operation.
    ///
    /// Under `SplitAppliesInsideTheSwitch` a split that reads R2's descriptor before the switch
    /// makes R9, whose key the switch removes, unless the store has moved past the entry by then
    /// and refuses it. The clause names every run with an R9 that has lost its key, and no other.
    /// In some the split is traced before the switch, and in some after it, where the clause as
    /// it was saw nothing.
    ///
    /// On the correct node a split that begins there finds its entry covered by the install, and
    /// makes no R9.
    // D-220
    #[test]
    fn check_8_names_every_right_half_that_a_switch_emptied_wherever_its_split_is_traced() {
        const SPLIT: Index = 9;
        /// Whether the node holds R9, and whether it holds R9's key.
        type Held = (bool, bool);
        let run = |after: Duration, variants: NodeVariants| {
            on_a_node_with_a_disk(move |env| async move {
                let parent = described(R2, "k0", "k9", 1);
                let (mut task, store, _local, _follower) =
                    task_on(&env, R2, std::slice::from_ref(&parent)).await;
                task.variants = variants;
                let mut first = ananke_storage::WriteBatch::new();
                first.put(KeyPrefix::group(R2.get()).descriptor_key(), parent.encode());
                store.apply(1, first).await.expect("an apply");
                for index in 2..SPLIT {
                    let nothing = ananke_storage::WriteBatch::new();
                    store.apply(index, nothing).await.expect("an apply");
                }
                one_key(&store, "k7x").await;
                let at = Identity {
                    term: 2,
                    last_index: 30,
                    last_term: 2,
                    take: TAKE,
                };
                let staged = completed(&mut task, R2, at);
                let left = described(R2, "k0", "k5", 2);
                checkpoint_with(&env, R2, 30, Some(&left), &["k0x"], &staged).await;
                let ended = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let split = {
                    let wired = (
                        task.descriptors.clone(),
                        task.snaps.clone(),
                        task.switching.clone(),
                        variants,
                    );
                    let (env, store, ended) = (env.clone(), store.clone(), ended.clone());
                    async move {
                        env.clock().sleep(after).await;
                        let (by, at) = (crate::server::SplitBy::a_voter(), (SPLIT, &b"k5"[..]));
                        let _ =
                            crate::server::split_tried(&env, &store, wired, by, (R2, R9), at).await;
                        ended.store(true, std::sync::atomic::Ordering::SeqCst);
                    }
                };
                *lock(&task.at_the_numbering) = Some(Box::pin(split));
                task.finish(R2, FOLLOWER, r2_repair(), env.decision()).await;
                // What the host does at `Switched`.
                task.switching.switched(R2);
                while !ended.load(std::sync::atomic::Ordering::SeqCst) {
                    env.clock().sleep(Duration::from_millis(1)).await;
                }
                let held = lock(&task.descriptors).contains_key(&R9);
                let kept = store.engine().get(&key("k7x")).await.expect("a read");
                (held, kept.is_some())
            })
        };
        let late = Duration::from_millis(400);
        let (alone, trace): (Held, _) = run(late, NodeVariants::correct());
        assert_eq!(alone, (false, false), "an install that meets no split");
        let at = |want: &dyn Fn(&TraceEvent) -> bool| {
            let found = trace.iter().find(|record| want(&record.event));
            found.expect("the install is traced").at
        };
        let read_back = at(&|event| matches!(event, TraceEvent::RaftSnapshot { taken: false, .. }));
        let length = read_back.duration_since(at(&numbers_a_switch));
        assert!(length < late, "the install takes {length:?}");

        for variants in [
            NodeVariants::correct(),
            NodeVariants::of(&[NodeVariant::SplitAppliesInsideTheSwitch]),
        ] {
            // The runs whose R9 has no key, by whether its split is traced before the switch.
            let mut emptied = [0, 0];
            let points = (0..).map(|point| Duration::from_micros(500) * point);
            for after in points.take_while(|after| *after < length) {
                let ((held, kept), trace) = run(after, variants);
                // The node's start, which the trace of its task alone does not have: what follows
                // it is no restatement, so the install's read-back is read as one.
                let started = ananke_env::sim::TraceRecord {
                    event: TraceEvent::RangesRestated {
                        ranges: vec![R2.get()],
                        run: 1,
                        departed: Vec::new(),
                    },
                    ..trace[0].clone()
                };
                let clause = install_clause(&trace, Some(started));
                assert_eq!(
                    clause.is_err(),
                    held && !kept,
                    "{variants}, a split {after:?} after the numbering: R9 is here: {held}, its \
                     key: {kept}, check 8: {clause:?}"
                );
                if held && !kept {
                    let of = |want: &dyn Fn(&TraceEvent) -> bool| {
                        trace.iter().position(|record| want(&record.event))
                    };
                    let split = of(&|event| matches!(event, TraceEvent::RangeCreated { .. }));
                    let switch = of(&|event| matches!(event, TraceEvent::SpanInstalled { .. }));
                    emptied[usize::from(split > switch)] += 1;
                }
            }
            println!("{variants}, an install of {length:?}: R9 without its key {emptied:?} times");
            let found = emptied.map(|runs| runs > 0);
            assert_eq!(
                found,
                [!variants.is_correct(); 2],
                "{variants}: {emptied:?}"
            );
        }
    }

    /// Whether the engine numbered a switch at `event`: it spawns the task that makes it.
    // D-214
    fn numbers_a_switch(event: &TraceEvent) -> bool {
        matches!(event, TraceEvent::TaskSpawned { name, .. } if *name == "span-install")
    }

    /// Where the split of R2 lands against the install into a placeholder in its right span.
    // D-214
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Lands {
        /// It is over between the install's two questions of the overlap rule.
        BetweenTheQuestions,
        /// Its batch is being written when the install comes to its second question.
        AtTheSecond,
        /// It begins once the engine has numbered the install's switch, and before the switch.
        AfterTheNumbering,
        /// It begins once the engine has refused the install's switch, since a removal somewhere
        /// else has the engine, which makes one switch at a time.
        AfterTheRefusal,
    }

    /// An install into a placeholder and the split of R2 that makes the right half R9 meet on
    /// one node (D-214). The node lost its store, and R2 came back by its log. It holds no
    /// descriptor, so the host's table does not name it, and the overlap rule lets the install
    /// in beside it. The split at 9, through the real
    /// [`ServerApplier::split`](crate::server::split_applied_by), cuts configuration's
    /// `[k0, k9)` at `k5`. The install brings R9, or R12, which R9 split into since at `k7`. Its
    /// snapshot is at 40 in term 2, with a descriptor of generation 4 and the key `k7x`. On a
    /// disk of a millisecond or two an operation, so a switch takes tens of them.
    ///
    /// On the correct node each waits for the other, whichever is first, and one range is made
    /// in R9's span, once. A split that begins once the install is numbered waits until the
    /// range is in the table, and leaves it as the snapshot made it. An install that finds the
    /// split in flight waits for it, and one that comes later sees what it left. On node 1, a
    /// voter, the split has made R9, and the install is refused as an overlap. On node 4, which
    /// is no voter, the split has removed R9's span, and the install goes in. An install whose
    /// switch the engine refuses starts over, and lets go of its span at once: the split then
    /// applies as on a node that has nothing there.
    ///
    /// Under `SplitIgnoresHeldRightHalf` neither waits, and the install asks once. On node 1 the
    /// split and the install both make a range. If that is R9 twice, check 8's created-twice
    /// clause names it, and if the split came second, its state of R9 lies over the installed
    /// one. If it is R9 and R12, the overlap clause names them, and the install clause the
    /// switch, which replaced keys of R9. On node 4 a split that begins after the numbering waits
    /// for the engine alone, and then deletes the installed key. The install clause names it. An
    /// install that finds node 4's split in flight does not get the engine and starts over.
    // D-214
    #[test]
    fn an_install_and_a_split_that_meet_in_one_span_make_one_range_there() {
        use ananke_env::RangeCause;

        const SPLIT: Index = 9;
        const R12: RangeId = RangeId(12);
        /// The installed range as the node's engine holds it: its descriptor's generation, and
        /// the applied index and term its store opens at.
        type Stored = Option<(u64, Index, Term)>;
        struct Case {
            lands: Lands,
            id: ServerId,
            buggy: bool,
            sent: SnapshotStatus,
            /// What made a range, in order.
            created: &'static [RangeCause],
            /// Whether `k7x` is there at the end.
            key: bool,
            stored: Stored,
            /// The generation of the installed range's descriptor in the host's table.
            in_table: Option<u64>,
        }
        let installed: Stored = Some((4, 40, 2));
        let split: Stored = Some((2, SPLIT, 1));
        let case = |lands, id, buggy, sent, created, key, stored, in_table| Case {
            lands,
            id: ServerId(id),
            buggy,
            sent,
            created,
            key,
            stored,
            in_table,
        };
        let (between, second) = (Lands::BetweenTheQuestions, Lands::AtTheSecond);
        let (after, refused) = (Lands::AfterTheNumbering, Lands::AfterTheRefusal);
        let (once, by_split): (&[RangeCause], &[RangeCause]) =
            (&[RangeCause::Snapshot], &[RangeCause::Split]);
        let twice: &[RangeCause] = &[RangeCause::Split, RangeCause::Snapshot];
        let (done, overlaps) = (SnapshotStatus::Installed, SnapshotStatus::Overlaps);
        let restart = SnapshotStatus::Restart;
        // Where the split makes R9, what the node has of the installed range at the end: `alone`
        // and `named` after an install that was refused, and `over` after a split that came
        // second. The split makes no R12.
        let cases_of = |of: RangeId| {
            let (alone, named, over) = if of == R9 {
                (split, Some(2), split)
            } else {
                (None, None, installed)
            };
            [
                case(between, 1, false, overlaps, by_split, false, alone, named),
                case(between, 4, false, done, once, true, installed, Some(4)),
                case(second, 1, false, overlaps, by_split, false, alone, named),
                case(second, 4, false, done, once, true, installed, Some(4)),
                case(after, 1, false, done, once, true, installed, Some(4)),
                case(after, 4, false, done, once, true, installed, Some(4)),
                case(refused, 1, false, restart, by_split, false, alone, named),
                case(refused, 4, false, restart, &[], false, None, None),
                case(between, 1, true, done, twice, true, installed, Some(4)),
                case(between, 4, true, done, once, true, installed, Some(4)),
                case(second, 1, true, done, twice, true, installed, Some(4)),
                case(second, 4, true, restart, &[], false, None, None),
                case(after, 1, true, done, twice, true, over, Some(4)),
                case(after, 4, true, done, once, false, installed, Some(4)),
                case(refused, 1, true, restart, by_split, false, alone, named),
                case(refused, 4, true, restart, &[], false, None, None),
            ]
        };
        let cases = [R9, R12].map(|of| cases_of(of).map(|case| (of, case)));
        for (of, case) in cases.into_iter().flatten() {
            let (lands, id, buggy) = (case.lands, case.id, case.buggy);
            let range_variants = if buggy {
                RangeVariants::of(&[RangeVariant::SplitIgnoresHeldRightHalf])
            } else {
                RangeVariants::correct()
            };
            let ((sent, held_in_flight, key_there, stored, in_table, free), trace) =
                on_a_node_with_a_disk(move |env| async move {
                    let (mut task, store, _local, follower) = task_on(&env, R2, &[]).await;
                    task.range_variants = range_variants;
                    for index in 1..SPLIT {
                        store
                            .apply(index, ananke_storage::WriteBatch::new())
                            .await
                            .expect("an apply");
                    }
                    let source = PathBuf::from("/n1/staging-s3");
                    let start = if of == R9 { "k5" } else { "k7" };
                    let streamed = described(of, start, "k9", 4);
                    checkpoint_with(&env, of, 40, Some(&streamed), &["k7x"], &source).await;
                    let placeholder = Install {
                        range: of,
                        from: FOLLOWER,
                        at: Identity {
                            term: 2,
                            last_index: 40,
                            last_term: 2,
                            take: TAKE,
                        },
                        source,
                        spans: vec![KeyPrefix::group(of.get()).span()],
                        repair_in_switch: true,
                        reopens_engine: false,
                        adopted: false,
                    };
                    let took: Arc<std::sync::Mutex<Option<bool>>> = Arc::default();
                    let split = {
                        let wired = (
                            task.descriptors.clone(),
                            task.snaps.clone(),
                            task.switching.clone(),
                            NodeVariants::correct(),
                        );
                        let by = crate::server::SplitBy {
                            id,
                            range_variants,
                            configured: [(R2, described(R2, "k0", "k9", 1))].into(),
                            marks: task.marks.clone(),
                        };
                        let (env, store, took) = (env.clone(), store.clone(), took.clone());
                        async move {
                            let applied = crate::server::split_applied_by(
                                &env,
                                &store,
                                wired,
                                by,
                                (R2, R9),
                                (SPLIT, b"k5"),
                            )
                            .await;
                            *lock(&took) = Some(applied);
                        }
                    };
                    let held_in_flight: Arc<std::sync::Mutex<Option<bool>>> = Arc::default();
                    match lands {
                        Lands::BetweenTheQuestions => {
                            *lock(&task.at_the_switch) = Some(Box::pin(split));
                        }
                        Lands::AtTheSecond => {
                            let (env, switching, held_in_flight) =
                                (env.clone(), task.switching.clone(), held_in_flight.clone());
                            *lock(&task.at_the_switch) = Some(Box::pin(async move {
                                env.spawn("landing", split);
                                // Inside the split's write, a disk operation of a millisecond
                                // or more.
                                env.clock().sleep(Duration::from_micros(100)).await;
                                *lock(&held_in_flight) = Some(switching.holds(R9));
                            }));
                        }
                        Lands::AfterTheNumbering => {
                            *lock(&task.at_the_numbering) = Some(Box::pin(split));
                        }
                        Lands::AfterTheRefusal => {
                            let store = store.clone();
                            *lock(&task.at_the_switch) = Some(Box::pin(async move {
                                drop(store.engine().delete_range(key("x")..key("y")));
                            }));
                            *lock(&task.at_the_numbering) = Some(Box::pin(split));
                        }
                    }
                    task.install_placeholder(of, asker(FOLLOWER), placeholder)
                        .await;
                    while lock(&took).is_none() {
                        env.clock().sleep(Duration::from_millis(1)).await;
                    }
                    assert_eq!(*lock(&took), Some(true), "the split takes");
                    let sent = answered(&env, &follower).await;
                    let prefix = KeyPrefix::group(of.get());
                    let engine = store.engine();
                    let key_there = engine.get(&key("k7x")).await.expect("a read").is_some();
                    let descriptor = engine
                        .get(&prefix.descriptor_key())
                        .await
                        .expect("a read")
                        .map(|bytes| RangeDescriptor::decode(bytes).expect("a descriptor"));
                    let stored: Stored = match descriptor {
                        Some(descriptor) => {
                            let (made, _) = store.open_sibling(prefix).await.expect("its store");
                            Some((descriptor.generation, made.applied(), made.term()))
                        }
                        None => None,
                    };
                    let in_table = lock(&task.descriptors).get(&of).map(|made| made.generation);
                    let free = [R2, R9, of]
                        .iter()
                        .all(|range| !task.switching.holds(*range));
                    let held_in_flight = lock(&held_in_flight).take();
                    (sent, held_in_flight, key_there, stored, in_table, free)
                });
            let name = format!("{of:?}, {lands:?}, node {}, buggy: {buggy}", id.0);
            let created: Vec<RangeCause> = trace
                .iter()
                .filter_map(|record| match &record.event {
                    TraceEvent::RangeCreated { range, cause, .. } => {
                        let made = if *cause == RangeCause::Split { R9 } else { of };
                        assert_eq!(*range, made.get(), "{name}: what a {cause:?} makes");
                        Some(*cause)
                    }
                    _ => None,
                })
                .collect();
            let first = |want: &dyn Fn(&TraceEvent) -> bool| {
                trace.iter().position(|record| want(&record.event))
            };
            let last = |want: &dyn Fn(&TraceEvent) -> bool| {
                trace.iter().rposition(|record| want(&record.event))
            };
            let switches = |event: &TraceEvent| matches!(event, TraceEvent::SpanInstalled { .. });
            let makes = |event: &TraceEvent| matches!(event, TraceEvent::RangeCreated { .. });
            let splits = |event: &TraceEvent| matches!(event, TraceEvent::RangeSplit { .. });
            let split = first(&splits);
            assert!(split.is_some(), "{name}: the split is traced");
            // The meeting itself, before what it left.
            let installs = created.contains(&RangeCause::Snapshot);
            match (lands, buggy) {
                (Lands::BetweenTheQuestions, _) => assert!(
                    !installs || split < last(&numbers_a_switch),
                    "{name}: the split is over when the install gets its number"
                ),
                (Lands::AtTheSecond, _) => {
                    assert_eq!(
                        held_in_flight,
                        Some(!buggy),
                        "{name}: whether the split in flight holds R9"
                    );
                    assert!(
                        !installs || (split < last(&numbers_a_switch)) != buggy,
                        "{name}: whether the install waits for the split"
                    );
                }
                (Lands::AfterTheNumbering, false) => assert!(
                    first(&makes) < split,
                    "{name}: the split waits until the range is made"
                ),
                (Lands::AfterTheNumbering, true) if id == ServerId(1) => assert!(
                    first(&numbers_a_switch) < split && split < first(&switches),
                    "{name}: the split lands between the numbering and the switch"
                ),
                (Lands::AfterTheNumbering, true) => {}
                (Lands::AfterTheRefusal, _) => {
                    let removal = first(&numbers_a_switch);
                    assert!(
                        removal.is_some() && removal < split,
                        "{name}: the removal has the engine before the split comes"
                    );
                }
            }
            assert_eq!(sent, Some(case.sent), "{name}: what the sender is told");
            assert_eq!(created, case.created, "{name}: what made a range");
            assert_eq!(key_there, case.key, "{name}: the installed key");
            assert_eq!(stored, case.stored, "{name}: the range in the engine");
            assert_eq!(
                in_table, case.in_table,
                "{name}: the range in the host's table"
            );
            assert!(free, "{name}: nothing is held at the end");
            // Check 8, over the same trace.
            let mut checker = crate::invariants::Checker::new(true);
            checker.extend(&trace);
            let verdict = |fold| checker.verdict_of(fold);
            let twice = verdict(crate::invariants::Fold::CreatedTwice);
            let overlap = verdict(crate::invariants::Fold::Overlap);
            let removed = verdict(crate::invariants::Fold::InstallSpan);
            let both = case.created.len() == 2;
            assert_eq!(
                (twice.is_err(), overlap.is_err()),
                (both && of == R9, both && of == R12),
                "{name}: check 8's created-twice and overlap clauses: {twice:?}, {overlap:?}"
            );
            let deletes = buggy && lands == Lands::AfterTheNumbering && id == ServerId(4);
            assert_eq!(
                removed.is_err(),
                deletes || (both && of == R12),
                "{name}: check 8's install clause: {removed:?}"
            );
        }
    }

    /// A task that holds a range asks for the hold of one to its right, and never of one to its
    /// left or of the same again.
    // D-260: the order of two holds.
    #[test]
    fn the_second_hold_is_of_a_range_to_the_right_of_the_first() {
        let asks = |left: &'static str, right: &'static str| {
            std::panic::catch_unwind(move || SwitchOrSplit::left_first(&key(left), &key(right)))
        };
        assert!(asks("k3", "k5").is_ok());
        if cfg!(debug_assertions) {
            assert!(asks("k5", "k3").is_err());
            assert!(asks("k5", "k5").is_err());
        }
    }

    /// Whoever makes a replica of a range waits for the vote that the node's placeholder of it is
    /// writing, and makes the replica with that vote (SHARD.md §5, Q22). Both makers are the
    /// node's own: an install into the placeholder, and a split's apply. Each comes while the write
    /// has the hold of the range. The placeholder had promised an earlier term before, and that is
    /// what a maker that reads the promise before it has the hold gives its replica.
    // D-251
    #[test]
    fn a_replica_is_made_with_the_vote_that_is_on_its_way_to_the_disk_whoever_makes_it() {
        use crate::promise::Promise;

        const SPLIT: Index = 9;
        let promise = |term, vote| Promise {
            term,
            vote: Some(ServerId(vote)),
        };
        for by_split in [false, true] {
            let (steps, trace) = on_a_node(move |env| async move {
                let (mut task, store, _local, _follower) = task_on(&env, R2, &[]).await;
                for index in 1..SPLIT {
                    let nothing = ananke_storage::WriteBatch::new();
                    store.apply(index, nothing).await.expect("an apply");
                }
                let steps: Arc<std::sync::Mutex<Vec<String>>> = Arc::default();
                let say = |what: String| lock(&steps).push(what);
                let prefix = KeyPrefix::group(R9.get());
                let switching = task.switching.clone();
                switching.promised(R9, promise(3, 2));
                let hold = switching.try_enter(R9).expect("nobody has R9");
                env.spawn("vote", {
                    let (env, steps, prefix) = (env.clone(), steps.clone(), prefix.clone());
                    let (store, switching) = (store.clone(), switching.clone());
                    async move {
                        env.clock().sleep(Duration::from_millis(20)).await;
                        let mut batch = ananke_storage::WriteBatch::new();
                        let vote = Some(ServerId(3));
                        ananke_raft::store::promise_into(&prefix, 5, vote, &mut batch);
                        store.engine().write(batch, true).await.expect("written");
                        lock(&steps).push("the vote is written".to_owned());
                        switching.promised(R9, promise(5, 3));
                        hold.voted();
                    }
                });
                if by_split {
                    let wired = (
                        task.descriptors.clone(),
                        task.snaps.clone(),
                        switching.clone(),
                        NodeVariants::correct(),
                    );
                    let by = crate::server::SplitBy {
                        id: ServerId(1),
                        range_variants: RangeVariants::correct(),
                        configured: [(R2, described(R2, "k0", "k9", 1))].into(),
                        marks: task.marks.clone(),
                    };
                    let split = (SPLIT, &b"k5"[..]);
                    let ranges = (R2, R9);
                    let took =
                        crate::server::split_applied_by(&env, &store, wired, by, ranges, split);
                    assert!(took.await, "the split takes");
                } else {
                    let source = PathBuf::from("/n1/staging-r9-s3");
                    let right = described(R9, "k5", "k9", 2);
                    checkpoint_of(&env, R9, 40, Some(&right), &source).await;
                    let install = Install {
                        range: R9,
                        from: FOLLOWER,
                        at: Identity {
                            term: 2,
                            last_index: 40,
                            last_term: 2,
                            take: TAKE,
                        },
                        source,
                        spans: vec![prefix.span()],
                        repair_in_switch: true,
                        reopens_engine: false,
                        adopted: false,
                    };
                    task.install_placeholder(R9, asker(FOLLOWER), install).await;
                }
                let (made, _) = store.open_sibling(prefix).await.expect("a store of R9");
                say(format!("R9 is in {:?}", (made.term(), made.vote())));
                say(format!(
                    "the node promises {:?}",
                    switching.promise(R9).term
                ));
                assert!(!switching.holds(R9), "the maker lets R9 go");
                lock(&steps).clone()
            });
            assert_eq!(
                steps,
                [
                    "the vote is written",
                    "R9 is in (5, Some(ServerId(3)))",
                    "the node promises 0",
                ],
                "by a split: {by_split}"
            );
            let made = trace.iter().filter(|record| {
                matches!(record.event, TraceEvent::RangeCreated { range, .. } if range == R9.get())
            });
            assert_eq!(made.count(), 1, "by a split: {by_split}");
        }
    }

    /// A split, and the collection of a range that the split's right half has split into, come one
    /// after the other (D-167). Node 1 is back from the loss of its store. It got R12, over
    /// `[k7, k9)`, before R2's log reached the split at `k5` that makes R9, and R12's group has
    /// left the node out since. Its collection begins 15 ms into a run, and the split comes at
    /// each millisecond from the first to the eightieth.
    ///
    /// Where the split is first it finds R12 and makes nothing, and the collection ends or is put
    /// off. Where the collection is first the split waits for it, finds nothing and makes R9.
    /// Check 8 passes each time. Without the hold of R12's span the split can find R12 after the
    /// trace has it gone. It makes nothing, and check 8 misses an R9 on node 1.
    // D-167
    #[test]
    fn a_split_and_the_collection_of_a_part_of_its_right_half_come_one_after_the_other() {
        use crate::collection::{Candidate, QuietRanges, RemovalProof};
        use crate::invariants::Fold;

        const SPLIT: Index = 9;
        const R12: RangeId = RangeId(12);
        let mut seen: BTreeMap<(bool, bool), u64> = BTreeMap::new();
        for at in 0..80 {
            let mut config = ananke_env::sim::SimConfig::new(at);
            config.fs.latency_min = Duration::from_millis(1);
            config.fs.latency_max = Duration::from_millis(2);
            let (collected, trace) = on_a_node_of(config, move |env| async move {
                let part = described(R12, "k7", "k9", 4);
                let (mut task, store, _local, _follower) =
                    task_on(&env, R2, std::slice::from_ref(&part)).await;
                for index in 1..SPLIT {
                    store
                        .apply(index, ananke_storage::WriteBatch::new())
                        .await
                        .expect("an apply");
                }
                let prefix = KeyPrefix::group(R12.get());
                let (held, _) = store.open_sibling(prefix.clone()).await.expect("its store");
                let mut writes = ananke_storage::WriteBatch::new();
                writes.put(prefix.descriptor_key(), part.encode());
                writes.put(key("k8"), Bytes::from_static(b"v"));
                held.apply(1, writes).await.expect("an apply");
                env.trace(TraceEvent::RangeDescriptor {
                    range: R12.get(),
                    index: 1,
                    applied: 1,
                    start: part.start.clone(),
                    end: part.end.clone(),
                    generation: part.generation,
                    voters: vec![1, 2, 3],
                    state: part.state.clone(),
                });
                let last_contact = env.clock().now();
                let quiet = QuietRanges::silent_since(R12, last_contact);
                task.quiet = Some(Arc::new(std::sync::Mutex::new(quiet)));
                let proof = RemovalProof {
                    excluded_at: 5,
                    seq: 18,
                    open: Vec::new(),
                    heir: None,
                    candidate: Candidate {
                        descriptor: part,
                        node: ServerId(1),
                        incarnation: held.incarnation(),
                        last_contact,
                    },
                };
                lock(&task.stores).insert(R12, Arc::new(held));
                let took: Arc<std::sync::Mutex<Option<bool>>> = Arc::default();
                env.spawn("split", {
                    let wired = (
                        task.descriptors.clone(),
                        task.snaps.clone(),
                        task.switching.clone(),
                        NodeVariants::correct(),
                    );
                    let by = crate::server::SplitBy {
                        id: ServerId(1),
                        range_variants: RangeVariants::correct(),
                        configured: [(R2, described(R2, "k0", "k9", 1))].into(),
                        marks: task.marks.clone(),
                    };
                    let (env, took) = (env.clone(), took.clone());
                    async move {
                        env.clock().sleep(Duration::from_millis(at)).await;
                        let ranges = (R2, R9);
                        let split = (SPLIT, &b"k5"[..]);
                        let applied =
                            crate::server::split_applied_by(&env, &store, wired, by, ranges, split)
                                .await;
                        // As the node's apply loop traces the entry.
                        env.trace(TraceEvent::RaftApply {
                            server: 1,
                            range: R2.get(),
                            index: SPLIT,
                            entry_term: 1,
                            hash: 0,
                            key: None,
                            effect: ananke_env::ApplyEffect::Took,
                        });
                        *lock(&took) = Some(applied);
                    }
                });
                env.clock().sleep(Duration::from_millis(15)).await;
                let collected = task
                    .collect(Collection::Proven(proof))
                    .await
                    .expect("the engine stays up");
                while lock(&took).is_none() {
                    env.clock().sleep(Duration::from_millis(1)).await;
                }
                assert_eq!(*lock(&took), Some(true), "the split takes");
                collected
            });
            let first = |is: &dyn Fn(&TraceEvent) -> bool| {
                trace.iter().position(|record| is(&record.event))
            };
            let split = first(&|event| matches!(event, TraceEvent::RangeSplit { .. }));
            let gone = first(&|event| matches!(event, TraceEvent::RangeRemoved { .. }));
            let made = first(&|event| matches!(event, TraceEvent::RangeCreated { range: 9, .. }));
            // Another node made R12 at R9's own split: what says that it is a part of R9.
            let mut checker = crate::invariants::Checker::new(true);
            checker.push(&ananke_env::sim::TraceRecord {
                at: ananke_env::Instant::from_nanos(0),
                decided: ananke_env::Instant::from_nanos(0),
                node: Some(ananke_env::NodeId::new(2)),
                event: TraceEvent::RangeCreated {
                    range: R12.get(),
                    cause: ananke_env::RangeCause::Split,
                    parent: Some(R9.get()),
                    start: key("k7"),
                    end: key("k9"),
                    generation: 4,
                    voters: vec![1, 2, 3],
                    floor_index: 20,
                    floor_term: 1,
                    incarnation: 1,
                },
            });
            checker.extend(&trace);
            for fold in [Fold::RightHalf, Fold::Overlap, Fold::CreatedTwice] {
                assert_eq!(checker.verdict_of(fold), Ok(()), "split at {at} ms");
            }
            assert_eq!(gone.is_some(), collected, "split at {at} ms");
            assert_eq!(
                made.is_some(),
                gone.is_some_and(|gone| Some(gone) < split),
                "split at {at} ms: R9 is made where R12 is gone, and only there"
            );
            *seen.entry((made.is_some(), collected)).or_default() += 1;
        }
        println!("a split and a collection: (R9 is made, R12 is collected) {seen:?}");
        for way in [(false, true), (false, false), (true, true)] {
            assert!(seen.contains_key(&way), "no run went {way:?}: {seen:?}");
        }
    }

    /// Two that may each make a replica wait for each other where their spans share a key, and
    /// nowhere else (D-214). R9 is being made over `[k5, k7)` and is let go after 5 ms. A range
    /// next to it on either side does not wait. One that shares a key with it does, whether it
    /// reaches past the start, past the end or past both, and so does R9 itself, wherever it is
    /// made. One that waits holds nothing meanwhile, and nothing is held at the end.
    // D-214
    #[test]
    fn two_that_make_a_replica_wait_where_their_spans_meet_and_nowhere_else() {
        const HELD: Duration = Duration::from_millis(5);
        let (waits, _) = on_a_node(|env| async move {
            let switching: Arc<SwitchOrSplit> = Arc::default();
            let mut waits = Vec::new();
            for (range, from, to) in [
                (R5, "k0", "k5"),
                (R5, "k7", "k9"),
                (R5, "k0", "k6"),
                (R5, "k6", "k9"),
                (R5, "k0", "k9"),
                (R9, "k7", "k9"),
            ] {
                let made = switching.enter_to_make(&env, R9, key("k5")..key("k7"));
                let made = made.await;
                env.spawn("made", {
                    let (env, switching) = (env.clone(), switching.clone());
                    async move {
                        env.clock().sleep(HELD / 2).await;
                        assert!(!switching.holds(R5), "one that waits holds nothing");
                        assert_eq!(lock(&switching.state).spans.len(), 1, "nor a span");
                        env.clock().sleep(HELD / 2).await;
                        drop(made);
                    }
                });
                let asked = env.clock().now();
                let inside = switching.enter_to_make(&env, range, key(from)..key(to));
                drop(inside.await);
                waits.push(env.clock().now() >= asked + HELD);
                env.clock().sleep(HELD * 2).await;
                assert!(!switching.holds(R5) && !switching.holds(R9));
                assert!(lock(&switching.state).spans.is_empty());
            }
            waits
        });
        assert_eq!(waits, [false, false, true, true, true, true]);
    }

    /// What ends each hold of a span. R9 is made over `[k5, k7)`, and an install of R2 has given
    /// up `[k3, k5)`. The host's step of R2 frees that span and no other. A step of a range that
    /// was not handed to the host frees nothing, whoever holds it. A range that had no descriptor
    /// before its switch gives up no span, and is held until its step all the same. A collection
    /// takes its hold as `try_enter_over` does here, so it gets a span only once it is free.
    // D-214, D-167, D-220
    #[test]
    fn the_hosts_step_lets_go_of_its_own_ranges_span_and_of_no_other() {
        let _ = on_a_node(|env| async move {
            let switching: Arc<SwitchOrSplit> = Arc::default();
            let free = |range: RangeId, from: &str, to: &str| {
                switching
                    .try_enter_over(range, &(key(from)..key(to)))
                    .is_some()
            };
            let made = switching.enter_to_make(&env, R9, key("k5")..key("k7"));
            let made = made.await;
            let gave_up = key("k3")..key("k5");
            let inside = switching.enter(&env, R2).await;
            inside.until_switched(Some(gave_up.clone()));
            assert!(switching.holds(R2) && !free(R2, "k0", "k1"), "R2 itself");
            assert!(!free(R5, "k4", "k5"), "what R2 gave up, before the step");
            assert!(!free(R5, "k6", "k8"), "R9's span, beside R2's switch");
            // R9 is held, and not by the host.
            switching.switched(R9);
            assert!(switching.holds(R9) && !free(R5, "k6", "k8"));
            switching.switched(R2);
            assert!(!switching.holds(R2) && free(R5, "k4", "k5"), "the step");
            assert!(switching.holds(R9) && !free(R5, "k6", "k8"), "R9 still");
            // Another holds R2 now, over the same span.
            let again = switching.enter_to_make(&env, R2, gave_up).await;
            switching.switched(R2);
            assert!(switching.holds(R2) && !free(R5, "k4", "k5"));
            // One that had no descriptor.
            switching.enter(&env, R5).await.until_switched(None);
            assert!(switching.holds(R5) && !free(R5, "k8", "k9"));
            switching.switched(R5);
            assert!(free(R5, "k8", "k9"));
            drop((made, again));
            let state = lock(&switching.state);
            assert!(state.held.is_empty() && state.spans.is_empty());
            assert!(state.until_switched.is_empty());
        });
    }

    /// A split's two holds make no circle with a switch of its range (D-214). R9 is here, its
    /// switch is made, and the host has not stepped it, so R9 is held until then. The split of
    /// R2 holds R2 and waits for R9. An install of R2's snapshot, from after the split, waits
    /// for R2. Once the host steps R9's `Switched` the split applies, finds R9 and leaves it,
    /// and then R2's switch replaces the left half that the split left.
    // D-214
    #[test]
    fn a_split_that_waits_for_its_right_half_and_its_ranges_switch_both_end() {
        const SPLIT: Index = 9;
        let ((waiting, sent, key_there, free), trace) = on_a_node_with_a_disk(|env| async move {
            let right = described(R9, "k5", "k9", 4);
            let (mut task, store, _local, follower) =
                task_on(&env, R2, std::slice::from_ref(&right)).await;
            for index in 1..SPLIT {
                store
                    .apply(index, ananke_storage::WriteBatch::new())
                    .await
                    .expect("an apply");
            }
            one_key(&store, "k7x").await;
            task.switching.enter(&env, R9).await.until_switched(None);
            let at = Identity {
                term: 2,
                last_index: 30,
                last_term: 2,
                take: TAKE,
            };
            let Landing::Complete(install) = task.plan.on_chunk(R2, FOLLOWER, at, 16, true, &ONCE)
            else {
                panic!("the stream completes");
            };
            let left = described(R2, "k0", "k5", 2);
            checkpoint_with(&env, R2, 30, Some(&left), &["k0x"], &install.source).await;
            task.receiving.entry((R2, FOLLOWER)).or_default().pending =
                Some((install, asker(FOLLOWER).sender));
            let took: Arc<std::sync::Mutex<Option<bool>>> = Arc::default();
            env.spawn("split", {
                let wired = (
                    task.descriptors.clone(),
                    task.snaps.clone(),
                    task.switching.clone(),
                    NodeVariants::correct(),
                );
                let by = crate::server::SplitBy {
                    id: ServerId(1),
                    range_variants: RangeVariants::correct(),
                    configured: [(R2, described(R2, "k0", "k9", 1))].into(),
                    marks: task.marks.clone(),
                };
                let (env, store, took) = (env.clone(), store.clone(), took.clone());
                async move {
                    let applied = crate::server::split_applied_by(
                        &env,
                        &store,
                        wired,
                        by,
                        (R2, R9),
                        (SPLIT, b"k5"),
                    )
                    .await;
                    *lock(&took) = Some(applied);
                }
            });
            // The host steps R9's `Switched` long after both began to wait.
            let waiting: Arc<std::sync::Mutex<Option<(bool, bool)>>> = Arc::default();
            env.spawn("host", {
                let (env, switching) = (env.clone(), task.switching.clone());
                let (took, waiting) = (took.clone(), waiting.clone());
                let installing = task.installing.clone();
                async move {
                    env.clock().sleep(Duration::from_millis(200)).await;
                    let split_waits = switching.holds(R2) && lock(&took).is_none();
                    *lock(&waiting) = Some((split_waits, installing.now()));
                    switching.switched(R9);
                }
            });
            task.finish(R2, FOLLOWER, r2_repair(), env.decision()).await;
            assert_eq!(
                *lock(&took),
                Some(true),
                "the split takes, before R2's switch"
            );
            // What the host does at R2's own `Switched`.
            task.switching.switched(R2);
            let sent = answered(&env, &follower).await;
            let key_there = store
                .engine()
                .get(&key("k7x"))
                .await
                .expect("a read")
                .is_some();
            let free = !task.switching.holds(R2) && !task.switching.holds(R9);
            let waiting = lock(&waiting).take();
            (waiting, sent, key_there, free)
        });
        assert_eq!(
            waiting,
            Some((true, true)),
            "200 ms on, the split holds R2 and waits for R9, and R2's install is still being made"
        );
        assert_eq!(sent, Some(SnapshotStatus::Installed));
        assert_eq!(
            switches(&trace),
            vec![r2_replaced("k5")],
            "R2's switch replaces the left half"
        );
        assert!(key_there, "R9's key stays");
        assert!(
            !trace
                .iter()
                .any(|record| matches!(record.event, TraceEvent::RangeCreated { .. })),
            "R9 is not made again"
        );
        assert!(free, "nothing is held at the end");
    }

    /// A split and the removal of its right half meet on one node (D-211). R9 is here at
    /// generation 4, and its range has left the node out at generation 5. R2 came back to the
    /// node by its log, which reaches the split that made R9 at generation 2. The split begins
    /// while the removal writes its mark. It waits for R9's hold, and asks only then whether R9
    /// is here and what the mark says. So it makes no R9, and writes R2's half alone.
    // D-211
    #[test]
    fn a_split_that_waits_for_the_removal_of_its_right_half_makes_none() {
        use crate::collection::{Candidate, QuietRanges, RemovalProof};

        const SPLIT: Index = 9;
        let ((collected, waited, took, left, right, table), trace) =
            on_a_node_with_a_disk(|env| async move {
                let (mut task, store, _local, _follower) = task_on(&env, R2, &[]).await;
                for index in 1..SPLIT {
                    store
                        .apply(index, ananke_storage::WriteBatch::new())
                        .await
                        .expect("an apply");
                }
                let prefix = KeyPrefix::group(R9.get());
                let held = described(R9, "k5", "k9", 4);
                let (r9, _) = store
                    .open_sibling(prefix.clone())
                    .await
                    .expect("R9's store");
                let r9 = Arc::new(r9);
                let mut writes = ananke_storage::WriteBatch::new();
                writes.put(prefix.descriptor_key(), held.encode());
                r9.apply(1, writes).await.expect("an apply");
                lock(&task.stores).insert(R9, r9.clone());
                lock(&task.descriptors).insert(R9, held.clone());
                let last_contact = env.clock().now();
                let quiet = QuietRanges::silent_since(R9, last_contact);
                task.quiet = Some(Arc::new(std::sync::Mutex::new(quiet)));
                let proof = RemovalProof {
                    excluded_at: 5,
                    seq: 18,
                    open: Vec::new(),
                    heir: None,
                    candidate: Candidate {
                        descriptor: held,
                        node: ServerId(1),
                        incarnation: r9.incarnation(),
                        last_contact,
                    },
                };
                // Whether the split began inside the removal, and then whether it took.
                let began: Arc<std::sync::Mutex<Option<bool>>> = Arc::default();
                let took: Arc<std::sync::Mutex<Option<bool>>> = Arc::default();
                env.spawn("split", {
                    let wired = (
                        task.descriptors.clone(),
                        task.snaps.clone(),
                        task.switching.clone(),
                        NodeVariants::correct(),
                    );
                    let by = crate::server::SplitBy {
                        id: ServerId(1),
                        range_variants: RangeVariants::correct(),
                        configured: [(R2, described(R2, "k0", "k9", 1))].into(),
                        marks: task.marks.clone(),
                    };
                    let (env, store) = (env.clone(), store.clone());
                    let (began, took) = (began.clone(), took.clone());
                    async move {
                        env.clock().sleep(Duration::from_micros(500)).await;
                        *lock(&began) = Some(wired.2.holds(R9));
                        let (ranges, at) = ((R2, R9), (SPLIT, b"k5".as_slice()));
                        let applied =
                            crate::server::split_applied_by(&env, &store, wired, by, ranges, at)
                                .await;
                        *lock(&took) = Some(applied);
                    }
                });
                let collected = task
                    .collect(Collection::Proven(proof))
                    .await
                    .expect("the engine stays up");
                let waited = *lock(&began) == Some(true) && lock(&took).is_none();
                while lock(&took).is_none() {
                    env.clock().sleep(Duration::from_millis(1)).await;
                }
                let took = *lock(&took);
                let stored = |range: RangeId| {
                    let key = KeyPrefix::group(range.get()).descriptor_key();
                    let engine = store.engine().clone();
                    async move {
                        let bytes = engine.get(&key).await.expect("a read");
                        bytes.map(|bytes| RangeDescriptor::decode(bytes).expect("a descriptor"))
                    }
                };
                let (left, right) = (stored(R2).await, stored(R9).await);
                let table: Vec<RangeId> = lock(&task.descriptors).keys().copied().collect();
                (collected, waited, took, left, right, table)
            });
        assert!(collected && waited, "the split waits for the removal");
        assert_eq!(took, Some(true), "the split takes");
        let left = left.expect("R2 has a descriptor now");
        assert_eq!((left.generation, left.end), (2, key("k5")));
        assert_eq!(right, None, "nothing of R9 is made again");
        assert_eq!(table, [R2], "the host's table");
        let made = |record: &&ananke_env::sim::TraceRecord| {
            matches!(record.event, TraceEvent::RangeCreated { .. })
        };
        assert_eq!(trace.iter().filter(made).count(), 0);
    }

    /// Route 2 of #225: a placeholder's install that this task admits between another range's
    /// switch and the step in which the host takes that switch in (D-220).
    ///
    /// `/n1` hosts R2 at configuration's `[k0, k9)` with no descriptor. Stream A, R2's pre-split
    /// snapshot over `[k0, k9)`, switches down D-128's path. A stream of R9's placeholder over
    /// `[k5, k9)` completes before the host steps `Switched(A)`. Then comes stream B, R2's
    /// post-split snapshot over `[k0, k5)`, and R9's leader streams again.
    ///
    /// On the correct node the host's table holds R2 from A's switch on, so R9's first stream is
    /// refused under the overlap rule. B replaces what R2 held, and R9's second stream makes R9
    /// beside it.
    ///
    /// Under `JobsRunInsideTheSwitch` the table has no R2 until `Switched(A)`. R9's first stream
    /// sees no overlap and makes R9 with its key. Then the table holds R2 over both, B is
    /// admitted, since its span overlaps nothing, and replaces the wide descriptor's span. R9's
    /// key goes, and check 8's install clause names it. Nothing brings it back: R9's leader feeds
    /// a replica that says it has it.
    // PROPOSED(D-133): asserted open until D-220.
    // D-220
    #[test]
    fn a_placeholder_admitted_before_the_host_steps_switched_sees_the_range_that_switched() {
        #[derive(Debug, PartialEq, Eq)]
        struct Seen {
            /// Whether the host's table holds R2 at the end of A's install.
            in_the_table: bool,
            /// Whether R9 is here after its first stream, and after its second.
            made: [bool; 2],
            /// Whether R9's key is, after each of the same two and after B between them.
            key: [bool; 3],
        }
        let run = |variants: NodeVariants| {
            on_a_node(move |env| async move {
                let wide = described(R2, "k0", "k9", 1);
                let left = described(R2, "k0", "k5", 2);
                let right = described(R9, "k5", "k9", 2);
                let (mut task, store, local, _follower) = task_on(&env, R2, &[]).await;
                task.variants = variants;
                let stream = |index: Index| Identity {
                    term: 2,
                    last_index: index,
                    last_term: 2,
                    take: TAKE,
                };
                let r9 = |index: Index| Install {
                    range: R9,
                    from: FOLLOWER,
                    at: stream(index),
                    source: PathBuf::from("/n1/staging-r9-s3"),
                    spans: vec![KeyPrefix::group(R9.get()).span()],
                    repair_in_switch: true,
                    reopens_engine: false,
                    adopted: false,
                };
                let mut made = Vec::new();
                let mut kept = Vec::new();

                let staged = completed(&mut task, R2, stream(30));
                checkpoint_with(&env, R2, 30, Some(&wide), &["k0x"], &staged).await;
                task.finish(R2, FOLLOWER, r2_repair(), env.decision()).await;
                let Some(crate::server::Local::Snapshot(SnapAnswer::Switched {
                    descriptor: Some(switched),
                    ..
                })) = local.remove_first(|_| true)
                else {
                    panic!("stream A switched");
                };
                let in_the_table = lock(&task.descriptors).contains_key(&R2);

                let first = r9(40);
                checkpoint_with(&env, R9, 40, Some(&right), &["k7x"], &first.source).await;
                task.install_placeholder(R9, asker(FOLLOWER), first).await;
                made.push(lock(&task.stores).contains_key(&R9));
                kept.push(store.engine().get(&key("k7x")).await.expect("a read"));

                // What the host does at `Switched(A)`, then stream B.
                if variants.contains(NodeVariant::JobsRunInsideTheSwitch) {
                    lock(&task.descriptors).insert(R2, *switched);
                }
                task.switching.switched(R2);
                let staged = completed(&mut task, R2, stream(50));
                checkpoint_with(&env, R2, 50, Some(&left), &["k0x"], &staged).await;
                task.finish(R2, FOLLOWER, r2_repair(), env.decision()).await;
                kept.push(store.engine().get(&key("k7x")).await.expect("a read"));
                // And at `Switched(B)`, which lets go of the part that B gave up.
                task.switching.switched(R2);

                let second = r9(60);
                checkpoint_with(&env, R9, 60, Some(&right), &["k7x"], &second.source).await;
                task.install_placeholder(R9, asker(FOLLOWER), second).await;
                made.push(lock(&task.stores).contains_key(&R9));
                kept.push(store.engine().get(&key("k7x")).await.expect("a read"));
                Seen {
                    in_the_table,
                    made: [made[0], made[1]],
                    key: [0, 1, 2].map(|at| kept[at].is_some()),
                }
            })
        };
        let raft9 = KeyPrefix::group(R9.get()).span();
        let r9_made = vec![(raft9.start, raft9.end), (key("k5"), key("k9"))];

        let (seen, trace) = run(NodeVariants::correct());
        assert_eq!(
            seen,
            Seen {
                in_the_table: true,
                made: [false, true],
                key: [false, false, true],
            }
        );
        assert_eq!(
            switches(&trace),
            [r2_replaced("k9"), r2_replaced("k9"), r9_made.clone()],
            "A's switch, B's over what R2 held, and R9's creation beside it"
        );
        assert_eq!(install_clause(&trace, None), Ok(()));
        let refusals = trace.iter().filter_map(|record| match &record.event {
            TraceEvent::RaftSnapshotStartOver { range, reason, .. } => Some((*range, *reason)),
            _ => None,
        });
        assert_eq!(
            refusals.collect::<Vec<_>>(),
            [(R9.get(), StartOver::Overlaps)],
            "R9's first stream"
        );

        let (seen, trace) = run(NodeVariants::of(&[NodeVariant::JobsRunInsideTheSwitch]));
        assert_eq!(
            seen,
            Seen {
                in_the_table: false,
                made: [true, true],
                key: [true, false, false],
            }
        );
        assert_eq!(
            switches(&trace),
            [r2_replaced("k9"), r9_made, r2_replaced("k9")],
            "A's switch, R9's creation, and B's switch over the wide descriptor"
        );
        let why = install_clause(&trace, None).expect_err("check 8's install clause fires");
        assert!(
            why.contains("one owner per key")
                && why.contains("an install of range 2 on node")
                && why.contains("its replica of range 9"),
            "B's switch, and not R9's creation: {why}"
        );
    }

    /// An install of R2 gives up part of its span, and a placeholder's install of R9 over that
    /// part comes right behind the switch. The trace has R2 over the whole span until the host
    /// steps `Switched`, [`LATER`] here, so an R9 made before that would overlap it in check 8. On
    /// the correct node R9's install waits for the step, R9 is made after it, and check 8 names
    /// nothing. Under `JobsRunInsideTheSwitch` the table has the whole span until the step, and the
    /// overlap rule refuses R9.
    // D-220
    #[test]
    fn a_placeholder_over_a_span_that_an_install_gave_up_waits_for_the_hosts_step() {
        const LATER: Duration = Duration::from_millis(200);
        let told = |env: &ananke_env::sim::SimEnv, of: &RangeDescriptor, applied: Index| {
            env.trace(TraceEvent::RaftRecovered {
                server: 1,
                range: of.range.get(),
                term: 2,
                applied,
                last_index: applied,
                incarnation: 7,
                state: ananke_env::RecoveredAs::Neither,
            });
            env.trace(TraceEvent::RangeDescriptor {
                range: of.range.get(),
                index: applied,
                applied,
                start: of.start.clone(),
                end: of.end.clone(),
                generation: of.generation,
                voters: of.voters.iter().map(|voter| voter.0).collect(),
                state: of.state.clone(),
            });
        };
        let run = |variants: NodeVariants| {
            on_a_node_with_a_disk(move |env| async move {
                let wide = described(R2, "k0", "k9", 1);
                told(&env, &wide, 1);
                env.trace(TraceEvent::RangesRestated {
                    ranges: vec![R2.get()],
                    run: 1,
                    departed: Vec::new(),
                });
                let (mut task, store, local, _follower) =
                    task_on(&env, R2, std::slice::from_ref(&wide)).await;
                task.variants = variants;
                let at = |index: Index| Identity {
                    term: 2,
                    last_index: index,
                    last_term: 2,
                    take: TAKE,
                };
                let left = described(R2, "k0", "k5", 2);
                let staged = completed(&mut task, R2, at(30));
                checkpoint_with(&env, R2, 30, Some(&left), &["k0x"], &staged).await;
                let first = Install {
                    range: R9,
                    from: FOLLOWER,
                    at: at(40),
                    source: PathBuf::from("/n1/staging-r9-s3"),
                    spans: vec![KeyPrefix::group(R9.get()).span()],
                    repair_in_switch: true,
                    reopens_engine: false,
                    adopted: false,
                };
                let right = described(R9, "k5", "k9", 2);
                checkpoint_with(&env, R9, 40, Some(&right), &["k7x"], &first.source).await;
                task.finish(R2, FOLLOWER, r2_repair(), env.decision()).await;
                let Some(crate::server::Local::Snapshot(SnapAnswer::Switched {
                    descriptor: Some(switched),
                    ..
                })) = local.remove_first(|_| true)
                else {
                    panic!("R2's install switched");
                };
                let asked = env.clock().now();
                env.clone().spawn("the host", {
                    let (env, descriptors) = (env.clone(), task.descriptors.clone());
                    let switching = task.switching.clone();
                    async move {
                        env.clock().sleep(LATER).await;
                        lock(&descriptors).insert(R2, (*switched).clone());
                        told(&env, &switched, 30);
                        switching.switched(R2);
                    }
                });
                task.install_placeholder(R9, asker(FOLLOWER), first).await;
                let took = env.clock().now().duration_since(asked);
                env.clock().sleep_until(asked + LATER * 2).await;
                let made = lock(&task.stores).contains_key(&R9);
                let its_key = store.engine().get(&key("k7x")).await.expect("a read");
                let free = lock(&task.switching.state).spans.is_empty()
                    && !task.switching.holds(R2)
                    && !task.switching.holds(R9);
                (made, its_key.is_some(), took >= LATER, free)
            })
        };
        for (variants, goes_in) in [
            (NodeVariants::correct(), true),
            (
                NodeVariants::of(&[NodeVariant::JobsRunInsideTheSwitch]),
                false,
            ),
        ] {
            let ((made, its_key, waited, free), trace) = run(variants);
            let mut checker = crate::invariants::Checker::new(true);
            checker.extend(&trace);
            assert_eq!(checker.verdict(), Ok(()), "{variants}");
            assert_eq!(
                (made, its_key, waited),
                (goes_in, goes_in, goes_in),
                "{variants}"
            );
            assert!(
                free,
                "{variants}: nothing is held once the host has stepped"
            );
        }
    }

    /// What an install read back is what stands in the span that its switch replaced, and not in
    /// the installed span alone. A write that lands between the numbering and the switch, in the
    /// part that the range gave up, leaves a key there. The read-back names it, beside the state
    /// of the installed span and as decided when the switch was numbered: that is how check 24
    /// sees it. A key from before the switch is gone, unless the switch replaced less than the
    /// range had: the last variant's replaces the narrower span that the task has copied. The
    /// read-back names that key apart from the later one.
    // D-220
    // D-216: by name, and by the number of its write.
    #[test]
    fn an_installs_read_back_covers_the_span_that_its_switch_replaced() {
        let copied = NodeVariants::of(&[NodeVariant::InstallReplacesCopiedSpan]);
        for variants in [
            NodeVariants::correct(),
            NodeVariants::of(&[NodeVariant::JobsRunInsideTheSwitch]),
            copied,
        ] {
            let (there, trace) = on_a_node_with_a_disk(move |env| async move {
                let wide = described(R2, "k0", "k9", 1);
                let (mut task, store, _local, _follower) =
                    task_on(&env, R2, std::slice::from_ref(&wide)).await;
                task.variants = variants;
                one_key(&store, "k6x").await;
                let at = Identity {
                    term: 2,
                    last_index: 30,
                    last_term: 2,
                    take: TAKE,
                };
                let left = described(R2, "k0", "k5", 2);
                if variants == copied {
                    let narrow = left.start.clone()..left.end.clone();
                    task.plan.host(R2, vec![store.prefix().span(), narrow]);
                }
                let staged = completed(&mut task, R2, at);
                checkpoint_with(&env, R2, 30, Some(&left), &["k0x"], &staged).await;
                let late = store.clone();
                *lock(&task.at_the_numbering) =
                    Some(Box::pin(async move { one_key(&late, "k7x").await }));
                task.finish(R2, FOLLOWER, r2_repair(), env.decision()).await;
                let left_there = store.engine().get(&key("k7x")).await.expect("a read");
                left_there.is_some()
            });
            assert!(there, "{variants}: the switch leaves a later write");
            let read = trace.iter().filter_map(|record| match record.event {
                TraceEvent::RaftSnapshotState { user_keys, .. } => Some(user_keys),
                _ => None,
            });
            assert_eq!(read.collect::<Vec<u64>>(), [1], "{variants}");
            let named = trace.iter().filter_map(|record| match &record.event {
                TraceEvent::RaftSnapshotLeft { older, newer, .. } => {
                    Some((older, newer, record.decided))
                }
                _ => None,
            });
            let named: Vec<_> = named.collect();
            let [(older, newer, numbered)] = named[..] else {
                panic!("{variants}: one read-back, and one record of what it left: {named:?}");
            };
            let left: &[Bytes] = if variants == copied {
                &[key("k6x")]
            } else {
                &[]
            };
            assert_eq!(older, left, "{variants}");
            assert_eq!(*newer, [key("k7x")], "{variants}");
            let switched = |record: &&ananke_env::sim::TraceRecord| {
                matches!(record.event, TraceEvent::SpanInstalled { .. })
            };
            let switched = trace.iter().find(switched).expect("a switch").at;
            assert!(numbered < switched, "{variants}: decided at the numbering");
        }
    }

    /// An install onto a replica the host holds a descriptor of replaces that descriptor's
    /// whole span, at the call and not only in [`switched_spans`] (#215): P over `[k0, k2)`
    /// takes its post-split snapshot over `[k0, k1)`, never having applied the split, and
    /// the key beyond the snapshot's span goes with the rest. A plant at the call site that
    /// replaced the snapshot's span alone passed every test of the tree, and left that key in
    /// the engine with no replica on the node owning it. The host's table has the snapshot's
    /// descriptor from the switch on, and the host is told which one that took the place of
    /// (D-220).
    // D-132
    // D-220: the table.
    #[test]
    fn an_install_onto_a_replica_with_a_descriptor_replaces_that_descriptors_whole_span() {
        let ((past_snapshot, in_snapshot), trace) = on_a_node(|env| async move {
            let parent = described(R2, "k0", "k2", 1);
            let left = described(R2, "k0", "k1", 2);
            let (mut task, store, local, _follower) =
                task_on(&env, R2, std::slice::from_ref(&parent)).await;
            one_key(&store, "k1x").await;
            let at = Identity {
                term: 2,
                last_index: 30,
                last_term: 2,
                take: TAKE,
            };
            let Landing::Complete(install) = task.plan.on_chunk(R2, FOLLOWER, at, 16, true, &ONCE)
            else {
                panic!("the stream completes");
            };
            checkpoint_with(&env, R2, 30, Some(&left), &["k0x"], &install.source).await;
            task.receiving.entry((R2, FOLLOWER)).or_default().pending =
                Some((install, asker(FOLLOWER).sender));
            task.finish(R2, FOLLOWER, r2_repair(), env.decision()).await;
            let past_snapshot = store.engine().get(&key("k1x")).await.expect("a read");
            let in_snapshot = store.engine().get(&key("k0x")).await.expect("a read");
            assert_eq!(lock(&task.descriptors).get(&R2), Some(&left), "the table");
            let Some(crate::server::Local::Snapshot(SnapAnswer::Switched {
                descriptor: Some(descriptor),
                before: Some(before),
                ..
            })) = local.remove_first(|_| true)
            else {
                panic!("the install switched, onto a descriptor");
            };
            assert_eq!(
                (*before, *descriptor),
                (parent, left),
                "what the host is told"
            );
            (past_snapshot, in_snapshot)
        });
        assert_eq!(
            switches(&trace),
            vec![r2_replaced("k2")],
            "the switch replaced the descriptor's span"
        );
        assert!(
            past_snapshot.is_none(),
            "the key past the snapshot's span goes"
        );
        assert!(in_snapshot.is_some(), "the snapshot's key is installed");
    }

    /// An install whose switch the engine refuses leaves the host's table as it stands (D-220).
    /// The descriptor there is the one that the range's store holds. Here a removal somewhere
    /// else has the engine, which makes one switch at a time. The range is let go, and the
    /// stream starts over. The next one switches, and its descriptor is in the table then.
    // D-220
    #[test]
    fn an_install_that_the_engine_refuses_leaves_the_table_as_it_stands() {
        let (table, trace) = on_a_node(|env| async move {
            let parent = described(R2, "k0", "k2", 1);
            let left = described(R2, "k0", "k1", 2);
            let (mut task, store, local, _follower) = task_on(&env, R2, &[parent]).await;
            let mut table = Vec::new();
            for (index, refused) in [(30, true), (31, false)] {
                let at = Identity {
                    term: 2,
                    last_index: index,
                    last_term: 2,
                    take: TAKE,
                };
                let staged = completed(&mut task, R2, at);
                checkpoint_with(&env, R2, index, Some(&left), &["k0x"], &staged).await;
                if refused {
                    let store = store.clone();
                    *lock(&task.at_the_switch) = Some(Box::pin(async move {
                        drop(store.engine().delete_range(key("x")..key("y")));
                    }));
                }
                task.finish(R2, FOLLOWER, r2_repair(), env.decision()).await;
                let switched = matches!(
                    local.remove_first(|_| true),
                    Some(crate::server::Local::Snapshot(SnapAnswer::Switched { .. }))
                );
                assert_eq!((switched, task.switching.holds(R2)), (!refused, !refused));
                table.push(lock(&task.descriptors)[&R2].generation);
                env.clock().sleep(Duration::from_secs(1)).await;
            }
            table
        });
        assert_eq!(table, [1, 2], "after the refusal, and after the switch");
        assert_eq!(
            switches(&trace),
            [vec![(key("x"), key("y"))], r2_replaced("k2")],
            "the removal, and the second stream's switch over what the table had"
        );
    }

    /// An install onto a replica with no descriptor, through the task (D-128):
    /// node `/n1` hosts R2 at configuration's `[k0, k9)` with no descriptor of it, as a
    /// re-seed leaves a user range, and holds R9 over `[k1, k2)`, as R9's placeholder's
    /// install left it, with a key. R2's post-split snapshot names `[k0, k1)`, which
    /// overlaps nothing, so the overlap rule lets it in.
    ///
    /// On the correct node the switch replaces `[k0, k1)`: R9's key is there after it, the
    /// plan hosts R2 at the snapshot's span and the host's table has its descriptor from the
    /// switch, and the state read back is traced, over the snapshot's span. Only
    /// `ReseedMakesUserRanges` makes such a replica (D-225). Under `JobsRunInsideTheSwitch` the table has no descriptor of R2
    /// until `Switched`, and the read-back is over the snapshot's span all the same.
    // D-128
    // D-220: the table.
    #[test]
    fn an_install_onto_a_replica_with_no_descriptor_replaces_the_snapshots_span_alone() {
        struct Case {
            variants: NodeVariants,
            switched_end: &'static str,
            right_key_kept: bool,
            clause_green: bool,
            in_the_table: bool,
        }
        let cases = [
            Case {
                variants: NodeVariants::correct(),
                switched_end: "k1",
                right_key_kept: true,
                clause_green: true,
                in_the_table: true,
            },
            Case {
                variants: NodeVariants::of(&[NodeVariant::JobsRunInsideTheSwitch]),
                switched_end: "k1",
                right_key_kept: true,
                clause_green: true,
                in_the_table: false,
            },
        ];
        for case in cases {
            let variants = case.variants;
            let ((right_key, left_key, hosted, switched, table), trace) =
                on_a_node(move |env| async move {
                    let right = described(R9, "k1", "k2", 2);
                    let left = described(R2, "k0", "k1", 2);
                    let (mut task, store, local, _follower) =
                        task_on(&env, R2, std::slice::from_ref(&right)).await;
                    task.variants = variants;
                    let mut batch = ananke_storage::WriteBatch::new();
                    batch.put(key("k1x"), Bytes::from_static(b"R9's"));
                    store.engine().write(batch, true).await.expect("R9's key");
                    let source = PathBuf::from("/n1/staging-r2-s3");
                    checkpoint_with(&env, R2, 30, Some(&left), &["k0x"], &source).await;
                    let from = FOLLOWER;
                    let install = Install {
                        range: R2,
                        from,
                        at: Identity {
                            term: 2,
                            last_index: 30,
                            last_term: 2,
                            take: TAKE,
                        },
                        source,
                        spans: vec![KeyPrefix::group(R2.get()).span(), key("k0")..key("k9")],
                        repair_in_switch: true,
                        reopens_engine: false,
                        adopted: false,
                    };
                    task.receiving.entry((R2, from)).or_default().pending =
                        Some((Box::new(install), asker(from).sender));
                    let repair = Repair {
                        term: 2,
                        vote: None,
                        tail: Vec::new(),
                        quarantined: false,
                        incarnation: 7,
                        settled: false,
                        votes_again: None,
                    };
                    task.finish(R2, from, repair, env.decision()).await;
                    let switched = matches!(
                        local.remove_first(|_| true),
                        Some(crate::server::Local::Snapshot(SnapAnswer::Switched {
                            before: None,
                            ..
                        }))
                    );
                    let hosted = task.plan.hosted_at(R2).map(<[KeyRange<Bytes>]>::to_vec);
                    let right_key = store.engine().get(&key("k1x")).await.expect("a read");
                    let left_key = store.engine().get(&key("k0x")).await.expect("a read");
                    let table = lock(&task.descriptors).get(&R2) == Some(&left);
                    (right_key, left_key, hosted, switched, table)
                });
            assert!(switched, "the install switched, onto no descriptor");
            assert_eq!(table, case.in_the_table, "R2 in the host's table");
            assert!(left_key.is_some(), "the snapshot's key is installed");
            assert_eq!(right_key.is_some(), case.right_key_kept, "R9's key");
            assert_eq!(
                hosted,
                Some(vec![
                    KeyPrefix::group(R2.get()).span(),
                    key("k0")..key("k1")
                ]),
                "the plan hosts R2 at the snapshot's span from the switch"
            );
            let replaced: Vec<&Vec<(Bytes, Bytes)>> = trace
                .iter()
                .filter_map(|record| match &record.event {
                    TraceEvent::SpanInstalled { spans, .. } => Some(spans),
                    _ => None,
                })
                .collect();
            let raft = KeyPrefix::group(R2.get()).span();
            assert_eq!(
                replaced,
                vec![&vec![
                    (raft.start, raft.end),
                    (key("k0"), key(case.switched_end)),
                ]],
                "what the switch replaced"
            );
            // The read-back: R2's one key, and on the variants too, since it reads the
            // snapshot's span.
            let read: Vec<(u64, u64)> = trace
                .iter()
                .filter_map(|record| match &record.event {
                    TraceEvent::RaftSnapshotState {
                        range,
                        last_index,
                        user_keys,
                        ..
                    } if *range == R2.get() => Some((*last_index, *user_keys)),
                    _ => None,
                })
                .collect();
            assert_eq!(read, vec![(30, 1)], "the state read back at the switch");
            // Check 8's install clause over the task's own trace, with the node's holding
            // of R9 stated before it.
            let node = trace
                .iter()
                .find_map(|record| record.node)
                .expect("a record on the node");
            let mut checker = crate::invariants::Checker::new(true);
            let right = described(R9, "k1", "k2", 2);
            checker.push(&ananke_env::sim::TraceRecord {
                at: ananke_env::Instant::from_nanos(0),
                decided: ananke_env::Instant::from_nanos(0),
                node: Some(node),
                event: TraceEvent::RangeCreated {
                    range: R9.get(),
                    cause: ananke_env::RangeCause::Snapshot,
                    parent: None,
                    start: right.start,
                    end: right.end,
                    generation: 2,
                    voters: vec![1, 2, 3],
                    floor_index: 9,
                    floor_term: 1,
                    incarnation: 3,
                },
            });
            checker.extend(&trace);
            assert_eq!(
                checker
                    .verdict_of(crate::invariants::Fold::InstallSpan)
                    .is_ok(),
                case.clause_green,
                "check 8's install clause"
            );
            assert_eq!(
                checker.verdict_of(crate::invariants::Fold::Overlap),
                Ok(()),
                "no descriptor overlaps, whichever span the switch replaced"
            );
        }
    }

    /// A placeholder's install, through the task (#185's review, NB4): one of a range the
    /// node created meanwhile — its split's apply put R's descriptor in place while the
    /// stream completed — is refused `Overlaps` and makes nothing, and the same install
    /// where the range is not held creates R. The placeholder's path passes
    /// `into_placeholder: true` to `admission`, which is what refuses the first: planted as
    /// `false` the refusal went, every test green, and with it the guard against the double
    /// creation D-110 §4 records for seed 219 under the variant.
    // D-110: the placeholder's path asks the decision as itself.
    #[test]
    fn a_placeholders_install_of_a_range_made_here_meanwhile_is_refused() {
        let right = described(R9, "k1", "k2", 2);
        let left = described(R2, "k0", "k1", 2);
        for meanwhile in [true, false] {
            let held = if meanwhile {
                vec![left.clone(), right.clone()]
            } else {
                vec![left.clone()]
            };
            let streamed = right.clone();
            let ((sent, created), trace) = on_a_node(move |env| async move {
                let (mut task, _store, _local, follower) = task_on(&env, R2, &held).await;
                let source = PathBuf::from("/n1/staging-r9-s3");
                checkpoint_of(&env, R9, 40, Some(&streamed), &source).await;
                let install = Install {
                    range: R9,
                    from: FOLLOWER,
                    at: Identity {
                        term: 2,
                        last_index: 40,
                        last_term: 2,
                        take: TAKE,
                    },
                    source,
                    spans: vec![KeyPrefix::group(R9.get()).span()],
                    repair_in_switch: true,
                    reopens_engine: false,
                    adopted: false,
                };
                task.install_placeholder(R9, asker(FOLLOWER), install).await;
                let created = lock(&task.stores).contains_key(&R9);
                (answered(&env, &follower).await, created)
            });
            let made = trace.iter().any(|record| {
                matches!(&record.event, TraceEvent::RangeCreated { range, .. } if *range == R9.get())
            });
            if meanwhile {
                assert_eq!(
                    (sent, created, made),
                    (Some(SnapshotStatus::Overlaps), false, false),
                    "a placeholder's install of a range made here meanwhile is refused and \
                     makes nothing"
                );
            } else {
                assert_eq!(
                    (sent, created, made),
                    (Some(SnapshotStatus::Installed), true, true),
                    "the same install where the range is not held creates it"
                );
            }
        }
    }

    /// The range is made here between the two questions of a placeholder's install: the node has a store of
    /// it, and nothing about it in its table yet. The first question came before that. The second one looks at
    /// the stores too, so the install is refused, and the node does not make the range a second time.
    // D-267: the look at the stores by itself.
    #[test]
    fn a_placeholders_install_asks_the_stores_too_before_its_switch() {
        let (sent, trace) = on_a_node(move |env| async move {
            let left = described(R2, "k0", "k1", 2);
            let streamed = described(R9, "k1", "k2", 2);
            let (mut task, store, _local, follower) = task_on(&env, R2, &[left]).await;
            let source = PathBuf::from("/n1/staging-r9-s3");
            checkpoint_of(&env, R9, 40, Some(&streamed), &source).await;
            let install = Install {
                range: R9,
                from: FOLLOWER,
                at: Identity {
                    term: 2,
                    last_index: 40,
                    last_term: 2,
                    take: TAKE,
                },
                source,
                spans: vec![KeyPrefix::group(R9.get()).span()],
                repair_in_switch: true,
                reopens_engine: false,
                adopted: false,
            };
            let sibling = store.open_sibling(KeyPrefix::group(R9.get())).await;
            let made_here = Arc::new(sibling.expect("it opens").0);
            let stores = task.stores.clone();
            *lock(&task.at_the_switch) = Some(Box::pin(async move {
                lock(&stores).insert(R9, made_here);
            }));
            task.install_placeholder(R9, asker(FOLLOWER), install).await;
            answered(&env, &follower).await
        });
        assert_eq!(sent, Some(SnapshotStatus::Overlaps), "the range is here");
        let made_twice = trace.iter().any(|record| {
            matches!(&record.event, TraceEvent::RangeCreated { range, .. } if *range == R9.get())
        });
        assert!(!made_twice, "the install made nothing");
    }

    /// A refused placeholder's install has its node ask about the old replica over that span, at
    /// the next tick, and about no other. It asks none that heard a leader less than one longest
    /// election timeout ago (200 ms here), nor again while its last question is younger than two
    /// of them, and it asks at whichever ask of the overlap rule the refusal comes. Nothing is
    /// asked where the range itself is there, for a system range, nor under
    /// `ReplicaInTheWayWaits`.
    // D-255
    #[test]
    fn a_refused_new_replica_has_its_node_ask_about_the_old_one_in_its_way_at_the_next_tick() {
        use crate::collection::{QuietRanges, followers};
        use crate::system::META_RANGE as META;

        const R7: RangeId = RangeId(7);

        #[derive(Clone, Copy, PartialEq)]
        enum Case {
            /// P's old replica is there from the start: the first ask refuses.
            FirstAsk,
            /// It gets its descriptor as the switch is near: the second ask refuses.
            SecondAsk,
            /// The range is there itself.
            HereAlready,
            /// What lies over the span is a system range.
            System,
            /// The variant.
            Waits,
        }
        let millis = |n| Duration::from_millis(n);
        for case in [
            Case::FirstAsk,
            Case::SecondAsk,
            Case::HereAlready,
            Case::System,
            Case::Waits,
        ] {
            let (asked, trace) = on_a_node(move |env| async move {
                let over = |range| described(range, "k0", "k9", 1);
                // R7 is held too and lies elsewhere.
                let beside = described(R7, "m0", "m9", 1);
                let mut held = vec![beside.clone()];
                match case {
                    Case::FirstAsk | Case::Waits => held.push(over(R2)),
                    Case::SecondAsk => {}
                    Case::HereAlready => held.push(described(R9, "k1", "k2", 2)),
                    Case::System => held.push(over(META)),
                }
                let (mut task, _store, _local, _follower) = task_on(&env, R7, &held).await;
                if case == Case::Waits {
                    task.range_variants = RangeVariants::of(&[RangeVariant::ReplicaInTheWayWaits]);
                }
                let quiet = Arc::new(std::sync::Mutex::new(QuietRanges::new(millis(2_000))));
                task.quiet = Some(quiet.clone());
                let cores = followers(&[META, R2, R7, R9]);
                let began = env.clock().now();
                assert!(lock(&quiet).due(&cores, began).is_empty());
                let streamed = described(R9, "k1", "k2", 2);
                let mut asked = Vec::new();
                for attempt in 1..=6 {
                    env.clock().sleep(millis(100)).await;
                    let source = PathBuf::from(format!("/n1/staging-r9-s3-{attempt}"));
                    checkpoint_of(&env, R9, 40, Some(&streamed), &source).await;
                    let install = Install {
                        range: R9,
                        from: FOLLOWER,
                        at: Identity {
                            term: 2,
                            last_index: 40,
                            last_term: 2,
                            take: TAKE,
                        },
                        source,
                        spans: vec![KeyPrefix::group(R9.get()).span()],
                        repair_in_switch: true,
                        reopens_engine: false,
                        adopted: false,
                    };
                    if case == Case::SecondAsk {
                        lock(&task.descriptors).remove(&R2);
                        let descriptors = task.descriptors.clone();
                        let old = over(R2);
                        *lock(&task.at_the_switch) = Some(Box::pin(async move {
                            lock(&descriptors).insert(R2, old);
                        }));
                    }
                    task.install_placeholder(R9, asker(FOLLOWER), install).await;
                    let now = env.clock().now();
                    asked.push(lock(&quiet).due(&cores, now));
                }
                let old = vec![(R2, began)];
                (asked, old)
            });
            let refused = trace
                .iter()
                .filter(|record| {
                    matches!(
                        &record.event,
                        TraceEvent::RaftSnapshotStartOver {
                            reason: StartOver::Overlaps,
                            ..
                        }
                    )
                })
                .count();
            assert_eq!(refused, 6, "every install was refused for overlap");
            let (asked, old) = asked;
            let when: Vec<usize> = (1..=6).filter(|&n| !asked[n - 1].is_empty()).collect();
            match case {
                // After 200 ms and after 600 ms.
                Case::FirstAsk | Case::SecondAsk => {
                    assert_eq!(when, [2, 6]);
                    assert_eq!([&asked[1], &asked[5]], [&old, &old]);
                }
                Case::HereAlready | Case::System | Case::Waits => assert!(when.is_empty()),
            }
        }
    }

    /// What a placeholder's install writes of the quarantine (D-109, D-212). On a node whose
    /// engine a re-seed built, the store it makes is quarantined and has no word that the
    /// loss is settled: the word goes to a store, and this one is new. On any other node it
    /// is not quarantined. A restart reads the store as it is read here.
    // D-212: a re-seeded follower counts behind a fence.
    #[test]
    fn a_filled_placeholder_is_quarantined_on_a_reseeded_engine_and_was_told_nothing() {
        for on_a_reseed in [false, true] {
            let ((quarantined, settled), _) = on_a_node(move |env| async move {
                let (mut task, store, _local, _follower) = task_on(&env, R2, &[]).await;
                task.on_a_reseed = on_a_reseed;
                let source = PathBuf::from("/n1/staging-r9-s3");
                let streamed = described(R9, "k1", "k2", 2);
                checkpoint_of(&env, R9, 40, Some(&streamed), &source).await;
                let install = Install {
                    range: R9,
                    from: FOLLOWER,
                    at: Identity {
                        term: 2,
                        last_index: 40,
                        last_term: 2,
                        take: TAKE,
                    },
                    source,
                    spans: vec![KeyPrefix::group(R9.get()).span()],
                    repair_in_switch: true,
                    reopens_engine: false,
                    adopted: false,
                };
                task.install_placeholder(R9, asker(FOLLOWER), install).await;
                assert!(lock(&task.stores).contains_key(&R9), "the install made R9");
                let (_, recovered) = store
                    .open_sibling(KeyPrefix::group(R9.get()))
                    .await
                    .expect("R9's store opens");
                (recovered.quarantined, recovered.settled)
            });
            assert_eq!((quarantined, settled), (on_a_reseed, false));
        }
    }

    /// What a placeholder's install writes of the range's configuration: the snapshot's, with
    /// its voters' addresses (SHARD.md §7). The core that the install hands the node reads the
    /// snapshot itself, so only a node that starts again reads what was written, and it is read
    /// here as a start reads it. Every user range of a node that lost its store is made so (D-225).
    // D-223: a configuration carries its voters' addresses.
    #[test]
    fn a_filled_placeholder_is_opened_with_its_voters_addresses() {
        let at = Bytes::from_static(b"10.0.0.3:7000");
        let voters = Configuration::of(&[ServerId(1), ServerId(2), FOLLOWER])
            .with_addresses(&BTreeMap::from([(FOLLOWER, at)]));
        let named = voters.clone();
        let (opened, _) = on_a_node(move |env| async move {
            let (mut task, store, _local, _follower) = task_on(&env, R2, &[]).await;
            let source = PathBuf::from("/n1/staging-r9-s3");
            let streamed = described(R9, "k1", "k2", 2);
            checkpoint_naming(&env, R9, 40, Some(&streamed), &[], named, &source).await;
            let install = Install {
                range: R9,
                from: FOLLOWER,
                at: Identity {
                    term: 2,
                    last_index: 40,
                    last_term: 2,
                    take: TAKE,
                },
                source,
                spans: vec![KeyPrefix::group(R9.get()).span()],
                repair_in_switch: true,
                reopens_engine: false,
                adopted: false,
            };
            task.install_placeholder(R9, asker(FOLLOWER), install).await;
            assert!(lock(&task.stores).contains_key(&R9), "the install made R9");
            let (_, recovered) = store
                .open_sibling(KeyPrefix::group(R9.get()))
                .await
                .expect("R9's store opens");
            recovered.snapshot.expect("R9's floor").config
        });
        assert_eq!(opened, voters);
    }

    /// A job the replaced core queued before the hold that applies past the snapshot while
    /// the switch is in flight is kept by the `snapshot` task's own restatement, as the
    /// host's at `Switched` keeps it (#113's review, F1). R2's store and its `apply` task
    /// stand at 28 and the stream's snapshot is at 30, so both re-checks pass and the install
    /// switches. The job lands after the engine has numbered the switch (`after_the_switch`)
    /// and applies 29 to 32 as the `apply` task does, the store's batch and then the task's
    /// state. Its batches are numbered above the switch's and survive it, so the store's
    /// applied-index key reads 32 on both nodes.
    ///
    /// The correct node leaves the store's cached index and the task at 32, the key's own
    /// value. Under `SwitchForgetsLateApplies`, the tree before this, both go back to 30,
    /// below the key: the restatement at `Switched` then reads 30 and keeps nothing, and the
    /// new replica's first `Apply` hands 31 and 32 out a second time. No sweep reaches the
    /// late job at its tiers; seed 13283 of the sharded sweep, past the nightly's range, did
    /// on D-126's own tree, failing on #225's window on the correct node too, and on the Stage
    /// C integration's tree reaches it on neither schedule, so it is not pinned (PROPOSED
    /// D-126 sections 6 and 7). So this is the pair of the half that lives here.
    // PROPOSED(D-126)
    #[test]
    fn a_late_job_that_applies_past_the_snapshot_while_the_switch_is_in_flight_is_kept() {
        for buggy in [false, true] {
            let variants = if buggy {
                NodeVariants::of(&[NodeVariant::SwitchForgetsLateApplies])
            } else {
                NodeVariants::correct()
            };
            let ((cached, task_at, on_disk), trace) = on_a_node(move |env| async move {
                let parent = described(R2, "k0", "k9", 1);
                let (mut task, store, _local, _follower) =
                    task_on(&env, R2, std::slice::from_ref(&parent)).await;
                task.variants = variants;
                let mut first = ananke_storage::WriteBatch::new();
                first.put(KeyPrefix::group(R2.get()).descriptor_key(), parent.encode());
                store.apply(1, first).await.expect("an apply");
                for index in 2..=28 {
                    store
                        .apply(index, ananke_storage::WriteBatch::new())
                        .await
                        .expect("an apply");
                }
                let held = |index| crate::server::Applied {
                    index,
                    term: 2,
                    config: Configuration::of(&[ServerId(1), ServerId(2), FOLLOWER]),
                };
                lock(&task.applied).insert(R2, held(28));
                let at = Identity {
                    term: 2,
                    last_index: 30,
                    last_term: 2,
                    take: TAKE,
                };
                let Landing::Complete(install) =
                    task.plan.on_chunk(R2, FOLLOWER, at, 16, true, &ONCE)
                else {
                    panic!("the stream completes");
                };
                checkpoint_with(&env, R2, 30, Some(&parent), &["k0x"], &install.source).await;
                task.receiving.entry((R2, FOLLOWER)).or_default().pending =
                    Some((install, asker(FOLLOWER).sender));
                let late = {
                    let (store, applied) = (store.clone(), task.applied.clone());
                    async move {
                        for index in 29..=32 {
                            store
                                .apply(index, ananke_storage::WriteBatch::new())
                                .await
                                .expect("the late job's apply");
                            lock(&applied).insert(R2, held(index));
                        }
                    }
                };
                *lock(&task.after_the_switch) = Some(Box::pin(late));
                task.finish(R2, FOLLOWER, r2_repair(), env.decision()).await;
                let task_at = lock(&task.applied).get(&R2).map(|state| state.index);
                let on_disk = store
                    .applied_at(&store.engine().snapshot())
                    .await
                    .expect("a read");
                (store.applied(), task_at, on_disk)
            });
            assert_eq!(
                switches(&trace),
                vec![r2_replaced("k9")],
                "buggy: {buggy}: the install switched"
            );
            assert_eq!(
                on_disk, 32,
                "buggy: {buggy}: the late job's applies were written above the switch"
            );
            if buggy {
                assert_eq!(
                    (cached, task_at),
                    (30, Some(30)),
                    "the variant takes the store and the task back to the snapshot, below \
                     the store's own key"
                );
            } else {
                assert_eq!(
                    (cached, task_at),
                    (32, Some(32)),
                    "the correct node keeps what the late job applied past the snapshot"
                );
            }
        }
    }

    /// The test above keeps an index past the snapshot because it was applied after the
    /// switch's numbering, and that rests on D-132's second re-check: a store at or past the
    /// snapshot there is answered installed, so a store that reaches the switch stood below
    /// it (#113's second review, N1). R2's store and its `apply` task stand at 5 and the
    /// stream's snapshot is at 6. A job lands at the switch (`at_the_switch`), after the
    /// stream's last await and before the numbering, and applies 6 to 9 as the `apply` task
    /// does, entry 8 writing `k0y`.
    ///
    /// The correct node finds the store at 9 at the re-check and switches nothing: the
    /// store, the task and the applied-index key stand at 9, and `k0y` is there.
    /// `InstallReplacesCopiedSpan` skips the re-check and switches over the job's batches,
    /// which were numbered below the switch, so the applied-index key reads 6 and `k0y` is
    /// gone. Its restatement takes the store and the task back to 6, as the tree before
    /// D-132 did, so the new replica's first `Apply` hands 7 to 9 out again and entry 8
    /// writes `k0y` back. Kept at 9 over a key at 6, the store would take 10 next and entry
    /// 8's write would be lost for good: a second bug beside the variant's own, which the
    /// tree before D-132 did not have.
    // PROPOSED(D-126)
    #[test]
    fn a_switch_numbered_over_a_store_past_the_snapshot_keeps_nothing_past_it() {
        for buggy in [false, true] {
            let variants = if buggy {
                NodeVariants::of(&[NodeVariant::InstallReplacesCopiedSpan])
            } else {
                NodeVariants::correct()
            };
            let ((cached, task_at, on_disk, k0y), trace) = on_a_node(move |env| async move {
                let parent = described(R2, "k0", "k9", 1);
                let (mut task, store, _local, _follower) =
                    task_on(&env, R2, std::slice::from_ref(&parent)).await;
                task.variants = variants;
                let mut first = ananke_storage::WriteBatch::new();
                first.put(KeyPrefix::group(R2.get()).descriptor_key(), parent.encode());
                store.apply(1, first).await.expect("an apply");
                for index in 2..=5 {
                    store
                        .apply(index, ananke_storage::WriteBatch::new())
                        .await
                        .expect("an apply");
                }
                let held = |index| crate::server::Applied {
                    index,
                    term: 2,
                    config: Configuration::of(&[ServerId(1), ServerId(2), FOLLOWER]),
                };
                lock(&task.applied).insert(R2, held(5));
                let at = Identity {
                    term: 2,
                    last_index: 6,
                    last_term: 2,
                    take: TAKE,
                };
                let Landing::Complete(install) =
                    task.plan.on_chunk(R2, FOLLOWER, at, 16, true, &ONCE)
                else {
                    panic!("the stream completes");
                };
                checkpoint_with(&env, R2, 6, Some(&parent), &["k0x"], &install.source).await;
                task.receiving.entry((R2, FOLLOWER)).or_default().pending =
                    Some((install, asker(FOLLOWER).sender));
                let job = {
                    let (store, applied) = (store.clone(), task.applied.clone());
                    async move {
                        for index in 6..=9 {
                            let mut batch = ananke_storage::WriteBatch::new();
                            if index == 8 {
                                batch.put(key("k0y"), Bytes::from_static(b"entry 8"));
                            }
                            store.apply(index, batch).await.expect("the job's apply");
                            lock(&applied).insert(R2, held(index));
                        }
                    }
                };
                *lock(&task.at_the_switch) = Some(Box::pin(job));
                task.finish(R2, FOLLOWER, r2_repair(), env.decision()).await;
                // D-230: a stream gives its receive slot back when it ends, where the install
                // switches nothing too.
                assert!(
                    buggy || task.plan.meters().receiving == 0,
                    "a slot is still taken"
                );
                let task_at = lock(&task.applied).get(&R2).map(|state| state.index);
                let on_disk = store
                    .applied_at(&store.engine().snapshot())
                    .await
                    .expect("a read");
                let k0y = store.engine().get(&key("k0y")).await.expect("a read");
                (store.applied(), task_at, on_disk, k0y.is_some())
            });
            if buggy {
                assert_eq!(
                    switches(&trace),
                    vec![r2_replaced("k9")],
                    "the variant switches over a store past the snapshot"
                );
                assert_eq!(
                    (on_disk, k0y),
                    (6, false),
                    "the switch overwrote what the job applied below its numbering"
                );
                assert_eq!(
                    (cached, task_at),
                    (6, Some(6)),
                    "the variant's restatement takes the store and the task back to the \
                     snapshot, to the key the switch wrote, so the entries are handed out again"
                );
            } else {
                assert!(
                    switches(&trace).is_empty(),
                    "the correct node answers a store past the snapshot installed"
                );
                assert_eq!(
                    (cached, task_at, on_disk, k0y),
                    (9, Some(9), 9, true),
                    "the correct node keeps what the job applied"
                );
            }
        }
    }
}

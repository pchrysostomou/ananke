//! The node's known-buggy variants (CONTRIBUTING.md's pair rule).
//!
//! A node is configured with three sets of known bugs, one per layer.
//! [`ananke_raft::Variant`] is the Raft core's: a protocol bug beside the correct
//! protocol, caught by the sweeps. [`RangeVariant`](crate::range_variant::RangeVariant)
//! is the range layer's: SHARD.md §10's twenty-eight as the stages build them, and the
//! test instruments its checks need beside them (Q37, D-105). These are the
//! *node's* (SHARD.md §4): each is a plausible way to get Q41's round, the node's wire,
//! its `snapshot` or `apply` task, Q15's whole-node refusal or the node's start wrong,
//! built beside the correct node and caught by a check that asserts what the correct
//! node does. They are not Raft bugs — the core is untouched — and none is one of
//! §10's, so they are a set of their own, and none of them appears in
//! [`ananke_raft::Variant::BUGS`] or in §10's count. Two that sat here broke rules of
//! the range layer's rather than the node's — `AnyFreshNodeBootstraps`, §2's rule for
//! which node writes the initial state, and `IncarnationPerRangeStream`, a replica's
//! incarnation at its creation — and are the range layer's instruments since
//! PROPOSED D-108 ([`RangeVariant`](crate::range_variant::RangeVariant)).
//!
//! Most are caught by a deterministic check in this crate, which is the pair rule's
//! requirement — the buggy variant is *seen to fail* the check the correct code passes
//! — without a rate to measure (D-061 asks a tier of a *sweep's* assertion). Since
//! D-076 the node is under a sweep of its own as well (`sim/tests/ranges.rs`), and
//! [`NodeVariant::StepWhilePersisting`] is caught there on 63.9 % of seeds, asserted at
//! every tier. A variant no sweep can see keeps its deterministic check and says so:
//! [`NodeVariant::HeldLocalDropped`] is one, because a client retries a request it
//! loses and an `Applied` is superseded by the next one, so the sweep passes it at a
//! thousand seeds. [`NodeVariant::SweepReadsTheRecordFirst`] is another (D-217).
//! [`NodeVariant::UnheldLocalDropped`] has a deterministic check too,
//! and `sim/split.rs`'s late copy and directed clients catch it on every seed (D-195).
//! D-180's [`NodeVariant::PlaceholderRefusalDropped`] has one as well, and
//! `sim/ranges/placeholder.rs`'s directed runs catch it on every seed.
//! The `snapshot` task's own are [`NodeVariant::SNAPSHOT`], each a way
//! to get a snapshot keyed by range and follower wrong; they are caught the same way,
//! by deterministic checks in [`mod@crate::snapshot`].
//!
//! [`NodeVariant::PersistsNotArmed`] is caught over a small fixed set of scheduling
//! seeds rather than on one, because what it breaks depends on which side of the
//! task's race is polled first: the directed scenario is the set, not a seed.
// D-105: the node's set is §4's, and §10's variants are the range layer's.
// PROPOSED(D-108): the two range-layer instruments moved out of the node's set.

use std::fmt;

/// One way to get the node's round wrong.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum NodeVariant {
    /// A core's outputs after its `Persist` are executed with the round's early
    /// outputs, before the round's sync, instead of when that core's own persist
    /// resolves. This is the node's version of the bug D-026 keeps
    /// [`ananke_raft::Variant::SendBeforePersist`] from hiding: an `Apply` handed out
    /// early lets the `apply` task make an applied index durable above the durable
    /// log, and a trace event handed out early puts a `RaftAppend` in the trace before
    /// it is durable (SHARD.md §4).
    DeferredFlushedEarly,
    /// A core whose persist is outstanding is stepped anyway, rather than having its
    /// messages and ticks held: Figure 2's rule that no step of a core runs on state
    /// its own disk does not yet hold (RAFT.md §1, SHARD.md §4).
    StepWhilePersisting,
    /// Every tick a core missed while its persist was outstanding is collapsed into
    /// one, rather than each being stepped: the election and heartbeat timers of a
    /// core behind a slow sync then run slow by however long the sync took (SHARD.md
    /// §4, "every missed tick stepped, none collapsed").
    CollapseHeldTicks,
    /// The round's persists are awaited one at a time rather than submitted together,
    /// so each pays a sync of its own instead of sharing the WAL writer's group commit
    /// (wal.rs:16-20, D-018). The round is still ordered correctly; what it loses is
    /// the group.
    PersistsOneAtATime,
    /// A message taken from the inbox and held for a core whose persist is outstanding
    /// stops counting against the node's byte bound, so a node behind a slow sync
    /// holds messages without limit (SHARD.md §4, Q14).
    HeldNotCounted,
    /// A node-local input — a client's request, an index the `apply` task made
    /// durable — arriving for a core whose persist is outstanding is thrown away
    /// instead of held, so a client of that range loses its request and the core is
    /// never told that index applied (SHARD.md §4).
    ///
    /// Holding a *local* input exactly as a message of its range is held is the
    /// node's own rule, and nothing downstream of it can see the difference: a client
    /// retries, and an `Applied` is superseded by the next one. That is why this
    /// variant is caught by a check of its own in [`mod@crate::node`] rather than by
    /// a sweep — the node scenario's checks pass it at a thousand seeds — and why
    /// [`Meters::locals_held`] exists to say the path was reached at all.
    ///
    /// [`Meters::locals_held`]: crate::round::Meters::locals_held
    HeldLocalDropped,
    /// The round's persists are submitted but not armed: the futures are left unpolled
    /// until the loop happens to poll them, so the round's records reach the WAL writer
    /// only after the task has taken another event — and join whatever group is open
    /// then, which may be a later round's (wal.rs:16-20, D-018).
    PersistsNotArmed,
    /// The index handed to the `apply` task is not remembered, so every `Apply` hands
    /// the task the whole log again from the first index (SHARD.md §4, Q14): a
    /// non-idempotent state machine applies every committed command twice.
    AppliedNotAdvanced,
    /// A [`SnapshotAction::Take`] is handed to the `snapshot` task rather than to the
    /// `apply` task, so the take no longer runs between two applies and D-036's whole
    /// consequence — one range's take stalls every range's applies on the node —
    /// silently stops holding (RAFT.md §1, D-036).
    ///
    /// [`SnapshotAction::Take`]: ananke_raft::core::SnapshotAction::Take
    TakeToSnapshotTask,
    /// One staging directory for the whole engine directory, as the one-group
    /// receiver has (snapshot.rs:96-101), instead of one per (range, sender): two
    /// assemblies then write over each other's files (SHARD.md §11, raft 14).
    SharedStagingDir,
    /// One assembly for the whole node, abandoned for a chunk of another identity, as
    /// the one-group snapshot task's is (snapshot.rs:1018-1027; node.rs:1430). The
    /// re-seeds heading for one node then restart each other (SHARD.md §4, §11 raft
    /// 14).
    OneAssemblyPerNode,
    /// A version directory named by index and take alone, `snap-<index>-<take>`
    /// (snapshot.rs:119-121): two ranges' takes at one index share a directory.
    VersionDirWithoutRange,
    /// A sweep that deletes every unpinned version directory, whatever range it
    /// belongs to, as today's does against the store's single snapshot record
    /// (snapshot.rs:193-228): one range's sweep deletes another range's checkpoints.
    SweepAcrossRanges,
    /// A per-node cap on streams *sent*, so a leader feeds its designated followers
    /// one at a time instead of all at once (Q14, D-043).
    CapStreamsSent,
    /// Snapshot chunks put through the per-peer outbox, where they are cut into frames
    /// with whatever else is queued, instead of going in frames of their own on the
    /// snapshot task's socket handle: a 256 KiB chunk then spends the frame a round's
    /// heartbeats needed (Q41, SHARD.md §4).
    ChunksInBatchFrames,
    /// The install's manifest switch made without the range's repair carried in it, as
    /// the stream's last chunk arrives (D-066; RAFT.md:238-246). It is
    /// [`ananke_raft::Variant::SnapshotWithoutCurrentLast`] on the node's install path.
    InstallWithoutRepair,
    /// `RaftAdopted` traced for a replica's live install. On the node that event
    /// records only a node taking a fresh directory after a whole-node refusal
    /// (D-066), and a reader that counts adoptions would count every install as one.
    AdoptedOnRangeInstall,
    /// The staging directory keyed by range alone, `staging-r<range>`, which is what
    /// §11's raft item 14 says in so many words. Two senders of one range — a leader
    /// and the stale leader it replaced — each hold an assembly of their own, and
    /// under this name the two assemblies write over each other's files exactly as
    /// two ranges would (SHARD.md:1910-1911; D-075, proposed).
    StagingByRangeAlone,
    /// A freed receive slot reserved for the waiter at the head of the queue, instead
    /// of granted to a waiter when its next chunk arrives. The reservation is held for
    /// a (range, sender) that may never send again — its leader changed while it
    /// waited, which is the case §11 raft 14 exists for. No stream has such a slot, so
    /// none stands still in it (D-238), and the node's slots fill with reservations for
    /// departed senders and it re-seeds nothing more (SHARD.md §12; Q14).
    SlotReservedForWaiter,
    /// Every core of the node seeded from the node's own stream, `env.rng()`, rather
    /// than from `n{id}/r{range}/protocol` (D-057, `Environment::range_rng`). The
    /// four cores still draw four different seeds, so nothing about *one* run tells
    /// the two apart — what the keying buys is that range r's stream is range r's
    /// alone, so a range added to or removed from the configuration moves no other
    /// range's schedule, and under this variant it moves all of them (SHARD.md §2,
    /// Q13).
    OneSeedForEveryCore,
    /// A read a replica refuses leaves its registration behind: the step's refusal
    /// takes the work in flight and the `reads` map keeps its `(SocketAddr,
    /// Request)` for the life of the node. This is the node exactly as it was before
    /// D-076's review — a follower refusing reads for a living grows an unbounded
    /// map — and it is here rather than in a scratch file so that the bug has a half
    /// beside the correct code that the node scenario runs on every seed
    /// (CONTRIBUTING.md; SHARD.md §4).
    RefusedReadLeft,
    /// A stream completed on the very chunk that restarted it: the node is told to
    /// install, never that the staging directory must start over, so the install takes
    /// the abandoned stream's files for the new snapshot's (RAFT.md:203-207).
    CompleteOnRestart,
    /// An install that carries the node's *first hosted* range's spans instead of the
    /// completed range's. `Engine::install_spans` removes every key of the spans it is
    /// given and adds the staged tables in one switch (D-068), so a switch that replaced
    /// them would delete another range's Raft state and user keys while that range is
    /// running — silently, on a node whose ranges are otherwise correct (D-066,
    /// D-075).
    ///
    /// **It is the planner's alone now.** The install path this was written for no longer
    /// reads what it corrupts: `Install::spans` is a copy the switch ignores, a replica
    /// with no descriptor replacing the snapshot's span (D-128) and one with a descriptor
    /// its descriptor's (D-132). So it changes [`Snapshots::on_chunk`]'s output, which is
    /// what its test asserts (`snapshot.rs`), and no switch; `sim/` does not run it.
    /// [`InstallReplacesCopiedSpan`](Self::InstallReplacesCopiedSpan) is what keeps a
    /// switch's wrong span beside the fix, and check 8's install clause what catches it.
    ///
    /// [`Snapshots::on_chunk`]: crate::snapshot::Snapshots::on_chunk
    // D-132: what it no longer reaches, corrected.
    InstallWrongRangesSpans,
    /// A chunk naming a range the node does not host taken in and given an assembly,
    /// instead of refused on arrival. `range` is a peer's word: a leader that has not
    /// learned the rebalancer moved the range (Q33), or a garbled range id, then holds
    /// a slot under the node's receive cap and starves the ranges the node does host
    /// (SHARD.md §11 raft 14; D-075).
    AdmitsAnUnhostedRange,
    /// An assembly kept until it finishes even when the range's own Raft has
    /// superseded its sender: a chunk of that range from a leader at a higher term
    /// waits behind an assembly no stream will ever complete. Where
    /// [`NodeVariant::SlotReservedForWaiter`] wedges the node on a *waiter's* slot,
    /// this wedges it on an admitted one (Q14; D-075).
    AssemblyHeldForDepartedSender,
    /// A resent last chunk installed a second time. A chunk unanswered for half a
    /// minimum election timeout is resent as a matter of course (RAFT.md:200-202), so
    /// the node makes a second manifest switch from a staging directory the first
    /// switch may already have consumed (D-068, D-075).
    InstallsADuplicateLastChunk,
    /// A loss in the shared engine treated as one range's: only the range whose store
    /// open failed is refused — traced as refused, and given a refused mark — and the
    /// node's other replicas are neither. A node owns one engine (Q2), so a loss in it
    /// is every replica's: this is the whole of Q15 got wrong (SHARD.md §11, storage 8).
    ///
    /// What the unrefused replicas then do is worth stating exactly, because the
    /// obvious sentence — that they "carry on over the same engine" — is not available
    /// to any implementation: the refused directory's marker says lost, so nothing can
    /// open it at all. They are re-created in the *new* engine instead, and because
    /// nothing refused them they are created there as a first start would create them:
    /// quarantine clear, incarnation 1, empty. Since the bootstrap (D-096) the
    /// store that opens first is range 0's, so the variant refuses the root alone and
    /// leaves every other replica the node hosts unrefused: on a bootstrap node of the
    /// sharded quorum scenario, five, the meta range's and the four user ranges'. That
    /// is the same harm one range along — those replicas voting again on state their
    /// node lost (D-035) and their ranges' leaders keeping a `matched` the rebuilt log
    /// cannot honour (D-042) — reached by the mistake a reader of §11 would actually
    /// make (D-101; D-104).
    RefuseOneRangeOnly,
    /// The re-seed built in the refused directory instead of a new one beside it,
    /// which opens fresh a directory that held a store (D-041).
    ReseedIntoRefusedDir,
    /// The re-seed's new directory taking the lowest generation not in use rather than
    /// the one past the highest present: a node refused twice hands back its first
    /// refusal's directory (D-041).
    ReuseLostGeneration,
    /// A start opening the newest directory whatever its marker says, instead of a later
    /// one only where its re-seed finished (D-066, D-212). A node that crashed inside its
    /// re-seed then opens the half-built directory as a store. The replicas whose refused
    /// mark the crash forestalled come back as first starts, and vote and lead on state the
    /// node lost. The re-seed itself still marks its directory whole at its end, so this is
    /// the question alone left out. Caught by `reseed::tests` here and by
    /// `sim/reseed_cut_short.rs`'s crashes inside a re-seed.
    OpenNewestEvenIfLost,
    /// A replica of a re-seeded node answering before its durable refused mark is
    /// written into the new engine. Every replica in a fresh engine would otherwise
    /// open as a first start — quarantine clear, incarnation 1 — so a replica that
    /// answers first is a replica that may vote again on state its node lost (D-035)
    /// and whose leader keeps a `matched` the rebuilt log cannot honour (D-042).
    ServeBeforeRefusedMark,
    /// The start that re-seeded hands its tasks the refused directory rather than the
    /// one the re-seed built: the `apply` task's takes, the `snapshot` task's staging,
    /// and both of its sweeps then run in a directory D-041 marks lost and never writes
    /// again, until the node's next start opens the new directory (D-066). The node as it
    /// stood before #176: every re-seed's streams stage, sync and are cleared there.
    // D-117: the start's tasks run on the directory the re-seed built.
    TasksOnTheRefusedDir,
    /// A range whose live install is between its decision and its manifest switch is
    /// stepped anyway, rather than held. The replica being replaced is behind its
    /// leader by definition, so a step of it in that window appends entries at indices
    /// the switch is about to compact past, and the store comes back with a log below
    /// its own snapshot record (RAFT.md §1; D-066).
    ///
    /// A server ends its whole run-loop incarnation across an install and so has no
    /// such window; a node holds one range instead (SHARD.md §11, storage 5). This is
    /// that hold removed.
    // PROPOSED(D-083): a range is held across its live install.
    StepWhileInstalling,
    /// The install's manifest switch is made and the range's replica is *not* replaced:
    /// the store holds the snapshot and the old core goes on from the log it had. A
    /// server gets the replacement for free by reopening its store; a node has to do it
    /// for the one range, and this is that left undone (D-066).
    // PROPOSED(D-083): the replica a switch builds replaces the one it replaced.
    InstallKeepsTheOldCore,
    /// `InstallSnapshot` and its response admitted to the node's byte-bounded inbox
    /// instead of diverted to the `snapshot` task: the chunk costs a heartbeat its
    /// place under the bound ([`carries_data`]) and then vanishes, because
    /// `Raft::on_message`'s arm for it is empty — the core is told the server routed it
    /// away, which the one-group server's `net` loop does and the node's did not. The
    /// node as it stood, and the hole filed as **issue #96**.
    ///
    /// [`carries_data`]: crate::inbox::carries_data
    // PROPOSED(D-083): the `net` task diverts snapshot chunks before the inbox.
    ChunksToTheInbox,
    /// A take checkpoints the whole engine directory rather than the range's own key
    /// intervals, as the one-group take does (`Engine::checkpoint`, snapshot.rs:688).
    /// Every range's take then carries every *other* range's keys, and installing one
    /// on a follower writes three ranges' state it was never sent (D-066, D-068).
    ///
    /// With one range on the node the whole engine *is* that range's spans, so this
    /// variant and the correct take produce the same bytes: it is a mutation only a
    /// node of several ranges can be wrong about.
    // PROPOSED(D-083): a take checkpoints the range's spans, not the node's store.
    TakeCheckpointsTheWholeNode,
    /// The hold across a live install is taken on every range the node hosts rather
    /// than on the one installing, which is the node reaching for the incarnation a
    /// server ends. One range's install then stops every other range on the node for
    /// the length of a stream's switch — the exact cost SHARD.md §11, storage 5 says a
    /// live install exists to avoid.
    ///
    /// With one range it is the correct hold exactly, and nothing can tell them apart.
    // PROPOSED(D-083): the hold is one range's.
    InstallHoldsEveryRange,
    /// A completed install clears every staging directory under the engine directory
    /// rather than the one its own (range, sender) assembled in. Another range's
    /// half-assembled stream is destroyed by a neighbour's install, and its sender is
    /// never told, so it streams the rest of a snapshot into a directory that no longer
    /// holds its first bytes (D-075's keys, undone at the moment they matter).
    ///
    /// With one range and one sender there is only ever one staging directory, and
    /// clearing "every" one is clearing the right one.
    // PROPOSED(D-083): an install clears its own assembly's directory and no other.
    InstallSweepsEveryStaging,
    /// A stream's acknowledgement stepped into **every** core on the node rather than
    /// into the one range's.
    ///
    /// `Input::SnapshotAcked { to }` names the follower and not the range, which is
    /// complete information for a server with one core and incomplete for a node with
    /// four. Under this variant one range's chunks set `stream_acked` on every range's
    /// progress for that follower, so a *refused* follower keeps counting for check
    /// quorum on ranges whose stream was never opened, and D-049's rule — a refused
    /// follower counts only while its re-seed stream progresses (core.rs:1607-1613) —
    /// is silently void while every test stays green. **Issue #103.**
    ///
    /// With one range on the node, every core *is* the range's core, and the fan-out
    /// and the correct route are the same route.
    // PROPOSED(D-083): a stream's answers are stepped into the stream's range alone.
    SnapshotAckToEveryCore,
    /// A take copies the range's Raft state and **drops its user keys**, so the
    /// install's switch removes the receiver's user keys and puts nothing in their
    /// place: total, silent state-machine loss on every range installed from it.
    ///
    /// A range lives in two key intervals (D-066) and the take has to carry both. This
    /// carries one. Every event a correct install emits, it emits — the stream flows,
    /// the switch is made, the replica is created — which is why a check that counts
    /// events cannot see it and one that reads the installed state can.
    // PROPOSED(D-083): what an install installed is read back and traced.
    TakeSkipsTheUserKeys,
    /// A take copies the **whole** Raft interval, the log purpose included, as the
    /// one-group take does. The live install then puts the *leader's* log keys into
    /// the receiver's store, and nothing tombstones them back out: the node's repair
    /// carries no log tombstones precisely because the take carries no log keys
    /// (D-083's first departure from D-082). The two halves of that argument have to
    /// agree, and this is what catches them disagreeing.
    // PROPOSED(D-083): the stream carries no log key, so the repair tombstones none.
    TakeStreamsTheLogToo,
    /// The host is asked what a local input wants of its core **before** the node has
    /// checked whether that range is held.
    ///
    /// `Host::local_core` is not a pure question: a live install's repair is built in
    /// its `Ready` arm and handed to the `snapshot` task there. Asked first and held
    /// afterwards, a stream whose `Ready` arrives while its own range's persist is
    /// still outstanding builds a repair and lets the switch carrying it proceed
    /// against a write in flight — which is the one thing the hold exists to prevent.
    // PROPOSED(D-083): a live install holds one range and replaces its replica.
    AsksTheHostBeforeTheHold,
    /// Each replica's durable refused mark written in a batch that is **not synced**
    /// (D-067). Everything else is the correct node's: the same two keys, the same
    /// `RaftReseeded` when the write returns, and the same silence until the install.
    ///
    /// What a crash keeps of an unsynced write is the disk's draw, so the mark is
    /// there on some seeds and gone on others; where it is gone the replica opens
    /// fresh — term 0, no vote, incarnation 1 — and votes from then on, which is
    /// D-035's hole reopened. Its standard is therefore *rate* and not every seed,
    /// as `RemovalNotDurable`'s is (§10, D-167), and the re-seed shape's arm crashes on the
    /// mark's own trace event so that nothing else has synced the new engine's log by then.
    // PROPOSED(D-081): the re-seed shape's variant, approved as D-067.
    ReseedMarkNotSynced,
    /// The highest index handed to the `apply` task left at zero when a core is put
    /// on the node at its start, rather than started where the replica's own applied
    /// index stands (`Cores::insert`).
    ///
    /// It is D-083's watermark bug one moment earlier: that one left the watermark
    /// where the *replaced* replica stood across a live install, this one never sets
    /// it at all. A node whose replica's log was compacted past its applied index —
    /// every replica a snapshot has filled — then names, in its first `Apply` after a
    /// restart, indices the core no longer holds, and the node fails that range and
    /// stops. Where the log does still hold them the state machine simply does its
    /// whole life's work again.
    // PROPOSED(D-081): the applied watermark starts where the replica does.
    RestartAppliesFromZero,
    /// A follower's compaction record ([`SnapshotAction::Record`]) asked for by a core
    /// and queued nowhere: the node as it stood, where `Host::snapshot` counted the
    /// action and `install::job_of` answered `None` for it.
    ///
    /// The core sets `take_pending` when it asks and clears it when it is told the
    /// record was written, so a record that goes nowhere leaves that core asking for
    /// nothing ever again. It never compacts, which is the whole of D-065 undone and
    /// the follower-log bound with it; and a replica that has never taken a snapshot
    /// cannot stream one when it takes office, so a re-seed toward a range whose new
    /// leader had been a follower waits forever.
    ///
    /// [`SnapshotAction::Record`]: ananke_raft::core::SnapshotAction::Record
    // PROPOSED(D-081): a follower's compaction record reaches the `apply` task.
    RecordNeverQueued,
    /// A cap-wait answered with the same `Restart` a changed identity gets, which is
    /// the one answer the node had for both before D-090.
    ///
    /// The sender cannot tell the two apart, so RAFT.md:210-212's restart bound counts
    /// a stream that is merely waiting its turn: at the third ask its leader declares
    /// unusable a checkpoint nothing was ever wrong with, throws the stream away and
    /// asks for a fresh take. A node's receive cap sits below its range count on
    /// purpose (D-075; §12's re-seed shape), so this is not an edge — it is what every
    /// range over the cap gets.
    ///
    /// **It needs more than one range to be wrong about.** A cap-wait between ranges is
    /// the situation, and a node of one range never reaches it: the only sender its cap
    /// could be contended by is a stale leader of that same range, whose chunk a
    /// higher-term assembly displaces ([`Snapshots::superseded`]) and whose term the
    /// receiving store refuses outright. With one range and one slot the correct answer
    /// and this one are the same answer, because neither is ever sent.
    ///
    /// [`Snapshots::superseded`]: crate::snapshot::Snapshots
    // PROPOSED(D-090): a cap-wait is answered as a wait, not as a start-over.
    CapWaitIsAStartOver,
    /// A stream's restarts not counted: the node as it stood, with RAFT.md:210-212's
    /// bound absent.
    ///
    /// Neither bound is then reachable for a stream that keeps being told to start
    /// over — the restart bound because nothing counts, and the resend bound because
    /// every restart resets it — so a receiver that answers `Restart` forever is
    /// answered forever. That is the unbounded loop D-083 recorded: a run that told
    /// senders to start over 669 times and one that told them none differed in nothing
    /// a check could read.
    // PROPOSED(D-090): the node honours RAFT.md's restart bound.
    RestartsNotCounted,
    /// Q14's grouped applies built wrong: the `apply` task holds every range's ready
    /// job until it holds one of each range it has seen, and then runs the group, so
    /// a range that goes quiet — no leader, no writes — stalls the node's other
    /// ranges' applies behind it. SHARD.md §4 and §12 build grouping only if the
    /// measured apply lag asks for it, and never by waiting: this is the shape that
    /// measurement exists to rule out, and what `sim/folds.rs`'s apply-lag and
    /// cross-range hold folds trip on.
    // D-095: the variant the apply-lag and cross-range hold folds trip on.
    ApplyWaitsForEveryRange,
    /// A stream refused under the overlap rule is never retaken: at every wait's end the
    /// leader streams the same checkpoint again, where SHARD.md §5 (Q27) streams "from a
    /// fresh take if its checkpoint lies below the last split or merge its range
    /// applied, since only a newer snapshot can stop overlapping". A checkpoint of R
    /// from before R's own split names `[k1, k2)`; once R's right half is installed on
    /// the refusing node it overlaps it there, and on an idle range, which takes nothing
    /// by its threshold, it is refused for ever. The resplit run (`sim/split.rs`) catches
    /// it by its liveness: the node never makes R (D-110, #185's review, NB2).
    // D-110: the fresh take's variant.
    RetakeNeverAfterOverlap,
    /// A split's apply on a quarantined replica of its parent makes the right half with
    /// no quarantine, the node as it stood before D-130. The node re-seeded from a
    /// checkpoint below a split it had already applied replays that split, makes the
    /// right half again and votes in it, with the votes of the replica it lost gone
    /// with the engine that held them (D-035; #175). Seeds 3870 and 5303 of the sharded
    /// sweep lose committed entries that way.
    // D-130
    SplitLeavesQuarantineBehind,
    /// The tree before D-132: an install onto a replica the node holds a descriptor of
    /// replaces the plan's copy of its spans, taken at the stream's last chunk, and asks
    /// neither the store nor the host's table again after the awaits of its switch. A split
    /// applied through the log after that chunk, or a second stream's copy of configuration's
    /// span stepped after the first's `Switched` (#215), then has it remove the keys of a
    /// right half the node holds, with every descriptor right. Check 8's install clause sees
    /// the switch's spans (D-132). D-128's variant did the same to a replica with no
    /// descriptor. The correct node has no such replica any more, so it went (D-225).
    ///
    /// Its store can then stand at or past the snapshot when the switch is numbered, with
    /// what it applied there overwritten by the switch. The `snapshot` task's restatement
    /// keeps an index past the snapshot only where the store stood below it at the
    /// numbering, which on the correct node the skipped re-check guarantees; under this
    /// variant it takes the store and the `apply` task back to the snapshot, as the tree
    /// before D-132 did, so those entries are handed out again rather than lost (PROPOSED
    /// D-126, #113's second review, N1).
    // D-132
    // PROPOSED(D-126)
    InstallReplacesCopiedSpan,
    /// The tree before D-133: an install's switch and a split's apply of the same range do
    /// not exclude each other. `Engine::install_spans` numbers the switch at the call and
    /// makes it tens of milliseconds later, and the node's hold stops the range's core and
    /// not the `apply` task, so a split's apply queued before the hold lands between: its
    /// batch, written over the switch, makes the right half, and the switch, whose spans
    /// were read before the split narrowed the host's table, removes the right half's
    /// keys; where the apply carried the store past the snapshot's index, the switch takes
    /// it back there. A split in flight when the switch reads the table does the same from
    /// the other side. Check 8's install clause sees the switch's spans (seed 13283 of the
    /// sharded sweep, #225; PROPOSED D-133). It takes out the hold of the range that is
    /// installed and no other: the hold of the right half is D-214's and goes with
    /// [`RangeVariant::SplitIgnoresHeldRightHalf`](crate::range_variant::RangeVariant::SplitIgnoresHeldRightHalf).
    /// The range is held for every job of it since D-220, so under this variant no job of a
    /// range waits for its install, and it waits for none.
    // PROPOSED(D-133)
    // D-214
    // D-220
    SplitAppliesInsideTheSwitch,
    /// The tree before D-126: what a job the replaced core queued before a live
    /// install's hold applies after the switch is forgotten twice over. The restatements,
    /// the `snapshot` task's right after the switch and the host's at `Switched`, take the
    /// `apply` task's applied state and the store's applied index back to the snapshot
    /// below the entries that job applied, so the next `Apply` hands them out again, and
    /// the applied watermark stays at the snapshot below a compaction
    /// that job's record makes, so the next `Apply` names an index the replica the switch
    /// built has compacted away and the node stops (issue #113). The node holds a range's
    /// core across its install, not its `apply` task, so such a job can land. No sweep
    /// reaches it at its tiers; seed 13283 of the sharded sweep, past the nightly's range,
    /// did on D-126's own tree, failing on #225's window on the correct node too, and on the
    /// Stage C integration's tree reaches it on neither schedule, so it is not pinned and
    /// the pair is a unit pair (PROPOSED D-126 sections 6 and 7). Since D-220 such a job waits
    /// for the host's `Switched`, so the restatements have nothing to forget on the correct
    /// node, and the unit pair puts the job's entries into the store past the hold. The
    /// watermark still has: a record behind an entry past the snapshot runs after `Switched`,
    /// and the replica the switch built compacts past the watermark by it.
    // PROPOSED(D-126)
    // D-220
    SwitchForgetsLateApplies,
    /// The node before D-225: a re-seed makes every range that configuration names, the user
    /// ranges with a refused mark and no descriptor, and a user range comes back by its log
    /// where its leader still has the first entry. The overlap rule reads descriptors, so it
    /// lets the range's right half in beside it. The replay then writes old values over that
    /// right half's keys, leaves keys outside its next snapshot, or gives the range a
    /// descriptor over the right half, and an install can then remove the right half's keys
    /// (#248, #372). The four cases of `sim/ranges/ways.rs` catch it.
    // D-225
    ReseedMakesUserRanges,
    /// A later start on a directory that a re-seed built makes the user ranges that
    /// configuration names. Nothing marked them there, so each opens as a first start and votes
    /// on the store that the node lost. `no_vote_after_a_loss` names it. No start states such a
    /// replica, so the clause beside check 9 names what it applies (D-287).
    // D-225
    LaterStartMakesUserRanges,
    /// The node as it stood before D-127: a stream it holds and has not finished with
    /// is answered nothing. Its last chunk goes unanswered until the install it
    /// completes is made, a chunk of it that arrives while that install is pending is
    /// dropped without a word, and a chunk that reaches the node while the `snapshot`
    /// task makes any install waits behind it unanswered. The sender cannot tell that
    /// silence from a lost chunk, so it counts it against `CHUNK_RESENDS` and gives up
    /// streams whose installs are being made: on `sim/install.rs`'s 32 seeds, where no
    /// receiver is ever down, the node before D-127 gave up 21 streams on 14 seeds, and
    /// this variant on D-127's tree, which keeps the sender's new reading, 21 on 16
    /// (#120). Nothing else goes red, because the install lands without the stream; what
    /// the trace shows is the give-up (`RaftSnapshotGaveUp`), which `sim/install.rs`
    /// asserts never happens.
    // PROPOSED(D-127)
    SilentWhileInstalling,
    /// The node as it stood before D-195: a client's request for a range it holds no
    /// core of is counted as an input for a range not held (D-076) and dropped, never
    /// handed to the host, so it is never answered. SHARD.md §3 has such a node answer
    /// at receipt; the sender cannot tell this silence from a loss, and a write meeting it
    /// is abandoned as pending. Caught by a deterministic check in this crate
    /// (`a_request_for_a_range_with_no_core_is_counted_and_handed_to_the_host_once`) and,
    /// on every seed, by `sim/split.rs`'s late copy, whose copy (iv) node 4 then leaves
    /// unanswered, and its directed clients, whose first try node 4 leaves unanswered.
    // D-195
    UnheldLocalDropped,
    /// The node as it stood before D-180: a placeholder's rejection to a leader this node
    /// holds no route to is dropped, as every message without a route is, and never goes
    /// back to the sender of the append it answers. The placeholder is then silent. Its
    /// leader starts no snapshot stream for it, and counts it able to confirm reads that
    /// it never can (D-129), so it registers them until its node passes
    /// `READS_OUTSTANDING`. Caught by a deterministic check in this crate
    /// (`a_placeholders_rejection_goes_back_to_its_sender_only_without_a_route`) and, on
    /// every seed, by `sim/ranges/placeholder.rs`'s five-node cut and its lost voter.
    // D-180
    PlaceholderRefusalDropped,
    /// The clean-up of a range's old snapshot versions as it was before D-217. It reads the
    /// range's snapshot record first and lists the directories after, and it empties every
    /// version that the record, a stream and an overlap refusal's wait do not name.
    ///
    /// The `apply` task can start the range's next take between the two reads. The listing then
    /// holds a directory that the record as it was read does not name, and the clean-up empties
    /// it under the take. The take writes the rest and its format record, so the version reads
    /// complete with a table missing, and a leader streams it (#363). A clean-up met a take in
    /// progress 3 times in 86,522 over 1000 seeds of the node sweep and of the sharded one,
    /// each time before the take had written a file, so no sweep catches this one.
    ///
    /// Where the next take has begun before the clean-up reads the record, the version of the
    /// take that just ended goes, and that was the range's only whole one. A stream of it has to
    /// wait for another take. A crash that cuts the clean-up there can leave that version
    /// without its table, and the next search takes it for a whole one.
    ///
    /// Caught by deterministic checks in this crate
    /// (`a_take_that_starts_inside_a_clean_up_keeps_its_version_whole`,
    /// `a_clean_up_that_a_crash_cuts_leaves_a_whole_version_to_find`).
    // D-217
    SweepReadsTheRecordFirst,
    /// The re-seed and the start as they were before D-212: a re-seed ends without marking
    /// its directory whole, and a start opens the newest directory not marked lost without
    /// asking whether its re-seed finished (#99). A crash inside the re-seed is then opened
    /// as a store, as under [`OpenNewestEvenIfLost`](Self::OpenNewestEvenIfLost); and this
    /// one writes and reads no more than the node before D-212 did, so a run under it is
    /// that node's run. Caught by `reseed::tests` here and by `sim/reseed_cut_short.rs`'s
    /// crashes inside a re-seed.
    // D-212: a re-seed is whole or it is not opened.
    UnfinishedReseedOpened,
    /// The node as it stood before D-220. Of the jobs that its `apply` task runs for a range, a
    /// split, a change of voters and a registration alone hold the range against its install
    /// (PROPOSED D-133, D-160, D-159), and each only after the task has asked the applied index.
    /// Every other entry, a take and a record run inside the switch.
    ///
    /// The engine numbers an install when it is asked and switches tens of milliseconds later, so
    /// what such a job writes between lies on top of the snapshot (#225). A delete takes a key
    /// that the snapshot has again, and a write puts an older value over the snapshot's. Range
    /// 0's id counter goes back, and ids are given out twice. A record below the snapshot, whose
    /// log starts past it, leaves a store that does not open after a crash. An entry that asked
    /// the applied index before the switch and reaches the store after it is refused, and the
    /// range applies nothing more.
    ///
    /// The host's table of descriptors is as it was too. An install onto a range that the node
    /// has puts its descriptor there when the host steps `Switched`, and not at the switch. A
    /// placeholder that is admitted in between sees no overlap with a range that the table had no
    /// descriptor of, and the next install of that range takes the new replica's keys.
    ///
    /// No sweep catches it: 7 of 306,264 installs in 27,000 runs had an entry inside their
    /// switch, and none did harm. `server/switch_tests.rs` does, for each kind of job at every
    /// point of a switch, `sim/ranges/queued.rs` does for deletes on whole nodes, and
    /// `install.rs`'s test of a placeholder admitted before `Switched` for the table. With this
    /// variant on, a run is the run of the node before D-220.
    // D-220
    JobsRunInsideTheSwitch,
    /// A snapshot stream does not say which take it is of, in its chunks or in the answers
    /// to them: the node before D-226. A chunk or an answer of an older take at the same
    /// index and term, late from the network, counts as one of the stream that runs.
    ///
    /// An assembly begins as it did then, too: with whatever chunk comes first, also one from
    /// the middle of a file, and beside the files that a stream before it left in the staging
    /// directory. And an assembly that starts over forgets which term its leader has, so a
    /// leader of a later term does not get its slot of the receive cap. With this variant on, a
    /// run is the run of the node before D-226.
    // D-226: a stream is known by its take as well.
    StreamOfNoTake,
    /// A receive slot stays with its stream however long that has got no further: the node
    /// before D-238. A leader that is gone keeps its slot, if its range's next leader asks for
    /// none, and so does a stream whose range has left the node. A node whose slots are all
    /// taken so gets no snapshot of any other range until it starts anew.
    // D-238: a slot whose stream stands still goes to one that asks.
    StuckSlotIsKept,
    /// A snapshot stream ends with the office that opened it, on both ends: the node before
    /// D-270. The follower knows a stream by the leader's term as well, and takes the next
    /// office's for another one. The leader opens a stream anew for each office, and goes on with
    /// the old one, in the term that is over, until then. On a slow disk few offices last as long
    /// as the opening does, and a range with one copy seldom gets a second.
    // D-270: a stream outlives the office that opened it.
    StreamOfOneOffice,
    /// A round sends each message in a frame of its own, so a node sends as many frames as it has
    /// ranges with something to say, and not one for each peer: the instrument of the check on a
    /// round's frames (SHARD.md §4, Q12).
    // D-274
    FrameForEachMessage,
    /// An apply that fails ends its job, and the `raft` task does not hear of it: the node before
    /// D-294. Each later job of that range finds a gap in the order and is dropped, and a node that
    /// leads the range goes on leading it and answers no client (#432).
    // D-294: an error of the flusher or of an apply ends the server.
    ApplyFailsAlone,
    /// An error of the socket ends the node as if it had been told to: `run` returns `Ok(())`, and
    /// nothing says why.
    // D-294
    SocketEndsUnsaid,
    /// Reads wait above the node's setting without a bound: the node before D-295. It takes each one,
    /// so its client hears nothing while no follower confirms the leader, and for each it traces
    /// itself as failed, which it has not.
    // D-295
    ReadsWaitWithoutABound,
    /// The reads that wait on a core stay registered when an install replaces it: the node before
    /// D-295. The core in its place knows none of them, so their clients hear nothing, and each one
    /// counts for good against what the node lets wait.
    // D-295
    ReadsOutliveTheirCore,
    /// A split's apply on a replica that a re-seed built makes the right half with no mark as soon as the parent has
    /// been told that it votes again, wherever the split's entry lies. The entry can be one that the lost engine had
    /// applied, and that engine may have voted in the right half. The word speaks of the parent's votes alone.
    // D-316
    SplitTrustsTheParentsWord,
    /// The `raft` task itself waits until the engine has room, as soon as somebody has to. It answers no heartbeat
    /// meanwhile and sends none, so a disk that is slower than the clients costs leaders their offices.
    // D-334
    WaitsInTheLoop,
}

impl NodeVariant {
    /// Every variant, in order: what a check that runs them all iterates.
    pub const BUGS: &'static [NodeVariant] = &[
        NodeVariant::DeferredFlushedEarly,
        NodeVariant::StepWhilePersisting,
        NodeVariant::CollapseHeldTicks,
        NodeVariant::PersistsOneAtATime,
        NodeVariant::HeldNotCounted,
        NodeVariant::HeldLocalDropped,
        NodeVariant::PersistsNotArmed,
        NodeVariant::AppliedNotAdvanced,
        NodeVariant::TakeToSnapshotTask,
        NodeVariant::SharedStagingDir,
        NodeVariant::OneAssemblyPerNode,
        NodeVariant::VersionDirWithoutRange,
        NodeVariant::SweepAcrossRanges,
        NodeVariant::CapStreamsSent,
        NodeVariant::ChunksInBatchFrames,
        NodeVariant::InstallWithoutRepair,
        NodeVariant::AdoptedOnRangeInstall,
        NodeVariant::StagingByRangeAlone,
        NodeVariant::SlotReservedForWaiter,
        NodeVariant::CompleteOnRestart,
        NodeVariant::InstallWrongRangesSpans,
        NodeVariant::AdmitsAnUnhostedRange,
        NodeVariant::AssemblyHeldForDepartedSender,
        NodeVariant::InstallsADuplicateLastChunk,
        NodeVariant::RefuseOneRangeOnly,
        NodeVariant::ReseedIntoRefusedDir,
        NodeVariant::ReuseLostGeneration,
        NodeVariant::OpenNewestEvenIfLost,
        NodeVariant::ServeBeforeRefusedMark,
        NodeVariant::TasksOnTheRefusedDir,
        NodeVariant::StepWhileInstalling,
        NodeVariant::InstallKeepsTheOldCore,
        NodeVariant::ChunksToTheInbox,
        NodeVariant::TakeCheckpointsTheWholeNode,
        NodeVariant::InstallHoldsEveryRange,
        NodeVariant::InstallSweepsEveryStaging,
        NodeVariant::SnapshotAckToEveryCore,
        NodeVariant::TakeSkipsTheUserKeys,
        NodeVariant::TakeStreamsTheLogToo,
        NodeVariant::AsksTheHostBeforeTheHold,
        NodeVariant::ReseedMarkNotSynced,
        NodeVariant::RestartAppliesFromZero,
        NodeVariant::RecordNeverQueued,
        NodeVariant::CapWaitIsAStartOver,
        NodeVariant::RestartsNotCounted,
        NodeVariant::RefusedReadLeft,
        NodeVariant::OneSeedForEveryCore,
        NodeVariant::ApplyWaitsForEveryRange,
        NodeVariant::RetakeNeverAfterOverlap,
        NodeVariant::SplitLeavesQuarantineBehind,
        NodeVariant::InstallReplacesCopiedSpan,
        NodeVariant::SplitAppliesInsideTheSwitch,
        NodeVariant::SwitchForgetsLateApplies,
        NodeVariant::ReseedMakesUserRanges,
        NodeVariant::LaterStartMakesUserRanges,
        NodeVariant::SilentWhileInstalling,
        NodeVariant::UnheldLocalDropped,
        NodeVariant::PlaceholderRefusalDropped,
        NodeVariant::SweepReadsTheRecordFirst,
        NodeVariant::UnfinishedReseedOpened,
        NodeVariant::JobsRunInsideTheSwitch,
        NodeVariant::StreamOfNoTake,
        NodeVariant::StuckSlotIsKept,
        NodeVariant::StreamOfOneOffice,
        NodeVariant::FrameForEachMessage,
        NodeVariant::ApplyFailsAlone,
        NodeVariant::SocketEndsUnsaid,
        NodeVariant::ReadsWaitWithoutABound,
        NodeVariant::ReadsOutliveTheirCore,
        NodeVariant::SplitTrustsTheParentsWord,
        NodeVariant::WaitsInTheLoop,
    ];

    /// Q15's whole-node refusal and re-seed, in order: the seven ways to get a node's
    /// refusal wrong (SHARD.md §11, storage 8; D-077). Three of D-077's five are
    /// mutations a single-range world could not catch at all — with one range on a node,
    /// refusing only that range *is* refusing the node — and the two about directories
    /// need a node refused twice in a run, which one range reaches no sooner but which no
    /// check before D-077 asked of any node. D-077 built six: the sixth, a re-seeded
    /// replica's incarnation drawn from its range's stream, is a rule of the range
    /// layer's, a replica's incarnation at its creation, and is
    /// `RangeVariant::IncarnationPerRangeStream` since PROPOSED D-108. The sixth here is
    /// D-117's, [`TasksOnTheRefusedDir`](Self::TasksOnTheRefusedDir): a third about
    /// directories, which needs a node that is re-seeded and runs on, streams arriving,
    /// with no start between. The seventh is D-212's,
    /// [`UnfinishedReseedOpened`](Self::UnfinishedReseedOpened): a fourth about
    /// directories, which needs a crash inside the re-seed itself.
    // PROPOSED(D-108): D-077's sixth moved to the range layer's set.
    // D-117: the start's tasks on the refused directory.
    // D-212: a re-seed is whole or it is not opened.
    pub const RESEED: &'static [NodeVariant] = &[
        NodeVariant::RefuseOneRangeOnly,
        NodeVariant::ReseedIntoRefusedDir,
        NodeVariant::ReuseLostGeneration,
        NodeVariant::OpenNewestEvenIfLost,
        NodeVariant::ServeBeforeRefusedMark,
        NodeVariant::TasksOnTheRefusedDir,
        NodeVariant::UnfinishedReseedOpened,
    ];

    /// The `snapshot` task's own, in order: the sixteen ways to get a snapshot keyed by
    /// range and follower wrong (SHARD.md §11, raft 14; D-066). Nine of the sixteen
    /// are mutations a single-range, single-follower world could not catch at all:
    /// with one range and one stream, a shared staging directory, a staging directory
    /// keyed by range alone, one assembly, a version name without a range, a sweep
    /// across ranges, a cap of one stream sent and a slot reserved for a waiter are
    /// each indistinguishable from the correct node, and so are an install carrying
    /// the node's first hosted range's spans and an assembly held for a sender its
    /// range has superseded.
    pub const SNAPSHOT: &'static [NodeVariant] = &[
        NodeVariant::SharedStagingDir,
        NodeVariant::OneAssemblyPerNode,
        NodeVariant::VersionDirWithoutRange,
        NodeVariant::SweepAcrossRanges,
        NodeVariant::CapStreamsSent,
        NodeVariant::ChunksInBatchFrames,
        NodeVariant::InstallWithoutRepair,
        NodeVariant::AdoptedOnRangeInstall,
        NodeVariant::StagingByRangeAlone,
        NodeVariant::SlotReservedForWaiter,
        NodeVariant::CompleteOnRestart,
        NodeVariant::InstallWrongRangesSpans,
        NodeVariant::AdmitsAnUnhostedRange,
        NodeVariant::AssemblyHeldForDepartedSender,
        NodeVariant::InstallsADuplicateLastChunk,
        NodeVariant::StreamOfOneOffice,
    ];

    /// The node's snapshot *wiring*: the ten ways to get the running of
    /// [`mod@crate::snapshot`] inside the node's server wrong, as against the fifteen
    /// ways to get its discipline wrong ([`SNAPSHOT`](Self::SNAPSHOT)). Three of the
    /// ten — [`InstallHoldsEveryRange`](Self::InstallHoldsEveryRange),
    /// [`InstallSweepsEveryStaging`](Self::InstallSweepsEveryStaging) and
    /// [`SnapshotAckToEveryCore`](Self::SnapshotAckToEveryCore), issue #103's — are the
    /// correct wiring exactly on a node of one range, and can only be caught where a
    /// node hosts several.
    ///
    /// [`TakeCheckpointsTheWholeNode`](Self::TakeCheckpointsTheWholeNode) needs more
    /// than one range as well, but on narrower ground: it is *not* the correct take on
    /// a node of one range, because `checkpoint_spans` leaves the log purpose out and a
    /// whole-engine checkpoint takes it in, so the two differ by the whole log however
    /// many ranges there are. What one range cannot do is tell it from
    /// [`TakeStreamsTheLogToo`](Self::TakeStreamsTheLogToo), whose check reads the log
    /// keys this one's does not (D-083's review, correction 5).
    // PROPOSED(D-083): the node's snapshot wiring.
    pub const WIRING: &'static [NodeVariant] = &[
        NodeVariant::StepWhileInstalling,
        NodeVariant::InstallKeepsTheOldCore,
        NodeVariant::ChunksToTheInbox,
        NodeVariant::TakeCheckpointsTheWholeNode,
        NodeVariant::InstallHoldsEveryRange,
        NodeVariant::InstallSweepsEveryStaging,
        NodeVariant::SnapshotAckToEveryCore,
        NodeVariant::TakeSkipsTheUserKeys,
        NodeVariant::TakeStreamsTheLogToo,
        NodeVariant::AsksTheHostBeforeTheHold,
    ];

    /// The directed re-seed shape's own, outside §10's count of range-layer variants:
    /// D-067's [`ReseedMarkNotSynced`](Self::ReseedMarkNotSynced), the one way to get
    /// Q15's *durability* wrong as against the seven ways to get the refusal itself wrong
    /// ([`RESEED`](Self::RESEED)), and the four holes the shape found in the node when
    /// a refusal and the wiring first met on one tree — the applied index an install
    /// makes durable — no, that one is D-083's — the watermark a start begins at, a
    /// follower's compaction record, and the watermark a start begins at (D-081).
    ///
    /// `ReseedMarkNotSynced` is a mutation a single-range world could not catch
    /// either, for a reason of its own: the shape crashes the node on one replica's
    /// mark, and what the *other three* replicas restate afterwards is the evidence.
    /// With one range there is one mark, the crash is on the only replica there is,
    /// and a node that lost it has nothing left to compare it against.
    ///
    /// [`SwitchForgetsLateApplies`](Self::SwitchForgetsLateApplies) is the fourth: the
    /// family the shape's second restart was filed with as issue #113, a job the
    /// replaced core queued before a live install's hold landing after the switch.
    // PROPOSED(D-081): the re-seed shape's variant, approved as D-067.
    // PROPOSED(D-126): the shape's fourth.
    pub const SHAPE: &'static [NodeVariant] = &[
        NodeVariant::ReseedMarkNotSynced,
        NodeVariant::RestartAppliesFromZero,
        NodeVariant::RecordNeverQueued,
        NodeVariant::SwitchForgetsLateApplies,
    ];

    /// RAFT.md:209-212's bounds on a stream, and the answers that keep each bound from
    /// counting the wrong thing: the two ways to get D-090 wrong, and D-127's one way to
    /// make the resend bound count a receiver's deliberate silence.
    ///
    /// They are neither the `snapshot` task's discipline ([`SNAPSHOT`](Self::SNAPSHOT))
    /// nor its running inside the node ([`WIRING`](Self::WIRING)) but the *sender's*
    /// bookkeeping over a stream's answers, which had no bound at all until D-090.
    /// [`CapWaitIsAStartOver`](Self::CapWaitIsAStartOver) is one a node of a single range
    /// could not be wrong about; [`RestartsNotCounted`](Self::RestartsNotCounted) is
    /// wrong with one range too.
    /// [`SilentWhileInstalling`](Self::SilentWhileInstalling) is the receiver's half of
    /// the resend bound: the sender's count is right, and what it counts is a silence
    /// the receiver chose.
    // PROPOSED(D-090): the node honours RAFT.md's restart bound, and a cap-wait is not
    // one of the asks it counts.
    // PROPOSED(D-127)
    pub const BOUNDS: &'static [NodeVariant] = &[
        NodeVariant::CapWaitIsAStartOver,
        NodeVariant::RestartsNotCounted,
        NodeVariant::SilentWhileInstalling,
    ];

    /// The bit this variant takes in a [`NodeVariants`].
    const fn bit(self) -> u128 {
        match self {
            NodeVariant::DeferredFlushedEarly => 1,
            NodeVariant::StepWhilePersisting => 1 << 1,
            NodeVariant::CollapseHeldTicks => 1 << 2,
            NodeVariant::PersistsOneAtATime => 1 << 3,
            NodeVariant::HeldNotCounted => 1 << 4,
            NodeVariant::HeldLocalDropped => 1 << 19,
            NodeVariant::PersistsNotArmed => 1 << 5,
            NodeVariant::AppliedNotAdvanced => 1 << 6,
            NodeVariant::TakeToSnapshotTask => 1 << 7,
            NodeVariant::SharedStagingDir => 1 << 8,
            NodeVariant::OneAssemblyPerNode => 1 << 9,
            NodeVariant::VersionDirWithoutRange => 1 << 10,
            NodeVariant::SweepAcrossRanges => 1 << 11,
            NodeVariant::CapStreamsSent => 1 << 12,
            NodeVariant::ChunksInBatchFrames => 1 << 13,
            NodeVariant::InstallWithoutRepair => 1 << 14,
            NodeVariant::AdoptedOnRangeInstall => 1 << 15,
            NodeVariant::StagingByRangeAlone => 1 << 16,
            NodeVariant::SlotReservedForWaiter => 1 << 17,
            NodeVariant::CompleteOnRestart => 1 << 18,
            NodeVariant::RefuseOneRangeOnly => 1 << 20,
            NodeVariant::ReseedIntoRefusedDir => 1 << 21,
            NodeVariant::ReuseLostGeneration => 1 << 22,
            NodeVariant::OpenNewestEvenIfLost => 1 << 23,
            NodeVariant::ServeBeforeRefusedMark => 1 << 24,
            // PROPOSED(D-108): bit 25 held D-077's sixth, `IncarnationPerRangeStream`,
            // until it moved to the range layer's set.
            // D-117: bit 25 is D-117's, the start's tasks on the refused
            // directory.
            NodeVariant::TasksOnTheRefusedDir => 1 << 25,
            // Bits 20 to 25 were D-077's six, which `main` took while the snapshot
            // review's slice was open; before that merge the review's four held 20 to
            // 23. They take 26 to 29 instead, and D-083's ten follow at 30 to 39, so no
            // two variants share a bit. D-081's three for the directed re-seed shape
            // follow at 40 to 42. D-090's two are at 43 and 44 and D-076's review's two at 45
            // and 46. The variants up to D-270's fill all 64 bits of a `u64`, so
            // [`NodeVariants`] is a `u128` since D-274.
            NodeVariant::InstallWrongRangesSpans => 1 << 26,
            NodeVariant::AdmitsAnUnhostedRange => 1 << 27,
            NodeVariant::AssemblyHeldForDepartedSender => 1 << 28,
            NodeVariant::InstallsADuplicateLastChunk => 1 << 29,
            NodeVariant::StepWhileInstalling => 1 << 30,
            NodeVariant::InstallKeepsTheOldCore => 1 << 31,
            NodeVariant::ChunksToTheInbox => 1 << 32,
            NodeVariant::TakeCheckpointsTheWholeNode => 1 << 33,
            NodeVariant::InstallHoldsEveryRange => 1 << 34,
            NodeVariant::InstallSweepsEveryStaging => 1 << 35,
            NodeVariant::SnapshotAckToEveryCore => 1 << 36,
            NodeVariant::TakeSkipsTheUserKeys => 1 << 37,
            NodeVariant::TakeStreamsTheLogToo => 1 << 38,
            NodeVariant::AsksTheHostBeforeTheHold => 1 << 39,
            NodeVariant::ReseedMarkNotSynced => 1 << 40,
            NodeVariant::RestartAppliesFromZero => 1 << 41,
            NodeVariant::RecordNeverQueued => 1 << 42,
            // D-090's two: the restart bound RAFT.md states and the cap-wait it must
            // not count. Nineteen bits are left.
            NodeVariant::CapWaitIsAStartOver => 1 << 43,
            NodeVariant::RestartsNotCounted => 1 << 44,
            // D-076's review's two: a refused read's registration left behind, and one
            // seed for every core. Seventeen bits are left.
            NodeVariant::RefusedReadLeft => 1 << 45,
            NodeVariant::OneSeedForEveryCore => 1 << 46,
            // D-095: the apply task that waits for every range. Sixteen bits are
            // left.
            NodeVariant::ApplyWaitsForEveryRange => 1 << 47,
            // Bit 48 held D-096's `AnyFreshNodeBootstraps`, a fresh store taken
            // for a bootstrap, until PROPOSED D-108 moved it to the range layer's set.
            // D-105: bits 49 to 53 held §10's five — D-097's three for
            // routing, D-098's one for the meta range and D-099's one for the range-id
            // blocks — until D-105 moved them to the range layer's own set
            // (`crate::range_variant`).
            // PROPOSED(D-108): bits 25 and 48 to 53 are free, and seventeen bits are
            // left.
            // D-110: the overlap rule's fresh take never made. Bits 25 and 49
            // to 53 are free, and sixteen bits are left.
            // D-117: bit 25 taken above; the free bits are named below.
            NodeVariant::RetakeNeverAfterOverlap => 1 << 48,
            // Bit 49 was D-128's variant, which went with D-225. It is free.
            // D-130: a right half made on a quarantined parent with no
            // quarantine. Bits 51 to 53 are free, and thirteen bits are left.
            NodeVariant::SplitLeavesQuarantineBehind => 1 << 50,
            // D-132: an initialised replica's install replacing the plan's copy
            // of its spans. Bits 52 and 53 are free, and twelve bits are left.
            NodeVariant::InstallReplacesCopiedSpan => 1 << 51,
            // PROPOSED(D-133): a split's apply landing inside its range's switch.
            NodeVariant::SplitAppliesInsideTheSwitch => 1 << 52,
            // PROPOSED(D-126): a late job's applies forgotten at a switch. Bit 53: D-126 took
            // bit 52 on a tree without D-133, which took it too and merged first, and was
            // renumbered at the Stage C integration.
            NodeVariant::SwitchForgetsLateApplies => 1 << 53,
            // D-225: the bit of D-138's variant, which went with the replay, and the last one
            // that is free beside #381's.
            NodeVariant::ReseedMakesUserRanges => 1 << 54,
            NodeVariant::LaterStartMakesUserRanges => 1 << 63,
            // PROPOSED(D-127): a stream the node holds answered nothing while its install
            // is made. Bit 55: D-127 took bit 52 on a tree without D-133, D-126 or D-138, and
            // was renumbered at the Stage C integration.
            NodeVariant::SilentWhileInstalling => 1 << 55,
            // D-195: a request for a range with no core dropped, not answered.
            NodeVariant::UnheldLocalDropped => 1 << 56,
            // D-180: a placeholder's rejection dropped where it has no route.
            NodeVariant::PlaceholderRefusalDropped => 1 << 57,
            // D-238: a slot stays with a stream that stands still. The bit was
            // `UnanswerableStreamTakesASlot`'s, whose rule went with D-230: every stream can be
            // answered now.
            NodeVariant::StuckSlotIsKept => 1 << 58,
            // D-212: a re-seed that ends with no marker and is opened without one.
            NodeVariant::UnfinishedReseedOpened => 1 << 59,
            // D-217: a clean-up of old versions that reads the record before the listing.
            NodeVariant::SweepReadsTheRecordFirst => 1 << 60,
            // D-220: the jobs of a range run inside its install's switch.
            NodeVariant::JobsRunInsideTheSwitch => 1 << 61,
            // D-270: a stream ends with the office that opened it.
            NodeVariant::StreamOfOneOffice => 1 << 49,
            // D-226: a stream is known by its take as well.
            NodeVariant::StreamOfNoTake => 1 << 62,
            // D-274: a frame for each message, in place of one for each peer.
            NodeVariant::FrameForEachMessage => 1 << 64,
            // D-294
            NodeVariant::ApplyFailsAlone => 1 << 65,
            NodeVariant::SocketEndsUnsaid => 1 << 66,
            // D-295
            NodeVariant::ReadsWaitWithoutABound => 1 << 67,
            NodeVariant::ReadsOutliveTheirCore => 1 << 68,
            // D-316
            NodeVariant::SplitTrustsTheParentsWord => 1 << 69,
            // D-334
            NodeVariant::WaitsInTheLoop => 1 << 70,
        }
    }

    /// The name a report prints.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            NodeVariant::DeferredFlushedEarly => "DeferredFlushedEarly",
            NodeVariant::StepWhilePersisting => "StepWhilePersisting",
            NodeVariant::CollapseHeldTicks => "CollapseHeldTicks",
            NodeVariant::PersistsOneAtATime => "PersistsOneAtATime",
            NodeVariant::HeldNotCounted => "HeldNotCounted",
            NodeVariant::HeldLocalDropped => "HeldLocalDropped",
            NodeVariant::PersistsNotArmed => "PersistsNotArmed",
            NodeVariant::AppliedNotAdvanced => "AppliedNotAdvanced",
            NodeVariant::TakeToSnapshotTask => "TakeToSnapshotTask",
            NodeVariant::SharedStagingDir => "SharedStagingDir",
            NodeVariant::OneAssemblyPerNode => "OneAssemblyPerNode",
            NodeVariant::VersionDirWithoutRange => "VersionDirWithoutRange",
            NodeVariant::SweepAcrossRanges => "SweepAcrossRanges",
            NodeVariant::CapStreamsSent => "CapStreamsSent",
            NodeVariant::ChunksInBatchFrames => "ChunksInBatchFrames",
            NodeVariant::InstallWithoutRepair => "InstallWithoutRepair",
            NodeVariant::AdoptedOnRangeInstall => "AdoptedOnRangeInstall",
            NodeVariant::StagingByRangeAlone => "StagingByRangeAlone",
            NodeVariant::SlotReservedForWaiter => "SlotReservedForWaiter",
            NodeVariant::CompleteOnRestart => "CompleteOnRestart",
            NodeVariant::RefuseOneRangeOnly => "RefuseOneRangeOnly",
            NodeVariant::ReseedIntoRefusedDir => "ReseedIntoRefusedDir",
            NodeVariant::ReuseLostGeneration => "ReuseLostGeneration",
            NodeVariant::OpenNewestEvenIfLost => "OpenNewestEvenIfLost",
            NodeVariant::ServeBeforeRefusedMark => "ServeBeforeRefusedMark",
            NodeVariant::TasksOnTheRefusedDir => "TasksOnTheRefusedDir",
            NodeVariant::InstallWrongRangesSpans => "InstallWrongRangesSpans",
            NodeVariant::AdmitsAnUnhostedRange => "AdmitsAnUnhostedRange",
            NodeVariant::AssemblyHeldForDepartedSender => "AssemblyHeldForDepartedSender",
            NodeVariant::InstallsADuplicateLastChunk => "InstallsADuplicateLastChunk",
            NodeVariant::StepWhileInstalling => "StepWhileInstalling",
            NodeVariant::InstallKeepsTheOldCore => "InstallKeepsTheOldCore",
            NodeVariant::ChunksToTheInbox => "ChunksToTheInbox",
            NodeVariant::TakeCheckpointsTheWholeNode => "TakeCheckpointsTheWholeNode",
            NodeVariant::InstallHoldsEveryRange => "InstallHoldsEveryRange",
            NodeVariant::InstallSweepsEveryStaging => "InstallSweepsEveryStaging",
            NodeVariant::SnapshotAckToEveryCore => "SnapshotAckToEveryCore",
            NodeVariant::TakeSkipsTheUserKeys => "TakeSkipsTheUserKeys",
            NodeVariant::TakeStreamsTheLogToo => "TakeStreamsTheLogToo",
            NodeVariant::AsksTheHostBeforeTheHold => "AsksTheHostBeforeTheHold",
            NodeVariant::ReseedMarkNotSynced => "ReseedMarkNotSynced",
            NodeVariant::RestartAppliesFromZero => "RestartAppliesFromZero",
            NodeVariant::RecordNeverQueued => "RecordNeverQueued",
            NodeVariant::CapWaitIsAStartOver => "CapWaitIsAStartOver",
            NodeVariant::RestartsNotCounted => "RestartsNotCounted",
            NodeVariant::RefusedReadLeft => "RefusedReadLeft",
            NodeVariant::OneSeedForEveryCore => "OneSeedForEveryCore",
            NodeVariant::ApplyWaitsForEveryRange => "ApplyWaitsForEveryRange",
            NodeVariant::RetakeNeverAfterOverlap => "RetakeNeverAfterOverlap",
            NodeVariant::SplitLeavesQuarantineBehind => "SplitLeavesQuarantineBehind",
            NodeVariant::InstallReplacesCopiedSpan => "InstallReplacesCopiedSpan",
            NodeVariant::SplitAppliesInsideTheSwitch => "SplitAppliesInsideTheSwitch",
            NodeVariant::SwitchForgetsLateApplies => "SwitchForgetsLateApplies",
            NodeVariant::ReseedMakesUserRanges => "ReseedMakesUserRanges",
            NodeVariant::LaterStartMakesUserRanges => "LaterStartMakesUserRanges",
            NodeVariant::SilentWhileInstalling => "SilentWhileInstalling",
            NodeVariant::UnheldLocalDropped => "UnheldLocalDropped",
            NodeVariant::PlaceholderRefusalDropped => "PlaceholderRefusalDropped",
            NodeVariant::SweepReadsTheRecordFirst => "SweepReadsTheRecordFirst",
            NodeVariant::UnfinishedReseedOpened => "UnfinishedReseedOpened",
            NodeVariant::JobsRunInsideTheSwitch => "JobsRunInsideTheSwitch",
            NodeVariant::StreamOfNoTake => "StreamOfNoTake",
            NodeVariant::StuckSlotIsKept => "StuckSlotIsKept",
            NodeVariant::StreamOfOneOffice => "StreamOfOneOffice",
            NodeVariant::FrameForEachMessage => "FrameForEachMessage",
            NodeVariant::ApplyFailsAlone => "ApplyFailsAlone",
            NodeVariant::SocketEndsUnsaid => "SocketEndsUnsaid",
            NodeVariant::ReadsWaitWithoutABound => "ReadsWaitWithoutABound",
            NodeVariant::ReadsOutliveTheirCore => "ReadsOutliveTheirCore",
            NodeVariant::SplitTrustsTheParentsWord => "SplitTrustsTheParentsWord",
            NodeVariant::WaitsInTheLoop => "WaitsInTheLoop",
        }
    }
}

impl fmt::Display for NodeVariant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// A set of [`NodeVariant`]s, shaped like [`ananke_raft::core::Variants`] so the two
/// read alike where a scenario configures both. The word is 128 bits: the node's variants
/// outgrew a `u32` in Stage B and have filled a `u64` since. Nothing but this module reads the
/// bits.
// D-274: a `u128`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NodeVariants(u128);

impl NodeVariants {
    /// The correct node: no variant.
    #[must_use]
    pub const fn correct() -> Self {
        Self(0)
    }

    /// The node with exactly these variants.
    #[must_use]
    pub fn of(variants: &[NodeVariant]) -> Self {
        let mut bits = 0;
        let mut i = 0;
        while i < variants.len() {
            bits |= variants[i].bit();
            i += 1;
        }
        Self(bits)
    }

    /// Whether `variant` is in the set.
    #[must_use]
    pub const fn contains(self, variant: NodeVariant) -> bool {
        self.0 & variant.bit() != 0
    }

    /// Whether this is the correct node.
    #[must_use]
    pub const fn is_correct(self) -> bool {
        self.0 == 0
    }

    /// The set with `variant` added.
    #[must_use]
    pub const fn with(self, variant: NodeVariant) -> Self {
        Self(self.0 | variant.bit())
    }
}

impl fmt::Display for NodeVariants {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_correct() {
            return f.write_str("correct");
        }
        let mut first = true;
        for variant in NodeVariant::BUGS {
            if self.contains(*variant) {
                if !first {
                    f.write_str("+")?;
                }
                first = false;
                f.write_str(variant.name())?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_variant_takes_a_bit_of_its_own() {
        let mut seen = 0u128;
        for variant in NodeVariant::BUGS {
            assert_eq!(seen & variant.bit(), 0, "{variant} shares a bit");
            seen |= variant.bit();
        }
        // Twenty of the round's and the snapshot task's, the snapshot review's four,
        // five of D-077's six for Q15's whole-node refusal and re-seed, D-083's ten for
        // the snapshot wiring, D-081's three for the directed re-seed shape, D-090's two
        // for a stream's bounds, D-076's review's two and D-095's one for the `apply`
        // task that waits for every range. §10's five that D-097 to D-099 built here are
        // the range layer's since D-105 (`crate::range_variant`), and no
        // variant of §10 is a node variant; D-077's sixth and D-096's one, range-layer
        // instruments outside §10's count, are the range layer's since PROPOSED D-108.
        // D-110's one is the overlap rule's fresh take never made. D-128's one went with
        // D-225, as D-138's did.
        // D-117's one, the start's tasks on the refused directory, is Q15's sixth. D-130's
        // one is a right half made on a quarantined parent with no quarantine. D-132's one
        // is an initialised replica's install replacing the plan's copy of its spans, and
        // D-133's one a split's apply landing inside its range's switch.
        // D-126's one is the shape's fourth, a late job's applies a switch forgot. D-138's
        // one went with the replay, and D-225 has two in its place: a re-seed and a later start
        // that make the user ranges. D-127's
        // one, the bounds' third, a receiver silent while it installs. D-195's one is a
        // request for a range with no core dropped instead of answered. D-180's two are a
        // placeholder's rejection dropped where the node has no route to its leader, and a
        // receive slot taken by a stream the node has no route to answer. D-217's one is a
        // clean-up of old snapshot versions that reads the record before it lists them.
        // D-212's one is Q15's seventh, a directory opened whose re-seed never finished.
        // D-220's one is a range's jobs run inside its install's switch.
        // PROPOSED(D-108)
        // D-110
        // D-117
        // D-128
        // D-130
        // D-132
        // PROPOSED(D-133)
        // PROPOSED(D-126)
        // PROPOSED(D-138)
        // PROPOSED(D-127)
        // D-195
        // D-180
        // D-217
        // D-212
        // D-220
        // D-226
        // D-230: D-180's second one went with its rule.
        // D-270
        // D-274: one is a frame for each message.
        // D-294: one is an apply that fails and does not end the node, and one a socket whose error
        // is not said.
        // D-295: one lets reads wait without a bound, and one leaves them registered when an install
        // replaces their core.
        // D-334: one waits for its engine in the loop.
        assert_eq!(NodeVariant::BUGS.len(), 71);
        for variant in NodeVariant::SNAPSHOT
            .iter()
            .chain(NodeVariant::WIRING)
            .chain(NodeVariant::RESEED)
            .chain(NodeVariant::SHAPE)
            .chain(NodeVariant::BOUNDS)
        {
            assert!(
                NodeVariant::BUGS.contains(variant),
                "{variant} is not in BUGS"
            );
        }
        assert_eq!(NodeVariant::SNAPSHOT.len(), 16);
        assert_eq!(NodeVariant::WIRING.len(), 10);
        assert_eq!(NodeVariant::RESEED.len(), 7);
        assert_eq!(NodeVariant::SHAPE.len(), 4);
        assert_eq!(NodeVariant::BOUNDS.len(), 3);
        // The discipline, the wiring, the re-seed, the shape and the bounds are pairwise
        // disjoint: a
        // variant is a way to get the `snapshot` task's keys, caps and frames wrong, a
        // way to get its running inside the node wrong, a way to get Q15's whole-node
        // refusal wrong, one of the shape's own, or a way to get a stream's bounds wrong,
        // and never two of them.
        let sets = [
            ("SNAPSHOT", NodeVariant::SNAPSHOT),
            ("WIRING", NodeVariant::WIRING),
            ("RESEED", NodeVariant::RESEED),
            ("SHAPE", NodeVariant::SHAPE),
            ("BOUNDS", NodeVariant::BOUNDS),
        ];
        for (i, (left, one)) in sets.iter().enumerate() {
            for (right, other) in &sets[i + 1..] {
                for variant in *one {
                    assert!(
                        !other.contains(variant),
                        "{variant} is in both {left} and {right}"
                    );
                }
            }
        }
        // D-090's two and D-127's one are a fourth kind: a stream's bookkeeping over its
        // answers, which is none of the three above.
        for variant in NodeVariant::BOUNDS {
            assert!(
                !NodeVariant::SNAPSHOT.contains(variant)
                    && !NodeVariant::WIRING.contains(variant)
                    && !NodeVariant::RESEED.contains(variant),
                "{variant} is in two sets"
            );
        }
    }

    #[test]
    fn a_set_holds_what_it_was_given_and_nothing_else() {
        let set = NodeVariants::of(&[
            NodeVariant::CollapseHeldTicks,
            NodeVariant::PersistsOneAtATime,
        ]);
        assert!(set.contains(NodeVariant::CollapseHeldTicks));
        assert!(set.contains(NodeVariant::PersistsOneAtATime));
        assert!(!set.contains(NodeVariant::DeferredFlushedEarly));
        assert!(!set.is_correct());
        assert!(NodeVariants::correct().is_correct());
        assert_eq!(set.to_string(), "CollapseHeldTicks+PersistsOneAtATime");
        assert_eq!(NodeVariants::correct().to_string(), "correct");
        assert_eq!(
            NodeVariants::correct()
                .with(NodeVariant::CollapseHeldTicks)
                .with(NodeVariant::PersistsOneAtATime),
            set
        );
    }
}

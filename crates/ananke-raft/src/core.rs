//! The protocol core (RAFT.md §1 and §3): Figure 2 of the paper with pre-vote
//! (thesis §9.6), a no-op on election (thesis §6.4), batching and pipelining with
//! moirae's deviation D1, as a pure state machine. Nothing here does I/O.
//!
//! [`Raft::step`] takes one [`Input`] and returns [`Output`]s in order. The server
//! executes them in that order and completes a [`Output::Persist`] before acting on
//! anything after it: the persist always comes first, and the messages that depend
//! on it after. That order is the persistence discipline of Figure 2, and the server
//! that breaks it is a variant the sweep must catch.
//!
//! The log lives in the core as a vector for now; the store keeps the durable copy
//! and the server hands the log back at restart. The election timeout is drawn from
//! a small generator seeded by the server from its protocol stream, so the core stays
//! a function of its inputs and its seed.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;

use ananke_env::TraceEvent;
use bytes::Bytes;

use crate::message::{Incarnation, Message, NO_STORE};
use crate::types::{Configuration, Entry, Index, Payload, ServerId, Term};

/// The known-buggy variants beside the correct one (RAFT.md §5). Each breaks one
/// rule; the sweep must catch each and pass the correct one. The core enforces the
/// rules of the protocol; the server (`node.rs`) enforces the two disciplines that
/// are about I/O order, [`Variant::SendBeforePersist`] and
/// [`Variant::ApplyBeforeCommit`], and the one about the order of ticks and messages,
/// [`Variant::LateTicksAfterMessages`], and the core ignores those.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Variant {
    /// Figure 2 with pre-vote, as RAFT.md §1 says.
    #[default]
    Correct,
    /// The server sends a step's messages before the step's persist is durable
    /// (Figure 2, thesis §3.8): a crash between the two lets a leader count an entry
    /// on a follower that never had it.
    SendBeforePersist,
    /// The server applies entries as they are appended, not as they are committed
    /// (Figure 2): a follower or a deposed leader applies an entry that is later
    /// truncated, and a client is told its write happened.
    ApplyBeforeCommit,
    /// Elections start without a pre-vote round (thesis §9.6): a rejoining server
    /// raises the term and deposes a working leader.
    NoPreVote,
    /// The commit index advances for any entry replicated on a majority, whatever
    /// its term (§5.4.2, Figure 8): a later leader can overwrite it.
    CountOlderTermForCommit,
    /// A follower truncates from the previous index on every AppendEntries, not
    /// only at a conflict (moirae rule 3): a duplicated older request deletes
    /// committed entries.
    TruncateOnEveryAppend,
    /// The election timer resets on any message (moirae rule 5): elections stall.
    ResetTimerOnAnyRpc,
    /// The election restriction compares last indices before last terms (§5.4.1):
    /// a longer stale log wins.
    IndexFirstElectionRestriction,
    /// The leader trusts every follower's promise without the drift guard (RAFT.md
    /// §1): a follower whose clock runs fast times out before the leader thinks
    /// its lease ends, and a lease read is served stale.
    LeaseTrustsTheClock,
    /// While a joint configuration is in force, elections and commits count one
    /// majority of the two voter sets merged, not a majority of each (thesis
    /// §4.3): a majority of the union need not contain a majority of `C_old` or
    /// of `C_new`, so a server still on `C_old` can commit or elect against a
    /// disjoint majority, which is the split brain joint consensus exists to
    /// forbid. Caught during 3 → 5 → 3 under partition by commit majority,
    /// election safety or leader completeness.
    SingleMajorityInJointConsensus,
    /// The server installing a snapshot writes the staging directory's `CURRENT`
    /// before the rest of the staged store is durable (RAFT.md §1, D-024): a crash
    /// mid-install then comes back on a store that opens but was never repaired,
    /// the leader's Raft state in place of the receiver's, and state machine safety
    /// catches the state that never existed after the restart. The install order is
    /// the server's business (`snapshot.rs`); the core ignores this variant.
    SnapshotWithoutCurrentLast,
    /// The adoption of a staged install as it was built under D-038, before
    /// D-041: the old store's `CURRENT` and files are removed before
    /// the staged copies and their directory entries are durable, a staging
    /// `CURRENT` that exists but does not parse is swept as debris, and a store
    /// directory emptied that way opens as a fresh store, since nothing marks it
    /// as one. A crash inside the copy whose bit rot lands on the staging
    /// `CURRENT` then restarts the server on an empty store: a voter forgets its
    /// term, its vote and its committed entries, which committed-entries-stay
    /// reports at the restatement (the nightly's seed 6325). The adoption is the
    /// server's business (`snapshot.rs`, `node.rs`); the core ignores this
    /// variant.
    // D-041: the crash-safe adoption and the store identity marker.
    AdoptionAsBuilt,
    /// The leader ignores the store incarnation its followers answer with
    /// (RAFT.md §3): the leader as built before D-042. A follower re-seeded
    /// from a snapshot comes back with a log shorter than what it had
    /// acknowledged, the leader's match index for it is monotone by design
    /// (D-026) and its probe never goes below the match, so every rejection is
    /// discarded, the follower is never designated snapshot-fed and never
    /// counted again — until the leader changes. With the other follower
    /// unavailable, commits stall: the sweep's liveness check.
    // D-042: store incarnations.
    IgnoreIncarnation,
    /// The leader's snapshot takes share one mutable directory per index,
    /// rewritten by every take under whatever stream is reading it, and the
    /// leader streams to one designated follower at a time, every other one
    /// queued behind it: the behaviour as built before D-043. A take
    /// at an index already recorded — the retake a failed stream asks for —
    /// sweeps the directory a running stream reads, so sender and receiver fall
    /// out of step and the stream never completes; a second designated follower
    /// waits behind it and gets no entries either, so neither can be counted,
    /// the leader loses its quorum and nothing commits, which the sweep's
    /// liveness check reports (nightly run 34496762339, seed 5909). The
    /// directories and the streams are the server's business (`snapshot.rs`,
    /// `node.rs`); the core ignores this variant.
    SharedSnapshotDir,
    /// A refusal that lives only in the running process, and a refused engine
    /// that keeps working: the server as built before D-044. Nothing
    /// records the loss in the store directory, so the next start decides afresh
    /// on whatever the refused engine has since made of the disk; and that
    /// engine, opened on a recovery which dropped a table, still flushes the
    /// memtable the recovery replayed — a manifest without the dropped table,
    /// `CURRENT` switched to it, and the log segments that held the lost records
    /// deleted. The store is self-consistent by then, so a crash and restart
    /// opens it clean: a voter with a hole in its state machine restates
    /// `RaftRecovered`, rejoins and pre-votes, which state machine safety
    /// reports at the restatement whose log cannot account for the applied index
    /// it recovered (the thousand-seed premerge, seed 687). The marker and the
    /// quiesce are the server's business (`store.rs`, `node.rs`,
    /// `ananke-storage`); the core ignores this variant.
    // D-044: a durable refusal, and a refused engine that does no work.
    RefusalNotDurable,
    /// A refused follower's rejection counts for check quorum whatever the
    /// leader's re-seed stream to it does: the leader as built before D-049. A
    /// refused server answers every AppendEntries (RAFT.md §3), so with the
    /// leader's other follower away a leader whose stream to the refused one has
    /// stalled keeps its office on answers that can never make a commit, and
    /// nobody else can be elected while it holds it. The directed re-seed scenario
    /// blocks the stream and catches the leader that does not step down. The
    /// counting is the core's; the stream's acknowledgements reach it from the
    /// server (`node.rs`).
    // D-049: a refused follower counts for check quorum only while its re-seed
    // stream progresses.
    RefusedCountsForQuorum,
    /// Nothing from a refused follower counts for check quorum, however its
    /// re-seed stream progresses: the alternative D-049 rejected. With the
    /// leader's other follower away, the leader steps down mid-re-seed at the
    /// first window it hears only from the follower it is re-seeding, and since a
    /// re-seeded server never votes (D-035) no leader can be elected until the
    /// third server returns. The directed re-seed scenario leaves the stream open
    /// and catches the leader that steps down before the install completes. In a
    /// set with [`Variant::RefusedCountsForQuorum`], that variant's counting wins.
    // D-049: a refused follower counts for check quorum only while its re-seed
    // stream progresses.
    RefusedNeverCounts,
    /// A replica that is not leading never compacts: the server as built before
    /// D-065. Its log keeps every entry since the last snapshot a leader gave it
    /// or it took itself, so a replica that trails and is never streamed to grows
    /// its in-memory log with the run. This is the variant
    /// [`crate::core`]'s follower trigger is paired with: the bound Stage B's exit
    /// asks for (`sim::raft::FOLLOWER_LOG_BOUND`) is a statement about the
    /// correct server that must be false of a server without the trigger, and
    /// without this variant nothing in the tree could make the assertion fire.
    // PROPOSED(D-078): a follower compacts its log to its own applied index.
    FollowerNeverCompacts,
    /// A leader keeps a read it can never confirm, and goes on registering more: the
    /// core as built before D-129. With its followers' latest answers echoing 0 the
    /// leader commits, keeps its office under check quorum, and no election can
    /// succeed (D-035), so nothing ever answers those reads or deposes the leader
    /// that holds them. The simulator's bound on a replica's registered reads
    /// (`READS_OUTSTANDING`) is what catches it, on the directed run that holds a
    /// leader there with clients reading (`reseed::run_unconfirmable_reads`). The
    /// leader still traces the state: only the refusal and the drop are gone.
    // D-129: a leader refuses a read it can never confirm.
    UnconfirmableReadKept,
    /// A re-seeded replica of the **root**, range 0, grants votes and pre-votes past
    /// its quarantine, where every other replica of the node keeps D-035. It still
    /// never campaigns and still makes no lease promise: the one rule broken is "grants
    /// no vote". The cut then elects whoever is left on the root, where the keeper alone
    /// is no majority. Until D-119 this passed ten thousand seeds of the sharded
    /// quorum scenario, which asked its hold of the user ranges alone (issue #143). A
    /// server of one group runs range 2 (`node::SINGLE_GROUP`), so this changes nothing
    /// there: it is a bug a node hosting the root can have and one group cannot.
    // D-119: the hold clauses ask the system ranges too.
    ReseededRootReplicaVotes,
    /// [`Variant::ReseededRootReplicaVotes`] on the **meta range**, range 1, and on no
    /// other: the second of the two ranges where the cluster's routing lives.
    // D-119: the hold clauses ask the system ranges too.
    ReseededMetaReplicaVotes,
    /// A follower's store that a re-seed built counts for commits and for check quorum
    /// from its first answer on: the whole of D-212 left out, as the server was built
    /// before it. No replica marks its answers, no leader puts a fence behind a loss, and
    /// none tells a follower that its loss is settled. A learner that loses the store it had
    /// caught up on is still caught up. The store that the follower lost may have voted for
    /// a candidate that has not taken office yet. A leader that commits through the rebuilt
    /// store then acknowledges an entry which the later leader does not hold, and which it
    /// overwrites (#348). [`crate::invariants::commit_majority`] sees the commit, whether or
    /// not a rival follows.
    // D-212: a re-seeded follower counts behind a fence.
    ReseededCountsAtOnce,
    /// The leader tells a re-seeded follower that its loss is settled with its first
    /// append after the fence, before the fence is committed. The follower's mark then goes
    /// before the danger does. If the leader falls before the commit, a later one counts
    /// the follower at once, for it reads no mark. With five voters the store that was lost
    /// can still elect a rival over it.
    // D-212: a re-seeded follower counts behind a fence.
    ReseededToldAtOnce,
    /// A leader goes on serving reads by its lease after it has sent `TimeoutNow`: the core
    /// as built before D-215. The server that it asks stands at once, with vote requests that
    /// carry the mark of the hand-over, and a follower grants such a request although it has
    /// promised its leader not to vote. So the next leader can have committed a write while
    /// the old one's lease still runs, and a read by that lease does not see the write (#361).
    // D-215: a lease ends when its leader hands over.
    LeaseOutlivesHandOver,
    /// A server keeps the mark of a hand-over after the election that its leader asked for has
    /// ended without a win, and puts it on the vote requests of its next election, which
    /// nobody asked for: the core as built before D-215. A follower takes a marked request
    /// although it has promised its leader not to vote. Even if it refuses the vote, it takes
    /// the later term and forgets its leader, so it can vote for a third server while that
    /// leader's lease still runs (#361).
    // D-215: the mark of a hand-over holds for one election.
    HandOverMarkKept,
    /// A server that starts votes for anyone at once: the core as built before D-215. What it
    /// promised its leader was in the memory of the process that ended, and the leader's lease
    /// still counts on it. So another leader can be elected with its vote, and commit, while
    /// the first one's lease runs (#362).
    // D-215: a server that starts keeps the longest promise it can have made.
    PromiseForgottenAtStart,
    /// A follower takes a later term from an answer, whatever it promised: the core as built
    /// before D-215. The answer can be to a vote request or an append that the server sent in
    /// an earlier term, and come at any later time. With that term the follower forgets its
    /// leader and votes for anyone, while the leader's lease still counts on it.
    // D-215: no answer lifts a promise.
    PromiseForgottenAtAnswer,
    /// A server that its latest configuration leaves out never starts an election, whether
    /// that entry is committed or not: the core as built before D-213. After a change that
    /// did not finish, such a server can have the best log. The voters lose to that log and
    /// the server may not stand, so the range has no leader, although a majority of each side
    /// of the change is up (#349).
    // D-213: a server that its configuration leaves out stands until it knows that it is out.
    LeftOutNeverStands,
    /// A server that its latest configuration leaves out counts its own vote on each side of
    /// that configuration. The thesis has it count no vote of its own (§4.2.2). With one, two
    /// servers can win the same term.
    // D-213: a server that its configuration leaves out stands until it knows that it is out.
    LeftOutCountsItself,
    /// A server that its latest configuration leaves out stops standing once it knows that
    /// entry to be committed, whatever follows it in its log. A tail of a newer term, which no
    /// voter has, then beats every voter's log, and the one server that has it may not stand.
    // D-213: a server that its configuration leaves out stands until it knows that it is out.
    LeftOutForgetsItsTail,
    /// A leader that an answer in a newer term deposes keeps the election timer that it had in
    /// office: the core as built before D-219. That timer ran out long ago, so the server
    /// stands at its next tick. It can win the lead back before the new leader's first append
    /// arrives (#353).
    // D-219: a leader that an answer deposes waits an election timeout.
    DeposedLeaderStandsAtOnce,
    /// A server that may not stand keeps the name of its leader when its election timer runs
    /// out: the core as built before D-213. The timer starts again, so the server answers as
    /// if it had just heard from that leader, and refuses its vote for one more minimum
    /// election timeout. An election that needs several such servers can wait for many
    /// timeouts (#368).
    // D-213: a server that may not stand forgets a leader that it no longer hears.
    SilentServerKeepsItsLeader,
    /// A loop that is late draws by lot, as a loop on time does, whether an append that waited
    /// goes before the ticks that are due: both servers as built before D-215. A loop is late
    /// after a slow write, or when its process has not run for a while. The ticks from before
    /// the append came are then counted against the promise that it makes, and the promise ends
    /// too early by as much. So the follower can vote for another server while its leader's
    /// lease still counts on it (#367). The loops are the servers' business ([`crate::ticker`],
    /// for `node.rs` here and for `ananke-shard`'s node, which reads its cores' variants for
    /// it), and the core ignores this variant.
    // D-215: an append of the core's own term or of a later one waits for the ticks of a late loop.
    LateTicksAfterMessages,
    /// A leader takes an answer to an append that it sent in an earlier term for an answer to
    /// its present office: the core as built before D-215. So it counts the moment at which
    /// that append was sent as the follower's promise, and as the confirmation of a read. A
    /// server's clock starts with its process, and if the append is from an earlier process,
    /// that moment can lie far ahead of what the clock reads now. Then the lease lasts about as
    /// long as the earlier process was up. And if the append began where the log begins, the
    /// leader takes the follower for a server without a log. It waits for a snapshot to send
    /// it, and a new group has none to send, so nothing is committed any more (#374).
    // D-215: a leader takes nothing from an answer to an append of an earlier term.
    AnswerToAnEarlierTermCounts,
    /// A snapshot stream does not say which take it is of, in its chunks or in the answers
    /// to them: the server before D-226. A receiver that holds a part of one take goes on
    /// with the files of the next at the same index and term. Where the next has no file
    /// of the name that the receiver is at, the stream never ends; where one name stands
    /// for two contents, the receiver can install a store that lacks keys.
    // D-226: a stream is known by its take as well.
    StreamOfNoTake,
    /// A leader takes a rejection for the answer that confirms a read, and does not serve the
    /// reads that it has just confirmed: the core as built before D-231. They wait for the next
    /// success, for an entry to be applied, or for a later read under a lease. Where one server
    /// of three is down and the other is being fed a snapshot, that one rejects every heartbeat
    /// until the install has ended, and the reads wait for as long (#375).
    // D-231: a leader serves the reads that a rejection has confirmed.
    ConfirmedReadWaitsForSuccess,
    /// The joint entry of a change waits for the fence of a server that arrives and for no
    /// other: the core as built before D-231. The open fence of a voter that stays then needs a
    /// majority of the new voters as well. Where too few of those count, the group stops for
    /// good with every server up, though the voters before the change could have settled the
    /// loss (#377).
    // D-231: the joint entry waits for every open fence.
    JointEntryBesideAnOpenFence,
    /// A learner's round that is open goes on when an answer comes from another store than the
    /// one that the leader heard before: the core as built before D-231. A late answer of a
    /// store that is lost then ends the round, and the joint entry names a voter that holds
    /// nothing (#377).
    // D-231: a late answer of a lost store ends no round.
    LostStoreEndsTheOpenRound,
    /// A leader never gives up a change whose new server is silent: the core as built before
    /// D-245. The change stays in flight for as long as the leader leads, and every other
    /// change and every split of the range is refused meanwhile (#317).
    // D-245: a change whose new server is silent is given up.
    SilentServerHoldsTheChange,
    /// A leader takes its next snapshot while it still streams the last one, and cuts its log
    /// past the one that it streams: the core as built before D-250. Where a stream and its
    /// install last longer than the leader needs for `snapshot_threshold` entries, the
    /// follower's next entry is gone each time, and it is fed one snapshot after another
    /// (#382).
    // D-250: a leader does not outrun the snapshot that it streams.
    TakesWhileItStreams,
    /// A leader that hands over goes on taking writes and changes of voters: the core as built
    /// before D-250. A write that comes just before the vote request of the server that it
    /// asked makes its own log the better one, so it refuses its vote and often leads again
    /// itself (#299).
    // D-250: a leader takes no new write while it hands over.
    WritesDuringAHandOver,
    /// Any file of a snapshot begins a stream at its receiver, and between two files the
    /// receiver takes any file that it does not have: the server before D-254. A chunk that
    /// comes late, after the leader has started the stream over, can then begin it with a file
    /// from its middle. The leader starts again from the first file and comes to one that the
    /// receiver has. The receiver refuses that one as a repeat and names the file before it, and
    /// the leader sends the same chunk again. So the two go round for ever, and the follower is
    /// never fed.
    // D-254: a snapshot stream begins with its first file and goes on in one order.
    StreamBeginsAnywhere,
    /// The loop serves a read as soon as its core has confirmed it, whatever ticks are due: both
    /// servers as built before D-279. The reads that one event confirms are served one after
    /// another, and while a row of them goes on no range of the node gets a tick (#380). The loops
    /// are the servers' business ([`crate::ticker`]), and the core ignores this variant.
    // D-279: a tick that is due goes before the next read.
    ReadsBeforeADueTick,
    /// The loop steps a tick that ends a leader's office for want of answers, whatever answers to
    /// that office wait in the server's inbox: both servers as built before D-279. A loop that was
    /// late then ends the office of a leader whose followers have all answered (#379). The loops
    /// are the servers' business ([`crate::ticker`]), and the core ignores this variant.
    // D-279: the answers that wait count before an office ends.
    WaitingAnswersDoNotCount,
    /// A leader takes a change of voters before it has applied an entry of its own term. Its log can
    /// hold what it does not know of yet, as the freeze of its range for a merge (SHARD.md §6). The
    /// core was so before D-158.
    // D-158: a change waits for the first entry of the leader's own term. D-285: the variant.
    ChangeBeforeFirstApply,
    /// A start that sweeps the rest of an install drops an error of the sync that follows: the
    /// server before D-293. Where a process was killed after it had retired an adopted install and
    /// before its sync, a loss of power then brings that install back, and the start after it puts
    /// the old install over what the server has acknowledged since (#435). This one and the two
    /// below are the start's business (`snapshot.rs`), and the core ignores them.
    // D-293: a start does not ignore an error of the disk.
    StagingSyncErrorIgnored,
    /// A start takes any error of the listing of the staging directory for "nothing is staged": the
    /// server before D-293. It opens the store that an acknowledged install replaced, and a later
    /// start puts the install over what the server has acknowledged since (#435).
    // D-293: a start does not ignore an error of the disk.
    StagingListErrorIgnored,
    /// An adoption goes on where it cannot remove a file of the old store: the server before D-293.
    /// A segment of the old log that stays is replayed over the installed store.
    // D-293: a start does not ignore an error of the disk.
    OldLogRemovalErrorIgnored,
    /// An apply that fails ends its task, and nobody else hears of it: the server of one group
    /// before D-294. It goes on leading and answers no client any more (#432). That is the
    /// server's business (`node.rs`), and the core ignores this variant.
    // D-294: an error of the flusher or of an apply ends the server.
    ApplyFailsAlone,
    /// An error of the socket ends the server as if it had been told to: `run` returns `Ok(())`,
    /// and nothing says why (`node.rs`). The core ignores it.
    // D-294
    SocketEndsUnsaid,
    /// A read that comes while a round for other reads is under way takes that round for its own,
    /// where reads share rounds ([`RaftConfig::reads_share_rounds`]). The round's appends left
    /// before the read came. A majority can have answered them, elected another leader and
    /// committed a write since, so the read can miss that write.
    // D-297: a read waits for a round that begins after it came.
    ReadTakesTheRoundUnderWay,
    /// Where reads share rounds, a read that comes while none is under way counts from what the
    /// clock reads then, and no more. A heartbeat that a tick sent can have left at that same
    /// reading, and the machine can have stood still in between with its clock. Then an answer to
    /// that heartbeat confirms the read, though it was given before the read came and another leader
    /// has committed a write since.
    // D-297: a read is told apart from every append that left before it came.
    HeartbeatAtTheReadsReadingCounts,
    /// Where reads share rounds, an append carries what the clock reads when it leaves, and not what
    /// the core gave the latest read: the core puts nothing there, or a server puts its clock over
    /// it. The round that begins for a read leaves at the very reading at which the read came, so
    /// its answers do not confirm it. The read waits for the next heartbeat, and while the clock
    /// stands still none leaves. No answer is wrong.
    // D-297: every append says what the core gave the latest read.
    ReadMissesItsOwnRound,
    /// An install puts its store into the directory of the old one while the engine of that is at
    /// work there: the server of one group before D-303 (#463). A flush or a compaction that was
    /// under way goes on writing manifests, switching `CURRENT` and deleting segments of the log
    /// by their numbers. That is the server's business (`node.rs`), and the core ignores it.
    // D-303: the engine that an install replaces.
    ReplacedEngineWorksOn,
    /// A start takes its store for lost at every error of its open, also where the disk or the process
    /// only did not do one operation at that moment: the servers before D-304 (#467). The store is
    /// marked lost for good, and the server waits for a copy from the others. A first start that could
    /// not write its marker to the end leaves it so, and the next one takes that for a loss too. That
    /// is the business of the start (`node.rs`), which both servers make, and the core ignores it.
    // D-304: an error of the disk is no damage.
    FailedOpenIsLoss,
    /// With [`RaftConfig::copies_on_demand`], a leader cuts its log by a record and takes no copy
    /// when a follower needs one. It has nothing to send then, and the follower never comes back.
    /// Without that setting nothing differs.
    // D-301: a copy is taken when one has to be sent.
    CutsAndHasNothingToSend,
    /// With [`RaftConfig::names_stores`], a candidate counts a yes that was said to another store than its own:
    /// to the one that its node had before. That is the server's business ([`Message::heard_by`]), as the next
    /// two are, and the core ignores all three.
    // D-312: a vote, its answer and the word name the store that they are for.
    VoteForAnotherStoreCounts,
    /// With that setting, a candidate counts a yes that names no store.
    // D-312
    VoteForNoStoreCounts,
    /// With that setting, a store takes the word that a loss is settled where the word names another store:
    /// the one that a re-seed built before it on the same node. Its own loss is not settled then.
    // D-312
    WordForAnotherStoreTaken,
    /// With [`RaftConfig::rebuilt_stores_vote`], as the next four are: the leader keeps one fence for a follower, however
    /// many stores that one loses, as before D-315. A store between two losses may have voted, and the fence was there
    /// before that vote.
    // D-315: a store that was built after a loss votes again.
    OneFenceForAServer,
    /// The leader says the word once the fence is committed, whether or not the store holds it. The store then votes with
    /// a log that ends before the fence, for a candidate that lacks what was committed behind it.
    // D-315
    WordBeforeTheStoreHoldsItsFence,
    /// A store that votes again owes no promise at a start, as one that never votes. It gives its vote a moment after its
    /// last answer, while the leader still counts on it for a lease.
    // D-315
    ToldStorePromisesNothing,
    /// A follower counts though the leader does not know whether a loss stands open behind its store: a store without a
    /// fence is taken for one that needs none. The joint entry of a change then does not wait for the first answer of such a
    /// follower, and the loss that it tells of has to be settled with the new voters in force (D-231).
    // D-315
    UnknownStoreCounts,
    /// The leader does not ask whether the joint entry of a change can do without the servers that have no store, do not vote
    /// yet or are silent: it proposes the entry whoever has taken the one before it. The group can then need the vote of a
    /// server that has none, and stops with all the others up.
    // D-317: a change goes in once those that vote have taken an entry newer than it.
    AsksNobodyWhoStays,
    /// The leader cuts an append by the number of its entries alone, as before D-329. 64 large ones are more than a
    /// frame holds, and such an append is never sent: at each heartbeat the leader makes the same one again. The
    /// follower gets nothing more, and with both followers of three like that nothing commits any more.
    // D-329: an append is cut by its bytes too.
    AppendCutByCount,
}

impl Variant {
    /// Every buggy variant, in declaration order: the vocabulary a [`Variants`]
    /// set is drawn from. [`Variant::Correct`] is not a member — it is the
    /// absence of all of them — so this is what [`Variants`]'s `Debug` walks.
    // D-045: a variant is a set.
    pub const BUGS: &'static [Variant] = &[
        Variant::SendBeforePersist,
        Variant::ApplyBeforeCommit,
        Variant::NoPreVote,
        Variant::CountOlderTermForCommit,
        Variant::TruncateOnEveryAppend,
        Variant::ResetTimerOnAnyRpc,
        Variant::IndexFirstElectionRestriction,
        Variant::LeaseTrustsTheClock,
        Variant::SingleMajorityInJointConsensus,
        Variant::SnapshotWithoutCurrentLast,
        Variant::AdoptionAsBuilt,
        Variant::IgnoreIncarnation,
        Variant::SharedSnapshotDir,
        Variant::RefusalNotDurable,
        Variant::RefusedCountsForQuorum,
        Variant::RefusedNeverCounts,
        Variant::FollowerNeverCompacts,
        Variant::UnconfirmableReadKept,
        Variant::ReseededRootReplicaVotes,
        Variant::ReseededMetaReplicaVotes,
        Variant::ReseededCountsAtOnce,
        Variant::ReseededToldAtOnce,
        Variant::LeaseOutlivesHandOver,
        Variant::HandOverMarkKept,
        Variant::PromiseForgottenAtStart,
        Variant::PromiseForgottenAtAnswer,
        Variant::LeftOutNeverStands,
        Variant::LeftOutCountsItself,
        Variant::LeftOutForgetsItsTail,
        Variant::DeposedLeaderStandsAtOnce,
        Variant::SilentServerKeepsItsLeader,
        Variant::LateTicksAfterMessages,
        Variant::AnswerToAnEarlierTermCounts,
        Variant::StreamOfNoTake,
        Variant::ConfirmedReadWaitsForSuccess,
        Variant::JointEntryBesideAnOpenFence,
        Variant::LostStoreEndsTheOpenRound,
        Variant::SilentServerHoldsTheChange,
        Variant::TakesWhileItStreams,
        Variant::WritesDuringAHandOver,
        Variant::StreamBeginsAnywhere,
        Variant::ReadsBeforeADueTick,
        Variant::WaitingAnswersDoNotCount,
        Variant::ChangeBeforeFirstApply,
        Variant::StagingSyncErrorIgnored,
        Variant::StagingListErrorIgnored,
        Variant::OldLogRemovalErrorIgnored,
        Variant::ApplyFailsAlone,
        Variant::SocketEndsUnsaid,
        Variant::ReadTakesTheRoundUnderWay,
        Variant::HeartbeatAtTheReadsReadingCounts,
        Variant::ReadMissesItsOwnRound,
        Variant::ReplacedEngineWorksOn,
        Variant::FailedOpenIsLoss,
        Variant::CutsAndHasNothingToSend,
        Variant::VoteForAnotherStoreCounts,
        Variant::VoteForNoStoreCounts,
        Variant::WordForAnotherStoreTaken,
        Variant::OneFenceForAServer,
        Variant::WordBeforeTheStoreHoldsItsFence,
        Variant::ToldStorePromisesNothing,
        Variant::UnknownStoreCounts,
        Variant::AsksNobodyWhoStays,
        Variant::AppendCutByCount,
    ];

    /// This variant's bit in a [`Variants`] set. [`Variant::Correct`] owns no
    /// bit: the correct server is the empty set. The match is exhaustive on
    /// purpose, so a new variant does not compile until it has a bit.
    // D-045: a variant is a set.
    const fn bit(self) -> u64 {
        match self {
            Variant::Correct => 0,
            Variant::SendBeforePersist => 1 << 0,
            Variant::ApplyBeforeCommit => 1 << 1,
            Variant::NoPreVote => 1 << 2,
            Variant::CountOlderTermForCommit => 1 << 3,
            Variant::TruncateOnEveryAppend => 1 << 4,
            Variant::ResetTimerOnAnyRpc => 1 << 5,
            Variant::IndexFirstElectionRestriction => 1 << 6,
            Variant::LeaseTrustsTheClock => 1 << 7,
            Variant::SingleMajorityInJointConsensus => 1 << 8,
            Variant::SnapshotWithoutCurrentLast => 1 << 9,
            Variant::AdoptionAsBuilt => 1 << 10,
            Variant::IgnoreIncarnation => 1 << 11,
            Variant::SharedSnapshotDir => 1 << 12,
            Variant::RefusalNotDurable => 1 << 13,
            Variant::RefusedCountsForQuorum => 1 << 14,
            Variant::RefusedNeverCounts => 1 << 15,
            Variant::FollowerNeverCompacts => 1 << 16,
            Variant::UnconfirmableReadKept => 1 << 17,
            Variant::ReseededRootReplicaVotes => 1 << 18,
            Variant::ReseededMetaReplicaVotes => 1 << 19,
            Variant::ReseededCountsAtOnce => 1 << 20,
            Variant::ReseededToldAtOnce => 1 << 21,
            Variant::LeaseOutlivesHandOver => 1 << 22,
            Variant::HandOverMarkKept => 1 << 23,
            Variant::PromiseForgottenAtStart => 1 << 24,
            Variant::PromiseForgottenAtAnswer => 1 << 25,
            Variant::LeftOutNeverStands => 1 << 26,
            Variant::LeftOutCountsItself => 1 << 27,
            Variant::LeftOutForgetsItsTail => 1 << 28,
            Variant::DeposedLeaderStandsAtOnce => 1 << 29,
            Variant::SilentServerKeepsItsLeader => 1 << 30,
            Variant::LateTicksAfterMessages => 1 << 31,
            Variant::AnswerToAnEarlierTermCounts => 1 << 32,
            Variant::StreamOfNoTake => 1 << 33,
            Variant::ConfirmedReadWaitsForSuccess => 1 << 34,
            Variant::JointEntryBesideAnOpenFence => 1 << 35,
            Variant::LostStoreEndsTheOpenRound => 1 << 36,
            Variant::SilentServerHoldsTheChange => 1 << 37,
            Variant::TakesWhileItStreams => 1 << 38,
            Variant::WritesDuringAHandOver => 1 << 40,
            Variant::StreamBeginsAnywhere => 1 << 41,
            Variant::ReadsBeforeADueTick => 1 << 39,
            Variant::WaitingAnswersDoNotCount => 1 << 42,
            Variant::ChangeBeforeFirstApply => 1 << 43,
            Variant::StagingSyncErrorIgnored => 1 << 44,
            Variant::StagingListErrorIgnored => 1 << 45,
            Variant::OldLogRemovalErrorIgnored => 1 << 46,
            Variant::ApplyFailsAlone => 1 << 47,
            Variant::SocketEndsUnsaid => 1 << 48,
            Variant::ReadTakesTheRoundUnderWay => 1 << 49,
            Variant::HeartbeatAtTheReadsReadingCounts => 1 << 50,
            Variant::ReadMissesItsOwnRound => 1 << 51,
            Variant::ReplacedEngineWorksOn => 1 << 52,
            Variant::FailedOpenIsLoss => 1 << 53,
            Variant::CutsAndHasNothingToSend => 1 << 54,
            Variant::VoteForAnotherStoreCounts => 1 << 55,
            Variant::VoteForNoStoreCounts => 1 << 56,
            Variant::WordForAnotherStoreTaken => 1 << 57,
            Variant::OneFenceForAServer => 1 << 58,
            Variant::WordBeforeTheStoreHoldsItsFence => 1 << 59,
            Variant::ToldStorePromisesNothing => 1 << 60,
            Variant::UnknownStoreCounts => 1 << 61,
            Variant::AsksNobodyWhoStays => 1 << 62,
            Variant::AppendCutByCount => 1 << 63,
        }
    }
}

/// Which known bugs one server carries at once (D-045): a set of
/// [`Variant`]s, held as a bitmask so it is `Copy`, cheap and deterministic —
/// no hashing and no allocation on a path every step of the core walks.
///
/// The bits are of the running process alone. No message, no file and no trace event
/// carries them, so a wider mask changes none of those, and no variant's bit is a promise
/// to a later build.
///
/// The empty set is the correct server, so [`Variants::default`] is correct and
/// [`Variants::is_correct`] asks whether the set is empty. The set exists so the
/// sweep can run a server carrying two bugs at once, which a single-enum
/// `Variant` could not. It was built on the reading that the nightly's seed 5909
/// needed a stale `matched` for a re-seeded follower (D-042) and a
/// never-completing snapshot stream to the other follower (D-043)
/// together; measured on that trace since, the wedge was D-043's alone — the
/// leader in force had rebuilt its progress at `matched: 0`, and the second
/// follower was queued behind the scrambled stream — so no wedge that needs two
/// bugs has yet been seen, and the set is what lets the sweep ask for one.
///
/// A single variant stays ergonomic: `From<Variant>` converts, and every entry
/// point that takes a server's bugs takes `impl Into<Variants>`, so
/// `raft::run(seed, Variant::Correct)` reads as it always did.
///
/// ```
/// use ananke_raft::core::{Variant, Variants};
///
/// let both = Variants::of(&[Variant::IgnoreIncarnation, Variant::SharedSnapshotDir]);
/// assert!(both.contains(Variant::IgnoreIncarnation));
/// assert!(both.contains(Variant::SharedSnapshotDir));
/// assert!(!both.contains(Variant::NoPreVote));
/// assert!(!both.is_correct());
/// assert_eq!(format!("{both:?}"), "{IgnoreIncarnation, SharedSnapshotDir}");
///
/// let one: Variants = Variant::NoPreVote.into();
/// assert!(one.contains(Variant::NoPreVote));
/// assert_eq!(format!("{one:?}"), "{NoPreVote}");
///
/// assert!(Variants::default().is_correct());
/// assert_eq!(format!("{:?}", Variants::default()), "Correct");
/// ```
// D-045: a variant is a set.
#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Variants(u64);

impl Variants {
    /// The correct server: no bug at all.
    #[must_use]
    pub const fn correct() -> Self {
        Self(0)
    }

    /// The set of these variants. [`Variant::Correct`] contributes nothing, so
    /// `Variants::of(&[Variant::Correct])` is the correct server.
    #[must_use]
    pub const fn of(variants: &[Variant]) -> Self {
        let mut bits = 0;
        let mut i = 0;
        while i < variants.len() {
            bits |= variants[i].bit();
            i += 1;
        }
        Self(bits)
    }

    /// Whether this server carries `variant`. Asking for [`Variant::Correct`]
    /// asks whether the set is empty, which is the same question as
    /// [`Variants::is_correct`].
    #[must_use]
    pub const fn contains(self, variant: Variant) -> bool {
        match variant {
            Variant::Correct => self.is_correct(),
            other => self.0 & other.bit() != 0,
        }
    }

    /// Whether this is the correct server: the empty set.
    #[must_use]
    pub const fn is_correct(self) -> bool {
        self.0 == 0
    }

    /// This set with `variant` added.
    #[must_use]
    pub const fn with(self, variant: Variant) -> Self {
        Self(self.0 | variant.bit())
    }

    /// How many bugs this server carries.
    #[must_use]
    pub const fn len(self) -> u32 {
        self.0.count_ones()
    }

    /// Whether this server carries no bug: [`Variants::is_correct`] under the
    /// name clippy expects beside [`Variants::len`].
    #[must_use]
    pub const fn is_empty(self) -> bool {
        self.is_correct()
    }

    /// The variants in the set, in [`Variant::BUGS`] order.
    pub fn iter(self) -> impl Iterator<Item = Variant> {
        Variant::BUGS
            .iter()
            .copied()
            .filter(move |&variant| self.contains(variant))
    }
}

impl From<Variant> for Variants {
    fn from(variant: Variant) -> Self {
        Self(variant.bit())
    }
}

/// Readable, because the sweep's rate lines print it: `Correct` for the empty
/// set, `{IgnoreIncarnation, SharedSnapshotDir}` for a pair.
// D-045: a variant is a set.
impl fmt::Debug for Variants {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_correct() {
            return f.write_str("Correct");
        }
        f.write_str("{")?;
        for (i, variant) in self.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            write!(f, "{variant:?}")?;
        }
        f.write_str("}")
    }
}

/// How long a server that a change adds may be silent before its leader gives the change up,
/// in maximum election timeouts. After the same time without a leader a replica asks whether
/// its range has left it (SHARD.md §7, D-166).
// D-245: a change whose new server is silent is given up.
pub const SILENT_TIMEOUTS: u64 = 10;

/// How many times `snapshot_threshold` entries a leader's log may hold behind a snapshot that it
/// is streaming before it takes the next one, and cuts its log to it, all the same. With
/// [`RaftConfig::copies_on_demand`] this is the room for a follower that is fed entries too, and
/// [`RaftConfig::log_bytes`] has the same.
// D-250: a leader does not outrun the snapshot that it streams.
pub const STREAM_ROOM: u64 = 4;

/// What an entry of the log costs in memory besides its command: its place in the log and the
/// allocation under the command. An estimate, on the safe side.
// D-301: a bound on the bytes of the log.
pub const ENTRY_COST: u64 = 128;

/// The room in a frame for what stands around a command that travels alone, in bytes: 74 of the append, 8 more
/// where it names a store, and what the host puts in front.
// D-329
pub const FRAME_ROOM: usize = 1024;

/// The longest command that gets into a log by default, in bytes: an append that carries it alone fits into a
/// frame, [`ananke_env::MAX_FRAME_LEN`].
// D-329: what can never travel in an append is refused.
pub const MAX_COMMAND_LEN: usize = ananke_env::MAX_FRAME_LEN - FRAME_ROOM;

/// How many bytes of a joint entry each of its servers is counted for, when a change is asked for: its number in
/// two lists, and its address, which a node with ranges takes up to 512 bytes of. On the safe side.
// D-329
const SERVER_COST: usize = 1024;

/// The core's parameters.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RaftConfig {
    /// The election timeout in ticks, drawn per election from `[min, max)`.
    pub election_ticks: (u64, u64),
    /// A leader sends heartbeats every this many ticks.
    pub heartbeat_ticks: u64,
    /// Entries per AppendEntries.
    pub max_batch: usize,
    /// How many bytes the entries of one AppendEntries count for at most, by the measure of
    /// [`log_bytes`](Self::log_bytes). It ends before the entry that would take it over this bound, and has
    /// one entry at least, however large that is.
    // D-329: an append is cut by its bytes too.
    pub max_append_bytes: u64,
    /// The longest command that gets into the log, in bytes. A longer one could never be sent, not even in an
    /// append of its own, so whoever proposes it hears [`Output::TooLarge`]. An entry that is in a log already
    /// is not looked at. A node with ranges makes its frames this long and [`FRAME_ROOM`], and never longer than its
    /// socket sends.
    // D-329: what can never travel in an append is refused.
    pub max_command: usize,
    /// AppendEntries with entries in flight per follower.
    pub max_inflight: usize,
    /// How long one tick is, in nanoseconds: what the lease's arithmetic on the
    /// election timeout is measured in. The server ticks the core at this rate.
    pub tick_nanos: u64,
    /// The bound on the rate at which two clocks may drift apart, in parts per
    /// million: what the lease assumes and what the guard watches for (RAFT.md §1).
    pub drift_bound_ppm: u64,
    /// How long the guard observes a follower's offset before comparing it, in
    /// nanoseconds: the window over which the fastest response is taken.
    pub guard_window_nanos: u64,
    /// Taken off every lease, in nanoseconds, beyond the drift bound. It has to be at
    /// least a tick: a follower's loop can owe one tick when it takes the message that
    /// makes its promise, and that tick is counted against the promise
    /// ([`crate::ticker`]).
    // D-215: what the margin is spent on.
    pub lease_margin_nanos: u64,
    /// A leader takes a snapshot when its log holds more than this many entries
    /// past the last snapshot it took (RAFT.md §1). While it streams that snapshot to a
    /// server, it waits for [`STREAM_ROOM`] times as many. With
    /// [`copies_on_demand`](Self::copies_on_demand) it cuts its log there and takes nothing.
    pub snapshot_threshold: u64,
    /// Whether a leader copies what its range holds only when a follower needs the copy (RAFT.md
    /// §1). Off, it takes a snapshot each time that its log has grown by `snapshot_threshold`
    /// entries, whether anybody needs it or not. On, every server cuts its log by a record
    /// ([`SnapshotAction::Record`]) once it holds more than `snapshot_threshold` entries or
    /// [`log_bytes`](Self::log_bytes), a leader as far as its followers have come, and a follower
    /// down to half of these bounds.
    // D-301: a copy is taken when one has to be sent.
    pub copies_on_demand: bool,
    /// How many bytes the log may hold in memory before it is cut, beside the entries of
    /// `snapshot_threshold`. An entry counts its command and [`ENTRY_COST`]. No write is refused
    /// for it. It is looked at only with [`copies_on_demand`](Self::copies_on_demand): a leader that
    /// copies its range at each threshold would copy it more often for it.
    // D-301: a bound on the bytes of the log.
    pub log_bytes: u64,
    /// How many bytes of a checkpoint's file one InstallSnapshot chunk carries;
    /// must stay under `ananke_env::MAX_FRAME_LEN` with the frame's own fields.
    pub snapshot_chunk: usize,
    /// Which core to run: the set of bugs this server carries, empty for the
    /// correct one (D-045).
    // D-045: a variant is a set.
    pub variants: Variants,
    /// The range this core replicates (SHARD.md §2, §8): what every trace event
    /// about this replica carries. `ananke-raft` names a group, never a span; the
    /// id is the layer above's. Today a node runs one, [`SINGLE_GROUP`].
    ///
    /// [`SINGLE_GROUP`]: crate::node::SINGLE_GROUP
    // PROPOSED(D-069): `range` on every `Raft*` event about a replica.
    pub range: u64,
    /// Whether a leader appends the joint entry in the step that accepts a change, before
    /// the servers it adds have caught up: the mistake of a leader without RAFT.md §1's
    /// learners-first rule (D-029). Such a change has neither a learner's round nor the
    /// no-op that D-196 gives the first round as its target. The leader feeds the servers it
    /// adds from the joint entry on, as it feeds any voter. No correct server sets this. The
    /// range layer's `JointBeforeCaughtUp` does (SHARD.md §10), and it is not one of
    /// [`Variants`], whose bits are Phase 2's (SHARD.md, Q37).
    // D-169
    pub joint_before_caught_up: bool,
    /// Whether the first round of a server that a change adds runs to the entry before the
    /// change's no-op. That was the leader's last index as it took the request, the target
    /// before D-196. An answer that a store sent before the change can then end the round, and
    /// the joint entry can name a server whose store is gone since. No correct server sets
    /// this. It is for check 13 of SHARD.md §8, which has to name such an entry.
    // D-216
    pub round_before_the_noop: bool,
    /// Whether the host says where each server is that a change adds, or that nobody has a
    /// record of it ([`Raft::tell_address`]). The joint entry waits for the word as it waits
    /// for the server to catch up. Off where the servers know each other from the start.
    // D-223: a configuration carries its voters' addresses.
    pub host_tells_addresses: bool,
    /// Whether reads share the rounds that confirm them (RAFT.md §1). One round for reads is
    /// under way at a time then. The reads that come meanwhile wait, and one round for all of them
    /// begins when a majority has answered the one before. Off, each read that no lease answers
    /// begins a round of its own. Both servers set it where no lease answers reads, since every
    /// read needs a round there. A host that sets it lets no lease answer a read: a lease counts
    /// from what an append carries, and that can be ahead of the clock here.
    // D-297
    pub reads_share_rounds: bool,
    /// Whether three messages name the store that they are for ([`Incarnation`]): a request for a vote and its
    /// answer the one that asks, and an append with the word that a loss is settled the one whose loss it is.
    /// The server drops then what is for another store ([`Message::heard_by`]). One node can have two stores
    /// after each other, and a late packet of the first can come to the second. Each of the three is 8 bytes
    /// longer. Off, every frame is what it was, and nothing is dropped. A program that runs real nodes sets it.
    // D-312: a vote, its answer and the word name the store that they are for.
    pub names_stores: bool,
    /// Whether a store that a re-seed built votes again (RAFT.md §1): once it holds its own committed fence and its
    /// leader has told it so. It takes [`RaftConfig::names_stores`] as well, and does nothing without it, since a yes or
    /// a word that names no store can be of the store before. Off, such a store votes for nobody as long as it lives. A
    /// host sets it that keeps the word as [`Persist::votes_again`] has it and gives it back at a start
    /// ([`Raft::vote_again`]).
    // D-315: a store that was built after a loss votes again.
    pub rebuilt_stores_vote: bool,
}

impl Default for RaftConfig {
    fn default() -> Self {
        Self {
            election_ticks: (10, 20),
            heartbeat_ticks: 2,
            max_batch: 64,
            max_append_bytes: 1 << 20,
            max_command: MAX_COMMAND_LEN,
            max_inflight: 8,
            tick_nanos: 10_000_000,
            drift_bound_ppm: 1_000,
            guard_window_nanos: 400_000_000,
            lease_margin_nanos: 10_000_000,
            snapshot_threshold: 4096,
            copies_on_demand: false,
            log_bytes: u64::MAX,
            snapshot_chunk: 256 * 1024,
            variants: Variants::correct(),
            range: crate::node::SINGLE_GROUP,
            joint_before_caught_up: false,
            round_before_the_noop: false,
            host_tells_addresses: false,
            reads_share_rounds: false,
            names_stores: false,
            rebuilt_stores_vote: false,
        }
    }
}

impl RaftConfig {
    /// Whether the rule of D-315 is in force here. One switch without the other changes nothing of it.
    #[must_use]
    pub const fn votes_again(&self) -> bool {
        self.names_stores && self.rebuilt_stores_vote
    }

    /// How long a follower's promise holds from the moment the acknowledged request
    /// was sent, by the leader's clock (RAFT.md §1): the minimum election timeout
    /// less one tick, scaled down by the drift bound, less the margin. The tick is the one
    /// that can fall due right after the follower has taken the request. The margin is the
    /// one that can have been due before, and [`crate::ticker`] has the sum.
    #[must_use]
    pub fn lease_span_nanos(&self) -> u64 {
        let ticks = self.election_ticks.0.saturating_sub(1);
        let span = ticks * self.tick_nanos;
        let scaled = span - span * self.drift_bound_ppm / 1_000_000;
        scaled.saturating_sub(self.lease_margin_nanos)
    }
}

/// What a server can be.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    /// Following a leader, or waiting for one.
    Follower,
    /// Asking whether an election would succeed.
    PreCandidate,
    /// In an election.
    Candidate,
    /// The leader of its term.
    Leader,
}

impl Role {
    fn name(self) -> &'static str {
        match self {
            Role::Follower => "follower",
            Role::PreCandidate => "pre-candidate",
            Role::Candidate => "candidate",
            Role::Leader => "leader",
        }
    }
}

/// What the core asks the server to do.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Input {
    /// A message arrived.
    Message {
        /// Who sent it.
        from: ServerId,
        /// The message.
        message: Message,
        /// The server's clock, in nanoseconds, when it arrived.
        now: u64,
    },
    /// One tick of the server's timer passed.
    Tick,
    /// A client proposes a command. A leader that hands over refuses it, as a server that does
    /// not lead does, and names the server that it hands over to (D-250).
    Propose(Bytes),
    /// An operator asks the leader to hand leadership to a follower (thesis
    /// §3.10): the leader sends it TimeoutNow once its log is caught up. From then on it has
    /// no lease for the rest of its term, unless it is the only voter (D-215). It takes no new
    /// write from the request on, for one minimum election timeout or until it is replaced
    /// (D-250).
    Transfer(ServerId),
    /// A client asks for a linearizable read (RAFT.md §1), answered with
    /// [`Output::ReadReady`] once the state to read is applied.
    Read {
        /// The server's id for the request.
        id: u64,
        /// The server's clock, in nanoseconds, when it arrived.
        now: u64,
        /// Whether the lease may answer it. A client's read lets it. A question whose
        /// answer lets a server delete what it holds does not: it is answered only once
        /// a majority acknowledged a heartbeat round sent at or after `now`, by this
        /// server's clock.
        // D-211: only a majority may tell a node that it is out.
        by_lease: bool,
    },
    /// An operator asks for a membership change (RAFT.md §1, thesis §4.3): make
    /// these servers the voters. The leader catches servers being added up as
    /// learners, proposes the joint entry once they are, and `C_new` once that
    /// commits; a request while a different change is in flight is refused with
    /// [`Output::Rejected`], like a proposal to a non-leader.
    Change(Vec<ServerId>),
    /// The server applied every entry through `index`.
    Applied(Index),
    /// The range layer asks a follower with no leader to start its pre-vote now
    /// rather than at its timer, and to repeat it every heartbeat interval until it
    /// hears from a leader or its own timer fires (SHARD.md §5, Q21): the right
    /// half's replica on the node whose parent led at the split's apply. A pre-vote
    /// changes no term, so a repeat disturbs nothing; a server that may not stand
    /// (RAFT.md §1), a server that knows a leader and one that can have promised a
    /// leader something before it started (D-215) do nothing with it.
    // D-100, D-213
    Campaign,
    /// The snapshot task completed a [`SnapshotAction::Take`]: a checkpoint at
    /// `index`, whose entry has `term`, is on disk and recorded (RAFT.md §1).
    SnapshotTaken {
        /// The checkpoint's applied index.
        index: Index,
        /// That entry's term.
        term: Term,
    },
    /// The `apply` task completed a [`SnapshotAction::Record`]: the record at `index`, whose entry
    /// has `term`, is on disk, and no copy is under it. Only with
    /// [`RaftConfig::copies_on_demand`] does it differ from [`Input::SnapshotTaken`].
    // D-301: a copy is taken when one has to be sent.
    SnapshotRecorded {
        /// The applied index that the record names.
        index: Index,
        /// That entry's term.
        term: Term,
    },
    /// The snapshot task streamed the snapshot to `to`, which installed it: the
    /// follower now holds everything through `index`.
    SnapshotInstalled {
        /// The follower.
        to: ServerId,
        /// The snapshot's last index.
        index: Index,
        /// The store incarnation the follower's `Installed` answer carried: a
        /// fresh one when the install re-seeded a refused server (RAFT.md §3).
        // D-042: store incarnations.
        incarnation: u64,
    },
    /// The snapshot task gave up streaming to `to`: a timeout, a lost leadership,
    /// or a checkpoint the receiver's checks refused. With `retake` the checkpoint
    /// itself is unusable and the next need takes a fresh one.
    SnapshotFailed {
        /// The follower.
        to: ServerId,
        /// Whether the checkpoint is unusable.
        retake: bool,
    },
    /// The snapshot task's stream to `to` had a chunk acknowledged that took it
    /// past the furthest point it had reached: the re-seed progress check quorum
    /// asks of a refused follower (D-049). The install's own answer arrives as
    /// [`Input::SnapshotInstalled`] and counts the same way.
    // D-049: a refused follower counts for check quorum only while its re-seed
    // stream progresses.
    SnapshotAcked {
        /// The follower.
        to: ServerId,
    },
    /// The entry `index` of `term` is committed: the word of a node that applied it, or that was
    /// given a state from after it. It came beside the log's own messages. A log that holds this
    /// very entry holds everything before it as well (Log Matching, §5.3), so the commit index
    /// goes up to it. A log that ends before it, or holds an entry of another term there, takes
    /// nothing from the word, and no commit index goes back. A leader takes nothing from it
    /// either: its commit index goes to an entry of its own term, by its own count (§5.4.2).
    // D-262
    Committed {
        /// The entry's index.
        index: Index,
        /// The entry's term.
        term: Term,
    },
    /// This replica cannot apply the entry `index`. It stands still before it and waits for a
    /// snapshot from that entry or later (SHARD.md §6). From here on it answers as a server that
    /// holds nothing of the log: it turns every append down and asks for index 1, so the leader
    /// feeds it a snapshot. It grants no vote and does not stand for election. A leader hands over
    /// as for an operator's request, and steps down one shortest election timeout later in any case.
    ///
    /// Its log, its term and its vote stay, so what it acknowledged stays acknowledged. Nothing of
    /// this is durable. It ends with this core: the snapshot's install makes a new one. After a
    /// restart the replica is a server like any other until it comes to the entry again.
    // D-276
    Stalled {
        /// The entry.
        index: Index,
    },
}

/// A change to persistent state: what must be durable before anything after it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Persist {
    /// The current term.
    pub term: Term,
    /// The vote in it.
    pub vote: Option<ServerId>,
    /// Entries removed, from this index on, before `append`.
    pub truncate_from: Option<Index>,
    /// Entries written.
    pub append: Vec<Entry>,
    /// The configuration in force after the step, when the step changed it: the
    /// latest configuration entry's index and content, kept under the `<prefix> / 2 /
    /// config` key in the same synced batch (RAFT.md §3); index 0 and the initial
    /// configuration after a truncation removed every configuration entry.
    pub config: Option<(Index, Configuration)>,
    /// Entries at or below this index deleted: the log compacted to a snapshot
    /// (RAFT.md §1). Never overlaps `append`.
    pub compact_to: Option<Index>,
    /// The step took the leader's word that this store's loss is settled
    /// ([`Raft::settled`]): kept with the quarantine mark, in the same synced batch as
    /// `term`. The word without its term would let a restarted replica answer an older
    /// leader without the mark, and that leader has no fence for it.
    // D-212: a re-seeded follower counts behind a fence.
    pub settled: bool,
    /// The word says too that this store holds its fence, so it votes from now on ([`Raft::votes_again`]). Only beside
    /// `settled`, and kept so that a start can tell it from a word which said less. It is the index at which the log
    /// ended when the word came ([`Raft::told_at`]), and a host keeps it with the word.
    // D-315: a store that was built after a loss votes again.
    // D-316: the word keeps an index.
    pub votes_again: Option<Index>,
}

/// What the core wants done, in order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Output {
    /// Make this durable before anything after it.
    Persist(Persist),
    /// Send a message.
    Send {
        /// To whom.
        to: ServerId,
        /// What.
        message: Message,
    },
    /// Entries through `through` are committed and may be applied, in order,
    /// once; report each with [`Input::Applied`].
    Apply {
        /// The commit index.
        through: Index,
    },
    /// A proposal or a read was refused because this server is not the leader, or a proposal or
    /// a change because it hands over.
    Rejected {
        /// The leader, if known, or the server that this leader hands over to.
        leader: Option<ServerId>,
    },
    /// A command was proposed that is longer than [`RaftConfig::max_command`], or a change was asked for whose
    /// configuration can be. It is not in the log and never will be, here or at another server, so the client is
    /// told that for good.
    // D-329: what can never travel in an append is refused.
    TooLarge,
    /// The read `id` may be served from the state machine: every entry through
    /// `index` is applied, and this server was leader when the read arrived by a
    /// lease or a heartbeat round since.
    ReadReady {
        /// The read.
        id: u64,
        /// The read index.
        index: Index,
        /// Whether the lease confirmed it, rather than a heartbeat round: what
        /// the server's [`TraceEvent::RaftRead`] records.
        // PROPOSED(D-069): `RaftRead` moved to the server, which needs to know
        // which of the two confirmed the read.
        lease: bool,
    },
    /// The read `id` will not be served: this server stopped leading first.
    ReadDropped {
        /// The read.
        id: u64,
    },
    /// A state transition that matters, for the trace.
    Trace(TraceEvent),
    /// Snapshot work for the `snapshot` task (RAFT.md §3): the core only says what
    /// it needs; taking checkpoints and streaming them is the server's.
    Snapshot(SnapshotAction),
}

/// What the core asks the `snapshot` task to do (RAFT.md §3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SnapshotAction {
    /// Take a checkpoint of the state machine at the applied index, with the
    /// metadata written before the checkpoint's `CURRENT`, and answer with
    /// [`Input::SnapshotTaken`].
    Take,
    /// Write a snapshot record at the applied index with *no checkpoint under
    /// it*, and answer with [`Input::SnapshotRecorded`]: a follower's compaction
    /// point (D-065), and with [`RaftConfig::copies_on_demand`] a leader's (D-301). The record is written in the `apply` task between applies,
    /// as a take's is, so its last term and configuration are exact (D-036).
    /// A record with no local checkpoint is a shape the store already holds —
    /// an install's repair writes one, and a crash between a take's record and
    /// its checkpoint leaves one — and a leader that finds no complete version
    /// to stream already asks for a take, so this needs no new state and no new
    /// message.
    // PROPOSED(D-078): a follower compacts its log to its own applied index.
    Record,
    /// Stream the snapshot at (`index`, `term`) to `to`, and answer with
    /// [`Input::SnapshotInstalled`] or [`Input::SnapshotFailed`].
    Install {
        /// The follower to feed.
        to: ServerId,
        /// The snapshot's last index.
        index: Index,
        /// That entry's term.
        term: Term,
    },
    /// End the stream to `to`, if one runs, and answer nothing. The leader has given up the
    /// change that brought `to` in, and an install would leave it a replica that nobody
    /// admits.
    // D-245: a change whose new server is silent is given up.
    Stop {
        /// The follower that is fed no more.
        to: ServerId,
    },
}

/// The drift guard's view of one follower (RAFT.md §1): the follower's clock
/// against the leader's, observed through the fastest response of each window,
/// compared with the first window's.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Guard {
    /// When the current window opened, by the leader's clock; 0 for none.
    window_start: u64,
    /// The smallest offset seen in the window: follower clock less leader send time.
    window_min: Option<i128>,
    /// The first window's (midpoint, offset), the base every later window is
    /// compared with.
    base: Option<(u64, i128)>,
    /// Whether the last comparison found the offset steady.
    trusted: bool,
}

/// A read waiting for its confirmation and its state (RAFT.md §1).
#[derive(Clone, Debug, PartialEq, Eq)]
struct PendingRead {
    id: u64,
    /// The read index.
    index: Index,
    /// When it arrived, by the leader's clock: only acknowledgements of requests
    /// sent at or after this confirm it. Where reads share rounds it is the read's [`Raft::floor`],
    /// which no append carries that left before the read came.
    at: u64,
    /// Whether a heartbeat to every peer has left since it came. Such a read that no majority has
    /// acknowledged is a round under way ([`Raft::share_a_round`]).
    asked: bool,
    /// Followers whose acknowledgement confirmed it.
    acks: Vec<ServerId>,
    /// Confirmed by a lease or by a majority of acknowledgements.
    confirmed: bool,
    /// Whether the lease confirmed it.
    lease: bool,
}

/// An AppendEntries response with the leader's clock at its arrival.
struct Ack {
    success: bool,
    prev_index: Index,
    match_index: Index,
    hint: Index,
    echo: u64,
    local: u64,
    /// The responder's store incarnation (D-042).
    incarnation: u64,
    /// The refused mark the answer carried (D-049, PROPOSED D-087): the answerer
    /// holds nothing of this log and can commit nothing until its re-seed does.
    refused: bool,
    /// The re-seeded mark the answer carried (D-212): the answerer runs on a store that a
    /// re-seed built, and no leader has told that store that its loss is settled.
    reseeded: bool,
    now: u64,
}

impl Guard {
    /// Takes one observation: the follower's clock `local` against the leader's
    /// send time `echo`, at leader time `now`. Every `guard_window_nanos` the
    /// window's fastest response is compared with the first window's; movement
    /// beyond the drift bound over the time between them revokes the follower's
    /// trust, jitter included, and the comparison starts over from here. Returns
    /// the movement that revoked, if this observation closed a window that did.
    fn observe(&mut self, config: &RaftConfig, now: u64, echo: u64, local: u64) -> Option<u64> {
        let offset = i128::from(local) - i128::from(echo);
        if self.window_start == 0 {
            self.window_start = now;
        }
        self.window_min = Some(self.window_min.map_or(offset, |m| m.min(offset)));
        if now.saturating_sub(self.window_start) < config.guard_window_nanos {
            return None;
        }
        let mid = self.window_start + (now - self.window_start) / 2;
        let envelope = self.window_min.take().unwrap_or(offset);
        self.window_start = now;
        let mut revoked = None;
        match self.base {
            None => {
                self.base = Some((mid, envelope));
            }
            Some((base_at, base_offset)) => {
                let moved = (envelope - base_offset).unsigned_abs();
                let elapsed = u128::from(mid.saturating_sub(base_at));
                let allowed = elapsed * u128::from(config.drift_bound_ppm) / 1_000_000;
                if moved > allowed {
                    self.trusted = false;
                    self.base = Some((mid, envelope));
                    revoked = Some(u64::try_from(moved).unwrap_or(u64::MAX));
                } else {
                    self.trusted = true;
                }
            }
        }
        revoked
    }
}

/// A membership change under way on the leader, before its joint entry exists
/// (RAFT.md §1): the servers being added catch up as non-voting learners first
/// (thesis §4.2.1), and every fence that is open has to commit (D-231). The state is
/// leader-local and volatile: a leadership change or a step-down abandons the change, the operator sees no joint entry in the trace
/// and asks again. The leader itself gives the change up when a server that it adds is silent
/// for too long ([`SILENT_TIMEOUTS`]). D-032: the catch-up phase is not replicated. All it leaves on the
/// log is no-ops: the one the leader appends when it accepts the change, the learners'
/// first round's target (D-196), one for each catch-up that starts over (D-212), and one for
/// each voter's answer from another store than before (D-317);
/// the learners, their rounds and the target voters stay here.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Change {
    /// The voters the operator asked for.
    new_voters: Vec<ServerId>,
    /// The learners catching up, each with its round under way.
    learners: BTreeMap<ServerId, Learner>,
    /// The voters in force that it keeps, but for the leader: the tick at which each last gave an answer without the re-seeded
    /// mark, and the acceptance for one that has given none since.
    // D-317: each wait for a voter has an end.
    kept: BTreeMap<ServerId, u64>,
    /// The addresses for the joint entry: those of the configuration in force, and those
    /// that the host has said since ([`Raft::tell_address`]).
    // D-223: a configuration carries its voters' addresses.
    addresses: BTreeMap<ServerId, Bytes>,
    /// The last merge that the leader's replica has applied, by the generation that it gave the
    /// range, or 0 where it has applied none ([`Raft::joins_past`]). The joint entry waits until
    /// every learner has applied it.
    // D-276: a server that joins a range has applied its last merge.
    merge: u64,
    /// The index of the no-op that the leader appended as it accepted the change, or its last one where it appended none.
    /// With the term it names the change ([`Raft::change_id`]). Who has taken it answered after the request
    /// ([`Raft::is_taken_by_both`]).
    // D-276, D-317
    noop: Index,
    /// For each voter in force that has answered from another store than before since then, the entry that it has to have
    /// taken instead of the no-op: one that the leader appended after that answer ([`Raft::ask_for_a_newer_entry`]).
    // D-317: a late answer of a lost store brings no joint entry in.
    newer: BTreeMap<ServerId, Index>,
}

impl Change {
    /// The last word that the change waited for has come. Each learner that had caught up runs one
    /// round more, from `ticks` to `last`, the leader's last index: it can have fallen behind in the
    /// wait, which may have taken an hour, and must not come into force then (thesis §4.2.1).
    // D-223, D-276
    fn runs_one_round_more(&mut self, ticks: u64, last: Index) {
        for learner in self.learners.values_mut().filter(|l| l.caught_up) {
            learner.caught_up = false;
            learner.round_start = ticks;
            learner.target = Some(last);
        }
    }
}

/// One learner's catch-up (thesis §4.2.1), measured in the leader's ticks: a round
/// runs from its start to an answer acknowledging its target, and a round shorter
/// than the minimum election timeout ends the catch-up. The first round's target is
/// the no-op the leader appended when it accepted the change, and a later round's
/// the leader's last index when that round started (D-196). An answer with the re-seeded
/// mark takes back what the catch-up came to, and so does one from another store than the
/// leader heard before (D-231). The first success without the mark, once the fence is
/// committed, starts the catch-up over, behind a new no-op (D-212). So the joint entry waits
/// until a loss that the leader has heard of is settled, and the learner has been told so.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Learner {
    /// The tick the round under way started at.
    round_start: u64,
    /// Where the round under way started from: 0 for the first round, and for a
    /// later one the match index of the answer that ended the round before it
    /// (D-196). 0 again where the catch-up starts over (D-212). The round's
    /// `from_index` in the trace (SHARD.md §8).
    // PROPOSED(D-069): `RaftLearnerRound`.
    from_index: Index,
    /// The index an answer must acknowledge to end the round: the change's no-op
    /// for the first round, the leader's last index when it started for a later one
    /// (D-196). None while no round is under way: the learner answered with the re-seeded
    /// mark, or from another store than the leader heard before, and no success without the
    /// mark has come since with the fence committed (D-212, D-231).
    target: Option<Index>,
    /// The number of every store that the leader has heard the learner on since the change
    /// began (D-042). They stay while the learner says that it has no store, so a lost one that
    /// the leader has heard is known again however many such answers come between.
    // D-231: a late answer of a lost store ends no round.
    stores: BTreeSet<u64>,
    /// Whether a round finished within the minimum election timeout.
    caught_up: bool,
    /// Whether the host has said where the server is, or that nobody has a record of it. True
    /// from the start for a host that says nothing ([`RaftConfig::host_tells_addresses`]).
    // D-223: a configuration carries its voters' addresses.
    located: bool,
    /// The last merge of the range that the host has said the learner has applied, as
    /// [`Change::merge`] counts them, or 0. A store that the learner lost since takes it back.
    // D-276: a server that joins a range has applied its last merge.
    merged: u64,
    /// The tick at which the leader last heard of the learner, or accepted the change: an
    /// answer to an append, whatever it says, or word that the snapshot streamed to it has got
    /// further than before. The leader gives the change up [`SILENT_TIMEOUTS`] after it.
    // D-245: a change whose new server is silent is given up.
    heard: u64,
}

/// A membership change a leader has accepted and not proposed yet, as
/// [`Raft::change_in_flight`] shows it.
// D-166
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChangeInFlight<'a> {
    /// The voters the operator asked for, in order.
    pub new_voters: &'a [ServerId],
    /// Those of them the configuration in force does not name, which catch up as
    /// learners first, in order.
    pub learners: Vec<ServerId>,
}

/// A hand-over that a leader has begun and that nobody has ended yet.
// D-250: a leader takes no new write while it hands over.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct HandOver {
    /// The server that is to lead next.
    to: ServerId,
    /// The tick at which the leader stops, if it still leads then.
    until: u64,
}

/// What an entry costs in memory, by the measure of [`RaftConfig::log_bytes`].
// D-301: a bound on the bytes of the log.
fn weight(entry: &Entry) -> u64 {
    let command = match &entry.payload {
        Payload::Command(command) => command.len() as u64,
        Payload::Noop | Payload::Config(_) => 0,
    };
    ENTRY_COST + command
}

/// What a leader knows about a follower.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Progress {
    /// The next entry to send.
    next: Index,
    /// The highest entry known replicated; never moves backwards.
    matched: Index,
    /// The last index of each AppendEntries with entries not yet answered.
    inflight: VecDeque<Index>,
    /// Set by a rejection: one message in flight, a probe, until a success. The
    /// value is the probe's `prev_index`. A rejection of anything else is stale and
    /// ignored; without this, every rejection of a pipeline's other messages would
    /// restart the pipeline, and the leader would flood the follower (D-026).
    probe: Option<Index>,
    /// The latest `sent` the follower acknowledged: its promise not to vote runs
    /// from there (RAFT.md §1).
    promise: Option<u64>,
    /// Whether the follower answered since the last quorum check with something of
    /// this log behind it: any AppendEntries response but a refused server's
    /// rejection.
    active: bool,
    /// Whether the follower answered since the last quorum check as a refused
    /// server does, with a rejection carrying the refused mark (RAFT.md §3,
    /// [`Raft::refused`]). That answer counts for check quorum only beside
    /// `stream_acked`. The mark replaced "stamped store incarnation 0" in
    /// PROPOSED D-087, which is the same set of answers on the one-group server and
    /// a set the node had none of.
    // D-049: a refused follower counts for check quorum only while its re-seed
    // stream progresses.
    // PROPOSED(D-087): D-049's rule keyed on a refused mark the answer carries.
    refused_answered: bool,
    /// Whether the snapshot stream to the follower had a chunk acknowledged since
    /// the last quorum check ([`Input::SnapshotAcked`], or the install's answer).
    // D-049: a refused follower counts for check quorum only while its re-seed
    // stream progresses.
    stream_acked: bool,
    /// The drift guard.
    guard: Guard,
    /// The snapshot task is streaming a snapshot to this follower: no entries go
    /// until it answers.
    installing: bool,
    /// The last index of the snapshot that the stream is of, while `installing`.
    // D-250: a leader does not outrun the snapshot that it streams.
    streamed: Index,
    /// The snapshot task gave up its last stream to this follower, and nothing has come from
    /// the follower since. The next stream may well be to a server that is gone, so the log
    /// does not wait for it ([`Raft::waits_for_a_stream`]).
    // D-250: a leader does not outrun the snapshot that it streams.
    given_up: bool,
    /// The follower is designated snapshot-fed (RAFT.md §1, "a learner being
    /// replaced by the snapshot"): it no longer blocks compaction. Set for a
    /// follower far behind and unresponsive, or one that rejected an append at
    /// index 1, which no follower with a log does (a re-seeding server's ask).
    needs_snapshot: bool,
    /// Ticks since the follower last answered anything.
    quiet_ticks: u64,
    /// How many ticks after its install a refusal of the follower still counts for nothing: one
    /// interval between heartbeats. The heartbeats that came while it installed are answered when
    /// that is over, and by then the entries behind the copy are under way to it. Their answers say
    /// nothing of those entries. Where the log has been cut behind the copy meanwhile, one of them
    /// would cost another copy. Looked at only with [`RaftConfig::copies_on_demand`].
    // D-301: a copy is taken when one has to be sent.
    settles: u64,
    /// The store incarnation the follower last answered with, once it has
    /// answered (RAFT.md §3): an answer carrying a different one means the
    /// follower runs on a rebuilt store whose log may have lost entries it once
    /// acknowledged, and everything above starts over.
    // D-042: store incarnations.
    incarnation: Option<u64>,
    /// Whether `matched` has risen since the leader recorded the incarnation in
    /// force for this follower: cleared when the leader takes office, when the
    /// follower is first tracked, and at every change of its incarnation, so the
    /// next rise is the first one under that incarnation (SHARD.md §8).
    // PROPOSED(D-069): `RaftMatchStarted`, the first rise of `matched` under an
    // incarnation.
    match_started: bool,
    /// Whether the follower's latest AppendEntries answer echoed 0: a quarantined
    /// server's or a refused one's, neither of which ever confirms a read on the
    /// store it answers from (RAFT.md §1, §3). Set on such an answer, cleared on an
    /// answer with any other echo, and forgotten with the rest of what the leader
    /// knew of the store at a new incarnation (D-042), so a store with a new number can
    /// confirm again. It is about answers and nothing else: a crashed,
    /// partitioned or silent follower keeps what it last said, and one that has said
    /// nothing yet counts as able, since that transient is the one D-076's bound was
    /// measured over.
    // D-129: a leader refuses a read it can never confirm.
    echoed_zero: bool,
    /// The index of the no-op that this leader appended when the follower first answered
    /// it with the re-seeded mark. The follower is in no majority, for commits or for check
    /// quorum, until the commit index has reached it ([`Raft::counts`]). From then on the
    /// leader's appends tell the follower that its loss is settled. None for a follower that
    /// has answered this leader with no mark. A store that is lost again under the same
    /// leader needs no second fence: only the first store of a follower can have voted, and
    /// the fence was appended after its loss (RAFT.md §1).
    // D-212: a re-seeded follower counts behind a fence.
    ///
    /// Where a store votes again (D-315), the store between two losses may have voted too, so each store of the
    /// follower has its own fence, by its number (D-042). Otherwise all of them have one, under 0.
    fences: BTreeMap<u64, Index>,
    /// Whether the follower's last answer to an append of this term had no re-seeded mark. False until the store that
    /// it answers from now has answered one.
    // D-315
    unmarked: bool,
}

/// The key of a follower's fence: the number of the store that it answers from, or 0 where one stands for all of them.
// D-315
fn fence_key(by_store: bool, progress: &Progress) -> u64 {
    let store = progress
        .incarnation
        .filter(|&store| by_store && store != NO_STORE);
    store.unwrap_or(0)
}

/// One server's protocol state.
#[derive(Clone, Debug)]
pub struct Raft {
    id: ServerId,
    config: RaftConfig,
    /// The configuration in force: the latest configuration entry in the log,
    /// committed or not, or the initial configuration (RAFT.md §1).
    membership: Configuration,
    /// The configuration a fresh store starts with: what a truncation below every
    /// configuration entry reverts to.
    initial_membership: Configuration,
    /// The index of the configuration entry in force; 0 for the initial one.
    membership_index: Index,
    /// Ticks seen since this core started: what catch-up rounds are measured in, and the
    /// promise below.
    ticks: u64,
    /// The tick at which this server's promise from before its start ends; 0 for none. What a
    /// server promised its leader is in the memory of its process, and the leader's lease
    /// counts on it when that process is gone. So a server that starts keeps the longest
    /// promise that it can have made, which is one minimum election timeout from its start
    /// (RAFT.md §1).
    // D-215: a server that starts keeps the longest promise it can have made.
    promised_until: u64,
    /// The change under way on a leader while its servers catch up as learners.
    change: Option<Change>,
    term: Term,
    vote: Option<ServerId>,
    role: Role,
    leader: Option<ServerId>,
    /// The log's tail past the compacted prefix: index `i` at position
    /// `i - 1 - snap_index`.
    log: Vec<Entry>,
    /// The compacted prefix's last index: the log starts at `snap_index + 1`, and
    /// the snapshot stands in for everything at or below (RAFT.md §1). Zero for no
    /// snapshot.
    snap_index: Index,
    /// That entry's term.
    snap_term: Term,
    /// The configuration in force at the compacted prefix's last index: the floor
    /// a truncation's revert can reach once compaction has swallowed the entry
    /// itself (RAFT.md §1, D-029). None while nothing is compacted, when the
    /// initial configuration serves.
    snap_config: Option<Configuration>,
    /// The last snapshot this server holds a record of, taken or installed here;
    /// `snap_index` never passes it. None until one is recorded.
    ///
    /// A record does not promise a local checkpoint: an install's repair writes
    /// one with none, a crash between a take's record and its checkpoint leaves
    /// one, and a follower's compaction writes one deliberately (D-065). The
    /// server finds that out when it tries to stream — no complete version, so
    /// [`Input::SnapshotFailed`] with `retake`, which clears this and lets the
    /// next tick ask for a take.
    // PROPOSED(D-078): a follower compacts its log to its own applied index.
    taken: Option<(Index, Term)>,
    /// The last copy that this server took, for as long as no stream has found it unusable. It can
    /// be sent while the log still joins it. Only with [`RaftConfig::copies_on_demand`], where
    /// `taken` says how far the log may be cut and nothing of a copy.
    // D-301: a copy is taken when one has to be sent.
    copy: Option<(Index, Term)>,
    /// What each entry of `log` weighs together with all before it, counted from this core's start:
    /// so what the log holds behind any index is one subtraction.
    // D-301: a bound on the bytes of the log.
    held: Vec<u64>,
    /// The same for the compacted prefix's last entry.
    held_before: u64,
    /// A [`SnapshotAction::Take`] or [`SnapshotAction::Record`] is with the
    /// `apply` task. One flag for both: they are jobs of the same task, and a
    /// server that changes role with one in flight must not queue the other
    /// behind it.
    // PROPOSED(D-078): a follower compacts its log to its own applied index.
    take_pending: bool,
    /// This server runs on a re-seeded store (RAFT.md §3): the state it lost may
    /// have included a vote, so it grants no vote and no pre-vote, never
    /// campaigns, and makes no lease promise, for the rest of its life on that
    /// store. It still replicates and applies. It counts for commit majorities and for
    /// check quorum once its leader has a fence behind the loss (RAFT.md §1, D-212).
    // D-035: re-seeded servers are quarantined from voting for good.
    quarantined: bool,
    /// Whether a leader has told this re-seeded store that its loss is settled: the fence
    /// that the leader appended after it heard of the loss is committed, so the vote that
    /// the lost store may have given can elect nobody any more. Until then every
    /// AppendEntries answer carries the re-seeded mark ([`Raft::marked`]). It is durable
    /// with the quarantine mark, it belongs to this store alone, and it ends nothing else of
    /// the quarantine. Always false on a store that is not quarantined.
    // D-212: a re-seeded follower counts behind a fence.
    settled: bool,
    /// Whether that word said too that this store holds its fence (D-315): from then on it is a store like any other,
    /// though a re-seed built it. It holds the index at which the log ended when the word came.
    // D-316: the word keeps an index.
    votes_again: Option<Index>,
    commit: Index,
    applied: Index,
    /// Votes or pre-votes granted in the round under way, this server included.
    granted: Vec<ServerId>,
    progress: BTreeMap<ServerId, Progress>,
    election_elapsed: u64,
    election_timeout: u64,
    heartbeat_elapsed: u64,
    /// Q21's hurry: repeat the pre-vote every heartbeat interval until a leader is
    /// heard or the election timer fires (D-100).
    hurry: bool,
    /// Ticks led since the last election won: a fresh leader defers threshold
    /// snapshots until it has led a while (D-030).
    leader_ticks: u64,
    /// Ticks since the leader last checked it had heard from a majority.
    quorum_elapsed: u64,
    /// The index of the current term's first entry, the no-op, on a leader: a read
    /// waits for it to commit (thesis §6.4).
    first_of_term: Index,
    /// Whether, at the leader's last look — an AppendEntries answer or a completed
    /// install — it and the followers able to confirm a read formed a majority of
    /// every voter set in force, so a change of side is traced once
    /// ([`TraceEvent::RaftReadsConfirmable`]). `on_read` does not read this: it asks
    /// the question afresh, since a configuration entry can change the answer between
    /// two looks.
    // D-129: a leader refuses a read it can never confirm.
    reads_confirmable: bool,
    reads: Vec<PendingRead>,
    /// Where reads share rounds, the latest reading that was given to a read: one more than the
    /// clock's when the read came, and than any given before. Every append carries this or more
    /// ([`Raft::replicate`]). Where they do not, 0 at all times.
    // D-297: reads share a round.
    floor: u64,
    /// The follower a transfer waits to catch up before TimeoutNow is sent.
    transferee: Option<ServerId>,
    /// The hand-over under way, from the operator's request on. The leader takes no new write
    /// and no change of voters meanwhile: with its log at rest the other server catches up,
    /// and no vote of the leader's own is held back by an entry that the other one lacks.
    // D-250: a leader takes no new write while it hands over.
    handing_over: Option<HandOver>,
    /// Whether this leader, or the last one that this server was, has sent TimeoutNow in its
    /// term. Its lease is over then, for the rest of the term: the marked vote request that
    /// TimeoutNow brings about can be on its way for as long as the network holds it, and it
    /// passes a promise that a follower makes later as it passes one made before (RAFT.md
    /// §1). A leader that is the only voter needs no promise, and keeps its lease.
    // D-215: a lease ends when its leader hands over.
    handed_over: bool,
    /// Whether the leader asked for the election that starts now: its vote requests say so,
    /// and followers that heard from their leader vote anyway. That election takes the mark
    /// with it, and the next one is nobody's wish.
    // D-215: the mark of a hand-over holds for one election.
    transfer: bool,
    /// Whether this replica stands still before an entry that it cannot apply ([`Input::Stalled`]).
    // D-276
    stalled: bool,
    /// The tick at which a leader that stalled steps down, if it still leads then.
    // D-276
    steps_down_at: Option<u64>,
    rng: u64,
    /// Outputs of the step under way.
    outputs: Vec<Output>,
    /// Whether the step under way changed the term or the vote.
    hard_state_changed: bool,
    /// Whether the step under way changed the configuration in force.
    config_changed: bool,
    /// Whether the step under way took the leader's word that this store's loss is
    /// settled (D-212).
    settled_changed: bool,
    /// The step's log changes.
    truncate_from: Option<Index>,
    appended: Vec<Entry>,
    compacted_to: Option<Index>,
}

impl Raft {
    /// A fresh server: term 0, no vote, an empty log, a follower.
    #[must_use]
    pub fn new(id: ServerId, membership: Configuration, config: RaftConfig, seed: u64) -> Self {
        Self::restore(id, membership, config, seed, 0, None, Vec::new())
    }

    /// A server with the persistent state its store held. `membership` is the
    /// configuration a fresh store starts with: a log holding configuration
    /// entries puts its latest one in force instead, committed or not (RAFT.md
    /// §1). In a term above 0 it can have promised a leader not to vote before it
    /// started, and keeps that promise ([`Raft::promised_nothing`]).
    #[must_use]
    pub fn restore(
        id: ServerId,
        membership: Configuration,
        config: RaftConfig,
        seed: u64,
        term: Term,
        vote: Option<ServerId>,
        log: Vec<Entry>,
    ) -> Self {
        Self::restore_compacted(
            id, membership, config, seed, term, vote, 0, 0, None, log, false,
        )
    }

    /// A server with the persistent state its store held, the log compacted to a
    /// snapshot at (`snap_index`, `snap_term`): `log` is the tail past it, starting
    /// at `snap_index + 1`. `snap_config` is the configuration the snapshot's
    /// record carries: the configuration in force is the log tail's latest
    /// configuration entry, committed or not (RAFT.md §1), and when compaction has
    /// swallowed the entry itself the snapshot's record is where it survives. With
    /// `quarantined` the server runs on a re-seeded store and grants no vote, no
    /// pre-vote and no lease promise for good (RAFT.md §3). If the store holds the word
    /// that its loss is settled, the caller says so with [`Raft::settle`] before the first
    /// step.
    ///
    /// The server does not know what it promised its leader before it started. Unless its
    /// term is 0, which no leader has been heard in, it ignores vote requests and refuses
    /// pre-votes for one minimum election timeout, as if it had just heard one. A request
    /// marked as a hand-over passes, as it passes any promise. A core that takes the place of
    /// another one in the same process, as after an install, is a start too: what the old
    /// core promised is as far away.
    // D-215: a server that starts keeps the longest promise it can have made.
    #[must_use]
    #[expect(clippy::too_many_arguments, reason = "a restart states everything")]
    pub fn restore_compacted(
        id: ServerId,
        membership: Configuration,
        config: RaftConfig,
        seed: u64,
        term: Term,
        vote: Option<ServerId>,
        snap_index: Index,
        snap_term: Term,
        snap_config: Option<Configuration>,
        log: Vec<Entry>,
        quarantined: bool,
    ) -> Self {
        debug_assert!(
            log.first().is_none_or(|e| e.index == snap_index + 1),
            "the log is the tail past the snapshot"
        );
        let held = log.iter().scan(0, |sum, entry| {
            *sum += weight(entry);
            Some(*sum)
        });
        let held = held.collect();
        let (membership_index, in_force) =
            log.iter()
                .fold((0, None), |kept, entry| match &entry.payload {
                    Payload::Config(config) => (entry.index, Some(config.clone())),
                    _ => kept,
                });
        // After an install or a compaction the configuration entry in force may
        // sit at or below the snapshot's last index: the record's configuration
        // is then the one in force, held as of the snapshot (D-029, RAFT.md §3).
        let (membership_index, in_force) = match (in_force, &snap_config) {
            (Some(config), _) => (membership_index, Some(config)),
            (None, Some(config)) if snap_index > 0 => (snap_index, Some(config.clone())),
            (None, _) => (0, None),
        };
        // A term of 0 is that of a server that no leader has reached, and a quarantined one
        // promises nothing and never votes.
        let promised =
            term > 0 && !quarantined && !config.variants.contains(Variant::PromiseForgottenAtStart);
        let promised_until = if promised { config.election_ticks.0 } else { 0 };
        let mut raft = Self {
            id,
            config,
            membership: in_force.unwrap_or_else(|| membership.clone()),
            initial_membership: membership,
            membership_index,
            ticks: 0,
            promised_until,
            change: None,
            term,
            vote,
            role: Role::Follower,
            leader: None,
            log,
            snap_index,
            snap_term,
            snap_config,
            taken: (snap_index > 0).then_some((snap_index, snap_term)),
            copy: None,
            held,
            held_before: 0,
            take_pending: false,
            quarantined,
            settled: false,
            votes_again: None,
            // Everything the snapshot covers is committed and applied by
            // construction (RAFT.md §1).
            commit: snap_index,
            applied: snap_index,
            granted: Vec::new(),
            progress: BTreeMap::new(),
            election_elapsed: 0,
            hurry: false,
            election_timeout: 0,
            heartbeat_elapsed: 0,
            leader_ticks: 0,
            quorum_elapsed: 0,
            first_of_term: 0,
            reads_confirmable: true,
            reads: Vec::new(),
            floor: 0,
            transferee: None,
            handing_over: None,
            handed_over: false,
            stalled: false,
            steps_down_at: None,
            transfer: false,
            rng: seed | 1,
            outputs: Vec::new(),
            hard_state_changed: false,
            config_changed: false,
            settled_changed: false,
            truncate_from: None,
            appended: Vec::new(),
            compacted_to: None,
        };
        raft.election_timeout = raft.draw_timeout();
        raft
    }

    /// The same server, of which its caller knows that it has promised nobody anything,
    /// whatever its term says: it has never run before. The right half of a split starts so,
    /// in term 1, and elects its first leader without a wait (SHARD.md §5).
    // D-215: a server that starts keeps the longest promise it can have made.
    #[must_use]
    pub fn promised_nothing(mut self) -> Self {
        self.promised_until = 0;
        self
    }

    /// The server.
    #[must_use]
    pub fn id(&self) -> ServerId {
        self.id
    }

    /// The current term.
    #[must_use]
    pub fn term(&self) -> Term {
        self.term
    }

    /// The vote in the current term.
    #[must_use]
    pub fn vote(&self) -> Option<ServerId> {
        self.vote
    }

    /// The role.
    #[must_use]
    pub fn role(&self) -> Role {
        self.role
    }

    /// The leader of the current term, if known.
    #[must_use]
    pub fn leader(&self) -> Option<ServerId> {
        self.leader
    }

    /// The commit index.
    #[must_use]
    pub fn commit(&self) -> Index {
        self.commit
    }

    /// The applied index the server last reported.
    #[must_use]
    pub fn applied(&self) -> Index {
        self.applied
    }

    /// Whether this server leads and has applied an entry of its own term. Only then has it applied
    /// every entry that an earlier leader left in its log and that can commit (Q23, D-208).
    // D-261
    #[must_use]
    pub fn applied_own_term(&self) -> bool {
        self.role == Role::Leader && self.applied >= self.first_of_term
    }

    /// The log's tail past the compacted prefix (all of it while nothing is
    /// compacted).
    #[must_use]
    pub fn log(&self) -> &[Entry] {
        &self.log
    }

    /// How many bytes the log holds in memory, by the measure of [`RaftConfig::log_bytes`].
    // D-301: a bound on the bytes of the log.
    #[must_use]
    pub fn log_bytes(&self) -> u64 {
        self.bytes_behind(self.snap_index)
    }

    /// The compacted prefix's (last index, last term): the snapshot the log starts
    /// after. (0, 0) for none.
    #[must_use]
    pub fn snapshot(&self) -> (Index, Term) {
        (self.snap_index, self.snap_term)
    }

    /// Whether this server runs on a re-seeded store and grants no vote, no
    /// pre-vote and no lease promise (RAFT.md §3).
    #[must_use]
    pub fn quarantined(&self) -> bool {
        self.quarantined
    }

    /// Whether a leader has told this re-seeded store that its loss is settled (RAFT.md
    /// §1): its answers carry no re-seeded mark any more, and no leader needs a fence for
    /// it. False on a store that is not quarantined, which has no loss to settle.
    // D-212: a re-seeded follower counts behind a fence.
    #[must_use]
    pub fn settled(&self) -> bool {
        self.settled
    }

    /// Restores [`Raft::settled`] from the store, on a core that was just restored: the
    /// word belongs to the store that holds it, over restarts and over installs. It does
    /// nothing on a store that is not quarantined.
    // D-212: a re-seeded follower counts behind a fence.
    ///
    /// Where a store votes again (D-315) this word says too little: it was said without looking whether the store holds
    /// its fence. So it does nothing there. The store gives its mark again and is told anew.
    pub fn settle(&mut self) {
        self.settled = self.quarantined && !self.config.votes_again();
    }

    /// Restores the word that this store holds its committed fence (D-315), on a core that was just restored. The store
    /// can have promised a leader something since then, so it keeps the longest promise as every other one does (D-215).
    /// Where such a store does not vote again, this is [`Raft::settle`].
    ///
    /// `told_at` is the index that the store keeps with the word ([`Raft::told_at`]).
    // D-315: a store that was built after a loss votes again.
    pub fn vote_again(&mut self, told_at: Index) {
        self.settled = self.quarantined;
        self.votes_again = (self.quarantined && self.config.votes_again()).then_some(told_at);
        let forgets = [
            Variant::PromiseForgottenAtStart,
            Variant::ToldStorePromisesNothing,
        ];
        let forgets = forgets
            .into_iter()
            .any(|v| self.config.variants.contains(v));
        if self.votes_again() && self.term > 0 && !forgets {
            self.promised_until = self.ticks + self.config.election_ticks.0;
        }
    }

    /// Whether this store votes though a re-seed built it: its leader has told it that it holds its committed fence.
    // D-315
    #[must_use]
    pub fn votes_again(&self) -> bool {
        self.votes_again.is_some()
    }

    /// The index at which this store's log ended when it was told that it holds its committed fence. The fence is not
    /// behind it, so each entry behind it was made after the loss. None on a store that has not been told.
    // D-316: the word keeps an index.
    #[must_use]
    pub fn told_at(&self) -> Option<Index> {
        self.votes_again
    }

    /// Whether this server is kept from voting, standing, confirming and promising: a re-seed built its store, and it
    /// does not vote again. [`Raft::quarantined`] says only the first.
    // D-315
    fn silenced(&self) -> bool {
        self.quarantined && !self.votes_again()
    }

    /// Whether this server's AppendEntries answers carry the re-seeded mark: it runs on a
    /// store that a re-seed built, and no leader has told that store that its loss is
    /// settled. `refused` says that there is nothing of the log here yet. This one stays
    /// after the log has come, for what it speaks of is a vote and not an entry.
    /// [`Variant::ReseededCountsAtOnce`] is the server before the mark, and sets none.
    // D-212: a re-seeded follower counts behind a fence.
    fn marked(&self) -> bool {
        self.quarantined
            && !self.settled
            && !self.config.variants.contains(Variant::ReseededCountsAtOnce)
    }

    /// Whether this server is a **refused** one: it lost its state, it is running on
    /// what a re-seed put in its place, and **nothing of this log is in it yet** —
    /// no entry, no snapshot. Its rejections are the ones D-049's rule is about, and
    /// every rejection it sends carries the mark (`AppendEntriesResponse::refused`).
    ///
    /// The two conjuncts are each necessary and neither is sufficient.
    /// `quarantined` alone is **permanent** (D-035, and durable): a re-seeded
    /// replica that has long since been caught up is still quarantined, and D-049
    /// says in as many words that such a follower "counts as any follower does",
    /// which it does once its fence is committed (D-212).
    /// An empty log alone is a server that never had anything, which is a re-seed
    /// ask (RAFT.md §3) and not a refusal. Together they are exactly the window the
    /// one-group server spends answering from no store at all, and exactly the
    /// window a node's re-seeded replica spends holding a store with nothing in it.
    ///
    /// It is derived rather than stored so that it cannot drift from the state it
    /// describes, and so that it survives a restart without a fourth durable key:
    /// the quarantine mark is on the disk and so is the log.
    ///
    /// The window closes when something lands — an install (`snap_index` rises) or,
    /// where the leader has not compacted past this replica, an ordinary append.
    /// Both are the leader getting somewhere with it, which is what D-049's rule
    /// asks about.
    // PROPOSED(D-087): D-049's rule keyed on a refused mark the answer carries.
    #[must_use]
    pub fn refused(&self) -> bool {
        self.quarantined && self.last_index() == 0
    }

    /// The first index the log holds: one past the snapshot.
    #[must_use]
    pub fn first_index(&self) -> Index {
        self.snap_index + 1
    }

    /// The last index: of the log, or of the snapshot when the log is empty; 0 for
    /// neither.
    #[must_use]
    pub fn last_index(&self) -> Index {
        self.snap_index + self.log.len() as Index
    }

    /// The last entry's term, the snapshot's when the log is empty, 0 for neither.
    /// The election restriction and the consistency check read the snapshot's term
    /// and index exactly here (RAFT.md §1).
    #[must_use]
    pub fn last_term(&self) -> Term {
        self.log.last().map_or(self.snap_term, |e| e.term)
    }

    /// The term of the entry at `index`: 0 at index 0, the snapshot's term at its
    /// boundary, none below the snapshot or past the log.
    #[must_use]
    pub fn term_at(&self, index: Index) -> Option<Term> {
        if index == self.snap_index {
            return Some(self.snap_term);
        }
        if index < self.snap_index {
            return None;
        }
        self.log
            .get((index - self.snap_index) as usize - 1)
            .map(|e| e.term)
    }

    /// The entry at `index`, if the log still holds it.
    #[must_use]
    pub fn entry(&self, index: Index) -> Option<&Entry> {
        if index <= self.snap_index {
            return None;
        }
        self.log.get((index - self.snap_index) as usize - 1)
    }

    /// Whether a membership change is under way on this server: this leader is catching
    /// servers up as learners before its joint entry (D-032), the configuration in force
    /// is joint, or the configuration in force is not yet committed as this server knows
    /// it, the latest configuration entry in the log lying past its commit index, as
    /// `C_new` does from its append until it commits. What a leader refuses a split under
    /// (SHARD.md §5, Q23): §5 asks the configuration in force plain and committed, and
    /// `on_change` refuses a change in the same uncommitted state.
    // D-100
    // D-155: "committed" asked at proposal (O1 answered (a)); without the third clause a
    // split was accepted while `C_new` was appended and uncommitted.
    #[must_use]
    pub fn changing(&self) -> bool {
        self.change.is_some()
            || self.membership.new_voters.is_some()
            || self.membership_index > self.commit
    }

    /// Whether this server leads and was asked to hand over in this term (RAFT.md §1): it waits
    /// for the voter that is to lead to have the whole log, or `TimeoutNow` has left. It is off
    /// once this server leads no more, and where the time of a hand-over ended before `TimeoutNow`
    /// left (D-250). One that came to nothing after that leaves it on for the rest of the term,
    /// since nothing tells the leader so.
    // D-246
    #[must_use]
    pub fn handing_over(&self) -> bool {
        self.role == Role::Leader && (self.transferee.is_some() || self.handed_over)
    }

    /// The change this leader has accepted and not proposed yet (RAFT.md §1): the voters
    /// it was asked for and the learners among them. `None` on a server that leads no such
    /// change: before one is accepted, on a follower, after a step-down, which abandons
    /// it, once the leader has given it up because a server that it adds is silent
    /// ([`SILENT_TIMEOUTS`]), and from the joint entry's append on, where the configuration in
    /// force names
    /// the new voters instead ([`Raft::membership`]). A change that only removes has no
    /// learner. It is here only while a fence is open: otherwise its joint entry is appended
    /// as it is accepted (D-231).
    ///
    /// Until that joint entry nothing in the log names a server the change adds, so
    /// whether a range is about to name a server takes both answers.
    // D-166: a leader refuses the read that would prove a node's replica removed while a
    // change in flight names that node.
    #[must_use]
    pub fn change_in_flight(&self) -> Option<ChangeInFlight<'_>> {
        self.change.as_ref().map(|change| ChangeInFlight {
            new_voters: &change.new_voters,
            learners: change.learners.keys().copied().collect(),
        })
    }

    /// The servers that the change in flight adds and that the host has said nothing of yet
    /// ([`Raft::tell_address`]). The joint entry waits for each of them.
    // D-223: a configuration carries its voters' addresses.
    pub fn addresses_wanted(&self) -> impl Iterator<Item = ServerId> + '_ {
        let learners = self.change.iter().flat_map(|change| &change.learners);
        learners.filter_map(|(server, learner)| (!learner.located).then_some(*server))
    }

    /// Where `server`, which the change in flight adds, is. `None` says that nobody has a
    /// record of it. The joint entry carries the address and so does `C_new`, and with them it
    /// reaches every server that has the configuration.
    ///
    /// It appends nothing itself. The last word that a change waits for has each learner that
    /// had caught up run one round more, from now to the leader's last index. The word may
    /// have taken an hour, and a server that fell behind in it must not come into force
    /// (thesis §4.2.1). One that kept up ends that round at its next answer, a heartbeat away,
    /// and the joint entry goes out.
    // D-223: a configuration carries its voters' addresses.
    pub fn tell_address(&mut self, server: ServerId, address: Option<Bytes>) {
        let (ticks, last) = (self.ticks, self.last_index());
        let Some(change) = &mut self.change else {
            return;
        };
        let Some(learner) = change.learners.get_mut(&server) else {
            return;
        };
        let waited = !std::mem::replace(&mut learner.located, true);
        if let Some(address) = address {
            change.addresses.entry(server).or_insert(address);
        }
        if waited && change.learners.values().all(|l| l.located) {
            change.runs_one_round_more(ticks, last);
        }
    }

    /// Which change is in flight: the term of this office, and the index of the no-op that the
    /// leader appended as it accepted the change. No two changes of a group share both.
    // D-276: a server that joins a range has applied its last merge.
    #[must_use]
    pub fn change_id(&self) -> Option<(Term, Index)> {
        self.change.as_ref().map(|change| (self.term, change.noop))
    }

    /// The host says that the last merge which its replica of the range has applied gave the range
    /// the generation `merge`. The change in flight waits with its joint entry until every server
    /// that it adds has applied it ([`Raft::tell_merged`]). A range that never merged waits for
    /// nothing, and neither does a change that no learner is part of.
    ///
    /// A new server can hold a replica of the range from before the merge, which an earlier change
    /// that came to nothing left there. It gets the rest of the log, and D-029's round counts the
    /// log that it has. But without the range that was merged it stops at the merge, and as a voter
    /// it would grant no vote (SHARD.md §6, §7).
    // D-276: a server that joins a range has applied its last merge.
    pub fn joins_past(&mut self, merge: u64) {
        if let Some(change) = &mut self.change {
            change.merge = change.merge.max(merge);
        }
    }

    /// The servers that the change in flight adds and of which the host has not said yet that they
    /// have applied the last merge that this one has ([`Raft::joins_past`]).
    // D-276: a server that joins a range has applied its last merge.
    pub fn merges_wanted(&self) -> impl Iterator<Item = ServerId> + '_ {
        self.change.iter().flat_map(|change| {
            let merge = change.merge;
            let learners = change.learners.iter();
            learners
                .filter_map(move |(server, learner)| (learner.merged < merge).then_some(*server))
        })
    }

    /// `server` has applied the merge that gave the range the generation `merge`, or one after it.
    /// `change` names the change that the host asked for: the word of an earlier one, or of an
    /// earlier office, says nothing here, and nor does a word of a server that joins no more.
    ///
    /// It appends nothing itself. As with an address ([`Raft::tell_address`]), the last word that
    /// the change waits for has each learner that had caught up run one round more.
    // D-276: a server that joins a range has applied its last merge.
    pub fn tell_merged(&mut self, change: (Term, Index), server: ServerId, merge: u64) {
        let (ticks, last) = (self.ticks, self.last_index());
        if self.change_id() != Some(change) {
            return;
        }
        let Some(change) = &mut self.change else {
            return;
        };
        let wanted = change.merge;
        let Some(learner) = change.learners.get_mut(&server) else {
            return;
        };
        let waited = learner.merged < wanted;
        learner.merged = learner.merged.max(merge);
        if waited && change.learners.values().all(|l| l.merged >= wanted) {
            change.runs_one_round_more(ticks, last);
        }
    }

    /// Whether this replica stands still before an entry that it cannot apply ([`Input::Stalled`]).
    // D-276
    #[must_use]
    pub fn stalled(&self) -> bool {
        self.stalled
    }

    /// The configuration in force: the latest configuration entry in the log,
    /// committed or not, or the initial configuration.
    #[must_use]
    pub fn membership(&self) -> &Configuration {
        &self.membership
    }

    /// The index of the configuration entry in force; 0 for the initial one.
    #[must_use]
    pub fn membership_index(&self) -> Index {
        self.membership_index
    }

    /// The configuration in force at the applied index: what a snapshot taken
    /// there must record (RAFT.md §1). The log tail's latest configuration entry
    /// at or below the applied index, else the compacted prefix's, else the
    /// initial one.
    #[must_use]
    pub fn applied_membership(&self) -> Configuration {
        self.log
            .iter()
            .take_while(|e| e.index <= self.applied)
            .fold(None, |kept, e| match &e.payload {
                Payload::Config(config) => Some(config.clone()),
                _ => kept,
            })
            .or_else(|| self.snap_config.clone())
            .unwrap_or_else(|| self.initial_membership.clone())
    }

    /// The parameters.
    #[must_use]
    pub fn config(&self) -> &RaftConfig {
        &self.config
    }

    /// Steps the core with `input`; the outputs to execute, in order.
    pub fn step(&mut self, input: Input) -> Vec<Output> {
        match input {
            Input::Tick => self.on_tick(),
            Input::Propose(command) => self.on_propose(command),
            Input::Transfer(to) => self.on_transfer(to),
            Input::Change(voters) => self.on_change(voters),
            Input::Read { id, now, by_lease } => self.on_read(id, now, by_lease),
            Input::Applied(index) => {
                self.applied = self.applied.max(index);
                self.serve_reads();
            }
            Input::Campaign => self.on_campaign(),
            Input::SnapshotTaken { index, term } => self.on_snapshot_taken(index, term),
            Input::SnapshotRecorded { index, term } => self.on_snapshot_recorded(index, term),
            Input::SnapshotInstalled {
                to,
                index,
                incarnation,
            } => self.on_snapshot_installed(to, index, incarnation),
            Input::SnapshotFailed { to, retake } => self.on_snapshot_failed(to, retake),
            Input::SnapshotAcked { to } => self.on_snapshot_acked(to),
            Input::Committed { index, term } => self.on_committed(index, term),
            Input::Stalled { index } => self.on_stalled(index),
            Input::Message { from, message, now } => self.on_message(from, message, now),
        }
        self.share_a_round();
        self.finish()
    }

    /// When the lease ends, by this leader's clock: for each voter set in force,
    /// the promise that makes a majority of the set expire latest, this server
    /// counted where it is a member; while joint, the earlier of the two sets'
    /// ends, since a lease read rests on the same majorities as a commit (thesis
    /// §4.3). Zero for no lease.
    ///
    /// Once this leader has sent TimeoutNow, no promise counts for the rest of its term: the
    /// followers vote for the server that it asked, whatever they promised. A set in which it
    /// is the only voter needs no promise. Nobody wins there without its vote, and it leaves
    /// its office before it gives that.
    // D-215: a lease ends when its leader hands over.
    #[must_use]
    pub fn lease_end(&self) -> u64 {
        let handed_over = self.handed_over
            && !self
                .config
                .variants
                .contains(Variant::LeaseOutlivesHandOver);
        let trusts_all = self.config.variants.contains(Variant::LeaseTrustsTheClock);
        let of_set = |set: &[ServerId]| -> u64 {
            let mut needed = set.len() / 2 + 1;
            if set.contains(&self.id) {
                needed -= 1;
            }
            if needed == 0 {
                return u64::MAX;
            }
            if handed_over {
                return 0;
            }
            let mut promises: Vec<u64> = self
                .progress
                .iter()
                .filter(|(id, p)| set.contains(id) && (trusts_all || p.guard.trusted))
                .filter_map(|(_, p)| p.promise)
                .collect();
            promises.sort_unstable_by(|a, b| b.cmp(a));
            promises
                .get(needed - 1)
                .map_or(0, |&sent| sent + self.config.lease_span_nanos())
        };
        let end = of_set(&self.membership.voters);
        match &self.membership.new_voters {
            Some(new) => end.min(of_set(new)),
            None => end,
        }
    }

    /// Whether the lease holds at `now`: a leader that has committed an entry of
    /// its term, before its lease ends ([`Raft::lease_end`]).
    #[must_use]
    pub fn lease_holds(&self, now: u64) -> bool {
        self.role == Role::Leader && self.commit >= self.first_of_term && now < self.lease_end()
    }

    /// A linearizable read (thesis §6.4): served by the lease when it holds and may
    /// answer the read (`by_lease`), else after a heartbeat round acknowledged by a
    /// majority; either way not before this term's no-op is committed and the read
    /// index is applied.
    ///
    /// The lease rests on this server's own clock. A machine that was suspended may
    /// wake with a clock that stood still and find its lease good, though the others
    /// elected a leader and committed since. A client then reads an old value once. A
    /// server that deletes what it holds on such an answer cannot take it back, so its
    /// question asks for the round (D-211).
    ///
    /// A leader refuses a read no round can ever confirm: no lease answers it, and it
    /// and the followers able to confirm form no majority of some voter set in force
    /// ([`Raft::can_confirm`]). It answers [`Output::Rejected`] with **no** leader, for
    /// two reasons. It is not a pointer to anywhere: naming itself, as a follower names
    /// the leader it knows, tells a client that follows hints to come straight back. And
    /// with nobody named the one-group server answers `NotLeader { leader: None }`,
    /// which a client takes as a reason to back off and try elsewhere. The node takes
    /// the registration back at the same output (`Replica::refuse`, D-076).
    // D-129: a leader refuses a read it can never confirm.
    fn on_read(&mut self, id: u64, now: u64, by_lease: bool) {
        if self.role != Role::Leader {
            self.outputs.push(Output::Rejected {
                leader: self.leader,
            });
            return;
        }
        let index = self.commit.max(self.first_of_term);
        // D-211: only a majority may tell a node that it is out.
        let lease = by_lease && self.lease_holds(now);
        if !lease
            && !self.can_confirm(&[])
            && !self
                .config
                .variants
                .contains(Variant::UnconfirmableReadKept)
        {
            self.trace(TraceEvent::RaftReadRefused {
                server: self.id.0,
                range: self.config.range,
                term: self.term,
            });
            self.outputs.push(Output::Rejected { leader: None });
            return;
        }
        let (mut at, mut acks) = (now, Vec::new());
        // D-297: no append that left before this read came carries the read's `at`.
        if self.config.reads_share_rounds && !lease {
            let has = |variant| self.config.variants.contains(variant);
            match self.round_under_way() {
                Some(of) if has(Variant::ReadTakesTheRoundUnderWay) => {
                    (at, acks) = (of.at, of.acks.clone());
                }
                None if has(Variant::HeartbeatAtTheReadsReadingCounts) => {}
                _ => at = self.floor.max(now) + 1,
            }
            self.floor = self.floor.max(at);
        }
        self.reads.push(PendingRead {
            id,
            index,
            at,
            asked: false,
            acks,
            confirmed: lease,
            lease,
        });
        if lease {
            // PROPOSED(D-069): the read is traced by the server that serves it,
            // not here: the core holds neither the key nor the applied index of
            // the engine version the value comes from (SHARD.md §8).
            self.serve_reads();
        } else {
            // The round: a heartbeat to everyone, sent after the read arrived. Where reads share
            // rounds the step ends with it, if none is under way ([`Raft::share_a_round`]).
            if !self.config.reads_share_rounds {
                self.heartbeat_to_all();
            }
            if !by_lease || self.config.reads_share_rounds {
                // A leader that is a majority by itself hears no acknowledgement: its
                // lease never ends, so no other read comes here on such a server.
                self.serve_reads();
            }
        }
    }

    /// A heartbeat to every peer. It is a round for every read that waits: it leaves after they
    /// came.
    fn heartbeat_to_all(&mut self) {
        self.heartbeat_elapsed = 0;
        for read in &mut self.reads {
            read.asked = true;
        }
        for peer in self.replication_peers() {
            self.replicate(peer, true);
        }
    }

    /// Whether a majority of every voter set in force has acknowledged `read`, this server
    /// counted.
    fn acknowledged(&self, read: &PendingRead) -> bool {
        if read.confirmed {
            return true;
        }
        let mut on = read.acks.clone();
        on.push(self.id);
        self.membership.has_majority(&on)
    }

    /// The round for reads that is under way: the oldest read for which a heartbeat has left and
    /// which no majority has acknowledged.
    fn round_under_way(&self) -> Option<&PendingRead> {
        self.reads
            .iter()
            .find(|read| read.asked && !self.acknowledged(read))
    }

    /// Where reads share rounds, begins one if a read waits and none is under way. Every step ends
    /// with this, so it begins one for a read that has just come, and one for all that waited as
    /// soon as the round before has its majority.
    ///
    /// *Why no read is answered on an append that left before it came.* An acknowledgement carries
    /// what its append carried as `sent`, and confirms a read only from the read's `at` on. That is
    /// one more than what the clock read when the read came, and than the `at` of every read before
    /// ([`Raft::floor`]). An append carries the clock's reading when it leaves, or the floor when it
    /// was built, whichever is later. If it left before the read came, both were less than the
    /// read's `at`. So nothing is asked of the clock but that it never goes back: it can stand still,
    /// and then a tick's heartbeat, a round and a read all find the same reading. Whoever
    /// acknowledged an append that left after the read came was still in this term then. A majority
    /// of such servers leaves no other leader that can have committed anything before the read came,
    /// so this leader's commit index had every write that was answered by then (thesis §6.4).
    ///
    /// *Why the next round confirms every read that waits for it.* Its appends are built after they
    /// came, so they carry the `at` of the last of them or more.
    ///
    /// *Why no read waits behind a round that is gone.* A round has no state of its own. It is
    /// under way while a read that it was sent for waits for its majority, and that is asked
    /// against the configuration in force. When this server leaves its office the reads go, and
    /// the round with them. A round whose appends were lost ends with the answers to the next
    /// heartbeat, which left later than all of them and so confirms them all. The heartbeat is a
    /// round for the reads that waited then as well.
    // D-297: reads share a round.
    fn share_a_round(&mut self) {
        if !self.config.reads_share_rounds
            || self.role != Role::Leader
            || self.round_under_way().is_some()
        {
            return;
        }
        let waits = |read: &&PendingRead| !self.acknowledged(read);
        let reads = self.reads.iter().filter(waits).count() as u64;
        if reads == 0 {
            return;
        }
        self.trace(TraceEvent::RaftReadRound {
            server: self.id.0,
            range: self.config.range,
            term: self.term,
            reads,
        });
        self.heartbeat_to_all();
    }

    /// Whether a read with these acknowledgements can still be confirmed: whether they,
    /// this server and the followers able to confirm form a majority of every voter set
    /// in force, of the one set, or of each while a change is joint (thesis §4.3).
    /// [`Configuration::has_majority`] only counts the members of each set, so a leader
    /// outside `C_new` counts nothing there for itself, as in [`Raft::serve_reads`].
    ///
    /// A follower is able unless its latest AppendEntries answer echoed 0, which is the
    /// one thing that says it never will: an echo of 0 is a promise not made, and a
    /// store that answers so is re-seeded and quarantined for good, or refused and on
    /// its way there (D-035). A follower gone silent has said nothing of the kind, so
    /// it counts as able, and a read may wait on it for as long as it stays silent.
    // D-129: a leader refuses a read it can never confirm.
    fn can_confirm(&self, acks: &[ServerId]) -> bool {
        let mut on: Vec<ServerId> = self
            .progress
            .iter()
            .filter(|(_, progress)| !progress.echoed_zero)
            .map(|(&follower, _)| follower)
            .collect();
        on.extend_from_slice(acks);
        on.push(self.id);
        self.membership.has_majority(&on)
    }

    /// What the latest word from `follower` just showed about the reads: traces a change
    /// of side, and drops every pending read no round can now confirm, so its client
    /// hears `NotLeader` at once rather than never. A read the lease or a majority
    /// confirmed stays, waiting only for its state; so does a read whose acknowledgements
    /// still make a majority with those able, since they were sent while it was this
    /// leader's to confirm, and only the no-op's commit stands between them and a
    /// confirmation.
    ///
    /// Called from the two places that change what a follower can confirm: an
    /// AppendEntries answer, which sets or clears `echoed_zero`, and a completed install,
    /// which forgets what the old store said (D-042). An install only ever *clears* the
    /// flag, so where it changes the side it can only widen it to `true`, and its drop
    /// pass finds nothing to drop: [`Configuration::has_majority`] counts the members of
    /// fixed voter sets and so is monotone in what it is given, and every read still held
    /// either survived the last look or was registered while `can_confirm(&[])` held. The
    /// one way an install drops a read is a configuration entry taken into force since
    /// that look, which can narrow a majority with no recompute of its own — and such a
    /// read is one no round can confirm, which is what the drop is for.
    // D-129: a leader refuses a read it can never confirm.
    fn note_reads_confirmable(&mut self, follower: ServerId) {
        let confirmable = self.can_confirm(&[]);
        let mut dropped = 0u64;
        if !confirmable
            && !self
                .config
                .variants
                .contains(Variant::UnconfirmableReadKept)
        {
            for read in std::mem::take(&mut self.reads) {
                if read.confirmed || self.can_confirm(&read.acks) {
                    self.reads.push(read);
                } else {
                    dropped += 1;
                    self.outputs.push(Output::ReadDropped { id: read.id });
                }
            }
        }
        if confirmable == self.reads_confirmable && dropped == 0 {
            return;
        }
        self.reads_confirmable = confirmable;
        self.trace(TraceEvent::RaftReadsConfirmable {
            server: self.id.0,
            range: self.config.range,
            term: self.term,
            confirmable,
            follower: follower.0,
            dropped,
        });
    }

    /// Confirms reads a majority has acknowledged since they arrived, and emits
    /// every confirmed read whose index is applied.
    fn serve_reads(&mut self) {
        let mut ready = Vec::new();
        let mut kept = Vec::new();
        for mut read in std::mem::take(&mut self.reads) {
            if !read.confirmed && self.acknowledged(&read) && self.commit >= self.first_of_term {
                read.confirmed = true;
                read.index = read.index.max(self.first_of_term);
            }
            if read.confirmed && self.applied >= read.index {
                ready.push(read);
            } else {
                kept.push(read);
            }
        }
        self.reads = kept;
        for read in ready {
            self.outputs.push(Output::ReadReady {
                id: read.id,
                index: read.index,
                lease: read.lease,
            });
        }
    }

    /// Leadership transfer (thesis §3.10): the target gets TimeoutNow as soon as its
    /// log matches the leader's, and starts an election without a pre-vote. The lease ends
    /// when TimeoutNow leaves, not when the operator asks. New writes end when the operator
    /// asks, for one minimum election timeout at most, and for no longer than the target is a
    /// voter. A request for the same server within that time does not lengthen it, and one for
    /// another server begins a hand-over of its own.
    fn on_transfer(&mut self, to: ServerId) {
        if self.role != Role::Leader {
            self.outputs.push(Output::Rejected {
                leader: self.leader,
            });
            return;
        }
        if to == self.id || !self.progress.contains_key(&to) || !self.membership.is_voter(to) {
            return;
        }
        // D-250: a leader takes no new write while it hands over.
        if !self
            .config
            .variants
            .contains(Variant::WritesDuringAHandOver)
            && self.hands_over_to() != Some(to)
        {
            self.handing_over = Some(HandOver {
                to,
                until: self.ticks + self.config.election_ticks.0,
            });
            self.trace(TraceEvent::RaftHandOver {
                server: self.id.0,
                range: self.config.range,
                to: to.0,
            });
        }
        let caught_up = self.progress[&to].matched == self.last_index();
        if caught_up {
            self.send_timeout_now(to);
        } else {
            self.transferee = Some(to);
            self.replicate(to, false);
        }
    }

    /// The server that this leader hands over to, while it does. A leader takes no new write
    /// then: a proposal and a change of voters are answered with [`Output::Rejected`].
    // D-250: a leader takes no new write while it hands over.
    #[must_use]
    pub fn hands_over_to(&self) -> Option<ServerId> {
        self.handing_over.map(|under_way| under_way.to)
    }

    /// Ends a hand-over whose time is up: the leader still leads, so it takes writes again. The
    /// other server may have been too far behind, or the request, or its election, was lost.
    /// Its lease does not come back in this term ([`Raft::lease_end`]), since the vote request
    /// can still be on its way.
    ///
    /// A hand-over ends before its time where a change of voters that the leader had accepted
    /// earlier leaves the other server out: nobody would take over then. A leader that is left as
    /// the only voter refuses nothing.
    // D-250: a leader takes no new write while it hands over.
    fn end_hand_over(&mut self) {
        if let Some(HandOver { to, until }) = self.handing_over
            && (self.ticks >= until || !self.membership.is_voter(to))
        {
            self.handing_over = None;
            self.transferee = None;
            self.trace(TraceEvent::RaftHandOverEnded {
                server: self.id.0,
                range: self.config.range,
                to: to.0,
            });
        }
    }

    /// Asks `to` to take over. From now on no promise counts for a lease in this term
    /// ([`Raft::lease_end`]). A read the lease confirmed before this is still served: it
    /// arrived before anyone could be asked for a vote.
    // D-215: a lease ends when its leader hands over.
    fn send_timeout_now(&mut self, to: ServerId) {
        self.transferee = None;
        self.handed_over = true;
        self.trace(TraceEvent::RaftTransfer {
            server: self.id.0,
            range: self.config.range,
            to: to.0,
        });
        self.send(to, Message::TimeoutNow { term: self.term });
    }

    /// The leader asked this server to take over: an election now, no pre-vote,
    /// with vote requests marked as the leader's wish. If the election ends without a win,
    /// the next one is an ordinary one, whose requests carry no mark (D-215). A server that
    /// is not a voter of the configuration in force does not try, also where it would
    /// stand at its own timer (D-213): the leader that asks is in office, and the
    /// lead would not stay with a server that the configuration leaves out. A
    /// quarantined server never campaigns (RAFT.md §3), and nor does one that stalled.
    fn on_timeout_now(&mut self, from: ServerId) {
        if self.silenced()
            || self.stalled
            || self.role == Role::Leader
            || self.leader != Some(from)
            || !self.membership.is_voter(self.id)
        {
            return;
        }
        self.transfer = true;
        self.become_candidate();
    }

    /// This replica cannot apply the entry `index` ([`Input::Stalled`]). A core that a snapshot
    /// made since has come past the entry, and the word is not for it.
    ///
    /// A leader asks the voter that has the most of its log to take over. It takes no new write
    /// meanwhile, as in every hand-over (D-250). One shortest election timeout later it steps down,
    /// whoever leads then, for what it commits applies nowhere on this node.
    // D-276
    fn on_stalled(&mut self, index: Index) {
        if self.stalled || index <= self.applied {
            return;
        }
        self.stalled = true;
        match self.role {
            Role::Leader => {
                self.steps_down_at = Some(self.ticks + self.config.election_ticks.0);
                let voters = self.voter_ids().into_iter().filter(|to| *to != self.id);
                let matched = |to: &ServerId| self.progress.get(to).map_or(0, |p| p.matched);
                let next = voters.max_by_key(|to| (matched(to), std::cmp::Reverse(*to)));
                if let Some(to) = next {
                    self.on_transfer(to);
                }
            }
            Role::PreCandidate | Role::Candidate => self.become_follower(self.term, None),
            Role::Follower => {}
        }
    }

    /// Drops every pending read: this server stopped leading.
    fn drop_reads(&mut self) {
        for read in std::mem::take(&mut self.reads) {
            self.outputs.push(Output::ReadDropped { id: read.id });
        }
    }

    /// Orders the step's outputs: the persist first, then the rest as they came.
    fn finish(&mut self) -> Vec<Output> {
        let mut out = Vec::with_capacity(self.outputs.len() + 1);
        if self.hard_state_changed
            || self.config_changed
            || self.settled_changed
            || self.truncate_from.is_some()
            || self.compacted_to.is_some()
            || !self.appended.is_empty()
        {
            out.push(Output::Persist(Persist {
                term: self.term,
                vote: self.vote,
                truncate_from: self.truncate_from.take(),
                append: std::mem::take(&mut self.appended),
                config: self
                    .config_changed
                    .then(|| (self.membership_index, self.membership.clone())),
                compact_to: self.compacted_to.take(),
                settled: self.settled_changed,
                votes_again: self.votes_again.filter(|_| self.settled_changed),
            }));
            self.hard_state_changed = false;
            self.config_changed = false;
            self.settled_changed = false;
        }
        out.append(&mut self.outputs);
        out
    }

    fn draw(&mut self) -> u64 {
        let mut x = self.rng;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.rng = x;
        x
    }

    fn draw_timeout(&mut self) -> u64 {
        let (min, max) = self.config.election_ticks;
        min + self.draw() % max.saturating_sub(min).max(1)
    }

    fn reset_election_timer(&mut self) {
        self.election_elapsed = 0;
        self.election_timeout = self.draw_timeout();
    }

    fn trace(&mut self, event: TraceEvent) {
        self.outputs.push(Output::Trace(event));
    }

    fn send(&mut self, to: ServerId, message: Message) {
        self.outputs.push(Output::Send { to, message });
    }

    fn set_role(&mut self, role: Role) {
        self.role = role;
        self.trace(TraceEvent::RaftTerm {
            server: self.id.0,
            range: self.config.range,
            term: self.term,
            role: role.name(),
            // PROPOSED(D-050): a term's record carries when the message its step
            // took was received. The core has no clock: the server sets it as it
            // traces the step.
            received: None,
        });
    }

    /// The term rule (moirae rule 1): a higher term makes a follower of anyone. What a
    /// follower's promise keeps out does not get this far (`on_message`).
    fn become_follower(&mut self, term: Term, leader: Option<ServerId>) {
        if term > self.term {
            self.term = term;
            self.vote = None;
            self.hard_state_changed = true;
        }
        self.leader = leader;
        self.granted.clear();
        self.progress.clear();
        self.transferee = None;
        self.handing_over = None;
        self.steps_down_at = None;
        self.transfer = false;
        self.change = None;
        self.drop_reads();
        self.set_role(Role::Follower);
    }

    /// The voters of the configuration in force: of both sets while joint. What
    /// elections ask; learners count for nothing (thesis §4.2.1).
    fn voter_ids(&self) -> Vec<ServerId> {
        let mut all: Vec<ServerId> = self
            .membership
            .voters
            .iter()
            .chain(self.membership.new_voters.iter().flatten())
            .copied()
            .collect();
        all.sort_unstable();
        all.dedup();
        all
    }

    /// Everyone a vote or pre-vote request goes to: the voters, this server aside.
    fn vote_peers(&self) -> Vec<ServerId> {
        self.voter_ids()
            .into_iter()
            .filter(|&s| s != self.id)
            .collect()
    }

    /// Everyone entries and heartbeats go to: the members of the configuration in
    /// force plus the learners of the change under way, this server aside.
    fn replication_peers(&self) -> Vec<ServerId> {
        let mut all = self.membership.members();
        if let Some(change) = &self.change {
            all.extend(change.learners.keys().copied());
        }
        all.sort_unstable();
        all.dedup();
        all.into_iter().filter(|&s| s != self.id).collect()
    }

    /// Whether `granted` carries what an election or a commit needs under the
    /// configuration in force: a majority of the one voter set, or of both while
    /// joint (thesis §4.3). The buggy variant counts one majority of the two sets
    /// merged instead, which is the single-majority rule joint consensus forbids:
    /// a majority of the union need not contain a majority of either set.
    fn counting_majority(&self, granted: &[ServerId]) -> bool {
        if self
            .config
            .variants
            .contains(Variant::SingleMajorityInJointConsensus)
            && self.membership.new_voters.is_some()
        {
            let merged = self.voter_ids();
            let count = merged.iter().filter(|s| granted.contains(s)).count();
            return count * 2 > merged.len();
        }
        if self.config.variants.contains(Variant::LeftOutCountsItself)
            && matches!(self.role, Role::PreCandidate | Role::Candidate)
            && !self.membership.is_voter(self.id)
        {
            let side = |set: &[ServerId]| {
                (set.iter().filter(|s| granted.contains(s)).count() + 1) * 2 > set.len()
            };
            let new = self.membership.new_voters.as_deref();
            return side(&self.membership.voters) && new.is_none_or(side);
        }
        self.membership.has_majority(granted)
    }

    /// Whether this server starts an election when its timer fires, or when the range layer
    /// asks for one. Not on a re-seeded store (D-035). A voter of its latest configuration
    /// does. So does a server that this configuration leaves out, until it knows that the
    /// range can do without it (thesis §4.2.2). Its own vote counts only in a set that names
    /// it ([`Configuration::has_majority`]).
    // D-213: a server that its configuration leaves out stands until it knows that it is out.
    fn may_campaign(&self) -> bool {
        !self.silenced()
            && !self.stalled
            && (self.membership.is_voter(self.id)
                || (!self.config.variants.contains(Variant::LeftOutNeverStands)
                    && !self.knows_it_is_out()))
    }

    /// Whether this server knows two entries of its log to be committed: the one of its
    /// latest configuration, and one of the last term in its log. Then the range can do
    /// without it. A majority that would elect this server has a voter that holds both
    /// entries. The voter with the best log in that majority has the same configuration, and
    /// wins with the same votes. A restart forgets the commit index and keeps the applied one,
    /// so the larger of the two is what a server knows.
    // D-213: a server that its configuration leaves out stands until it knows that it is out.
    fn knows_it_is_out(&self) -> bool {
        let known = self.commit.max(self.applied);
        self.membership_index <= known
            && (self
                .config
                .variants
                .contains(Variant::LeftOutForgetsItsTail)
                || self.term_at(known) == Some(self.last_term()))
    }

    /// [`Input::Campaign`]: the pre-vote now, and the hurry set until a leader is
    /// heard or the timer fires (SHARD.md §5, Q21; D-100). A server that keeps a promise
    /// from before its start does not stand either, since it would vote for itself. The
    /// election timer needs no such condition: it never fires sooner than the promise ends.
    fn on_campaign(&mut self) {
        if self.role != Role::Follower
            || self.leader.is_some()
            || self.ticks < self.promised_until
            || !self.may_campaign()
        {
            return;
        }
        self.hurry = true;
        self.heartbeat_elapsed = 0;
        if self.config.variants.contains(Variant::NoPreVote) {
            self.become_candidate();
        } else {
            self.become_pre_candidate();
        }
    }

    fn on_tick(&mut self) {
        self.ticks += 1;
        self.election_elapsed += 1;
        self.heartbeat_elapsed += 1;
        match self.role {
            Role::Leader => {
                self.leader_ticks = self.leader_ticks.saturating_add(1);
                self.give_up_silent_change();
                self.end_hand_over();
                if self.steps_down_at.is_some_and(|at| self.ticks >= at) {
                    // D-276: nobody took over, and a leader that applies nothing more serves
                    // nobody.
                    self.become_follower(self.term, None);
                    return;
                }
                if self.heartbeat_elapsed >= self.config.heartbeat_ticks {
                    // D-315: a follower that a change waited for can have fallen silent.
                    if self.config.votes_again() {
                        self.propose_joint();
                    }
                    self.heartbeat_to_all();
                }
                // D-301: a copy is taken when one has to be sent.
                if self.config.copies_on_demand {
                    for progress in self.progress.values_mut() {
                        progress.quiet_ticks += 1;
                        progress.settles = progress.settles.saturating_sub(1);
                    }
                    self.bound_the_log();
                } else {
                    self.snapshot_at_the_threshold();
                }
                // Check quorum (RAFT.md §1): a leader that heard from no majority
                // within the minimum election timeout has lost its followers to
                // another leader or a partition, and stops serving.
                let ends = self.next_tick_ends_office();
                self.quorum_elapsed += 1;
                if self.quorum_elapsed >= self.config.election_ticks.0 {
                    self.quorum_elapsed = 0;
                    let (_, uncounted) = self.heard_this_window();
                    for progress in self.progress.values_mut() {
                        progress.active = false;
                        progress.refused_answered = false;
                        progress.stream_acked = false;
                    }
                    if ends {
                        self.trace(TraceEvent::RaftQuorumLost {
                            server: self.id.0,
                            range: self.config.range,
                            term: self.term,
                            uncounted,
                        });
                        self.become_follower(self.term, None);
                    }
                }
            }
            Role::Follower | Role::PreCandidate | Role::Candidate => {
                // D-301: a follower keeps some entries for the one that lags when it leads.
                if self.config.copies_on_demand {
                    self.bound_the_log();
                }
                // A follower compacts its log to its own applied index once the
                // log has outgrown the prefix by `snapshot_threshold` (D-065).
                // It asks for a record, not a take: a checkpoint is paid for
                // only when one must actually be streamed, which is what the
                // leader's path after an install already does. There is no
                // hold-off, because there is nothing to hold off from — a record
                // is one synced batch in the `apply` task, not a checkpoint that
                // stalls every range's applies for its duration (D-036).
                //
                // The baseline is `snap_index`, the prefix the log really starts
                // past, not `taken`: on a follower the two are equal after every
                // compaction, and after an install `taken` may name a snapshot
                // this server never took.
                // PROPOSED(D-078): a follower compacts its log to its own applied
                // index.
                if !self.config.copies_on_demand
                    && !self
                        .config
                        .variants
                        .contains(Variant::FollowerNeverCompacts)
                    && !self.take_pending
                    && self.applied > self.snap_index
                    && self.last_index() - self.snap_index > self.config.snapshot_threshold
                {
                    self.take_pending = true;
                    self.outputs.push(Output::Snapshot(SnapshotAction::Record));
                }
                // Q21's hurry: the pre-vote again every heartbeat interval while no
                // leader is heard, until the timer fires (D-100). Only while
                // the pre-vote is what is in flight: a candidacy the pre-vote won waits
                // for its votes under the election timeout, since a pre-vote started
                // over it a heartbeat later would discard votes on their way and burn a
                // term per heartbeat (seed 368 of the node sweep took twelve terms in
                // 240 ms before its right half had a leader).
                if self.hurry
                    && self.leader.is_none()
                    && matches!(self.role, Role::Follower | Role::PreCandidate)
                    && self.election_elapsed < self.election_timeout
                    && self.heartbeat_elapsed >= self.config.heartbeat_ticks
                {
                    self.heartbeat_elapsed = 0;
                    if self.may_campaign() && !self.config.variants.contains(Variant::NoPreVote) {
                        self.become_pre_candidate();
                    }
                }
                if self.election_elapsed >= self.election_timeout {
                    self.hurry = false;
                    // A quarantined server never campaigns: leading takes a vote
                    // for itself, and it grants none (RAFT.md §3).
                    if !self.may_campaign() {
                        // D-033, D-213: nor does a server that its configuration
                        // leaves out, once it knows that the range can do without it. A
                        // learner, a server with no configuration yet and a server whose
                        // removal is committed would only knock. Such a server has heard
                        // no leader for a whole timeout, so it no longer answers for
                        // one: a server that stands can need its vote. A quarantined
                        // server keeps the name, since nobody needs a vote that it never
                        // gives.
                        if !self.silenced()
                            && !self
                                .config
                                .variants
                                .contains(Variant::SilentServerKeepsItsLeader)
                        {
                            self.leader = None;
                        }
                        self.reset_election_timer();
                    } else if self.config.variants.contains(Variant::NoPreVote) {
                        self.become_candidate();
                    } else {
                        self.become_pre_candidate();
                    }
                }
            }
        }
    }

    /// Whether the next tick ends this leader's office for want of answers: it is the last one of
    /// the window of check quorum (RAFT.md §1), and no majority has answered in that window. The
    /// question changes nothing. The tick decides by it too, so a loop that asks first hears what
    /// the tick will do ([`crate::ticker`]).
    // D-279: the answers that wait count before an office ends.
    #[must_use]
    pub fn next_tick_ends_office(&self) -> bool {
        if self.role != Role::Leader || self.quorum_elapsed + 1 < self.config.election_ticks.0 {
            return false;
        }
        let (mut heard, _) = self.heard_this_window();
        heard.push(self.id);
        !self.membership.has_majority(&heard)
    }

    /// The followers check quorum counts for the window since the last check, and
    /// the refused followers it did not count (RAFT.md §1). A follower that
    /// answered without the refused mark counts. A refused follower's rejection
    /// counts only when the leader's re-seed stream to it had a chunk acknowledged
    /// in the same window: a refused server answers every AppendEntries whatever
    /// becomes of its re-seed, so its rejections alone say it is alive, not that
    /// the leader is getting anywhere with it, and a leader kept in office by them
    /// while its other followers are away could hold the office for as long as the
    /// stream stays stalled with no commit possible and no election either.
    /// [`Variant::RefusedCountsForQuorum`] counts every rejection, the leader as
    /// built; [`Variant::RefusedNeverCounts`] counts none, the alternative D-049
    /// rejected. None of it counts before the follower's fence is committed
    /// ([`Raft::counts`]): the leader needs the others for that commit, and a leader that
    /// hears only from a follower which cannot help it has no quorum. Such a follower is
    /// named among those that did not count.
    // D-049: a refused follower counts for check quorum only while its re-seed
    // stream progresses.
    // D-212: a re-seeded follower counts behind a fence.
    fn heard_this_window(&self) -> (Vec<ServerId>, Vec<u64>) {
        let variants = self.config.variants;
        let mut heard = Vec::new();
        let mut uncounted = Vec::new();
        for (&follower, progress) in &self.progress {
            let refused_counts = if variants.contains(Variant::RefusedCountsForQuorum) {
                progress.refused_answered
            } else if variants.contains(Variant::RefusedNeverCounts) {
                false
            } else {
                progress.refused_answered && progress.stream_acked
            };
            if self.counts(progress) && (progress.active || refused_counts) {
                heard.push(follower);
            } else if progress.active || progress.refused_answered {
                uncounted.push(follower.0);
            }
        }
        (heard, uncounted)
    }

    /// Starts a pre-vote round (thesis §9.6): no term change until a majority says
    /// an election would succeed.
    fn become_pre_candidate(&mut self) {
        self.reset_election_timer();
        self.leader = None;
        self.granted = vec![self.id];
        self.set_role(Role::PreCandidate);
        if self.counting_majority(&self.granted) {
            self.become_candidate();
            return;
        }
        let message = Message::PreVote {
            term: self.term + 1,
            last_index: self.last_index(),
            last_term: self.last_term(),
        };
        for peer in self.vote_peers() {
            self.send(peer, message.clone());
        }
    }

    /// Starts an election: a new term, a vote for itself, both persisted before the
    /// requests go out. The mark of a hand-over goes out with the election that the leader
    /// asked for and with no other: of an election that nobody asked for, the leader in
    /// office knows nothing, and its lease rests on voters who ignore the request.
    fn become_candidate(&mut self) {
        self.reset_election_timer();
        self.term += 1;
        self.vote = Some(self.id);
        self.hard_state_changed = true;
        self.leader = None;
        self.granted = vec![self.id];
        self.set_role(Role::Candidate);
        if self.counting_majority(&self.granted) {
            self.become_leader();
            return;
        }
        // D-215: the mark of a hand-over holds for one election.
        let transfer = if self.config.variants.contains(Variant::HandOverMarkKept) {
            self.transfer
        } else {
            std::mem::take(&mut self.transfer)
        };
        let message = Message::RequestVote {
            term: self.term,
            last_index: self.last_index(),
            last_term: self.last_term(),
            transfer,
            // D-312: the server puts its store's number there.
            asker: self.config.names_stores.then_some(Incarnation(0)),
        };
        for peer in self.vote_peers() {
            self.send(peer, message.clone());
        }
    }

    /// Takes the lead: a no-op for the term (thesis §6.4), progress for every peer,
    /// and the first round of AppendEntries.
    fn become_leader(&mut self) {
        self.leader = Some(self.id);
        self.hurry = false;
        self.heartbeat_elapsed = 0;
        self.leader_ticks = 0;
        self.quorum_elapsed = 0;
        self.granted.clear();
        self.transfer = false;
        self.transferee = None;
        self.handing_over = None;
        self.handed_over = false;
        self.change = None;
        self.set_role(Role::Leader);
        let last = self.last_index();
        self.first_of_term = last + 1;
        self.progress = self
            .replication_peers()
            .into_iter()
            .map(|peer| {
                (
                    peer,
                    Progress {
                        next: last + 1,
                        matched: 0,
                        inflight: VecDeque::new(),
                        probe: None,
                        promise: None,
                        active: false,
                        refused_answered: false,
                        stream_acked: false,
                        guard: Guard::default(),
                        installing: false,
                        streamed: 0,
                        given_up: false,
                        needs_snapshot: false,
                        quiet_ticks: 0,
                        settles: 0,
                        incarnation: None,
                        match_started: false,
                        echoed_zero: false,
                        fences: BTreeMap::new(),
                        unmarked: false,
                    },
                )
            })
            .collect();
        self.reads_confirmable = true;
        self.trace(TraceEvent::RaftLeader {
            server: self.id.0,
            range: self.config.range,
            term: self.term,
            last_index: last,
        });
        self.append_local(vec![Entry {
            term: self.term,
            index: last + 1,
            payload: Payload::Noop,
        }]);
        for peer in self.replication_peers() {
            self.replicate(peer, true);
        }
        // When this voter is a quorum, its no-op can commit on this step.
        // A first client request to change membership can then await its apply.
        if self.membership.has_majority(&[self.id]) {
            self.maybe_commit();
        }
    }

    /// Appends entries to the local log and to the step's persist. A configuration
    /// entry takes effect as it is appended, committed or not (RAFT.md §1), on the
    /// leader that made it and the follower that stored it alike.
    fn append_local(&mut self, entries: Vec<Entry>) {
        for entry in entries {
            debug_assert_eq!(entry.index, self.last_index() + 1);
            self.trace(TraceEvent::RaftAppend {
                server: self.id.0,
                range: self.config.range,
                index: entry.index,
                entry_term: entry.term,
                hash: entry.payload.hash(),
            });
            let config = match &entry.payload {
                Payload::Config(config) => Some((entry.index, config.clone())),
                _ => None,
            };
            let before = self.held_through(self.last_index());
            self.held.push(before + weight(&entry));
            self.log.push(entry.clone());
            self.appended.push(entry);
            if let Some((index, config)) = config {
                self.adopt(index, config);
            }
        }
    }

    /// Puts a configuration in force and traces it, so the trace always shows
    /// every server's configuration in force; the step's persist carries it to the
    /// `<prefix> / 2 / config` key in the same batch.
    fn adopt(&mut self, index: Index, config: Configuration) {
        self.trace(TraceEvent::RaftConfig {
            server: self.id.0,
            range: self.config.range,
            index,
            old: config.voters.iter().map(|s| s.0).collect(),
            new: config
                .new_voters
                .as_ref()
                .map(|new| new.iter().map(|s| s.0).collect())
                .unwrap_or_default(),
            joint: config.new_voters.is_some(),
            learners: config.learners.iter().map(|s| s.0).collect(),
        });
        self.membership = config;
        self.membership_index = index;
        self.config_changed = true;
        self.end_hand_over();
    }

    /// Removes entries from `from` on, in the log and in the step's persist. A
    /// snapshot's entries are committed, so a conflict never reaches below the
    /// compacted prefix; the clamp guards the variant that truncates on every
    /// append. A truncation that removes the configuration entry in force reverts
    /// to the latest surviving one, to the compacted prefix's, or to the initial
    /// configuration (RAFT.md §1).
    fn truncate(&mut self, from: Index) {
        let from = from.max(self.snap_index + 1);
        if from > self.last_index() {
            return;
        }
        self.log.truncate((from - self.snap_index) as usize - 1);
        self.held.truncate((from - self.snap_index) as usize - 1);
        self.appended.retain(|e| e.index < from);
        self.truncate_from = Some(self.truncate_from.map_or(from, |f| f.min(from)));
        self.trace(TraceEvent::RaftTruncate {
            server: self.id.0,
            range: self.config.range,
            from_index: from,
        });
        if self.membership_index >= from {
            let (index, config) = self
                .log
                .iter()
                .rev()
                .find_map(|entry| match &entry.payload {
                    Payload::Config(config) => Some((entry.index, config.clone())),
                    _ => None,
                })
                .unwrap_or_else(|| match &self.snap_config {
                    // The compacted prefix's entries are committed, so its
                    // configuration is the floor a revert can reach (RAFT.md §1).
                    Some(config) => (self.snap_index, config.clone()),
                    None => (0, self.initial_membership.clone()),
                });
            self.adopt(index, config);
        }
    }

    /// Records a completed checkpoint and compacts to it if every follower is past
    /// it or designated snapshot-fed.
    fn on_snapshot_taken(&mut self, index: Index, term: Term) {
        self.take_pending = false;
        if self.taken.is_none_or(|(i, _)| i < index) {
            self.taken = Some((index, term));
        }
        if self.config.copies_on_demand {
            self.copy = Some((index, term));
            self.feed_who_waits();
        } else {
            self.maybe_compact();
        }
    }

    /// The record that this server asked for is on disk, so its log may be cut that far. Without
    /// [`RaftConfig::copies_on_demand`] it is what the end of a take is.
    // D-301: a copy is taken when one has to be sent.
    fn on_snapshot_recorded(&mut self, index: Index, term: Term) {
        if !self.config.copies_on_demand {
            self.on_snapshot_taken(index, term);
            return;
        }
        self.take_pending = false;
        if self.taken.is_none_or(|(i, _)| i < index) {
            self.taken = Some((index, term));
        }
        // The `apply` task has written the record behind what it has applied. This word can come before
        // those that said so (SHARD.md §4), and the log never starts behind what is applied.
        self.applied = self.applied.max(index);
        self.serve_reads();
        if self.is_beyond(self.snap_index, 1) {
            self.cut_through(self.needed_by_nobody().min(index));
        }
    }

    /// Streams the copy that has just been taken to every follower that waits for one. It cannot
    /// wait for their next answers: the log holds nothing back for a follower without a stream, so a
    /// record could cut it past the copy before.
    // D-301: a copy is taken when one has to be sent.
    fn feed_who_waits(&mut self) {
        let waiting: Vec<ServerId> = self
            .progress
            .iter()
            .filter(|(_, progress)| self.waits_for_a_copy(progress))
            .map(|(&to, _)| to)
            .collect();
        for to in waiting {
            self.replicate(to, false);
        }
    }

    /// Records the store incarnation `from` answered with and, when it differs
    /// from the one recorded, forgets the follower's progress (RAFT.md §3): a
    /// store a re-seed rebuilt may have lost entries the follower once
    /// acknowledged, and `matched` is monotone by design (D-026) with the probe
    /// never reaching below it, so a leader that kept it could never probe the
    /// rebuilt log — every rejection would be discarded and the follower never
    /// counted again. The match index, next index, pipeline, probe and snapshot
    /// designation start over as they do when a leader takes office; the answer
    /// is then processed as usual and the normal probe walks back from its hint.
    /// A stream in flight is left to the snapshot task, which ends it either way.
    /// A learner's catch-up came to what it did on the store it lost, so it starts over as
    /// well ([`Raft::is_on_another_store`]). The first answer seen only records.
    /// Returns whether progress was reset.
    /// [`Variant::IgnoreIncarnation`] records and never resets: the leader as
    /// built before this rule.
    // D-042: store incarnations.
    fn note_incarnation(&mut self, from: ServerId, incarnation: u64) -> bool {
        let last = self.last_index();
        let Some(progress) = self.progress.get_mut(&from) else {
            return false;
        };
        let before = progress.incarnation.replace(incarnation);
        let changed = before.is_some_and(|seen| seen != incarnation);
        if changed {
            // PROPOSED(D-069): the next rise of `matched` is the first under this
            // incarnation, whether or not the progress itself is reset — the
            // record is what SHARD.md §8's `RaftMatchStarted` is keyed on.
            progress.match_started = false;
            // D-129: whether the store can confirm a read is what the old
            // store said, whether or not the progress itself is reset. The answer
            // this one came with, if it is an AppendEntries answer, says it again.
            progress.echoed_zero = false;
            progress.unmarked = false;
        }
        let other_store = self.is_on_another_store(from, before, incarnation);
        if !changed || self.config.variants.contains(Variant::IgnoreIncarnation) {
            return false;
        }
        let Some(progress) = self.progress.get_mut(&from) else {
            return false;
        };
        progress.matched = 0;
        progress.next = last + 1;
        progress.inflight.clear();
        progress.probe = None;
        progress.needs_snapshot = false;
        // D-212: the leader before it goes on.
        if other_store && !self.config.variants.contains(Variant::ReseededCountsAtOnce) {
            self.take_back_catch_up(from);
        }
        self.trace(TraceEvent::RaftProgressReset {
            server: self.id.0,
            range: self.config.range,
            follower: from.0,
            incarnation,
        });
        true
    }

    /// Whether the answer of learner `from` with this store number takes back what its
    /// catch-up came to, and records the store. `before` is the number of its answer before.
    ///
    /// What a store acknowledged says nothing of the next one, and an answer of a lost store
    /// can come late, behind the next one's. Store numbers have no order (D-042), so the
    /// leader cannot tell which of two stores is the later one. It takes the catch-up back at
    /// each change, whether the round had ended or not. The first success after that starts
    /// the catch-up over behind a new no-op, and only a store that is there still can
    /// acknowledge that one. Where the late answer is that success, it ends no round.
    ///
    /// Number 0 says that the server has no store. Without the re-seeded mark, which takes
    /// the catch-up back by itself, the server has lost none: a placeholder says it before
    /// its first store, and one whose node has collected the replica of an earlier
    /// membership says it (D-211). So a store that the leader has not heard before is a
    /// first one and takes nothing back. One that it has heard cannot come back, so an
    /// answer of it is late. A round that has ended is taken back at the 0 itself, since
    /// the joint entry may go in at any moment.
    // D-231: a late answer of a lost store ends no round.
    fn is_on_another_store(&mut self, from: ServerId, before: Option<u64>, number: u64) -> bool {
        let as_built = self
            .config
            .variants
            .contains(Variant::LostStoreEndsTheOpenRound);
        let Some(learner) = self.learner(from) else {
            return false;
        };
        let heard = number != 0 && !learner.stores.insert(number);
        if learner.caught_up || as_built {
            return learner.caught_up;
        }
        let first = !heard && before.is_none_or(|store| store == 0);
        number != 0 && before != Some(number) && !first
    }

    /// Puts a fence behind the loss of `from`, which answered with the re-seeded mark: a
    /// no-op of this term at the end of the log. The follower is in no majority until the
    /// commit index has reached it ([`Raft::counts`]).
    ///
    /// The store that `from` lost may have voted for a candidate that has not taken office
    /// yet. That vote was given before this leader heard of the loss, on a log that the
    /// candidate had before this no-op existed. So once the no-op is committed without
    /// `from`, no such candidate can win any more: the winner would have to hold it
    /// (RAFT.md §1). One fence is enough for a leader and a follower, however often that
    /// follower loses a store: no later store votes (D-035), so only the first can have
    /// given such a vote.
    // D-212: a re-seeded follower counts behind a fence.
    fn fence(&mut self, from: ServerId) {
        let index = self.last_index() + 1;
        let by_store = self.fences_each_store();
        let Some(progress) = self.progress.get_mut(&from) else {
            return;
        };
        let store = fence_key(by_store, progress);
        // D-315: a server that has no store says 0, and a fence for that would serve none.
        if (by_store && store == 0) || progress.fences.contains_key(&store) {
            return;
        }
        progress.fences.insert(store, index);
        self.trace(TraceEvent::RaftFenced {
            server: self.id.0,
            range: self.config.range,
            term: self.term,
            follower: from.0,
            index,
        });
        self.append_noop_for(from);
    }

    /// Appends a no-op of this term that an answer of `from` calls for, or a change, with the
    /// leader itself as `from` (D-317). The other followers
    /// are asked for it at once, so where one of them is up its commit is one round trip
    /// away. `from` gets it at the end of the step, with what else its answer makes due.
    // D-212: a re-seeded follower counts behind a fence.
    fn append_noop_for(&mut self, from: ServerId) {
        self.append_local(vec![Entry {
            term: self.term,
            index: self.last_index() + 1,
            payload: Payload::Noop,
        }]);
        for peer in self.replication_peers() {
            if peer != from {
                self.replicate(peer, false);
            }
        }
        // A leader that is a majority alone, as with one voter and a learner that lost its
        // store, commits it on this step.
        if self.membership.has_majority(&[self.id]) {
            self.maybe_commit();
        }
    }

    /// Whether a follower may be in a majority, for commits and for check quorum: it has no
    /// fence, or the commit index has reached it. The two counts ask the same question.
    /// With five voters a leader that stayed in office on answers which cannot commit would
    /// hold up the election of one that can.
    // D-212: a re-seeded follower counts behind a fence.
    fn counts(&self, progress: &Progress) -> bool {
        let committed = self.fence_of(progress).map(|fence| self.commit >= fence);
        let knows = !self.config.variants.contains(Variant::UnknownStoreCounts);
        if self.fences_each_store() && knows {
            // D-315: an answer without the mark, or a committed fence. What the leader does not know does not count.
            return progress.unmarked || committed == Some(true);
        }
        committed.unwrap_or(true)
    }

    /// Whether each store of a follower gets a fence of its own (D-315).
    fn fences_each_store(&self) -> bool {
        self.config.votes_again() && !self.config.variants.contains(Variant::OneFenceForAServer)
    }

    /// The fence behind the loss before the store that this follower answers from.
    fn fence_of(&self, progress: &Progress) -> Option<Index> {
        let store = fence_key(self.fences_each_store(), progress);
        progress.fences.get(&store).copied()
    }

    /// Whether a change has to wait for this follower (D-231): a fence behind it is open, whichever of its stores that one
    /// stands for (D-315), since a late answer of a lost store says nothing of the next one's loss. So it does for a
    /// follower of which the leader does not know yet whether a loss stands open: its next answer says it. One that has
    /// been silent for two election timeouts holds nothing up any longer ([`Raft::is_taken_by_both`] asks what can go on
    /// without it).
    ///
    /// Nor does one that answers without a store, whether it goes or stays (D-317). It counts for nothing, and the majorities
    /// that have taken the change's entry are without it. So they can commit the fence of its next store too, in both sets.
    fn holds_a_change_up(&self, progress: &Progress) -> bool {
        if !self.fences_each_store() {
            return !self.counts(progress);
        }
        let open = progress.fences.values().any(|&fence| self.commit < fence);
        // D-317: the number 0 and the mark, as it goes out or as the core has it.
        let bare = !progress.unmarked && matches!(progress.incarnation, Some(0 | NO_STORE));
        open || !(self.counts(progress) || self.is_silent(progress) || bare)
    }

    /// `from` has just answered from another store than before, and `last` was the end of the log then. What it acknowledges
    /// from now on counts for the change under way once that covers an entry which the leader has appended since: the fence of
    /// this step, or else a no-op.
    ///
    /// The number says only that one of the two stores is lost, and not which one: numbers have no order (D-042), and an
    /// answer of the lost one can come behind the next one's, or behind the word that there is none. It can cover all that the
    /// change waited for, since that store was asked for it. No answer from before the loss covers an entry that is made once
    /// the leader has heard of the loss.
    ///
    /// The catch-up of a learner starts over behind a no-op of its own ([`Raft::is_on_another_store`]).
    // D-317: a late answer of a lost store brings no joint entry in.
    fn ask_for_a_newer_entry(&mut self, from: ServerId, last: Index) {
        if !self.fences_each_store() || self.learner(from).is_some() {
            return;
        }
        let Some(change) = &mut self.change else {
            return;
        };
        change.newer.insert(from, last + 1);
        if self.last_index() == last {
            self.append_noop_for(from);
        }
    }

    /// Whether this follower has answered nothing for two election timeouts.
    fn is_silent(&self, progress: &Progress) -> bool {
        progress.quiet_ticks >= 2 * self.config.election_ticks.0
    }

    /// The first rise of `matched` for `from` under the store incarnation the
    /// leader has recorded for it (SHARD.md §8): traced by the step that raised
    /// it, as [`TraceEvent::RaftProgressReset`] is. `before` is the match index
    /// the step started with; nothing is traced where the step did not raise it,
    /// or where a rise under this incarnation was already traced.
    ///
    /// SHARD.md §8's re-add window assertion reads it: on a re-add, a success from
    /// the collected replica stamped with its own incarnation would show here.
    // PROPOSED(D-069): `RaftMatchStarted`, emitted from this stage; the core
    // already does the work it reports.
    fn note_match_started(&mut self, from: ServerId, before: Index) {
        let range = self.config.range;
        let Some(progress) = self.progress.get_mut(&from) else {
            return;
        };
        if progress.match_started || progress.matched <= before {
            return;
        }
        progress.match_started = true;
        let incarnation = progress.incarnation.unwrap_or(0);
        let matched = progress.matched;
        self.trace(TraceEvent::RaftMatchStarted {
            range,
            follower: from.0,
            incarnation,
            matched,
        });
    }

    /// Whether `from` says that it holds the log to `matched`, past where this leader's own log
    /// ends. A leader only appends, and what a follower holds of its log came from it, so such an
    /// answer is about another log: one range id was given to two ranges (`IdBlockResumed`).
    /// Counted, it could commit an entry that the follower never had, and the leader's distance
    /// to the follower would go below zero, which stops the node. So the leader says that it
    /// came and leaves all of it out.
    // D-251: a leader counts no answer that says more than its own log holds.
    fn beyond_the_log(&mut self, from: ServerId, matched: Index) -> bool {
        let last = self.last_index();
        if matched <= last {
            return false;
        }
        self.trace(TraceEvent::RaftAnswerBeyondLog {
            server: self.id.0,
            range: self.config.range,
            term: self.term,
            follower: from.0,
            matched,
            last,
        });
        true
    }

    /// The snapshot task streamed a snapshot to `to`, which runs on it now: its
    /// match is at least the snapshot's last index.
    fn on_snapshot_installed(&mut self, to: ServerId, index: Index, incarnation: u64) {
        if self.role != Role::Leader {
            return;
        }
        // The stream is over, and nothing else of its answer counts (D-251).
        if self.beyond_the_log(to, index) {
            self.on_snapshot_failed(to, false);
            return;
        }
        // The install may have built a new store, a re-seed's: what was known of
        // the old one is forgotten before the install's match is recorded.
        // D-042: store incarnations.
        let last = self.last_index();
        if self.note_incarnation(to, incarnation) {
            self.ask_for_a_newer_entry(to, last);
        }
        self.heard_of(to);
        let as_built = self.config.variants.contains(Variant::TakesWhileItStreams);
        let Some(progress) = self.progress.get_mut(&to) else {
            return;
        };
        progress.installing = false;
        progress.given_up = false;
        progress.needs_snapshot = false;
        // D-250: the install's answer is an answer. The follower's log ends where the snapshot
        // does, so it can be far behind by now, and it may have been silent while it installed.
        // Without this the next tick would take it for one that is gone and feed it the same
        // snapshot again.
        if !as_built {
            progress.quiet_ticks = 0;
        }
        // The install's answer is the acknowledgement of the stream's final chunk
        // (RAFT.md §1): re-seed progress for this window's check quorum, as a
        // chunk's is. A checkpoint that fits in one chunk has no other.
        // D-049: a refused follower counts for check quorum only while its re-seed
        // stream progresses.
        progress.stream_acked = true;
        progress.settles = self.config.heartbeat_ticks;
        let before = progress.matched;
        progress.matched = progress.matched.max(index);
        progress.next = progress.next.max(progress.matched + 1);
        progress.probe = None;
        progress.inflight.clear();
        // PROPOSED(D-069): an install's answer raises `matched` under the
        // incarnation it carried, as an AppendEntries success does.
        self.note_match_started(to, before);
        // D-129: an install at a new incarnation forgot what the old store
        // said of this follower's reads, so the side can change here and is traced
        // here, as it is at an answer. Placed after `note_incarnation` cleared
        // `echoed_zero` and after the borrow of `progress` ends, and *before*
        // `maybe_commit`, which through `after_commit` can take a configuration entry
        // into force or step this leader down — and a side traced by a server that has
        // just stopped leading says nothing about reads it no longer holds.
        self.note_reads_confirmable(to);
        self.maybe_commit();
        self.maybe_compact();
        self.replicate(to, false);
    }

    /// The snapshot task gave up on `to`; with `retake` the checkpoint itself is
    /// unusable and the next need takes a fresh one. A failed take arrives the
    /// same way, with `to` naming this server: `retake` then also clears the
    /// pending take, so the next tick may ask again.
    fn on_snapshot_failed(&mut self, to: ServerId, retake: bool) {
        if retake {
            if self.config.copies_on_demand {
                // D-301: the record stands, and with it how far the log may be cut.
                self.copy = None;
            } else {
                self.taken = None;
            }
            self.take_pending = false;
        }
        if let Some(progress) = self.progress.get_mut(&to) {
            progress.installing = false;
            progress.given_up = true;
        }
    }

    /// The snapshot task's stream to `to` had a chunk acknowledged past the
    /// furthest point it had reached: re-seed progress, which lets a refused
    /// follower's rejections in this window count for check quorum. Whether the
    /// stream is still the one this leader asked for does not matter: any stream
    /// the follower is acknowledging brings its install nearer, and the mark lives
    /// only until the window's check.
    // D-049: a refused follower counts for check quorum only while its re-seed
    // stream progresses.
    fn on_snapshot_acked(&mut self, to: ServerId) {
        if self.role != Role::Leader {
            return;
        }
        self.heard_of(to);
        if let Some(progress) = self.progress.get_mut(&to) {
            progress.stream_acked = true;
            progress.given_up = false;
        }
    }

    /// What a leader does for its snapshots in a tick, without
    /// [`RaftConfig::copies_on_demand`]: it takes one when its log has outgrown the last one, and
    /// designates the followers that are too far behind to wait for.
    fn snapshot_at_the_threshold(&mut self) {
        // A snapshot when the log has outgrown the last one (RAFT.md §1).
        // A fresh leader holds off for two minimum election timeouts: its
        // first duty is its no-op and its followers, and a checkpoint
        // stalls applies for its duration (D-030, D-036); a
        // follower that needs the snapshot sooner gets one on demand
        // through `replicate`.
        let taken = self.taken.map_or(0, |(i, _)| i);
        // D-254: below zero only where the group has lost committed entries. A server
        // takes a snapshot of what it has applied, and what it applied stays in its
        // log, unless a later leader without those entries makes it cut them off. If it
        // then leads again, its log can end before its own last snapshot. The checks
        // name what lost the entries, and the node goes on, for it hosts other ranges.
        let past_the_take = self.last_index().saturating_sub(taken);
        if self.leader_ticks >= 2 * self.config.election_ticks.0
            && !self.take_pending
            && self.applied > taken
            && past_the_take > self.config.snapshot_threshold
            // D-250: the server that is being fed the last one needs the entries
            // behind it next.
            && !self.waits_for_a_stream(|streamed| streamed == taken)
        {
            self.take_pending = true;
            self.outputs.push(Output::Snapshot(SnapshotAction::Take));
        }
        // Designation (RAFT.md §1's "being replaced by the snapshot"): a
        // follower far behind and quiet for two minimum election timeouts
        // no longer blocks compaction; when it comes back it is fed the
        // snapshot, since its entries are gone.
        // D-037: the compaction trigger for unresponsive followers.
        let threshold = self.config.snapshot_threshold;
        let quiet = 2 * self.config.election_ticks.0;
        let last = self.last_index();
        let mut designated = false;
        for progress in self.progress.values_mut() {
            progress.quiet_ticks += 1;
            if !progress.needs_snapshot
                && last - progress.matched > threshold
                && progress.quiet_ticks >= quiet
            {
                progress.needs_snapshot = true;
                designated = true;
            }
        }
        if designated {
            self.maybe_compact();
        }
    }

    /// Whether this leader's log waits for a stream that is under way, of a snapshot whose last
    /// index is one that `of` names. The server at its other end needs the entries behind that
    /// snapshot next. With them it goes on by appends, and without them it is fed the next
    /// snapshot, for which the same can happen again.
    ///
    /// The log waits up to a bound: while it holds at most [`STREAM_ROOM`] times
    /// `snapshot_threshold` entries behind the snapshot. No commit waits for anything here, so a
    /// leader whose clients write faster than one server installs goes on as if there were no
    /// stream. It waits for no stream to a server that is gone either: once a stream was given
    /// up, the next one to that server counts from the server's first answer on.
    // D-250: a leader does not outrun the snapshot that it streams.
    fn waits_for_a_stream(&self, of: impl Fn(Index) -> bool) -> bool {
        let room = self.config.snapshot_threshold.saturating_mul(STREAM_ROOM);
        !self.config.variants.contains(Variant::TakesWhileItStreams)
            && self.progress.values().any(|progress| {
                progress.installing
                    && !progress.given_up
                    && of(progress.streamed)
                    && self.last_index().saturating_sub(progress.streamed) <= room
            })
    }

    /// Compacts the log to the last snapshot recorded: the prefix at or below it
    /// is deleted, the snapshot standing in for it.
    ///
    /// A leader waits until every follower's match is past the snapshot or the
    /// follower is designated snapshot-fed (RAFT.md §1, D-037), since the entries
    /// it drops are the ones it would otherwise send. For the same reason it does not cut
    /// past a snapshot that it is streaming, up to a bound ([`Raft::waits_for_a_stream`]): a
    /// take can have been under way when the stream began. A follower has no follower
    /// to wait for and compacts at once, to the record it just wrote at its own
    /// applied index (D-065).
    ///
    /// With [`RaftConfig::copies_on_demand`] the log is cut in a tick alone
    /// ([`Raft::bound_the_log`]).
    // PROPOSED(D-078): a follower compacts its log to its own applied index.
    fn maybe_compact(&mut self) {
        let Some((index, term)) = self.taken.filter(|_| !self.config.copies_on_demand) else {
            return;
        };
        if index <= self.snap_index {
            return;
        }
        if index > self.last_index() {
            // Unreachable on the correct system: a snapshot is recorded at the
            // applied index, the applied index never passes the commit index, and a
            // committed entry is never truncated — so the entry the record names is
            // still in the log. `ApplyBeforeCommit` breaks the middle step, and a
            // group that has lost committed entries the last one, on a leader too
            // (D-254). This keeps the broken server compacting nothing rather than
            // panicking in `drain`, so the sweep catches it with the violation it is
            // there to catch it with, not with a crash. What the correct system must
            // hold is asserted over the trace: every `RaftCompacted` is at or below
            // that server's commit index (`sim/raft.rs`,
            // `compaction_stays_committed`).
            return;
        }
        if self.role == Role::Leader {
            let blocked = self
                .progress
                .values()
                .any(|p| p.matched < index && !p.needs_snapshot && !p.installing);
            if blocked || self.waits_for_a_stream(|streamed| streamed < index) {
                return;
            }
        }
        self.cut(index, term);
    }

    /// Whether the log holds more behind `index` than `times` one of its two bounds.
    // D-301: a bound on the bytes of the log.
    fn is_beyond(&self, index: Index, times: u64) -> bool {
        let entries = self.last_index().saturating_sub(index.max(self.snap_index));
        entries > self.config.snapshot_threshold.saturating_mul(times)
            || self.bytes_behind(index) > self.config.log_bytes.saturating_mul(times)
    }

    /// How many bytes the log holds behind `index`, by the measure of [`RaftConfig::log_bytes`].
    fn bytes_behind(&self, index: Index) -> u64 {
        self.held_through(self.last_index()) - self.held_through(index)
    }

    /// What the entries through `index` weigh, counted from this core's start.
    fn held_through(&self, index: Index) -> u64 {
        match index.checked_sub(self.snap_index + 1) {
            Some(at) => self.held.get(at as usize).or(self.held.last()),
            None => None,
        }
        .copied()
        .unwrap_or(self.held_before)
    }

    /// Keeps the log within its bounds, with [`RaftConfig::copies_on_demand`]: once it holds more,
    /// it is cut as far as nobody needs it any more ([`Raft::needed_by_nobody`]). What is cut has
    /// to be behind a record on disk, so a record comes first, and only where the one that is there
    /// does not reach that far.
    ///
    /// What is committed counts here, and not what this core has heard to be applied. The `apply`
    /// task writes the record behind all that was committed when it was asked for, and a follower
    /// that is sent entries without a pause may hear from that task about nothing but its records.
    // D-301: a copy is taken when one has to be sent.
    fn bound_the_log(&mut self) {
        let variants = self.config.variants;
        let never = self.role != Role::Leader && variants.contains(Variant::FollowerNeverCompacts);
        if never || self.take_pending || !self.is_beyond(self.snap_index, 1) {
            return;
        }
        let through = self.needed_by_nobody().min(self.commit.max(self.applied));
        if through <= self.snap_index {
            return;
        }
        if self.taken.is_some_and(|(recorded, _)| through <= recorded) {
            self.cut_through(through);
        } else {
            self.take_pending = true;
            self.outputs.push(Output::Snapshot(SnapshotAction::Record));
        }
    }

    /// The last index whose entry nobody needs any more, with [`RaftConfig::copies_on_demand`].
    ///
    /// A follower of this leader needs what is behind its match, and one that is fed a copy what is
    /// behind that copy (D-250). Neither holds the log for longer than [`STREAM_ROOM`] times its
    /// bounds: one that is further behind is fed a copy when it answers. A follower that waits for a
    /// copy needs nothing yet, and neither does one whose stream was given up.
    ///
    /// A server that does not lead has nobody to look after today. It keeps half of the bounds, for
    /// it may lead next, and a follower that lacks a few entries then would need a whole copy.
    // D-301: a copy is taken when one has to be sent.
    fn needed_by_nobody(&self) -> Index {
        if self.role != Role::Leader {
            let (last, half) = (self.last_index(), self.config.log_bytes / 2);
            let all = self.held_through(last);
            let heavy = self.held.partition_point(|&through| all - through > half);
            let by_bytes = self.snap_index + heavy as Index + 1;
            return by_bytes.max(last.saturating_sub(self.config.snapshot_threshold / 2));
        }
        let streams = !self.config.variants.contains(Variant::TakesWhileItStreams);
        self.progress
            .values()
            .filter_map(|progress| {
                if progress.installing {
                    (streams && !progress.given_up).then_some(progress.streamed)
                } else {
                    (!self.waits_for_a_copy(progress)).then_some(progress.matched)
                }
            })
            .filter(|&needed| !self.is_beyond(needed, STREAM_ROOM))
            .min()
            .unwrap_or(Index::MAX)
    }

    /// Whether the follower can go on by a copy alone: the log starts behind what it needs next, or
    /// it has nothing at all.
    fn waits_for_a_copy(&self, progress: &Progress) -> bool {
        progress.needs_snapshot || progress.next <= self.snap_index
    }

    /// Whether the follower has answered this leader, and lately, so that a copy can be streamed to it.
    // D-301: a copy is taken when one has to be sent.
    fn is_there(&self, progress: &Progress) -> bool {
        progress.incarnation.is_some() && progress.quiet_ticks < 2 * self.config.election_ticks.0
    }

    /// Cuts the log through the entry at `through`, if it holds it.
    // D-301: a copy is taken when one has to be sent.
    fn cut_through(&mut self, through: Index) {
        if through <= self.snap_index {
            return;
        }
        if let Some(term) = self.term_at(through) {
            self.cut(through, term);
        }
    }

    /// Drops the log through `index`, whose entry has `term`. A record on disk stands in for it.
    fn cut(&mut self, index: Index, term: Term) {
        let gone = (index - self.snap_index) as usize;
        self.held_before = self.held_through(index);
        self.held.drain(..gone);
        // The prefix may swallow the configuration entry in force: keep the
        // configuration at the new prefix's end as the revert floor (D-029).
        let drained = self
            .log
            .drain(..gone)
            .fold(None, |kept, entry| match entry.payload {
                Payload::Config(config) => Some(config),
                _ => kept,
            });
        if drained.is_some() {
            self.snap_config = drained;
        }
        self.snap_index = index;
        self.snap_term = term;
        self.compacted_to = Some(index);
        self.trace(TraceEvent::RaftCompacted {
            server: self.id.0,
            range: self.config.range,
            through: index,
        });
    }

    fn on_propose(&mut self, command: Bytes) {
        // D-329: what can never travel in an append is refused. Every server says so, since the answer
        // is the same everywhere and at any time.
        if command.len() > self.config.max_command {
            self.outputs.push(Output::TooLarge);
            return;
        }
        if self.role != Role::Leader {
            self.outputs.push(Output::Rejected {
                leader: self.leader,
            });
            return;
        }
        // D-250: a leader takes no new write while it hands over.
        if let Some(leader) = self.hands_over_to() {
            self.outputs.push(Output::Rejected {
                leader: Some(leader),
            });
            return;
        }
        let index = self.last_index() + 1;
        self.append_local(vec![Entry {
            term: self.term,
            index,
            payload: Payload::Command(command),
        }]);
        for peer in self.replication_peers() {
            self.replicate(peer, false);
        }
        // A leader of one commits alone.
        self.maybe_commit();
    }

    /// A membership change (RAFT.md §1, thesis §4.3). The servers to add catch up
    /// as learners first, behind a no-op of this term that the leader appends as it
    /// accepts the change and that is their first round's target (D-196); a change
    /// that only removes proposes the joint entry at once, or once every open fence is
    /// committed ([`Raft::propose_joint`]). Where each store has a fence of its own it gets
    /// such a no-op too, and waits for its voters to take it (D-317). One change is in flight
    /// at a time, the catch-up phase included: a request for different voters while
    /// one is under way, or while the latest configuration entry is uncommitted, is
    /// refused the way a proposal to a non-leader is, until the change completes or the leader
    /// gives it up for a server that is silent ([`Raft::give_up_silent_change`]); a request
    /// for the voters of the change under way, or for the voters already in force, asks for what is
    /// already true and changes nothing, no-op included (D-029). A leader that hands over
    /// refuses every request, and one that it has accepted goes on (D-250).
    fn on_change(&mut self, voters: Vec<ServerId>) {
        // Q23 also covers retries and requests for the voters already in force.
        let at_once = self
            .config
            .variants
            .contains(Variant::ChangeBeforeFirstApply);
        if self.role != Role::Leader || !(at_once || self.applied >= self.first_of_term) {
            self.outputs.push(Output::Rejected {
                leader: self.leader,
            });
            return;
        }
        // D-250: nor a change of voters. What it has accepted before goes on.
        if let Some(leader) = self.hands_over_to() {
            self.outputs.push(Output::Rejected {
                leader: Some(leader),
            });
            return;
        }
        let mut target = voters;
        target.sort_unstable();
        target.dedup();
        // D-329: the joint entry has to travel too. It names the voters in force and the new ones.
        let named = self.membership.voters.len() + target.len();
        if named.saturating_mul(SERVER_COST) > self.config.max_command {
            self.outputs.push(Output::TooLarge);
            return;
        }
        // PROPOSED(D-069): `RaftChangeAccepted`, traced below for every change
        // this leader takes on — the cases the caller answers `Done`.
        let accepted: Vec<u64> = target.iter().map(|server| server.0).collect();
        let same = |set: &[ServerId]| -> bool {
            let mut sorted = set.to_vec();
            sorted.sort_unstable();
            sorted == target
        };
        let refused = if target.is_empty() {
            true
        } else if let Some(change) = &self.change {
            !same(&change.new_voters)
        } else if let Some(new) = &self.membership.new_voters {
            !same(new)
        } else if same(&self.membership.voters) {
            false
        } else if self.membership_index > self.commit {
            true
        } else {
            let learners: Vec<ServerId> = target
                .iter()
                .copied()
                .filter(|s| !self.membership.voters.contains(s))
                .collect();
            for &learner in &learners {
                self.progress.insert(
                    learner,
                    Progress {
                        // D-196: the learner's first append carries the no-op, or the
                        // early joint entry where that comes first (D-169).
                        next: self.last_index() + 1,
                        matched: 0,
                        inflight: VecDeque::new(),
                        probe: None,
                        promise: None,
                        active: false,
                        refused_answered: false,
                        stream_acked: false,
                        guard: Guard::default(),
                        installing: false,
                        streamed: 0,
                        given_up: false,
                        needs_snapshot: false,
                        quiet_ticks: 0,
                        settles: 0,
                        incarnation: None,
                        match_started: false,
                        echoed_zero: false,
                        fences: BTreeMap::new(),
                        unmarked: false,
                    },
                );
            }
            let stays = |id: &&ServerId| self.membership.voters.contains(id) && **id != self.id;
            let kept = target.iter().filter(stays).map(|&id| (id, self.ticks));
            let kept = kept.collect();
            // D-169: the early joint entry waits for no learner.
            if learners.is_empty() || self.config.joint_before_caught_up {
                // D-317: the change waits for voters that have taken an entry newer than the request.
                let waits = self.fences_each_store();
                self.change = Some(Change {
                    new_voters: target,
                    learners: BTreeMap::new(),
                    kept,
                    addresses: self.membership.addresses.clone(),
                    merge: 0,
                    noop: self.last_index() + Index::from(waits),
                    newer: BTreeMap::new(),
                });
                if waits {
                    self.append_noop_for(self.id);
                }
                self.propose_joint();
            } else {
                // D-196: the learners' first round runs to a no-op of this term,
                // appended now, and not to the last index. Within this term only
                // this leader makes entries, so an answer acknowledging the no-op
                // answers an append sent after this acceptance. A success sent
                // before it cannot end the round: one held on the wire from a
                // removed replica that the answer path kept feeding, since
                // collected and now re-added, acknowledges at most the index before
                // the no-op.
                let noop = self.last_index() + 1;
                let runs_to = noop - Index::from(self.config.round_before_the_noop);
                let mut tracked = BTreeMap::new();
                for &learner in &learners {
                    tracked.insert(
                        learner,
                        Learner {
                            round_start: self.ticks,
                            from_index: 0,
                            target: Some(runs_to),
                            stores: BTreeSet::new(),
                            caught_up: false,
                            located: !self.config.host_tells_addresses,
                            merged: 0,
                            heard: self.ticks,
                        },
                    );
                }
                self.change = Some(Change {
                    new_voters: target,
                    learners: tracked,
                    kept,
                    addresses: self.membership.addresses.clone(),
                    merge: 0,
                    noop,
                    newer: BTreeMap::new(),
                });
                self.append_local(vec![Entry {
                    term: self.term,
                    index: noop,
                    payload: Payload::Noop,
                }]);
                // D-196: the no-op goes out at once, as every entry a leader
                // appends does: the learners' first appends carry it, and the
                // voters take it behind whatever they have in flight. A leader that
                // is a quorum alone commits it on this step, as `become_leader`
                // commits its own.
                for peer in self.replication_peers() {
                    self.replicate(peer, false);
                }
                if self.membership.has_majority(&[self.id]) {
                    self.maybe_commit();
                }
            }
            false
        };
        if refused {
            self.outputs.push(Output::Rejected {
                leader: self.leader,
            });
        } else {
            // PROPOSED(D-069): a change accepted whenever the core had none in
            // flight (D-029), which is what the server answers `Done` for. The
            // leader is the record's node; check 22 of SHARD.md §8 folds it with
            // the range's descriptor at `applied`.
            self.trace(TraceEvent::RaftChangeAccepted {
                range: self.config.range,
                voters: accepted,
                applied: self.applied,
                term: self.term,
            });
        }
    }

    /// The leader has heard of `from`: where it is a learner of the change under way, its
    /// silence starts over ([`Raft::give_up_silent_change`]).
    // D-245: a change whose new server is silent is given up.
    fn heard_of(&mut self, from: ServerId) {
        let ticks = self.ticks;
        if let Some(learner) = self.learner(from) {
            learner.heard = ticks;
        }
    }

    /// Gives the change under way up once a server that it adds has been silent for
    /// [`SILENT_TIMEOUTS`] (thesis §4.2.1). Until then nothing else can happen to the group's
    /// voters or to its range: the leader refuses every other change and every split while it
    /// waits, and it could wait for as long as it leads.
    ///
    /// A new server ends a change by its silence only: one that answers and never catches up keeps
    /// it. A voter in force ends it where the change needs that one, and it is silent or gives no
    /// answer without the re-seeded mark ([`Raft::needs_a_silent_voter`]).
    ///
    /// Nothing of the change was in the log but its no-op, so nothing is taken back there and
    /// the configuration in force is what it was. The leader forgets what it knew of the
    /// servers that the change was to add, unless the configuration names one of them. It
    /// sends them nothing more, a stream to one of them ends, and a late answer finds nobody
    /// to count for.
    // D-245: a change whose new server is silent is given up.
    fn give_up_silent_change(&mut self) {
        let bound = SILENT_TIMEOUTS * self.config.election_ticks.1;
        let silent = self.change.as_ref().and_then(|change| {
            let mut silent = change.learners.iter();
            let added = silent.find(|(_, learner)| self.ticks - learner.heard >= bound);
            let added = added.map(|(&server, _)| server);
            added.or_else(|| self.needs_a_silent_voter(change, bound))
        });
        let Some(silent) = silent else {
            return;
        };
        if self
            .config
            .variants
            .contains(Variant::SilentServerHoldsTheChange)
        {
            return;
        }
        let Some(change) = self.change.take() else {
            return;
        };
        let members = self.membership.members();
        for to in change.learners.into_keys() {
            if members.contains(&to) {
                continue;
            }
            if self.progress.remove(&to).is_some_and(|p| p.installing) {
                self.outputs
                    .push(Output::Snapshot(SnapshotAction::Stop { to }));
            }
        }
        self.trace(TraceEvent::RaftChangeGivenUp {
            range: self.config.range,
            voters: change.new_voters.iter().map(|server| server.0).collect(),
            silent: silent.0,
            term: self.term,
        });
    }

    /// The first voter that this change keeps and that has given no answer without the re-seeded mark for `bound`, where the
    /// other new voters are no majority of them. It is silent, or it has no store, or nobody has told its store that its loss is
    /// settled. The joint entry waits for such a voter ([`Raft::is_taken_by_both`]), and while it waits the leader refuses every
    /// other change, also the one that replaces that voter.
    // D-317: each wait for a voter has an end.
    fn needs_a_silent_voter(&self, change: &Change, bound: u64) -> Option<ServerId> {
        let silent = |server: &ServerId| {
            let heard = change.kept.get(server);
            heard.is_some_and(|&heard| self.ticks - heard >= bound)
        };
        let new = &change.new_voters;
        let others: Vec<ServerId> = new.iter().copied().filter(|id| !silent(id)).collect();
        if !self.fences_each_store() || Configuration::of(new).has_majority(&others) {
            return None;
        }
        new.iter().copied().find(silent)
    }

    /// Whether a majority of the voters in force and one of the new voters can commit the joint entry of this change and elect
    /// a leader with it in their logs. Without both nobody can do either, and the entry is in the way for good. So the leader
    /// waits with it and goes on with the voters in force. It counts itself where it is a voter, and a follower that
    /// - has taken the no-op of the change. An older answer can be older than the loss of the store that gave it. One that has
    ///   answered from another store since has to have taken a newer entry ([`Raft::ask_for_a_newer_entry`]);
    /// - gives no mark, so that it votes. A store behind its committed fence counts for this leader and does not vote before it
    ///   has the word, and a later leader has to put a fence of its own behind it;
    /// - has been heard within two election timeouts. One that is silent may have lost its store since.
    ///
    /// A silent voter that the others can do without holds nothing up: of two that are gone each could otherwise hold up the
    /// replacement of the other.
    // D-317: a change goes in once those that vote have taken an entry newer than it.
    fn is_taken_by_both(&self, change: &Change) -> bool {
        let asks_nobody = Variant::AsksNobodyWhoStays;
        if !self.fences_each_store() || self.config.variants.contains(asks_nobody) {
            return true;
        }
        let has_taken = |id: &ServerId, progress: &Progress| {
            let entry = change.newer.get(id).copied().unwrap_or(change.noop);
            progress.matched >= entry && progress.unmarked && !self.is_silent(progress)
        };
        let followers = self.progress.iter().filter(|(id, p)| has_taken(id, p));
        let mut on: Vec<ServerId> = followers.map(|(&id, _)| id).collect();
        on.push(self.id);
        let joint = Configuration {
            voters: self.membership.voters.clone(),
            new_voters: Some(change.new_voters.clone()),
            ..Configuration::default()
        };
        joint.has_majority(&on)
    }

    /// Proposes the joint entry of the change under way, unless something holds it back. It
    /// waits for each learner to catch up, for the host's word where each is (D-223) and that each
    /// has applied the range's last merge ([`Raft::joins_past`]), for every open fence, and until a
    /// majority of both sets of voters has taken the change's no-op ([`Raft::is_taken_by_both`]).
    /// Whichever of them ends last brings the entry in: a learner's answer
    /// ([`Raft::note_learner_round`]), which the host's last word asks for once more
    /// ([`Raft::tell_address`], [`Raft::tell_merged`]), a voter's answer, or the commit of a fence
    /// ([`Raft::maybe_commit`]).
    ///
    /// The entry brings the new voters in force, and a fence that is still open then needs a
    /// majority of them too. Too few of them may count: the change can have fewer voters, or
    /// a server that arrives can lose its store. Then the group stops for good with every
    /// server up, though the voters in force could have settled the loss among themselves. So
    /// they do that first. It holds nothing up that could have gone on: the joint entry needs a
    /// majority of the same voters for its own commit.
    // D-231: the joint entry waits for every open fence.
    fn propose_joint(&mut self) {
        let Some(change) = &self.change else {
            return;
        };
        let beside = Variant::JointEntryBesideAnOpenFence;
        // D-276: the last look at the merge is a server's own word that it has applied it.
        let ready = |l: &Learner| l.caught_up && l.located && l.merged >= change.merge;
        if change.learners.values().all(ready)
            && (self.config.variants.contains(beside)
                || !self
                    .progress
                    .values()
                    .any(|progress| self.holds_a_change_up(progress)))
            && self.is_taken_by_both(change)
        {
            self.append_joint(change.new_voters.clone());
        }
    }

    /// Appends the joint entry `C_old,new` and replicates it: from here elections
    /// and commits need majorities of both voter sets, on this leader at once and
    /// on every server the entry reaches (thesis §4.3).
    ///
    /// The entry carries every address that this leader has of a voter of either set.
    fn append_joint(&mut self, new_voters: Vec<ServerId>) {
        // D-223: a configuration carries its voters' addresses.
        let known = self.change.take().map_or_else(
            || self.membership.addresses.clone(),
            |change| change.addresses,
        );
        let joint = Configuration {
            voters: self.membership.voters.clone(),
            new_voters: Some(new_voters),
            ..Configuration::default()
        };
        let entry = Entry {
            term: self.term,
            index: self.last_index() + 1,
            payload: Payload::Config(joint.with_addresses(&known)),
        };
        self.append_local(vec![entry]);
        for peer in self.replication_peers() {
            self.replicate(peer, false);
        }
        self.maybe_commit();
    }

    /// The catch-up of `from`, where it is a learner of the change under way.
    fn learner(&mut self, from: ServerId) -> Option<&mut Learner> {
        self.change.as_mut()?.learners.get_mut(&from)
    }

    /// Takes back what the catch-up of `from` came to, where it is a learner. Its first
    /// answer without the re-seeded mark starts it over ([`Raft::note_learner_round`]).
    // D-212: the joint entry waits for the word.
    fn take_back_catch_up(&mut self, from: ServerId) {
        if let Some(learner) = self.learner(from) {
            learner.caught_up = false;
            learner.target = None;
            // D-276: what the lost store had applied says nothing of the next one.
            learner.merged = 0;
        }
    }

    /// Advances the catch-up of learner `from`, whose answer without the re-seeded mark
    /// just acknowledged its log through `matched` (thesis §4.2.1). `matched` is that
    /// answer's own match index, not the leader's running `matched`, which an earlier
    /// answer, one from another store or an install may have raised (D-196). The round
    /// under way ends at an answer acknowledging its target — the change's no-op for the
    /// first round, the leader's last index when it started for a later one — a round
    /// shorter than the minimum election timeout ends the catch-up, and a longer one
    /// starts the next from this answer's match to the leader's current last index.
    /// Once every learner is caught up, the host has said where each is and no fence is open,
    /// the joint entry is proposed ([`Raft::propose_joint`]). A wait for the host's word ends
    /// in one round more ([`Raft::tell_address`]).
    ///
    /// The joint entry brings the new voters in force, and a fence that is open then needs
    /// a majority of them as well, which the learner is not in. Where a voter that stays is
    /// away there may be none, and the range would wait for that voter with no leader. In
    /// the log before the joint entry, the voters in force settle the loss among themselves.
    /// So a learner on a re-seeded store ends no round until this leader's fence is
    /// committed and the store has the word. The commit alone is not enough: a later leader
    /// knows of no fence, and would have to put one behind a store that still gives the mark,
    /// with the new voters in force (D-212).
    ///
    /// An answer without the mark may come late, from a store that has been lost since, and
    /// the leader cannot tell: incarnations have no order. So the first one after a mark only
    /// starts the catch-up over, behind a new no-op. Whoever acknowledges that no-op gave its
    /// answer after the last mark had arrived. It is the store that gave the mark, which has
    /// been told since, or a later one.
    fn note_learner_round(&mut self, from: ServerId, matched: Index) {
        let last = self.last_index();
        // D-212: a re-seeded follower counts behind a fence.
        let counts = self
            .progress
            .get(&from)
            .is_some_and(|progress| self.counts(progress));
        let ticks = self.ticks;
        let min = self.config.election_ticks.0;
        let range = self.config.range;
        let Some(change) = &mut self.change else {
            return;
        };
        // PROPOSED(D-069): the round's record, taken while the learner is
        // borrowed and traced once the borrow ends.
        let mut round = None;
        if let Some(learner) = change.learners.get_mut(&from)
            && !learner.caught_up
            && counts
        {
            let Some(target) = learner.target else {
                learner.round_start = ticks;
                learner.from_index = 0;
                learner.target = Some(last + 1);
                self.append_noop_for(from);
                return;
            };
            if matched >= target {
                let caught_up = ticks - learner.round_start < min;
                round = Some(TraceEvent::RaftLearnerRound {
                    range,
                    learner: from.0,
                    from_index: learner.from_index,
                    to_index: target,
                    ticks: ticks - learner.round_start,
                    caught_up,
                });
                learner.caught_up = caught_up;
                learner.from_index = matched;
                if !caught_up {
                    learner.round_start = ticks;
                    learner.target = Some(last);
                }
            }
        }
        if let Some(round) = round {
            self.trace(round);
        }
        // D-317: whoever answered, since a change can have waited for a voter too.
        self.propose_joint();
    }

    /// Takes the word that the entry `index` of `term` is committed ([`Input::Committed`]).
    // D-262
    fn on_committed(&mut self, index: Index, term: Term) {
        if self.role == Role::Leader || index <= self.commit || self.term_at(index) != Some(term) {
            return;
        }
        self.commit = index;
        self.trace(TraceEvent::RaftCommit {
            server: self.id.0,
            range: self.config.range,
            term: self.term,
            index,
        });
        self.outputs.push(Output::Apply { through: index });
    }

    /// What a leader's advancing commit index obliges of a change (thesis §4.3):
    /// once the joint entry is committed, propose `C_new`; once `C_new` is
    /// committed and this leader is not in it, step down. Both run on whichever
    /// leader holds the configuration when its commit index gets there, so a
    /// change survives the leader that started it. So do the addresses of the voters,
    /// which `C_new` takes from the joint entry.
    fn after_commit(&mut self) {
        if self.role != Role::Leader
            || self.membership_index == 0
            || self.commit < self.membership_index
        {
            return;
        }
        if let Some(new) = self.membership.new_voters.clone() {
            let entry = Entry {
                term: self.term,
                index: self.last_index() + 1,
                // D-223: a configuration carries its voters' addresses.
                payload: Payload::Config(
                    Configuration::of(&new).with_addresses(&self.membership.addresses),
                ),
            };
            self.append_local(vec![entry]);
            for peer in self.replication_peers() {
                self.replicate(peer, false);
            }
            self.maybe_commit();
        } else if !self.membership.is_voter(self.id) {
            self.become_follower(self.term, None);
        }
    }

    /// Sends `to` what it has not got, up to the batch and pipeline limits; with
    /// `heartbeat` an empty AppendEntries goes when there is nothing to send, which
    /// resets the follower's timer and carries the commit index. A follower whose
    /// `next` falls at or below the compacted prefix, or one designated
    /// snapshot-fed, is fed the snapshot instead (RAFT.md §1): the core asks the
    /// snapshot task to stream the last checkpoint, or to take one first.
    ///
    /// Once the fence behind a follower's loss is committed, every AppendEntries to it says
    /// that the loss is settled. [`Variant::ReseededToldAtOnce`] says it with the first one
    /// after the fence is appended.
    ///
    /// Every append is built here and carries [`Raft::floor`] as the time at which it was sent. The
    /// server puts its clock's reading there on the way out, where that is later.
    fn replicate(&mut self, to: ServerId, heartbeat: bool) {
        let has = |variant| self.config.variants.contains(variant);
        // D-297: this append leaves after every read that has come.
        let sent = if has(Variant::ReadMissesItsOwnRound) {
            0
        } else {
            self.floor
        };
        let at_once = has(Variant::ReseededToldAtOnce);
        let votes_again = self.config.votes_again();
        let last = self.last_index();
        let commit = self.commit;
        let term = self.term;
        let max_inflight = self.config.max_inflight;
        let Some(progress) = self.progress.get(&to) else {
            return;
        };
        // D-212: a re-seeded follower counts behind a fence.
        // D-315: and the store that it answers from holds the fence itself.
        let holds = |fence| {
            let early = has(Variant::WordBeforeTheStoreHoldsItsFence);
            !votes_again || early || progress.matched >= fence
        };
        let settled = self
            .fence_of(progress)
            .is_some_and(|fence| (at_once || commit >= fence) && holds(fence));
        // D-312: the word is for the store that this follower's last answer came from.
        let store = progress
            .incarnation
            .filter(|_| settled && self.config.names_stores)
            .map(Incarnation);
        let named = |message: Message| match store {
            Some(store) => message.for_store(store, votes_again),
            None => message,
        };
        if progress.installing || self.waits_for_a_copy(progress) {
            // D-301: a copy is taken when one has to be sent. The log is cut in a tick, so an answer
            // that came since the last one is of a follower that is there and needs the copy. One that
            // fell silent just before the cut asks for nothing until it is back.
            let on_demand = self.config.copies_on_demand;
            let none_to_send =
                on_demand && (progress.quiet_ticks > 0 || has(Variant::CutsAndHasNothingToSend));
            if !progress.installing && (!on_demand || self.is_there(progress)) {
                let there = if on_demand {
                    self.copy.filter(|&(index, _)| index >= self.snap_index)
                } else {
                    self.taken
                };
                match there {
                    Some((index, snap_term)) => {
                        if let Some(progress) = self.progress.get_mut(&to) {
                            progress.installing = true;
                            progress.streamed = index;
                        }
                        self.outputs.push(Output::Snapshot(SnapshotAction::Install {
                            to,
                            index,
                            term: snap_term,
                        }));
                    }
                    None if !self.take_pending && self.applied > 0 && !none_to_send => {
                        self.take_pending = true;
                        self.outputs.push(Output::Snapshot(SnapshotAction::Take));
                    }
                    None => {}
                }
            }
            if heartbeat {
                // The follower's timer and the leader's check quorum still need
                // the round trip while the snapshot task works.
                let message = Message::AppendEntries {
                    term,
                    prev_index: last,
                    prev_term: self.last_term(),
                    entries: Vec::new(),
                    commit,
                    sent,
                    settled,
                };
                self.send(to, named(message));
            }
            return;
        }
        let mut next = progress.next;
        let mut inflight = progress.inflight.clone();
        let probing = progress.probe.is_some();
        let limit = if probing { 1 } else { max_inflight };
        let mut sends = Vec::new();
        while inflight.len() < limit && next <= last {
            let end = self.end_of_append(next);
            let at = (next - self.snap_index) as usize - 1;
            let entries: Vec<Entry> = self.log[at..at + (end - next) as usize + 1].to_vec();
            sends.push(Message::AppendEntries {
                term,
                prev_index: next - 1,
                prev_term: self.term_at(next - 1).unwrap_or(0),
                entries,
                commit,
                sent,
                settled,
            });
            inflight.push_back(end);
            next = end + 1;
        }
        if sends.is_empty() && heartbeat {
            // D-301: a heartbeat to a follower that is probed asks for the same entry again. One for
            // the log's end would take the probe's place, and a follower whose answers need longer
            // than the time between heartbeats would never be heard on the entry at the log's start.
            let probe = progress.probe.filter(|_| self.config.copies_on_demand);
            let prev = probe.map_or(next - 1, |probe| probe.max(self.snap_index));
            sends.push(Message::AppendEntries {
                term,
                prev_index: prev,
                prev_term: self.term_at(prev).unwrap_or(0),
                entries: Vec::new(),
                commit,
                sent,
                settled,
            });
        }
        if let Some(progress) = self.progress.get_mut(&to) {
            if probing {
                // The probe is the first message sent, at what `next` was.
                if let Some(Message::AppendEntries { prev_index, .. }) = sends.first() {
                    progress.probe = Some(*prev_index);
                }
            }
            progress.next = next;
            progress.inflight = inflight;
        }
        for message in sends {
            self.send(to, named(message));
        }
    }

    /// The last entry of an append whose first one is at `first`: as many as
    /// [`max_batch`](RaftConfig::max_batch) and [`max_append_bytes`](RaftConfig::max_append_bytes) let
    /// through, and that one in any case.
    // D-329: an append is cut by its bytes too.
    fn end_of_append(&self, first: Index) -> Index {
        let by_count = self
            .last_index()
            .min(first + self.config.max_batch as Index - 1);
        if self.config.variants.contains(Variant::AppendCutByCount) {
            return by_count;
        }
        let before = self.held_through(first - 1);
        let fits = |&end: &Index| self.held_through(end) - before <= self.config.max_append_bytes;
        (first + 1..=by_count)
            .take_while(fits)
            .last()
            .unwrap_or(first)
    }

    /// The election restriction (§5.4.1): the candidate's log is at least as up to
    /// date as ours, last terms first, then length. The buggy variant compares
    /// lengths first.
    fn log_up_to_date(&self, last_index: Index, last_term: Term) -> bool {
        let (mine_index, mine_term) = (self.last_index(), self.last_term());
        if self
            .config
            .variants
            .contains(Variant::IndexFirstElectionRestriction)
        {
            last_index > mine_index || (last_index == mine_index && last_term >= mine_term)
        } else {
            last_term > mine_term || (last_term == mine_term && last_index >= mine_index)
        }
    }

    /// Whether this server has heard from a leader within its minimum election
    /// timeout, can have heard from one before it started, or is one: the test behind
    /// pre-votes, the promise behind leases, and the two rules below that keep a vote
    /// request and an answer from lifting it (RAFT.md §1).
    fn heard_from_leader(&self) -> bool {
        self.role == Role::Leader
            || self.ticks < self.promised_until
            || (self.leader.is_some() && self.election_elapsed < self.config.election_ticks.0)
    }

    fn on_message(&mut self, from: ServerId, message: Message, now: u64) {
        if self.config.variants.contains(Variant::ResetTimerOnAnyRpc) {
            self.election_elapsed = 0;
        }
        // D-312: no server gives its core this one. One that did would have looked at no number, so it is
        // taken without its word.
        let message = match message {
            Message::SettledAppend { .. } => message.with_the_word(false),
            other => other,
        };
        let term = message.term();
        // A vote request while this server has heard from its leader is ignored,
        // term and all (RAFT.md §1, thesis §6.4.1): it promised its leader as much,
        // which is what a lease read rests on, and with pre-vote a candidate that
        // reached a real election already has a majority that has not heard. So it is
        // for one minimum election timeout from a start, before which it can have
        // promised a leader it no longer knows (D-215).
        if matches!(
            message,
            Message::RequestVote {
                transfer: false,
                ..
            }
        ) && self.heard_from_leader()
        {
            self.trace(TraceEvent::RaftVote {
                server: self.id.0,
                range: self.config.range,
                term,
                candidate: from.0,
                granted: false,
                pre: false,
            });
            return;
        }
        // An answer in a later term is ignored in the same way. It answers what this server
        // asked in an earlier term, as a candidate or a leader, and nothing here waits for it.
        // With its term the follower would forget its leader and vote for anyone. The leader
        // needs no word of the term from here: the server that is in it answers the leader's
        // own messages, and then the lease goes with the office.
        // D-215: no answer lifts a promise.
        let answer = matches!(
            message,
            Message::RequestVoteResponse { .. }
                | Message::AppendEntriesResponse { .. }
                | Message::InstallSnapshotResponse { .. }
        );
        if answer
            && term > self.term
            && self.role == Role::Follower
            && self.heard_from_leader()
            && !self
                .config
                .variants
                .contains(Variant::PromiseForgottenAtAnswer)
        {
            return;
        }
        // The term rule first (moirae rule 1), except for pre-votes, which carry a
        // term nobody has started, and their responses.
        match &message {
            Message::PreVote { .. } | Message::PreVoteResponse { .. } => {}
            _ => {
                if term > self.term {
                    let leader = matches!(message, Message::AppendEntries { .. }).then_some(from);
                    let led = self.role == Role::Leader;
                    self.become_follower(term, leader);
                    // An answer in a newer term means that some server has stood in that term,
                    // and the sender may have voted for it. So that server gets the time that
                    // an election takes: the timer of a leader ran out long ago. A vote request
                    // is another thing. If this server grants it, the vote starts the timer. If
                    // it refuses, its own log is the better one, and the range may need it at
                    // once.
                    // D-219: a leader that an answer deposes waits an election timeout.
                    if led
                        && !matches!(message, Message::RequestVote { .. })
                        && !self
                            .config
                            .variants
                            .contains(Variant::DeposedLeaderStandsAtOnce)
                    {
                        self.election_elapsed = 0;
                    }
                } else if term < self.term {
                    // Stale: a request gets our term back so the sender steps down;
                    // a response is ignored (moirae rule 6).
                    match message {
                        Message::RequestVote { asker, .. } => {
                            self.send(
                                from,
                                Message::RequestVoteResponse {
                                    term: self.term,
                                    granted: false,
                                    asker,
                                },
                            );
                        }
                        Message::AppendEntries {
                            prev_index, sent, ..
                        } => {
                            let echo = if self.silenced() { 0 } else { sent };
                            self.send(
                                from,
                                Message::AppendEntriesResponse {
                                    term: self.term,
                                    success: false,
                                    prev_index,
                                    match_index: 0,
                                    // Nowhere to resume from: see `answers_an_earlier_term`.
                                    hint: 0,
                                    echo,
                                    local: 0,
                                    incarnation: 0,
                                    refused: self.refused(),
                                    reseeded: self.marked(),
                                },
                            );
                        }
                        _ => {}
                    }
                    return;
                }
            }
        }
        // The term rule passes this answer, since the follower refused the append in the present
        // term. But the append is from an earlier office of this server, so the answer is no
        // promise to the present one, no confirmation of a read and no word of the log, and its
        // echo is of a clock that may have ended with its process.
        // D-215: a leader takes nothing from an answer to an append of an earlier term.
        if message.answers_an_earlier_term()
            && !self
                .config
                .variants
                .contains(Variant::AnswerToAnEarlierTermCounts)
        {
            return;
        }
        match message {
            Message::PreVote {
                term,
                last_index,
                last_term,
            } => self.on_pre_vote(from, term, last_index, last_term),
            Message::PreVoteResponse { term, granted } => {
                self.on_pre_vote_response(from, term, granted)
            }
            Message::RequestVote {
                last_index,
                last_term,
                asker,
                ..
            } => self.on_request_vote(from, last_index, last_term, asker),
            Message::TimeoutNow { .. } => self.on_timeout_now(from),
            // D-312: an AppendEntries was made of it above.
            Message::SettledAppend { .. } => {}
            Message::RequestVoteResponse { granted, .. } => {
                self.on_request_vote_response(from, granted)
            }
            Message::AppendEntries {
                prev_index,
                prev_term,
                entries,
                commit,
                sent,
                settled,
                ..
            } => {
                if settled {
                    self.on_settled();
                }
                self.on_append_entries(from, prev_index, prev_term, entries, commit, sent);
            }
            Message::AppendEntriesResponse {
                success,
                prev_index,
                match_index,
                hint,
                echo,
                local,
                incarnation,
                refused,
                reseeded,
                ..
            } => self.on_append_entries_response(
                from,
                Ack {
                    success,
                    prev_index,
                    match_index,
                    hint,
                    echo,
                    local,
                    incarnation,
                    refused,
                    reseeded,
                    now,
                },
            ),
            // Snapshot streaming is the snapshot task's (RAFT.md §3): the server
            // routes these to it before the core sees them.
            Message::InstallSnapshot { .. } | Message::InstallSnapshotResponse { .. } => {}
        }
    }

    /// Whether D-035's quarantine refuses this replica a vote or a pre-vote: it does
    /// on every re-seeded replica, but for the one range a known-buggy variant names.
    // D-119: the hold clauses ask the system ranges too.
    fn quarantine_refuses_votes(&self) -> bool {
        let votes_anyway = match self.config.range {
            0 => self
                .config
                .variants
                .contains(Variant::ReseededRootReplicaVotes),
            1 => self
                .config
                .variants
                .contains(Variant::ReseededMetaReplicaVotes),
            _ => false,
        };
        self.silenced() && !votes_anyway
    }

    /// Whether this replica grants nobody a vote or a pre-vote: a quarantined one (D-035), and one
    /// that stands still before an entry which it cannot apply ([`Input::Stalled`]). The second has
    /// lost nothing, and its vote would be a true one. But it answers appends as a server without a
    /// log, and one that also votes would elect leaders that cannot commit with it.
    // D-276
    fn refuses_votes(&self) -> bool {
        self.stalled || self.quarantine_refuses_votes()
    }

    /// A pre-vote is granted only by a server that has not heard from a leader within
    /// its minimum election timeout and whose log the candidate's is at least as up
    /// to date as; it changes nothing here.
    fn on_pre_vote(&mut self, from: ServerId, term: Term, last_index: Index, last_term: Term) {
        let granted = !self.refuses_votes()
            && term > self.term
            && !self.heard_from_leader()
            && self.log_up_to_date(last_index, last_term);
        self.trace(TraceEvent::RaftVote {
            server: self.id.0,
            range: self.config.range,
            term,
            candidate: from.0,
            granted,
            pre: true,
        });
        self.send(
            from,
            Message::PreVoteResponse {
                term: if granted { term } else { self.term },
                granted,
            },
        );
    }

    fn on_pre_vote_response(&mut self, from: ServerId, term: Term, granted: bool) {
        if self.role != Role::PreCandidate {
            return;
        }
        if !granted {
            if term > self.term {
                self.become_follower(term, None);
            }
            return;
        }
        if term != self.term + 1 {
            return;
        }
        if !self.granted.contains(&from) {
            self.granted.push(from);
        }
        if self.counting_majority(&self.granted) {
            self.become_candidate();
        }
    }

    /// Figure 2's RequestVote handler: one vote per term, only for a log at least as
    /// up to date; the vote is persisted before the response leaves, and granting it
    /// resets the election timer (moirae rule 5).
    fn on_request_vote(
        &mut self,
        from: ServerId,
        last_index: Index,
        last_term: Term,
        asker: Option<Incarnation>,
    ) {
        let granted = !self.refuses_votes()
            && self.vote.is_none_or(|v| v == from)
            && self.log_up_to_date(last_index, last_term);
        if granted {
            if self.vote != Some(from) {
                self.vote = Some(from);
                self.hard_state_changed = true;
            }
            self.reset_election_timer();
        }
        self.trace(TraceEvent::RaftVote {
            server: self.id.0,
            range: self.config.range,
            term: self.term,
            candidate: from.0,
            granted,
            pre: false,
        });
        self.send(
            from,
            Message::RequestVoteResponse {
                term: self.term,
                granted,
                asker,
            },
        );
    }

    fn on_request_vote_response(&mut self, from: ServerId, granted: bool) {
        if self.role != Role::Candidate || !granted {
            return;
        }
        if !self.granted.contains(&from) {
            self.granted.push(from);
        }
        if self.counting_majority(&self.granted) {
            self.become_leader();
        }
    }

    /// Takes the word that this store's loss is settled, from an AppendEntries of this
    /// replica's own term: a stale one has been answered before this, and a newer one has
    /// raised the term. The word goes with the quarantine mark in the step's persist, which
    /// holds the term too, and the answers of this step carry the mark no more. Only a
    /// replica that marks its answers takes it. It believes the word whether or not the
    /// entries beside it fit its log, since the word speaks of a vote and not of the log.
    // D-212: a re-seeded follower counts behind a fence.
    fn on_settled(&mut self) {
        // Two leaders of one term cannot exist; a message saying so is ignored, word and
        // all.
        if self.role == Role::Leader || !self.marked() {
            return;
        }
        self.settled = true;
        self.settled_changed = true;
        self.trace(TraceEvent::RaftReseedSettled {
            server: self.id.0,
            range: self.config.range,
            term: self.term,
        });
        // D-315: a word that says less is not heard where a store votes again (`Message::heard_by`).
        if self.config.votes_again() {
            self.votes_again = Some(self.last_index());
            self.trace(TraceEvent::RaftVotesAgain {
                server: self.id.0,
                range: self.config.range,
                term: self.term,
                last_index: self.last_index(),
                restored: false,
            });
        }
    }

    /// Figure 2's AppendEntries handler. The leader of our term resets the timer even
    /// when the consistency check fails (moirae rule 5). Entries already present with
    /// the same term are kept; the first conflict truncates from there (rule 3), the
    /// buggy variant from the previous index always. The response carries the index
    /// matched by this request (deviation D1) and, on a rejection, where to resume.
    fn on_append_entries(
        &mut self,
        from: ServerId,
        prev_index: Index,
        prev_term: Term,
        entries: Vec<Entry>,
        leader_commit: Index,
        sent: u64,
    ) {
        if self.role == Role::Leader {
            // Two leaders of one term cannot exist; a message saying so is ignored.
            return;
        }
        if self.role != Role::Follower {
            self.become_follower(self.term, Some(from));
        }
        self.leader = Some(from);
        self.hurry = false;
        self.election_elapsed = 0;
        // D-276: a replica that waits for a snapshot answers as a placeholder does (SHARD.md §5).
        // Its log stays as it is, and so does its commit index.
        if self.stalled {
            self.send(
                from,
                Message::AppendEntriesResponse {
                    term: self.term,
                    success: false,
                    prev_index,
                    match_index: 0,
                    hint: 1,
                    echo: 0,
                    local: 0,
                    incarnation: NO_STORE,
                    refused: true,
                    reseeded: self.marked(),
                },
            );
            return;
        }
        // The promise a response makes runs from `sent`; a quarantined server makes
        // none, so it echoes 0 and no lease is ever measured from it (RAFT.md §3).
        let echo = if self.silenced() { 0 } else { sent };
        // The response always carries the request's own previous index, so the
        // leader can tell an answer to its outstanding probe from a stale one.
        let request_prev = prev_index;
        // The last included entry still has a term. A batch that reaches it must
        // agree there before the follower can acknowledge it or append its suffix.
        let (prev_index, consistent, entries) = if prev_index < self.snap_index {
            if (entries.len() as Index) < self.snap_index - prev_index {
                let end = prev_index + entries.len() as Index;
                self.send(
                    from,
                    Message::AppendEntriesResponse {
                        term: self.term,
                        success: true,
                        prev_index: request_prev,
                        match_index: end,
                        hint: 0,
                        echo,
                        local: 0,
                        incarnation: 0,
                        refused: false,
                        reseeded: self.marked(),
                    },
                );
                return;
            }
            let mut entries = entries.into_iter();
            let consistent = entries
                .find(|e| e.index >= self.snap_index)
                .is_some_and(|e| e.index == self.snap_index && e.term == self.snap_term);
            (self.snap_index, consistent, entries.collect())
        } else {
            (
                prev_index,
                self.term_at(prev_index) == Some(prev_term),
                entries,
            )
        };
        if !consistent {
            let hint = match self.term_at(prev_index) {
                None => self.last_index() + 1,
                Some(conflicting) => {
                    // The first index of the conflicting term, so the leader skips
                    // it; the walk stops at the compacted prefix, whose entries
                    // cannot conflict.
                    let mut first = prev_index;
                    while first > self.snap_index + 1
                        && self.term_at(first - 1) == Some(conflicting)
                    {
                        first -= 1;
                    }
                    first.max(1)
                }
            };
            self.send(
                from,
                Message::AppendEntriesResponse {
                    term: self.term,
                    success: false,
                    prev_index: request_prev,
                    match_index: 0,
                    hint,
                    echo,
                    local: 0,
                    incarnation: 0,
                    refused: self.refused(),
                    reseeded: self.marked(),
                },
            );
            return;
        }
        if self
            .config
            .variants
            .contains(Variant::TruncateOnEveryAppend)
            && !entries.is_empty()
        {
            self.truncate(prev_index + 1);
        }
        let entries_len = entries.len() as Index;
        let mut to_append = Vec::new();
        for entry in entries {
            match self.term_at(entry.index) {
                Some(t) if t == entry.term => {}
                Some(_) => {
                    self.truncate(entry.index);
                    to_append.push(entry);
                }
                None => to_append.push(entry),
            }
        }
        // Deviation D1: every entry the request carried is now in the log, matched
        // or appended, so the match is the request's last index.
        let matched = prev_index + entries_len;
        if !to_append.is_empty() {
            self.append_local(to_append);
        }
        // The commit index follows the leader's, up to what this request confirmed.
        let new_commit = leader_commit.min(matched.max(self.commit));
        if new_commit > self.commit {
            self.commit = new_commit;
            self.trace(TraceEvent::RaftCommit {
                server: self.id.0,
                range: self.config.range,
                term: self.term,
                index: new_commit,
            });
            self.outputs.push(Output::Apply {
                through: new_commit,
            });
        }
        self.send(
            from,
            Message::AppendEntriesResponse {
                term: self.term,
                success: true,
                prev_index: request_prev,
                match_index: matched,
                hint: 0,
                echo,
                local: 0,
                incarnation: 0,
                refused: false,
                reseeded: self.marked(),
            },
        );
    }

    /// A success moves the follower's match forward and resumes the pipeline; a
    /// rejection moves `next` back to the hint and probes with one message at a
    /// time. While probing, only a rejection of the outstanding probe counts: the
    /// pipeline's other messages are rejected too, each carrying an older
    /// `prev_index`, and acting on each would restart the probe as many times. Any answer
    /// says that this server was leader still, so the reads that it confirms are served
    /// whichever of these it is.
    fn on_append_entries_response(&mut self, from: ServerId, ack: Ack) {
        if self.role != Role::Leader {
            return;
        }
        let Ack {
            success,
            prev_index,
            match_index,
            hint,
            echo,
            local,
            incarnation,
            refused,
            reseeded,
            now,
        } = ack;
        // D-251
        if success && self.beyond_the_log(from, match_index) {
            return;
        }
        // An answer from a store other than the one recorded: what was known of
        // the follower's log is forgotten first, and the answer then processed
        // as usual — a rejection's hint is where the rebuilt log ends, and the
        // probe resumes from there rather than from the stale match.
        // D-042: store incarnations.
        let last = self.last_index();
        let reset = self.note_incarnation(from, incarnation);
        self.heard_of(from);
        // D-212: the store that answers was built by a re-seed, and nobody has told it that
        // its loss is settled. The fence comes before anything of the answer is counted, so
        // nothing it says counts before the fence is committed. The leader before D-212 does
        // not look at the mark.
        let reseeded = reseeded && !self.config.variants.contains(Variant::ReseededCountsAtOnce);
        if let Some(progress) = self.progress.get_mut(&from) {
            progress.unmarked = !reseeded;
        }
        let ticks = self.ticks;
        if reseeded {
            self.take_back_catch_up(from);
            self.fence(from);
        } else if let Some(heard) = self.change.as_mut().and_then(|c| c.kept.get_mut(&from)) {
            // D-317
            *heard = ticks;
        }
        // D-317: behind the fence of this answer, which is newer than it too.
        if reset {
            self.ask_for_a_newer_entry(from, last);
        }
        let Some(progress) = self.progress.get_mut(&from) else {
            return;
        };
        // Any answer in this term is a sign of life for check quorum and a promise
        // for the lease, whether the entries fit or not: the follower reset its
        // timer on the request either way (moirae rule 5). An echo of zero is a
        // quarantined follower's (RAFT.md §3): a sign of life, never a promise and
        // never a read's confirmation, since it grants votes to nobody and a vote
        // majority need not cross it: such a follower commits and keeps the leader in
        // office once its fence is committed (D-212), and cannot confirm a read for it, so
        // the latest answer is kept (D-129). A rejection *carrying the refused mark* is a
        // refused server's, one that holds nothing of this log: a sign of life that
        // check quorum counts only beside re-seed progress in the same window. A
        // quarantined follower that holds the log answers without that mark and
        // counts as any follower does, behind its fence.
        //
        // The key was `incarnation == 0` — "answered from no store" — until
        // PROPOSED D-087. That is true of the one-group server's store-less re-seed
        // loop and of nothing on the node, which rebuilds every range's store, each
        // with an incarnation of its own, before any replica answers: the rule had
        // no site there. `incarnation` says *which* store answered (D-042) and the
        // mark says whether there is anything in it to commit with; they were one
        // field doing two jobs, and the node separated them.
        // D-049: a refused follower counts for check quorum only while its re-seed
        // stream progresses.
        // PROPOSED(D-087): D-049's rule keyed on a refused mark the answer carries.
        if !success && refused {
            progress.refused_answered = true;
        } else {
            progress.active = true;
        }
        progress.quiet_ticks = 0;
        progress.given_up = false;
        // D-129: a leader refuses a read it can never confirm.
        progress.echoed_zero = echo == 0;
        if echo != 0 {
            progress.promise = progress.promise.max(Some(echo));
            if let Some(moved) = progress.guard.observe(&self.config, now, echo, local) {
                self.trace(TraceEvent::RaftLeaseRevoked {
                    server: self.id.0,
                    range: self.config.range,
                    follower: from.0,
                    offset_moved: moved,
                });
            }
            // A read-index round: an acknowledgement of a request sent at or after the
            // read's arrival, by this server's clock, says it was still leader then.
            for read in &mut self.reads {
                if !read.confirmed && echo >= read.at && !read.acks.contains(&from) {
                    read.acks.push(from);
                }
            }
        }
        // D-129: after this answer's acknowledgement is on the reads it
        // confirms, so a read it just made confirmable is not dropped.
        self.note_reads_confirmable(from);
        let Some(progress) = self.progress.get_mut(&from) else {
            return;
        };
        if success {
            // Monotone: a stale or duplicated response proposes only what was passed.
            let before = progress.matched;
            progress.matched = progress.matched.max(match_index);
            progress.needs_snapshot = false;
            while progress
                .inflight
                .front()
                .is_some_and(|&end| end <= progress.matched)
            {
                progress.inflight.pop_front();
            }
            progress.next = progress.next.max(progress.matched + 1);
            progress.probe = None;
            let matched = progress.matched;
            let caught_up = matched == self.last_index();
            // PROPOSED(D-069): the first rise of `matched` under the incarnation
            // this answer carried, recorded just above by `note_incarnation`.
            self.note_match_started(from, before);
            // D-196: a learner's round is judged on what this answer itself
            // acknowledged, not on `matched`, which an answer from before a reset
            // to fresh progress can have raised.
            // D-212: and only on an answer without the mark.
            if !reseeded {
                self.note_learner_round(from, match_index);
            }
            self.maybe_commit();
            self.maybe_compact();
            self.serve_reads();
            // What came before this can have appended an entry of the leader's own: the joint
            // entry, or `C_new`. The other server needs that one too before it can win.
            // D-250: a leader takes no new write while it hands over. As found it went by the
            // answer alone.
            let as_found = Variant::WritesDuringAHandOver;
            let caught_up = if self.config.variants.contains(as_found) {
                caught_up
            } else {
                matched == self.last_index()
            };
            if self.transferee == Some(from) && caught_up {
                self.send_timeout_now(from);
            }
        } else {
            // A rejection of an append at index 1 is a server with no log at all
            // asking to be re-seeded (RAFT.md §3): index 0 is consistent with any
            // log, so no follower with one rejects it. It no longer blocks
            // compaction and is fed the snapshot.
            if prev_index == 0 {
                progress.needs_snapshot = true;
            }
            // D-231: before the answer to an older probe is left, which confirms a read too.
            let waits = Variant::ConfirmedReadWaitsForSuccess;
            if !self.config.variants.contains(waits) {
                self.serve_reads();
            }
            let Some(progress) = self.progress.get_mut(&from) else {
                return;
            };
            if progress.probe.is_some_and(|probe| probe != prev_index) {
                // D-301: a follower that waits for a copy is sent no probe. What it answers to a
                // heartbeat says that it is there, and that is what a copy is taken at.
                let waits = |progress: &Progress| self.waits_for_a_copy(progress);
                if self.config.copies_on_demand && self.progress.get(&from).is_some_and(waits) {
                    self.replicate(from, false);
                }
                return;
            }
            // D-301: this can be of a heartbeat from before the copy, see `Progress::settles`.
            if self.config.copies_on_demand && progress.settles > 0 && progress.probe.is_none() {
                return;
            }
            progress.next = hint.max(1).max(progress.matched + 1);
            // D-301: the hint is the first index of the whole term that conflicts. A log that is cut
            // often can start behind that index though the follower lacks no more than the last entry.
            // So it is asked for the entry at the log's start before it is fed a copy. Only one that
            // has another entry there, or none, can go on by a copy alone.
            let before = progress.next <= self.snap_index && prev_index > self.snap_index;
            if self.config.copies_on_demand && before {
                progress.next = self.snap_index + 1;
            }
            progress.probe = Some(progress.next - 1);
            progress.inflight.clear();
        }
        // After a reset the next index sits at the leader's end, where a
        // successful answer leaves nothing to send: an empty probe goes at once,
        // as a heartbeat would, so the rebuilt log is found within a round trip
        // rather than at the next heartbeat tick (D-042).
        self.replicate(from, reset);
    }

    /// Advances the commit index as far as a majority holds the entries
    /// ([`Raft::commit_once`]). A commit that reaches the fence of a re-seeded follower
    /// makes that follower countable, and what it holds past the fence may be on a majority
    /// now, so it is counted once more, for as long as a commit passes a fence. A change that
    /// waited for that fence alone proposes its joint entry here (D-231).
    // D-212: a re-seeded follower counts behind a fence.
    fn maybe_commit(&mut self) {
        loop {
            let before = self.commit;
            self.commit_once();
            let passed = |progress: &Progress| {
                self.fence_of(progress)
                    .is_some_and(|fence| before < fence && fence <= self.commit)
            };
            if self.role != Role::Leader || !self.progress.values().any(passed) {
                return;
            }
            self.propose_joint();
        }
    }

    /// Advances the commit index to the highest entry of the current term on a
    /// majority (§5.4.2), of both voter sets while joint (thesis §4.3); the buggy
    /// variants count entries of any term, or one merged majority. A leader that
    /// is not a voter of the configuration in force contributes nothing to the
    /// count, since [`Configuration::has_majority`] only counts members of each
    /// set: a leader outside `C_new` does not count itself for the majorities
    /// that commit it (thesis §4.3). A follower whose fence is not committed is not
    /// counted ([`Raft::counts`]).
    fn commit_once(&mut self) {
        let last = self.last_index();
        let mut index = last;
        while index > self.commit {
            let term_ok = self
                .config
                .variants
                .contains(Variant::CountOlderTermForCommit)
                || self.term_at(index) == Some(self.term);
            if term_ok {
                let mut on: Vec<ServerId> = self
                    .progress
                    .iter()
                    .filter(|(_, p)| p.matched >= index && self.counts(p))
                    .map(|(&s, _)| s)
                    .collect();
                on.push(self.id);
                if self.counting_majority(&on) {
                    self.commit = index;
                    self.trace(TraceEvent::RaftCommit {
                        server: self.id.0,
                        range: self.config.range,
                        term: self.term,
                        index,
                    });
                    self.outputs.push(Output::Apply { through: index });
                    self.after_commit();
                    return;
                }
            }
            index -= 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{RaftConfig, Variant, Variants};

    /// Every variant owns a bit of its own, and `Correct` owns none: the set is
    /// exactly as expressive as the vocabulary (D-045).
    #[test]
    fn every_bug_has_its_own_bit_and_correct_has_none() {
        assert_eq!(Variant::Correct.bit(), 0);
        let mut seen = 0u64;
        for &variant in Variant::BUGS {
            let bit = variant.bit();
            assert_ne!(bit, 0, "{variant:?} owns no bit");
            assert_eq!(bit.count_ones(), 1, "{variant:?} owns more than one bit");
            assert_eq!(
                seen & bit,
                0,
                "{variant:?} shares a bit with another variant"
            );
            seen |= bit;
        }
        assert_eq!(seen.count_ones() as usize, Variant::BUGS.len());
    }

    /// A set holds what was put in it and nothing else, whichever way it was
    /// built, and a single variant converts.
    #[test]
    fn a_set_holds_what_was_put_in_it() {
        let all = Variants::of(Variant::BUGS);
        for &variant in Variant::BUGS {
            let one = Variants::from(variant);
            assert!(one.contains(variant));
            assert_eq!(one.len(), 1);
            assert!(!one.is_correct());
            assert!(all.contains(variant));
            for &other in Variant::BUGS {
                assert_eq!(one.contains(other), other == variant);
            }
            assert_eq!(Variants::correct().with(variant), one);
        }
        assert_eq!(all.len() as usize, Variant::BUGS.len());
        assert_eq!(all.iter().collect::<Vec<_>>(), Variant::BUGS.to_vec());
    }

    /// The empty set is the correct server, and `Variant::Correct` puts nothing
    /// in a set — so asking a set whether it contains `Correct` asks whether it
    /// is empty.
    #[test]
    fn the_empty_set_is_the_correct_server() {
        let correct = Variants::default();
        assert_eq!(correct, Variants::correct());
        assert_eq!(correct, Variants::of(&[]));
        assert_eq!(correct, Variants::of(&[Variant::Correct]));
        assert_eq!(correct, Variants::from(Variant::Correct));
        assert!(correct.is_correct());
        assert!(correct.is_empty());
        assert_eq!(correct.len(), 0);
        assert!(correct.contains(Variant::Correct));
        assert_eq!(correct.iter().count(), 0);
        assert_eq!(RaftConfig::default().variants, correct);

        let one = Variants::from(Variant::NoPreVote);
        assert!(!one.contains(Variant::Correct));
    }

    /// Idempotent and order-free, as a set is: the same bugs in any order and
    /// any number of times are the same set.
    #[test]
    fn a_set_is_a_set() {
        let pair = Variants::of(&[Variant::IgnoreIncarnation, Variant::SharedSnapshotDir]);
        assert_eq!(
            pair,
            Variants::of(&[Variant::SharedSnapshotDir, Variant::IgnoreIncarnation])
        );
        assert_eq!(
            pair,
            Variants::of(&[
                Variant::IgnoreIncarnation,
                Variant::IgnoreIncarnation,
                Variant::SharedSnapshotDir,
            ])
        );
        assert_eq!(pair.with(Variant::IgnoreIncarnation), pair);
        assert_eq!(pair.len(), 2);
    }

    /// The rate lines print it, so it reads (D-045).
    #[test]
    fn the_debug_reads() {
        assert_eq!(format!("{:?}", Variants::correct()), "Correct");
        assert_eq!(
            format!("{:?}", Variants::from(Variant::SharedSnapshotDir)),
            "{SharedSnapshotDir}"
        );
        assert_eq!(
            format!(
                "{:?}",
                Variants::of(&[Variant::SharedSnapshotDir, Variant::IgnoreIncarnation])
            ),
            "{IgnoreIncarnation, SharedSnapshotDir}"
        );
    }
}

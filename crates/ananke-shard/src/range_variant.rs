//! The range layer's known-buggy variants (SHARD.md §10, §13 Q37; CONTRIBUTING.md's pair rule).
//!
//! A node is configured with three sets of known bugs, one per layer, and each is read
//! only by the layer whose rule its members break:
//!
//! - [`ananke_raft::core::Variants`], the Raft core's, which Phase 3 leaves unchanged:
//!   Phase 2's variants, re-asserted on the node with the bits they had (Q37).
//! - [`NodeVariants`](crate::variant::NodeVariants), the node's (SHARD.md §4): Q41's
//!   round, the wire, the `snapshot` and `apply` tasks, Q15's whole-node refusal and
//!   the node's start. None of them is one of §10's.
//! - [`RangeVariants`], this module's: the range layer's, whose rules are §1 to §7's
//!   — descriptors, routing, the meta range, range ids, split, and in later stages
//!   merge, moves and the rebalancer. `ananke-raft` never names a range (Q40), so
//!   these could not live in its set, and they are not the node's.
//!
//! A member is one of two kinds, and [`RangeVariant::in_section_10`] says which by an
//! exhaustive match, so a variant added later does not compile until it has been
//! classified as well as given a bit:
//!
//! - **One of §10's twenty-eight**, the variants SHARD.md tables, each breaking one
//!   rule with a reference, built by the stage §12 assigns it. Twenty-one are built:
//!   [`RangeVariant::TrustStaleDescriptor`], [`RangeVariant::ApplyIgnoresSpan`] and
//!   [`RangeVariant::ClientIgnoresMismatch`] (routing, D-097),
//!   [`RangeVariant::ReadCheckAtReceiptOnly`] (routing, D-131),
//!   [`RangeVariant::MetaOverwritesByArrival`] (the meta range, D-098),
//!   [`RangeVariant::IdBlockResumed`] (range ids, D-099),
//!   [`RangeVariant::UninitialisedReplicaVotes`] (placeholders, D-109) and
//!   [`RangeVariant::PlaceholderAcknowledges`] (the same, D-170),
//!   [`RangeVariant::SnapshotOverlapsReplica`] (the overlap rule, D-110),
//!   [`RangeVariant::RemoveBeforeCaughtUp`] (moves, D-168),
//!   [`RangeVariant::MoveNeverRetried`] (the same, D-234),
//!   [`RangeVariant::RebalancerIgnoresLeaders`] (the rebalancer, D-257),
//!   [`RangeVariant::JointBeforeCaughtUp`] (a move's learner, D-169),
//!   [`RangeVariant::CollectionAnswersNamedAsker`] (collection, D-166),
//!   [`RangeVariant::RemovalNotDurable`] (the same, D-167),
//!   [`RangeVariant::GcBeforeRemovalCommitted`] (the same, D-229),
//!   [`RangeVariant::SplitNotAtomicWithDescriptor`] (a split's apply, D-181),
//!   [`RangeVariant::SplitCreatesRightOnNonVoter`] (the same on a learner, D-228), and three that
//!   break D-211's rules for collection, [`RangeVariant::LeaseAnswersACollector`],
//!   [`RangeVariant::ReturnsBelowRemoval`] and
//!   [`RangeVariant::ReturnsInTheStreamsTerm`]. The
//!   stale descriptor is both a server's trust and a client's: Q38 ships
//!   `TrustStaleDescriptor` and `ClientIgnoresMismatch` side by side.
//! - **A test instrument outside that count**: a variant built so that a check of
//!   §8 or a directed test has something that trips it where no protocol mistake of
//!   §10 does. Thirteen are built. Two were moved here from the node's set by PROPOSED
//!   D-108 because each breaks a rule of the range layer's and not of the node's:
//!   [`RangeVariant::AnyFreshNodeBootstraps`] breaks §2's rule for which node writes
//!   the initial state and is check 7's instrument on the membership scenario
//!   (D-096), and [`RangeVariant::IncarnationPerRangeStream`] draws a
//!   replica's incarnation at its creation from the range's protocol stream instead
//!   of the node's generator, at Q15's re-seed, at a split's right half and at a
//!   placeholder's install (D-077, D-100, D-109).
//!   [`RangeVariant::RefillNotResent`] breaks D-092's refill and is the instrument of
//!   its per-seed assertion on the sharded sweep (D-113), and
//!   [`RangeVariant::RefusedAfterRefill`] breaks the retry's taking effect that the
//!   same assertion asks for (PROPOSED D-137).
//!   [`RangeVariant::SplitLeavesGap`] writes a split's right half one key short and is
//!   check 19's instrument under the per-fold equivalence test, as the owner ruled on
//!   D-093 (PROPOSED D-140).
//!   [`RangeVariant::RestartDropsRightHalves`] is check 8's right half's clause's,
//!   under the owner's reading R of D-107 (PROPOSED D-141), and check 23's fourth clause's
//!   (D-211, D-216).
//!   [`RangeVariant::IncarnationFromRangeStream`] repeats a collected incarnation
//!   (D-165), and [`RangeVariant::ClientRetriesRefuser`] keeps the client as built for
//!   a refusal from a node with no replica of the range, the instrument of D-195's
//!   directed client tests, and [`RangeVariant::ClientKeepsSeqPastPending`] keeps a
//!   write's number past such a refusal whatever its earlier sends were answered, the
//!   instrument of D-195's T6 and of the trace check of K3 on the sharded sweep.
//!   [`RangeVariant::SplitIgnoresHeldRightHalf`] keeps a split's apply as it was built, on a
//!   node that holds the right half, or a part of it, already (D-214).
//!   Three keep parts of the node's `meta` task and of its two commands as they were:
//!   [`RangeVariant::MetaHintOutlivesItsLeader`] and
//!   [`RangeVariant::RefillTurnMovesTwice`] (D-209), and
//!   [`RangeVariant::AppliedCopyDropped`] (D-210). A set with all three runs the node as it
//!   was before the two decisions, schedule for schedule.
//!   Two keep what let a write take effect twice around a split (#327, D-249):
//!   [`RangeVariant::ClientTakesAnyRefusal`] the client's half, and
//!   [`RangeVariant::SpanBeforeRecord`] the server's.
//!   [`RangeVariant::RebalancerIgnoresTheCap`] counts nothing that is in flight, and is the
//!   instrument of the check of the cap on moves (D-265).
//!   [`RangeVariant::RebalancerIgnoresDrains`] and [`RangeVariant::RebalancerIgnoresQuarantine`]
//!   take a node that is to go, and one that lost its store, for any other (D-277).
//!   Two spoil what a leader tells the rebalancer of its range, and the pinned seeds of its runs
//!   are caught with them (D-269): [`RangeVariant::LeaderNamesNoGeneration`] and
//!   [`RangeVariant::ChangeOverAtItsCommit`].
//!   [`RangeVariant::TakesInARow`] has a node take its snapshots one straight after the other, and
//!   [`RangeVariant::WholeLineBeforeATake`] has it do all that waits before the next one (D-278).
//!
//! The set is a `u128` since D-274, as the node's is. It was a `u64` from D-105 on, and §10's
//! twenty-eight and the instruments beside them left it four bits, which are kept for pieces
//! built beside this one. The bits reach no wire frame and no trace event (D-045), so the
//! numbering is free to change; and a variant past the last bit is an overflow in
//! `RangeVariant::bit`'s match, which does not compile, so the width cannot be outgrown silently.
//!
//! Until D-105 the five sat in [`NodeVariants`](crate::variant::NodeVariants) at bits 49
//! to 53, and until D-108 the two instruments at bits 48 and 25. Neither move moved a
//! schedule or a trace: D-105 and D-108 measure it.
// D-105: the range layer's own variant set (Q37).
// PROPOSED(D-108): the two range-layer instruments the node's set held.
// PROPOSED(D-140): `SplitLeavesGap`, check 19's instrument (the owner's ruling on D-093).
// PROPOSED(D-141): check 8's right half's clause's instrument.
// D-195: the client as built, for a refusal from a node with no replica.
// D-166: `CollectionAnswersNamedAsker`, §10's variant for a leader's answer to a collector.
// D-211: `LeaseAnswersACollector`, `ReturnsBelowRemoval` and `ReturnsInTheStreamsTerm`, §10's
// variants for what such an answer rests on and for how the node comes back.
// D-214: a split's apply as built, on a node that holds the right half or a part of it.
// D-209, D-210: the `meta` task and its two commands as they were.
// D-167: `RemovalNotDurable`, §10's variant for a collection's deletion.
// D-228: `SplitCreatesRightOnNonVoter`, §10's variant for a split on a learner.
// D-229: `GcBeforeRemovalCommitted`, §10's variant for what a collection rests on.
// D-181: `SplitNotAtomicWithDescriptor`, §10's variant for a split's one batch.
// D-249: a client and a server as they were before a late copy of a write was looked into.
// D-234: `MoveNeverRetried`, §10's variant for a move that came to nothing.
// D-261: `MergesByHand`, by which a run carries a merge out itself. It is no fault.
// D-262: `OpenSplitsUnnamed`, a node as it was before it named a split whose right half has no entry.
// D-271: `ServeAfterSubsume`, `UnfreezeBeforeAbortCommitted`, `MergeNotResumed` and `ChangeWhileFrozen`,
// §10's last four variants for a merge.
// D-267: `MergeWithoutTheFence`, by which a late copy gets into a range that has merged.
// D-267: `RefusedEntryKeepsRecord`, by which a write that may go again hears nothing.
// D-272: `EndedRangeStandsInTheWay`, a node that knows no proof that a range was merged away.
// D-276: `JoinWithoutTheMerge`, by which a server votes that stands still at a merge.
// D-281: `AttemptTakenUpAtOnce`, a leader that goes on with a merge whose end it may have in its log.

use std::fmt;

/// One way to get a rule of the range layer wrong (SHARD.md §10).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum RangeVariant {
    /// A server takes the range a request names as proof that the key is in it: it
    /// checks the key against its own descriptor neither at receipt nor at a read's
    /// serving, and keeps the apply check (SHARD.md §3, §10; Q38). This is the owner's
    /// "client that trusts a stale descriptor", placed where trust can do harm: a
    /// client's cache is advisory by design and a stale one costs a round trip unless
    /// a server honours it. Check 9 catches the first read served for a key outside
    /// the serving range's span; the writes it proposes the apply check refuses.
    // D-097
    TrustStaleDescriptor,
    /// The apply check skipped: a command applies whatever its key, where §3's check
    /// is what makes a split take effect for proposals in flight and a
    /// `RangeMismatch` at apply definite. Check 9 catches the first applied write
    /// outside the span, check 10 a write by the wrong owner (SHARD.md §10).
    // D-097
    ApplyIgnoresSpan,
    /// The sweep's client resends to the range and generation it had, merging nothing
    /// of what a `RangeMismatch` carried (SHARD.md §3, §10; Q38). Check 17 catches
    /// the first resend, and the liveness bound a client that never converges.
    // D-097
    ClientIgnoresMismatch,
    /// A read is checked against the node's descriptors at its receipt and not again at its
    /// serving, where §3 checks it against the descriptor at the applied index it is served
    /// at: a split applied between the two goes unseen, and the read is served by the parent
    /// for a key the right half now owns. Check 9 catches the first `RaftRead` whose `applied`
    /// lies at or past the split, for a right-half key (SHARD.md §10). `sim/shard.rs`'s split
    /// under a pending burst of right-half gets aims at that window.
    // D-131
    ReadCheckAtReceiptOnly,
    /// The meta range stores each update as it arrives: every record an update
    /// overlaps is cut and replaced whatever its generation, where §1 keeps, per key,
    /// the descriptor of the highest generation. An older update that arrives after a
    /// newer one takes the newer's place, which check 16 sees at the first key whose
    /// named generation falls (SHARD.md §8, §10). §10 has `Fault::MetaReorder`, an arm
    /// of `sim/shard.rs`, make one arrive so. That arm is built (PROPOSED D-135): it
    /// holds a split's update from meta while the left half splits again through a
    /// third node. The node sweep's split arms and `sim/shard.rs`'s own drops and
    /// resends reach it too: a resend of the parent's update at its old generation that
    /// arrives after the split's (D-100; D-104; D-113).
    // D-098
    MetaOverwritesByArrival,
    /// The node adopts, at its start, the block of range ids its lease record names,
    /// whatever run it was granted to, and takes ids from that block's first, where
    /// §5's second rule has a node adopt only a block granted to its current run:
    /// a restart abandons the rest of every block it held, and the ids the earlier
    /// run took from that block are taken twice. Check 18's range-id clause sees it
    /// at the first apply of a split whose right half a `RangeCreated` or `RangeSplit`
    /// named before, or, an id taken twice or not, whose right half lies in a block of
    /// another run of the node that led it (SHARD.md §8, §10; PROPOSED D-137). §10's
    /// shape for it, a crash and restart of a node that took an id followed by a split
    /// led from that node, is drawn by the node sweep's `Fault::SplitFromRestarted` arm
    /// (D-100; D-104) and by `sim/shard.rs`'s arm of the same name, on stream
    /// `shard-restart` (D-131).
    // D-099
    IdBlockResumed,
    /// A node takes a fresh store for a bootstrap: whether or not configuration
    /// names it among range 0's replicas, a node whose store holds no digest writes
    /// the initial state, and, lacking the bootstrap list it was not given, takes the
    /// address book for every range's voters. Two clusters then bootstrap where
    /// configuration named one, and check 7 reads the disagreement off the replicas'
    /// creations (SHARD.md §2, §8; D-096). A test instrument outside §10's
    /// count: §10 has no variant for §2's rule, and check 7 needs one on the
    /// membership scenario, whose nodes 4 and 5 are not bootstrap nodes.
    // D-096
    // PROPOSED(D-108): moved from the node's set, outside §10's count.
    AnyFreshNodeBootstraps,
    /// A replica's incarnation drawn at its creation from the range's protocol
    /// stream, `n{id}/r{range}/protocol` (`Environment::range_rng`), rather than from
    /// the node's own generator, from which SHARD.md §8 draws a fresh incarnation
    /// (Q26). It is read wherever the node draws one: Q15's re-seed (D-077), a split's
    /// right half (D-100) and a placeholder's install (D-109). What
    /// catches it is the draw itself: the directed refusal scenario finds every
    /// re-seeded replica's incarnation different from the node generator's
    /// (`sim/tests/ranges.rs`), and the node sweep finds every right half a split
    /// creates on a voter restating its stream's draw, where the correct node's restates
    /// no such draw (`sim/tests/node.rs`, issue #160, D-123). No test reads the
    /// install's.
    ///
    /// It does not reach the harm §8 names for a stream derived anew at each creation:
    /// a replica created again drawing its predecessor's number, which a leader that
    /// compares incarnations for inequality only (D-042) would never reset
    /// (SHARD.md:1376-1383). `range_rng` hands back one stream per node and range,
    /// continuing across draws, handles and restarts, so every creation under this
    /// variant draws a number of its own (PROPOSED D-108). A test instrument outside
    /// §10's count.
    // PROPOSED(D-108): moved from the node's set, outside §10's count.
    IncarnationPerRangeStream,
    /// A placeholder grants votes: a node that holds no replica of a range answers
    /// that range's `PreVote` and `RequestVote` granted, every one it receives, with
    /// nothing durable, also where its engine has held the range or was built anew, where
    /// SHARD.md §5 has it silent (Q22). Check 20 sees the first grant: a `RaftVote` granted
    /// for a range its node has traced no `RangeCreated` of, with no `RangePromised` before it
    /// (SHARD.md §8, §10). A placeholder that keeps no vote can give one term's vote to two
    /// candidates.
    // D-109
    // D-251: a correct one votes too, and says what it keeps.
    UninitialisedReplicaVotes,
    /// A node installs every snapshot it is streamed, where SHARD.md §5's overlap rule
    /// (Q27) installs one only if its span overlaps no other initialised replica on the
    /// node, and otherwise answers `Overlaps`. A right half's snapshot installed into the
    /// placeholder of a node whose parent has not applied the split puts two owners on
    /// the right half's keys, and a lagging parent then applies its entries below the
    /// split over the newer state the right half's snapshot put there. Check 8's overlap
    /// clause sees it at the install's `RangeCreated { cause: snapshot }` (SHARD.md §8,
    /// §10); `sim/split.rs` (i) makes the shape on every seed.
    // D-110
    SnapshotOverlapsReplica,
    /// A refill of a node's block of range ids is sent once and not again, where D-092 has
    /// a node at or below its threshold keep one outstanding, sent "after a minimum election
    /// timeout until a grant carrying its current run nonce arrives" (SHARD.md §5). That
    /// resend is what makes the answer to an empty block enough: the split is refused
    /// `NoRangeId` and the asker retries on the understanding that a refill is on its way.
    /// Here a refill sent while range 0 has no leader, or lost, is the last. D-092's per-seed
    /// assertion (`sim/shard.rs`'s `retries_take_effect`) sees an asker's retries after the
    /// heal end unanswered. A test instrument outside §10's count: §10 has no variant for
    /// D-092's rule, and the check needs one (CONTRIBUTING.md's pair rule).
    // D-113
    RefillNotResent,
    /// A node whose block of range ids a split has found empty in this run refuses every
    /// split after its refill lands, `NotLive`, where D-092 has the refill land and "the
    /// same asker's retry after the heal take effect". The asker was refused `NoRangeId`,
    /// retried, and is answered with a reason it does not retry, and the split never
    /// applies. An empty block still refuses `NoRangeId`, so the asker keeps retrying until
    /// the refill lands, as on the correct node. D-092's per-seed assertion
    /// (`sim/shard.rs`'s `retries_take_effect`) sees the retry take no effect; as first
    /// written it took any answer but `NoRangeId` for one, and passed this (issue #222). A
    /// test instrument outside §10's count, for the same reason as `RefillNotResent`.
    // PROPOSED(D-137)
    RefusedAfterRefill,
    /// A split writes its right half one key short: R is written `[succ(k), y)` where
    /// SHARD.md §5 writes `[k, y)`, `succ(k)` being the split key followed by a zero byte,
    /// the least key above it, while P shrinks to `[x, k)` as it should. Every replica
    /// writes the same wrong span, so the split key lies in no range from the split's apply
    /// on, on every node. Check 19, the ranges tile the keyspace, sees the gap at the first
    /// `RaftApply` of a range command after the split's values are traced — the split's own,
    /// on the first replica to apply it — and check 18's split clause sees R's creation
    /// differ from what the split leaves at that same apply (SHARD.md §8; PROPOSED D-140).
    /// A test instrument outside §10's count: §10 has no variant that trips check 19, and
    /// the owner's ruling on D-093 (option A) gives the fold this one for the per-fold
    /// equivalence test.
    // PROPOSED(D-140)
    SplitLeavesGap,
    /// Node 1's restart reopens none of the replicas no configuration names: every right
    /// half a split's apply made there is dropped at its next start, its keys left in the
    /// engine and no `RangeRemoved` traced, where SHARD.md §5 has a crash after the split's
    /// batch restart "both replicas from their keys". Check 8's right half's clause sees it
    /// at the restatement after the drop: R is owed from node 1's apply of the split and
    /// kept across its restarts, the owner's reading R of D-107. A node that is no bootstrap
    /// node drops every replica at its restart, one that a move put there too. No check but
    /// check 23's fourth clause sees that (D-211, D-216). The start does not read what its
    /// placeholders had promised either: the node is broken, and check 20 may name it first
    /// (D-251). A test instrument outside §10's count: §10's variant for the clause is
    /// [`RangeVariant::SplitNotAtomicWithDescriptor`], and this one asserts it from Stage C
    /// (PROPOSED D-141).
    // PROPOSED(D-141)
    // D-216: and on a node that is no bootstrap node.
    RestartDropsRightHalves,
    /// At each creation, derive this node and range's protocol stream anew.
    /// Re-creating a replica then repeats its collected incarnation (Q26).
    IncarnationFromRangeStream,
    /// The client as built, for a refusal from a node that holds no replica of the
    /// range a send named (SHARD.md §3): it takes a fresh sequence number, evicts the
    /// entry when the refusal carries nothing, and keeps the range's leader hint, so it
    /// can send to the refuser again and can take a write to a fresh number while the
    /// old one is pending. A test instrument outside §10's count, which has no client
    /// variant for this refusal: D-195's directed client tests catch it.
    // D-195
    ClientRetriesRefuser,
    /// K3 as D-195 first ruled it, on the correct client otherwise: after a refusal from a
    /// node with no replica of the range, a write keeps its sequence number and moves on
    /// whatever its earlier sends of that number were answered, and never waits out its
    /// deadline. A send a replica answered `NotLeader` can be pending then: the network
    /// can bring that replica a copy of the request once it leads, which it proposes
    /// beside the kept number's proposal elsewhere. A test instrument outside §10's
    /// count: D-195's T6 catches it, and the trace check of K3 on the sharded sweep.
    // D-195
    ClientKeepsSeqPastPending,
    /// The rebalancer moves a replica in two changes: it removes the outgoing voter and,
    /// once it reads the smaller configuration, adds the incoming one, where SHARD.md §7
    /// and D-029 make a move one change whose joint entry waits for the incoming replica's
    /// catch-up. Between the two the range has two voters, and with either one down it
    /// commits nothing. Check 15 sees the first configuration in force on the leader
    /// without the outgoing voter (SHARD.md §8, §10). `sim/move.rs`'s shape (a) crashes the
    /// other voter at that moment, on every seed.
    // D-168
    RemoveBeforeCaughtUp,
    /// A leader appends the joint entry in the step that accepts a change, where D-029 and
    /// RAFT.md §1 have the servers it adds catch up as learners first. The change has no
    /// learner's round, and no no-op for one to end on (D-196). Check 13 sees a joint entry
    /// that takes on a voter with no completed round behind it (SHARD.md §8, §10). The bug
    /// is the core's, in every core of the node:
    /// [`RaftConfig::joint_before_caught_up`](ananke_raft::core::RaftConfig::joint_before_caught_up).
    // D-169
    JointBeforeCaughtUp,
    /// A placeholder answers an append as matched through its last entry, or through its
    /// previous index where it has none, where Q22 has it refuse every append. The node
    /// holds nothing of the range, so the match stands for a log that is not there: it ends
    /// a learner's round (D-196) and counts toward a commit. Checks 3 and 13 see the two
    /// (SHARD.md §8, §10). The answer still carries no lease promise and no incarnation.
    // D-170
    PlaceholderAcknowledges,
    /// A range's leader answers every node that asks whether the range dropped its replica,
    /// whomever its configuration in force and its change in flight name, and a change asked of
    /// it takes no such read back. SHARD.md §7 has it refuse a node either of them names
    /// (Q27): until the configuration that adds a node applies, the range's descriptor leaves
    /// that node out as if it had been removed, and a node that asks then deletes the replica
    /// its leader is catching up, or one the joint entry already counts among its voters.
    /// Check 14's clause per answer sees the leader give the answer (SHARD.md §8, §10). A read
    /// that does not carry its asker's own client is refused as on the correct node.
    // D-166
    CollectionAnswersNamedAsker,
    /// A leader answers a collector's question by its lease, as it answers any other read,
    /// where SHARD.md §7 has it answer only after a round that a majority acknowledged. A
    /// leader whose machine was suspended can wake with a clock that stood still. By that
    /// clock its lease is good, though the others elected a leader and took the asker back. It
    /// tells the asker that it is out, and the asker deletes entries that count. The core's
    /// directed tests run that harm. Check 23 sees every removal that rests on a lease
    /// (SHARD.md §8, §10).
    // D-211
    LeaseAnswersACollector,
    /// A node that has left a range takes any state of it again: at an install into a
    /// placeholder and at a split's apply it does not ask the mark that its removal left. An
    /// old checkpoint, or a replay of the split that made the range, then gives the node a
    /// replica from before its removal, with the configuration of that time. The replica votes
    /// in that configuration, while the entry that took the node out counts without it, and
    /// the range has two leaders that can commit. SHARD.md §7 has the node refuse every state
    /// below its removal. Check 23 sees the replica at its creation (SHARD.md §8, §10). The
    /// marks are still written.
    // D-211
    ReturnsBelowRemoval,
    /// A replica that a node makes of a range it has left starts in its stream's term, with no
    /// vote, where SHARD.md §7 has it start no lower than the term the old replica last stood
    /// in, with that term's vote. A vote that others gave the old replica can still arrive
    /// then, and elect the new one in a term that has had its leader. Check 23 sees the lower
    /// term, or a second vote (SHARD.md §8, §10).
    // D-211
    ReturnsInTheStreamsTerm,
    /// A collection deletes its replica with a batch of tombstones that it does not sync, and
    /// says that the replica is gone as soon as the batch can be read. SHARD.md §7 has the
    /// deletion durable by then. A node has one log for all its ranges, so the next sync that
    /// any of them asks for saves the batch. A crash before it can bring the replica back, with
    /// the mark of its removal beside it (D-211). Check 21 sees the replica at that start
    /// (SHARD.md §8, §10).
    // D-167
    RemovalNotDurable,
    /// A node deletes its replica as soon as the replica has made a configuration durable that
    /// leaves the node out. SHARD.md §7 has it wait for a descriptor that leaves it out and that
    /// a replica has applied, and so for an entry that has committed. Until then a new leader can
    /// put another entry in that place, and the node is a voter as before. What its replica
    /// acknowledged is gone by then, though the others may count on it. The mark of the removal is
    /// written first, as on the correct node (D-211). No leader has answered this node, so the
    /// mark has the generation of the replica's own descriptor. Check 14 sees the deletion
    /// (SHARD.md §8, §10).
    // D-229
    GcBeforeRemovalCommitted,
    /// A split's apply does not ask whether its node holds the right half already, or a range
    /// that the right half has split into since. This is the apply as it was built. On a voter
    /// it makes the right half whatever is there. Over the same range it writes a new one's
    /// term, vote, floor and applied index. The core of the replica that was there stays, ahead
    /// of its store, so the node refuses the next entry the right half commits. If that replica
    /// had an entry in its log, the new store does not open beside it. Over a part of the right
    /// half, the node then holds two ranges in one span. On a node that was no voter at the split
    /// it deletes the keys of whatever is there. An install into a placeholder then does not
    /// keep the split's apply out of its switch either. D-214 has the apply leave what is there
    /// as it is. A test instrument outside §10's count: check 8's created-twice clause sees the
    /// second creation, its overlap clause the two ranges, its install clause the keys deleted,
    /// and D-214's directed tests each harm.
    // D-214
    SplitIgnoresHeldRightHalf,
    /// A leader drops every copy of a request whose entry is in its log, as D-026 has it do
    /// with a client's write, also where the request is a refill or a meta update and its
    /// entry has applied. That entry gave its answer when it applied. If the network lost the
    /// answer, the node that asked sends the same request again and hears nothing, until the
    /// leader changes or forgets the request. For as long, a node with no replica of range 0
    /// gets no block of range ids, and a node's update of the meta range is not acknowledged.
    /// D-210 has the leader propose such a copy again. A test instrument outside §10's count:
    /// D-210's directed tests catch it.
    // D-210
    AppliedCopyDropped,
    /// The node's `meta` task keeps the leader an answer named although that server answers
    /// nothing: every resend of an update or of a refill goes there. If the server is gone for
    /// good, the update never lands and the refill never gets its block (issue #355). D-209 has
    /// the task drop such a name at the end of a resend period in which no answer came. A test
    /// instrument outside §10's count: D-209's directed tests catch it. With
    /// [`RangeVariant::RefillTurnMovesTwice`] on as well, the task is the one before D-209 in
    /// everything (`meta_sender`).
    // D-209
    MetaHintOutlivesItsLeader,
    /// The node's `meta` task moves to the next voter when an answer names no leader, and once
    /// more at the next resend, unless an answer has named a leader by then. So one failed
    /// attempt passes a server over (issue #260). It does so for the updates and for the refill.
    /// D-209 has the resend alone move the target. A test instrument outside §10's count:
    /// D-209's directed tests catch it. With [`RangeVariant::MetaHintOutlivesItsLeader`] on as
    /// well, the task is the one before D-209 in everything (`meta_sender`).
    // D-209
    RefillTurnMovesTwice,
    /// A configuration entry carries no address of its voters, and a node keeps none of a
    /// configuration, as before D-223: a voter that the bootstrap does not name is found
    /// through range 0 alone. Without a leader there, two of a range's three voters that hold
    /// its whole log elect nobody (issue #320). A test instrument outside §10's count: check 25
    /// and D-223's directed tests catch it.
    // D-223
    EntryLeavesOutAddresses,
    /// A node does not read the addresses of its ranges' configurations when it starts. It
    /// reads those of a configuration that it takes afterwards, so it is as it should be until
    /// its first restart. A test instrument outside §10's count: check 25 and D-223's directed
    /// tests catch it.
    // D-223
    StartIgnoresAddresses,
    /// A leader takes the address of a joining server that its own configuration file has for
    /// one that every node has. It neither asks range 0 nor puts the address in, so a voter
    /// whose file lacks the server cannot reach it without range 0. An instrument outside
    /// §10's count.
    // D-223
    LeaderTrustsItsFile,
    /// A voter applies a split in two batches (SHARD.md §5, §10): P's applied index in the first,
    /// and both halves' descriptors and the right half's Raft state in a second one after it. A
    /// node that crashes between the two starts again with the split applied, P's old span and no
    /// right half, and no entry comes that would bring them. If it leads P then, it takes a write
    /// to a key of the right half, which the right half's readers never see. Check 7 catches it at
    /// that start, at a descriptor other than the one that the other replicas have at the same
    /// applied index, and check 8 at the right half that is not there.
    // D-181
    SplitNotAtomicWithDescriptor,
    /// Every replica that applies a split makes the right half, also one that is no voter of the
    /// parent's configuration there (SHARD.md §5, Q23). The correct node makes it on a voter
    /// alone, and on a learner deletes the right half's keys. The learner of this variant holds a
    /// replica that no configuration names. Its bit is the one that was kept for it.
    // D-228
    SplitCreatesRightOnNonVoter,
    /// The operator of a move goes on waiting for a change that a leadership change took back
    /// (SHARD.md §7, step 6; D-032). The correct one looks once its patience is over. Where the old
    /// voters are still there it traces the move `abandoned`, and may begin it again. This one
    /// traces nothing, so the move counts as in flight for ever, and nobody begins another. The
    /// bound of §8 on a move sees it. The bug is the rebalancer's, so no node reads it.
    // D-234
    MoveNeverRetried,
    /// The client as it was before D-249. It takes a refusal, or a "not the leader", of its
    /// request's number from any server, until a node with no replica of the range has refused
    /// it (D-195, K1). And it writes again under a new number after any replica's refusal, though
    /// another server that it sent the write to may have done it. Either way one write can take
    /// effect in both halves of a split (#327). The bug is the client's, so no node reads it.
    // D-249
    ClientTakesAnyRefusal,
    /// A replica looks at its span before its record of the writes that it proposed, as before
    /// D-249, and the record goes with the replica when its node gives the range up. So a late
    /// copy of a write that this node has proposed is refused after a split (#327).
    // D-249
    SpanBeforeRecord,
    /// The rebalancer evens out replicas and leaves the leaders where splits, elections and
    /// moves put them (SHARD.md §10): the policy with
    /// [`Settings::leaders`](crate::rebalance::Settings::leaders) off. It breaks SPEC §4's
    /// balance of the leader count, and the balance check of §8 catches it.
    // D-257
    RebalancerIgnoresLeaders,
    /// A node drops an answer that it has no route for, as before D-230, but for a placeholder's
    /// rejection (D-180). So a voter that has not heard of a new one grants it a vote that never
    /// arrives, and with range 0 silent nobody is elected (issue #320). It drops the chunks of a
    /// stream that it cannot answer too, as D-180 had it. An instrument outside §10's count.
    // D-230
    UnroutedAnswerDropped,
    /// A placeholder votes for nobody, as before D-251. So one lost store can leave a range
    /// without a leader for good, where another node was behind (issue #220). An instrument
    /// outside §10's count, for the runs that were found on it.
    // D-251: a placeholder votes where its engine has never held the range.
    PlaceholderNeverVotes,
    /// A placeholder gives its vote and keeps it in memory alone. A node that restarts between two
    /// candidates of one term votes for both. An instrument outside §10's count.
    // D-251
    PlaceholderVoteNotDurable,
    /// A split's apply and an install begin a replica in their own term and with no vote, whatever
    /// the node's placeholder has promised. The replica can vote again in a term in which the
    /// placeholder voted. An instrument outside §10's count.
    // D-251
    ReplicaForgetsPromise,
    /// A node drops the request for a vote that comes while it makes a replica of the range. The
    /// candidate asks once in a term, so an election that two voters could decide at once waits
    /// for a whole election timeout. An instrument outside §10's count.
    // D-251
    VoteRequestNotKept,
    /// The node before D-326: one whose engine a re-seed built gives a mark to each range that an install brings, and its
    /// placeholders vote for nobody, also where the range was made after the loss. An instrument outside §10's count, as
    /// the next four are.
    // D-326
    YoungRangeMarked,
    /// A replica shows that a range was made after the loss as soon as it has its word, whatever it has applied. A split
    /// from before the loss can still lie ahead of it.
    // D-326
    WordProvesAtOnce,
    /// The proof does not look at the generations. So a range from before the loss that was merged away since passes for a
    /// new one.
    // D-326
    ProofAtAnyGeneration,
    /// A replica that waits for its word itself shows that a range was made after the loss.
    // D-326
    MarkedReplicaProves,
    /// A replica that is frozen for a merge shows that a range was made after the loss. The merge can be older than the
    /// loss, and the keys gone by it.
    // D-326
    FrozenReplicaProves,
    /// Nobody but a leader tells the meta range of a range, as before D-326: one that has none is not told of by the
    /// replica there that asks for votes in vain. An instrument outside §10's count.
    // D-326
    LeaderlessRangeUntold,
    /// **No fault, but a run by hand.** The node carries no attempt of a merge on: it makes no
    /// coordinator for a range that it leads, and the leader of a frozen range does not ask what became
    /// of the attempt (SHARD.md §6). It applies the entries of a merge as every node does. Whoever
    /// drives the run brings each of them. It exists for the freeze's own tests, `sim/merge.rs`, which
    /// hold a range frozen for a time that they choose and bring entries late: a coordinator would act
    /// in between. No other run may use it, and a test there says so.
    // D-261
    MergesByHand,
    /// A node that refuses to make a replica for an old one of its own over that span asks nothing
    /// for it, as before D-255. The old one is asked about after ten longest election timeouts of
    /// silence, and until then the new range has no replica there. An instrument outside §10's
    /// count, for the runs that were found on it.
    // D-255: a replica that stands in the way of a new one is asked about at once.
    ReplicaInTheWayWaits,
    /// A node keeps no record of a split whose right half has committed nothing yet, and nobody
    /// names one, as before D-262. A snapshot of the parent from after the split, or the word to
    /// delete the parent's replica, then takes the split's entry from a node that has not applied
    /// it, and the right half can end on one node alone. An instrument outside §10's count, for the
    /// runs that were found on it.
    // D-262: a split is named until its right half has committed an entry of its own.
    OpenSplitsUnnamed,
    /// The rebalancer counts nothing that is in flight: neither against the moves that it may have at
    /// once, nor against those of one node (SHARD.md §7, Q30, Q31). So every round begins as many
    /// moves as if none were under way. Outside §10's count.
    // D-265
    RebalancerIgnoresTheCap,
    /// A node that merges ranges whose replicas differ: `Merge` asks for no voter set, neither of
    /// L's configuration nor of R's (SHARD.md §6, §10).
    // D-267: the node's half. The coordinator goes by the correct rule under it.
    MergeDivergentReplicas,
    /// A node that takes R in whatever its own R has applied (SHARD.md §6, §10).
    // D-267: the node's half. The coordinator goes by the correct rule under it.
    MergeBeforeRightApplied,
    /// A merged range at one generation above L's, whatever R's is (SHARD.md §1, §6, §10).
    // D-267
    MergeTakesLeftGeneration,
    /// A replica of a frozen range serves its keys as a live one does: it takes their reads and writes, answers
    /// the reads and applies the writes, on every node alike (SHARD.md §6, §10). A write that applies after
    /// the freeze is in no range once the left one has taken the right one in as it was frozen, and a leader
    /// that does not know of the merge yet answers with what the left range has overwritten since.
    // D-271
    ServeAfterSubsume,
    /// A coordinator that frees the right range as it proposes the abort, and does not wait until the abort has
    /// taken effect (SHARD.md §6, §10). The proposal can be cut from the log, or stand behind a `Merge`.
    // D-271
    UnfreezeBeforeAbortCommitted,
    /// A leader of the left range that finds an attempt which it did not begin leaves it as it is
    /// (SHARD.md §6, §10). The left range merges and the right one is frozen for good.
    // D-271
    MergeNotResumed,
    /// A leader takes a change of the voters of a range that merges or is frozen, whenever its core takes one
    /// (SHARD.md §6, §10). It refuses a split and a hand-over there as a correct one does.
    // D-271
    ChangeWhileFrozen,
    /// A range that has taken another in asks no write whether it is from before the merge, neither
    /// when it receives one nor when an entry applies. A split sent the write's client to the other
    /// range, and the client wrote again there. A late copy finds the key here again and takes effect
    /// too (SHARD.md §3), as in the simulator's `merge::late`. An instrument outside §10's count.
    // D-267
    MergeWithoutTheFence,
    /// The record of a write stands also where its entry applied with no effect and the refusal was
    /// not final: in a frozen range, or behind a merge that the client knew of before the leader.
    /// The client goes again under the same number, as it is told to, and hears nothing from that
    /// server (SHARD.md §3). Nothing is written twice by it, and the write ends as pending. An
    /// instrument outside §10's count.
    // D-267
    RefusedEntryKeepsRecord,
    /// A server that a change adds counts as caught up once it has the log, as in a range that never
    /// merged, and nobody asks whether it has applied the range's last merge (SHARD.md §7, step 2). One that kept a replica from
    /// before that merge becomes a voter, comes to the merge without the range that was merged, and
    /// stands still there. It grants no vote and commits nothing until a leader feeds it a snapshot.
    /// Not a row of §10's table: it is there to show what the rule is for.
    // D-276
    JoinWithoutTheMerge,
    /// To a node, no descriptor of another range proves that a range has ended by a merge (SHARD.md
    /// §6, §7, Q27). A replica that such a merge left behind refuses every snapshot over its span, and
    /// no collector lets it go. A server that slept through the merge is never fed again, and one that
    /// had left before it keeps the replica for good. An instrument outside §10's count.
    // D-272
    EndedRangeStandsInTheWay,
    /// The rebalancer takes a node that an operator is taking out for one that stays (SHARD.md §7,
    /// Q8). It moves nothing off it for that reason, and gives it replicas and leaders until it has
    /// its share. Outside §10's count.
    // D-277
    RebalancerIgnoresDrains,
    /// The rebalancer takes a node whose store was lost and built anew for any other (SHARD.md §7,
    /// Q33). The replicas there, which may not vote, wait among all others for their turn, and the
    /// node keeps its share of them. Outside §10's count.
    // D-277
    RebalancerIgnoresQuarantine,
    /// In a node's answer to the rebalancer every replica has generation 0. Where meta is behind a
    /// range's leader, the rebalancer then goes by meta. Outside §10's count.
    // D-269
    LeaderNamesNoGeneration,
    /// In that answer a change of voters is over once its last configuration has committed, though
    /// the leader has not applied it. Outside §10's count.
    // D-269
    ChangeOverAtItsCommit,
    /// The `apply` task does its jobs in the order in which they came, the takes of snapshots too, as
    /// before D-278: a node that is asked for snapshots of many ranges at once takes them one
    /// straight after the other, and applies nothing for any range until the last has ended. An
    /// instrument outside §10's count, for the runs that were found on it.
    // D-278: a node does what waits between two takes.
    TakesInARow,
    /// A leader that finds an attempt at a merge takes it up in its first tick, and not only once it
    /// has applied an entry of its own term (SHARD.md §6). It can have the abort in its log then. The
    /// right range has been freed on that abort, and this leader has it frozen once more. Outside
    /// §10's count.
    // D-281
    AttemptTakenUpAtOnce,
    /// The `apply` task reads every record of the meta range before each `MetaUpdate`, the
    /// node's walks enter every table of its engine
    /// ([`WalkVariant::EntersEveryTable`](ananke_storage::engine::WalkVariant)), and no install
    /// asks for a round of merges: all three as before D-282, under one name. An instrument
    /// outside §10's count, for the runs that were found on it.
    // D-282: an apply of meta costs what it changes.
    MetaReadAtEachApply,
    /// The `apply` task goes on with the records of the meta range that it keeps, although an
    /// install has replaced the state that they were of. The replica then answers the next
    /// `MetaUpdate` from older records than the others do. Outside §10's count.
    // D-282: what is kept names the store and the index that it is of.
    MetaRecordsOutliveInstall,
    /// The `apply` task does every job that waits before it takes the next snapshot, and not four of
    /// each range. A range with more to apply than the disk takes then holds up the takes of all
    /// others, and one that waits for its second copy serves nothing meanwhile. It is the first form
    /// of D-278's rule, but for a merge, which waits as it does now. That form was never on `main`.
    /// Outside §10's count.
    // D-278, D-289: the seed that showed why there is a limit is asked under it.
    WholeLineBeforeATake,
    /// The `meta` task ends for good at a send that fails, and the node asks for no block of ids
    /// and tells the meta range of no descriptor any more. Outside §10's count.
    // D-294
    MetaEndsAtAFailedSend,
}

impl RangeVariant {
    /// Every variant, in declaration order: what a check that runs them all iterates.
    pub const BUGS: &'static [RangeVariant] = &[
        RangeVariant::TrustStaleDescriptor,
        RangeVariant::ApplyIgnoresSpan,
        RangeVariant::ClientIgnoresMismatch,
        RangeVariant::ReadCheckAtReceiptOnly,
        RangeVariant::MetaOverwritesByArrival,
        RangeVariant::IdBlockResumed,
        RangeVariant::AnyFreshNodeBootstraps,
        RangeVariant::IncarnationPerRangeStream,
        RangeVariant::UninitialisedReplicaVotes,
        RangeVariant::SnapshotOverlapsReplica,
        RangeVariant::RefillNotResent,
        RangeVariant::RefusedAfterRefill,
        RangeVariant::SplitLeavesGap,
        RangeVariant::RestartDropsRightHalves,
        RangeVariant::IncarnationFromRangeStream,
        RangeVariant::ClientRetriesRefuser,
        RangeVariant::ClientKeepsSeqPastPending,
        RangeVariant::RemoveBeforeCaughtUp,
        RangeVariant::JointBeforeCaughtUp,
        RangeVariant::PlaceholderAcknowledges,
        RangeVariant::CollectionAnswersNamedAsker,
        RangeVariant::LeaseAnswersACollector,
        RangeVariant::ReturnsBelowRemoval,
        RangeVariant::ReturnsInTheStreamsTerm,
        RangeVariant::RemovalNotDurable,
        RangeVariant::GcBeforeRemovalCommitted,
        RangeVariant::SplitIgnoresHeldRightHalf,
        RangeVariant::AppliedCopyDropped,
        RangeVariant::MetaHintOutlivesItsLeader,
        RangeVariant::RefillTurnMovesTwice,
        RangeVariant::EntryLeavesOutAddresses,
        RangeVariant::StartIgnoresAddresses,
        RangeVariant::LeaderTrustsItsFile,
        RangeVariant::SplitNotAtomicWithDescriptor,
        RangeVariant::SplitCreatesRightOnNonVoter,
        RangeVariant::UnroutedAnswerDropped,
        RangeVariant::MoveNeverRetried,
        RangeVariant::ClientTakesAnyRefusal,
        RangeVariant::SpanBeforeRecord,
        RangeVariant::PlaceholderNeverVotes,
        RangeVariant::PlaceholderVoteNotDurable,
        RangeVariant::ReplicaForgetsPromise,
        RangeVariant::VoteRequestNotKept,
        RangeVariant::YoungRangeMarked,
        RangeVariant::WordProvesAtOnce,
        RangeVariant::ProofAtAnyGeneration,
        RangeVariant::MarkedReplicaProves,
        RangeVariant::FrozenReplicaProves,
        RangeVariant::LeaderlessRangeUntold,
        RangeVariant::RebalancerIgnoresTheCap,
        RangeVariant::RebalancerIgnoresDrains,
        RangeVariant::RebalancerIgnoresQuarantine,
        RangeVariant::RebalancerIgnoresLeaders,
        RangeVariant::MergesByHand,
        RangeVariant::ReplicaInTheWayWaits,
        RangeVariant::OpenSplitsUnnamed,
        RangeVariant::MergeDivergentReplicas,
        RangeVariant::MergeBeforeRightApplied,
        RangeVariant::MergeTakesLeftGeneration,
        RangeVariant::ServeAfterSubsume,
        RangeVariant::UnfreezeBeforeAbortCommitted,
        RangeVariant::MergeNotResumed,
        RangeVariant::ChangeWhileFrozen,
        RangeVariant::MergeWithoutTheFence,
        RangeVariant::RefusedEntryKeepsRecord,
        RangeVariant::JoinWithoutTheMerge,
        RangeVariant::EndedRangeStandsInTheWay,
        RangeVariant::LeaderNamesNoGeneration,
        RangeVariant::ChangeOverAtItsCommit,
        RangeVariant::TakesInARow,
        RangeVariant::AttemptTakenUpAtOnce,
        RangeVariant::MetaReadAtEachApply,
        RangeVariant::MetaRecordsOutliveInstall,
        RangeVariant::WholeLineBeforeATake,
        RangeVariant::MetaEndsAtAFailedSend,
    ];

    /// The bit this variant takes in a [`RangeVariants`]. The match is exhaustive on
    /// purpose, so a new variant does not compile until it has a bit, and a bit past
    /// the last one is an overflow, which does not compile either.
    const fn bit(self) -> u128 {
        match self {
            // D-097: §10's three routing variants.
            RangeVariant::TrustStaleDescriptor => 1,
            RangeVariant::ApplyIgnoresSpan => 1 << 1,
            RangeVariant::ClientIgnoresMismatch => 1 << 2,
            // D-098: the meta range storing updates as they arrive.
            RangeVariant::MetaOverwritesByArrival => 1 << 3,
            // D-099: a node resuming another run's block of ids.
            RangeVariant::IdBlockResumed => 1 << 4,
            // PROPOSED(D-108): the two instruments the node's set held at bits 48
            // (D-096) and 25 (D-077).
            RangeVariant::AnyFreshNodeBootstraps => 1 << 5,
            RangeVariant::IncarnationPerRangeStream => 1 << 6,
            // D-109: a placeholder that grants votes.
            RangeVariant::UninitialisedReplicaVotes => 1 << 7,
            // D-110: a node that installs every snapshot.
            RangeVariant::SnapshotOverlapsReplica => 1 << 8,
            // D-113: a refill sent once and not again.
            RangeVariant::RefillNotResent => 1 << 9,
            // D-131: a read checked at its receipt and not at its serving.
            RangeVariant::ReadCheckAtReceiptOnly => 1 << 10,
            // PROPOSED(D-137): every split refused once a refill lands on an emptied block.
            RangeVariant::RefusedAfterRefill => 1 << 11,
            // PROPOSED(D-140): a split's right half written one key short. Bit 12: D-140
            // took bit 11 beside D-137, which also took it, and was renumbered at the Stage C
            // integration.
            RangeVariant::SplitLeavesGap => 1 << 12,
            // PROPOSED(D-141): the right half's clause's instrument. Bit 13: D-141 took bit
            // 11 on its own tree, which D-137's `RefusedAfterRefill` holds here, beside
            // D-140's at 12, and was renumbered at the Stage C integration.
            RangeVariant::RestartDropsRightHalves => 1 << 13,
            RangeVariant::IncarnationFromRangeStream => 1 << 14,
            // D-195: the client as built, for a refusal from a node with no replica.
            RangeVariant::ClientRetriesRefuser => 1 << 15,
            // D-195: K3 as first ruled, a write's number kept past a send that may be
            // pending.
            RangeVariant::ClientKeepsSeqPastPending => 1 << 16,
            // D-168: a move that removes a voter before it adds one.
            RangeVariant::RemoveBeforeCaughtUp => 1 << 17,
            // D-169: a joint entry that waits for no learner.
            RangeVariant::JointBeforeCaughtUp => 1 << 18,
            // D-170: a placeholder that acknowledges what it has nowhere to put.
            RangeVariant::PlaceholderAcknowledges => 1 << 19,
            // D-166: a leader that answers the collector of a node it names.
            RangeVariant::CollectionAnswersNamedAsker => 1 << 20,
            // D-167: a collection that does not sync its deletion.
            RangeVariant::RemovalNotDurable => 1 << 21,
            // D-229: a collection on a configuration that has not committed.
            RangeVariant::GcBeforeRemovalCommitted => 1 << 22,
            // Bit 23 is left to a branch that this tree does not carry.
            // D-210: a copy of an applied refill or meta update dropped.
            RangeVariant::AppliedCopyDropped => 1 << 24,
            // D-209: a hint kept when nothing answers, and a turn moved twice.
            RangeVariant::MetaHintOutlivesItsLeader => 1 << 25,
            RangeVariant::RefillTurnMovesTwice => 1 << 26,
            // D-214: a split's apply that does not ask for the right half first.
            RangeVariant::SplitIgnoresHeldRightHalf => 1 << 28,
            // D-211: a node that comes back from before its removal, a lease that answers a
            // collector, and a replica that comes back in its stream's term.
            RangeVariant::ReturnsBelowRemoval => 1 << 27,
            RangeVariant::LeaseAnswersACollector => 1 << 29,
            RangeVariant::ReturnsInTheStreamsTerm => 1 << 30,
            RangeVariant::EntryLeavesOutAddresses => 1 << 31,
            RangeVariant::StartIgnoresAddresses => 1 << 32,
            RangeVariant::LeaderTrustsItsFile => 1 << 33,
            RangeVariant::UnroutedAnswerDropped => 1 << 34,
            // D-181: a split's apply in two batches.
            RangeVariant::SplitNotAtomicWithDescriptor => 1 << 35,
            // D-228
            RangeVariant::SplitCreatesRightOnNonVoter => 1 << 23,
            // D-234
            RangeVariant::MoveNeverRetried => 1 << 36,
            // D-257
            RangeVariant::RebalancerIgnoresLeaders => 1 << 37,
            // D-249
            RangeVariant::ClientTakesAnyRefusal => 1 << 38,
            RangeVariant::SpanBeforeRecord => 1 << 39,
            // D-251: a placeholder's vote.
            RangeVariant::PlaceholderNeverVotes => 1 << 40,
            RangeVariant::PlaceholderVoteNotDurable => 1 << 41,
            RangeVariant::ReplicaForgetsPromise => 1 << 42,
            RangeVariant::VoteRequestNotKept => 1 << 43,
            // D-326
            RangeVariant::YoungRangeMarked => 1 << 69,
            RangeVariant::WordProvesAtOnce => 1 << 70,
            RangeVariant::ProofAtAnyGeneration => 1 << 71,
            RangeVariant::MarkedReplicaProves => 1 << 72,
            RangeVariant::LeaderlessRangeUntold => 1 << 73,
            RangeVariant::FrozenReplicaProves => 1 << 74,
            // D-262
            RangeVariant::OpenSplitsUnnamed => 1 << 44,
            // D-261
            RangeVariant::MergesByHand => 1 << 45,
            // D-255
            RangeVariant::ReplicaInTheWayWaits => 1 << 46,
            RangeVariant::RebalancerIgnoresTheCap => 1 << 47,
            RangeVariant::MergeDivergentReplicas => 1 << 48,
            RangeVariant::MergeBeforeRightApplied => 1 << 49,
            RangeVariant::MergeTakesLeftGeneration => 1 << 50,
            // D-267
            RangeVariant::MergeWithoutTheFence => 1 << 51,
            RangeVariant::RefusedEntryKeepsRecord => 1 << 52,
            RangeVariant::ServeAfterSubsume => 1 << 53,
            RangeVariant::UnfreezeBeforeAbortCommitted => 1 << 54,
            RangeVariant::MergeNotResumed => 1 << 55,
            RangeVariant::ChangeWhileFrozen => 1 << 56,
            // D-278
            RangeVariant::TakesInARow => 1 << 57,
            // D-277
            RangeVariant::RebalancerIgnoresDrains => 1 << 58,
            RangeVariant::RebalancerIgnoresQuarantine => 1 << 59,
            // D-276
            RangeVariant::JoinWithoutTheMerge => 1 << 60,
            RangeVariant::EndedRangeStandsInTheWay => 1 << 61,
            RangeVariant::LeaderNamesNoGeneration => 1 << 62,
            RangeVariant::ChangeOverAtItsCommit => 1 << 63,
            RangeVariant::AttemptTakenUpAtOnce => 1 << 64,
            // D-282
            RangeVariant::MetaReadAtEachApply => 1 << 65,
            RangeVariant::MetaRecordsOutliveInstall => 1 << 66,
            // D-289
            RangeVariant::WholeLineBeforeATake => 1 << 67,
            // D-294
            RangeVariant::MetaEndsAtAFailedSend => 1 << 68,
        }
    }

    /// Whether this variant is one of SHARD.md §10's twenty-eight, rather than a test
    /// instrument outside that count. Exhaustive, so a variant added later is
    /// classified before it compiles.
    #[must_use]
    pub const fn in_section_10(self) -> bool {
        match self {
            RangeVariant::TrustStaleDescriptor
            | RangeVariant::ApplyIgnoresSpan
            | RangeVariant::ClientIgnoresMismatch
            | RangeVariant::ReadCheckAtReceiptOnly
            | RangeVariant::MetaOverwritesByArrival
            | RangeVariant::IdBlockResumed
            | RangeVariant::UninitialisedReplicaVotes
            | RangeVariant::SnapshotOverlapsReplica
            | RangeVariant::RemoveBeforeCaughtUp
            | RangeVariant::JointBeforeCaughtUp
            | RangeVariant::PlaceholderAcknowledges
            | RangeVariant::CollectionAnswersNamedAsker
            | RangeVariant::LeaseAnswersACollector
            | RangeVariant::ReturnsBelowRemoval
            | RangeVariant::ReturnsInTheStreamsTerm
            | RangeVariant::RemovalNotDurable
            | RangeVariant::GcBeforeRemovalCommitted
            | RangeVariant::SplitNotAtomicWithDescriptor
            | RangeVariant::SplitCreatesRightOnNonVoter
            | RangeVariant::MoveNeverRetried
            | RangeVariant::RebalancerIgnoresLeaders
            | RangeVariant::MergeDivergentReplicas
            | RangeVariant::MergeBeforeRightApplied
            | RangeVariant::MergeTakesLeftGeneration
            | RangeVariant::ServeAfterSubsume
            | RangeVariant::UnfreezeBeforeAbortCommitted
            | RangeVariant::MergeNotResumed
            | RangeVariant::ChangeWhileFrozen => true,
            RangeVariant::AnyFreshNodeBootstraps
            | RangeVariant::IncarnationPerRangeStream
            | RangeVariant::RefillNotResent
            | RangeVariant::RefusedAfterRefill
            | RangeVariant::SplitLeavesGap
            | RangeVariant::RestartDropsRightHalves
            | RangeVariant::IncarnationFromRangeStream
            | RangeVariant::ClientRetriesRefuser
            | RangeVariant::ClientKeepsSeqPastPending
            | RangeVariant::SplitIgnoresHeldRightHalf
            | RangeVariant::AppliedCopyDropped
            | RangeVariant::MetaHintOutlivesItsLeader
            | RangeVariant::RefillTurnMovesTwice
            | RangeVariant::EntryLeavesOutAddresses
            | RangeVariant::StartIgnoresAddresses
            | RangeVariant::LeaderTrustsItsFile
            | RangeVariant::UnroutedAnswerDropped
            | RangeVariant::ClientTakesAnyRefusal
            | RangeVariant::SpanBeforeRecord
            | RangeVariant::PlaceholderNeverVotes
            | RangeVariant::PlaceholderVoteNotDurable
            | RangeVariant::ReplicaForgetsPromise
            | RangeVariant::VoteRequestNotKept
            | RangeVariant::YoungRangeMarked
            | RangeVariant::WordProvesAtOnce
            | RangeVariant::ProofAtAnyGeneration
            | RangeVariant::MarkedReplicaProves
            | RangeVariant::FrozenReplicaProves
            | RangeVariant::LeaderlessRangeUntold
            | RangeVariant::MergesByHand
            | RangeVariant::ReplicaInTheWayWaits
            | RangeVariant::OpenSplitsUnnamed
            | RangeVariant::RebalancerIgnoresTheCap
            | RangeVariant::MergeWithoutTheFence
            | RangeVariant::RefusedEntryKeepsRecord
            | RangeVariant::JoinWithoutTheMerge
            | RangeVariant::EndedRangeStandsInTheWay
            | RangeVariant::RebalancerIgnoresDrains
            | RangeVariant::RebalancerIgnoresQuarantine
            | RangeVariant::LeaderNamesNoGeneration
            | RangeVariant::ChangeOverAtItsCommit
            | RangeVariant::TakesInARow
            | RangeVariant::AttemptTakenUpAtOnce
            | RangeVariant::MetaReadAtEachApply
            | RangeVariant::MetaRecordsOutliveInstall
            | RangeVariant::WholeLineBeforeATake
            | RangeVariant::MetaEndsAtAFailedSend => false,
        }
    }

    /// The name a report prints.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            RangeVariant::TrustStaleDescriptor => "TrustStaleDescriptor",
            RangeVariant::ApplyIgnoresSpan => "ApplyIgnoresSpan",
            RangeVariant::ClientIgnoresMismatch => "ClientIgnoresMismatch",
            RangeVariant::ReadCheckAtReceiptOnly => "ReadCheckAtReceiptOnly",
            RangeVariant::MetaOverwritesByArrival => "MetaOverwritesByArrival",
            RangeVariant::IdBlockResumed => "IdBlockResumed",
            RangeVariant::AnyFreshNodeBootstraps => "AnyFreshNodeBootstraps",
            RangeVariant::IncarnationPerRangeStream => "IncarnationPerRangeStream",
            RangeVariant::UninitialisedReplicaVotes => "UninitialisedReplicaVotes",
            RangeVariant::SnapshotOverlapsReplica => "SnapshotOverlapsReplica",
            RangeVariant::RefillNotResent => "RefillNotResent",
            RangeVariant::RefusedAfterRefill => "RefusedAfterRefill",
            RangeVariant::SplitLeavesGap => "SplitLeavesGap",
            RangeVariant::RestartDropsRightHalves => "RestartDropsRightHalves",
            RangeVariant::IncarnationFromRangeStream => "IncarnationFromRangeStream",
            RangeVariant::ClientRetriesRefuser => "ClientRetriesRefuser",
            RangeVariant::ClientKeepsSeqPastPending => "ClientKeepsSeqPastPending",
            RangeVariant::RemoveBeforeCaughtUp => "RemoveBeforeCaughtUp",
            RangeVariant::JointBeforeCaughtUp => "JointBeforeCaughtUp",
            RangeVariant::PlaceholderAcknowledges => "PlaceholderAcknowledges",
            RangeVariant::CollectionAnswersNamedAsker => "CollectionAnswersNamedAsker",
            RangeVariant::LeaseAnswersACollector => "LeaseAnswersACollector",
            RangeVariant::ReturnsBelowRemoval => "ReturnsBelowRemoval",
            RangeVariant::ReturnsInTheStreamsTerm => "ReturnsInTheStreamsTerm",
            RangeVariant::RemovalNotDurable => "RemovalNotDurable",
            RangeVariant::GcBeforeRemovalCommitted => "GcBeforeRemovalCommitted",
            RangeVariant::SplitIgnoresHeldRightHalf => "SplitIgnoresHeldRightHalf",
            RangeVariant::AppliedCopyDropped => "AppliedCopyDropped",
            RangeVariant::MetaHintOutlivesItsLeader => "MetaHintOutlivesItsLeader",
            RangeVariant::RefillTurnMovesTwice => "RefillTurnMovesTwice",
            RangeVariant::EntryLeavesOutAddresses => "EntryLeavesOutAddresses",
            RangeVariant::StartIgnoresAddresses => "StartIgnoresAddresses",
            RangeVariant::LeaderTrustsItsFile => "LeaderTrustsItsFile",
            RangeVariant::SplitNotAtomicWithDescriptor => "SplitNotAtomicWithDescriptor",
            RangeVariant::SplitCreatesRightOnNonVoter => "SplitCreatesRightOnNonVoter",
            RangeVariant::MoveNeverRetried => "MoveNeverRetried",
            RangeVariant::ClientTakesAnyRefusal => "ClientTakesAnyRefusal",
            RangeVariant::SpanBeforeRecord => "SpanBeforeRecord",
            RangeVariant::RebalancerIgnoresLeaders => "RebalancerIgnoresLeaders",
            RangeVariant::UnroutedAnswerDropped => "UnroutedAnswerDropped",
            RangeVariant::PlaceholderNeverVotes => "PlaceholderNeverVotes",
            RangeVariant::PlaceholderVoteNotDurable => "PlaceholderVoteNotDurable",
            RangeVariant::ReplicaForgetsPromise => "ReplicaForgetsPromise",
            RangeVariant::VoteRequestNotKept => "VoteRequestNotKept",
            RangeVariant::YoungRangeMarked => "YoungRangeMarked",
            RangeVariant::WordProvesAtOnce => "WordProvesAtOnce",
            RangeVariant::ProofAtAnyGeneration => "ProofAtAnyGeneration",
            RangeVariant::MarkedReplicaProves => "MarkedReplicaProves",
            RangeVariant::FrozenReplicaProves => "FrozenReplicaProves",
            RangeVariant::LeaderlessRangeUntold => "LeaderlessRangeUntold",
            RangeVariant::MergesByHand => "MergesByHand",
            RangeVariant::ReplicaInTheWayWaits => "ReplicaInTheWayWaits",
            RangeVariant::OpenSplitsUnnamed => "OpenSplitsUnnamed",
            RangeVariant::RebalancerIgnoresTheCap => "RebalancerIgnoresTheCap",
            RangeVariant::MergeDivergentReplicas => "MergeDivergentReplicas",
            RangeVariant::MergeBeforeRightApplied => "MergeBeforeRightApplied",
            RangeVariant::MergeTakesLeftGeneration => "MergeTakesLeftGeneration",
            RangeVariant::ServeAfterSubsume => "ServeAfterSubsume",
            RangeVariant::UnfreezeBeforeAbortCommitted => "UnfreezeBeforeAbortCommitted",
            RangeVariant::MergeNotResumed => "MergeNotResumed",
            RangeVariant::ChangeWhileFrozen => "ChangeWhileFrozen",
            RangeVariant::MergeWithoutTheFence => "MergeWithoutTheFence",
            RangeVariant::RefusedEntryKeepsRecord => "RefusedEntryKeepsRecord",
            RangeVariant::JoinWithoutTheMerge => "JoinWithoutTheMerge",
            RangeVariant::EndedRangeStandsInTheWay => "EndedRangeStandsInTheWay",
            RangeVariant::RebalancerIgnoresDrains => "RebalancerIgnoresDrains",
            RangeVariant::RebalancerIgnoresQuarantine => "RebalancerIgnoresQuarantine",
            RangeVariant::LeaderNamesNoGeneration => "LeaderNamesNoGeneration",
            RangeVariant::ChangeOverAtItsCommit => "ChangeOverAtItsCommit",
            RangeVariant::TakesInARow => "TakesInARow",
            RangeVariant::AttemptTakenUpAtOnce => "AttemptTakenUpAtOnce",
            RangeVariant::MetaReadAtEachApply => "MetaReadAtEachApply",
            RangeVariant::MetaRecordsOutliveInstall => "MetaRecordsOutliveInstall",
            RangeVariant::WholeLineBeforeATake => "WholeLineBeforeATake",
            RangeVariant::MetaEndsAtAFailedSend => "MetaEndsAtAFailedSend",
        }
    }
}

impl fmt::Display for RangeVariant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// A set of [`RangeVariant`]s, shaped like
/// [`NodeVariants`](crate::variant::NodeVariants) and [`ananke_raft::core::Variants`]
/// so the three read alike where a scenario configures them. The empty set is the
/// correct range layer (D-045), and a set turns off exactly its members' fixes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RangeVariants(u128);

impl RangeVariants {
    /// Draw an incarnation at a split, a snapshot creation or a re-seed.
    pub(crate) fn new_incarnation<E: ananke_env::Environment>(self, env: &E, range: u64) -> u64 {
        use ananke_env::Rng;
        let draw = if self.contains(RangeVariant::IncarnationFromRangeStream) {
            env.fresh_range_rng(range).next_u64()
        } else if self.contains(RangeVariant::IncarnationPerRangeStream) {
            env.range_rng(range).next_u64()
        } else {
            env.rng().next_u64()
        };
        draw.max(ananke_raft::store::FIRST_INCARNATION + 1)
    }

    /// The correct range layer: no variant.
    #[must_use]
    pub const fn correct() -> Self {
        Self(0)
    }

    /// The range layer with exactly these variants.
    #[must_use]
    pub const fn of(variants: &[RangeVariant]) -> Self {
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
    pub const fn contains(self, variant: RangeVariant) -> bool {
        self.0 & variant.bit() != 0
    }

    /// Whether this is the correct range layer.
    #[must_use]
    pub const fn is_correct(self) -> bool {
        self.0 == 0
    }

    /// The set with `variant` added.
    #[must_use]
    pub const fn with(self, variant: RangeVariant) -> Self {
        Self(self.0 | variant.bit())
    }
}

impl fmt::Display for RangeVariants {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_correct() {
            return f.write_str("correct");
        }
        let mut first = true;
        for variant in RangeVariant::BUGS {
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

    /// SHARD.md §10's table, row by row: the names a variant classified as one of
    /// §10's must carry, and an instrument must not.
    const SECTION_10: [&str; 28] = [
        "SplitNotAtomicWithDescriptor",
        "ApplyIgnoresSpan",
        "ReadCheckAtReceiptOnly",
        "TrustStaleDescriptor",
        "ClientIgnoresMismatch",
        "SnapshotOverlapsReplica",
        "UninitialisedReplicaVotes",
        "PlaceholderAcknowledges",
        "SplitCreatesRightOnNonVoter",
        "IdBlockResumed",
        "MergeDivergentReplicas",
        "MergeBeforeRightApplied",
        "MergeTakesLeftGeneration",
        "ServeAfterSubsume",
        "UnfreezeBeforeAbortCommitted",
        "MergeNotResumed",
        "ChangeWhileFrozen",
        "RemoveBeforeCaughtUp",
        "JointBeforeCaughtUp",
        "GcBeforeRemovalCommitted",
        "CollectionAnswersNamedAsker",
        "LeaseAnswersACollector",
        "ReturnsBelowRemoval",
        "ReturnsInTheStreamsTerm",
        "RemovalNotDurable",
        "MoveNeverRetried",
        "RebalancerIgnoresLeaders",
        "MetaOverwritesByArrival",
    ];

    #[test]
    fn every_variant_takes_a_bit_of_its_own_and_says_whether_it_is_one_of_section_10s() {
        let mut seen = 0u128;
        for variant in RangeVariant::BUGS {
            assert_eq!(seen & variant.bit(), 0, "{variant} shares a bit");
            seen |= variant.bit();
        }
        // D-097's three for routing, D-098's one for the meta range, D-099's one for
        // the range-id blocks, D-109's one for placeholders, D-110's one for the
        // overlap rule, D-131's one for the read check, D-168's one for a move, D-169's
        // one for its learner, D-170's second one for placeholders, D-166's one for a
        // leader's answer to a collector, D-211's three, for what that answer rests on
        // and for how the node comes back, D-167's one for the deletion itself, D-181's one
        // for a split's batch, D-228's one for a split on a learner, D-229's one for a
        // deletion on an entry that has not committed, D-234's one for a move that came to
        // nothing, D-257's one for a rebalancer without leaders, D-267's three and D-271's four
        // for a merge, all of them §10's; and
        // the two instruments PROPOSED D-108 moved here from the node's set, D-113's one for D-092's
        // refill,
        // PROPOSED D-137's one for its retry, PROPOSED D-140's one for check 19, PROPOSED
        // D-141's one for check 8's right half, D-165's one for a repeated incarnation,
        // D-195's two, for the client as built and for K3 as first ruled, D-214's one
        // for a split's apply as built, D-209's two and D-210's one for the `meta`
        // task and its commands as they were, D-223's three for a voter's address,
        // D-230's one for an answer without a route, D-251's four for a placeholder's
        // vote, D-255's one for a replica in the way of a new one, D-262's one for the names of
        // open splits, D-265's one for a cap that counts nothing in flight, D-269's two for what a
        // leader tells the rebalancer, and D-277's two for a node that it takes for any other,
        // none of them §10's.
        // Neither are D-261's one, by which a run carries a merge out by hand, D-267's two, by
        // which a range does without the fence of a merge and a write that was refused for now keeps
        // its record, D-272's one, by which no merge ends a range for a node that slept through it,
        // D-276's one, by which a server joins a range without its last merge, D-278's one for takes
        // in a row, D-281's one, by which a leader takes up a merge that it may have to give up,
        // D-282's two for the records of `meta` that the apply task keeps, D-289's one for a
        // whole line of jobs before a take, D-294's one for a send that fails, and D-326's six for a
        // range that was made after the loss.
        assert_eq!(RangeVariant::BUGS.len(), 75);
        for variant in RangeVariant::BUGS {
            assert_eq!(
                variant.in_section_10(),
                SECTION_10.contains(&variant.name()),
                "{variant} is classified against SHARD.md §10's table"
            );
        }
        let counted = RangeVariant::BUGS
            .iter()
            .filter(|variant| variant.in_section_10())
            .count();
        assert_eq!(counted, SECTION_10.len(), "every variant of §10 is built");
        // The instruments outside the count, by name: the two the node's set held
        // until D-108, each a rule of the range layer's broken (§2's bootstrap writer,
        // a replica's incarnation at its creation), D-113's (D-092's refill), D-137's
        // (D-092's retry), D-140's (check 19's, the owner's ruling on D-093) and D-141's
        // (the right halves a restart drops), D-165's repeated incarnation, D-195's
        // client as built and K3 as first ruled, D-214's split as built, D-210's and
        // D-209's, which keep the `meta` task and its commands as they were, D-223's
        // three for a voter's address, D-230's one for an answer without a route, D-251's
        // four for a placeholder's vote, D-255's one for a replica in the way of a new one,
        // D-261's for a merge by hand, which breaks no rule, D-267's two for a merge without the
        // fence and for the record of a refused write, D-269's two for what a leader tells the
        // rebalancer, D-272's for a range that was merged away, D-278's for takes in a row,
        // D-289's for a whole line of jobs before a take, and D-294's for a send that fails.
        let instruments: Vec<&str> = RangeVariant::BUGS
            .iter()
            .filter(|variant| !variant.in_section_10())
            .map(|variant| variant.name())
            .collect();
        assert_eq!(
            instruments,
            [
                "AnyFreshNodeBootstraps",
                "IncarnationPerRangeStream",
                "RefillNotResent",
                "RefusedAfterRefill",
                "SplitLeavesGap",
                "RestartDropsRightHalves",
                "IncarnationFromRangeStream",
                "ClientRetriesRefuser",
                "ClientKeepsSeqPastPending",
                "SplitIgnoresHeldRightHalf",
                "AppliedCopyDropped",
                "MetaHintOutlivesItsLeader",
                "RefillTurnMovesTwice",
                "EntryLeavesOutAddresses",
                "StartIgnoresAddresses",
                "LeaderTrustsItsFile",
                "UnroutedAnswerDropped",
                "ClientTakesAnyRefusal",
                "SpanBeforeRecord",
                "PlaceholderNeverVotes",
                "PlaceholderVoteNotDurable",
                "ReplicaForgetsPromise",
                "VoteRequestNotKept",
                "YoungRangeMarked",
                "WordProvesAtOnce",
                "ProofAtAnyGeneration",
                "MarkedReplicaProves",
                "FrozenReplicaProves",
                "LeaderlessRangeUntold",
                "RebalancerIgnoresTheCap",
                "RebalancerIgnoresDrains",
                "RebalancerIgnoresQuarantine",
                "MergesByHand",
                "ReplicaInTheWayWaits",
                "OpenSplitsUnnamed",
                "MergeWithoutTheFence",
                "RefusedEntryKeepsRecord",
                "JoinWithoutTheMerge",
                "EndedRangeStandsInTheWay",
                "LeaderNamesNoGeneration",
                "ChangeOverAtItsCommit",
                "TakesInARow",
                "AttemptTakenUpAtOnce",
                "MetaReadAtEachApply",
                "MetaRecordsOutliveInstall",
                "WholeLineBeforeATake",
                "MetaEndsAtAFailedSend",
            ],
            "the range layer's instruments outside §10's count"
        );
        // No range variant is also a node variant: the two sets share no name.
        for variant in RangeVariant::BUGS {
            assert!(
                !crate::variant::NodeVariant::BUGS
                    .iter()
                    .any(|node| node.name() == variant.name()),
                "{variant} is in both sets"
            );
        }
    }

    #[test]
    fn a_set_holds_what_it_was_given_and_nothing_else() {
        let set = RangeVariants::of(&[
            RangeVariant::TrustStaleDescriptor,
            RangeVariant::ApplyIgnoresSpan,
        ]);
        assert!(set.contains(RangeVariant::TrustStaleDescriptor));
        assert!(set.contains(RangeVariant::ApplyIgnoresSpan));
        assert!(!set.contains(RangeVariant::ClientIgnoresMismatch));
        assert!(!set.is_correct());
        assert!(RangeVariants::correct().is_correct());
        assert_eq!(RangeVariants::default(), RangeVariants::correct());
        assert_eq!(set.to_string(), "TrustStaleDescriptor+ApplyIgnoresSpan");
        assert_eq!(RangeVariants::correct().to_string(), "correct");
        assert_eq!(
            RangeVariants::correct()
                .with(RangeVariant::TrustStaleDescriptor)
                .with(RangeVariant::ApplyIgnoresSpan),
            set
        );
    }
}

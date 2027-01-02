# RAFT.md — ananke's Raft

_Status: approved 2026-09-05, with the lease section rewritten as approved. Each
implementation stage turns its part into a DECISIONS.md entry as it lands: A and B on
2026-09-05 and 2026-09-06 (D-025, D-026, D-027), C on 2026-09-06 (D-028), D on
2026-09-08 (D-029, with D-032 and D-033), E on 2026-09-09 (D-030, with D-035 to
D-038); the entries since are D-039 and D-041 to D-049. This document describes the
server as those entries leave it._

**A stated assumption.** Raft's safety argument here assumes the disk is honest about
`fsync`: a sync the disk acknowledged but did not do loses the hard state or the log's
tail, and that loss is undetectable by construction from the server's own disk, so a
server that comes back short of what it promised can vote twice in a term or drop a
committed entry. The sweep runs with `p_durable = 1` for that reason (D-026); bit rot
and torn writes stay on, and the engine's checksums turn them into a refusal. What can
be done instead, recovery that knows the protocol and repairs the local log from the
other replicas, is Alagappan et al., *Protocol-Aware Recovery for Consensus-Based
Storage* (FAST 2018), issue #23.

Sources of truth, in order: Ongaro and Ousterhout, *In Search of an Understandable
Consensus Algorithm* (USENIX ATC 2014), cited as the paper; Ongaro, *Consensus: Bridging
Theory and Practice* (PhD thesis, 2014), cited as the thesis, for everything the paper
defers; moirae's [docs/RAFT.md](https://github.com/pchrysostomou/moirae/blob/main/docs/RAFT.md),
whose ten rules that are almost always implemented incorrectly apply here word for word
and are not repeated. Where this document and those disagree, they win, but for the
first: a lease needs two exceptions to it (§1, D-028 and D-215). SPEC §3 fixes the
variant; this document says how.

## 1. The variant

The base is Figure 2 of the paper with the thesis' extensions. Every rule below names
its source.

**Pre-vote (thesis §9.6).** A follower whose election timer fires does not increment
its term. It sends `PreVote { term: current + 1, last_log }` and becomes a candidate
only on a majority of pre-votes granted. A node grants a pre-vote only if it has not
heard from a leader within its own minimum election timeout and the candidate's log is
at least as up to date as its own (the §5.4.1 restriction, applied twice). For one such
timeout after its start it grants none, since it can have heard from one just before
(D-215, below). Terms therefore rise only when an election can succeed, and a node
rejoining from a partition cannot depose a working leader. The same test, "heard from a
leader within the timeout", is what a leader uses to step down when it loses contact with
a majority (check quorum), so a leader on the wrong side of a partition stops serving. A
server on a store a re-seed rebuilt grants no pre-vote and no vote for the rest of its
life on that store, since the state it lost may have held a vote in a term it cannot know
(D-035, §3). Under `rebuilt_stores_vote` it is silent only until its leader has told it that it
holds its own committed fence (D-315, below).

**Persistence discipline (paper Figure 2, thesis §3.8).** Current term, the vote and
the log are durable before any message that depends on them is sent. In ananke that is
one `WriteBatch` with `sync: true` against the engine, awaited, and only then the
send. The node task structure in §3 makes this the shape of the code, not a comment.
Crashes in the simulator land between two polls, so a crash between the persist and
the send is a run the sweep takes, and the variant that sends first is caught.

**Log replication with batching and pipelining (paper §5.3, thesis §10.2).** A leader
sends up to `max_batch` entries per `AppendEntries` and keeps up to `max_inflight`
requests outstanding per follower, advancing `next_index` optimistically. An append is cut
by its bytes too (D-329): it ends before the entry that would take it over
`max_append_bytes`, 1 MiB, counted as `log_bytes` counts them, and has one entry at least. A
message above `MAX_FRAME_LEN` is never sent, and 64 large entries can be more than that. A
command that is longer than `max_command` would not fit into an append of its own, so the
core refuses it before it is in the log, and the client hears `TooLarge`. An entry that a log
has already, from an earlier version, is sent if it fits a frame. If it does not, its group
answers nothing until another server leads. A server that makes a message above a frame
traces `RaftMessageTooLarge`, and the invariants' checker takes that for a violation.
A follower's
response carries `match_index = prev_log_index + entries.len()`, moirae's deviation D1,
and the leader's `match_index` is monotone: a stale or duplicated response can only
propose a value already passed. On a rejection the leader resets `next_index` for that
follower to the rejection's hint (the follower's last index plus one, or the first index
of the conflicting term) and drops what was in flight past it. From then on it probes
with one message at a time until a success, and a rejection of anything but the
outstanding probe is stale and ignored: the pipeline's other messages are rejected too,
each with an older `prev_index` carried back in the response, and acting on each would
restart the probe as many times, which is a flood the sweep found (D-026). A hint is 1 at
least, but for the rejection of an append of an earlier term. That one has a hint of 0, and
the leader takes nothing from it (below, D-215). Conflicts
truncate only from the first genuinely conflicting entry (rule 3), and only a follower
truncates; a leader appends (rule 8).

A follower's log can lose entries it acknowledged: a refused server is rebuilt from a
snapshot that may end below what a leader matched on its lost store (§3). So the
leader's `match_index` is monotone for one store, not for one follower (D-042). Every
store carries a store incarnation, 1 for a store started fresh, carried across an
install into a live store, and drawn afresh, never 1, for a store a re-seed rebuilt;
`AppendEntriesResponse` and `InstallSnapshotResponse` carry the responder's, 0 from a
one-group refused server, which has no store at all. The incarnation says *which*
store answered and nothing about whether it holds anything: whether the answerer is a
refused server is a mark of its own on `AppendEntriesResponse`, in the same byte as
`success` (PROPOSED D-087). A leader records the number each follower's
`AppendEntriesResponse` carries, and the one an `Installed` answer carries; chunk
acknowledgements go to the snapshot task, which does not read the number and tells the
core only that a stream progressed (D-049). The first
answer only records. An answer carrying a different one resets that follower's progress before the answer is otherwise processed —
`match_index` to 0, `next_index` to one past the leader's last index, the pipeline, the
probe and any snapshot designation cleared, traced `RaftProgressReset` — and the leader
replicates to it at once, as on a heartbeat, so a rejection's hint walks the probe back
from where the rebuilt log ends rather than from a match that log no longer holds. An
install's completion resets the same way before its match is recorded. The numbers are
compared for inequality only.

**Commit (paper §5.4.2).** The commit index advances to the highest index replicated on
a majority whose term is the leader's current term, and to nothing older on its own.
A new leader appends a no-op entry for its term at once (thesis §6.4), so earlier
entries commit without waiting for a client. A server can also be told that an entry is
committed by a node that applied it, beside the log's own messages (`Input::Committed`;
D-262). A log that holds an entry of that index and term is the committed one up to there
(paper §5.3), and the commit index goes up to it. An entry of another term, or an index past
the log, raises nothing, and no commit index goes back. A leader takes nothing from such a
word: it commits by its own count alone.

A follower that lost its store counts for this again only behind a *fence* (#348, D-212).
The lost store may have voted for a candidate of a higher term that this leader has not
heard of, and the store that the re-seed built (§3) cannot know it. So it says what it
knows: each of its `AppendEntriesResponse`s carries the *re-seeded mark*. A leader that
gets the mark in an answer of its own term, from a voter or a learner for which it has no
fence in this term, appends a no-op, the follower's fence, and traces `RaftFenced`. Only
then does it count anything of the answer. Until its commit index reaches the fence,
the follower is in no majority of this leader, neither for a commit nor for check quorum,
and it helps no other follower's fence. Once the fence is committed without the follower, a
majority holds an entry that is younger than the loss. Every candidate that the lost store
voted for had its log fixed before the loss, so it lacks that entry, and each majority of
votes has a server that refuses it. From then on the follower counts as any other does.

The leader then says so, with `settled` on its `AppendEntries` to that follower. Where the
messages name stores (`names_stores`, D-312), that append names the store whose loss it is, by
the number that the leader heard from the follower, and a store with another number takes the
append without the word. The
follower takes the word only from the leader of its own term, stores it beside its
quarantine in the batch that stores the term, and answers without the mark from then on. No
later leader needs a fence for that store. The follower stays quarantined: the word says
that the lost vote is harmless and not what it was. The word belongs to the store. A
restart keeps it and so does an install into that store, and the next store that a re-seed
builds starts without it. A leader remembers no fence beyond its term, and none for a server
that a change of the voters brings back.

*A rebuilt store votes again* where a host sets `rebuilt_stores_vote` beside `names_stores`
(D-315); without both nothing of this paragraph holds. The leader then says the word only once
the fence is committed **and** that store holds it (`matched`), in an append of its own kind
that says so. The store that takes it traces `RaftVotesAgain` and is a store like any other from
then on: it votes, stands, confirms and promises, and it keeps that over a start and over an
install. At a start it owes the longest promise, as each voter does (D-215). Both halves are
needed. A candidate that the lost store voted for lacks the fence, so a majority that holds the
fence refuses it; and one that lacks what was committed before the loss is refused by the store
itself only when that store holds the fence. Such a store may have voted before it is lost too,
so each store of a follower has a fence of its own, by its number. A follower that answers with
the number 0 has no store yet and gets no fence. A follower counts for commit and for check
quorum if its last answer in this term had no mark or if the fence of the store that it answers
from is committed; one of which the leader knows neither does not count. A change of the voters
waits for every open fence, whichever store of the follower it is for, and for a follower that
does not count, unless that one has been silent for twice the minimum election timeout or answers
without a store: a server that is gone, or has no store, does not hold up the change that takes
it out. What such a change waits for is below (D-317). So a leader whose follower has just
lost a store that voted loses its office if no other majority answers it.
[VOTES_AFTER_A_LOSS.md](VOTES_AFTER_A_LOSS.md) has the rule by itself, the proof that it is safe,
and what goes wrong without each of its parts.

*The word keeps an index* (D-316): the one at which the store's own log ended as the word came. It is
stored in the batch of the word, and it does not lie before the fence, since the store holds that by
then. A start and an install into the store hand both back, and a later word never lowers the index. A
word with no index on the disk is none: the store gives its mark again and is told anew. A start and an
install also say the word once more in the trace (`RaftVotesAgain` with `restored`), because a crash can
keep the first one out of the trace when it is on the disk already.

*The right half of a split* on such a store takes the store's mark (SHARD.md §5, D-130) unless the split's
entry lies behind that index. An entry behind it lies behind the fence too, so it was made after the loss,
and no store of this server had a vote in the right half before. A word alone does not say so: a split can
be in the log before the word comes and apply after it. A right half with a mark gets a fence and a word of
its own, in its own log.

The rest of this section holds under both rules. Until the fence is committed, and while no majority
can form without the follower, its leader commits nothing. So a group of three whose third
server is away waits for that server: the lost vote and that server's could together have
elected somebody (D-212).

**Reads (thesis §6.4).** Two paths, both linearizable by construction and both
checked by the linearizability checker, never assumed.

*Read-index* is the baseline. A leader records its commit index as the read index,
confirms it is still leader by receiving answers from a majority to appends that it sent
after the read arrived, waits until its applied index reaches the read index, and serves
the read from the engine at that state. A rejection is such an answer as much as a success
is, and a read that it confirms is served on it (D-231): a follower that is being fed a
snapshot rejects every heartbeat until its install has ended. If the leader has not yet
committed an entry of its term, it waits for the no-op.

A leader refuses a read it can never confirm (the owner's ruling, 2026-11-06;
D-129). It keeps, per follower, whether the follower's latest AppendEntries answer echoed
zero (below, and §3): it sets that on such an answer, clears it on an answer with any
other echo, and forgets it at a new store incarnation (D-042), since it says something of
the store that answered and not of the next one. A follower that has not answered that way
counts as able to confirm, a crashed, partitioned or silent one included, since a read
waiting on it is the transient the simulator's bound on registered reads was measured over
(§3, D-076). While the
leader and the followers able to confirm form no majority of every voter set in force, of
each set while a change is joint, a read no lease covers is refused at once with no
leader named, and pending reads no round can confirm are dropped as soon as an answer
shows it. The one-group server answers both `NotLeader` naming nobody: naming itself would
send a client that follows hints straight back. The node takes a refused read's
registration back at the step (D-076) and answers a dropped one the same `NotLeader`.
A read the lease or a majority already confirmed still waits only for its state, and one
whose acknowledgements still make a majority with those able stays. Writes are untouched:
the same followers count for commits and for check quorum (§3, D-035), each behind its
fence (above), which is what keeps such a leader in office, and nothing but a change of
membership gets it out of this state: an operator replaces such a follower by a server with
a new id (§3).

*Reads share a round (D-297).* Where no lease may answer a client's read, every read needs a
round, and one round for reads is under way at a time. A read that comes meanwhile waits, and when
a majority has answered that round one round begins for all that wait. An answer counts for a read
only if its append left after the read came. A majority can have answered an earlier append and
elected another leader since, and that one can have answered a write. The clock's reading does not
tell the two apart, since the leader's machine can have stood still in between, and its clock with
it. So the leader gives each read a time of its own: one more than what the clock reads, and than
the time of every read before. An append carries the latest of these times, or what the clock reads
when it leaves, whichever is more, and its answer gives that back. The answer counts from the read's
time on, and an append that left before the read came carries less. Any later append confirms the
read, a heartbeat or one with entries too, so a round that is lost holds nobody longer than until
the next heartbeat. The round has no state of its own: it is under way while a read that it was sent
for has no majority of the voter sets in force. It ends with its leader's office.

*Lease reads* skip the heartbeat round while a lease holds, where the server's
configuration lets them (`lease_reads`, below). The lease is granted by
followers, not assumed from the clock alone: every `AppendEntries` response says "I
will not grant a vote or a pre-vote to anyone before my election timer next fires,
which is at least `election_timeout_min` after this message's request was sent as I
measure time". The leader computes `lease_end` from the time it sent the acknowledged
request, by its own clock, as `sent + election_timeout_min × (1 − drift_bound) −
heartbeat_margin`, over the earliest such time among a majority. A read arriving
before `lease_end` is served at the commit index without the round.

A read can ask for the round although the lease holds, and one does: the question of a
replica that deletes itself on the answer (SHARD.md §7, step 5; D-211). The lease runs by
the leader's own clock, and the guard below is not shown to be sufficient. A stale read is
one wrong answer. A deletion cannot be undone. Where the server's lease answers reads, a read that
takes a round has what the clock reads as its time, and no more. An append that left at that same
reading counts for it, though the machine can have stood still in between (D-297).

*What a lease assumes of a machine that stands still (D-296).* The bound on drift is about
clocks that run. The clock of a machine that sleeps stops with it, and so does the clock of
a virtual machine that its host has paused. The leader does not know then that time has
passed. Its lease outlasts the promises behind it, and a read by it can miss a write that
another leader has answered meanwhile. The guard below comes too late, since only the next
answer of a follower shows it that something moved, and no clock inside a paused virtual
machine can notice the pause. So the lease answers a client's read only on a server whose
configuration says `lease_reads`. It has to stay off on a machine that can be put to sleep,
paused, moved to another host or restored. Without it a read takes the round, which asks
nothing of the clock but that it never goes back. The switch is about reads alone. A follower
keeps its promise whatever its own switch says, since its leader may be a server that reads
by a lease. A leader that is the only voter answers at once either way. A machine that is set
back to an earlier state has lost a part of its log, and neither path helps there: it is a
server whose store lost state (§3).

The lease assumes bounded clock rate drift between the leader and each follower over
one lease period, and the simulator will run with drift beyond `drift_bound` on some
seeds (SPEC §3). The leader guards against what it assumed: every response also
carries the follower's local time, and the leader keeps, per follower, the offset
between the follower's clock and its own as seen at each response. The guard is
conservative. Heartbeat responses carry network delay, and delay jitter is
indistinguishable from clock movement in either direction, so the leader revokes its
lease on any observed movement of a follower's offset beyond `drift_bound × elapsed`,
jitter included, and serves reads by read-index until a fresh majority of responses
shows the offsets steady again. A spurious revoke costs one read-index round trip; a
missed one costs a stale read. No argument here establishes that the guard is
sufficient. Lease safety is established by the sweep, as the sixth invariant in §2:
in every seed where the simulator's drift exceeds the configured bound, either the
guard revoked the lease before the lease read, or the linearizability checker reports
the stale read and the run fails. The sweep runs the drift violation with the guard on,
where the invariant must hold on every seed, and with the guard off,
`Variant::LeaseTrustsTheClock`, where the checker must catch a stale read on some.

As built (D-028): a request carries the leader's clock at its sending, `sent`, and the
response echoes it and adds the follower's clock, `local`; the offset the guard sees
is `local − sent`, which includes the one-way delay. The guard takes the fastest
response of each window of `guard_window` as the window's observation, the way an NTP
clock filter does, and compares it with the first window's: movement beyond
`drift_bound` times the time between the two windows revokes, and what jitter the
fastest response still carries counts as movement. A follower is trusted only from its
first steady comparison, so a fresh leader serves by read-index for two windows. The
promise a follower's response makes runs from `sent`: the minimum election timeout
less one tick, scaled down by the bound, less a tick of margin. The lease is the
promise, among trusted followers, that a majority with the leader expires latest. The
promise holds because a follower that has heard from its leader within its minimum
election timeout ignores a vote request altogether, term and all (thesis §6.4.1): with
pre-vote, a candidate that reached a real election already has a majority that has not
heard. A vote request marked as a leadership transfer (thesis §3.10) is the one
exception, since the leader asked for it: `TimeoutNow` makes the target campaign at
once without a pre-vote, and the sweep uses it to hand leadership to the server with
the slowest clock, the only way such a server ever leads. A server on a re-seeded store that
does not vote again (D-315) makes no promise (D-035): its responses echo zero, and the leader counts such a
response for nothing in the lease or a read-index round, since that server grants votes
to nobody and a vote majority need not cross it. A leader whose followers' latest answers
leave it no majority refuses the reads no lease covers (above, D-129).

*When a lease ends, and what keeps a promise (D-215).* A lease ends when its time runs
out, when the guard revokes it, when its leader steps down, and when its leader hands
over. A leader that has sent `TimeoutNow` has no lease for the rest of its term, since
its followers vote for the server that it asked, whatever they promised. Its reads take a
heartbeat round. A promise made later in that term does not bring the lease back, since
the marked request can be under way for any time. While a leader is the only voter it has
a lease all the same. It needs no promise, since nobody else can be elected without its
vote, and a round would have nobody to ask. The mark is for the one election that the
leader asked for. If the server is not elected, its next election is an ordinary one, and
its voters keep their promises.

*A leader takes no new write while it hands over (D-250).* From the operator's request on it
refuses a write and a change of voters, as a server that does not lead does, and names the
server that is to take over (thesis §3.10). A write that came between the last append and
the vote request would make the leader's own log the better one, and it would refuse its
vote. The hand-over ends with the leader's office. If nobody has taken over after one
minimum election timeout by the leader's own ticks, or if the other server is no voter any
more, the leader takes writes again. Its lease does not come back in that term (D-215). Its
own entries go on meanwhile, and so does a change that it had accepted before.

A promise is in the memory of the follower's process, and it outlives that process. So a
server that starts keeps the longest one that it can have made: for one minimum election
timeout, by its own ticks from its start, it ignores vote requests and refuses pre-votes,
as if it had just heard its leader. The marked request of a hand-over passes, as it passes
any promise. A core that takes the place of another one in a running process, as after an
install, is a start too. Three kinds of server have promised nothing and do not wait: one
in term 0, which no leader has reached; one on a re-seeded store that does not vote again;
and the right half that a split has just made, which has never run.

No answer lifts a promise. A follower within its promise ignores a response in a later
term. It answers what the server sent in an earlier term, as a candidate or a leader, and
nothing waits for it. With its term the follower would forget its leader and vote for
anyone. This and the vote request above are the two exceptions to the rule that a higher
term makes a follower of anyone. What a leader of a later term sends does lift the
promise: that leader has been elected already, so the lease of the earlier one is over.

A core counts its promise in ticks, from the step that took the leader's append. The loop
that steps it can be late, because it waited for its disk or because its process did not
run. Then ticks are due and appends wait. An append of the core's own term or of a later
one waits until the ticks that were due when the loop took it are stepped, all but the last.
If older ticks came after it they would count against its promise, which would end while the
lease still runs. One may, since the lease is short of the promise by a tick for that, its
margin. `crates/ananke-raft/src/ticker.rs` has the sum. The loop draws nothing for this.
Nothing else waits, since a leader needs the answers of its followers to stay in office. An
append of an earlier term does not, since the core refuses it whatever comes first, and that
promises nothing. On the node the whole round waits if an append in it does (§3).

The answers of a majority can wait in the inbox of a late loop while the tick is due that
ends the leader's window of check quorum. So before the loop steps a tick it asks the core
whether that tick would end its office for want of answers. If it would, the loop steps the
answers to that office which wait in the inbox, the oldest first, until the tick would not
end it any more or none is left. Then it steps the tick (D-279). What counts is the core's
judgement, as for every answer. Nothing else is taken before its turn, an append least of
all, so the rule on promises above stays as it is. It helps a leader whose loop was busy
while its process went on. Where the process itself stood still, the ticks of a whole window
can be due at once. No heartbeat left in that window, so nobody has answered in it, and the
office ends. `crates/ananke-raft/src/ticker.rs` has this rule too.

A leader counts the answers to its present office only. If it led before, one of its old
appends can reach a follower that is in the new term already. The follower refuses it in
that term, and echoes its `sent`. That says nothing about a promise to this office. It can
be the reading of an earlier process's clock, and a clock starts with its process (D-013).
Nor does the place that the old append named say where the follower's log ends. So the
leader takes nothing from such an answer: no promise, no confirmation of a read, no sign of
life, and no word about the log or the store. It knows the answer by its hint of 0.

**Membership changes by joint consensus (thesis §4.3).** A change from C_old to C_new
is two log entries: `C_old,new` and, once that is committed, `C_new`. While the joint
entry is in the log, uncommitted or committed, elections and commits need majorities
of both configurations. A server uses the latest configuration entry in its log,
committed or not. A leader that is not in C_new steps down once `C_new` is committed,
and does not count itself for the majorities that commit it. Servers being added first
catch up as non-voting learners (thesis §4.2.1): they receive entries and snapshots but
count for nothing until a round of replication to them takes less than an election
timeout, at which point the leader proposes the joint entry, if every fence that it raised
(above) is committed. In a range the joint entry also waits until the leader knows where
each server is that the change adds, or that nobody has a record of it. If it had to wait
for that, each server that had caught up runs one round more (D-223). In a range that has
merged another one it waits in the same way until the host has said that each server which
the change adds is past the last merge that the leader has applied (SHARD.md §7, D-276).
That word counts for this change and for the store that the server has now. On accepting a
change that adds servers the leader appends a no-op of its term, and the learners' first
round runs to it: only an answer to an append sent
after the acceptance acknowledges it, so an answer sent before, such as one a removed
server's old store sent and the wire held until the server was added back on a new
store, ends no round; a later round runs to the leader's last index when it starts
(D-196). Each round is judged on the match index of the answer itself. The no-op is the
catch-up's one mark on the log, but for a learner that lost its store (below), and the
catch-up is otherwise the leader's alone and volatile (D-032): the learners, their
rounds and the target voters live in the core of the leader that accepted the change and
reach neither the log nor the store, and a leader that steps down, or a new one taking
office, starts with none. A leadership change before the joint entry exists therefore
abandons the change, and the operator asks again, which a request for the same voters
makes harmless (D-029); from the joint entry on, the change is in the log and drives
itself on whichever leader holds it. One change is in flight at a time.

*A replica that stands still at a merge (D-276).* A host can come to an entry that its node
cannot apply: a merge whose other range it does not hold (SHARD.md §6). It tells the core so
(`Input::Stalled`). From then on the core rejects every append with a hint of 1 and
incarnation 0, grants no vote and no pre-vote, and begins no election. The rejection has the
refused mark too, so for the leader's check quorum it counts only while its snapshot stream
moves (D-049). The leader forgets that follower's progress and feeds it a snapshot, wherever
its own log begins. A leader that is told so itself hands over to the voter with the most of
its log, and steps down after one minimum election timeout in any case. None of it is
persisted: refusing is safe at any moment, and a start comes to the same entry again. The core
that a snapshot's switch makes begins without it.

*A new server that is silent (D-245).* Before the joint entry the leader waits for the
servers that it adds, and until it has them it refuses every other change and every split.
A server that is gone would hold the group so for as long as the leader leads. So the leader
gives the change up once a server that it adds has answered nothing for ten maximum election
timeouts, in the leader's own ticks and from the acceptance on (thesis §4.2.1). An answer is
whatever the leader takes from that server: any answer to an append, or word that the snapshot
streamed to it has got further than before. So a server that is slow but answers is cut off in
two cases only. Its answers to appends are lost while a stream that started over covers the
same ground for ten timeouts. Or it takes longer than that to switch to a snapshot that it has
whole. One that answers and never catches up keeps its change. Silence of a voter in force ends
a change in one case alone (D-317, below). With the change go the learners and what the leader
knew of them, a stream to one of them ends, and a late answer counts for nobody. The
configuration in force is what it was, and the change's no-op stays in the log. The operator asks
again if it wants the change still.

*A server that its configuration leaves out (D-213).* It stands for election all the
same, until it knows that the group can do without it (thesis §4.2.2). After a change
that stopped half way its log can be the best one, and then nobody is elected without
it. It knows that it is out when it knows two entries of its log to be committed: the one
of its configuration in force, and one of the last term in its log. What it knows is what
its commit index or its applied index covers. It wins with the votes of that
configuration's voters alone, never with its own, commits what its log holds, and leaves
office when the last configuration commits. A server that knows both entries is silent: a
learner that is up to date, a server with no configuration yet, a server that has applied
its removal. When the timer of a silent server runs out, it has heard no leader for a whole
timeout. It forgets the one it knew, since a server that stands can need its vote.
`TimeoutNow` is for voters alone (D-033). A server outside its configuration grants votes
and pre-votes by the usual rules and follows any leader that appends to it, and a
truncation that takes back the entry that leaves it out makes it a voter again.

The exit criterion, 3 → 5 → 3 under partition (SPEC §3), is a scenario in
`sim/membership.rs` with a leader on the minority side during the change: the change
completes both ways, and no gap between completed client operations, partition windows
taken out, is longer than ten maximum election timeouts (D-029). The worst gap at 10 000
seeds was 549.359683 ms before D-058.

*A change beside a fence.* The joint entry waits until every fence (above) of its leader is
committed, whether it stands behind a learner or behind a voter that stays, and a change that
brings nobody in waits as well (D-212, D-231). With the joint entry in the log an open fence
would need a majority of the new voters too. Too few of those may count: a learner behind a
fence is in no majority, a voter that stays can be away, and a change can leave fewer voters.
The range would stop, with every server up in some of these cases. So the voters in force
commit the fence before it. That holds nothing up that could have gone on, since the joint
entry needs a majority of the same voters for its own commit. The commit that passes the last
open fence brings the joint entry in, unless something else holds it back.

For a learner that lost its store the commit alone is not enough: a later leader knows of no
fence, and would put one behind a learner that still gives the mark, with the new voters in
force. So the joint entry waits until the learner has the leader's word as well (D-212). An
answer with the mark ends no round, and it takes back what the learner's catch-up came to. The
first answer without the mark comes once the learner has the word. But it may be late, from a
store that is lost by then. So the leader appends another no-op on it, and the catch-up starts
over with a round from 0 to that no-op. An answer that acknowledges it was sent after the last
mark had arrived. If an arriving server loses its store only after the joint entry, the range
does wait for a voter that stays and is away.

The leader does not hear the mark of every store that is lost. So an answer from another store
than the one that it heard before starts the learner's catch-up over in the same way, whether
its round had ended or not (D-231). Store numbers have no order, so the leader cannot tell
which of the two stores is the later one. A late answer of the lost store can be the one that
starts the catch-up over, but it ends no round. An answer with store number 0 says that the
server has no store. A store that the leader hears for the first time after a 0 takes nothing
back, and one that it has heard before does. One order is left open (D-231, "Which form of
rule 3").

*Whose answers a change waits for (D-317).* Where stores that were rebuilt after a loss vote
again (D-315), the joint entry waits for one thing more. A majority of the voters in force and
one of the new voters must have taken an entry that the leader appended as it took the change,
give no mark in their last answer, and have been heard within twice the minimum election timeout.
The leader counts itself where it is a voter. So a change that adds nobody gets such a no-op too.
A voter that answers from another store than before, or without one, has to have taken an entry
that the leader appended after that answer: the fence of its next store, or else one more no-op.
An answer of the lost store can come after the leader has heard of the loss, and it can cover all
that the leader had appended until then. For a server that the change adds D-231 has the same.
An older answer can be older than the loss of the store that gave it, of which the leader has not
heard. A store behind its committed fence counts for its leader and does not vote before it has
the word: if the leader restarts between the two, the new voters may have no majority that votes.

A follower that answers without a store holds no change up, whether it goes or stays, and nor does
a silent one: else each of two servers that are gone would hold up the replacement of the other. The
majorities above are without it, so they commit the fence of its next store too, in both sets.
Where the others are no majority of the new voters, the change waits for that voter, and the wait
has an end: ten maximum election timeouts after the last answer that it gave without the mark, or
after the acceptance, the leader gives the change up, as for a server that it adds (D-245). Then the
change that takes that voter out can go in. A voter whose next store takes longer than that to be
fed ends the change as well, although it answers all the while, which a new server that is being
fed does not. Nothing is lost by it, and the operator asks again.

**Snapshots (thesis §5, SPEC §3).** A snapshot is an `Engine::checkpoint` of the state
machine's store at an applied index, with the index, term and configuration at that
point written into the store's reserved tenant before the checkpoint's `CURRENT`. A
take is a job on the `apply` task's own queue (D-036): between two applies that task
writes the record under `<prefix> / 3 / snapshot` with its own applied index and the term of
the entry it last applied, synced, and then checkpoints, so no apply lands between the
record and the copy and the record is exact by construction; applies wait behind the
take. Every take goes to a directory of its own, `snap-<index>-<take>`, numbered by a
take counter the record carries, so two takes at one index are two directories and no
take rewrites a directory a stream is reading (D-043). On the node that name gains the
range, `snap-r<range>-<index>-<take>`, and the staging directory gains the range and the
sender, `staging-r<range>-s<sender>`, because a node's ranges apply streams of commands
of their own and two of them taking at one index is ordinary; a range's sweep then
proposes only its own versions for deletion (SHARD.md §11 raft 14; D-075, proposed).
On the node the take is still the `apply` task's, and it checkpoints the range's own
key intervals rather than the engine directory (`Engine::checkpoint_spans`): one engine
holds every range on the node, and a take that copied all of it would stream three other
ranges' state to a follower of this one. It copies the range's Raft state **except its
log** and the range's user keys; the leader's log is not part of what a snapshot
describes, and the install's switch removes the receiver's own log with the rest of the
span, so the repair's kept tail is all that goes back and nothing is streamed to be
tombstoned again (D-083, proposed).
A take asked for at the index
the record already names answers with the recorded version when this store took it
and it is complete; a take asked for because a stream found no usable checkpoint is
always a fresh version, unless a take is already in flight, which the stream then
waits for rather than asking for another (D-043). A leader takes a snapshot when its
log past its last take exceeds `snapshot_threshold` entries and it has applied past
that take, once it has led for two minimum election timeouts (D-030); a follower that
needs a snapshot before one exists gets one taken on demand. While a leader streams its
last snapshot it takes no new one by the threshold, until its log holds four times
`snapshot_threshold` entries behind that snapshot (D-250): the server at the other end
needs those entries next. A stream that was given up holds nothing back, nor does the next
one to that server until something has come from it.

`InstallSnapshot` streams the checkpoint's files in order, in chunks of
`snapshot_chunk` bytes, each chunk naming the take, the file, its offset and the total,
with one chunk outstanding per stream (D-030, D-226). The receiver's acknowledgement names the next
byte it wants, and a chunk unanswered for half a minimum election timeout is resent
from there, so a resend after loss resumes from the last acknowledged offset of the
last file rather than from zero. Eight resends give the stream up; a receiver that asks
to start over has the stream restarted from its first byte, twice, and at the third
such ask the leader counts the checkpoint as unusable. A stream's identity is its
sender, the leader's term, the snapshot's last index and term, and the number of the
take. A change of any of them, a new leader's stream included, starts the receiver's
staging over (D-030, D-226). On a node of many ranges the leader's term is no part of it, and a
stream goes on in its sender's next office (SHARD.md §4, D-270). The take belongs to it because two takes at one index and
term can hold different files, and one name can stand for two contents. Each answer names
the take of its chunk. The leader takes nothing from an answer to another take, but for
`Installed`, which is true whichever take brought the state. A file of 2^40 bytes or more
is not streamed, since no chunk can name its size (D-226).

The files of a stream go in one order: the format record first, and the others by name. At
the one-group receiver a stream begins with the first byte of the format record and with
nothing else. Any other chunk that finds no stream of its identity stages nothing, and the
receiver asks to start over. Between two files the receiver takes the first byte of a file
that comes after the last one that it has, in that order. It answers every other chunk
with where the stream stands. So the place that an answer names is always one from which
the leader's next chunk is taken, and chunks that come late cannot keep a stream from its
end (D-254). A file that comes too early leaves out the files between. The stream is then
refused at its last chunk and started over, and that is one of the three asks above.

The one-group receiver holds one stream and abandons it for a chunk of another identity; the
node holds one assembly per (range, sender), under a per-node cap on what is assembled at
once, so a chunk that is not an assembly's own never disturbs it and the streams over the
cap wait rather than restarting one another. A slot the cap frees is granted to a stream
that is asking for it, never reserved for one that asked earlier and may since have been
replaced as leader; and a chunk that starts an assembly over is answered with that
restart even when it is its stream's last, since the directory it would be installed from
has just been started over (Q14; D-075, proposed). A chunk naming a range the node
does not host is refused before it is admitted, so a leader that has not learned the
range moved and a garbled range id each cost one answer and no slot, while the node's
own send half fails instead, where the range streamed is the node's claim and not a
peer's. A last chunk resent because its answer was lost is answered installed and
installs once: the receiver remembers the identity each assembly completed until the
node ends that assembly, which it does only once it has answered the sender. The slot
an admitted assembly holds is given up when that range's own Raft supersedes its
sender — a chunk of that range from a leader at a higher term takes it — and a slot
that has come to hold no more of a snapshot than it ever did, for twice as long as a
leader goes on with a chunk that nobody answers, goes to the next stream that asks and
finds every slot taken (Q14; D-075, D-238). On the node a chunk the receiver holds is never left unanswered, since its
sender cannot tell silence from loss and counts it against the resend bound: a chunk of
a stream whose install is pending is answered `Waiting`, and a chunk that arrives while
the `snapshot` task makes an install, which it answers nothing during, is answered
`Waiting` by the `net` task; and an answer counts from when it reaches the sender's node,
so a chunk whose answer waits behind the sender's own work is not resent or counted
(issue #120; D-127, proposed). On the node a chunk and its response are taken off the wire by the `net`
task and handed to the `snapshot` task before the node's inbox sees them, so they are
charged to that task's receive cap and not to the inbox's byte bound, and so they
arrive at all: the core's arm for them is empty because the server is expected to route
them away first, which the one-group server does and the node did not until D-083
(issue #96, proposed). An
acknowledgement that takes a stream past the furthest point any acknowledgement had
taken it is that stream's progress, and the task marks the follower for the core, which
reads the marks before each tick; a duplicate, the answer a resend gets and ground a
restart covers again are not progress, and the `Installed` answer, which acknowledges
the final chunk, is (D-049). A
stream opens the newest complete version of the index the core asked for — complete
meaning the checkpoint's own `CURRENT` is there, since the record precedes the
checkpoint and may name a take still in flight — and reads that version for its whole
life: a leader that has since taken a newer snapshot finishes streaming the pinned one,
and a follower then found below the compacted prefix is fed the newer one after it
(D-043). A leader streams to every designated follower at once, each stream on its own
deadline, so no follower waits behind another's stream (D-043). A version is deleted
once it is neither the record's nor read by a stream: at every incarnation's start
before its tasks run, after every completed take and after every stream ends (D-043).

The receiver assembles a stream under `install/` in its data directory. It holds the
streamed `CURRENT` aside in memory, so the staging directory is never a store while
the stream runs, and syncs each completed file with its directory entry (D-030,
D-038). On the final chunk it verifies
every staged table with the engine's own checks and against its entry in the staged
manifest (D-233), and the staged snapshot record against the stream's identity. The `raft` task then quiesces the `apply` task, so the applied
index is final, and either answers installed without switching, when the store already
holds everything the snapshot carries, or hands the receiver's identity to the
`snapshot` task, which writes it into the staged store as one repair table and a
successor manifest: the receiver's term and vote, the applied index at the snapshot,
the snapshot record, the log tail it keeps — kept only when its entry at the snapshot's
last index carries the snapshot's last term — the `<prefix> / 2 / config` key consistent with
that tail, the quarantine flag, set on a re-seeded history and tombstoned otherwise,
the store incarnation, and tombstones for the leader's log keys the tail does not
replace (D-030, D-035, D-038, D-042). Only when the repair is durable is the staged
`CURRENT` written, tmp-and-rename, the commit point of every store switch (D-024,
D-038), and the install retires the server's incarnation.

The server's next start adopts the staged store before its engine opens, copying
before it switches and switching before it deletes (D-041). A staging directory with
no `CURRENT` is an install that never finished and is swept. One whose `CURRENT` does
not parse, names a manifest that is missing or does not decode, or lists a table that
is not there is damage, and the server is refused with nothing touched (§3). Otherwise
the staged tables and a manifest, renumbered past every table and manifest already in
the store directory, are copied in and synced with the directory; `CURRENT` is switched
to the copied manifest, tmp-and-rename; the store marker is written whole (§3, D-044);
and only then are the old store's files removed, then the staging directory's own
`CURRENT`, after which the staging can never win again, and then the rest of the
staging. Until the switch is durable the old `CURRENT` names the old store whole, and a
crash anywhere before the staging `CURRENT` is gone re-runs the adoption on the same
staged bytes.

An error of the disk on that way ends the start, also where it only leaves open which
store is in force (D-293). A staging directory that cannot be listed can hold a complete
install; only one that is not there holds none. The sweep of a directory without a
`CURRENT` can be the sweep of an install that was adopted, by a process that was killed
before the removal of that `CURRENT` was synced, so the sync that ends the sweep has to
succeed. And a segment of the old log that is not removed would be replayed over the
installed tables.

The engine of the old store has ended its work before that start (D-303). When the install is made
its flusher can be in a flush or a compaction, and each of these ends with a manifest, a switch
of `CURRENT` and the removal of old files, segments of the log among them by their numbers. All of
that would go on in the directory that now belongs to the installed store. So the server retires
that engine as its incarnation ends: it begins nothing more, what it had begun goes to its end or
ends at an error of the disk, and its log takes no write from then on. An engine that has nothing
to do is not waited for. The engine of a store that was refused is retired in the same way, before
the install that feeds the server again is adopted.

**On the node, none of the three paragraphs above happens.** An install there is Stage A's
live install into the running engine (D-066), because ending an incarnation and
reopening the engine would restart every range on it: the completed stream's staged
directory is opened as a span source — which is also the check that it is whole, so one
left short by a crash is refused there and the stream restarts (an assembly begins
in an empty directory: the node empties it in front of the first chunk, since a restart
forgets whose files lie there, D-226) — and the range's two key
intervals and its repair go into the engine in **one** manifest switch, with the engine
left open and the node's other ranges untouched. The repair is the same list, built by
the same function, with no log tombstones because no log key was streamed. The node
adopts no staged store at its start, so a staging `CURRENT` is never found damaged
there and `RaftAdopted` on the node records only a node taking a fresh directory after a
whole-node refusal.

Three things a server gets for free from ending its incarnation, the node has to do for
the one range. It **holds** that range from the install's decision to its switch — its
messages and its node-local inputs queue exactly where a persisting core's already
queue, and every other range on the node goes on stepping — because the replica being
replaced is behind its leader by definition, and a step of it in that window would
append at indices the switch is about to compact past. And it **replaces** that range's
replica with one restored on the state the repair wrote, which takes the held work in
the order it arrived, and carries with it the highest index handed to the `apply` task,
since an `Apply` naming an index below the installed snapshot is one the new replica
cannot serve (D-083, proposed). And it keeps what the replaced replica left to the `apply`
task **out of the switch**: an apply, a take and a record of the range end before the install
reads the store, or wait until the new replica is in place. The engine numbers the switch when
it is asked for it, and what such a job wrote after that would lie over the snapshot
(SHARD.md §5, D-220).

A leader compacts the Raft log to its last checkpoint once every follower has matched
it, is being streamed the snapshot, or is designated snapshot-fed (D-037). A follower is
designated when it is more than `snapshot_threshold` entries behind and has answered
nothing for two minimum election timeouts, or at once when it rejects an AppendEntries
whose previous index is 0: index 0 is consistent with every log, so only a server with
no log rejects it, which is a refused server asking to be re-seeded (§3). A designated
follower, or one whose `next_index` falls at or below the compacted prefix, is fed
through the snapshot path; a successful append acknowledgement, a completed install or
a change of the follower's store incarnation clears the designation. A leader does not
compact past a snapshot that it is streaming either, up to the same four thresholds
(D-250): a take can have been under way when the stream began.

A follower compacts too, to its own applied index, and takes a checkpoint only when it
must stream one (D-065). Once its log is more than `snapshot_threshold` entries past
its prefix, its next tick asks the `apply` task for a snapshot *record* at the applied
index: the record alone, written synced between applies, so its last index, that
entry's term and the configuration in force at it are exact, as a take's are (D-036),
and with no checkpoint under it. The step's persist then deletes the prefix, after the
record is durable, in the order a leader's compaction uses. The prefix that swallows
the configuration entry in force leaves that configuration as the revert floor, as it
does on a leader (D-029). A follower waits for no follower and holds off for nothing:
the leader's two-election-timeout hold-off exists because a checkpoint stalls every
apply for its duration, and a record is one synced batch. A record with no checkpoint
under it is a shape the store already held — an install's repair writes one, and a
crash between a take's record and its checkpoint leaves one — so a server that later
has to stream finds no complete version of that index and asks for a take, which is the
path a leader has used since the first install. A follower's applied index never passes
its commit index, so the prefix it drops holds nothing uncommitted. The record itself
traces nothing of its own: the transition is the compaction, which the core traces as
`RaftCompacted` once the prefix's deletes are durable, and a crash between the two is
reported by the re-statement of the next open, where a take's crash window is
reported. The leader's own
rules are unchanged: its threshold take, its hold-off, and D-037's condition for
compacting.

*Copies on demand* (D-301). A take copies all that the group holds, and nothing is applied
meanwhile. With `copies_on_demand` no leader takes one by the threshold. It is off by
default, and the program `ananke-server` has it on. Then:

- Every server cuts its log by records, a leader too. The log is due once it holds more than
  `snapshot_threshold` entries or more than `log_bytes`, where an entry counts its command
  and 128 bytes. No write is refused for a bound. The record is asked for in a tick, by what is
  committed: the `apply` task writes it behind that.
- A leader keeps what a follower has not matched, and what is behind a snapshot that it
  streams, up to four times the bounds. Past that it cuts the log, and that follower needs a
  copy. There is no designation by silence.
- A follower keeps the newest half of the bounds. It may lead next, and the one that lacks a
  few entries then gets them.
- A follower whose hint lies before the start of the leader's log is asked for the entry at
  that start first. The hint is the first index of a whole term, and the follower may lack no
  more than its last entry. Only one that has another entry there, or none, needs a snapshot.
  Until it has answered, each heartbeat to it asks for the same entry again. One whose answers
  take longer than the time between two heartbeats is heard that way too.
- For one interval between heartbeats after a follower's install its refusals count for nothing.
  They are answers to heartbeats that came while it installed, and the entries behind the
  snapshot are under way to it by then.
- A leader takes a snapshot at the answer of a follower that needs one, if that answer came
  after the cut, and streams it to every follower that waits for one. It takes none for a
  server that is away. A take that fails is asked for again at the next answer. A server that
  starts again knows only of its record, and takes a copy when one is needed.

**Timing.** Election timeouts are drawn per node per election from the node's
protocol stream over `[election_timeout_min, 2 × election_timeout_min)`; heartbeats
every `election_timeout_min / 5`. The simulator's clocks skew and drift per node, so
nothing compares timestamps from two nodes except the lease guard above, which is
built to. Check quorum runs on the leader's ticks: every minimum election timeout it
asks whether a majority answered since the last time, and steps down
(`RaftQuorumLost`) if not, so a leader on the wrong side of a partition stops serving
within two of them. A loop that is late steps the answers which wait first (above, D-279). A follower that answered without the refused
mark counts, unless its fence is open (above, D-212): a leader that may commit nothing with
a follower does not keep its office by it, and `uncounted` in its step-down names that
follower too. A refused server's marked
rejection (§3) counts only in a window in which a chunk of the leader's re-seed stream
to it was acknowledged, the `Installed` answer included: a refused server answers every
AppendEntries whatever becomes of its re-seed, so its rejections say it is alive, not
that the leader is getting anywhere with it. A leader whose majority needs a refused
follower whose stream made no progress in a window steps down, naming the follower in
the step-down's `uncounted`; and a leader kept in office by a re-seed stream cannot
commit through that follower until its install completes (D-049). A refused server
answers nothing at all while it verifies, repairs and adopts the install it staged, so a
leader whose majority needs it can lose its office in that silence under any counting,
which is the re-seed's own cost (D-049). Every server that gets an install is silent in
the same way while the engine of its old store ends a flush or one round of merging
(above, D-303): it answers no append, no vote and no client, and what its inbox cannot
hold is dropped. A server whose timer fires while it may not stand — it knows that it is
out (above, D-213), or its store is re-seeded (D-035) — draws a new timeout and stays a
follower. A server that switches to an installed store starts its new incarnation with a
freshly drawn timeout, as a restart does (D-039). No timeout is shorter than the time
for which a start keeps a promise, so that promise never delays an election of the
server's own (D-215).
A leader's timer runs on in office, where nothing reads it. When a newer term makes the
leader a follower, the timer starts from zero, with the timeout that was drawn: the server
that sent the answer may have voted for another one, and that one gets the time that an
election takes. A vote request is the exception. If the old leader refuses it, its own log
is the better one, and the group can need it at once (D-219).

## 2. The five invariants and how the trace checks each

Raft emits a trace event for every state transition that the invariants read. The
events, each recorded with its node and two times (D-047). Every event about a
replica carries `range`, the group it is of, and the three about the node's store —
`RaftRefused`, `RaftAdopted` and `RaftServerFailed` — carry none (SHARD.md §8,
D-069). The one-group server runs `node::SINGLE_GROUP` and every event of its runs
carries it; the node (`ananke_shard::server::run`) runs four ranges on each of its
nodes in the scenario that drives it, and a core's events carry the range its
`RaftConfig::range` names (PROPOSED D-076):

| Event | When | Fields |
|---|---|---|
| `RaftTerm` | the current term changes | `term`, `role`, `received`: when the peer's message the step took reached the server, if it took one (D-050, proposed) |
| `RaftVote` | a vote or pre-vote is granted or refused | `term`, `candidate`, `granted`, `pre` |
| `RaftLeader` | a node becomes leader | `term`, `last_index` |
| `RaftAppend` | an entry is written to the log | `index`, `entry_term`, `hash` of the payload |
| `RaftTruncate` | a conflict removes entries | `from_index` |
| `RaftCommit` | the commit index advances | `index` |
| `RaftApply` | an entry is applied | `index`, `entry_term`, `hash`, `key` where the entry names one, `effect`: `applied` for a client command executed in its range, `none` for a no-op or a configuration entry; SHARD.md §8's other five values belong to what later stages build (D-069) |
| `RaftConfig` | a configuration entry takes effect | `index`, `old`, `new`, `joint` |
| `RaftSnapshot` | a snapshot is taken or installed, or a durable prefix is re-stated at an open. A replica's compaction emits none of its own: it writes a record and the core traces `RaftCompacted`, and the record surfaces here only as the re-statement of the next open, with `taken` false (D-065) | `last_index`, `last_term`, `taken` |
| `RaftRead` | a read is served, traced by the server that serves it, not by the core that confirmed it (D-069) | `index`, `lease`, `key`, `applied`: the applied index of the engine version the value was read at, taken at that one version |
| `RaftLeaseRevoked` | the guard revoked a lease | `follower`, `offset_moved` |
| `RaftQuorumLost` | a leader stepped down for want of a majority | `term`, `uncounted`: the refused followers whose rejections went uncounted for want of re-seed progress (D-049), and the followers that answered behind an open fence (D-212) |
| `RaftReadsConfirmable` | a follower's latest word showed a leader's reads changing sides: it and the followers able to confirm stopped, or started again, to form a majority of every voter set in force, or that word dropped reads with no change of side (D-129). An AppendEntries answer is one such word; a completed install is the other, which forgets what the follower's old store said (D-042) and so can only widen the side to `true` | `term`, `confirmable`, `follower`: whose word showed it, `dropped`: the pending reads it dropped |
| `RaftReadRefused` | a leader refused a read no round can ever confirm (D-129) | `term` |
| `RaftTransfer` | a leader sent TimeoutNow. From here to the end of its term it has no lease, unless it is the only voter (D-215) | `to` |
| `RaftHandOver` | a leader began to hand over, on an operator's request. From here on it takes no new write and no change of voters (D-250) | `to` |
| `RaftHandOverEnded` | a leader that handed over was not replaced: one minimum election timeout has passed by its ticks, or the other server is no voter any more. It takes writes again (D-250) | `to` |
| `RaftRecovered` | a server starts on what its store held | `term`, `applied`, `last_index`, `incarnation` |
| `RaftProposed` | a leader made a client's request an entry | `client`, `seq`, `index`, `term` |
| `RaftRefused` | a server's store lost state, or its staged install is damaged, and it waits to be re-seeded (§3) | `reason` |
| `RaftReplicaRefused` | one replica a refusal took down, traced with it, one per range the server held: this server hosts one group and traces one, the node of SHARD.md §4 one per range. It carries `range` where `RaftRefused` does not, because a refusal is traced *before* the store opens and the ranges a server holds are known then only from its configuration (PROPOSED D-077) | `range` |
| `RaftServerFailed` | a server stopped on an I/O error | `reason` |
| `RaftInboxDropped` | a full inbox dropped a message | `kind` |
| `RaftReseeded` | a server starts on a store a re-seed rebuilt (D-035) | — |
| `RaftFenced` | a leader puts a fence behind a follower's loss: it appends a no-op at `index` in the same step and counts the follower in no majority before that is committed (§1, D-212). Once for a follower in a leader's term, and once more for a server that a change of the voters brings back | `term`, `follower`, `index` |
| `RaftReseedSettled` | a rebuilt store took its leader's word that its loss is settled, and the word is durable (§1, D-212). At most once for a store | `term`: that leader's |
| `RaftVotesAgain` | that word said too that the store holds its own committed fence, so it votes from now on (§1, D-315). A start whose store keeps the word, and an install into one, say it again (D-316) | `term`: that leader's, or the store's own where `restored`, `last_index` |
| `RaftAdopted` | a server adopted a completed install at its start (D-041) | — |
| `RaftProgressReset` | a leader forgot a follower's progress on a new store incarnation (D-042) | `follower`, `incarnation` |
| `RaftSnapshotStreams` | a leader opened a snapshot stream (D-043) | `to`, `streams` |
| `RaftSnapshotReused` | a take answered with the recorded version (D-043) | `last_index`, `take` |
| `RaftSnapshotDeleted` | a checkpoint version nothing reads was deleted (D-043) | `last_index`, `take` |
| `RaftMatchStarted` | a leader's `matched` for a follower rose for the first time under the incarnation the follower's answer carried (D-042, D-069) | `follower`, `incarnation`, `matched` |
| `RaftLearnerRound` | a leader ended a catch-up round for a learner (D-029, D-069) | `learner`, `from_index`, `to_index`, `ticks`, `caught_up`: the first round runs from 0 to the no-op the leader appended on accepting the change, a later one from the match the answer ending the round before it acknowledged to the leader's last index when it started (D-196). Where a learner lost its store and its catch-up starts over, the first round runs from 0 to the no-op that the leader appends for it (D-212) |
| `RaftChangeAccepted` | a leader accepted a `Change`, holding none in flight (D-029, D-069) | `voters`, `applied`, `term` |
| `ClientInvoke` | a client operation starts | `client`, `seq`, `op` |
| `ClientReturn` | it returns | `client`, `seq`, `result` |

The range layer's events — a replica's creation, its descriptor, a split — are SHARD.md
§8's table, not this one. Where they meet this table's: a node's start restates every
replica as above, `RaftRecovered` then `RaftTerm`, and then, for an initialised replica,
its descriptor as a `RangeDescriptor` at the replica's applied index; `RangesRestated`
closes the node's restatement. A live install that changes an initialised replica's
descriptor traces a `RangeDescriptor` at the snapshot's last index after the switch's
`RaftRecovered`. Both carry the applied index as `index` too, and follow the
`RaftRecovered` that states it, which is how check 7 tells them from an apply's change
(D-107).

Each event carries the node's persistent term, so the studio's per-term filter (issue
#3) needs nothing more. Every check reads the trace of a run. Checks 1 to 4 and the
three rule folds below are folds in `ananke_raft::invariants`, run as one incremental
checker, `invariants::Checker`, that keeps every check's state across calls: the sweep
feeds it only the records since its last look, every ten slices of fifty milliseconds
of virtual time, and stops the run at its first violation; and at the end of the run
the same folds run again over the whole trace from its first record, a second opinion
on every seed (D-046). The rest are in `sim/` and run at the end.

Every one of checks 1 to 4 is a property of *one Raft group* and is keyed by the group
each event names (PROPOSED D-071; SHARD.md §8): the leader of each (group, term), the
log and floor of each (group, server), the committed set of each group, and what each
group's index applied as. The crate names no range — a group is an opaque id,
`node::SINGLE_GROUP` while a server runs one group — and the checker is fed each event
with the node that traced it, since `RangeCreated` and `RangeRemoved` name their range
and their node and no server (`invariants::Traced`).

1. **Election safety.** Fold `RaftLeader` events: a map from (group, term) to the node
   that became leader in it; a second node for one of those is a violation. Two groups
   electing in one term are two elections. Cheap, exact.
2. **Log matching.** Reconstruct each *replica's* log — one per (group, server) — from
   `RaftAppend`, `RaftTruncate` and `RaftSnapshot` events as a map from index to
   (term, hash). After every event, for the replica it touches and every other replica
   of that group holding the same index with the same term, every index below must
   agree in term and hash. One node's two groups hold two logs and share nothing.
   A `RangeCreated` sets its replica's floor as an installed snapshot does, so a group
   born above index 0 starts at that floor with no log below it (PROPOSED D-071).
   Incremental: the new entry's index is the only one that can newly violate it.
3. **Leader completeness.** From `RaftCommit` on a leader, the set of committed
   (index, term, hash) *per group*. At every `RaftLeader` event, the new leader's
   reconstructed log must contain every entry committed in an earlier term **of that
   group**, which is the set the rescan reads. Also checked, as the property
   that makes rule 2 of moirae's list bite: an entry counted committed must have
   been appended on a majority of the configuration then in force, which the
   reconstructed logs and `RaftConfig` events show. It asks which *store* of a server
   holds the entry: a store built after the first one was lost stands in for it only once a
   leader has committed, without it, an entry made after the loss (D-212).
   A group's first configuration —
   the one in force on a replica that has traced no `RaftConfig` — is the voters of its
   first `RangeCreated` that names any, and servers 1 through the cluster's count for a
   group whose creation the trace does not hold or holds naming none (PROPOSED D-071,
   D-125).
4. **State machine safety.** Fold `RaftApply`: a map **per group** from index to
   (term, hash, effect); a second value for an index of a group is a violation, so two
   replicas that apply one entry to different effects — one executing a client's
   command, another refusing it — are seen at the second (PROPOSED D-071). Per (group,
   server), applied indices must be the
   consecutive integers from the floor a `RangeCreated` or an install sets, so an entry
   applied twice or skipped shows here as
   well, which is where the applied index being written in the same batch as the
   entry's writes (§3) is proven. A `RangeRemoved` ends that (group, server)'s memory
   the way a node's `RaftRefused` ends its store's, so a group removed from a node and
   created there again starts clean. An apply durable at a crash but not yet traced
   shows at the restart as `RaftRecovered` carrying an applied index past the last
   traced apply; the entries between are what the server's log holds there, and
   are checked like any other. For the same reason a restarting server re-states
   its durable log, a truncation at its end and an append per entry, before
   `RaftRecovered`, so the trace's picture of every log is the disk's. An installed
   snapshot raises the server's applied floor to its last index, a snapshot the
   server took moves nothing, and a refusal removes the floor, so every applied
   index a restart restates past the floor must be held by its restated log: that
   is how both a store switched to without its repair and a refusal a restart
   forgot are seen (D-030, D-038, D-044). The refusal is the node's and clears every
   group on it; the entries a recovered applied index accounts for are read from the
   replica's log, which holds the entry and not what applying it did, so they agree
   with any effect.
5. **Linearizability of the KV API.** The history is the `ClientInvoke` and
   `ClientReturn` pairs with their virtual times, checked by the checker in §4. An
   operation that never returned, because its client's node crashed or the run ended,
   is kept as pending and may take effect or not, as porcupine treats it. An entry is
   an entry of one group, so the closure that ends a pending operation is keyed by
   (range, index, term) (§4; PROPOSED D-071).
6. **Lease safety under drift.** For every `RaftRead` with `lease` set, served while
   the simulator's clock drift between the leader and some voter exceeded the
   configured `drift_bound` over the lease period, either a `RaftLeaseRevoked` event on
   that leader precedes the read, or the read is a linearizability violation reported
   by check 5. Stated the other way: on every seed with the drift violation on, the
   run passes only if no lease read was served stale. The invariant is a fold over
   `RaftRead`, `RaftLeaseRevoked` and the simulator's clock configuration, and the
   checker in §4 is what decides staleness; the guard's sufficiency is never assumed.
   The read's event is the serving server's since D-069, so what the fold sees is
   exactly the reads a client was answered from, each with the key and the applied
   index of the engine version it was answered at. It is per range, and carried over as
   what it is: not a fold, but check 5 on every seed — whose closure is keyed by range —
   and the test that runs each drift-exceeded seed with the guard and without it
   (SHARD.md §8, check 6; PROPOSED D-071).

Three more folds check the rules behind the properties directly, so a broken rule is
seen the first time it is exercised and not only when its consequence happens to
land: *commit by majority*, every entry a leader commits was durable, as `RaftAppend`
after the persist says, on a majority when it did; *commit by current term* (§5.4.2),
a leader's commit index only ever lands on an entry of its own term; *committed
entries stay*, no server truncates at or below its own commit index. Two more ask what the
fence of §1 rests on, in every scenario whose servers can lose a store, to the end of the
run (D-212): *no vote after a loss*, a server that was refused grants no vote and no
pre-vote afterwards, in any group, and leads none; and *settled once*, no store is told a
second time that its loss is settled, since one that is has lost the word. A sixth check is of
the rule behind the lease, *promises are kept* (`sim/lease.rs`, D-215). A server that has
answered a leader does not stand, vote or grant a pre-vote in a later term while a lease
can count on that answer, whether or not its process has ended meanwhile. A lease counts
on it no more once that leader has handed over, or another one is elected in a later term.
And no vote request has the mark of a hand-over that no leader asked for. Two checks are
about time and run only on seeds the simulator scheduled uniformly, where no task can
be starved (D-016), and only of a *range* whose replicas that are neither refused nor on a
re-seeded store form a majority at the end of the run (PROPOSED D-071; SHARD.md
§8): a refused replica can only be
re-seeded by a leader and a re-seeded one never votes, so a range whose impaired
replicas are not a minority cannot elect a leader if it loses the one it has, which is
the availability D-035 gives up and not a liveness failure (D-030, D-035), and it is
also where `IgnoreIncarnation`'s wedge would stall a commit (§5, D-042). A node's
refusal is its whole store's, so every replica *on it* counts as refused — the replicas
its `RaftReplicaRefused` events name, and not every range of the run: a refusal that
marked its node down for ranges it never held would exempt those ranges from both these
checks, which with four ranges on a node is three ranges exempted by one refusal
(PROPOSED D-077). After the last
fault heals, a client write to **every key** of such a range completes within ten
maximum election timeouts: a single minimum over every write is passed by a wedged
range beside a live one, so the bound is asked of each key some client wrote to after
the heal (PROPOSED D-071). These ten timeouts are 2 s of true time. Only while every server that
can win the range has a slow clock, the time counts by the fastest of those clocks, and the run goes
on until the write is there or that time is over. Where nobody can win it, true time counts (D-268).
And a
running replica that is not leading its range and not on a re-seeded store, and has gone two
maximum election timeouts,
scaled by its own node's clock rate, without a reset, has started an election (moirae rule
5, D-028). The check is per (range, server): a replica's timer is its own, so one
range's heartbeats do not stand in for another's silence on the same node (PROPOSED
D-071). A reset is the delivery of an AppendEntries or an `InstallSnapshot` chunk of
that replica's term or later, whoever sends it (D-030); a vote it granted; a campaign;
its start; its `RangeCreated`; its step-down as leader; and the restatement of an
install on a server that
never went down, whose new incarnation draws a fresh timer (D-039). A replica's
`RangeRemoved` ends its timer: there is no replica left to campaign. *Running* means
holding a live incarnation: one ends at a shutdown, a crash, or a **completed install**,
which retires the incarnation and leaves the server adopting the staged store with no
core and no election timer until its restatement starts the next one, so the bound is
not asked of it across that window any more than it is of a crashed server before its
restart (PROPOSED D-063, which supersedes D-039's arm in the check). On a node an install
ends no incarnation — a live install replaces the range's replica in place and keeps it
(D-042, D-066) — so what stops the core there is not an incarnation ending but the
**hold**: the node holds the one range it is installing, from the repair's capture to the
manifest switch, and that range's core takes no input and no tick across it (D-066;
PROPOSED D-083). A held core has no election timer to fire, so the bound is not asked of
that replica across the hold either, fenced at both ends by named events — it opens on the
install's decision, where the node traces `RaftSnapshotHeld`, and closes on the restored
replica's restatement or, where nothing was switched, on its `RaftSnapshotReleased` — and of
that replica alone, the node's other ranges keeping their timers and being measured (PROPOSED
D-091, seeds 272 and 516; D-134). A crash inside the hold is no gap. The hold itself is asked for
its length instead: one that lasts longer than ten maximum election timeouts of its node's
clock fails the check, whether the switch, a release, a crash or the end of the run ends it.
Holds of one replica that follow each other, each released and the next one taken less than
a minimum election timeout later, count as one (D-237). A node also holds a replica of its own that it is about to delete
(SHARD.md §7, step 5), and the bound is not asked of that one from its
`RangeCollectionHeld` on, if the node ends the hold within three minimum election timeouts of
its clock, counted from the deletion's turn, and within ten maximum ones in all. The turn is
where the node last ended an install of another range in the hold, or a take of one that it had
begun before the hold, and else the hold's beginning. The node's own deletion of another range
does not move it (D-247). Where nothing was deleted, its `RangeCollectionReleased` ends the hold, and its
clock goes on without the time of the hold. The core needs no longer than that: as the hold
ends, it steps the ticks that it missed. A longer hold excuses nothing, nor does one that a
crash cuts: the replica is silent for all of its time. A second hold before the replica has
campaigned, voted or heard its leader excuses nothing either, and takes the excuse of the first
back. A term that the node states of a follower in the hold is none of these, and no start of
the replica. A hold of this kind that neither the deletion nor the release ends fails the check
itself too, once it has lasted longer than the bound from its turn, or than an install's in all
(D-166, D-247). One check is
pre-vote's own property (thesis §9.6), asked of each of the isolated node's replicas
(PROPOSED D-071): a replica on a server the schedule isolated has, at the heal,
the term it had when the isolation began — a term is a range's, and one range's
election says nothing of another's. A range created on the isolated node during the
isolation takes the term of its `RangeCreated` as the term the isolation began with,
since the replica did not exist at the start. An isolation in which the node was
refused, or that replica was re-seeded or completed an install, is skipped, since the
install restates the term the stream carried (D-030). The violation names the server,
the terms and the window and not the range, which forty-four pinned assertions take word
for word and a run of this stage has one of; the stage that gives a node many ranges
moves those pins and names it there.

A record carries two times (D-047). A server traces a step's events once what they
report is durable (D-026), so a record's time is its durability time; beside it the
record carries its decision time, when the step that produced it was taken. The stamp
is taken before every step of the core, as the `apply` and `snapshot` tasks take each
piece of work, when re-seed mode has staged a whole stream, and at a refusal, and the
decision time equals the durability time for everything traced as it happens; the
studio's export writes it as `decidedNs` where the two differ. A check about what was
durable when reads the durability time or the records' order: the log invariants, the
rule folds, and the history, in which an abandoned operation returns at its entry's
durable apply (§4). A check about why a server acted reads the decision time.
Pre-vote's property reads the server's term by when each change was decided, so a rise
decided on a message delivered before the isolation began and traced after it is not
the isolated server's election; its skip reads the durability time, since the
restatement it stands in for is traced after the install is durable. The timer check
replays the records in decision order, so no bound is measured past a reset the server
had already made. A term-raising message delivered before an isolation but stepped
inside it, queued behind a persist or an install, is decided inside the window, so the
term record also says when the server received the message its step took (D-050,
proposed, issue #32): the pre-vote check does not flag an isolation whose every term
change decided inside it was taken from a message received by its start. A change from
a step that took no peer's message — a campaign on the server's own timer without
pre-vote, a restatement, a completion — carries no receipt and is flagged as before; a
candidacy stepped from a granting PreVoteResponse, or from a TimeoutNow, carries the
receipt of that message and is excused when it was received by the isolation's start,
like any change a message caused.

The pair rule holds for each: a buggy variant in §5 fails each check, and the correct
variant passes every seed. Every check is a function of the trace alone, so a failing
seed replays in the studio with the invariant's own events on screen.

## 3. The `ananke-raft` crate

```
crates/ananke-raft/
  src/lib.rs        the crate, Variant (§5), RaftConfig (timeouts, batch and pipeline
                    limits, snapshot thresholds, drift_bound)
  src/types.rs      Term, Index, ServerId, Entry { term, index, payload }, Payload
                    { Command(Bytes), Config(Configuration), Noop }, Configuration
                    { voters: old and, when joint, new; learners }
  src/message.rs    Message and its codec
  src/core.rs       the pure state machine of the protocol, the read-index and lease
                    rules included (§1, D-053); Variant and the set Variants (§5)
  src/store.rs      persistent state in the engine
  src/invariants.rs the checks of §2 as folds over trace events, one incremental
                    Checker
  src/node.rs       the tasks that run one server
  src/apply.rs      the state machine adapter: commands to engine batches
  src/snapshot.rs   checkpoints as snapshots, chunked both ways
  tests/            the paper's scenarios against the core: Figure 8, moirae's ten
                    rules, the D1 replay, a joint change with a leader outside C_new
sim/raft.rs         the crash-and-partition sweep: the five checks, the workload
sim/lin.rs          the linearizability checker
```

**The pure core.** `core.rs` is a state machine with no I/O, in the shape of raft-rs's
`RawNode`: `Raft::step(&mut self, input) -> Outputs`, where an input is a message from
a peer, a tick, a proposal, a read request, a completed persist or apply, or a snapshot
stream's progress or end, and the
outputs are a list of `Send(to, Message)`, `Persist(PersistBatch)`, `Apply(through:
Index)`, `ReadReady(request, index)` and `Snapshot(take | install)`. The core is where
Figure 2 lives and where the paper's scenarios are unit tests without a simulator. It
is generic over nothing: the node task does the I/O.

**The log in the engine.** SPEC §3 puts the Raft log in the storage engine under a
reserved tenant, tenant 0 in the §2.6 key encoding. A store is opened for one Raft
*group*, under the key prefix `0 / <group: u64 BE>`; every key of the group is
`prefix / <purpose: u64 BE> / name`, with SHARD.md §13's Q5 purposes in the place
RAFT.md's table ids had, so a group's whole Raft state is one key interval and
several groups share one engine without sharing a key. `ananke_raft::run`, the
one-group server, runs group 2, SHARD.md §2's range 2 (`node::SINGLE_GROUP`);
`ananke_shard::server::run`, the node, opens one engine and **a store per range** on
it, each under its own prefix, with the ranges fixed at bootstrap from configuration
(`RaftStore::open_sibling`; SHARD.md §2, PROPOSED D-076). The two checks
`RaftStore::open` makes before it reads a key — that the directory's format was read
for this engine (D-059) and that the recovery lost nothing in the middle (D-044) —
are the engine's and are made once for every store on it; everything else, the
incarnation key a fresh store writes and the stale log keys a crash left, is per
prefix. The layout, the group and the format record below are D-060, PROPOSED, which
this section describes and which the entry decides (Stage A item 6, Q5 and Q40).

| Key | Value |
|---|---|
| `0 / g / 0 / hard` | current term, vote |
| `0 / g / 0 / applied` | the applied index |
| `0 / g / 0 / reseeded` | present on a store whose history a re-seed rebuilt, carried by every later install on it: the quarantine (§3, D-035). `1`, or `2` once a leader has told the store that its loss is settled (§1, D-212), or `3` and an index in 8 bytes once one has told it that it holds its fence too and votes again (D-315, D-316): where stores vote again, a `2` and a `3` without an index read as not told; only the presence says quarantined |
| `0 / g / 0 / incarnation` | the store incarnation (§1, D-042) |
| `0 / g / 1 / <index: u64 BE>` | the entry: term, payload |
| `0 / g / 2 / config` | the latest configuration entry's index and content |
| `0 / g / 3 / snapshot` | last snapshot's index, term and configuration, whether it was taken here, the store's take counter (D-043), and its checkpoint directory |

Purposes 4 and up are unassigned: #21's session table (Q11) and a range descriptor
each take one inside the group's interval and move no key. User data is tenant 2
(`apply::USER_TENANT`, SHARD.md §1) and tenant 1 is the system tenant, which nothing
in Stage A writes; a range may span tenants.

**The format record.** Nothing in the engine says which layout a store directory
holds, so the store records it in a file of its own, `RAFT-FORMAT`, beside the store
marker: two checksummed copies of the format version in one block, 37 bytes each at
offsets 0 and 37. Format 1 is ananke-raft 0.3.0's, which records none. Format 2 is
the layout above. Format 3 is the same layout in a store that has a number, and its
marker names it (D-306). This build reads both, and writes 3 for a store with a
number and 2 for every other. The name, the magic, the copy's shape and offsets are
permanent, so any build can read any build's version.

The record is read before anything writes: a directory holding a store's files and
no record is ananke-raft 0.3.0's and is refused unread, with nothing written to it
— no log segment, no marker, no lost mark — and so is one recording any other
version, older or newer, naming both (D-059). A directory holding nothing but a
record that cannot be read, or nothing at all, is fresh, and its record is its first
write, before the engine creates an entry there; a record with one damaged copy is
healed in place at the start; a record that cannot be read at all beside a store is
lost state, refused and re-seeded like any other loss, and the adoption that
follows rewrites it. A directory holding entries that are neither is refused as
foreign rather than started as a new store.

Every checkpoint carries its own record, written after `Engine::checkpoint`, and a
checkpoint without one is incomplete; the stream sends it first, the assembler reads
it before it opens a staged table, and both adoptions read the staged record before
their first write, so a snapshot of another format is never staged and never
adopted.

Appending entries is a `WriteBatch` with `sync: true` of the entries and, when the
term or vote changed with them, `hard`; the batch's future resolving is the persist the
core waits for before sending. The hard state and the applied index are separate keys
because separate tasks write them, the `raft` task and the `apply` task, and neither
waits for the other. Truncation is deletes of the conflicting indices in the
same batch as the entries that replace them. The core holds the log in memory and feeds
a follower behind it from there; the store reads the log back, a `scan` over the index
range, only when it opens (D-053).
Applying entry `i` is one `WriteBatch` with the command's writes under the user's
tenant and the applied index in `applied`: the two are durable together, so a crash
between them cannot exist, and an entry is applied exactly once whatever the crash
schedule. A get never enters the log: the server hands it to the core as a read, and
the core answers it by the lease or after a heartbeat round, once the read index is
applied (§1). A `Transfer` command is an operator's request the server acts on
directly, never an entry. The Raft log is compacted by deleting indices at or below a snapshot's;
the engine's compaction reclaims the space in its own time.

The engine is opened with `allow_manifest_fallback` and `allow_head_gap` off, and the
store refuses a recovery that dropped an unreadable table, fell back to an older
manifest, discarded a log head, stopped reading the log at a bad checksum or a gap,
or skipped a corrupt record in a segment the tables cover and with it the rest of
that segment: each is a hole in the middle of the state, and an applied index over a
hole names a state that never existed (D-022). Two starts are refused before the
engine opens at all: one on a staged install whose `CURRENT` exists but does not
parse, names a manifest that is missing or does not decode, or lists a table that is
not there, since that install may be the only copy of a state the leader has compacted
past (D-041); and one on a store directory whose marker says the store lost state, or
says it was a store and holds no `CURRENT` that parses (D-041, D-044). The marker,
`RAFT-STORE`, is a file in the store directory written through the filesystem, never
through the engine. It is written whole once the engine and the store have opened; at
every refusal, before the refusal is traced, it is rewritten in place to say the store
lost state and why, synced with its directory, so a refusal outlives the process that
made it; the whole store's line may name the store's number, with a sum behind it;
anything else reads as lost, but for a marker that a later version wrote, which ends the
start and stays as it is (D-306); and once it says lost, only an adoption writes it
whole again (§1, D-044). A refused engine does no more work: one
whose recovery lost writes never starts its flusher, and one the store refused is
quiesced, so no flush, manifest switch or deleted log segment can make the lost store
look whole to the next start (D-044).

Nothing else is lost state (D-304). What the store and its engine recognise has a type of its own in the error: a
hole as above, a file that is not there though a manifest or the marker says that it must be, bytes that are not what
was written, a mark of a loss. Every other error of a start is one of the disk or of the process, and leaves open what
the store holds. It ends the start: the server traces `RaftServerFailed` and stops, and the next start opens the store.
Two things alone does a start go on without, the sweep of old checkpoint versions (D-043) and the removal of the
staged files behind an adoption (D-293). Where a first start cannot write its marker, it takes the file away again, since
one that is cut short would read as a loss; a mark that was there before is never removed.

A disk that gives its error at the same place each time keeps the server from starting, until somebody gives the store
up. That is `mark_store_lost`, called for the directory while the server does not run: the next start refuses the store and
waits for a copy from the others, as after any loss. On a node with ranges the directory is the newest one of an
engine, since a start opens no other (D-066, D-212). The mark does not help where the format record or a staged install
cannot be read, because a start reads both before it: there the way out is a copy of the directory on a sound disk. A
store is given up only while others hold what it acknowledged, and its server does not vote again (D-212).

The start runs its checks in this order (D-059, D-060): the format record, read
before anything writes; a fresh directory's record; the adoption, with the staged
install's own format checked before its first write; the heal of a record with one
damaged copy; a record that cannot be read, which is lost state; the store marker;
and then the engine and the store. A format refusal stops the server, traced as
`RaftServerFailed`: the store lost nothing and is not this server's to replace.

Raft's safety argument assumes persistent state is persistent, so a server that lost
it neither votes nor serves until a snapshot rebuilds it. A refused server traces
`RaftRefused` and runs in re-seed mode (D-030). Its socket is bound, as every server's
is before it adopts an install or opens its store, and it answers every AppendEntries,
whatever its term and entries, with a rejection carrying the request's term and
previous index, a hint of 1, an echo of zero, so no lease promise or read confirmation
is measured from it and a leader counts it as unable to confirm a read (§1,
D-129), store incarnation 0, since it has no store (D-042), and **the
refused mark** (PROPOSED D-087). That
rejection is how a leader learns the server needs a re-seed. It is a sign of life and
not of a log: check quorum counts it only in a window in which a chunk of the
leader's stream to the server was acknowledged (§1, D-049).

A refused *replica of a node* is the same server in a different shape (SHARD.md §11):
its node rebuilds every range's store before any replica serves, so it answers from a
store, with a store incarnation of its own, and holds nothing of the log all the same.
It carries the refused mark and is counted exactly as the store-less one is; the mark
is what makes the two the same rule, and keying the rule on the store-less stamp left
it with no site on the node at all (PROPOSED D-087). A server carries the mark while
it is quarantined and its last index is 0 — nothing of this log in it, by an install
or by an append — and drops it the moment either lands. A leader that recorded
another incarnation for it forgets its progress (§1, D-042), and the hint moves the
leader's next index for it back to 1: a leader whose log is compacted then feeds it the
snapshot (§1), and one whose log is not sends an AppendEntries whose previous index is
0, whose rejection designates it snapshot-fed (D-037). A leader that kept a stale match
for it would probe no lower than that match, so that trigger is reached past a stale
match only through the reset. It grants nothing: vote and pre-vote requests,
`TimeoutNow` and every response are dropped unanswered, and it runs no election timer.
It serves nothing: a client's request gets no answer, not even `NotLeader`, and the
entries of an AppendEntries go into no log. The one thing it takes is its own re-seed:
it assembles an `InstallSnapshot` stream and acknowledges it chunk by chunk as any
receiver does (§1). The install it completes carries the stream's term, no vote, no
log tail, the quarantine flag and a freshly drawn store incarnation (on a node that had
left the range, the term and the vote that it kept of its last replica there, where that
term is not below the stream's: SHARD.md §5, D-211); its answer that
the snapshot is installed carries that incarnation, and the server starts again on the
adopted store: the adoption, the marker, the open and a new incarnation. A crash before
the staged `CURRENT` is written leaves the lost mark, and the next start refuses again.
On the rebuilt store the server is quarantined for good (D-035), or until it votes again where
the group's stores do (§1, D-315). As long as it is, it replicates and
applies, and counts for commit majorities behind its fence, but grants no vote and no
pre-vote, never campaigns and makes no lease promise, across any number of restarts and
any later install on that history, since the state it lost may have included a vote. So it
never confirms a read on that store, and with two of three quarantined the leader commits
and refuses reads no lease covers until an operator puts a server with a new id in the
place of one of them (§1, D-129). Every AppendEntries answer of a store that a re-seed built
carries the re-seeded mark until a leader has told it that its loss is settled (§1, D-212):
the re-seed mode's own, which has no store and is never told, those of the rebuilt store's
core, and a placeholder's on a node whose engine a re-seed built, for the engine it lost
may have held a replica of that range. A placeholder on any other node carries the refused
mark and not this one.

A server of a node that knows who it is (SHARD.md §2) is made only once the node is a member. So a node on
an empty disk runs no server at all: it votes for nobody, and waits for an operator (D-306, D-309). Where a person
types `replace` there, it takes the place of the lost one with a store of its own: both other nodes have that store on
their disks first and drop whatever the old one sends, and its server starts as one that has lost what it had, which
votes only behind its fence (D-319, D-323, D-324).

**A server keeps its id only as long as its disk.** The fence, and D-035 before it, rest
on one fact: under one server id a group meets one store that can vote, the first, and
every later one says that it is a later one. A server that starts on an empty disk under an
id that has been in use breaks it. It is a first start to itself, it votes, and nothing
tells the leader that it voted before. So an operator who empties a disk or replaces it
gives the server a new id, and brings it into the group by a change of the voters, as any
new server (D-212; #43 asks how a cluster could see to it). The scenarios of `sim/disks.rs`
show what follows where nobody does: two servers lead one term, and a write is gone although
a client was told that it is done (D-305). An older copy of the server's own disk, such as a
restored backup, is no better: what the server voted and acknowledged after the copy was
taken is not on it.

**The message codec.** `Message` is `PreVote`, `PreVoteResponse`, `RequestVote`,
`RequestVoteResponse`, `AppendEntries`, `AppendEntriesResponse`, `InstallSnapshot`,
`InstallSnapshotResponse` and `TimeoutNow`, for leadership transfer (D-028). The two
responses a follower's store answers for, `AppendEntriesResponse` and
`InstallSnapshotResponse`, also carry the responder's store incarnation, stamped by the
server on the way out like the clock (§1, D-042). `AppendEntriesResponse` has three flags in
one byte: success, the refused mark (D-087) and the re-seeded mark (D-212). An
`AppendEntries` that says `settled` is a frame of a kind of its own, 10, with the body of
kind 5, so no frame of a group without a re-seed changes (D-212). Under `names_stores`, which a
program that runs real nodes sets, a `RequestVote` ends with the number of the store that asks
(kind 12), the server stamps it like an answer's, and the `RequestVoteResponse` gives it back,
a placeholder's too (kind 13): the asker counts no answer with another number and none without
one. The append with the word ends with the number of the store that it is for (kind 14, or 15
where the word says too that this store holds its fence and votes again, D-315). Each
is the frame of before and 8 bytes; a pre-vote names no store (D-312). The wire form is one frame:
`kind: u8 | from: u64 | term: u64 | fields` (D-053). A fixed-width field is written
bare, and a variable-length one, a file name or a chunk's data, after its `u32` length;
entries are `count: u32 | (term: u64 | index: u64 | payload)*`, a payload a `u8` tag
followed, for a command, by `len: u32 | bytes` and, for a configuration, by the voters,
a `u8` flag with the new voters when joint, and the learners, each list
`count: u32 | ids`. A configuration that carries addresses has a payload tag of its own,
and after the lists `count: u32` and for each address `id: u64 | len: u32 | bytes`
(D-223). Everything is little-endian like the engine's records, under `MAX_FRAME_LEN`. A
node of the sharded server that knows who it is puts a head of its own in front of the packet
(SHARD.md §2, D-308); a message is the same behind it. A
`decode` that fails is a dropped message, not a panic. The moirae bridge takes a
`Decoder`, and `ananke-raft` provides one, `message::studio`, that turns a frame into
`{"type": "raft.append-entries", "from": …, "term": …, "prevIndex": …, "entries": n}`
and its kin (D-053), so the studio labels lanes by message kind and filters by term and
index, which is issue #3's field set.

**The node's tasks.** One server is four tasks under `Environment::spawn`, and this is
where PCT gets something to bite, since every interleaving between them is a real one.
The server runs as a sequence of incarnations, one per store it runs on: at each start
a completed install is adopted (§1), the engine and the store open, and the `raft`,
`apply` and `snapshot` tasks run on that store until the server stops or an install
retires the incarnation (D-030). The socket, the inbox and the `net` task live across
incarnations and re-seed mode, so a message that arrives between two incarnations
waits in the inbox for the next:

- `raft`: owns the core and the timers; one loop over a `race` of the inbox, the tick,
  proposals and completions; executes every output in order, awaiting each `Persist`
  before the `Send`s that follow it. If the loop is late, an append of the core's own term or
  of a later one waits for the ticks that were due when the loop took it, all but the last
  (§1, D-215). It serves each read that the core has confirmed itself, one at a time, behind the
  other outputs of the event that confirmed it, and before it takes the next event. Before each
  it steps every tick that was due when that read's turn came. It then asks once more whether it
  leads, and gives the read up if a tick has ended its office (D-279). It stamps a decision time
  before each step of the core and traces the step's events with it once they are durable (§2,
  D-047).

  On the node (SHARD.md §4, Q41) one `raft` task holds *every* core, keyed by range, on
  one ticker, and keeps that order per core rather than for the task: the outputs that
  precede a core's `Persist` and all outputs of a core that persisted nothing leave
  before the round's sync, the round's persists are submitted together so the WAL
  writer's group commit syncs them once, and everything a core produced after its
  `Persist` — its sends, `Apply`, `ReadReady`, `ReadDropped`, snapshot actions and its
  trace events — waits for *that core's own* persist. A core whose persist is
  outstanding steps nothing: the messages for it are taken from the inbox and held,
  counted against the node's byte bound *and refused against it*, and a tick that falls
  due meanwhile is held as one tick, every missed tick stepped when the persist resolves
  and none collapsed. The node's own inputs for that core — a client's request, an index
  the `apply` task made durable — are held the same way and in the order they arrived, so
  a client of one range waits behind that range's disk and behind no other's (PROPOSED
  D-076). What the node cannot serve fails it rather than being counted and dropped: a
  snapshot action a core asks for while the `snapshot` task keyed by range and follower
  is another slice's, and a client request for a range this node does not host, are each
  traced as a failure of the server. More reads of one range than the node's setting allows are no
  failure: the node refuses the next one as it comes, and its client may ask again (D-295). How many
  it allows is its own to say, since the load decides it (D-289). The node traces how many a
  replica holds, and no sweep passes where that is more than its clients can have in flight
  (`READS_OUTSTANDING`; PROPOSED D-076, D-129). That is how a read shows whose client's address
  stayed behind when the step refused it, and a leader that holds what it can never confirm. Fewer
  than that number pass unseen. A read that is confirmed stays registered until
  its turn, and does not count against either (D-279). The node's bound covers what it holds because
  the task drains its queue to empty on every wake, so a bound that asked only about
  the queue would bind nothing (D-074, proposed). What the hold does *not* bind is a
  message larger than the whole bound: no emptying could ever make room for one, so it
  is admitted whatever the node holds, exactly as it is into an empty queue (D-072).
  Binding that case on the hold refuses every retransmission of it alike — a node behind
  any outstanding sync is holding something — and the range would never replicate again.

  The entries an `Apply` names are read from the core **at the step that named them**,
  not when the node comes to execute it: a deferred `Apply` runs after the replay has
  stepped that core further, where the one-group server's `execute` runs between two
  steps of the one core. An index the core does not hold fails the node rather than
  being passed over. This is `ananke-shard`'s `round` and `node` modules, beside the
  one-group server described here, which keeps working exactly as this section says
  until the sweeps move to the node (D-073, proposed).
- `net`: receives frames, decodes, and hands messages to the `raft` task through a
  bounded queue, each with a stamp of when it was received, which a term change the
  message causes carries (D-050, proposed); a full queue drops the oldest heartbeat
  first, never an `AppendEntries` with entries, and records the drop.
- `apply`: takes `Apply(through)` from the core, runs the state machine adapter one
  entry at a time, each a synced batch, and reports the applied index back; the core
  serves read-index reads only from applied state, so this task's lag is visible to
  the checker. On the node it is still one task, taking every range's jobs one at a
  time in the order they were queued (SHARD.md §4, Q14; D-073, proposed), and the node
  keeps the highest index it has handed the task per range, so the jobs partition the
  committed log — every index once, no gap and no repeat. It also takes every snapshot,
  as a job between two applies — on the node too, where the node routes a
  `SnapshotAction::Take` to this task and not to `snapshot` — so it is the task that
  writes checkpoint versions (§1, D-036, D-043).
- `snapshot`: streams checkpoints on the leader, one stream per designated follower,
  each pinned to the version it opened, and deletes the versions no stream reads after
  each take and each stream's end (§1, D-043); assembles and verifies arriving streams
  on a follower and, once the `raft` task has quiesced `apply` and handed it the
  receiver's identity, writes the repair and the staged `CURRENT` (§1, D-038).

  On the node (SHARD.md §4; Q14, Q41) it is one task keyed by (range, follower) on the
  way out and (range, sender) on the way in. Nothing caps the streams it sends, so a
  leader feeds every designated follower of a range at once (D-043); a per-node cap
  bounds what it assembles, and a (range, sender) over the cap is told to wait and
  takes the first slot that frees. Its chunks go in frames of their own on a socket
  handle of its own, never through the per-peer outbox, so a 256 KiB chunk never spends
  the frame a round's heartbeats needed (Q41). Its install is not the adoption of §1:
  every install on the node is the live install of the range's two key intervals into
  the running engine, with the range's repair carried in the same manifest switch, and
  no incarnation ends and no engine reopens. `RaftAdopted` on the node records only a
  node taking a fresh directory as its store after a whole-node refusal, and never a
  replica's install (D-066; D-075, proposed).

The `net` and `raft` tasks are separate so that a message arriving while the core is
awaiting a persist is a queued message, not a lost one, and so that the interleaving
"persist completes, then two messages arrive in either order" is one the scheduler
chooses. The workload's clients are tasks too, on their own nodes, talking to the
cluster over the simulated network.

Client requests share the servers' socket and inbox, told apart by their first byte.
A server that is not the leader answers `NotLeader` with the leader it knows, and a leader
that hands over answers a write with the server that is to take over (D-250). Otherwise the
leader answers once the entry applies, with the same term it was proposed in, and
never otherwise, since an entry replaced by a later leader's may still commit
elsewhere. The network delivers at least once, so a leader keeps the index and term
of every request it proposed while the entry is in its log and does not propose a
copy again; the sweep's first seed found a duplicated compare-and-set applied twice
(D-026). A client that hears nothing does not resend a write; it abandons the
operation as pending and continues as a new process (§4). Exactly-once retries
across leaders need client sessions (thesis §6.3), issue #21.

**What the simulator gains.** Message duplication (issue #1, landed with this
proposal), so that rule 3 and D1 are testable. A per-scenario clock configuration that
sets drift beyond `drift_bound` for the lease runs. Nothing else for the faults:
partitions, delay, loss, crashes with the disk model, and crashes between polls are
already there. The sweep later needed four more things of the environment: a read of
the simulated disk's durable namespace, `Sim::durable_names`, which aims a crash at an
adoption's first durable change (D-041); a copy of the trace from a given record on,
`Sim::trace_from`, which lets a fault driver and the incremental checker read only the
records since their last look (D-044, D-046); a decision time on every trace
record beside its durability time (§2, D-047); and a frame-length limit on one direction
of a link, `Sim::limit_frames`, a path-MTU black hole that loses a stream's chunks and
passes its heartbeats and their rejections, which the check-quorum re-seed scenario
blocks a stream with (D-049). The shapes of a lease needed four more (D-215): a process that
stands still and goes on, `Sim::pause` and `Sim::resume`; another delay for one node's disk
while a run goes on, `Sim::set_disk_delay`; frames that stay under way until the scenario
lets them arrive, `Sim::hold_frames` and `Sim::release_frames`; and a node's clock that
starts again with its process, `Sim::start_clock`. Without that call it runs on over a
restart. A fifth stops a node's process and its clock with it, as a machine stops that sleeps
or is paused by its host, `Sim::suspend`: a timer that was set before asks the node's clock
again when it fires (D-296). None of them draws.

## 4. The linearizability checker

`sim/lin.rs`, in Rust, over the trace: a Wing-Gong checker with Lowe's partitioning and
Horn and Kroening's memoisation, which is what porcupine does.

**History.** Each client operation is `(client, invoke_t, return_t, Op, Result)`; a
pending operation has no return and may be linearized or discarded. Operations are
`Put(k, v)`, `Get(k) → Option<v>`, `Delete(k)` and `Cas(k, expect, v) → bool`, each on
one key; there is no scan (D-053). `Cas` exists so that a double apply or a lost write is
visible as a wrong boolean, not only as a stale value later. The trace closes most
pending operations: `RaftProposed` says which entry a request became, and an
abandoned operation whose entry applied took effect then, so it returns at the apply,
at the time the apply was durable, the latest its effect can have become visible
(D-047), with a result the client never saw and the model may give it any; one no
leader proposed cannot have taken effect and leaves the history; one proposed and never
applied stays pending. An entry is an entry of one Raft group, so a proposal and an
apply are matched by `(range, index, term)`: with several groups in one trace, an
operation proposed at (5, 2) in one range must not be closed by another range's apply
of its own (5, 2) (PROPOSED D-071; SHARD.md §9). A pending operation is a candidate
at every step of the
search, so closing them is what keeps the search small. The search has a budget of
states per key; exhausting it is reported apart from a violation, and the correct
server must never reach it.

**Partitioning.** Every operation is on one key, and the KV model is a product of
independent registers, so the history partitions by key: a history is linearizable iff
each key's sub-history is. Which range served an operation is not part of the
operation, so a key's register is one register whichever range served it and no
boundary moves the partition (SHARD.md §9). Each partition is checked on its own,
so the search is small even over long runs. The checker verifies each successful
order against the register model. Every completed operation occurs once, each pending
operation at most once, and each placement fits the operation's invocation and return
times. An invalid witness is the checker's own bug: it panics, naming the key and the
operation, and is never reported as a violation (D-199). Phase 3 callers receive the
verdict. The witness API returns with its first caller, the distributed scan in SPEC §6,
Phase 5 (SHARD.md Q35, D-053).

**Search.** For one partition, sort operations by invocation time; state is (the set
of linearized operations as a bitmask, the register's value); depth-first search
takes any operation whose invocation is at or before every unlinearized operation's
return, applies it to the model, and recurses; a state seen before is not searched
twice. The model is a register with the four single-key operations. Pending operations
may be skipped at the end. A violation reports the shortest prefix that cannot be
linearized and the operations in it, which the studio shows as the clients' lanes.

**What is asserted.** Every partition linearizable, for the correct variant on every
seed (D-053); `Variant::ApplyBeforeCommit` and `Variant::LeaseTrustsTheClock` are the
ones this check must catch, since the four log invariants may hold while a stale read
is served.

## 5. Buggy variants shipped from day one

Each is a `Variant` on `ananke-raft` and breaks one rule with a reference. A server
carries a set of them, `Variants`, whose empty set is the correct server; a set turns
off exactly its members' fixes and no others, so two bugs run in one server with no
third behaviour between them (D-045). The pair `{IgnoreIncarnation, SharedSnapshotDir}`
runs that way, as the negative control for a wedge that would need both bugs, and is not
asserted over a sweep tier (D-045). On the tree with the key layout (D-060) no seed of
the first thousand catches it, or either half of it, so no seed pins its catch; seed 132,
which pinned it on the tree before, now asserts that absence with its reason (680 held it
before D-056). The correct variant must pass every seed. Each
other variant must be caught by the named check on some seeds, at every tier unless its
window is thinner than the gate's twenty seeds show: `AdoptionAsBuilt` asserts its catch
from the hundred-seed tier (D-041), `RefusalNotDurable` from the thousand-seed tier, with
its first catch there, seed 158, pinned at every tier (D-044, D-056, D-060),
`LeaseTrustsTheClock` from the thousand-seed tier, its stale read being caught on about
4 % of seeds (D-061), and `SharedSnapshotDir` asserts its liveness catch only at the
nightly's ten thousand (D-043, D-047); each of their tests asserts at every tier that
its fault fired. A variant caught on under 5 % of seeds asserts its catch from the
thousand-seed tier and never below it (CONTRIBUTING.md, D-061).
`RefusedCountsForQuorum` and `RefusedNeverCounts` are caught by the directed re-seed
scenario, `sim/quorum.rs`, which builds their situation on every seed and is asserted to
catch each on every seed at every tier; the random sweep reaches it too rarely to
catch either, once in a thousand seeds (D-049).
Six variants are about the promise behind a lease (D-215), and the six shapes of
`sim/lease.rs` catch five of them at every tier. `LeaseOutlivesHandOver`,
`HandOverMarkKept` and `PromiseForgottenAtStart` are caught on over nine seeds in ten,
`AnswerToAnEarlierTermCounts` on over eight, and `LateTicksAfterMessages` on two to five.
The sweep's own schedules reach only two of them, `HandOverMarkKept` and
`PromiseForgottenAtStart`, on 1 and on 15 of a thousand seeds, and no stale read follows
there. `PromiseForgottenAtAnswer` needs an answer that is under way while a new leader's
guard comes to trust its followers, so a test of the cores catches it.
`LeftOutNeverStands`, `LeftOutCountsItself` and `SilentServerKeepsItsLeader` are caught by
`sim/left_out.rs`. A seed runs a hundred random worlds of bare cores there, each with one
change of the voters that a stop cuts short, and one run on each cluster that builds the
stop on purpose. `LeftOutForgetsItsTail` needs a checkpoint under a log that keeps its
tail, which those worlds do not have, so a test of the cores catches it (D-213).
`DeposedLeaderStandsAtOnce` is caught there by a run that hands the lead over and keeps the
new leader unheard for a moment, on every seed of both clusters (D-219).
`IgnoreIncarnation`'s test asserts at every tier that the variant was injected and, from
a hundred seeds, that the sweep reached the state its wedge is built on (D-042). Each
test prints its catch rate. A variant the sweep does not catch is a hole in the sweep,
not a variant to delete.

The table's rows are `Variant::BUGS` (D-053). Two rules have no variant of their
own. The term and the vote durable before a vote is answered is `SendBeforePersist`'s
rule, since that variant sends every message of a step, a vote's answer included, before
the step's persist. The applied index written in the batch of its entry's writes (§3) has
no known-buggy variant: its crash test,
`an_entrys_writes_and_the_applied_index_are_durable_together` in
`crates/ananke-raft/tests/store.rs`, runs the correct store alone.

| Variant | The rule it breaks | What catches it | Needs |
|---|---|---|---|
| `NoPreVote` | thesis §9.6: a rejoining node's election disrupts the leader | pre-vote's property at every heal: the isolated server's term is what it was when the isolation began | partitions |
| `SendBeforePersist` | Figure 2, thesis §3.8: the term, the vote and the log durable before any message that depends on them; the variant sends a step's messages, a vote's answer and an append's acknowledgement alike, before the step's persist (D-053) | commit by majority: an entry a leader committed was not durable on a majority when it did, since `RaftAppend` is traced after the persist; with a crash between the send and the persist, leader completeness | nothing beyond the discipline; crashes between polls for the consequence |
| `ApplyBeforeCommit` | Figure 2: apply only up to the commit index | state machine safety: an index applied under two terms on two servers after a truncation; linearizability: a write acknowledged and lost | the leader isolated with a client |
| `CountOlderTermForCommit` | §5.4.2, Figure 8 | commit by current term: a leader's commit landed on an older term's entry; leader completeness on the seeds where that entry is then overwritten | a follower behind by more than a batch when a leader takes over, so the older entries and the leader's own arrive in separate messages: the sweep runs small batches |
| `TruncateOnEveryAppend` | moirae rule 3 | committed entries stay: a server truncated at or below its own commit index | duplication and reordering (issue #1) |
| `IndexFirstElectionRestriction` | §5.4.1: compare last terms first | leader completeness | crashes and partitions |
| `ResetTimerOnAnyRpc` | moirae rule 5 | timers fire: a follower that heard from no leader of its term and granted no vote for two maximum election timeouts, scaled by its clock's rate, did not campaign | a follower cut off from receiving that pre-votes into the majority every timeout, each request declined, while the leader is down: the stale-sender schedule. Under check quorum a deposed leader's heartbeats stop within a timeout, so this is the stale sender that lasts |
| `LeaseTrustsTheClock` | §1 above: no drift guard | invariant 6, lease safety under drift: the checker reports a stale lease read with no revoke before it | the lease trial: leadership transferred to the server with the slowest clock, its lease formed, then cut off with a reading client while the fast followers elect and write; and a slow clock severe enough that its lease outlives their timers |
| `SnapshotWithoutCurrentLast` | §1: the staged `CURRENT` written last, after the repair (D-038); the variant writes the streamed `CURRENT` the moment it arrives, after the `RAFT-FORMAT` record the stream sends first (D-060) | state machine safety after a crash mid-install: the restart adopts a store carrying the leader's own tenant 0, which restates a *taken* snapshot and an applied index its restated log cannot account for, a state that never existed | crashes during install: on half the seeds `Fault::CrashInstalling` isolates a follower until it falls behind the threshold and crashes it two to twenty milliseconds after the stream's final chunk is delivered (D-030) |
| `SingleMajorityInJointConsensus` | thesis §4.3: commit needs both majorities | election safety or leader completeness during 3 → 5 → 3 under partition | the membership scenario |
| `AdoptionAsBuilt` | §1: the adoption copies and switches before it deletes, a damaged staging `CURRENT` is refused, and a marked store never opens fresh (D-041); the variant removes the old store first, sweeps a damaged staging `CURRENT` as debris, and neither checks nor writes the marker | committed entries stay: a voter restarts on a fresh store and restates a truncation from index 1 below its commit index | the adoption crash storm, `Fault::CrashAdopting`, on one seed in four: the install crash's setup, then sixteen to thirty-two crashes, each the moment the adoption's first change to the store directory is durable, each a roll of the disk's rot on the staging `CURRENT` (D-041) |
| `IgnoreIncarnation` | §1: a leader forgets a follower's progress when its store incarnation changes (D-042); the variant records the incarnation and never resets | the liveness check, were the wedge to stall a commit where the bound is asked (the configuration under Needs is not): a re-seeded follower below the match its leader recorded is never counted again while that leader leads. Caught on 4 of 10 000 seeds before D-047 (nightly run 34711427220) and on 0 of 10 000 after it (runs 34731272921 and 34749071877); D-047 moved no schedule, so the drop is itself evidence that the four were timing artefacts of the pre-vote check, as D-047 measured each directly | a follower refused and re-seeded below the match its leader recorded, while the third server is unavailable; after the last heal a server is unavailable only by refusal, and a refused server beside a re-seeded one is where §2 does not ask the liveness bound (D-035) |
| `SharedSnapshotDir` | §1: every take its own version, a stream pinned to one, and a stream to every designated follower at once (D-043); the variant rewrites one directory per index under whatever stream reads it and streams to one follower at a time | the liveness check: a take lands on the directory a live stream reads, that stream never completes, and a second designated follower waits behind it with no entries, so neither follower counts and nothing commits. Only the liveness check's catches count: a linearizability search that exhausts its budget proves nothing (D-047). The *shape* short of the stall — a re-take into a directory a live stream has open, at an index the follower never installs at afterwards — is reached on 13.5 % of a thousand seeds against the correct server's 0, and is asserted from the hundred-seed tier (D-060) | a take at an index a live stream is reading, which no fault forces; `Fault::RetakeUnderStream`, on one seed in four, builds the shape around it: a designated follower's stream running while the leader's other follower is cut off |
| `RefusalNotDurable` | §3: a refusal is marked in the store directory before anything else, and a refused engine does no work (D-044); the variant keeps the refusal in the process alone and its engine flushing | match starts: a leader traces a second first rise of a follower's match under one incarnation, the refused server having gone on serving as if its store had not changed under it. The state-machine-safety route this row named before — a server restarting on a store its refused engine flushed into self-consistency, a `RaftRecovered` after a `RaftRefused` with no install between, whose applied index its log does not hold — is **no longer reached**: D-065 leaves a compacted follower a snapshot record, so the laundered store has a prefix that accounts for its applied index and the restatement no longer contradicts its log. Measured at a thousand seeds on this tree: 0 of 1 000 by state machine safety, against 7 of 1 000 before the change, with all 58 catches the `match starts` oracle (D-078, finding 1). Seed 102, which pinned the old mechanism, now asserts its absence with that reason | `Fault::CrashRefused`, on every seed: three to five rounds, each crashing the victim inside a memtable flush it has begun or, when it already sits refused, sixty to a hundred and sixty milliseconds into the round, and restarting it (D-044) |
| `RefusedCountsForQuorum` | §1: a refused follower's rejection counts for check quorum only in a window in which the leader's re-seed stream to it had a chunk acknowledged (D-049); the variant counts it whatever the stream does, the leader as built | the re-seed scenario's blocked half: with the leader's other follower cut off and the stream to the refused one lost to a path-MTU black hole, the leader keeps its office through the whole hold where the correct leader steps down within two windows and three ticks | a follower refused and being re-seeded while the leader's other follower is away, which `sim/quorum.rs` builds on every seed: the refusal made by the store's lost mark at a restart, the other follower cut off the moment the leader opens the stream |
| `RefusedNeverCounts` | the same rule from the other side: nothing from a refused follower counts, the alternative D-049 rejected | the re-seed scenario's open half: the leader steps down mid-re-seed and, the re-seeded server never voting (D-035) and the other follower away, commits nothing after the install, where the correct leader keeps its office and commits | the same, with the stream open, on a disk that takes no time, since on the sweep's the refused server's silence while it repairs and adopts deposes the leader under any counting |
| `FollowerNeverCompacts` | §1 above: a replica that is not leading compacts to its own applied index once its log is more than `snapshot_threshold` entries past its prefix (D-065); the variant is the server as it was built before that, whose follower log shrinks only by truncation or install | the follower-log bound, `raft::FOLLOWER_LOG_BOUND`, 768 entries, asked of every replica on every seed: caught on 5 of the first 1 000 seeds (116, 429, 512, 577, 757), by that bound on all five, with 878 entries — 73 × the threshold — the largest, on seed 512. The rate is half a per cent, far under the gate's twenty seeds, so the pair is pinned at seed 512 rather than swept (D-061): `a_replica_that_never_compacts_outgrows_the_follower_log_bound` | a replica that trails its leader and is never streamed a snapshot, over a run long enough for the lag to pass the bound's 768 entries |
| `UnconfirmableReadKept` | §1: a leader refuses a read it can never confirm and drops the pending ones (the owner's ruling, D-129); the variant keeps them, the leader as built before it | the simulator's bound on registered reads, `READS_OUTSTANDING`, 38: a leader in the state commits, keeps its office and confirms nothing, and every fresh get adds a registration nothing will answer. Caught by the bound on every seed of the directed run, `reseed::run_unconfirmable_reads`, asserted at every tier (D-061) | a leader with both followers re-seeded and its clients reading, which the directed run builds on every seed. The one-group server holds no such bound, so the pair runs on the node. S10's sweep reaches the state on its own (seeds 128 and 643) |
| `ReseededRootReplicaVotes` | §3: a re-seeded replica grants no vote and no pre-vote, for the rest of its life on that store (D-035); the variant grants them on the root, range 0, and on no other range (D-119) | the sharded quorum scenario's election clause: the keeper is elected on the root in the hold, where it alone is no majority and the re-seeded replica should not have made it one | a node hosting the root, with the root's leader on the far side of the cut |
| `ReseededMetaReplicaVotes` | the same rule on the meta range, range 1, and on no other (D-119) | the same clause, on the meta range, and *no vote after a loss* (§2) on the runs where the vote elects nobody in the hold (D-212) | the same, with the meta range's leader on the far side |
| `ReseededCountsAtOnce` | §1: a leader counts a follower that lost its store only behind a fence (D-212); the variant neither marks an answer nor raises a fence, the server as built before it (#348) | two entries committed at one index, by a directed schedule of the cores and by one random schedule of theirs in seven hundred (`sim/cores.rs`); *commit by majority* (§2) names it on one random schedule in seven. No sweep of whole servers has met the two entries. The directed re-seed scenario's early cut tells it from the correct leader on every seed: it keeps its office where the correct one steps down | two leaders in office, the older one not told of the election, and a loss of the store whose vote made the second, before the older one's append reaches it |
| `ReseededToldAtOnce` | the same rule's last step: the leader tells the follower once the fence is committed; the variant tells it at once (D-212) | two entries committed at one index, by a directed schedule of five cores; *commit by majority* (§2) on one random schedule of the cores in thirty (`sim/cores.rs`) | a third candidate that holds the lost store's vote and wins after a later leader has counted the follower without a fence |
| `LeaseOutlivesHandOver` | §1: once a leader has sent `TimeoutNow`, no promise counts for its lease for the rest of its term (D-215); the variant's lease runs for as long as the promises behind it, the leader as built before | linearizability: a read by the old leader's lease misses a write that its successor has answered. Caught on 998 of 1 000 seeds on one group and on 996 on the node | the old leader cut off with a client as soon as the server that it asked stands, and that client's read once the write is answered, which `lease::hand_over` builds on every seed. The sweeps read at such a leader too, but it gets the vote request itself and steps down before the next one has answered a write |
| `HandOverMarkKept` | §1: the mark on a vote request is for the one election that the leader asked for (D-215); the variant's candidate keeps it until it is elected or follows again | promises are kept (§2): a vote request in a later term has a mark that no leader asked for. Caught on 975 of 1 000 seeds on one group and on 965 on the node, which are the seeds on which that server stands again. A stale read needs five servers and requests that are held while a new leader's guard comes to trust its followers, which is a test of the cores, `the_mark_of_a_hand_over_holds_for_one_election` | the server that the leader asked cut off as it stands, so that it loses, and later no leader, so that it stands again: `lease::lost_hand_over` |
| `PromiseForgottenAtStart` | §1: a server that starts keeps the longest promise it can have made (D-215); the variant votes at once | linearizability, on 968 of 1 000 seeds on one group and on 961 on the node; and promises are kept, on every seed of both. The raft sweep's own schedules break a promise on 15 of 1 000 | a follower that starts again within its promise, while another one's question is under way to it and the leader is cut off with a reading client: `lease::restart` |
| `PromiseForgottenAtAnswer` | §1: a follower within its promise takes no later term from an answer (D-215); the variant takes it, and forgets its leader | a test of the cores, `an_answer_in_a_later_term_lifts_no_promise`: the lease holds against a commit that its leader lacks | an answer to a request of an earlier term, under way for longer than a new leader's guard takes to trust its followers, about 800 ms |
| `LeftOutNeverStands` | §1: a server that its configuration leaves out stands until it knows that it is out (D-213); the variant never stands there, which is the core as built before, under D-033 | a leader where one can be elected: a world that the majority rule calls live (SHARD.md §8, D-186) has no leader in ten maximum election timeouts. Caught in 499 of 100 000 worlds, on 406 of 1 000 seeds and on 8 of the first twenty. The directed run, `left_out::unfinished`, catches it on every seed on both clusters: no leader for the three seconds of the hold | a leader that goes away when the last configuration has reached only servers that it leaves out, with a majority up on each side that needs the vote of one of them |
| `LeftOutCountsItself` | §1: the vote of a server counts only in a set of voters that names it (thesis §4.2.2, D-213); the variant's candidate counts its own on each side of a configuration that leaves it out | election safety: two leaders of one term, in 11 421 of the same worlds, on every seed | a server that is left out and stands, beside a majority that does not need it |
| `LeftOutForgetsItsTail` | §1: before it is silent, a server that is left out also knows an entry of the last term in its log to be committed (D-213); the variant asks for the entry of its configuration alone | a test of the cores, `a_left_out_server_with_a_tail_of_its_own_stands_though_its_removal_is_committed`: nobody leads in twenty maximum election timeouts, with a majority up on each side | a removed server that won a term, and whose entry of that term nobody took. A checkpoint then tells it that its removal is committed, and it keeps the entry. Lost messages and one restart lead there |
| `DeposedLeaderStandsAtOnce` | §1: a leader that an answer in a newer term deposes counts its timer from zero (D-219); the variant keeps the timer that it had in office, which is the core as built before | the lead stays where it was handed: the old leader stands at its next tick and takes it back, on every seed of `left_out::handed_over`, on both clusters. It breaks no safety and no liveness check of the sweeps | a leader that hands over and hears of the new term from an answer, before the new leader's vote request or its first append |
| `SilentServerKeepsItsLeader` | §1: a server that may not stand forgets its leader when its timer runs out (D-213); the variant keeps the name and refuses its vote for one more minimum timeout, which is the core as built before | the worlds: a server names a leader that it has not heard for two maximum election timeouts, on every seed. The election that waits for its vote is late: a live world without a leader in ten of them, in 14 worlds on 14 of 1 000 seeds, which is asserted from the thousand-seed tier (D-061) | an election that needs the votes of servers that may not stand, after the leader that they heard is gone |
| `ConfirmedReadWaitsForSuccess` | §1: a rejection confirms a read as a success does, and the leader serves at once the reads that it has just confirmed (D-231); the variant leaves them to wait for a success, an apply or a later read (#375). The random schedules of the cores catch it on each of twenty seeds |
| `JointEntryBesideAnOpenFence` | §1: a joint entry waits until every open fence has committed (D-231); the variant waits for a server that arrives and for no other, and the group can stop for good with every server up (#377). The same schedules catch it on each of twenty seeds |
| `LostStoreEndsTheOpenRound` | §1: an answer from another store takes back what a learner's open round came to (D-231); the variant lets a late answer of a lost store end the round, and the joint entry names a voter that holds nothing (#377). Check 13 catches it, in a directed schedule: chance makes that order too rarely |
| `SilentServerHoldsTheChange` | §1: a leader gives up a change whose new server has answered nothing for ten maximum election timeouts (D-245); the variant waits for as long as it leads, and refuses every other change and every split meanwhile (#317) |
| `LateTicksAfterMessages` | §1: an append of the core's own term or of a later one waits for the ticks of a late loop (D-215); the variant's loop draws by lot which goes first, both servers as built before. It is a rule of the two loops, and the core ignores the variant | promises are kept (§2), and linearizability: a follower votes within a promise that counted old ticks, and a read by the old leader's lease misses a write. Where the follower stood still, 420 and 347 of 1 000 seeds on one group, and 502 and 334 on the node. Where its disk was slow, 404 and 187 on one group. The node's loop does not wait for its disk | a follower that is late for 80 to 90 ms while a heartbeat waits for it, and the leader cut off with a reading client once it has the answer: `lease::late_voter` |
| `AnswerToAnEarlierTermCounts` | §1: a leader takes nothing from an answer to an append of an earlier term (D-215); the variant takes it for an answer to its present office, the core as built before | linearizability: the lease lasts about as long as the leader's last process was up, and a read by it misses a write, on 866 of 1 000 seeds on one group and on 876 on the node; and a new group commits nothing, on every seed of both | a leader whose process and clock start again while a heartbeat is under way, and which is cut off with a reading client once it has that heartbeat's answer: `lease::earlier_office`. A new group with one server down, whose first append comes when its leader leads for the second time: `lease::late_first_append` |
| `StreamOfNoTake` | §1: a snapshot stream is known by its take as well (D-226); the variant's chunks and answers name no take, both servers as built before | tests of the snapshot path, `crates/ananke-raft/tests/retaken.rs`: a follower that holds a part of an older take installs a store without its user keys, or asks for a file that is gone for ever. The sweeps do not see it: 0 of 10,000 seeds of the one-group sweep met the endless stream, and seed 21 does where servers stand still for up to 400 ms | two takes at one index and term with a flush or a compaction between them, and a follower that holds a part of the first |
| `TakesWhileItStreams` | §1: a leader takes no snapshot while it streams the last one, nor compacts past it, up to four thresholds (D-250); the variant does both, the core as built before | tests of the cores, `crates/ananke-raft/tests/snapshot.rs`: the entry that a fed server needs next is not in the leader's log. The sweeps see it as time alone: on 3 of 50,000 seeds of the membership scenario the servers that join were fed one snapshot after another until its driver stopped | a server whose install lasts longer than the leader needs for `snapshot_threshold` entries |
| `WritesDuringAHandOver` | §1: a leader takes no new write while it hands over (D-250); the variant takes them, the core as built before | tests of the cores, `crates/ananke-raft/tests/hand_over.rs`: the leader appends a write after the operator's request. It breaks no safety and no liveness check of the sweeps | a write between the leader's last append to the server that is to take over and that server's vote request |
| `StreamBeginsAnywhere` | §1: a stream begins with its format record, and its files come in one order (D-254); at the variant's receiver any file begins a stream, and between two files it takes any that it lacks, the server as built before | tests of the snapshot path, `crates/ananke-raft/tests/retaken.rs`: the leader and the receiver answer each other with one place for ever. The liveness check of the raft sweep caught it on one seed of 10,000 | a first chunk of a later file that was sent before the stream was started over, and comes after it |
| `ReadsBeforeADueTick` | §3: a tick that is due goes before the next read (D-279); the variant's loop serves every read that an event confirms before it steps a tick, as both servers did before | directed runs of both loops: `crates/ananke-raft/tests/node.rs`, `crates/ananke-shard/src/node/tests/reads.rs`. No check of a sweep names it: no answer is wrong, a node's timers are only late | a row of reads that lasts longer than a tick |
| `WaitingAnswersDoNotCount` | §1: before a tick ends an office for want of answers, the answers to that office which wait in the inbox are stepped (D-279); the variant's loop steps the tick whatever waits, as both servers did before. It is a rule of the two loops, and the core ignores the variant | directed runs of both loops: `crates/ananke-raft/tests/node.rs`, `crates/ananke-shard/src/node.rs` and `crates/ananke-shard/src/node/tests/reads.rs`. No check of a sweep names it: no answer is wrong, the range only has no leader for a while | a leader whose loop is late by a window of check quorum: a long row of reads, or a process that stood still |
| `ChangeBeforeFirstApply` | §1: a leader takes a change of voters only once it has applied an entry of its own term (Q23); the variant takes one at once, the core as built before D-158 | check 22's clause on a leader's first entry (SHARD.md §8), on every seed of the directed runs of `sim/merge/early.rs`. In one of them the range is frozen for a merge and its new leader has yet to learn it: no other rule holds the change back there | a change that an operator asks of a server which has just been elected |
| `StagingSyncErrorIgnored` | §1: a start ends where the sync after its sweep of the staging directory fails (D-293); the variant's start goes on, as the server did before. It is a rule of the start, and the core ignores the variant | directed runs of the start, `crates/ananke-raft/tests/snapshot.rs`: the old install is back over a newer term, vote and entry | a process killed between the removal of the staging `CURRENT` and the sync of that, the next sync of the directory refused, and then a loss of power that takes the removal |
| `StagingListErrorIgnored` | §1: only a staging directory that is not there holds no install (D-293); the variant's start takes any error of the listing for that, as the server did before. The core ignores the variant | directed runs of the start, `crates/ananke-raft/tests/snapshot.rs`: the store that the install replaced serves, and the start after it puts the install over what was acknowledged since | a complete install, and one refused listing of its directory |
| `OldLogRemovalErrorIgnored` | §1: an adoption ends the start where it cannot remove a file of the old store (D-293); the variant's goes on, as the server did before. The core ignores the variant | directed runs of the start, `crates/ananke-raft/tests/snapshot.rs`: the installed store opens with the term and the vote of the old one | an old store whose log goes on past the number that the installed tables end with, and one refused removal of a segment |
| `ApplyFailsAlone` | an apply that fails ends the server with that error, by a word to the `raft` task (D-294); the variant traces it, ends the `apply` task alone and goes on, as the server did before. It is a rule of the loop, and the core ignores the variant. A node with ranges has the same rule under `NodeVariant::ApplyFailsAlone` | directed runs, `crates/ananke-raft/tests/node.rs` and `crates/ananke-shard/src/server/stop_tests.rs`: the server leads on and nobody else does, and after a refused read of an apply commands are without an answer on every seed | one refused write or read of an apply on the leader's disk |
| `SocketEndsUnsaid` | an error of the socket ends the server with that error (D-294); the variant's `run` returns `Ok(())`, as though somebody had asked it to end, as both servers did before. The core ignores the variant | the same runs: `run` returns no error on every seed | a leader whose socket ends |
| `ReadTakesTheRoundUnderWay` | §1: where reads share rounds, a read that comes while one is under way waits for the next (D-297); the variant lets it take the one under way, whose appends left before the read came | a directed schedule in `crates/ananke-raft/tests/lease.rs` and the random schedules of the cores (`sim/tests/cores.rs`): a stale read | a read that comes between a follower's answer and its arrival, while the others have elected a leader that has committed a write |
| `HeartbeatAtTheReadsReadingCounts` | §1: a read's time is more than what any append carries that left before the read came (D-297); the variant gives a read that comes while no round is under way what the clock reads, the core as a review found it | linearizability: a read misses a write on 1 000 of 1 000 seeds on one group and on 1 000 on the node, `lease::stood_still_after_a_heartbeat`; the random schedules of the cores (`sim/tests/cores.rs`): a stale read; and a directed schedule in `crates/ananke-raft/tests/lease.rs` | a heartbeat that a tick sends, whose answer is late, a leader whose machine and clock stand still from that moment on, and a read at the reading at which they go on, while its successor has answered a write |
| `ReadMissesItsOwnRound` | §1: an append carries the time of the latest read (D-297); the variant's carries the clock's reading alone, as from a server that puts its clock over what the core said | the time that a read takes: the round that began for it does not confirm it, and the next heartbeat does, on 1 000 of 1 000 seeds on one group and on 1 000 on the node, `lease::read_by_its_round`. No answer is wrong, so no other check of a server's run names it. In a core alone the check `a confirmed read waits` of `sim/cores.rs` does, on 2 292 of 6 000 random schedules | a read that no lease answers, at a leader to which nothing happens |
| `CutsAndHasNothingToSend` | §1, copies on demand (D-301): a leader takes a snapshot when a follower needs one; the variant cuts its log by a record and takes none | a follower that was away for longer than the log reaches never comes back: `crates/ananke-raft/tests/copies.rs` on cores, `tests/snapshot.rs` beside it on the server of one group, and `sim/tests/copies.rs` on the node | with `copies_on_demand` off, where nothing differs |
| `AppendCutByCount` | §1, batching (D-329): an append is cut by its bytes too; the variant cuts it by the number of its entries alone | 64 large entries are more than a frame, and such an append is never sent: a follower that was away gets nothing more, and where both followers of three lack the entries no write is answered (`sim/tests/large.rs`, `crates/ananke-raft/tests/large.rs`) | followers that lack more large entries than one frame holds: a server that was away, or both cut off while clients write |
| `VoteForAnotherStoreCounts` | §1, names of stores (D-312): a candidate counts only the answer that gives its own store's number back; the variant counts a yes that was said to the store that the node had before | the rule on the message itself, `crates/ananke-raft/tests/names_stores.rs`: a late yes for the store before counts | with `names_stores` off, where nothing differs |
| `VoteForNoStoreCounts` | the same rule; the variant counts a yes that names no store | the same tests: an answer without a number counts | the same |
| `WordForAnotherStoreTaken` | §1, names of stores (D-312): a store takes the word that its loss is settled only where the word names it; the variant takes any | the same tests, and the scenario of two losses in `sim/cores/tests.rs`, on each of 1 000 seeds: the store took the word that was for the store before it | the same |
| `ReplacedEngineWorksOn` | the engine of a store that an install replaces ends its work before the adoption (§1, D-303, #463); the variant lets it go on in the directory of the new store, as the server of one group did before. It is a rule of the loop, and the core ignores the variant. A node with ranges installs into the engine that it has, and replaces none | directed runs, `crates/ananke-raft/tests/retaken.rs`: the next open refuses the installed store, or `run` ends on a sound disk; and where one operation of the old engine takes long, the installed store lacks what was acknowledged behind it, or the store from before the install is in force, and nothing says so. The engine of a refused store does the same harm. No sweep sees the variant: in none of them is an engine at work at an install (D-303) | a follower whose engine flushes or merges tables when its install is made; for the two silent cases one operation of the disk that takes longer than the others; for a refused store one that the open has written to before it refuses |
| `FailedOpenIsLoss` | §3: only what the store or its engine recognises is lost state, and every other error ends the start (D-304, #467); the variant takes each error of the open for the loss of the store, and leaves a first marker that is cut short, as both servers did before. It is a rule of the start, and the core ignores the variant | directed runs that refuse each operation of a start once, `crates/ananke-raft/tests/failed_open.rs` and `crates/ananke-shard/src/server/failed_open_tests.rs`: the store is marked lost and refused at the next start too, a node with ranges goes on with an empty engine, and three servers that each meet one refused read lose every write that was acknowledged. No sweep sees the variant, since none refuses an operation of a start (D-304) | a store with tables and a log, and one operation of its open that the disk refuses |

The checks about time in §2 are bounds, not properties: a client write within ten
maximum election timeouts of the last heal, and an election within two of a server's
last reset, chosen so that the correct variant never trips them over ten thousand
seeds. Each of the four times a sweep tripped the timer bound on the correct system, what
was wrong was the check's model of the protocol, not the bound, and widening
the bound would have dulled its catch of `ResetTimerOnAnyRpc` (seeds 164 and 385, D-030
and D-039; seed 2605 of nightly run 35111624618, the adoption window, PROPOSED D-063;
seeds 272 and 516 of the node's first thousand, the live install's hold, PROPOSED D-091).
At ten thousand seeds the correct server passes both (nightly runs 34731272921 and
34749071877, D-047; and run 35111624618 tripped the timer bound alone, on the one seed
D-063 closes).

## 6. Order of work, if approved

1. `core.rs` and `message.rs` with the paper's scenarios as tests, no simulator.
2. `store.rs` and `apply.rs` on the engine, with the atomic apply proven by a crash test.
3. `node.rs` and `sim/raft.rs` with elections, replication, crashes and partitions, and
   the four log invariants; the first variants.
4. Reads and `sim/lin.rs`.
5. Snapshots, then joint consensus, each with its scenario and variants.
6. The exit criteria of SPEC §3 and the devlog, "Breaking Raft with moirae".

Each step stops for review.
